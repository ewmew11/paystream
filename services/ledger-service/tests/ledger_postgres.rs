//! Settlement against a real Postgres.
//!
//! `#[sqlx::test]` creates a throwaway database per test on the server at
//! `DATABASE_URL` and runs the service's migrations in it. These tests are
//! compiled only when `DATABASE_URL` is set (see `build.rs`):
//!
//! ```sh
//! DATABASE_URL=postgres://paystream:paystream@localhost:55432/ledger cargo test
//! ```

/// Shows up as "ignored" in `cargo test` output when the real tests are
/// compiled out, so skipping them is never silent.
#[cfg(not(postgres_tests))]
#[test]
#[ignore = "set DATABASE_URL to run the Postgres integration tests"]
fn postgres_integration_tests() {}

#[cfg(postgres_tests)]
mod postgres {
    use std::time::Duration;

    use common::events::Payment;
    use ledger_service::ledger::{Outcome, settle};
    use sqlx::PgPool;
    use uuid::Uuid;

    async fn open_account(pool: &PgPool, id: &str, currency: &str, balance_minor: i64) {
        sqlx::query(
            "INSERT INTO accounts (id, owner, currency, balance_minor) VALUES ($1, $1, $2, $3)",
        )
        .bind(id)
        .bind(currency)
        .bind(balance_minor)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn balance(pool: &PgPool, id: &str) -> i64 {
        sqlx::query_scalar("SELECT balance_minor FROM accounts WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Ledger legs written for a payment, as (account, amount).
    async fn legs(pool: &PgPool, payment_id: Uuid) -> Vec<(String, i64)> {
        sqlx::query_as(
            "SELECT account_id, amount_minor FROM ledger_entries WHERE payment_id = $1 ORDER BY id",
        )
        .bind(payment_id)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    fn transfer(from: &str, to: &str, amount_minor: i64) -> Payment {
        Payment {
            from_account: from.into(),
            to_account: to.into(),
            amount_minor,
            currency: "USD".into(),
        }
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn settle_moves_money_and_legs_sum_to_zero(pool: PgPool) {
        open_account(&pool, "t_payer", "USD", 10_000).await;
        open_account(&pool, "t_payee", "USD", 500).await;
        let id = Uuid::now_v7();

        let outcome = settle(&pool, id, &transfer("t_payer", "t_payee", 2_500))
            .await
            .unwrap();

        assert_eq!(
            outcome,
            Outcome::Settled {
                from_balance_minor: 7_500
            }
        );
        assert_eq!(balance(&pool, "t_payer").await, 7_500);
        assert_eq!(balance(&pool, "t_payee").await, 3_000);
        let legs = legs(&pool, id).await;
        assert_eq!(
            legs,
            vec![("t_payer".into(), -2_500), ("t_payee".into(), 2_500)]
        );
        assert_eq!(legs.iter().map(|(_, amount)| amount).sum::<i64>(), 0);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn duplicate_payment_returns_stored_outcome_without_moving_money_twice(pool: PgPool) {
        open_account(&pool, "t_payer", "USD", 10_000).await;
        open_account(&pool, "t_payee", "USD", 0).await;
        let id = Uuid::now_v7();
        let payment = transfer("t_payer", "t_payee", 4_000);

        let first = settle(&pool, id, &payment).await.unwrap();
        let redelivered = settle(&pool, id, &payment).await.unwrap();

        assert_eq!(redelivered, first);
        assert_eq!(balance(&pool, "t_payer").await, 6_000);
        assert_eq!(balance(&pool, "t_payee").await, 4_000);
        assert_eq!(legs(&pool, id).await.len(), 2);
        let decisions: i64 =
            sqlx::query_scalar("SELECT count(*) FROM payments WHERE payment_id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(decisions, 1);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn insufficient_funds_declines_and_leaves_balances_unchanged(pool: PgPool) {
        open_account(&pool, "t_payer", "USD", 999).await;
        open_account(&pool, "t_payee", "USD", 50).await;
        let id = Uuid::now_v7();

        let outcome = settle(&pool, id, &transfer("t_payer", "t_payee", 1_000))
            .await
            .unwrap();

        assert_eq!(
            outcome,
            Outcome::Declined {
                reason: "insufficient funds".into()
            }
        );
        assert_eq!(balance(&pool, "t_payer").await, 999);
        assert_eq!(balance(&pool, "t_payee").await, 50);
        assert!(legs(&pool, id).await.is_empty());
        // The decline is recorded, so a redelivery gets the same answer.
        let status: String =
            sqlx::query_scalar("SELECT status FROM payments WHERE payment_id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status, "declined");
    }

    /// Opposite transfers lock the same two rows. Unless both lock them in the
    /// same order, each can hold one row while waiting for the other, and
    /// Postgres aborts one of them with a deadlock error. Run many pairs
    /// concurrently and require every settlement to succeed.
    #[sqlx::test(migrations = "./migrations")]
    async fn concurrent_opposite_transfers_do_not_deadlock(pool: PgPool) {
        const ROUNDS: usize = 25;
        open_account(&pool, "t_a", "USD", 1_000_000).await;
        open_account(&pool, "t_b", "USD", 1_000_000).await;

        for _ in 0..ROUNDS {
            let (a_to_b, b_to_a) = {
                let (p1, p2) = (pool.clone(), pool.clone());
                let a = tokio::spawn(async move {
                    settle(&p1, Uuid::now_v7(), &transfer("t_a", "t_b", 300)).await
                });
                let b = tokio::spawn(async move {
                    settle(&p2, Uuid::now_v7(), &transfer("t_b", "t_a", 100)).await
                });
                tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(a, b) })
                    .await
                    .expect("settlements hung")
            };
            for result in [a_to_b.unwrap(), b_to_a.unwrap()] {
                assert!(matches!(result, Ok(Outcome::Settled { .. })), "{result:?}");
            }
        }

        let net = (300 - 100) * ROUNDS as i64;
        assert_eq!(balance(&pool, "t_a").await, 1_000_000 - net);
        assert_eq!(balance(&pool, "t_b").await, 1_000_000 + net);
        let total: i64 =
            sqlx::query_scalar("SELECT COALESCE(sum(amount_minor), 0)::BIGINT FROM ledger_entries")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(total, 0);
    }
}
