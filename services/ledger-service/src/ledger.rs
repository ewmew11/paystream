//! Settlement against Postgres. Each payment is settled in one transaction
//! that locks both accounts, checks the rules in [`check`], moves the money
//! and records the decision.

use anyhow::Result;
use common::events::Payment;
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq)]
pub struct Account {
    pub id: String,
    pub currency: String,
    pub balance_minor: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Settled { from_balance_minor: i64 },
    Declined { reason: String },
}

/// Business rules for a transfer, kept free of I/O so they're easy to test.
pub fn check(
    payment: &Payment,
    from: Option<&Account>,
    to: Option<&Account>,
) -> Result<(), String> {
    let from = from.ok_or_else(|| format!("unknown account {}", payment.from_account))?;
    let to = to.ok_or_else(|| format!("unknown account {}", payment.to_account))?;
    if from.currency != payment.currency || to.currency != payment.currency {
        return Err(format!(
            "currency mismatch: payment in {}, accounts in {}/{}",
            payment.currency, from.currency, to.currency
        ));
    }
    if from.balance_minor < payment.amount_minor {
        return Err("insufficient funds".into());
    }
    Ok(())
}

/// Settle a payment exactly once. If `payment_id` was already decided, the
/// stored outcome is returned instead, so redelivered events are harmless.
pub async fn settle(pool: &PgPool, payment_id: Uuid, payment: &Payment) -> Result<Outcome> {
    let mut tx = pool.begin().await?;

    // Lock both accounts in a fixed order (by id) so two opposite transfers
    // can't deadlock.
    let rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT id, currency, balance_minor FROM accounts WHERE id = ANY($1) ORDER BY id FOR UPDATE",
    )
    .bind([payment.from_account.as_str(), payment.to_account.as_str()].as_slice())
    .fetch_all(&mut *tx)
    .await?;

    if let Some(existing) = existing_outcome(&mut tx, payment_id).await? {
        return Ok(existing);
    }

    let accounts: Vec<Account> = rows
        .into_iter()
        .map(|(id, currency, balance_minor)| Account {
            id,
            currency,
            balance_minor,
        })
        .collect();
    let find = |id: &str| accounts.iter().find(|a| a.id == id);

    let outcome = match check(
        payment,
        find(&payment.from_account),
        find(&payment.to_account),
    ) {
        Err(reason) => Outcome::Declined { reason },
        Ok(()) => {
            let (from_balance_minor,): (i64,) = sqlx::query_as(
                "UPDATE accounts SET balance_minor = balance_minor - $2 WHERE id = $1 RETURNING balance_minor",
            )
            .bind(&payment.from_account)
            .bind(payment.amount_minor)
            .fetch_one(&mut *tx)
            .await?;
            sqlx::query("UPDATE accounts SET balance_minor = balance_minor + $2 WHERE id = $1")
                .bind(&payment.to_account)
                .bind(payment.amount_minor)
                .execute(&mut *tx)
                .await?;
            Outcome::Settled { from_balance_minor }
        }
    };

    let (status, reason, balance) = match &outcome {
        Outcome::Settled { from_balance_minor } => ("settled", None, Some(*from_balance_minor)),
        Outcome::Declined { reason } => ("declined", Some(reason.as_str()), None),
    };
    sqlx::query(
        "INSERT INTO payments (payment_id, from_account, to_account, amount_minor, currency, status, reason, from_balance_minor)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(payment_id)
    .bind(&payment.from_account)
    .bind(&payment.to_account)
    .bind(payment.amount_minor)
    .bind(&payment.currency)
    .bind(status)
    .bind(reason)
    .bind(balance)
    .execute(&mut *tx)
    .await?;

    if matches!(outcome, Outcome::Settled { .. }) {
        sqlx::query(
            "INSERT INTO ledger_entries (payment_id, account_id, amount_minor) VALUES ($1, $2, $3), ($1, $4, $5)",
        )
        .bind(payment_id)
        .bind(&payment.from_account)
        .bind(-payment.amount_minor)
        .bind(&payment.to_account)
        .bind(payment.amount_minor)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(outcome)
}

async fn existing_outcome(
    tx: &mut sqlx::PgConnection,
    payment_id: Uuid,
) -> Result<Option<Outcome>> {
    let row: Option<(String, Option<String>, Option<i64>)> = sqlx::query_as(
        "SELECT status, reason, from_balance_minor FROM payments WHERE payment_id = $1",
    )
    .bind(payment_id)
    .fetch_optional(tx)
    .await?;
    Ok(row.map(|(status, reason, balance)| match status.as_str() {
        "settled" => Outcome::Settled {
            from_balance_minor: balance.unwrap_or_default(),
        },
        _ => Outcome::Declined {
            reason: reason.unwrap_or_default(),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acct(id: &str, currency: &str, balance: i64) -> Account {
        Account {
            id: id.into(),
            currency: currency.into(),
            balance_minor: balance,
        }
    }

    fn pay(amount: i64, currency: &str) -> Payment {
        Payment {
            from_account: "a".into(),
            to_account: "b".into(),
            amount_minor: amount,
            currency: currency.into(),
        }
    }

    #[test]
    fn allows_funded_same_currency_transfer() {
        assert!(
            check(
                &pay(100, "USD"),
                Some(&acct("a", "USD", 100)),
                Some(&acct("b", "USD", 0))
            )
            .is_ok()
        );
    }

    #[test]
    fn declines_insufficient_funds() {
        let err = check(
            &pay(101, "USD"),
            Some(&acct("a", "USD", 100)),
            Some(&acct("b", "USD", 0)),
        )
        .unwrap_err();
        assert_eq!(err, "insufficient funds");
    }

    #[test]
    fn declines_unknown_account_and_currency_mismatch() {
        assert!(
            check(&pay(1, "USD"), None, Some(&acct("b", "USD", 0)))
                .unwrap_err()
                .contains("unknown account a")
        );
        assert!(
            check(
                &pay(1, "USD"),
                Some(&acct("a", "USD", 9)),
                Some(&acct("b", "EUR", 0))
            )
            .unwrap_err()
            .contains("currency mismatch")
        );
    }
}
