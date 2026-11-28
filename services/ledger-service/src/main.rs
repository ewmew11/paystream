//! Consumes approved `fraud_checked` events, settles them in a double-entry
//! ledger in Postgres and publishes `settled` or `declined`. Also serves
//! account balances over HTTP.

use std::{net::SocketAddr, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, Utc};
use common::{
    PAYMENT_EVENTS_TOPIC, config,
    events::{Envelope, FraudDecision, PaymentEvent},
    kafka,
};
use ledger_service::ledger::{self, Outcome};
use serde_json::json;
use sqlx::{PgPool, postgres::PgPoolOptions};
use tower_http::trace::TraceLayer;
use uuid::Uuid;

const SERVICE: &str = "ledger-service";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    common::telemetry::init(SERVICE);
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config::env_or(
            "DATABASE_URL",
            "postgres://paystream:paystream@localhost:55432/ledger",
        ))
        .await?;
    sqlx::migrate!("./migrations").run(&pool).await?;

    let brokers = config::brokers();
    let consumer = kafka::consumer(&brokers, SERVICE, &[PAYMENT_EVENTS_TOPIC])?;
    let producer = kafka::producer(&brokers)?;

    let handler = {
        let pool = pool.clone();
        let producer = producer.clone();
        move |env: Envelope| {
            let pool = pool.clone();
            let producer = producer.clone();
            async move {
                let PaymentEvent::FraudChecked {
                    payment,
                    decision: FraudDecision::Approved,
                    ..
                } = env.event
                else {
                    return Ok(()); // only approved payments reach the ledger
                };
                let event = match ledger::settle(&pool, env.payment_id, &payment).await? {
                    Outcome::Settled { from_balance_minor } => {
                        tracing::info!(payment_id = %env.payment_id, "settled");
                        PaymentEvent::Settled {
                            payment,
                            from_balance_minor,
                        }
                    }
                    Outcome::Declined { reason } => {
                        tracing::info!(payment_id = %env.payment_id, %reason, "declined");
                        PaymentEvent::Declined { payment, reason }
                    }
                };
                // If this publish fails the handler is retried; settle() then
                // returns the stored outcome, so the event is re-sent without
                // moving money twice.
                kafka::publish(
                    &producer,
                    PAYMENT_EVENTS_TOPIC,
                    &Envelope::new(env.payment_id, SERVICE, event),
                )
                .await
            }
        }
    };

    let app = Router::new()
        .route("/health", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/accounts", get(list_accounts))
        .route("/accounts/{id}", get(get_account))
        .route("/ledger/check", get(check_ledger))
        .layer(TraceLayer::new_for_http())
        .with_state(pool);

    let addr: SocketAddr = config::env_or("BIND_ADDR", "0.0.0.0:8082").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "listening");

    tokio::select! {
        res = kafka::consume(&consumer, producer, handler) => res,
        res = axum::serve(listener, app).with_graceful_shutdown(kafka::shutdown_signal()) => Ok(res?),
    }
}

fn internal(err: sqlx::Error) -> Response {
    tracing::error!(%err, "database error");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": "internal error" })),
    )
        .into_response()
}

async fn list_accounts(State(pool): State<PgPool>) -> Response {
    let rows: Result<Vec<(String, String, String, i64)>, _> =
        sqlx::query_as("SELECT id, owner, currency, balance_minor FROM accounts ORDER BY id")
            .fetch_all(&pool)
            .await;
    match rows {
        Ok(rows) => Json(json!({
            "accounts": rows.into_iter().map(|(id, owner, currency, balance_minor)| json!({
                "id": id, "owner": owner, "currency": currency, "balance_minor": balance_minor
            })).collect::<Vec<_>>()
        }))
        .into_response(),
        Err(err) => internal(err),
    }
}

async fn get_account(State(pool): State<PgPool>, Path(id): Path<String>) -> Response {
    let account: Option<(String, String, String, i64)> = match sqlx::query_as(
        "SELECT id, owner, currency, balance_minor FROM accounts WHERE id = $1",
    )
    .bind(&id)
    .fetch_optional(&pool)
    .await
    {
        Ok(a) => a,
        Err(err) => return internal(err),
    };
    let Some((id, owner, currency, balance_minor)) = account else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "account not found" })),
        )
            .into_response();
    };

    let entries: Vec<(Uuid, i64, DateTime<Utc>)> = match sqlx::query_as(
        "SELECT payment_id, amount_minor, created_at FROM ledger_entries WHERE account_id = $1 ORDER BY id DESC LIMIT 20",
    )
    .bind(&id)
    .fetch_all(&pool)
    .await
    {
        Ok(e) => e,
        Err(err) => return internal(err),
    };

    Json(json!({
        "id": id, "owner": owner, "currency": currency, "balance_minor": balance_minor,
        "recent_entries": entries.into_iter().map(|(payment_id, amount_minor, at)| json!({
            "payment_id": payment_id, "amount_minor": amount_minor, "at": at
        })).collect::<Vec<_>>()
    }))
    .into_response()
}

/// Ledger invariant: every payment's entries sum to zero, so total money in
/// the system never changes.
async fn check_ledger(State(pool): State<PgPool>) -> Response {
    let row: Result<(i64, i64, i64), _> = sqlx::query_as(
        "SELECT
            (SELECT count(*) FROM (SELECT payment_id FROM ledger_entries GROUP BY payment_id HAVING sum(amount_minor) <> 0) u),
            (SELECT count(*) FROM ledger_entries),
            (SELECT COALESCE(sum(amount_minor), 0)::BIGINT FROM ledger_entries)",
    )
    .fetch_one(&pool)
    .await;
    match row {
        Ok((unbalanced, entries, net)) => Json(json!({
            "balanced": unbalanced == 0 && net == 0,
            "unbalanced_payments": unbalanced,
            "entries": entries,
            "net_minor": net,
        }))
        .into_response(),
        Err(err) => internal(err),
    }
}
