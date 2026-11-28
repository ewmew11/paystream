//! Read side: folds every payment event into an in-memory projection and
//! serves it over HTTP.
//!
//! Each instance joins a *unique* consumer group and reads from the start of
//! the topic, so on restart it rebuilds its state by replaying the log. Any
//! number of replicas can run side by side, each with a full copy.
//! `GET /ready` reports when that replay has caught up (see [`readiness`]).

mod projection;
mod readiness;

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use common::{PAYMENT_EVENTS_TOPIC, config, events::Envelope, kafka};
use projection::Projection;
use readiness::{Gate, Readiness};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::RwLock;
use tower_http::trace::TraceLayer;
use uuid::Uuid;

const SERVICE: &str = "payment-query";

type Shared = Arc<RwLock<Projection>>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    common::telemetry::init(SERVICE);
    let brokers = config::brokers();
    let group = format!("{SERVICE}-{}", Uuid::new_v4());
    let consumer = Arc::new(kafka::consumer(&brokers, &group, &[PAYMENT_EVENTS_TOPIC])?);
    let dlq = kafka::producer(&brokers)?;
    let state: Shared = Arc::default();

    let projector = {
        let state = state.clone();
        move |env: Envelope| {
            let state = state.clone();
            async move {
                if !state.write().await.apply(&env) {
                    tracing::debug!(event_id = %env.event_id, "duplicate event skipped");
                }
                Ok(())
            }
        }
    };

    let app = Router::new()
        .route("/health", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/payments", get(list_payments))
        .route("/payments/{id}", get(get_payment))
        .route("/stats", get(stats))
        .with_state(state)
        .merge(
            Router::new()
                .route("/ready", get(ready))
                .with_state(Arc::new(Readiness {
                    consumer: consumer.clone(),
                    topic: PAYMENT_EVENTS_TOPIC,
                    gate: Gate::default(),
                })),
        )
        .layer(TraceLayer::new_for_http());

    let addr: SocketAddr = config::env_or("BIND_ADDR", "0.0.0.0:8081").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, %group, "listening");

    tokio::select! {
        res = kafka::consume(&consumer, dlq, projector) => res,
        res = axum::serve(listener, app).with_graceful_shutdown(kafka::shutdown_signal()) => Ok(res?),
    }
}

#[derive(Deserialize)]
struct ListParams {
    account: Option<String>,
    limit: Option<usize>,
}

async fn list_payments(State(state): State<Shared>, Query(params): Query<ListParams>) -> Response {
    let limit = params.limit.unwrap_or(20).min(100);
    let projection = state.read().await;
    let items: Vec<_> = projection
        .recent(params.account.as_deref(), limit)
        .into_iter()
        .map(|v| {
            json!({
                "payment_id": v.payment_id,
                "status": v.status,
                "from_account": v.from_account,
                "to_account": v.to_account,
                "amount_minor": v.amount_minor,
                "currency": v.currency,
                "updated_at": v.updated_at,
            })
        })
        .collect();
    Json(json!({ "payments": items })).into_response()
}

async fn get_payment(State(state): State<Shared>, Path(id): Path<Uuid>) -> Response {
    match state.read().await.get(&id) {
        Some(view) => Json(view).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "payment not found" })),
        )
            .into_response(),
    }
}

async fn stats(State(state): State<Shared>) -> Response {
    Json(state.read().await.stats()).into_response()
}

/// `503` until the replay has caught up with every assigned partition, then
/// `200`. Both report lag per partition.
async fn ready(State(readiness): State<Arc<Readiness>>) -> Response {
    let probe = {
        let readiness = readiness.clone();
        tokio::task::spawn_blocking(move || {
            readiness::measure(&readiness.consumer, readiness.topic)
        })
        .await
    };
    let lags = match probe {
        Ok(Ok(lags)) => lags,
        Ok(Err(err)) => return not_measured(&readiness, format!("{err:#}")),
        Err(err) => return not_measured(&readiness, err.to_string()),
    };

    let ready = readiness.gate.observe(&lags);
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let total_lag: i64 = lags.iter().map(|p| p.lag).sum();
    (
        status,
        Json(json!({ "ready": ready, "total_lag": total_lag, "partitions": lags })),
    )
        .into_response()
}

/// Lag couldn't be measured (broker unreachable). A replica that has already
/// caught up keeps serving its read model; one that hasn't stays unready.
fn not_measured(readiness: &Readiness, error: String) -> Response {
    tracing::warn!(%error, "readiness probe could not measure lag");
    let ready = readiness.gate.is_ready();
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(json!({ "ready": ready, "error": error }))).into_response()
}
