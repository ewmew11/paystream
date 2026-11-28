//! HTTP entry point: accepts payment requests and publishes `requested`
//! events. Clients must send an `Idempotency-Key` header, so a retried
//! request never creates a second payment.

mod validate;

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use common::{
    PAYMENT_EVENTS_TOPIC, config,
    events::{Envelope, Payment, PaymentEvent},
    kafka,
};
use rdkafka::producer::FutureProducer;
use serde_json::json;
use tower_http::trace::TraceLayer;
use uuid::Uuid;
use validate::CreatePayment;

const SERVICE: &str = "payment-api";

#[derive(Clone)]
struct AppState {
    producer: FutureProducer,
    /// Idempotency key → (payment ID, request fingerprint).
    ///
    /// In memory, so it only protects a single replica. A production setup
    /// would keep this in Redis or Postgres with a TTL.
    idempotency: Arc<Mutex<HashMap<String, (Uuid, u64)>>>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    common::telemetry::init(SERVICE);
    let state = AppState {
        producer: kafka::producer(&config::brokers())?,
        idempotency: Arc::default(),
    };

    let app = Router::new()
        .route("/health", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/payments", post(create_payment))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let addr: SocketAddr = config::env_or("BIND_ADDR", "0.0.0.0:8080").parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(kafka::shutdown_signal())
        .await?;
    Ok(())
}

fn error(status: StatusCode, body: serde_json::Value) -> Response {
    (status, Json(body)).into_response()
}

async fn create_payment(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreatePayment>,
) -> Response {
    let Some(key) = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .filter(|k| !k.is_empty() && k.len() <= 128)
        .map(str::to_owned)
    else {
        return error(
            StatusCode::BAD_REQUEST,
            json!({ "error": "Idempotency-Key header is required" }),
        );
    };
    if let Err(errors) = req.validate() {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({ "errors": errors }),
        );
    }

    // Reserve the key before publishing so concurrent retries can't both win.
    let fingerprint = req.fingerprint();
    let payment_id = {
        let mut keys = state.idempotency.lock().unwrap();
        match keys.get(&key) {
            Some((id, fp)) if *fp == fingerprint => {
                return (
                    StatusCode::OK,
                    Json(json!({ "payment_id": id, "status": "accepted", "replayed": true })),
                )
                    .into_response();
            }
            Some(_) => {
                return error(
                    StatusCode::CONFLICT,
                    json!({ "error": "Idempotency-Key was already used with a different request" }),
                );
            }
            None => {
                let id = Uuid::now_v7();
                keys.insert(key.clone(), (id, fingerprint));
                id
            }
        }
    };

    let envelope = Envelope::new(
        payment_id,
        SERVICE,
        PaymentEvent::Requested {
            payment: Payment {
                from_account: req.from_account,
                to_account: req.to_account,
                amount_minor: req.amount_minor,
                currency: req.currency,
            },
            description: req.description,
        },
    );

    match kafka::publish(&state.producer, PAYMENT_EVENTS_TOPIC, &envelope).await {
        Ok(()) => {
            tracing::info!(%payment_id, "payment requested");
            (
                StatusCode::ACCEPTED,
                Json(json!({ "payment_id": payment_id, "status": "accepted" })),
            )
                .into_response()
        }
        Err(err) => {
            // Release the key so the client can retry.
            state.idempotency.lock().unwrap().remove(&key);
            tracing::error!(error = %format!("{err:#}"), "failed to publish");
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({ "error": "event bus unavailable, try again" }),
            )
        }
    }
}
