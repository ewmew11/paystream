//! Consumes `requested` events, scores them and publishes `fraud_checked`.

// Amounts are written as `5_000_00` (5,000.00 in cents) on purpose: the last
// group marks the minor units.
#![allow(clippy::inconsistent_digit_grouping)]

mod rules;

use std::sync::Arc;

use common::{
    PAYMENT_EVENTS_TOPIC, config,
    events::{Envelope, PaymentEvent},
    kafka,
};
use rules::FraudEngine;
use tokio::sync::Mutex;

const SERVICE: &str = "fraud-detector";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    common::telemetry::init(SERVICE);
    let brokers = config::brokers();
    let consumer = kafka::consumer(&brokers, SERVICE, &[PAYMENT_EVENTS_TOPIC])?;
    let producer = kafka::producer(&brokers)?;
    let engine = Arc::new(Mutex::new(FraudEngine::default()));

    let handler = |env: Envelope| {
        let producer = producer.clone();
        let engine = engine.clone();
        async move {
            let PaymentEvent::Requested { payment, .. } = env.event else {
                return Ok(()); // not ours
            };
            let a = engine.lock().await.assess(&payment, env.occurred_at);
            tracing::info!(payment_id = %env.payment_id, decision = ?a.decision, score = a.score, reasons = ?a.reasons, "assessed");
            let event = PaymentEvent::FraudChecked {
                payment,
                decision: a.decision,
                score: a.score,
                reasons: a.reasons,
            };
            kafka::publish(
                &producer,
                PAYMENT_EVENTS_TOPIC,
                &Envelope::new(env.payment_id, SERVICE, event),
            )
            .await
        }
    };

    tokio::select! {
        res = kafka::consume(&consumer, producer.clone(), handler) => res,
        _ = kafka::shutdown_signal() => Ok(()),
    }
}
