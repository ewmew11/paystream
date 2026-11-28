//! Thin helpers over `rdkafka` for producing and consuming [`Envelope`]s.
//!
//! Delivery semantics are **at-least-once**: offsets are committed only after
//! a message has been handled (or dead-lettered), so consumers must be
//! idempotent. Envelopes carry an `event_id` for exactly that purpose.

use std::{future::Future, time::Duration};

use anyhow::{Context, Result};
use rdkafka::{
    ClientConfig, Message,
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
    util::Timeout,
};
use tracing::{error, info, warn};

use crate::{DLQ_TOPIC, events::Envelope};

/// How long `send` may wait for space in the local producer queue.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ATTEMPTS: u32 = 3;

/// An idempotent producer: retries can't create duplicates within a session.
pub fn producer(brokers: &str) -> Result<FutureProducer> {
    ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("compression.type", "lz4")
        .set("linger.ms", "5")
        // Fail a send after 10s instead of librdkafka's 5-minute default, so
        // the API can answer 503 quickly when the broker is down.
        .set("message.timeout.ms", "10000")
        .create()
        .context("creating Kafka producer")
}

/// Publish an envelope to `topic`, keyed by the paying account.
pub async fn publish(producer: &FutureProducer, topic: &str, envelope: &Envelope) -> Result<()> {
    let payload = serde_json::to_vec(envelope)?;
    let key = envelope.partition_key();
    let event_type = envelope.event.kind();
    let headers = OwnedHeaders::new().insert(Header {
        key: "event_type",
        value: Some(event_type),
    });

    producer
        .send(
            FutureRecord::to(topic)
                .key(&key)
                .payload(&payload)
                .headers(headers),
            Timeout::After(SEND_TIMEOUT),
        )
        .await
        .map_err(|(err, _)| err)
        .with_context(|| format!("publishing {event_type} to {topic}"))?;
    Ok(())
}

/// A consumer in `group_id` subscribed to `topics`, with manual commits.
pub fn consumer(brokers: &str, group_id: &str, topics: &[&str]) -> Result<StreamConsumer> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group_id)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("partition.assignment.strategy", "cooperative-sticky")
        .create()
        .context("creating Kafka consumer")?;
    consumer.subscribe(topics).context("subscribing")?;
    Ok(consumer)
}

/// Consume envelopes forever, calling `handler` for each one.
///
/// The consumer is borrowed so callers can keep inspecting it (assignment,
/// position) while this loop runs.
///
/// - Messages that don't decode go straight to the dead-letter topic.
/// - Handler errors are retried with backoff, then dead-lettered.
/// - The offset is committed once a message is handled or dead-lettered.
pub async fn consume<F, Fut>(
    consumer: &StreamConsumer,
    dlq: FutureProducer,
    handler: F,
) -> Result<()>
where
    F: Fn(Envelope) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    loop {
        let msg = match consumer.recv().await {
            Ok(msg) => msg,
            Err(err) => {
                warn!(%err, "kafka receive error");
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        let payload = msg.payload().unwrap_or_default();

        match serde_json::from_slice::<Envelope>(payload) {
            Ok(envelope) => {
                if let Err(err) = handle_with_retry(&handler, envelope).await {
                    error!(error = %format!("{err:#}"), offset = msg.offset(), "handler failed, dead-lettering");
                    dead_letter(&dlq, msg.key(), payload, &format!("{err:#}")).await?;
                }
            }
            Err(err) => {
                warn!(%err, offset = msg.offset(), "undecodable message, dead-lettering");
                dead_letter(&dlq, msg.key(), payload, &err.to_string()).await?;
            }
        }

        consumer.commit_message(&msg, CommitMode::Async)?;
    }
}

async fn handle_with_retry<F, Fut>(handler: &F, envelope: Envelope) -> Result<()>
where
    F: Fn(Envelope) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut attempt = 1;
    loop {
        match handler(envelope.clone()).await {
            Ok(()) => return Ok(()),
            Err(err) if attempt < MAX_ATTEMPTS => {
                let backoff = Duration::from_millis(200 * 2u64.pow(attempt));
                warn!(error = %format!("{err:#}"), attempt, ?backoff, "handler error, retrying");
                tokio::time::sleep(backoff).await;
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn dead_letter(
    dlq: &FutureProducer,
    key: Option<&[u8]>,
    payload: &[u8],
    reason: &str,
) -> Result<()> {
    let headers = OwnedHeaders::new().insert(Header {
        key: "error",
        value: Some(reason),
    });
    let mut record = FutureRecord::to(DLQ_TOPIC)
        .payload(payload)
        .headers(headers);
    if let Some(key) = key {
        record = record.key(key);
    }
    dlq.send(record, Timeout::After(SEND_TIMEOUT))
        .await
        .map_err(|(err, _)| err)
        .context("writing to dead-letter topic")?;
    Ok(())
}

/// Resolves on Ctrl-C or SIGTERM, for graceful shutdown.
pub async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
    info!("shutdown signal received");
}
