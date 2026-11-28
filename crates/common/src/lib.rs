//! Shared building blocks for paystream services: the event contract,
//! Kafka helpers, configuration and telemetry.

pub mod config;
pub mod events;
pub mod kafka;
pub mod telemetry;

/// Topic carrying every payment lifecycle event. Messages are keyed by the
/// paying account, so all of an account's events land on one partition, in
/// order. That keeps per-account fraud checks and debits consistent.
pub const PAYMENT_EVENTS_TOPIC: &str = "payment.events";

/// Dead-letter topic for messages a consumer could not decode or process.
pub const DLQ_TOPIC: &str = "payment.events.dlq";
