//! The event contract shared by every service. Events are JSON-encoded
//! [`Envelope`]s on [`crate::PAYMENT_EVENTS_TOPIC`].
//!
//! Money is always an integer number of minor units (cents) plus an ISO 4217
//! currency code. Never a float.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// What is being paid, carried on every event that needs it so consumers
/// don't have to look it up (event-carried state transfer).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Payment {
    pub from_account: String,
    pub to_account: String,
    pub amount_minor: i64,
    pub currency: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FraudDecision {
    Approved,
    Rejected,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum PaymentEvent {
    /// A client asked to move money. Emitted by `payment-api`.
    Requested {
        payment: Payment,
        description: String,
    },
    /// Risk scoring finished. Emitted by `fraud-detector`.
    FraudChecked {
        payment: Payment,
        decision: FraudDecision,
        score: u32,
        reasons: Vec<String>,
    },
    /// Money moved: both ledger legs were written. Emitted by `ledger-service`.
    Settled {
        payment: Payment,
        from_balance_minor: i64,
    },
    /// The ledger refused the payment. Emitted by `ledger-service`.
    Declined { payment: Payment, reason: String },
}

impl PaymentEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Requested { .. } => "requested",
            Self::FraudChecked { .. } => "fraud_checked",
            Self::Settled { .. } => "settled",
            Self::Declined { .. } => "declined",
        }
    }

    pub fn payment(&self) -> &Payment {
        match self {
            Self::Requested { payment, .. }
            | Self::FraudChecked { payment, .. }
            | Self::Settled { payment, .. }
            | Self::Declined { payment, .. } => payment,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    /// Unique per event; consumers use it for idempotency.
    pub event_id: Uuid,
    /// The payment this event belongs to.
    pub payment_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    /// Name of the service that produced the event.
    pub source: String,
    pub event: PaymentEvent,
}

impl Envelope {
    pub fn new(payment_id: Uuid, source: &str, event: PaymentEvent) -> Self {
        Self {
            event_id: Uuid::now_v7(),
            payment_id,
            occurred_at: Utc::now(),
            source: source.to_string(),
            event,
        }
    }

    /// The Kafka message key: the paying account.
    pub fn partition_key(&self) -> String {
        self.event.payment().from_account.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payment() -> Payment {
        Payment {
            from_account: "acc_alice".into(),
            to_account: "acc_bob".into(),
            amount_minor: 12_50,
            currency: "USD".into(),
        }
    }

    #[test]
    fn envelope_round_trips_with_tagged_payload() {
        let env = Envelope::new(
            Uuid::new_v4(),
            "test",
            PaymentEvent::FraudChecked {
                payment: payment(),
                decision: FraudDecision::Approved,
                score: 10,
                reasons: vec![],
            },
        );
        let json = serde_json::to_value(&env).unwrap();
        assert_eq!(json["event"]["type"], "fraud_checked");
        assert_eq!(json["event"]["data"]["decision"], "approved");

        let back: Envelope = serde_json::from_value(json).unwrap();
        assert_eq!(back, env);
    }

    #[test]
    fn keyed_by_paying_account() {
        let env = Envelope::new(
            Uuid::new_v4(),
            "test",
            PaymentEvent::Declined {
                payment: payment(),
                reason: "x".into(),
            },
        );
        assert_eq!(env.partition_key(), "acc_alice");
    }
}
