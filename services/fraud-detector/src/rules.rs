//! Rule-based risk scoring. Each rule adds points; a score of
//! [`REJECT_THRESHOLD`] or more rejects the payment.
//!
//! Velocity is measured in **event time** (`occurred_at`), not wall-clock
//! time, so replaying the topic gives the same decisions.

use std::collections::{HashMap, VecDeque};

use chrono::{DateTime, Duration, Utc};
use common::events::{FraudDecision, Payment};

pub const REJECT_THRESHOLD: u32 = 70;
pub const LARGE_AMOUNT_MINOR: i64 = 5_000_00;
pub const VERY_LARGE_AMOUNT_MINOR: i64 = 20_000_00;
pub const VELOCITY_WINDOW: Duration = Duration::seconds(60);
pub const VELOCITY_LIMIT: usize = 3;

#[derive(Debug, PartialEq)]
pub struct Assessment {
    pub decision: FraudDecision,
    pub score: u32,
    pub reasons: Vec<String>,
}

/// Per-account sliding windows of recent payment times. Kafka keys events by
/// paying account, so every payment from one account reaches the same
/// instance and the window is complete.
#[derive(Default)]
pub struct FraudEngine {
    windows: HashMap<String, VecDeque<DateTime<Utc>>>,
}

impl FraudEngine {
    pub fn assess(&mut self, payment: &Payment, at: DateTime<Utc>) -> Assessment {
        let mut score = 0;
        let mut reasons = Vec::new();
        let mut flag = |points: u32, reason: String| {
            score += points;
            reasons.push(reason);
        };

        if payment.from_account == payment.to_account {
            flag(100, "self-transfer".into());
        }

        if payment.amount_minor >= VERY_LARGE_AMOUNT_MINOR {
            flag(80, "very large amount".into());
        } else if payment.amount_minor >= LARGE_AMOUNT_MINOR {
            flag(50, "large amount".into());
        }

        if payment.amount_minor >= 1_000_00 && payment.amount_minor % 1_000_00 == 0 {
            flag(20, "round amount".into());
        }

        let window = self
            .windows
            .entry(payment.from_account.clone())
            .or_default();
        window.push_back(at);
        while window.front().is_some_and(|t| at - *t > VELOCITY_WINDOW) {
            window.pop_front();
        }
        if window.len() > VELOCITY_LIMIT {
            flag(40, format!("velocity: {} payments in 60s", window.len()));
        }

        let decision = if score >= REJECT_THRESHOLD {
            FraudDecision::Rejected
        } else {
            FraudDecision::Approved
        };
        Assessment {
            decision,
            score,
            reasons,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pay(from: &str, to: &str, amount: i64) -> Payment {
        Payment {
            from_account: from.into(),
            to_account: to.into(),
            amount_minor: amount,
            currency: "USD".into(),
        }
    }

    fn t(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000 + secs, 0).unwrap()
    }

    #[test]
    fn small_payment_is_approved() {
        let a = FraudEngine::default().assess(&pay("a", "b", 12_50), t(0));
        assert_eq!(
            a,
            Assessment {
                decision: FraudDecision::Approved,
                score: 0,
                reasons: vec![]
            }
        );
    }

    #[test]
    fn self_transfer_is_rejected() {
        let a = FraudEngine::default().assess(&pay("a", "a", 10_00), t(0));
        assert_eq!(a.decision, FraudDecision::Rejected);
    }

    #[test]
    fn large_round_amount_crosses_threshold() {
        // 5,000.00: large (50) + round (20) = 70.
        let a = FraudEngine::default().assess(&pay("a", "b", 5_000_00), t(0));
        assert_eq!(a.score, 70);
        assert_eq!(a.decision, FraudDecision::Rejected);
    }

    #[test]
    fn large_odd_amount_is_approved_with_score() {
        let a = FraudEngine::default().assess(&pay("a", "b", 5_123_45), t(0));
        assert_eq!((a.decision, a.score), (FraudDecision::Approved, 50));
    }

    #[test]
    fn velocity_flags_bursts_and_window_slides() {
        let mut e = FraudEngine::default();
        for s in 0..3 {
            assert!(e.assess(&pay("a", "b", 1_00), t(s)).reasons.is_empty());
        }
        let burst = e.assess(&pay("a", "b", 1_00), t(3));
        assert_eq!(burst.reasons, vec!["velocity: 4 payments in 60s"]);
        // Another account is unaffected.
        assert!(e.assess(&pay("c", "b", 1_00), t(3)).reasons.is_empty());
        // Two minutes later the window has emptied.
        assert!(e.assess(&pay("a", "b", 1_00), t(200)).reasons.is_empty());
    }

    #[test]
    fn velocity_alone_does_not_reject_but_combines_with_large_amount() {
        let mut e = FraudEngine::default();
        for s in 0..3 {
            e.assess(&pay("a", "b", 1_00), t(s));
        }
        let a = e.assess(&pay("a", "b", 6_543_21), t(4));
        assert_eq!((a.decision, a.score), (FraudDecision::Rejected, 90));
    }
}
