//! A read model built by folding payment events. Pure and synchronous, so
//! it's easy to test; the service wraps it in a lock.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use common::events::{Envelope, FraudDecision, PaymentEvent};
use serde::Serialize;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Received, waiting for the fraud check.
    Pending,
    /// Passed the fraud check, waiting for the ledger.
    Approved,
    /// Blocked by the fraud check.
    Rejected,
    Settled,
    /// Refused by the ledger (e.g. insufficient funds).
    Declined,
}

impl Status {
    fn is_final(self) -> bool {
        matches!(self, Self::Rejected | Self::Settled | Self::Declined)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TimelineEntry {
    pub at: DateTime<Utc>,
    pub event: &'static str,
    pub source: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct PaymentView {
    pub payment_id: Uuid,
    pub status: Status,
    pub from_account: String,
    pub to_account: String,
    pub amount_minor: i64,
    pub currency: String,
    pub description: Option<String>,
    pub fraud_score: Option<u32>,
    pub fraud_reasons: Vec<String>,
    pub decline_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub timeline: Vec<TimelineEntry>,
    #[serde(skip)]
    seen: HashSet<Uuid>,
}

#[derive(Debug, Default)]
pub struct Projection {
    payments: HashMap<Uuid, PaymentView>,
}

#[derive(Debug, Serialize)]
pub struct Stats {
    pub by_status: HashMap<Status, usize>,
    /// Settled volume per currency, in minor units.
    pub settled_volume_minor: HashMap<String, i64>,
}

impl Projection {
    /// Apply one event. Returns `false` for a duplicate (already seen), which
    /// makes redelivery under at-least-once semantics harmless.
    pub fn apply(&mut self, env: &Envelope) -> bool {
        let p = env.event.payment();
        let view = self
            .payments
            .entry(env.payment_id)
            .or_insert_with(|| PaymentView {
                payment_id: env.payment_id,
                status: Status::Pending,
                from_account: p.from_account.clone(),
                to_account: p.to_account.clone(),
                amount_minor: p.amount_minor,
                currency: p.currency.clone(),
                description: None,
                fraud_score: None,
                fraud_reasons: Vec::new(),
                decline_reason: None,
                created_at: env.occurred_at,
                updated_at: env.occurred_at,
                timeline: Vec::new(),
                seen: HashSet::new(),
            });
        if !view.seen.insert(env.event_id) {
            return false;
        }

        let (status, detail) = match &env.event {
            PaymentEvent::Requested { description, .. } => {
                view.description = Some(description.clone());
                view.created_at = env.occurred_at;
                (
                    Status::Pending,
                    format!("{} → {}", p.from_account, p.to_account),
                )
            }
            PaymentEvent::FraudChecked {
                decision,
                score,
                reasons,
                ..
            } => {
                view.fraud_score = Some(*score);
                view.fraud_reasons = reasons.clone();
                let status = match decision {
                    FraudDecision::Approved => Status::Approved,
                    FraudDecision::Rejected => Status::Rejected,
                };
                let why = if reasons.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", reasons.join(", "))
                };
                (status, format!("{decision:?}, score {score}{why}"))
            }
            PaymentEvent::Settled {
                from_balance_minor, ..
            } => (
                Status::Settled,
                format!("payer balance now {from_balance_minor}"),
            ),
            PaymentEvent::Declined { reason, .. } => {
                view.decline_reason = Some(reason.clone());
                (Status::Declined, reason.clone())
            }
        };

        // Never move a payment out of a final state.
        if !view.status.is_final() {
            view.status = status;
        }
        view.updated_at = view.updated_at.max(env.occurred_at);
        view.timeline.push(TimelineEntry {
            at: env.occurred_at,
            event: env.event.kind(),
            source: env.source.clone(),
            detail,
        });
        true
    }

    pub fn get(&self, id: &Uuid) -> Option<&PaymentView> {
        self.payments.get(id)
    }

    /// Most recently updated payments first, optionally for one account.
    pub fn recent(&self, account: Option<&str>, limit: usize) -> Vec<&PaymentView> {
        let mut all: Vec<_> = self
            .payments
            .values()
            .filter(|v| account.is_none_or(|a| v.from_account == a || v.to_account == a))
            .collect();
        all.sort_by_key(|v| std::cmp::Reverse(v.updated_at));
        all.truncate(limit);
        all
    }

    pub fn stats(&self) -> Stats {
        let mut by_status = HashMap::new();
        let mut settled_volume_minor = HashMap::new();
        for v in self.payments.values() {
            *by_status.entry(v.status).or_default() += 1;
            if v.status == Status::Settled {
                *settled_volume_minor.entry(v.currency.clone()).or_default() += v.amount_minor;
            }
        }
        Stats {
            by_status,
            settled_volume_minor,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::events::Payment;

    fn payment() -> Payment {
        Payment {
            from_account: "acc_alice".into(),
            to_account: "acc_bob".into(),
            amount_minor: 12_50,
            currency: "USD".into(),
        }
    }

    fn ev(id: Uuid, event: PaymentEvent) -> Envelope {
        Envelope::new(id, "test", event)
    }

    fn checked(decision: FraudDecision) -> PaymentEvent {
        PaymentEvent::FraudChecked {
            payment: payment(),
            decision,
            score: 0,
            reasons: vec![],
        }
    }

    #[test]
    fn folds_happy_path() {
        let id = Uuid::new_v4();
        let mut p = Projection::default();
        p.apply(&ev(
            id,
            PaymentEvent::Requested {
                payment: payment(),
                description: "lunch".into(),
            },
        ));
        p.apply(&ev(id, checked(FraudDecision::Approved)));
        p.apply(&ev(
            id,
            PaymentEvent::Settled {
                payment: payment(),
                from_balance_minor: 100,
            },
        ));

        let v = p.get(&id).unwrap();
        assert_eq!(v.status, Status::Settled);
        assert_eq!(v.timeline.len(), 3);
        assert_eq!(p.stats().settled_volume_minor["USD"], 12_50);
    }

    #[test]
    fn duplicates_are_ignored() {
        let id = Uuid::new_v4();
        let env = ev(id, checked(FraudDecision::Rejected));
        let mut p = Projection::default();
        assert!(p.apply(&env));
        assert!(!p.apply(&env));
        assert_eq!(p.get(&id).unwrap().timeline.len(), 1);
    }

    #[test]
    fn final_states_are_sticky() {
        let id = Uuid::new_v4();
        let mut p = Projection::default();
        p.apply(&ev(
            id,
            PaymentEvent::Declined {
                payment: payment(),
                reason: "insufficient funds".into(),
            },
        ));
        p.apply(&ev(id, checked(FraudDecision::Approved))); // late, out of order
        assert_eq!(p.get(&id).unwrap().status, Status::Declined);
    }

    #[test]
    fn filters_by_account() {
        let mut p = Projection::default();
        p.apply(&ev(Uuid::new_v4(), checked(FraudDecision::Approved)));
        assert_eq!(p.recent(Some("acc_bob"), 10).len(), 1);
        assert_eq!(p.recent(Some("acc_zed"), 10).len(), 0);
    }
}
