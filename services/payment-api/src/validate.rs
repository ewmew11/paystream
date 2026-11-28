use std::hash::{DefaultHasher, Hash, Hasher};

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, Hash)]
pub struct CreatePayment {
    pub from_account: String,
    pub to_account: String,
    /// Amount in minor units (e.g. cents). `1250` = 12.50.
    pub amount_minor: i64,
    pub currency: String,
    #[serde(default)]
    pub description: String,
}

/// Largest single payment the API accepts: 1,000,000.00.
pub const MAX_AMOUNT_MINOR: i64 = 100_000_000;

fn valid_account(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl CreatePayment {
    /// Returns every validation problem at once, not just the first.
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();
        if !valid_account(&self.from_account) {
            errors.push("from_account must be 1-64 characters of [A-Za-z0-9_]".into());
        }
        if !valid_account(&self.to_account) {
            errors.push("to_account must be 1-64 characters of [A-Za-z0-9_]".into());
        }
        if !(1..=MAX_AMOUNT_MINOR).contains(&self.amount_minor) {
            errors.push(format!(
                "amount_minor must be between 1 and {MAX_AMOUNT_MINOR}"
            ));
        }
        if !(self.currency.len() == 3 && self.currency.chars().all(|c| c.is_ascii_uppercase())) {
            errors.push("currency must be an ISO 4217 code like USD".into());
        }
        if self.description.len() > 140 {
            errors.push("description must be at most 140 characters".into());
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    /// Fingerprint used to detect an idempotency key reused with a different body.
    pub fn fingerprint(&self) -> u64 {
        let mut h = DefaultHasher::new();
        self.hash(&mut h);
        h.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(amount: i64, currency: &str) -> CreatePayment {
        CreatePayment {
            from_account: "acc_alice".into(),
            to_account: "acc_bob".into(),
            amount_minor: amount,
            currency: currency.into(),
            description: "lunch".into(),
        }
    }

    #[test]
    fn accepts_valid_request() {
        assert!(req(1250, "USD").validate().is_ok());
    }

    #[test]
    fn collects_all_errors() {
        assert_eq!(req(0, "usd").validate().unwrap_err().len(), 2);
    }

    #[test]
    fn fingerprint_changes_with_body() {
        assert_eq!(req(1, "USD").fingerprint(), req(1, "USD").fingerprint());
        assert_ne!(req(1, "USD").fingerprint(), req(2, "USD").fingerprint());
    }
}
