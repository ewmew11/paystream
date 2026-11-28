use std::env;

/// Read an environment variable, falling back to a default.
pub fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Kafka bootstrap servers, from `KAFKA_BROKERS`.
pub fn brokers() -> String {
    env_or("KAFKA_BROKERS", "localhost:29092")
}
