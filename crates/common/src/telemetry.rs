use tracing_subscriber::{EnvFilter, fmt};

/// Initialise structured logging. Set `LOG_FORMAT=json` for JSON lines and
/// `RUST_LOG` to control levels (default `info`).
pub fn init(service: &'static str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if std::env::var("LOG_FORMAT").as_deref() == Ok("json") {
        fmt().with_env_filter(filter).json().init();
    } else {
        fmt().with_env_filter(filter).init();
    }
    tracing::info!(service, "starting");
}
