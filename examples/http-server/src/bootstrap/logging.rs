use super::Config;
use tracing_subscriber::EnvFilter;

/// Initialize tracing subscriber with configured log level
pub fn init_logging(config: &Config) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&config.log_level));

    tracing_subscriber::fmt().with_env_filter(filter).init();
}
