/// Server configuration loaded at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Interface to bind, e.g. `0.0.0.0` or `127.0.0.1`.
    pub host: String,
    /// TCP port to bind.
    pub port: u16,
    /// Default tracing filter, used when `RUST_LOG` is not set.
    pub log_level: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 8080,
            log_level: "info".to_string(),
        }
    }
}

impl Config {
    /// `host:port` with IPv6 hosts bracketed, so the result is directly
    /// usable with `TcpListener::bind`.
    pub fn socket_addr(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// A rejected environment value. Parsing fails loudly instead of silently
/// falling back to a default port, which would make a typo'd `PORT` bind the
/// wrong interface.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    pub variable: &'static str,
    pub value: String,
    pub reason: String,
}

impl ConfigError {
    pub fn invalid(
        variable: &'static str,
        value: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            variable,
            value: value.into(),
            reason: reason.into(),
        }
    }
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "invalid {}='{}': {}",
            self.variable, self.value, self.reason
        )
    }
}

impl std::error::Error for ConfigError {}
