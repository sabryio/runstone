use super::{Config, ConfigError};

/// Overrides [`Config::host`].
pub const HOST_VAR: &str = "RUNSTONE_HOST";
/// Overrides [`Config::port`]. `PORT` is honored as a fallback so the binary
/// works unchanged on hosts that inject the conventional variable.
pub const PORT_VAR: &str = "RUNSTONE_PORT";
/// Overrides [`Config::log_level`]. `RUST_LOG` still wins at runtime because
/// [`super::init_logging`] prefers it.
pub const LOG_LEVEL_VAR: &str = "RUNSTONE_LOG_LEVEL";

/// Loads configuration from the process environment.
pub fn load_config() -> Result<Config, ConfigError> {
    load_config_from(|name| std::env::var(name).ok())
}

/// Environment-independent core of [`load_config`] — `lookup` is any
/// name → value function, which makes the parsing rules testable without
/// mutating process-global environment variables.
///
/// Blank values are ignored (treated as unset): container orchestrators
/// routinely inject empty strings for optional variables.
pub fn load_config_from(lookup: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
    let get = |name: &str| {
        lookup(name)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let defaults = Config::default();

    let host = get(HOST_VAR)
        .or_else(|| get("HOST"))
        .unwrap_or(defaults.host);

    let port = match get(PORT_VAR).or_else(|| get("PORT")) {
        Some(raw) => raw
            .parse::<u16>()
            .map_err(|e| ConfigError::invalid(PORT_VAR, raw, e.to_string()))?,
        None => defaults.port,
    };

    let log_level = get(LOG_LEVEL_VAR).unwrap_or(defaults.log_level);

    Ok(Config {
        host,
        port,
        log_level,
    })
}

#[cfg(test)]
mod test {
    use super::*;
    use std::collections::HashMap;

    fn from(pairs: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        load_config_from(|name| map.get(name).cloned())
    }

    #[test]
    fn defaults_when_nothing_is_set() {
        assert_eq!(from(&[]).unwrap(), Config::default());
    }

    #[test]
    fn explicit_variables_win() {
        let config = from(&[
            (HOST_VAR, "127.0.0.1"),
            (PORT_VAR, "9000"),
            (LOG_LEVEL_VAR, "debug"),
        ])
        .unwrap();
        assert_eq!(config.host, "127.0.0.1");
        assert_eq!(config.port, 9000);
        assert_eq!(config.log_level, "debug");
    }

    #[test]
    fn conventional_port_and_host_are_fallbacks() {
        let config = from(&[("PORT", "3000"), ("HOST", "127.0.0.1")]).unwrap();
        assert_eq!(config.port, 3000);
        assert_eq!(config.host, "127.0.0.1");

        // The engine-specific variable takes precedence over the generic one.
        let config = from(&[(PORT_VAR, "4000"), ("PORT", "3000")]).unwrap();
        assert_eq!(config.port, 4000);
    }

    #[test]
    fn blank_values_are_treated_as_unset() {
        let config = from(&[(HOST_VAR, "  "), (PORT_VAR, "")]).unwrap();
        assert_eq!(config, Config::default());
    }

    #[test]
    fn a_bad_port_fails_loudly() {
        let err = from(&[(PORT_VAR, "eighty")]).unwrap_err();
        assert_eq!(err.variable, PORT_VAR);
        assert_eq!(err.value, "eighty");

        let err = from(&[(PORT_VAR, "70000")]).unwrap_err();
        assert_eq!(err.variable, PORT_VAR);
    }

    #[test]
    fn ipv6_hosts_are_bracketed() {
        let config = Config {
            host: "::1".into(),
            port: 8080,
            log_level: "info".into(),
        };
        assert_eq!(config.socket_addr(), "[::1]:8080");
    }
}
