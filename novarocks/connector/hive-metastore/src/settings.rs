// SPDX-License-Identifier: Apache-2.0

//! Decode the shared metastore properties from a role-local catalog.
//! Do not retain the source map or echo property values in diagnostics.

// Design: ADR-0482 (docs/adr/ADR-0482-separate-hive-metastore-connection-failover-from-read-retries.md)
use crate::endpoints::Endpoint;
use novarocks_config_value::{parse_duration, parse_list};
use std::{fmt, sync::Arc, time::Duration};

pub(crate) const URI: &str = "hive.metastore.uri";
const AUTH: &str = "hive.metastore.authentication.type";
const CATALOG: &str = "hive.metastore.thrift.catalog-name";
const CONNECT: &str = "hive.metastore.thrift.client.connect-timeout";
const READ: &str = "hive.metastore.thrift.client.read-timeout";
const RETRIES: &str = "hive.metastore.thrift.client.max-retries";
const MIN: &str = "hive.metastore.thrift.client.min-backoff-delay";
const MAX: &str = "hive.metastore.thrift.client.max-backoff-delay";
const SCALE: &str = "hive.metastore.thrift.client.backoff-scale-factor";
const TIME: &str = "hive.metastore.thrift.client.max-retry-time";

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct ConfigurationError {
    pub property: &'static str,
    pub reason: &'static str,
}

impl ConfigurationError {
    pub(crate) fn new(property: &'static str, reason: &'static str) -> Self {
        Self { property, reason }
    }
}

impl fmt::Display for ConfigurationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.property, self.reason)
    }
}
impl std::error::Error for ConfigurationError {}

pub(crate) struct RetryPolicy {
    pub retries: u32,
    pub scale: f64,
    pub min_ms: u64,
    pub max_ms: u64,
    pub limit_ms: f64,
}

pub(crate) struct Settings {
    pub endpoints: Vec<Arc<Endpoint>>,
    pub tls: Option<Arc<rustls::ClientConfig>>,
    pub user: Option<String>,
    pub catalog: Option<String>,
    pub connect: Option<Duration>,
    pub read: Option<Duration>,
    pub retry: RetryPolicy,
}

impl Settings {
    pub fn parse<'a>(get: impl Fn(&str) -> Option<&'a str>) -> Result<Self, ConfigurationError> {
        Self::parse_for_role(get, true)
    }

    pub(crate) fn parse_for_role<'a>(
        get: impl Fn(&str) -> Option<&'a str>,
        coordinator: bool,
    ) -> Result<Self, ConfigurationError> {
        let invalid_uri =
            ConfigurationError::new(URI, "expected a list of thrift://host:port endpoints");
        let endpoints = parse_list(get(URI).ok_or(invalid_uri)?)
            .into_iter()
            .map(|uri| Endpoint::parse(uri).map(Arc::new).ok_or(invalid_uri))
            .collect::<Result<Vec<_>, _>>()?;
        if endpoints.is_empty() {
            return Err(invalid_uri);
        }
        if get(AUTH).is_some_and(|s| !s.trim().eq_ignore_ascii_case("NONE")) {
            return Err(ConfigurationError::new(
                AUTH,
                "only NONE authentication is supported",
            ));
        }
        let catalog = get(CATALOG).map(str::to_owned);
        if catalog
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.contains('#'))
        {
            return Err(ConfigurationError::new(CATALOG, "invalid HMS catalog name"));
        }
        let duration = |key, default| {
            parse_duration(get(key).unwrap_or(default))
                .map_err(|_| ConfigurationError::new(key, "expected an Airlift duration"))
        };
        let ms = |key, default| {
            duration(key, default)?
                .round_millis()
                .map_err(|_| ConfigurationError::new(key, "duration does not fit in milliseconds"))
        };
        let socket = |key| -> Result<Option<Duration>, ConfigurationError> {
            let value = ms(key, "10s")?;
            // 484 converts to int milliseconds. A zero socket timeout disables
            // this timer; the original operation still has its own deadline.
            i32::try_from(value).map_err(|_| {
                ConfigurationError::new(key, "timeout exceeds signed 32-bit milliseconds")
            })?;
            Ok((value != 0).then(|| Duration::from_millis(value)))
        };
        let retries = get(RETRIES)
            .unwrap_or("9")
            .parse::<i32>()
            .ok()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or(ConfigurationError::new(
                RETRIES,
                "expected a nonnegative integer",
            ))?;
        let scale = get(SCALE).unwrap_or("2").parse::<f64>().map_err(|_| {
            ConfigurationError::new(SCALE, "expected a floating-point scale factor")
        })?;
        Ok(Self {
            endpoints,
            tls: if coordinator {
                crate::tls::prepare(&get)?
            } else {
                crate::tls::enabled(&get)?;
                None
            },
            user: get("hive.metastore.username")
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            catalog,
            connect: socket(CONNECT)?,
            read: socket(READ)?,
            retry: RetryPolicy {
                retries,
                scale,
                min_ms: ms(MIN, "1s")?,
                max_ms: ms(MAX, "2s")?,
                limit_ms: duration(TIME, "30s")?.millis(),
            },
        })
    }
}

// Inspect the decoded time units before they drive network operations.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_match_airlift_conversion_and_preserve_order_and_identity() {
        let s = Settings::parse(|key| match key {
            URI => Some("thrift://Primary:9083, thrift://[::1]:9084"),
            "hive.metastore.username" => Some("lake_reader"),
            _ => None,
        })
        .unwrap();
        assert_eq!(s.endpoints[0].origin.as_str(), "thrift://primary:9083");
        assert_eq!(s.endpoints[1].host, "::1");
        assert_eq!(s.endpoints[1].address, "[::1]:9084");
        assert_eq!(s.user.as_deref(), Some("lake_reader"));
        assert_eq!(s.connect, Some(Duration::from_secs(10)));
        assert_eq!(s.read, s.connect);
        assert_eq!(
            (
                s.retry.retries,
                s.retry.scale,
                s.retry.min_ms,
                s.retry.max_ms,
                s.retry.limit_ms
            ),
            (9, 2.0, 1000, 2000, 30000.0)
        );
        let s = Settings::parse(|key| match key {
            URI => Some("thrift://localhost:1"),
            READ => Some("0.4ms"),
            CONNECT => Some("0.5ms"),
            "hive.metastore.username" => Some(""),
            _ => None,
        })
        .unwrap();
        assert_eq!(s.read, None);
        assert_eq!(s.connect, Some(Duration::from_millis(1)));
        assert_eq!(s.user, None);
    }

    #[test]
    fn invalid_catalog_properties_name_the_key_without_echoing_values() {
        for (key, value) in [
            (URI, ""),
            (URI, "thrift://hms"),
            (URI, "https://hms:9083"),
            (URI, "thrift://hms:9083,thrift://bad@name:9090"),
            (RETRIES, "-1"),
            (AUTH, "KERBEROS"),
            (READ, "2147483648ms"),
            (CONNECT, "missing-unit"),
        ] {
            let err = Settings::parse(|k| {
                if k == key {
                    Some(value)
                } else if k == URI {
                    Some("thrift://ok:9083")
                } else {
                    None
                }
            })
            .err()
            .unwrap();
            assert_eq!(err.property, key);
            assert!(!err.to_string().contains("bad@name"));
        }
    }
}
