// SPDX-License-Identifier: Apache-2.0

//! One failure history per configured URI, local to an installed catalog.

// Design: ADR-0482 (docs/adr/ADR-0482-separate-hive-metastore-connection-failover-from-read-retries.md)
use novarocks_resource_api::ThriftServiceOrigin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

const INITIAL: Duration = Duration::from_millis(50);
const MAX: Duration = Duration::from_secs(60);

pub(crate) struct Endpoint {
    pub origin: ThriftServiceOrigin,
    pub address: String,
    pub host: String,
    health: Mutex<Health>,
}

struct Health {
    last: Option<Instant>,
    delay: Duration,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            last: None,
            delay: INITIAL,
        }
    }
}

impl Endpoint {
    pub fn parse(uri: &str) -> Option<Self> {
        let url = url::Url::parse(uri).ok()?;
        if !uri.starts_with("thrift://") || !url.username().is_empty() || url.password().is_some() {
            return None;
        }
        let host = url.host_str()?;
        let address = format!("{host}:{}", url.port()?);
        let origin = ThriftServiceOrigin::from_selected_address(&address).ok()?;
        Some(Self {
            origin,
            address,
            host: host.trim_matches(['[', ']']).to_owned(),
            health: Mutex::new(Health::default()),
        })
    }

    pub fn success(&self) {
        *self.health.lock().unwrap() = Health::default();
    }

    pub fn failure(&self) {
        let mut state = self.health.lock().unwrap();
        state.last = Some(Instant::now());
        state.delay = (state.delay * 2).min(MAX);
    }

    fn priority(&self, now: Instant) -> (Duration, Option<Instant>) {
        let state = self.health.lock().unwrap();
        let remaining = state.last.map_or(Duration::ZERO, |last| {
            state
                .delay
                .saturating_sub(now.saturating_duration_since(last))
        });
        (remaining, state.last)
    }
}

/// Freeze each key once. The stable sort retains the URI order on ties.
/// Even if all services have failed, a round can start immediately.
pub(crate) fn candidates(endpoints: &[Arc<Endpoint>]) -> Vec<&Arc<Endpoint>> {
    let now = Instant::now();
    let mut ordered = endpoints.iter().collect::<Vec<_>>();
    ordered.sort_by_cached_key(|endpoint| endpoint.priority(now));
    ordered
}

// Only the private scheduler can distinguish a reset from an expired penalty.
#[cfg(test)]
mod tests {
    use super::*;
    fn pair() -> [Arc<Endpoint>; 2] {
        ["thrift://first:9083", "thrift://second:9083"]
            .map(|uri| Arc::new(Endpoint::parse(uri).unwrap()))
    }

    #[tokio::test(start_paused = true)]
    async fn penalties_order_a_round_without_blocking_or_crossing_installations() {
        let first = pair();
        let other = pair();
        let [a, b] = &first;
        assert_eq!(candidates(&first)[0].host, "first");
        a.failure();
        assert_eq!(a.priority(Instant::now()).0, Duration::from_millis(100));
        assert_eq!(candidates(&first)[0].host, "second");
        assert_eq!(candidates(&other)[0].host, "first");
        tokio::time::advance(Duration::from_millis(10)).await;
        b.failure();
        assert_eq!(candidates(&first)[0].host, "first");
        a.failure();
        assert_eq!(candidates(&first)[0].host, "second");
        for _ in 0..12 {
            a.failure();
        }
        assert_eq!(a.priority(Instant::now()).0, Duration::from_secs(60));
        tokio::time::advance(MAX).await;
        assert_eq!(a.priority(Instant::now()).0, Duration::ZERO);
        b.success();
        assert_eq!(candidates(&first)[0].host, "second");
        a.success();
        assert_eq!(candidates(&first)[0].host, "first");
        a.failure();
        assert_eq!(a.priority(Instant::now()).0, Duration::from_millis(100));
    }
}
