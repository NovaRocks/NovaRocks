// SPDX-License-Identifier: Apache-2.0

//! A logical read owns a single retry count and stopwatch, including
//! get_table_req negotiation. Changing a connection is a separate concern.

// Design: ADR-0482 (docs/adr/ADR-0482-separate-hive-metastore-connection-failover-from-read-retries.md)
use crate::{ErrorKind, MetastoreError, Method, Result, settings::RetryPolicy, transport};
use novarocks_connector_api::connector::ConnectorRequestContext;
use rand::Rng;
use std::time::Duration;
use tokio::time::Instant;

pub(crate) struct Budget {
    start: Instant,
    pub round: u32,
}

fn retryable(method: Method, kind: ErrorKind) -> bool {
    match kind {
        ErrorKind::Connect | ErrorKind::Timeout | ErrorKind::Transport | ErrorKind::Application => {
            true
        }
        ErrorKind::InvalidObject => true,
        // 484 stops on MetaException for get_fields. Other reads do not
        // infer a permission failure by inspecting a remote message.
        ErrorKind::Metastore => method != Method::GetFields,
        ErrorKind::Admission
        | ErrorKind::PermissionDenied
        | ErrorKind::Cancelled
        | ErrorKind::Deadline
        | ErrorKind::UnknownMethod
        | ErrorKind::Missing
        | ErrorKind::InvalidResponse
        | ErrorKind::InvalidRequest
        | ErrorKind::Worker => false,
    }
}

impl Budget {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            round: 1,
        }
    }

    fn delay(&self, policy: &RetryPolicy) -> Option<Duration> {
        if self.round > policy.retries
            || self.start.elapsed().as_secs_f64() * 1000.0 >= policy.limit_ms
        {
            return None;
        }
        // RetryDriver uses Java double arithmetic, a narrowing conversion
        // to int and a uniformly distributed additive jitter in milliseconds.
        let scaled = policy.min_ms as f64 * policy.scale.powf(f64::from(self.round - 1));
        let base = if scaled.is_nan() {
            0
        } else {
            scaled.min(policy.max_ms as f64) as i32
        };
        let jitter = rand::thread_rng().gen_range(0..(base / 10).max(1));
        let millis = base.wrapping_add(jitter).max(0);
        Some(Duration::from_millis(millis as u64))
    }

    pub async fn after_failure(
        &mut self,
        ctx: &ConnectorRequestContext,
        policy: &RetryPolicy,
        error: MetastoreError,
    ) -> Result<()> {
        let Some(endpoint) = error
            .endpoint
            .as_ref()
            .filter(|_| retryable(error.method, error.kind))
        else {
            return Err(error);
        };
        let Some(delay) = self.delay(policy) else {
            return Err(error);
        };
        transport::controlled(ctx, endpoint, error.method, async {
            tokio::time::sleep(delay).await;
            Ok(())
        })
        .await?;
        self.round += 1;
        Ok(())
    }
}

// Check private delay ranges without tying a real network peer to a fake clock.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::Settings;

    #[tokio::test(start_paused = true)]
    async fn defaults_allow_ten_rounds_with_capped_exponential_jitter() {
        let policy =
            Settings::parse(|k| (k == "hive.metastore.uri").then_some("thrift://hms:9083"))
                .unwrap()
                .retry;
        let mut budget = Budget::new();
        for n in 1..=9 {
            let delay = budget.delay(&policy).unwrap();
            let min = if n == 1 { 1000 } else { 2000 };
            assert!((min..min + min / 10).contains(&delay.as_millis()));
            tokio::time::advance(delay).await;
            budget.round += 1;
        }
        assert_eq!(budget.delay(&policy), None);
        assert!(budget.start.elapsed() < Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_failure_after_the_time_limit_ends_further_retries() {
        let policy =
            Settings::parse(|k| (k == "hive.metastore.uri").then_some("thrift://hms:9083"))
                .unwrap()
                .retry;
        let budget = Budget::new();
        tokio::time::advance(Duration::from_millis(29999)).await;
        let delay = budget.delay(&policy).unwrap();
        assert!(delay >= Duration::from_secs(1));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(budget.delay(&policy), None);
    }
}
