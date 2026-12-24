// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//! The wait between an announced shutdown and the ordinary role stop.

use std::future::Future;
use std::time::Duration;

use super::SUPERVISION_POLL_INTERVAL;

/// Returns once an announced shutdown may stop the role. The first grace
/// period lets coordinators observe the announcement and lets placed work
/// arrive. The second lets them collect the final state of that work.
/// The wait for running work has no bound.
pub(super) async fn wait(
    announced: impl Fn() -> bool,
    grace_period: Duration,
    active_node_executions: impl Fn() -> usize,
    work_exit: impl Future<Output = ()>,
) {
    while !announced() {
        tokio::time::sleep(SUPERVISION_POLL_INTERVAL).await;
    }
    let grace_period_ms = grace_period.as_millis() as u64;
    tracing::info!(
        grace_period_ms,
        active_node_executions = active_node_executions(),
        "graceful shutdown started its first grace period"
    );
    tokio::time::sleep(grace_period).await;
    tracing::info!(
        active_node_executions = active_node_executions(),
        "graceful shutdown is waiting for running work to exit"
    );
    work_exit.await;
    tracing::info!(
        grace_period_ms,
        "graceful shutdown started its final grace period"
    );
    tokio::time::sleep(grace_period).await;
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::pin::pin;

    use futures::poll;
    use tokio::sync::Notify;
    use tokio::time::advance;

    use super::*;

    const GRACE: Duration = Duration::from_secs(120);

    #[tokio::test(start_paused = true)]
    async fn grace_periods_surround_the_exit_of_running_work() {
        let (announced, exited) = (Cell::new(false), Notify::new());
        let mut shutdown = pin!(wait(|| announced.get(), GRACE, || 1, exited.notified()));

        // No grace period elapses before the announcement.
        assert!(poll!(&mut shutdown).is_pending());
        advance(GRACE * 10).await;
        assert!(poll!(&mut shutdown).is_pending());
        announced.set(true);
        advance(SUPERVISION_POLL_INTERVAL).await;
        assert!(poll!(&mut shutdown).is_pending());

        // Work that already exited does not shorten the first grace period.
        exited.notify_one();
        advance(GRACE - Duration::from_millis(1)).await;
        assert!(poll!(&mut shutdown).is_pending());
        advance(Duration::from_millis(1)).await;
        assert!(poll!(&mut shutdown).is_pending());

        advance(GRACE - Duration::from_millis(1)).await;
        assert!(poll!(&mut shutdown).is_pending());
        advance(Duration::from_millis(1)).await;
        assert!(poll!(&mut shutdown).is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn running_work_is_awaited_without_a_bound() {
        let exited = Notify::new();
        let mut shutdown = pin!(wait(|| true, GRACE, || 1, exited.notified()));
        assert!(poll!(&mut shutdown).is_pending());
        advance(GRACE).await;
        assert!(poll!(&mut shutdown).is_pending());
        advance(Duration::from_secs(7 * 24 * 60 * 60)).await;
        assert!(poll!(&mut shutdown).is_pending());

        // The final grace period starts when the work exits.
        exited.notify_one();
        assert!(poll!(&mut shutdown).is_pending());
        advance(GRACE - Duration::from_millis(1)).await;
        assert!(poll!(&mut shutdown).is_pending());
        advance(Duration::from_millis(1)).await;
        assert!(poll!(&mut shutdown).is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_grace_period_waits_only_for_running_work() {
        let started = tokio::time::Instant::now();
        wait(|| true, Duration::ZERO, || 0, std::future::ready(())).await;
        assert!(started.elapsed() < SUPERVISION_POLL_INTERVAL);

        let exited = Notify::new();
        let mut shutdown = pin!(wait(|| true, Duration::ZERO, || 1, exited.notified()));
        assert!(poll!(&mut shutdown).is_pending());
        advance(GRACE).await;
        assert!(poll!(&mut shutdown).is_pending());
        exited.notify_one();
        shutdown.await;
    }
}
