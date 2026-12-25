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

//! Consecutive failures of one relay's Root reads.

use super::fetch_report;
use crate::coordination::RootResultFetchFailure;
use novarocks_coordination_types::{ErrorWindow, MonotonicInstant, RetryVerdict};
use novarocks_execution_types::TaskIdentity;
use novarocks_logical_execution::input::FailureReport;
use novarocks_observation_markers::COORDINATOR_ROOT_READ_RECOVERED;
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    num::NonZeroU64,
    time::Duration,
};
use tokio::time::Instant;

pub(super) struct ReadErrors {
    root: TaskIdentity,
    began: Instant,
    window: ErrorWindow<RootResultFetchFailure>,
}

impl ReadErrors {
    pub(super) fn new(root: TaskIdentity, window: Duration) -> Self {
        Self {
            root,
            began: Instant::now(),
            window: ErrorWindow::new(window),
        }
    }

    /// When to ask for `wanted` again, or the failure that ends the relay.
    pub(super) fn failed(
        &mut self,
        wanted: Option<NonZeroU64>,
        failure: RootResultFetchFailure,
    ) -> Result<Instant, FailureReport> {
        if !failure.is_retryable() {
            return Err(fetch_report(failure));
        }
        let failures = self.window.streak().map_or(1, |streak| streak.count + 1);
        let now = self.now();
        match self
            .window
            .failed(now, failure.clone(), self.jitter(failures))
        {
            RetryVerdict::RetryAt(at) => Ok(self.began + at.since_origin()),
            RetryVerdict::GiveUp => {
                if let Some(streak) = self.window.streak() {
                    tracing::warn!(
                        execution_id = self.execution_id(),
                        stage = self.root.stage_id().get(),
                        task = self.root.task_id().get(),
                        backend = %self.root.worker_process_id(),
                        sequence = wanted.map_or(0, NonZeroU64::get),
                        failures = streak.count,
                        elapsed_ms = now.saturating_duration_since(streak.first_at).as_millis(),
                        fact = ?failure.input().fact(),
                        "Root reads kept failing past their error window"
                    );
                }
                Err(fetch_report(failure))
            }
        }
    }

    pub(super) fn recovered(&mut self, wanted: Option<NonZeroU64>) {
        let Some(streak) = self.window.recovered() else {
            return;
        };
        tracing::info!(
            "{COORDINATOR_ROOT_READ_RECOVERED} execution_id={} stage={} task={} backend={} sequence={} failures={} elapsed_ms={}",
            self.execution_id(),
            self.root.stage_id().get(),
            self.root.task_id().get(),
            self.root.worker_process_id(),
            wanted.map_or(0, NonZeroU64::get),
            streak.count,
            self.now()
                .saturating_duration_since(streak.first_at)
                .as_millis(),
        );
    }

    fn execution_id(&self) -> String {
        let execution = self.root.query_execution_id();
        format!(
            "{}:{}:{}",
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get()
        )
    }

    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(self.began.elapsed())
    }

    /// Spreads relays that lost the same Worker without a random source.
    fn jitter(&self, failures: u64) -> u64 {
        let mut hasher = DefaultHasher::new();
        (self.root, failures).hash(&mut hasher);
        hasher.finish()
    }
}
