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
//! One statement's wait for active workers.

use std::{
    fmt,
    num::NonZeroU32,
    sync::{Arc, Once, OnceLock},
    time::Duration,
};

use novarocks_config_value::{DurationValue, ValueParseFailure, parse_duration};
use novarocks_failure_types::{FailureFact, FailureProjection, SharedFailureCause};
use novarocks_observation_markers::STATEMENT_WORKER_WAIT_STARTED;
use novarocks_query_admission::CancellationReason as WorkCancellationReason;
use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};

use crate::{
    cancellation::{QueryCancellationReason, QueryCancellationView},
    execution_error::QueryFailureReason,
    session_error::{QueryServiceError, QueryServiceErrorKind},
    session_outcome::{cancellation_error, governed_cancellation_error},
};
use novarocks_coordination::{WorkerTopologyError, WorkerTopologyService};

/// Shared topology fixture for this crate's white-box tests and other crates.
#[cfg(any(test, feature = "test-support"))]
pub mod testkit;

/// Session settings of the wait. A deployment supplies their defaults.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerWaitPolicy {
    required: NonZeroU32,
    max_wait: Duration,
    max_wait_text: Arc<str>,
}

impl WorkerWaitPolicy {
    pub fn new(required: NonZeroU32, max_wait: DurationValue) -> Result<Self, ValueParseFailure> {
        Ok(Self {
            required,
            max_wait: Duration::from_millis(max_wait.round_millis()?),
            max_wait_text: max_wait.canonical_text().into(),
        })
    }

    pub const fn required(&self) -> NonZeroU32 {
        self.required
    }

    pub const fn max_wait(&self) -> Duration {
        self.max_wait
    }

    /// The canonical text of the original duration, as shown to clients.
    pub fn max_wait_text(&self) -> &str {
        &self.max_wait_text
    }

    pub fn with_required(self, required: NonZeroU32) -> Self {
        Self { required, ..self }
    }

    pub fn with_max_wait(self, max_wait: DurationValue) -> Result<Self, ValueParseFailure> {
        Self::new(self.required, max_wait)
    }
}

impl Default for WorkerWaitPolicy {
    fn default() -> Self {
        parse_duration("5m")
            .and_then(|max_wait| Self::new(NonZeroU32::MIN, max_wait))
            .expect("the Trino default wait is a valid duration")
    }
}

/// How many workers a caller needs before it may continue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerRequirement {
    /// The number required by the session.
    Configured,
    /// One worker, for queries that read no ordinary table.
    One,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerWaitError {
    Cancelled(QueryCancellationReason),
    StatementDeadline,
    Insufficient {
        max_wait: Arc<str>,
        required: NonZeroU32,
        active: u32,
    },
    Topology(WorkerTopologyError),
    TopologyChangesClosed,
}

impl fmt::Display for WorkerWaitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled(reason) => {
                write!(
                    f,
                    "query cancelled while waiting for active workers: {reason:?}"
                )
            }
            Self::StatementDeadline => {
                f.write_str("query deadline exceeded while waiting for active workers")
            }
            Self::Insufficient {
                max_wait,
                required,
                active,
            } => write!(
                f,
                "Insufficient active worker nodes. Waited {max_wait} for at least {required} workers, but only {active} workers are active"
            ),
            Self::Topology(error) => error.fmt(f),
            Self::TopologyChangesClosed => f.write_str(
                "backend topology change stream closed while waiting for active workers",
            ),
        }
    }
}

impl std::error::Error for WorkerWaitError {}

impl FailureProjection for WorkerWaitError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Cancelled(_) => QueryFailureReason::Cancelled,
            Self::StatementDeadline => QueryFailureReason::DeadlineExceeded,
            Self::Insufficient { .. } => QueryFailureReason::InsufficientWorkers,
            Self::Topology(_) | Self::TopologyChangesClosed => {
                QueryFailureReason::PreparationFailed
            }
        }
        .failure_fact()
    }
}

impl From<WorkerWaitError> for QueryServiceError {
    fn from(error: WorkerWaitError) -> Self {
        match error {
            WorkerWaitError::Cancelled(reason) => cancellation_error(reason),
            WorkerWaitError::StatementDeadline => {
                governed_cancellation_error(WorkCancellationReason::DeadlineExceeded)
            }
            error @ WorkerWaitError::Insufficient { .. } => {
                Self::from_failure_cause(SharedFailureCause::new(error))
            }
            WorkerWaitError::Topology(error) => {
                Self::new(QueryServiceErrorKind::Internal, error.to_string())
            }
            error @ WorkerWaitError::TopologyChangesClosed => {
                Self::new(QueryServiceErrorKind::Unavailable, error.to_string())
            }
        }
    }
}

/// The single worker wait of one statement, shared by all of its contexts.
/// The first sufficient count settles every present and later call. A failure
/// is not kept, because it ends the statement.
pub struct StatementWorkers {
    topology: WorkerTopologyService,
    policy: WorkerWaitPolicy,
    deadline: Option<Instant>,
    cancellation: QueryCancellationView,
    started: OnceLock<Instant>,
    observed: watch::Sender<Option<NonZeroU32>>,
    start_logged: Once,
    end_logged: Once,
}

impl StatementWorkers {
    pub fn new(
        topology: WorkerTopologyService,
        policy: WorkerWaitPolicy,
        deadline: Option<std::time::Instant>,
        cancellation: QueryCancellationView,
    ) -> Self {
        Self {
            topology,
            policy,
            deadline: deadline.map(Instant::from_std),
            cancellation,
            started: OnceLock::new(),
            observed: watch::Sender::new(None),
            start_logged: Once::new(),
            end_logged: Once::new(),
        }
    }

    /// Wait until enough workers are active and return their number. The caller
    /// must not hold a lock or occupy a CPU job.
    pub async fn ready(&self, need: WorkerRequirement) -> Result<NonZeroU32, WorkerWaitError> {
        if let Some(count) = *self.observed.borrow() {
            return Ok(count);
        }
        let required = match need {
            WorkerRequirement::Configured => self.policy.required,
            WorkerRequirement::One => NonZeroU32::MIN,
        };
        let started = *self.started.get_or_init(Instant::now);
        let mut active = 0;
        let result = self.wait(required, started, &mut active).await;
        if self.start_logged.is_completed() {
            self.end_logged.call_once(|| {
                tracing::info!(
                    "Statement worker wait ended query_id={} required={required} active={active} waited_ms={} sufficient={}",
                    self.query_id(),
                    started.elapsed().as_millis(),
                    result.is_ok(),
                );
            });
        }
        result
    }

    /// The current number of active workers, without waiting.
    pub fn current(&self) -> Result<Option<NonZeroU32>, WorkerTopologyError> {
        self.active_workers().map(NonZeroU32::new)
    }

    async fn wait(
        &self,
        required: NonZeroU32,
        started: Instant,
        active: &mut u32,
    ) -> Result<NonZeroU32, WorkerWaitError> {
        // An unrepresentable limit can never be reached.
        let limit = started.checked_add(self.policy.max_wait);
        // Subscribe before the first read, so that a change between the read
        // and the wait stays pending on these receivers.
        let mut observed = self.observed.subscribe();
        let mut changes = self.topology.subscribe_changes();
        let mut waiting = None;
        loop {
            if let Some(reason) = self.cancellation.reason() {
                return Err(WorkerWaitError::Cancelled(reason));
            }
            if self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                return Err(WorkerWaitError::StatementDeadline);
            }
            if let Some(count) = *observed.borrow_and_update() {
                *active = count.get();
                return Ok(count);
            }
            *active = self.active_workers().map_err(WorkerWaitError::Topology)?;
            if let Some(count) = NonZeroU32::new(*active).filter(|count| *count >= required) {
                return Ok(self.settle(count));
            }
            self.start_logged.call_once(|| {
                tracing::info!(
                    "{STATEMENT_WORKER_WAIT_STARTED} query_id={} required={required} active={active} max_wait={}",
                    self.query_id(),
                    self.policy.max_wait_text,
                );
            });
            if limit.is_some_and(|limit| Instant::now() >= limit) {
                return Err(WorkerWaitError::Insufficient {
                    max_wait: Arc::clone(&self.policy.max_wait_text),
                    required,
                    active: *active,
                });
            }
            waiting = waiting.or_else(|| {
                let statement = self.cancellation.decision()?;
                Some(statement.progress.wait_for_workers())
            });
            tokio::select! {
                biased;
                reason = self.cancellation.cancelled() => {
                    return Err(WorkerWaitError::Cancelled(reason));
                }
                () = reach(self.deadline) => {}
                () = reach(limit) => {}
                _ = observed.changed() => {}
                changed = changes.changed() => {
                    changed.map_err(|_| WorkerWaitError::TopologyChangesClosed)?;
                }
            }
        }
    }

    /// Keep the first sufficient count, so that every caller uses one number.
    fn settle(&self, count: NonZeroU32) -> NonZeroU32 {
        let mut settled = count;
        self.observed.send_if_modified(|observed| match observed {
            Some(first) => {
                settled = *first;
                false
            }
            None => {
                *observed = Some(count);
                true
            }
        });
        settled
    }

    fn active_workers(&self) -> Result<u32, WorkerTopologyError> {
        let active = self.topology.snapshot()?.targets().len();
        Ok(u32::try_from(active).unwrap_or(u32::MAX))
    }

    fn query_id(&self) -> &str {
        self.cancellation
            .decision()
            .map_or("none", |decision| decision.query_id())
    }
}

async fn reach(instant: Option<Instant>) {
    match instant {
        Some(instant) => sleep_until(instant).await,
        None => std::future::pending().await,
    }
}
