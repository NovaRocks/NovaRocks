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

//! FE serving admission owned by the query application.
//!
//! Role orchestration alone drives Ready, Draining, and Stopping.  This type
//! owns the one mutex that makes that transition and session registration
//! linearizable, so an idle connection cannot race a drain into a new session.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde::Serialize;

/// Monotonic, process-local serving state for coordinator workload admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordinatorServingState {
    Starting,
    Ready,
    Draining,
    Stopping,
}

impl CoordinatorServingState {
    pub const fn is_shutting_down(self) -> bool {
        matches!(self, Self::Draining | Self::Stopping)
    }

    pub const fn as_metric_label(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "ready",
            Self::Draining => "draining",
            Self::Stopping => "stopping",
        }
    }

    pub const fn node_state_name(self) -> &'static str {
        match self {
            Self::Starting => "inactive",
            Self::Ready => "active",
            Self::Draining | Self::Stopping => "shutting_down",
        }
    }
}

/// Phase and startup history from the same serving-admission decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatorServingPhase {
    pub state: CoordinatorServingState,
    pub ever_ready: bool,
}

/// Typed rejection before a session can mutate query-application state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoordinatorAdmissionError {
    NotReady { state: CoordinatorServingState },
    Draining,
    Stopping,
}

/// Read-only facts needed by role-local serving management observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatorServingAdmissionSnapshot {
    pub state: CoordinatorServingState,
    pub rejected_sessions: u64,
    pub drain_started_at: Option<SystemTime>,
    pub drain_deadline: Option<SystemTime>,
}

struct Inner {
    phase: CoordinatorServingPhase,
    rejected_sessions: u64,
    drain_started_at: Option<SystemTime>,
    drain_deadline: Option<SystemTime>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            phase: CoordinatorServingPhase {
                state: CoordinatorServingState::Starting,
                ever_ready: false,
            },
            rejected_sessions: 0,
            drain_started_at: None,
            drain_deadline: None,
        }
    }
}

/// The process-runtime owner of session admission across a coordinator drain.
#[derive(Clone, Default)]
pub struct CoordinatorServingAdmission {
    inner: Arc<Mutex<Inner>>,
}

impl CoordinatorServingAdmission {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> CoordinatorServingAdmissionSnapshot {
        let inner = self
            .inner
            .lock()
            .expect("coordinator serving admission lock poisoned");
        CoordinatorServingAdmissionSnapshot {
            state: inner.phase.state,
            rejected_sessions: inner.rejected_sessions,
            drain_started_at: inner.drain_started_at,
            drain_deadline: inner.drain_deadline,
        }
    }

    pub fn phase(&self) -> CoordinatorServingPhase {
        self.inner
            .lock()
            .expect("coordinator serving admission lock poisoned")
            .phase
    }

    /// Returns the current rejection without mutating admission accounting.
    pub fn admission_error(&self) -> Option<CoordinatorAdmissionError> {
        let state = self.phase().state;
        (state != CoordinatorServingState::Ready).then_some(admission_error(state))
    }

    /// Opens admission after the role's exact startup barrier has completed.
    pub fn mark_ready(&self) -> Result<(), CoordinatorAdmissionError> {
        self.mark_ready_with(|| Ok(()), std::convert::identity)
    }

    /// Publishes Ready and startup history after opening the prerequisite
    /// role-owned Root admission under the same serving-admission lock.
    /// Neither callback may reenter this owner.
    pub fn mark_ready_with<E>(
        &self,
        open_roots: impl FnOnce() -> Result<(), E>,
        reject: impl FnOnce(CoordinatorAdmissionError) -> E,
    ) -> Result<(), E> {
        let mut inner = self
            .inner
            .lock()
            .expect("coordinator serving admission lock poisoned");
        match inner.phase.state {
            CoordinatorServingState::Starting => {
                open_roots()?;
                inner.phase = CoordinatorServingPhase {
                    state: CoordinatorServingState::Ready,
                    ever_ready: true,
                };
                Ok(())
            }
            CoordinatorServingState::Ready => open_roots(),
            state => Err(reject(admission_error(state))),
        }
    }

    /// Atomically closes session admission and fixes the first drain deadline.
    pub fn begin_drain(&self, timeout: Duration) -> CoordinatorServingState {
        self.begin_drain_at(SystemTime::now(), timeout)
    }

    pub fn begin_drain_at(
        &self,
        started: SystemTime,
        timeout: Duration,
    ) -> CoordinatorServingState {
        let mut inner = self
            .inner
            .lock()
            .expect("coordinator serving admission lock poisoned");
        if inner.phase.state == CoordinatorServingState::Ready {
            inner.phase.state = CoordinatorServingState::Draining;
            inner.drain_started_at = Some(started);
            inner.drain_deadline = Some(started + timeout);
        }
        inner.phase.state
    }

    /// Closes admission permanently during role teardown.
    pub fn mark_stopping(&self) {
        self.inner
            .lock()
            .expect("coordinator serving admission lock poisoned")
            .phase
            .state = CoordinatorServingState::Stopping;
    }

    /// Runs registration under the same lock as drain closure.
    pub fn register_session<T>(
        &self,
        registration: impl FnOnce() -> T,
    ) -> Result<T, CoordinatorAdmissionError> {
        let mut inner = self
            .inner
            .lock()
            .expect("coordinator serving admission lock poisoned");
        match inner.phase.state {
            CoordinatorServingState::Ready => Ok(registration()),
            state => {
                inner.rejected_sessions = inner.rejected_sessions.saturating_add(1);
                Err(admission_error(state))
            }
        }
    }
}

fn admission_error(state: CoordinatorServingState) -> CoordinatorAdmissionError {
    match state {
        CoordinatorServingState::Draining => CoordinatorAdmissionError::Draining,
        CoordinatorServingState::Stopping => CoordinatorAdmissionError::Stopping,
        state => CoordinatorAdmissionError::NotReady { state },
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{CoordinatorAdmissionError, CoordinatorServingAdmission, CoordinatorServingState};

    #[test]
    fn session_registration_is_closed_by_the_same_linearization_domain_as_drain() {
        let admission = CoordinatorServingAdmission::new();
        admission.mark_ready().expect("mark ready");
        assert_eq!(admission.register_session(|| 7), Ok(7));
        assert_eq!(
            admission.begin_drain(Duration::from_secs(1)),
            CoordinatorServingState::Draining
        );
        assert_eq!(
            admission.register_session(|| 8),
            Err(CoordinatorAdmissionError::Draining)
        );
        assert_eq!(admission.snapshot().rejected_sessions, 1);
    }

    #[test]
    fn ready_is_one_way_and_first_drain_deadline_is_retained() {
        let admission = CoordinatorServingAdmission::new();
        admission.mark_ready().expect("mark ready");
        admission.begin_drain(Duration::from_secs(1));
        let first = admission.snapshot();
        admission.begin_drain(Duration::from_secs(60));
        assert_eq!(admission.snapshot().drain_deadline, first.drain_deadline);
        assert_eq!(
            admission.mark_ready(),
            Err(CoordinatorAdmissionError::Draining)
        );
    }
}
