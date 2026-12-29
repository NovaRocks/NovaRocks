// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::AdmissionError;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
/// The planning limit in effect for a statement, with the text its
/// configuration shows. A reported timeout repeats that text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanningTimeLimit {
    duration: Duration,
    text: Arc<str>,
}

impl PlanningTimeLimit {
    pub fn new(duration: Duration, text: impl Into<Arc<str>>) -> Self {
        Self {
            duration,
            text: text.into(),
        }
    }

    pub const fn duration(&self) -> Duration {
        self.duration
    }
}

impl std::fmt::Display for PlanningTimeLimit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.text)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CancellationReason {
    ClusterMemory(novarocks_failure_types::ClusterMemoryFailure),
    Requested,
    StatementAbandoned,
    ExplicitKill {
        requester_session: u64,
    },
    ExplicitKillConnection {
        requester_session: u64,
    },
    ClientCancelRequested,
    ClientDisconnected,
    DeadlineExceeded,
    /// One planning segment of the statement reached its own limit.
    PlanningTimeExceeded {
        limit: PlanningTimeLimit,
    },
    CoordinatorDrainDeadlineExceeded,
    ServerShutdown,
}

/// The original caller keeps the detailed SQL error and publication facts.
#[derive(Clone, Debug, Eq, PartialEq, Default)]
pub enum DecisionOutcome {
    #[default]
    Open,
    Sealed,
    Failed(AdmissionError, Instant),
}

#[derive(Default)]
pub(crate) struct DecisionRecord {
    pub admission: crate::StatementAdmission,
    pub outcome: DecisionOutcome,
    pub deadline: Option<Instant>,
    pub planning: Option<(Instant, PlanningTimeLimit)>,
}

impl DecisionRecord {
    pub fn next_deadline(&self) -> Option<Instant> {
        if self.outcome != DecisionOutcome::Open {
            return None;
        }
        self.deadline
            .into_iter()
            .chain(self.planning.as_ref().map(|p| p.0))
            .min()
    }

    pub fn refresh(&mut self, now: Instant) {
        if let Some(at) = self.next_deadline().filter(|at| *at <= now) {
            let reason = match &self.planning {
                Some((_, limit)) if self.deadline != Some(at) => {
                    CancellationReason::PlanningTimeExceeded {
                        limit: limit.clone(),
                    }
                }
                _ => CancellationReason::DeadlineExceeded,
            };
            self.admission.failed(at);
            self.outcome = DecisionOutcome::Failed(AdmissionError::Cancelled(reason), at);
        }
    }

    pub fn decide(&mut self, result: DecisionOutcome, at: Instant) -> bool {
        self.refresh(at);
        if self.outcome != DecisionOutcome::Open {
            return false;
        }
        if let DecisionOutcome::Failed(_, failed) = &result {
            self.admission.failed(*failed);
        }
        self.outcome = result;
        true
    }
}
