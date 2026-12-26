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

//! Memory intervention on the original installed computation.

use super::{
    Arc, Instant, LogicalExecutionRuntimeRegistryHandle, LogicalExecutionRuntimeReservation, Mutex,
    QueryId, RegistryEntry,
};
use crate::{session_control::StatementMemoryControl, sql::session::ClusterMemoryLimits};
use novarocks_coordination_types::{ClusterMemoryFailure, QueryExecutionError};
use novarocks_workload_control::{WorkCancellationRequestOutcome, WorkError};
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug)]
pub struct MemoryCandidate {
    pub query: QueryId,
    pub generation: u64,
    pub limits: ClusterMemoryLimits,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryEnd {
    Business {
        at: Instant,
        failure: Option<ClusterMemoryFailure>,
    },
    Supervised,
}

/// Survives immediate registry retirement without retaining any Work.
#[derive(Clone, Debug)]
pub struct MemoryEndObservation(Arc<OnceLock<MemoryEnd>>);

impl MemoryEndObservation {
    pub fn get(&self) -> Option<MemoryEnd> {
        self.0.get().copied()
    }
}

#[derive(Debug)]
pub enum MemoryRequest {
    Requested(MemoryEndObservation),
    AlreadyRequested,
    Sealed,
    Withdrawn,
    Failed {
        error: WorkError,
        recorded: Option<novarocks_workload_control::CancellationReason>,
    },
}

#[derive(Clone)]
pub(super) struct MemoryTarget {
    control: Arc<Mutex<Option<StatementMemoryControl>>>,
    end: MemoryEndObservation,
}

/// The original host reports the first business conclusion or irreversible
/// supervision takeover before handing effects to another computation.
#[derive(Clone)]
pub struct MemoryConclusion(MemoryTarget, Arc<MemoryFailureCounts>);

/// Count actual decisions even when the registration retires before the next
/// sample. No list of previously submitted limit requests is retained.
#[derive(Default)]
pub(super) struct MemoryFailureCounts {
    user: super::AtomicU64,
    total: super::AtomicU64,
    pressure: super::AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub struct MemoryFailureTotals {
    pub user: u64,
    pub total: u64,
    pub pressure: u64,
}

impl MemoryConclusion {
    #[cfg(test)]
    pub(super) fn delivery_excluded(&self) -> bool {
        self.0.control.try_lock().is_err()
    }

    pub fn finish(&self, error: Option<&QueryExecutionError>) {
        self.withdraw(MemoryEnd::Business {
            at: Instant::now(),
            failure: error
                .and_then(QueryExecutionError::execution_failure)
                .and_then(|i| i.cluster_memory_failure()),
        });
    }

    pub fn supervised(&self) {
        self.withdraw(MemoryEnd::Supervised);
    }

    fn withdraw(&self, outcome: MemoryEnd) {
        let original = {
            let mut slot = self.0.control.lock().unwrap();
            let Some(original) = slot.take() else { return };
            self.0
                .end
                .0
                .set(outcome)
                .expect("first original conclusion");
            original
        };
        drop(original);
        if let MemoryEnd::Business {
            failure: Some(reason),
            ..
        } = outcome
        {
            match reason {
                ClusterMemoryFailure::UserLimit(_) => &self.1.user,
                ClusterMemoryFailure::TotalLimit(_) => &self.1.total,
                ClusterMemoryFailure::Pressure => &self.1.pressure,
            }
            .fetch_add(1, super::Ordering::Relaxed);
        }
    }
}

impl LogicalExecutionRuntimeReservation {
    pub(in crate::coordination) fn bind_memory(
        &mut self,
        control: Option<StatementMemoryControl>,
    ) -> Option<MemoryConclusion> {
        let target = MemoryTarget {
            control: Arc::new(Mutex::new(Some(control?))),
            end: MemoryEndObservation(Arc::default()),
        };
        self.memory = Some(target.clone());
        Some(MemoryConclusion(
            target,
            self.registry.inner.memory_failures.clone(),
        ))
    }
}

impl LogicalExecutionRuntimeRegistryHandle {
    pub fn memory_failure_totals(&self) -> MemoryFailureTotals {
        let counts = &self.inner.memory_failures;
        MemoryFailureTotals {
            user: counts.user.load(super::Ordering::Relaxed),
            total: counts.total.load(super::Ordering::Relaxed),
            pressure: counts.pressure.load(super::Ordering::Relaxed),
        }
    }

    pub fn memory_candidates(&self, deployment: ClusterMemoryLimits) -> Vec<MemoryCandidate> {
        // No registry lock across per-registration exclusion or Root calls.
        let installed: Vec<_> = self
            .lock()
            .entries
            .iter()
            .filter_map(|(&query, entry)| {
                let RegistryEntry::RuntimeInstalled(entry) = entry else {
                    return None;
                };
                Some((query, entry.registration.generation, entry.memory.clone()?))
            })
            .collect();
        installed
            .into_iter()
            .filter_map(|(query, generation, target)| {
                let slot = target.control.lock().unwrap();
                let control = slot.as_ref()?;
                control
                    .cancellation
                    .accepts_request()
                    .then_some(MemoryCandidate {
                        query,
                        generation,
                        limits: control.limits.unwrap_or(deployment),
                    })
            })
            .collect()
    }

    /// Only a still-installed candidate of the original generation can
    /// participate in an exclusive probe window. Its statement is known
    /// before the first attempt starts. Never return another Root's token.
    #[cfg(novarocks_dev_controls)]
    pub fn memory_candidates_belong_to(
        &self,
        candidates: &[MemoryCandidate],
        participants: &[crate::session_control::StatementToken],
    ) -> bool {
        let mut targets = vec![];
        {
            let state = self.lock();
            for candidate in candidates {
                let Some(RegistryEntry::RuntimeInstalled(entry)) =
                    state.entries.get(&candidate.query)
                else {
                    continue; // The original has already retired.
                };
                if entry.registration.generation != candidate.generation {
                    return false;
                }
                if let Some(target) = &entry.memory {
                    targets.push(target.clone());
                }
            }
        }
        targets.into_iter().all(|target| {
            let slot = target.control.lock().unwrap();
            slot.as_ref().is_none_or(|control| {
                control
                    .statement_token()
                    .is_some_and(|token| participants.contains(&token))
            })
        })
    }

    pub fn request_memory_failure(
        &self,
        candidate: MemoryCandidate,
        failure: ClusterMemoryFailure,
        still_current: impl FnOnce() -> bool,
    ) -> MemoryRequest {
        let target = {
            let state = self.lock();
            let Some(RegistryEntry::RuntimeInstalled(entry)) = state.entries.get(&candidate.query)
            else {
                return MemoryRequest::Withdrawn;
            };
            if entry.registration.generation != candidate.generation {
                return MemoryRequest::Withdrawn;
            }
            let Some(target) = entry.memory.clone() else {
                return MemoryRequest::Withdrawn;
            };
            target
        };
        // Ready and failure delivery must acquire this same slot first.
        // Only the original statement port can validate its own generation.
        let slot = target.control.lock().unwrap();
        let Some(control) = slot.clone() else {
            return MemoryRequest::Withdrawn;
        };
        if !still_current() {
            return MemoryRequest::Withdrawn;
        }
        match control.request(
            failure,
            crate::session_control::StatementRequestGuard { _original: slot },
        ) {
            Ok(Some(WorkCancellationRequestOutcome::Requested)) => {
                MemoryRequest::Requested(target.end)
            }
            Ok(Some(WorkCancellationRequestOutcome::AlreadyRequested(_))) => {
                MemoryRequest::AlreadyRequested
            }
            Ok(Some(WorkCancellationRequestOutcome::SuccessSealed)) => MemoryRequest::Sealed,
            Ok(None) => MemoryRequest::Withdrawn,
            Err(error) => MemoryRequest::Failed {
                error,
                recorded: control.cancellation.recorded_reason(),
            },
        }
    }
}
