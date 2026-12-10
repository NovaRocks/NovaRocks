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

//! Infer immutable Quiesce membership at the applied observation fence.

use super::QueryTaskExecution;
use crate::{capacity::StepContext, error::TaskExecutionError};
use novarocks_execution_types::{ParticipationRef, QuiesceParticipationReceipt};
use std::sync::Arc;

#[derive(Debug)]
enum Phase {
    Validate { index: usize, observed: u64 },
    Apply(usize),
}

#[derive(Debug)]
pub(super) struct QuiescePass {
    participation: ParticipationRef,
    expected_count: u64,
    phase: Phase,
}

impl QueryTaskExecution {
    pub(super) fn observe_quiesce_fence(
        &mut self,
        participation: ParticipationRef,
        receipt: Arc<QuiesceParticipationReceipt>,
    ) -> Result<(), TaskExecutionError> {
        participation.verify_matches(receipt.participation())?;
        self.owners[&participation].verify_observed_quiesce()?;
        self.record_quiesce_fence(participation, receipt)
    }

    pub(super) fn record_quiesce_fence(
        &mut self,
        participation: ParticipationRef,
        receipt: Arc<QuiesceParticipationReceipt>,
    ) -> Result<(), TaskExecutionError> {
        let fence = receipt.fence_revision().ok_or_else(|| {
            TaskExecutionError::DomainReceipt("Quiesce did not carry a published fence".into())
        })?;
        let owner = self
            .owners
            .get_mut(&participation)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if let Some(previous) = owner.quiesce_receipt() {
            let expected = (
                previous
                    .fence_revision()
                    .expect("recorded fence is published"),
                previous.accepted_count(),
            );
            let observed = (fence, receipt.accepted_count());
            if expected != observed {
                return Err(TaskExecutionError::QuiesceFenceConflict {
                    participation,
                    expected,
                    observed,
                });
            }
        } else {
            owner.install_quiesce(receipt);
        }
        self.begin_covered_quiesce(participation);
        Ok(())
    }

    /// A fence awaiting coverage holds no input continuation: the next
    /// observation batch can carry the Bookmark that makes it runnable.
    pub(super) fn begin_covered_quiesce(&mut self, participation: ParticipationRef) {
        let state = self
            .covered_observation
            .get_mut(&participation)
            .expect("frozen participation");
        if state.quiesce_membership_started {
            return;
        }
        let Some(receipt) = self.owners[&participation].quiesce_receipt() else {
            return;
        };
        if receipt
            .fence_revision()
            .is_none_or(|fence| fence.get() > state.applied_prefix)
        {
            return;
        }
        assert!(
            self.quiesce_pass.is_none(),
            "Quiesce crossed its original input barrier"
        );
        state.quiesce_membership_started = true;
        self.quiesce_pass = Some(QuiescePass {
            participation,
            expected_count: receipt.accepted_count(),
            phase: Phase::Validate {
                index: 0,
                observed: 0,
            },
        });
    }

    pub(crate) fn has_pending_quiesce(&self) -> bool {
        self.quiesce_pass.is_some()
    }

    /// The ACK or observation that completed the fence keeps its original
    /// input position until the full membership pass has finished.
    pub(crate) fn advance_quiesce(
        &mut self,
        context: &mut dyn StepContext,
    ) -> Option<Result<(), TaskExecutionError>> {
        let mut pass = self
            .quiesce_pass
            .take()
            .expect("selected Quiesce continuation");
        while context.charge(1) {
            match self.advance_quiesce_row(&mut pass) {
                Ok(false) => {}
                Ok(true) => return Some(Ok(())),
                Err(error) => return Some(Err(error)),
            }
        }
        self.quiesce_pass = Some(pass);
        None
    }

    fn advance_quiesce_row(&mut self, pass: &mut QuiescePass) -> Result<bool, TaskExecutionError> {
        let participation = pass.participation;
        let tasks = &self.tasks_by_participation[&participation];
        match pass.phase {
            Phase::Validate { index, observed } => {
                if let Some(&identity) = tasks.get(index) {
                    let task = self.task_by_identity_ref(identity).expect("frozen task");
                    let has_status = task.status().is_some();
                    if !has_status && task.create_ownership_proven() {
                        return Err(TaskExecutionError::QuiesceAcceptedWithoutStatus {
                            task: identity,
                        });
                    }
                    pass.phase = Phase::Validate {
                        index: index + 1,
                        observed: observed + u64::from(has_status),
                    };
                } else {
                    if observed != pass.expected_count {
                        return Err(TaskExecutionError::QuiesceAcceptedCount {
                            participation,
                            expected: pass.expected_count,
                            observed,
                        });
                    }
                    pass.phase = Phase::Apply(0);
                }
            }
            Phase::Apply(index) => {
                if let Some(&identity) = tasks.get(index) {
                    let task = self.task_by_identity_ref(identity).expect("frozen task");
                    self.apply_quiesce_task(participation, identity, task.status().is_some())?;
                    pass.phase = Phase::Apply(index + 1);
                } else {
                    self.owners
                        .get_mut(&participation)
                        .expect("frozen participation")
                        .resolve_quiesce_membership();
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    pub(super) fn finish_quiesce_for_test(&mut self) -> Result<(), TaskExecutionError> {
        struct Unlimited;
        impl StepContext for Unlimited {
            fn charge(&mut self, _: usize) -> bool {
                true
            }
            fn reserve_queue_stage(
                &mut self,
                _: crate::config::DispatchLane,
                _: bool,
                _: novarocks_cluster_types::WorkerProcessId,
                _: usize,
                _: usize,
            ) -> crate::capacity::QueueStage {
                panic!("Quiesce membership cannot reserve transport")
            }
        }
        if self.has_pending_quiesce() {
            self.advance_quiesce(&mut Unlimited)
                .expect("unlimited Quiesce fixture budget")
        } else {
            Ok(())
        }
    }
}
