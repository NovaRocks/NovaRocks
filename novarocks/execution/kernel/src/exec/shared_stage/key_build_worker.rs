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

//! Driver-owned K cursors. Dependency-blocked routes retain data custody;
//! each turn tries the original graph's eager claims before resuming a route.

use super::{ContractFailure, reserve_push_owned};
#[cfg(test)]
use crate::exec::pipeline::driver_step::DriverTurn;
#[cfg(test)]
use crate::runtime::task::ExecutionFailure;
use crate::{
    exec::{
        hash_table::key_index::{BulkBuildGraph, BulkBuildStep, BulkClaim, BulkWork, StepAdvance},
        pipeline::driver_step::{PublicationMemory, StepWork, WorkPages},
    },
    runtime::{observable::Observable, task::ExecutionResult},
};
use novarocks_scalar_types::ValueTypeStorageLifetime;

/// The original K graph bounds actual retained routes/workspaces and merge
/// positions. This container adds no count, byte, queue or scheduling quota.
pub(crate) struct KeyBuildWorker {
    retained: Vec<BulkBuildStep>,
    resume_growth: bool,
    next: usize,
    observed: u64,
    checked_blocked: usize,
    advance_calls: u64,
    progress_steps: u64,
    contract: ContractFailure,
    _storage: ValueTypeStorageLifetime,
    #[cfg(test)]
    claims: Vec<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyWorkerStep {
    Finished,
    Progressed,
    Blocked,
}
impl KeyBuildWorker {
    pub(crate) fn new(work: &BulkWork<'_>, contract: ContractFailure) -> Self {
        Self {
            retained: Vec::new(),
            resume_growth: false,
            next: 0,
            observed: 0,
            checked_blocked: 0,
            advance_calls: 0,
            progress_steps: 0,
            contract,
            _storage: work.owner.storage_lifetime(),
            #[cfg(test)]
            claims: Vec::new(),
        }
    }
    pub(crate) fn key_work_facts(&self) -> (u64, u64) {
        (self.advance_calls, self.progress_steps)
    }
    #[cfg(test)]
    pub(crate) fn claim_phases(&self) -> &[String] {
        &self.claims
    }
    /// Only the enclosing retired projection may use this normal cleanup port.
    pub(crate) fn release_retired(&mut self) {
        self.retained.clear();
        self.resume_growth = false;
        self.next = 0;
        self.checked_blocked = 0;
    }
    #[cfg(test)]
    pub(crate) fn retained(&self) -> usize {
        self.retained.len()
    }
    #[cfg(test)]
    pub(crate) fn step(
        &mut self,
        graph: &BulkBuildGraph,
        changed: &Observable,
        turn: &mut DriverTurn,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<KeyWorkerStep> {
        self.step_with_delivery(
            graph,
            changed,
            turn.pages(),
            &mut StepWork::default(),
            work,
            Default::default(),
        )
    }

    pub(crate) fn step_with_delivery(
        &mut self,
        graph: &BulkBuildGraph,
        changed: &Observable,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<KeyWorkerStep> {
        self.step_with_growth(
            graph,
            changed,
            pages,
            step,
            work,
            publication,
            &mut crate::exec::pipeline::driver_step::GrowthGate::synchronous(publication),
        )
    }

    pub(crate) fn step_with_growth(
        &mut self,
        graph: &BulkBuildGraph,
        changed: &Observable,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<KeyWorkerStep> {
        self.step_inner(graph, changed, pages, step, work, publication, gate)
            .map_err(|cause| {
                let cause = graph.fail(cause);
                changed.notify_observers();
                cause
            })
    }
    fn step_inner(
        &mut self,
        graph: &BulkBuildGraph,
        changed: &Observable,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<KeyWorkerStep> {
        work.control.checkpoint(0)?;
        let generation = changed.generation();
        if generation != self.observed {
            self.observed = generation;
            self.checked_blocked = 0;
        }
        let limit = pages.rows();
        if step.remaining(limit) == 0 {
            return Ok(KeyWorkerStep::Progressed);
        }
        // Even when every worker retains a route, K may issue an eager merge
        // using the same actual position. Never gate claim on retained.len().
        let Some(claim) = (if self.resume_growth {
            // The original partition still owns its graph position. Resume
            // before claiming any other work on this driver.
            Some(BulkClaim::Pending)
        } else {
            graph.claim_with_delivery(work, publication, pages, step)?
        }) else {
            return Ok(KeyWorkerStep::Progressed);
        };
        let pending = match claim {
            BulkClaim::Step(task) => {
                #[cfg(test)]
                self.claims.push(task.phase_name_for_test());
                // Keep the lease local until the original graph has recorded
                // any reservation failure. Dropping it first records abandonment.
                reserve_push_owned(&mut self.retained, &mut self._storage, work)
                    .map_err(|cause| graph.fail(cause))?;
                self.retained.push(task);
                // Appending can insert work behind the current rotation index.
                self.checked_blocked = 0;
                false
            }
            BulkClaim::Pending => true,
            BulkClaim::Finished => {
                if !self.retained.is_empty() {
                    return Err((self.contract)(
                        "K reported finished with retained original worker cursors",
                    ));
                }
                return Ok(KeyWorkerStep::Finished);
            }
        };
        while self.checked_blocked < self.retained.len() && step.remaining(limit) != 0 {
            let remaining = step.remaining(limit);
            let index = self.next;
            self.advance_calls = self.advance_calls.saturating_add(1);
            // A blocked task has visited no data. A runnable task owns the
            // rest of this step's page, so do not visit another after it.
            let outcome = self.retained[index].advance_with_growth(remaining, work, gate)?;
            self.resume_growth = gate.waiting();
            if self.resume_growth {
                self.checked_blocked = 0;
                return Ok(KeyWorkerStep::Progressed);
            }
            match outcome {
                StepAdvance::Blocked => {
                    step.take(limit, 1);
                    self.checked_blocked += 1;
                    self.next = (index + 1) % self.retained.len();
                }
                StepAdvance::Progressed => {
                    step.take(limit, remaining);
                    self.progress_steps = self.progress_steps.saturating_add(1);
                    self.checked_blocked = 0;
                    self.next = (index + 1) % self.retained.len();
                    return Ok(KeyWorkerStep::Progressed);
                }
                StepAdvance::Done => {
                    step.take(limit, remaining);
                    self.progress_steps = self.progress_steps.saturating_add(1);
                    let retained = self.retained.swap_remove(index);
                    // If a task moved into the completed position, visit it
                    // next. Otherwise wrap to the front of the retained list.
                    self.next = if index < self.retained.len() {
                        index
                    } else {
                        0
                    };
                    self.checked_blocked = 0;
                    let mut completion = retained.finish()?;
                    graph.complete_with_publication(&mut completion, work, publication)?;
                    changed.notify_observers();
                    return Ok(KeyWorkerStep::Progressed);
                }
            }
        }
        // An exact same-generation predicate. The source still registers its
        // original wakeup and rechecks the generation and demand.
        if pending
            && self.checked_blocked == self.retained.len()
            && changed.generation() == generation
        {
            Ok(KeyWorkerStep::Blocked)
        } else {
            Ok(KeyWorkerStep::Progressed)
        }
    }
}

#[cfg(test)]
mod tests;
