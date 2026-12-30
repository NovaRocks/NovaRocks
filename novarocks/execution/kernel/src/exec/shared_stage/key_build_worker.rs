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

//! One driver's share of a key index build. A driver holds at most one claimed
//! task and finishes it before claiming another.

#[cfg(test)]
use crate::exec::pipeline::driver_step::DriverTurn;
#[cfg(test)]
use crate::runtime::task::ExecutionFailure;
use crate::{
    exec::{
        hash_table::key_index::{BulkBuildGraph, BulkBuildStep, BulkClaim, BulkWork, StepAdvance},
        pipeline::driver_step::{GrowthGate, PublicationMemory, StepWork, WorkPages},
    },
    runtime::{observable::Observable, task::ExecutionResult},
};

#[derive(Default)]
pub(crate) struct KeyBuildWorker {
    retained: Option<BulkBuildStep>,
    advance_calls: u64,
    progress_steps: u64,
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
    pub(crate) fn key_work_facts(&self) -> (u64, u64) {
        (self.advance_calls, self.progress_steps)
    }
    #[cfg(test)]
    pub(crate) fn claim_phases(&self) -> &[String] {
        &self.claims
    }
    /// Only the enclosing retired projection may use this normal cleanup port.
    pub(crate) fn release_retired(&mut self) {
        self.retained = None;
    }
    #[cfg(test)]
    pub(crate) fn retained(&self) -> usize {
        usize::from(self.retained.is_some())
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
            &mut GrowthGate::synchronous(publication),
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
        gate: &mut GrowthGate<'_>,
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
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<KeyWorkerStep> {
        work.control.checkpoint(0)?;
        let generation = changed.generation();
        let limit = pages.rows();
        loop {
            let task = match &mut self.retained {
                Some(task) => task,
                None => match graph.claim_with_delivery(work, publication, pages, step)? {
                    // The next task needs more allowance than this step has.
                    None => return Ok(KeyWorkerStep::Progressed),
                    Some(BulkClaim::Finished) => return Ok(KeyWorkerStep::Finished),
                    // The source registers its wakeup, then rechecks the
                    // generation and demand.
                    Some(BulkClaim::Pending) if changed.generation() == generation => {
                        return Ok(KeyWorkerStep::Blocked);
                    }
                    Some(BulkClaim::Pending) => return Ok(KeyWorkerStep::Progressed),
                    Some(BulkClaim::Step(task)) => {
                        #[cfg(test)]
                        self.claims.push(task.phase_name_for_test());
                        self.retained.insert(task)
                    }
                },
            };
            self.advance_calls = self.advance_calls.saturating_add(1);
            match task.advance_with_growth(step, limit, work, gate)? {
                StepAdvance::Waiting => return Ok(KeyWorkerStep::Progressed),
                StepAdvance::Progressed => {
                    self.progress_steps = self.progress_steps.saturating_add(1);
                    return Ok(KeyWorkerStep::Progressed);
                }
                StepAdvance::Done => {
                    self.progress_steps = self.progress_steps.saturating_add(1);
                    let task = self.retained.take().expect("the task just advanced");
                    let mut completion = task.finish()?;
                    graph.complete_with_publication(&mut completion, work, publication)?;
                    changed.notify_observers();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
