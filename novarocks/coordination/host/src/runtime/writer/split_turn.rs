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
//! What the writer lends its split assignment while both move together.

use super::super::{
    jobs::{JobKey, Request, SplitJobId, SplitJobKind},
    message::Sender,
};
use super::{
    actions::dispose, cores::attempt_fault, logical::infrastructure, splits::SplitSupply, *,
};
use crate::runtime::ports::*;
use crate::send::FrozenSendRequests;
use crate::split::supply::SplitJobResult;
use crate::split::{ScanNodeKey, SplitUpdateSource};
use novarocks_attempt::{
    Core,
    failure::{AttemptFailure, AttemptFailureSite, HostFailureKind, HostProjectedFailure},
    split_delivery::SplitSubmission,
    start::PayloadRef,
};
use std::num::NonZeroU64;

pub struct SplitTurn<'a, A: Bindings> {
    pub splits: &'a mut SplitSupply<A>,
    pub now: MonotonicInstant,
    pub core: &'a mut Core,
    /// Set whenever the core was given a fact.
    pub core_moved: &'a mut bool,
    pub requests: &'a mut FrozenSendRequests,
    pub next_payload: &'a mut NonZeroU64,
    pub causes: &'a mut BTreeMap<HostFailureRef, ExecutionFailureInput>,
    pub jobs: &'a mut Jobs,
    pub output: &'a mut VecDeque<Request<A>>,
    pub sender: &'a Arc<Sender<A>>,
}

impl<A: Bindings> Writer<A> {
    pub fn split_turn(&mut self) -> Option<SplitTurn<'_, A>> {
        let active = self.active.as_deref_mut()?;
        Some(SplitTurn {
            splits: active.split.as_mut()?,
            now: self.now,
            core: &mut active.core,
            core_moved: &mut self.attempt_dirty,
            requests: &mut active.requests,
            next_payload: &mut active.next_payload,
            causes: &mut self.failures.originals,
            jobs: &mut self.jobs,
            output: &mut self.output.jobs,
            sender: &self.inbox.sender,
        })
    }
}

impl<A: Bindings> SplitTurn<'_, A> {
    /// One round after the core moved: verdicts, placement, new jobs.
    pub fn step(&mut self) -> Result {
        self.splits
            .permit(self.core.split_supply_allowed(), self.now);
        while let Some(outcome) = self.core.next_split_outcome() {
            let payload = self.requests.take_split_payload(outcome.payload);
            dispose(self.jobs, self.output, move || drop(payload));
            let settled = self.splits.settle(outcome.task, outcome.settlement);
            self.check(settled)?;
        }
        while let Some(progress) = self.core.next_split_progress() {
            let adopted = self.splits.adopt(&progress);
            self.check(adopted)?;
        }
        match self.splits.advance() {
            Ok(updates) => {
                for update in updates {
                    self.submit(update)?;
                }
            }
            Err(error) => self.check(Err(error))?,
        }
        super::splits::start_jobs(
            self.splits,
            self.now,
            &mut self.jobs.split,
            self.output,
            self.sender,
        );
        if let Some(discarded) = self.splits.take_discarded() {
            dispose(self.jobs, self.output, move || drop(discarded));
        }
        self.splits.publish_profile(self.jobs.split.is_empty());
        Ok(())
    }

    pub fn wake(&mut self, scan: ScanNodeKey, job: SplitJobId) {
        self.splits.wake(scan, job);
    }

    pub fn answer(&mut self, answers: Vec<ScanAnswer>) -> Result {
        let answered = self.splits.answer(answers);
        self.check(answered)
    }

    pub fn finish(&mut self, id: SplitJobId, result: SplitJobResult<A::Sources>) -> Result {
        let job = self.jobs.split.get_mut(&id).expect("a live split job");
        job.reported = true;
        let finished = self.splits.finish(id, job.kind, result);
        self.check(finished)
    }

    /// The job ended without a result, so its source is gone.
    pub fn lost(&mut self, kind: SplitJobKind, original: ExecutionFailureInput) -> Result {
        if !self.splits.lost(kind) {
            return Ok(());
        }
        let class = original.attempt_class();
        self.fail(original, |original| {
            AttemptFailure::Host(HostProjectedFailure {
                original,
                kind: HostFailureKind::Execution,
                class,
                site: AttemptFailureSite::Attempt,
            })
        })
    }

    fn check(&mut self, step: SchedulerResult) -> Result {
        let Err(error) = step else {
            return Ok(());
        };
        self.splits.report_failure(&error);
        let error = TaskExecutionError::SplitAssignment(Box::new(error));
        self.fail(error.preparation_input(), |original| {
            project_task_error(original, &error)
        })
    }

    /// The core records the cause before anything stops. Otherwise the local
    /// stop would become the reason the query reports.
    fn fail(
        &mut self,
        original: ExecutionFailureInput,
        project: impl FnOnce(HostFailureRef) -> AttemptFailure,
    ) -> Result {
        let reference = self.core.issue_failure().map_err(attempt_fault)?;
        self.causes.insert(reference, original);
        self.fact(ExecutorFact::SplitAssignmentFailed {
            failure: project(reference),
        })?;
        self.splits.stop();
        withdraw_queued(self.output);
        Ok(())
    }

    fn submit(&mut self, update: Arc<SplitUpdateSource>) -> Result {
        let payload = PayloadRef(*self.next_payload);
        *self.next_payload = self
            .next_payload
            .checked_add(1)
            .expect("payload identity exhausted");
        let submission = SplitSubmission {
            task: update.task(),
            node: update.node(),
            offer: update.offer(),
            payload,
            queued_bytes: update.encoded_len(),
        };
        self.requests
            .install_split_payload(payload, update)
            .map_err(|error| infrastructure(format!("split payload binding failed: {error:?}")))?;
        self.fact(ExecutorFact::SplitSubmitted(submission))
    }

    fn fact(&mut self, fact: ExecutorFact) -> Result {
        self.core
            .apply(self.now, AttemptInput::Executor(fact))
            .map_err(attempt_fault)?;
        *self.core_moved = true;
        Ok(())
    }
}

/// Jobs still queued at a stop carry sources. They run in the cleanup scope,
/// where they see the stop and close them.
pub fn withdraw_queued<A: Bindings>(output: &mut VecDeque<Request<A>>) {
    for job in output {
        job.closing |= matches!(job.key, JobKey::Split(_));
    }
}
use crate::split::supply::ScanAnswer;
use crate::split::supply::SchedulerResult;

use crate::error::{TaskExecutionError, project_task_error};
