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

//! The synchronous half of one logical execution. All storage belongs to
//! the outer task, including the unfinished batch and unflushed requests.

pub use exits::job_failure;
pub use logical::infrastructure;
#[cfg(feature = "test-support")]
pub use {logical::missing, run::notify_ready};
mod actions;
mod apply;
mod cores;
mod exits;
mod logical;
mod run;
pub mod split_turn;
pub mod splits;
pub use run::{Execution, Registry, run};
mod tails;

use super::{
    activation::{ActivatedMaterial, ActivationSlot},
    release::{Release, ReleaseReport},
};
use super::{
    jobs::{AttemptJob, JobKey, Request, Running, SplitJobId, SplitJobKind, StatementJob, Work},
    message::{Applied, Inbox, Message, Readiness},
};
use crate::diagnostics::collector::CollectorInput;
use crate::diagnostics::rollup::{
    QueryLifecycleConvergenceSnapshot, RuntimeFilterTerminalRollupSnapshot,
    RuntimeFilterTerminalRollupUnavailable,
};
use crate::logical_source::LogicalFuture;
use crate::runtime::ports::*;
use crate::send::report::SendFailures;
use crate::send::report::SendState;
use crate::subscription::read_record::{ReadPermit, Reception, StreamKey};
use crate::{
    delivery::StatementBackendHealthFailure,
    execution::{executor::LogicalExecutors, logical_runtime::LogicalJoinReadiness},
};
use novarocks_attempt::{
    AttemptCore,
    effect::AttemptEffect,
    failure::HostFailureRef,
    input::{AttemptInput, ExecutorFact},
};
use novarocks_coordination_runtime::JobExit;
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivationIdentity, ExecutionFailureInput, MonotonicClock,
    MonotonicInstant, QueryExecutionError,
};
use novarocks_logical_execution::{
    LogicalActionId, LogicalExecutionCore,
    effect::LogicalEffect,
    input::{LogicalInput, RegistryClose},
    start::LogicalStart,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};
use tokio::sync::{mpsc::UnboundedSender, oneshot};

pub type Result<T = ()> = std::result::Result<T, QueryExecutionError>;

#[expect(
    clippy::large_enum_variant,
    reason = "an effect moves by value from its core to the writer that runs it"
)]
enum Action {
    Statement(LogicalEffect),
    Attempt(AttemptEffect),
}

#[derive(Default)]
pub struct Output<A: Bindings> {
    pub jobs: VecDeque<Request<A>>,
    pub applied: Vec<Applied>,
    pub registry: Option<(Readiness, Option<LogicalJoinReadiness>)>,
    pub permits: Vec<ReadPermit>,
}

#[derive(Default)]
pub struct Jobs {
    pub statement: BTreeMap<LogicalActionId, Running<StatementJob>>,
    pub attempt: BTreeMap<AttemptActionId, Running<AttemptJob>>,
    pub split: BTreeMap<SplitJobId, Running<SplitJobKind>>,
    pub sends: BTreeMap<AttemptActionId, SendState>,
    pub exits: VecDeque<JobExit<JobKey, ()>>,
    pub release: Option<Box<ReleaseReport>>,
    pub disposals: usize,
    pub collecting: bool,
}

#[derive(Default)]
struct Streams {
    exiting: BTreeSet<StreamKey>,
    failed: BTreeSet<StreamKey>,
}

#[derive(Default)]
pub struct Failures {
    pub originals: BTreeMap<HostFailureRef, ExecutionFailureInput>,
    sends: SendFailures,
}

pub struct Writer<A: Bindings> {
    pub inbox: Inbox<A>,
    pub output: Output<A>,
    pub jobs: Jobs,
    pub tails: tails::Tails,
    pub clock: Arc<dyn MonotonicClock>,
    pub now: MonotonicInstant,
    pub activation: AttemptActivationIdentity,
    pub slot: Arc<ActivationSlot<A>>,
    pub active: Option<Box<ActivatedMaterial<A>>>,
    pub executors: LogicalExecutors,
    pub logical: Option<Box<LogicalExecutionCore>>,
    pub reception: Arc<Reception>,
    pub release: Release,
    pub unproven: Option<StatementBackendHealthFailure>,
    pub counter: Option<LogicalFuture<'static, ()>>,
    /// Held only while the attempt can still settle facts. Dropping it tells
    /// the collector that no further fact exists.
    pub collector: Option<UnboundedSender<CollectorInput>>,
    rollup: Option<oneshot::Receiver<RuntimeFilterTerminalRollupSnapshot>>,
    pub conclusion: Option<novarocks_logical_execution::start::LogicalConclusion>,
    pub in_attempt: bool,
    pub stopped: bool,
    pub retiring: bool,
    lifecycle: Option<Arc<A::Lifecycle>>,
    #[cfg(novarocks_dev_controls)]
    pub memory_observer: Option<std::sync::Weak<A::Memory>>,
    #[cfg(novarocks_dev_controls)]
    pub control: Option<Arc<A::Control>>,
    actions: VecDeque<Action>,
    failures: Failures,
    streams: Streams,
    attempt_dirty: bool,
    observations_closed: bool,
    local_requested: bool,
    pub awaiting_release: bool,
    pub cutoff: Option<MonotonicInstant>,
}

impl<A: Bindings> Writer<A> {
    pub fn new(
        start: LogicalStart,
        executors: LogicalExecutors,
        slot: Arc<ActivationSlot<A>>,
        clock: Arc<dyn MonotonicClock>,
        lifecycle: Arc<A::Lifecycle>,
    ) -> Self {
        let inbox = Inbox::default();
        let sender = inbox.sender.clone();
        Self {
            now: start.started_at,
            activation: start.first_attempt.activation,
            reception: Reception::new(clock.clone(), move |event| {
                sender.emit(Message::Subscription(event))
            }),
            inbox,
            output: Output::default(),
            jobs: Jobs::default(),
            tails: tails::Tails::default(),
            clock,
            slot,
            active: None,
            executors,
            logical: Some(Box::new(LogicalExecutionCore::new(start))),
            release: Release::default(),
            unproven: None,
            counter: None,
            collector: None,
            rollup: None,
            conclusion: None,
            in_attempt: false,
            stopped: false,
            retiring: false,
            lifecycle: Some(lifecycle),
            #[cfg(novarocks_dev_controls)]
            memory_observer: None,
            #[cfg(novarocks_dev_controls)]
            control: None,
            actions: VecDeque::new(),
            failures: Failures::default(),
            streams: Streams::default(),
            attempt_dirty: false,
            observations_closed: false,
            local_requested: false,
            awaiting_release: false,
            cutoff: None,
        }
    }

    fn active(&mut self) -> &mut ActivatedMaterial<A> {
        self.active
            .as_deref_mut()
            .expect("attempt effect requires activation")
    }

    pub fn next_deadline(&self) -> Option<MonotonicInstant> {
        let logical = self.logical.as_ref()?.next_deadline();
        let attempt = self.active.as_ref().and_then(|a| a.core.next_deadline());
        let first_wait = self
            .active
            .as_ref()
            .and_then(|a| a.split.as_ref()?.next_deadline());
        logical.into_iter().chain(attempt).chain(first_wait).min()
    }

    pub fn step(&mut self, now: MonotonicInstant, close: Option<RegistryClose>) -> Result {
        self.now = self.now.max(now);
        self.inbox.mark_batch();
        if let Some(close) = close {
            self.logical_input(LogicalInput::RegistryClose(close))?;
        }
        self.apply_batch()?;
        self.settle_exits()?;
        loop {
            self.finish_reads()?;
            self.drive()?;
            self.withdraw_memory();
            self.publish_lifecycle();
            while let Some(action) = self.actions.pop_front() {
                match action {
                    Action::Statement(effect) => self.statement_action(effect)?,
                    Action::Attempt(effect) => self.attempt_action(effect)?,
                }
            }
            if let Some(mut splits) = self.split_turn() {
                splits.step()?;
            }
            self.release_if_ready()?;
            if !self.attempt_dirty && self.actions.is_empty() {
                return Ok(());
            }
        }
    }

    /// Hand one settled fact to the collector. It may have exited already.
    /// Whatever it did not read is reported before the attempt is released.
    pub fn collect(&self, input: CollectorInput) {
        if let Some(collector) = &self.collector {
            let _ = collector.send(input);
        }
    }

    fn apply_batch(&mut self) -> Result {
        while let Some(message) = self.inbox.next_in_batch() {
            self.apply(message)?;
        }
        Ok(())
    }

    fn stop(&mut self) -> Result {
        if self.stopped {
            return Ok(());
        }
        self.stopped = true;
        if let Some(active) = &mut self.active {
            if let Some(splits) = &mut active.split {
                splits.stop();
            }
            if let Some(filters) = &active.filters {
                filters.close();
            }
        }
        for (id, state) in &self.jobs.sends {
            if matches!(
                self.jobs.attempt[id].kind,
                AttemptJob::Send { closing: false }
            ) {
                state.withdraw();
            }
        }
        let pending: Vec<_> = self
            .output
            .jobs
            .iter()
            .filter_map(|job| match job.key {
                JobKey::Attempt(id) if !job.closing && matches!(job.work, Work::Send(_)) => {
                    Some(id)
                }
                _ => None,
            })
            .collect();
        for id in pending {
            self.skip_send(id)?;
        }
        split_turn::withdraw_queued(&mut self.output.jobs);
        Ok(())
    }

    fn withdraw_memory(&mut self) {
        let Some(memory) = &self.executors.memory else {
            return;
        };
        let facts = self.logical.as_ref().unwrap().facts();
        if facts.conclusion().is_some() {
            memory.finish(facts.failure());
        } else if facts.supervision_failure().is_some() {
            memory.supervised();
        } else {
            return;
        }
        self.executors.memory = None;
        #[cfg(novarocks_dev_controls)]
        if let Some(owner) = self
            .memory_observer
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
        {
            owner.observe(&facts);
        }
    }

    /// A development observation of the settled attempt. It cannot fail the
    /// query. The collector delivered the rollup before it exited, and release
    /// waits for that exit. An attempt that never activated has none.
    fn publish_lifecycle(&mut self) {
        let attempt = self.logical.as_ref().unwrap().facts().attempt();
        if !attempt.cleanup_complete {
            return;
        }
        let Some(lifecycle) = self.lifecycle.take() else {
            return;
        };
        let execution_id = self.activation.execution();
        if !lifecycle.observes(execution_id) {
            return;
        }
        let rollup = self
            .rollup
            .take()
            .and_then(|mut rollup| rollup.try_recv().ok());
        if self.active.is_some() && rollup.is_none() {
            tracing::warn!(
                ?execution_id,
                "Activated attempt has no runtime filter rollup to observe"
            );
        }
        lifecycle.publish(QueryLifecycleConvergenceSnapshot {
            execution_id,
            primary_error: None,
            failure: attempt.accepted_failure.cloned(),
            worker_node_executions_converged: attempt.all_node_executions_closed,
            runtime_filter: rollup.unwrap_or(RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            )),
        });
    }
}

#[cfg(feature = "test-support")]
use super::supervision::probe::{Fault, Step};
