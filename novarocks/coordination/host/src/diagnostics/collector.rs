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

//! The one job that reads an attempt's final statistics.
//!
//! The writer hands over settled facts and never learns what a read returned.
//! This job alone owns the reads, their retries, the reason why each Task is
//! missing and the single EXPLAIN ANALYZE snapshot. Losing any of it costs
//! observation only.

use super::{
    FinalNodeExecutionInfoRead, FinalReadError, FinalTaskInfoRead, TaskDetails,
    TaskResultTransport, profile::*, rollup::*,
};
use crate::delivery::ComputationReadyToken;
use crate::split::observation::ScanObservation;
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use novarocks_attempt::{
    config::TaskUpdateRetryPolicy,
    publication::{NodeFact, NodeInfo},
    status_validation::verify_final_info_key,
};
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination_types::{CounterObservation, MonotonicClock, MonotonicInstant};
use novarocks_execution_types::{
    FinalTaskInfo, FinalTaskInfoKey, MaxWait, NodeExecutionRef, QueryExecutionId, TaskIdentity,
};

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout_at},
};

/// One settled fact, delivered in the order the writer applied it.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a settled counter moves by value once per Task"
)]
pub enum CollectorInput {
    Counter(CounterObservation),
    Node(NodeFact),
    /// When the cleanup of the attempt ends. The earliest one holds.
    Until(MonotonicInstant),
    /// The computation was recorded as ready. Only a snapshot waits for it.
    Ready(ComputationReadyToken),
}

/// Demand is fixed here for the whole job. `details` is present only if the
/// statement registered this attempt.
pub struct CollectorParts {
    pub execution: QueryExecutionId,
    /// Every Task in graph order.
    pub tasks: Box<[TaskOrigin]>,
    /// The node executions that carry a runtime filter.
    pub nodes: Box<[NodeExecutionRef]>,
    pub transport: Arc<dyn TaskResultTransport>,
    pub clock: Arc<dyn MonotonicClock>,
    pub details: Option<Arc<dyn TaskDetails>>,
    pub snapshot: Option<watch::Sender<Option<Arc<ProfileDiagnosticSnapshot>>>>,
    pub rollup: Option<oneshot::Sender<RuntimeFilterTerminalRollupSnapshot>>,
    /// Absent if the plan has no split source.
    pub split: Option<oneshot::Receiver<ProfileSplitDiagnostic>>,
    /// Read when the snapshot is taken, so a late filter outcome counts.
    pub scans: Option<Arc<ScanObservation>>,
}

/// One logical read. Every attempt addresses the same frozen Worker record.
#[derive(Debug)]
struct Reading {
    tries: u32,
    /// The last unanswered attempt, kept to explain the row if it is given up.
    failure: Option<String>,
    backing_off: bool,
}

#[derive(Debug)]
enum Row<T> {
    Waiting,
    Reading(Reading),
    /// `Ok(None)` is settled without content: nothing was ever there, or the
    /// content already reached every consumer.
    Settled(Result<Option<T>, ProfileDiagnosticMissing>),
}

struct TaskRow {
    task: TaskIdentity,
    origin: TaskOrigin,
    /// False once the Task is known never to have been taken by a Worker.
    taken: bool,
    stop: Option<FinalTaskInfoKey>,
    state: Row<Arc<FinalTaskInfo>>,
}

struct NodeRow {
    node: NodeExecutionRef,
    state: Row<RuntimeFilterParticipantTerminalTelemetryValue>,
}

#[derive(Clone, Copy, Debug)]
enum Target {
    Task(usize),
    Node(usize),
}

enum Answer {
    Task(Result<FinalTaskInfoRead, FinalReadError>),
    Node(Result<FinalNodeExecutionInfoRead, FinalReadError>),
}

enum Done {
    Read(Target, Answer),
    BackoffOver(Target),
}

#[expect(
    clippy::large_enum_variant,
    reason = "one event is matched and consumed at a time"
)]
enum Event {
    Input(Option<CollectorInput>),
    Deadline,
    Unwatched,
    Split(ProfileSplitDiagnostic),
    Done(Done),
}

pub struct Collector {
    execution: QueryExecutionId,
    input: Option<mpsc::UnboundedReceiver<CollectorInput>>,
    transport: Arc<dyn TaskResultTransport>,
    clock: Arc<dyn MonotonicClock>,
    details: Option<Arc<dyn TaskDetails>>,
    /// Taken on publication, or once nobody is left to receive one.
    snapshot: Option<watch::Sender<Option<Arc<ProfileDiagnosticSnapshot>>>>,
    rollup: Option<oneshot::Sender<RuntimeFilterTerminalRollupSnapshot>>,
    split_source: Option<oneshot::Receiver<ProfileSplitDiagnostic>>,
    split: ProfileSplitDiagnostic,
    scans: Option<Arc<ScanObservation>>,
    ready: Option<ComputationReadyToken>,
    /// No read outlives it. Unknown while the attempt still runs.
    deadline: Option<Instant>,
    expired: bool,
    read_tasks: bool,
    tasks: Box<[TaskRow]>,
    task_index: BTreeMap<TaskIdentity, usize>,
    nodes: Box<[NodeRow]>,
    node_index: BTreeMap<NodeExecutionRef, usize>,
    unsettled_tasks: usize,
    unsettled_nodes: usize,
    reading: usize,
    backing_off: usize,
    work: FuturesUnordered<BoxFuture<'static, Done>>,
}

impl Collector {
    pub fn new(parts: CollectorParts) -> (mpsc::UnboundedSender<CollectorInput>, Self) {
        let (sender, input) = mpsc::unbounded_channel();
        let tasks: Box<[_]> = parts
            .tasks
            .into_iter()
            .map(|origin| TaskRow {
                task: origin.task,
                origin,
                taken: true,
                stop: None,
                state: Row::Waiting,
            })
            .collect();
        let nodes: Box<[_]> = parts
            .nodes
            .into_iter()
            .map(|node| NodeRow {
                node,
                state: Row::Waiting,
            })
            .collect();
        let split = if parts.split.is_some() {
            ProfileSplitDiagnostic::Missing(ProfileSplitDiagnosticMissing::Pending)
        } else {
            ProfileSplitDiagnostic::Available(SplitSourceProfile::default())
        };
        let collector = Self {
            execution: parts.execution,
            input: Some(input),
            transport: parts.transport,
            clock: parts.clock,
            read_tasks: parts.details.is_some() || parts.snapshot.is_some(),
            details: parts.details,
            snapshot: parts.snapshot,
            rollup: parts.rollup,
            split_source: parts.split,
            split,
            scans: parts.scans,
            ready: None,
            deadline: None,
            expired: false,
            task_index: tasks.iter().enumerate().map(|(i, r)| (r.task, i)).collect(),
            node_index: nodes.iter().enumerate().map(|(i, r)| (r.node, i)).collect(),
            unsettled_tasks: tasks.len(),
            unsettled_nodes: nodes.len(),
            tasks,
            nodes,
            reading: 0,
            backing_off: 0,
            work: FuturesUnordered::new(),
        };
        (sender, collector)
    }

    /// Returns once no fact can arrive and no read is left to finish.
    pub async fn run(mut self) {
        loop {
            self.settle();
            if self.input.is_none() && self.reading == 0 {
                break;
            }
            let event = self.next_event().await;
            self.handle(event);
        }
        self.report_missing();
    }

    /// Facts already delivered come first, so a deadline reached in the same
    /// turn freezes a snapshot that includes them.
    async fn next_event(&mut self) -> Event {
        let Self {
            input,
            snapshot,
            split_source,
            work,
            deadline,
            expired,
            ..
        } = self;
        let expiry = deadline.filter(|_| !*expired);
        tokio::select! {
            biased;
            fact = async { input.as_mut().expect("open input").recv().await },
                if input.is_some() => Event::Input(fact),
            () = sleep_until(expiry.unwrap_or_else(Instant::now)), if expiry.is_some() => Event::Deadline,
            () = async { snapshot.as_ref().expect("wanted snapshot").closed().await },
                if snapshot.is_some() => Event::Unwatched,
            split = async { split_source.as_mut().expect("split source").await },
                if split_source.is_some() => Event::Split(split.unwrap_or(
                    ProfileSplitDiagnostic::Missing(ProfileSplitDiagnosticMissing::SourceGone),
                )),
            Some(done) = work.next(), if !work.is_empty() => Event::Done(done),
        }
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Input(None) => self.input = None,
            Event::Input(Some(CollectorInput::Counter(fact))) => self.observe_counter(fact),
            Event::Input(Some(CollectorInput::Node(fact))) => self.observe_node(fact),
            Event::Input(Some(CollectorInput::Until(end))) => self.tighten(end),
            Event::Input(Some(CollectorInput::Ready(ready))) => {
                self.ready = Some(ready);
                self.tighten(ready.convergence_deadline());
                if self.expired {
                    self.publish_ready(ProfileDiagnosticClosure::ObservationDeadline);
                }
            }
            Event::Deadline => self.expire(),
            Event::Unwatched => {
                self.snapshot = None;
                self.release_content();
            }
            Event::Split(split) => {
                self.split_source = None;
                self.split = split;
            }
            Event::Done(Done::Read(target, answer)) => self.finish_read(target, answer),
            Event::Done(Done::BackoffOver(target)) => self.end_backoff(target),
        }
    }

    fn tighten(&mut self, end: MonotonicInstant) {
        let end = Instant::now() + end.saturating_duration_since(self.clock.now());
        self.deadline = Some(self.deadline.map_or(end, |held| held.min(end)));
    }

    /// A snapshot names each read by where it stands now. The reads end only
    /// after that, and nothing they still return is taken.
    fn expire(&mut self) {
        self.expired = true;
        self.publish_ready(ProfileDiagnosticClosure::ObservationDeadline);
        self.work.clear();
        for target in targets(self.tasks.len(), self.nodes.len()) {
            if let Some(reading) = self.reading_mut(target) {
                let error = reading.failure.take();
                self.give_up(
                    target,
                    &error.unwrap_or_else(|| "cleanup ended first".into()),
                );
            }
        }
        self.backing_off = 0;
    }

    /// Decide what the applied event has made final.
    fn settle(&mut self) {
        if self.backing_off != 0 {
            self.abandon_backoffs();
        }
        let finished = self.input.is_none() && self.reading == 0;
        if finished {
            self.take_delivered_split();
        }
        let settled =
            self.unsettled_tasks == 0 && self.unsettled_nodes == 0 && self.split_source.is_none();
        if settled || finished {
            // The attempt abandons its missing counters at this same instant.
            // Either side can act first without changing the reported closure.
            self.publish_ready(if self.deadline_reached() {
                ProfileDiagnosticClosure::ObservationDeadline
            } else {
                ProfileDiagnosticClosure::FrontierSettled
            });
        }
        if self.rollup.is_some() && (self.unsettled_nodes == 0 || finished) {
            self.publish_rollup();
        }
    }

    fn deadline_reached(&self) -> bool {
        self.deadline.is_some_and(|end| Instant::now() >= end)
    }

    /// Whether another attempt can still reach somebody who wants its answer.
    fn awaited(&self, target: Target) -> bool {
        if self.deadline_reached() || self.deadline.is_none() && self.input.is_none() {
            // Without a deadline only the writer can still name one.
            return false;
        }
        let snapshot = (self.snapshot.as_ref()).is_some_and(|snapshot| !snapshot.is_closed());
        snapshot
            || match target {
                Target::Task(_) => (self.details.as_ref()).is_some_and(|details| details.wanted()),
                Target::Node(_) => (self.rollup.as_ref()).is_some_and(|rollup| !rollup.is_closed()),
            }
    }

    fn observe_counter(&mut self, fact: CounterObservation) {
        if !self.read_tasks {
            return;
        }
        match fact {
            CounterObservation::Expected(expected) => {
                let expected: BTreeSet<_> = expected.iter().copied().collect();
                for index in 0..self.tasks.len() {
                    if !expected.contains(&self.tasks[index].task) {
                        self.settle_unstopped(index, false);
                    }
                }
            }
            CounterObservation::Stopped(counters) => {
                let Some(index) = self.task(counters.identity()) else {
                    return;
                };
                let row = &mut self.tasks[index];
                if matches!(row.state, Row::Waiting) {
                    row.stop = Some(counters.final_info_key());
                    self.start_read(Target::Task(index));
                }
            }
            CounterObservation::NotTaken(task) => {
                if let Some(index) = self.task(task) {
                    self.settle_unstopped(index, false);
                }
            }
            CounterObservation::Unavailable(task) => {
                if let Some(index) = self.task(task) {
                    self.settle_unstopped(index, true);
                }
            }
        }
    }

    fn task(&self, task: TaskIdentity) -> Option<usize> {
        let index = self.task_index.get(&task).copied();
        if index.is_none() {
            tracing::error!(%task, "Final Task counters name a Task outside the graph");
        }
        index
    }

    fn settle_unstopped(&mut self, index: usize, taken: bool) {
        let row = &mut self.tasks[index];
        if matches!(row.state, Row::Waiting) {
            row.taken = taken;
            row.state = Row::Settled(Err(ProfileDiagnosticMissing::TaskNotTerminal));
            self.unsettled_tasks -= 1;
        }
    }

    fn observe_node(&mut self, fact: NodeFact) {
        let Some(&index) = self.node_index.get(&fact.node) else {
            tracing::error!(node = ?fact.node, "Node statistics name a node outside the graph");
            return;
        };
        if !matches!(self.nodes[index].state, Row::Waiting) {
            return;
        }
        match fact.info {
            NodeInfo::Readable => self.start_read(Target::Node(index)),
            NodeInfo::Unreadable => {
                self.settle_node(index, Err(ProfileDiagnosticMissing::TaskNotTerminal))
            }
            // The node never ran, so it has nothing to contribute.
            NodeInfo::NeverEstablished => self.settle_node(index, Ok(None)),
        }
    }

    fn start_read(&mut self, target: Target) {
        let reading = Reading {
            tries: 1,
            failure: None,
            backing_off: false,
        };
        match target {
            Target::Task(index) => self.tasks[index].state = Row::Reading(reading),
            Target::Node(index) => self.nodes[index].state = Row::Reading(reading),
        }
        self.reading += 1;
        if self.expired {
            self.give_up(target, "cleanup ended first");
        } else {
            self.attempt(target);
        }
    }

    /// Connecting and queueing both count against the attempt's deadline.
    fn attempt(&mut self, target: Target) {
        let deadline = Instant::now() + MaxWait::DEFAULT_UPDATE;
        let transport = self.transport.clone();
        let expired = || FinalReadError::Unanswered("the read did not finish in time".into());
        let read = match target {
            Target::Task(index) => {
                let key = self.tasks[index].stop.expect("the Task reported its stop");
                async move {
                    let answer = timeout_at(deadline, transport.final_task_info(key, deadline));
                    let answer = answer.await.unwrap_or_else(|_| Err(expired()));
                    Done::Read(target, Answer::Task(answer))
                }
                .boxed()
            }
            Target::Node(index) => {
                let node = self.nodes[index].node;
                async move {
                    let answer = timeout_at(
                        deadline,
                        transport.final_node_execution_info(node, deadline),
                    );
                    let answer = answer.await.unwrap_or_else(|_| Err(expired()));
                    Done::Read(target, Answer::Node(answer))
                }
                .boxed()
            }
        };
        self.work.push(read);
    }

    fn finish_read(&mut self, target: Target, answer: Answer) {
        match (target, answer) {
            (Target::Task(index), Answer::Task(answer)) => match answer {
                Ok(FinalTaskInfoRead::Available(info)) => self.accept_task_info(index, info),
                Ok(FinalTaskInfoRead::Unavailable(outcome)) => {
                    tracing::debug!(task = %self.tasks[index].task, ?outcome, "Final task info is unavailable");
                    self.settle_task(index, Err(ProfileDiagnosticMissing::Unavailable(outcome)));
                }
                Err(FinalReadError::Refused(error)) => self.give_up(target, &error),
                Err(FinalReadError::Unanswered(error)) => self.unanswered(target, error),
            },
            (Target::Node(index), Answer::Node(answer)) => match answer {
                Ok(FinalNodeExecutionInfoRead::Available(info)) => {
                    self.settle_node(index, Ok(Some(info)));
                }
                Ok(FinalNodeExecutionInfoRead::Unavailable(outcome)) => {
                    tracing::debug!(node = ?self.nodes[index].node, ?outcome, "Final node execution info is unavailable");
                    self.settle_node(index, Err(ProfileDiagnosticMissing::Unavailable(outcome)));
                }
                Err(FinalReadError::Refused(error)) => self.give_up(target, &error),
                Err(FinalReadError::Unanswered(error)) => self.unanswered(target, error),
            },
            (Target::Task(_), Answer::Node(_)) | (Target::Node(_), Answer::Task(_)) => {
                unreachable!("each read answers its own request")
            }
        }
    }

    fn reading_mut(&mut self, target: Target) -> Option<&mut Reading> {
        match target {
            Target::Task(index) => match &mut self.tasks[index].state {
                Row::Reading(reading) => Some(reading),
                _ => None,
            },
            Target::Node(index) => match &mut self.nodes[index].state {
                Row::Reading(reading) => Some(reading),
                _ => None,
            },
        }
    }

    fn unanswered(&mut self, target: Target, error: String) {
        if !self.awaited(target) {
            self.give_up(target, &error);
            return;
        }
        let reading = self.reading_mut(target).expect("an unfinished read");
        let until = Instant::now() + backoff(reading.tries);
        reading.failure = Some(error);
        reading.backing_off = true;
        self.backing_off += 1;
        self.work.push(
            async move {
                sleep_until(until).await;
                Done::BackoffOver(target)
            }
            .boxed(),
        );
    }

    /// A row given up during its backoff leaves this timer without a target.
    fn end_backoff(&mut self, target: Target) {
        let Some(reading) = self.reading_mut(target) else {
            return;
        };
        reading.tries += 1;
        reading.backing_off = false;
        self.backing_off -= 1;
        self.attempt(target);
    }

    fn abandon_backoffs(&mut self) {
        let tasks = if self.awaited(Target::Task(0)) {
            0
        } else {
            self.tasks.len()
        };
        let nodes = if self.awaited(Target::Node(0)) {
            0
        } else {
            self.nodes.len()
        };
        for target in targets(tasks, nodes) {
            if let Some(reading) = self.reading_mut(target)
                && reading.backing_off
            {
                let error = reading.failure.take().unwrap_or_default();
                self.backing_off -= 1;
                self.give_up(target, &error);
            }
        }
    }

    fn give_up(&mut self, target: Target, error: &str) {
        let tries = self.reading_mut(target).expect("an unfinished read").tries;
        match target {
            Target::Task(index) => {
                let task = self.tasks[index].task;
                tracing::warn!(%task, tries, %error, "Final task info could not be read");
                self.settle_task(index, Err(ProfileDiagnosticMissing::ReadFailed));
            }
            Target::Node(index) => {
                let node = self.nodes[index].node;
                tracing::warn!(?node, tries, %error, "Final node execution info could not be read");
                self.settle_node(index, Err(ProfileDiagnosticMissing::ReadFailed));
            }
        }
    }

    fn accept_task_info(&mut self, index: usize, info: Arc<FinalTaskInfo>) {
        let row = &self.tasks[index];
        let requested = row.stop.expect("the Task reported its stop");
        if let Err(error) = verify_final_info_key(requested, info.key()) {
            tracing::warn!(task = %row.task, ?error, "Final task info belongs to another stop");
            self.settle_task(index, Err(ProfileDiagnosticMissing::StopVersionMismatch));
            return;
        }
        self.settle_task(index, Ok(info));
    }

    /// The Task's counters were recorded before its stop reached this job.
    /// A refused write leaves its row to the closing mark of the attempt.
    fn settle_task(
        &mut self,
        index: usize,
        result: Result<Arc<FinalTaskInfo>, ProfileDiagnosticMissing>,
    ) {
        let task = self.tasks[index].task;
        if let Some(details) = &self.details {
            details.observe(task, &result);
        }
        let keep = self.snapshot.is_some();
        self.tasks[index].state = Row::Settled(result.map(|info| keep.then_some(info)));
        self.unsettled_tasks -= 1;
        self.reading -= 1;
    }

    fn settle_node(
        &mut self,
        index: usize,
        result: Result<
            Option<RuntimeFilterParticipantTerminalTelemetryValue>,
            ProfileDiagnosticMissing,
        >,
    ) {
        let state = &mut self.nodes[index].state;
        self.reading -= usize::from(matches!(state, Row::Reading(_)));
        *state = Row::Settled(result);
        self.unsettled_nodes -= 1;
    }

    /// The split job can deliver in the same turn as the last other fact.
    fn take_delivered_split(&mut self) {
        let Some(source) = &mut self.split_source else {
            return;
        };
        self.split = match source.try_recv() {
            Ok(split) => split,
            Err(oneshot::error::TryRecvError::Empty) => return,
            Err(oneshot::error::TryRecvError::Closed) => {
                ProfileSplitDiagnostic::Missing(ProfileSplitDiagnosticMissing::SourceGone)
            }
        };
        self.split_source = None;
    }

    /// A snapshot needs a consumer and the recorded computation.
    fn publish_ready(&mut self, closure: ProfileDiagnosticClosure) {
        let Some(ready) = self.ready.filter(|_| self.snapshot.is_some()) else {
            return;
        };
        self.take_delivered_split();
        let snapshot = self.snapshot.take().expect("one snapshot");
        let tasks = self
            .tasks
            .iter()
            .map(|row| {
                let fact = match frozen(&row.state) {
                    Ok(Some(info)) => ProfileTaskDiagnostic::Available(info.clone()),
                    Ok(None) => unreachable!("content is kept until its snapshot"),
                    Err(missing) => ProfileTaskDiagnostic::Missing(missing),
                };
                (row.task, fact)
            })
            .collect();
        let mut contributions = Vec::with_capacity(self.nodes.len());
        let mut complete = true;
        for row in &self.nodes {
            match frozen(&row.state) {
                Ok(Some(info)) => {
                    contributions.push((row.node.worker_process_id(), info.clone()));
                }
                Ok(None) => {}
                Err(_) => complete = false,
            }
        }
        // The action may have stopped waiting. The value is then dropped here.
        let selected_at = self.clock.now();
        let _ = snapshot.send(Some(Arc::new(ProfileDiagnosticSnapshot {
            ready,
            closure,
            selected_at,
            runtime_filters: NodeExecutionRuntimeFilterContributions::from_selected_diagnostics(
                contributions,
                complete,
                self.nodes.len(),
            ),
            split: self.split,
            scans: self
                .scans
                .as_ref()
                .map(|scans| scans.snapshot_at(selected_at))
                .unwrap_or_default(),
            tasks,
            origins: self.tasks.iter().map(|row| row.origin).collect(),
        })));
        self.release_content();
    }

    fn publish_rollup(&mut self) {
        let participants: Option<Vec<_>> = self
            .nodes
            .iter()
            .filter_map(|row| match &row.state {
                Row::Settled(Ok(Some(info))) => {
                    Some(Some(RuntimeFilterParticipantTerminalTelemetry {
                        participant: RuntimeFilterTerminalParticipant {
                            process_id: row.node.worker_process_id(),
                        },
                        telemetry: info.clone(),
                    }))
                }
                Row::Settled(Ok(None)) => None,
                _ => Some(None),
            })
            .collect();
        let rollup = participants.map_or(
            RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            ),
            |participants| {
                RuntimeFilterTerminalRollupSnapshot::Available(
                    rollup_projected_node_execution_contributions(participants),
                )
            },
        );
        let _ = self.rollup.take().expect("one rollup").send(rollup);
        self.release_content();
    }

    /// Drop content that has reached every consumer of this job.
    fn release_content(&mut self) {
        if self.snapshot.is_some() {
            return;
        }
        for row in &mut self.tasks {
            if let Row::Settled(Ok(info)) = &mut row.state {
                *info = None;
            }
        }
        if self.rollup.is_none() {
            for row in &mut self.nodes {
                if let Row::Settled(Ok(info)) = &mut row.state {
                    *info = None;
                }
            }
        }
    }

    fn report_missing(&self) {
        if !self.read_tasks {
            return;
        }
        let (mut unread, mut mismatched, mut unavailable, mut unstopped) = (0, 0, 0, 0);
        let mut workers = BTreeSet::new();
        for row in self.tasks.iter().filter(|row| row.taken) {
            match frozen(&row.state) {
                Ok(_) => continue,
                Err(ProfileDiagnosticMissing::Unavailable(_)) => unavailable += 1,
                Err(ProfileDiagnosticMissing::StopVersionMismatch) => mismatched += 1,
                Err(ProfileDiagnosticMissing::TaskNotTerminal) => unstopped += 1,
                Err(_) => unread += 1,
            }
            workers.insert(row.task.worker_process_id());
        }
        if !workers.is_empty() {
            let workers: Vec<_> = workers.iter().map(ToString::to_string).collect();
            tracing::warn!(
                execution = ?self.execution,
                unread,
                mismatched,
                unavailable,
                unstopped,
                workers = workers.join(","),
                "Final statistics are missing for some Tasks"
            );
        }
    }
}

fn targets(tasks: usize, nodes: usize) -> impl Iterator<Item = Target> {
    let tasks = (0..tasks).map(Target::Task);
    tasks.chain((0..nodes).map(Target::Node))
}

/// What a row says at this moment. A read that already failed is a failure,
/// even if another attempt is on its way.
fn frozen<T>(state: &Row<T>) -> Result<Option<&T>, ProfileDiagnosticMissing> {
    match state {
        Row::Waiting => Err(ProfileDiagnosticMissing::TaskNotTerminal),
        Row::Reading(reading) if reading.failure.is_none() => {
            Err(ProfileDiagnosticMissing::ReadPending)
        }
        Row::Reading(_) => Err(ProfileDiagnosticMissing::ReadFailed),
        Row::Settled(Ok(content)) => Ok(content.as_ref()),
        Row::Settled(Err(missing)) => Err(*missing),
    }
}

fn backoff(tries: u32) -> Duration {
    let policy = TaskUpdateRetryPolicy::default();
    2u32.checked_pow(tries - 1)
        .and_then(|factor| policy.initial_backoff().checked_mul(factor))
        .map_or(policy.max_backoff(), |wait| wait.min(policy.max_backoff()))
}
