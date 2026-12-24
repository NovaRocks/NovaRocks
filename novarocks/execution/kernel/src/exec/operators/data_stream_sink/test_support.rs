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

//! Test-only transport authors demand grants and custody observations; it never
//! authors Consumed. Blocked calls retain the real sender activity until exit.

use super::*;
use crate::runtime::execution_runtime::ExecutionRuntime;
use crate::runtime::task::io::exchange_unit::*;
use novarocks_execution_types::{ExchangeStreamIdentity, TaskFailurePhase, TaskIdentity};
use novarocks_failure_types::FailureFact;
use std::collections::{BTreeMap, BTreeSet};
use tokio_util::sync::CancellationToken;

/// Each test owns this exact Task, runtime and scripted transport. No runner
/// isolation or thread reuse can substitute another test's terminal state.
pub(super) struct Fixture {
    error: Arc<RuntimeErrorState>,
    state: RuntimeState,
    transport: Arc<UnitTransport>,
}
impl Fixture {
    pub(super) fn new() -> Self {
        let owner = crate::runtime::task_control::test_support::Owner::new();
        Self::with_error(Arc::new(RuntimeErrorState::for_task(Arc::new(
            owner.view(TaskFailurePhase::Execution),
        ))))
    }
    pub(super) fn with_error(error: Arc<RuntimeErrorState>) -> Self {
        let runtime = crate::runtime::execution_runtime::test_execution_runtime();
        Self::with_error_and_runtime(error, runtime)
    }
    pub(super) fn with_runtime(
        runtime: Arc<ExecutionRuntime>,
    ) -> (Self, Arc<crate::runtime::task_control::test_support::Owner>) {
        let owner = crate::runtime::task_control::test_support::Owner::new();
        let error = Arc::new(RuntimeErrorState::for_task(Arc::new(
            owner.view(TaskFailurePhase::Execution),
        )));
        (Self::with_error_and_runtime(error, runtime), owner)
    }
    fn with_error_and_runtime(
        error: Arc<RuntimeErrorState>,
        runtime: Arc<ExecutionRuntime>,
    ) -> Self {
        let source = error.task_identity().expect("original Task owner");
        let state = RuntimeState::new(
            None,
            None,
            Some(source.query_execution_id().query_id()),
            Some(UniqueId::new(1, 2)),
            Some(runtime),
            error.clone(),
        );
        Self {
            error,
            state,
            transport: Arc::new(UnitTransport::default()),
        }
    }
    pub(super) fn state(&self) -> RuntimeState {
        self.state.clone()
    }
    pub(super) fn transport(&self) -> Arc<UnitTransport> {
        self.transport.clone()
    }
    pub(super) fn destination_task(&self, ordinal: u32) -> TaskIdentity {
        let source = self.error.task_identity().unwrap();
        TaskIdentity::new(
            source.query_execution_id(),
            novarocks_execution_types::StageId::new(2).unwrap(),
            novarocks_execution_types::TaskId::new(ordinal).unwrap(),
            source.worker_process_id(),
        )
    }
}
pub(super) fn bind_test_operator(fixture: &Fixture, op: &mut DataStreamSinkOperator) {
    let error = op.error_state.clone().expect("original Task control");
    assert!(
        Arc::ptr_eq(&error, &fixture.error),
        "sink and context must retain the same original Task"
    );
    let source = fixture.error.task_identity().unwrap();
    for destination in &op.input.destinations {
        let target = destination.task_identity();
        assert_eq!(target.query_execution_id(), source.query_execution_id());
    }
    if op.edge_gates.is_none() {
        gate_destinations(op, op.input.destinations.clone());
        let edges = op
            .edge_gates
            .as_ref()
            .unwrap()
            .edges()
            .map(|(edge, _)| edge)
            .collect::<Vec<_>>();
        if !edges.is_empty() {
            open_edges(op, &edges);
        }
    }
    let state = fixture.state();
    op.bind_runtime_state(&state)
        .expect("real runtime, Task, exact roster and gate binding");
}
pub(super) fn share_factory_binding(
    first: &DataStreamSinkOperator,
    second: &mut DataStreamSinkOperator,
) {
    second.send_group = first.send_group.clone();
    second.send_buffer = first.send_buffer.clone();
    second.send_observable = first.send_observable.clone();
    second.transmitter = first.transmitter.clone();
    second.edge_gates = first.edge_gates.clone();
    second.error_state = first.error_state.clone();
    second.finish_state = first.finish_state.clone();
    second.output_groups = first.output_groups.clone();
    second.input.destinations = first.input.destinations.clone();
}

type Retry = Box<dyn FnOnce() + Send + 'static>;
#[derive(Default)]
struct TransportState {
    frames: Vec<ExchangeUnitFrame>,
    ends: Vec<(ExchangeStreamIdentity, ExchangeEnd)>,
    standalone_ends: usize,
    facts: BTreeMap<ExchangeStreamIdentity, ExchangeStreamFacts>,
    watches: BTreeMap<ExchangeStreamIdentity, ExchangeGrantWake>,
    fenced_routes: BTreeSet<ExchangeStreamIdentity>,
    demands: Vec<ExchangeDemandEntry>,
    retries: VecDeque<Retry>,
    refusal: Option<FailureFact>,
}
pub(super) struct UnitTransport {
    state: Mutex<TransportState>,
    grant: AtomicBool,
}
impl Default for UnitTransport {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            grant: AtomicBool::new(true),
        }
    }
}
impl UnitTransport {
    pub(super) fn frames(&self) -> Vec<ExchangeUnitFrame> {
        self.state.lock().unwrap().frames.clone()
    }
    pub(super) fn take_frames(&self) -> Vec<ExchangeUnitFrame> {
        std::mem::take(&mut self.state.lock().unwrap().frames)
    }
    pub(super) fn take_ends(&self) -> Vec<(ExchangeStreamIdentity, ExchangeEnd)> {
        let mut state = self.state.lock().unwrap();
        state.standalone_ends = 0;
        std::mem::take(&mut state.ends)
    }
    pub(super) fn call_count(&self) -> usize {
        let state = self.state.lock().unwrap();
        state.frames.len() + state.standalone_ends
    }
    pub(super) fn fail_delivery(&self, fact: FailureFact) {
        self.state.lock().unwrap().refusal = Some(fact);
    }
    pub(super) fn fence(&self, stream: ExchangeStreamIdentity) {
        self.state.lock().unwrap().fenced_routes.insert(stream);
    }
    pub(super) fn withhold_grants(&self) {
        self.grant.store(false, Ordering::Release);
    }
    pub(super) fn grant_pending(&self) {
        self.grant.store(true, Ordering::Release);
        let wakes = {
            let mut state = self.state.lock().unwrap();
            for entry in state.demands.clone() {
                if let ExchangeDemandOperation::Register(demand) = entry.operation {
                    let facts = state.facts.entry(entry.stream).or_default();
                    Self::grant_backlog(facts, &demand);
                }
            }
            state
                .watches
                .iter()
                .map(|(stream, wake)| {
                    (
                        wake.clone(),
                        state.facts.get(stream).copied().unwrap_or_default(),
                    )
                })
                .collect::<Vec<_>>()
        };
        for (wake, facts) in wakes {
            wake(ExchangeGrantNotice::Facts(facts));
        }
    }
    pub(super) fn grant_stream(&self, stream: ExchangeStreamIdentity) {
        let (wake, facts) = {
            let mut state = self.state.lock().unwrap();
            for entry in state
                .demands
                .clone()
                .into_iter()
                .filter(|entry| entry.stream == stream)
            {
                if let ExchangeDemandOperation::Register(demand) = entry.operation {
                    Self::grant_backlog(state.facts.entry(stream).or_default(), &demand);
                }
            }
            (
                state
                    .watches
                    .get(&stream)
                    .expect("selected stream enrolled")
                    .clone(),
                state.facts[&stream],
            )
        };
        wake(ExchangeGrantNotice::Facts(facts));
    }
    pub(super) fn demands(&self) -> Vec<ExchangeDemandEntry> {
        self.state.lock().unwrap().demands.clone()
    }
    fn grant_backlog(facts: &mut ExchangeStreamFacts, backlog: &ExchangeBacklog) {
        let end = backlog
            .checked_ranges()
            .unwrap()
            .last()
            .unwrap()
            .end_offset()
            .unwrap();
        facts.credit_end_offset = facts.credit_end_offset.max(end);
    }

    fn observe_end(facts: &mut ExchangeStreamFacts, end: ExchangeEnd) {
        facts.observed_end_sequence = Some(end.sequence);
        if facts.custody_through + 1 == end.sequence.get() {
            facts.custody_through = end.sequence.get();
        }
    }

    fn complete(
        &self,
        frame: ExchangeUnitFrame,
        activity: ExchangeCallActivity,
        done: ExchangeDeliveryCallback,
    ) {
        let outcome = {
            let mut state = self.state.lock().unwrap();
            state.frames.push(frame.clone());
            if let Some(fact) = state.refusal {
                ExchangeCallOutcome::Refused(fact)
            } else {
                let stream = frame.receiver.stream;
                if let Some(end) = frame.receiver.terminal_end {
                    state.ends.push((stream, end));
                }
                let facts = state.facts.entry(stream).or_default();
                let request_range = frame.receiver.request_range().expect("nonempty data batch");
                for unit in &frame.receiver.units {
                    assert_eq!(unit.range.wire_bytes, unit.payload.len() as u64);
                    assert!(facts.credit_end_offset >= unit.range.end_offset().unwrap());
                }
                assert!(request_range.first.get() <= facts.custody_through + 1);
                facts.custody_through = facts.custody_through.max(request_range.last.get());
                if let Some(end) = frame.receiver.terminal_end {
                    Self::observe_end(facts, end);
                }
                if self.grant.load(Ordering::Acquire)
                    && let Some(backlog) = &frame.receiver.backlog
                {
                    Self::grant_backlog(facts, backlog);
                }
                ExchangeCallOutcome::Observed(ExchangeUnitReceipt {
                    request_range,
                    verdict: ExchangeAdmissionVerdict::Applied,
                    facts: *facts,
                })
            }
        };
        done(outcome);
        drop(activity);
    }
}
impl ExchangeFrameTransmitter for UnitTransport {
    fn exchange_delivery_fits(&self, _: ExchangeDeliverySizing<'_>) -> bool {
        true
    }
    fn exchange_backlog_fits(&self, _: ExchangeStreamIdentity, _: &ExchangeBacklog) -> bool {
        true
    }
    fn deliver_unit(
        &self,
        frame: ExchangeUnitFrame,
        _stop: CancellationToken,
        activity: ExchangeCallActivity,
        done: ExchangeDeliveryCallback,
    ) {
        self.complete(frame, activity, done);
    }
    fn register_unit_demands(
        &self,
        _destination: RuntimeEndpoint,
        entries: Vec<ExchangeDemandEntry>,
        _stop: CancellationToken,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        done: ExchangeDemandCallback,
    ) {
        let facts = {
            let mut state = self.state.lock().unwrap();
            state.demands.extend(entries.iter().cloned());
            entries
                .into_iter()
                .map(|entry| {
                    if state.fenced_routes.contains(&entry.stream) {
                        return (entry.stream, Err(EXCHANGE_ROUTE_FAILURE_STOP));
                    }
                    if let ExchangeDemandOperation::TerminalEnd(end) = &entry.operation {
                        state.ends.push((entry.stream, *end));
                        state.standalone_ends += 1;
                    }
                    let facts = state.facts.entry(entry.stream).or_default();
                    match entry.operation {
                        ExchangeDemandOperation::Register(backlog)
                            if self.grant.load(Ordering::Acquire) =>
                        {
                            Self::grant_backlog(facts, &backlog);
                        }
                        ExchangeDemandOperation::Register(_) => {}
                        ExchangeDemandOperation::TerminalEnd(end) => Self::observe_end(facts, end),
                        ExchangeDemandOperation::StopSender => facts.sender_stopped = true,
                    }
                    (entry.stream, Ok(*facts))
                })
                .collect()
        };
        done(ExchangeDemandCallOutcome::Observed(
            std::num::NonZeroUsize::new(16 * 1024 * 1024).unwrap(),
            facts,
        ));
        drop(activity);
    }
    fn notify_sender_stopped(&self, _: &RuntimeEndpoint, stream: ExchangeStreamIdentity) {
        let mut state = self.state.lock().unwrap();
        state.facts.entry(stream).or_default().sender_stopped = true;
    }
    fn watch_unit_facts(
        &self,
        _destination: RuntimeEndpoint,
        stream: ExchangeStreamIdentity,
        wake: ExchangeGrantWake,
    ) -> Result<(), FailureFact> {
        self.state.lock().unwrap().watches.insert(stream, wake);
        Ok(())
    }
    fn forget_unit_facts(&self, stream: ExchangeStreamIdentity) {
        self.state.lock().unwrap().watches.remove(&stream);
    }
    fn schedule_unit_retry(
        &self,
        _delay: Duration,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        task: Retry,
    ) -> Result<(), FailureFact> {
        self.state
            .lock()
            .unwrap()
            .retries
            .push_back(Box::new(move || {
                task();
                drop(activity);
            }));
        Ok(())
    }
}

pub(super) struct BlockingEosTransmitter {
    pub(super) transport: Arc<UnitTransport>,
    pub(super) entered: mpsc::Sender<()>,
    pub(super) release: Arc<Mutex<mpsc::Receiver<()>>>,
    pub(super) calls: AtomicUsize,
}
impl ExchangeFrameTransmitter for BlockingEosTransmitter {
    fn exchange_delivery_fits(&self, _: ExchangeDeliverySizing<'_>) -> bool {
        true
    }
    fn exchange_backlog_fits(&self, _: ExchangeStreamIdentity, _: &ExchangeBacklog) -> bool {
        true
    }
    fn deliver_unit(
        &self,
        _: ExchangeUnitFrame,
        _: CancellationToken,
        _: ExchangeCallActivity,
        _: ExchangeDeliveryCallback,
    ) {
        panic!("empty sink does not issue data Deliver");
    }
    fn register_unit_demands(
        &self,
        destination: RuntimeEndpoint,
        entries: Vec<ExchangeDemandEntry>,
        stop: CancellationToken,
        activity: ExchangeCallActivity,
        done: ExchangeDemandCallback,
    ) {
        if !matches!(
            entries.as_slice(),
            [ExchangeDemandEntry {
                operation: ExchangeDemandOperation::TerminalEnd(_),
                ..
            }]
        ) {
            self.transport
                .register_unit_demands(destination, entries, stop, activity, done);
            return;
        }
        self.calls.fetch_add(1, Ordering::AcqRel);
        let release = self.release.clone();
        let transport = self.transport.clone();
        let entered = self.entered.clone();
        std::thread::spawn(move || {
            entered.send(()).expect("observe actual active call");
            let _ = release.lock().unwrap().recv();
            transport.register_unit_demands(destination, entries, stop, activity, done);
        });
    }
    fn notify_sender_stopped(&self, destination: &RuntimeEndpoint, stream: ExchangeStreamIdentity) {
        self.transport.notify_sender_stopped(destination, stream);
    }
    fn watch_unit_facts(
        &self,
        destination: RuntimeEndpoint,
        stream: ExchangeStreamIdentity,
        wake: ExchangeGrantWake,
    ) -> Result<(), FailureFact> {
        self.transport.watch_unit_facts(destination, stream, wake)
    }
    fn forget_unit_facts(&self, stream: ExchangeStreamIdentity) {
        self.transport.forget_unit_facts(stream);
    }
    fn schedule_unit_retry(
        &self,
        delay: Duration,
        activity: crate::runtime::task::io::exchange_unit::ExchangeCallActivity,
        task: Retry,
    ) -> Result<(), FailureFact> {
        self.transport.schedule_unit_retry(delay, activity, task)
    }
}
