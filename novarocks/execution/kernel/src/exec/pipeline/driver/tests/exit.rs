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
//! Order, reason and reporting of one driver's operator exits.
use super::super::demand_test_support::integer;
use super::super::*;
use crate::exec::pipeline::operator::{ExitReason, OperatorLifecycle};
use crate::exec::pipeline::operator_exit::{ExitWait, test_support::poll_driver_exit};
use std::task::ready;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Event {
    Begin(usize, ExitReason),
    Exit(usize),
    Drop(usize),
}
type Log = Arc<Mutex<Vec<Event>>>;

/// Local work that an exiting operator waits for.
struct Gate {
    open: AtomicBool,
    changed: Observable,
}
impl Gate {
    fn new(open: bool) -> Arc<Self> {
        Arc::new(Self {
            open: AtomicBool::new(open),
            changed: Observable::new(),
        })
    }
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.changed.notify_observers();
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    None,
    BeginError,
    BeginPanic,
    PollError,
    PollPanic,
    DropPanic,
}
struct Owner {
    index: usize,
    log: Log,
    gate: Arc<Gate>,
    wait: ExitWait,
    fault: Fault,
    /// Ends the wait for the gate, like a sink that no longer needs its peer.
    stopped_by: Option<Arc<crate::runtime::runtime_state::RuntimeErrorState>>,
    edge: Option<std::sync::Weak<dyn arrow::array::Array>>,
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.log.lock().unwrap().push(Event::Drop(self.index));
        assert!(self.fault != Fault::DropPanic, "scripted drop panic");
    }
}
fn failure() -> ExecutionFailure {
    novarocks_functions::KernelFailure::ResourceExhausted.into()
}
impl OperatorLifecycle for Owner {
    fn name(&self) -> &str {
        "EXIT_OWNER"
    }
    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        if let Some(edge) = &self.edge
            && edge.upgrade().is_some()
        {
            return Err(failure());
        }
        self.log
            .lock()
            .unwrap()
            .push(Event::Begin(self.index, reason));
        assert!(self.fault != Fault::BeginPanic, "scripted begin panic");
        if self.fault == Fault::BeginError {
            return Err(failure());
        }
        Ok(())
    }
    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        let stopped = self
            .stopped_by
            .as_ref()
            .is_some_and(|control| control.is_stopped());
        let gate = &self.gate;
        let _ = ready!(self.wait.poll(&gate.changed, cx, || {
            Ok(stopped || gate.open.load(Ordering::SeqCst))
        }));
        self.log.lock().unwrap().push(Event::Exit(self.index));
        assert!(self.fault != Fault::PollPanic, "scripted poll panic");
        Poll::Ready(if self.fault == Fault::PollError {
            Err(failure())
        } else {
            Ok(())
        })
    }
}
impl crate::exec::pipeline::shape::SourceKernel for Owner {
    fn start(&self) -> crate::exec::pipeline::shape::SourceStart {
        crate::exec::pipeline::shape::SourceStart::Finished
    }
    fn poll_output(
        &mut self,
        _: &mut DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        panic!("exit-only owner has no data work")
    }
}
fn owners(count: usize) -> (Vec<Owner>, Log) {
    let log = Log::default();
    let owners = (0..count)
        .map(|index| Owner {
            index,
            log: log.clone(),
            gate: Gate::new(true),
            wait: ExitWait::default(),
            fault: Fault::None,
            stopped_by: None,
            edge: None,
        })
        .collect();
    (owners, log)
}
fn driver_on(owners: Vec<Owner>, state: Arc<RuntimeState>) -> Driver {
    Driver::new(
        1,
        owners
            .into_iter()
            .map(|owner| {
                Box::new(crate::exec::pipeline::shape::Source::new(owner)) as Box<dyn Operator>
            })
            .collect(),
        None,
        vec![],
        state,
        None,
    )
}
fn driver(owners: Vec<Owner>) -> Driver {
    driver_on(owners, Arc::new(RuntimeState::default()))
}
fn events(log: &Log) -> Vec<Event> {
    log.lock().unwrap().clone()
}

#[test]
fn every_exit_starts_once_and_each_operator_drops_as_it_leaves() {
    for (verdict, reason) in [
        (DriverState::Finished, ExitReason::Finished),
        (DriverState::Canceled, ExitReason::Canceled),
        (DriverState::Failed(failure()), ExitReason::Failed),
    ] {
        let (mut owners, log) = owners(3);
        let gate = Gate::new(false);
        owners[1].gate = gate.clone();
        let mut driver = driver(owners);
        assert_eq!(driver.finish_with_state(verdict.clone()), verdict);
        assert!(events(&log).is_empty(), "the runner starts the exit");
        assert!(poll_driver_exit(&mut driver).is_pending());
        let mut expected = vec![
            Event::Begin(0, reason),
            Event::Begin(1, reason),
            Event::Begin(2, reason),
            Event::Exit(0),
            Event::Drop(0),
            Event::Exit(2),
            Event::Drop(2),
        ];
        assert_eq!(events(&log), expected, "a waiting sibling delays nobody");
        assert_eq!(driver.pending_exits().count(), 1);
        let (wake, observed) = driver.exit_wait();
        assert!(poll_driver_exit(&mut driver).is_pending());
        assert_eq!(wake.generation(), observed, "a poll does not wake itself");
        gate.open();
        assert_ne!(wake.generation(), observed, "the local work wakes it");
        assert!(poll_driver_exit(&mut driver).is_ready());
        expected.extend([Event::Exit(1), Event::Drop(1)]);
        assert_eq!(events(&log), expected);
        drop(driver);
        assert_eq!(events(&log), expected);
    }
}

#[test]
fn an_exit_starts_after_the_edges_returned_their_data() {
    let (mut owners, log) = owners(2);
    let (chunk, array) = integer(7);
    for owner in &mut owners {
        owner.edge = Some(array.clone());
    }
    let mut driver = driver(owners);
    driver.edge_chunks[0] = Some(RawInput::for_test(chunk));
    assert!(array.upgrade().is_some());
    driver.finish_with_state(DriverState::Canceled);
    assert!(poll_driver_exit(&mut driver).is_ready());
    assert_eq!(
        &events(&log)[..2],
        [
            Event::Begin(0, ExitReason::Canceled),
            Event::Begin(1, ExitReason::Canceled)
        ]
    );
}

#[test]
fn a_stop_during_a_normal_exit_wakes_it_without_another_begin() {
    let state = Arc::new(RuntimeState::default());
    let (mut owners, log) = owners(1);
    owners[0].gate = Gate::new(false);
    owners[0].stopped_by = Some(state.error_state());
    let mut driver = driver_on(owners, state.clone());
    driver.finish_with_state(DriverState::Finished);
    assert!(poll_driver_exit(&mut driver).is_pending());
    assert!(!driver.exit_saw_stop());
    let (wake, observed) = driver.exit_wait();
    state.error_state().set_error(failure());
    assert_ne!(wake.generation(), observed);
    assert!(poll_driver_exit(&mut driver).is_ready());
    assert!(driver.exit_saw_stop());
    assert_eq!(
        events(&log),
        [
            Event::Begin(0, ExitReason::Finished),
            Event::Exit(0),
            Event::Drop(0)
        ]
    );
}

#[test]
fn an_exit_error_is_reported_once_and_keeps_the_verdict() {
    for verdict in [DriverState::Finished, DriverState::Canceled] {
        for fault in [Fault::BeginError, Fault::PollError] {
            let (mut owners, log) = owners(7);
            for owner in &mut owners {
                owner.fault = fault;
            }
            let mut driver = driver(owners);
            driver.finish_with_state(verdict.clone());
            assert!(poll_driver_exit(&mut driver).is_ready());
            assert_eq!(driver.terminal(), Some(&verdict));
            let control = driver.runtime_state.error_state();
            assert!(control.error().is_none(), "cleanup is no original failure");
            assert_eq!(control.local_cleanup_count(), 7);
            assert_eq!(events(&log).len(), 3 * 7, "every operator still left");
        }
    }
}

#[test]
fn one_failed_exit_is_reported_while_a_sibling_still_owns_work() {
    let (mut owners, log) = owners(2);
    owners[0].fault = Fault::PollError;
    let gate = Gate::new(false);
    owners[1].gate = gate.clone();
    let mut driver = driver(owners);
    driver.finish_with_state(DriverState::Finished);
    assert!(poll_driver_exit(&mut driver).is_pending());
    let control = driver.runtime_state.error_state();
    assert_eq!(control.local_cleanup_count(), 1);
    assert!(events(&log).contains(&Event::Drop(0)));
    assert!(!events(&log).contains(&Event::Drop(1)));
    gate.open();
    assert!(poll_driver_exit(&mut driver).is_ready());
    assert_eq!(control.local_cleanup_count(), 1);
}

#[test]
fn originating_step_failure_is_visible_before_pending_owner_exit() {
    let (mut owners, _) = owners(2);
    owners[0].fault = Fault::PollError;
    let gate = Gate::new(false);
    owners[1].gate = gate.clone();
    let mut driver = driver(owners);
    let primary: ExecutionFailure = novarocks_functions::KernelFailure::InvalidProgram(
        novarocks_functions::KernelDiagnostic::new("originating synchronous step failure"),
    )
    .into();
    assert_eq!(
        driver.finish_with_state(DriverState::Failed(primary.clone())),
        DriverState::Failed(primary.clone())
    );
    assert_eq!(driver.runtime_state.error(), Some(primary.clone()));
    assert!(poll_driver_exit(&mut driver).is_pending());
    gate.open();
    assert!(poll_driver_exit(&mut driver).is_ready());
    assert_eq!(driver.runtime_state.error(), Some(primary));
}

#[test]
fn a_panicking_exit_hook_is_reported_and_neither_keeps_its_owner_nor_stops_siblings() {
    for fault in [Fault::BeginPanic, Fault::PollPanic, Fault::DropPanic] {
        let (mut owners, log) = owners(3);
        owners[1].fault = fault;
        let mut driver = driver(owners);
        driver.finish_with_state(DriverState::Finished);
        assert!(poll_driver_exit(&mut driver).is_ready(), "{fault:?}");
        let control = driver.runtime_state.error_state();
        assert!(control.error().is_none());
        assert!(control.local_exit_fault().is_none());
        assert_eq!(control.local_cleanup_count(), 1, "{fault:?}");
        let events = events(&log);
        for index in 0..3 {
            for event in [
                Event::Begin(index, ExitReason::Finished),
                Event::Drop(index),
            ] {
                assert_eq!(events.iter().filter(|seen| **seen == event).count(), 1);
            }
        }
        assert!(events.contains(&Event::Exit(0)) && events.contains(&Event::Exit(2)));
    }
}
