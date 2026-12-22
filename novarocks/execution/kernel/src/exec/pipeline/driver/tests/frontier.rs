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
//! Driver frontier selection, park races, and exact continuation order.

mod reported_steps;

use super::super::*;
use crate::exec::pipeline::step::StepResult;
use reported_steps::{Probe, Role, blocked, driver, sink};
use std::sync::atomic::AtomicUsize;

#[derive(Default)]
struct ResumableReceiver {
    offers: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    accepts: Arc<AtomicUsize>,
}

impl OperatorLifecycle for ResumableReceiver {
    fn name(&self) -> &str {
        "RESUMABLE_RECEIVER"
    }
}

impl StepOperator for ResumableReceiver {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn try_push(&mut self, _: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        self.offers.fetch_add(1, Ordering::AcqRel);
        if self.calls.load(Ordering::Acquire) == 0 {
            return InputResult::Deferred {
                input,
                next: AdmissionNext::ResumeExisting,
            };
        }
        self.accepts.fetch_add(1, Ordering::AcqRel);
        drop(input.accept());
        InputResult::Accepted(Ok(StepResult::new(None, NextStep::NeedInput, 0)))
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

#[test]
fn resume_existing_drives_the_receiver_before_retrying_the_same_input() {
    let source = Probe::new(Role::Source, Arc::new(Observable::new()));
    let source_calls = source.calls.clone();
    let receiver = ResumableReceiver::default();
    let calls = receiver.calls.clone();
    let offers = receiver.offers.clone();
    let accepts = receiver.accepts.clone();
    let mut driver = driver(vec![Box::new(source), Box::new(receiver)]);
    blocked(&mut driver, BlockedReason::InputEmpty);
    assert_eq!(source_calls.load(Ordering::Acquire), 1);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(offers.load(Ordering::Acquire), 2);
    assert_eq!(accepts.load(Ordering::Acquire), 1);
    assert!(driver.edge_chunks[0].is_none());
}

#[test]
fn a_notification_during_buffered_admission_preserves_the_retry() {
    let source = Probe::new(Role::Source, Arc::new(Observable::new()));
    let calls = source.calls.clone();
    let event = Arc::new(Observable::new());
    let gate = Probe::new(Role::Gate, event.clone());
    let ready = gate.ready.clone();
    let accepts = gate.accepts.clone();
    let mut driver = driver(vec![Box::new(source), Box::new(gate), sink()]);
    blocked(&mut driver, BlockedReason::OutputFull);
    assert!(driver.edge_chunks[0].is_some());
    assert_eq!(accepts.load(Ordering::Acquire), 0);

    // Publish between the worker's admission decision and its use of the
    // blocker. A second readiness probe here would lose the original wait.
    driver.set_ready();
    driver.frontier_waits.clear();
    let admission = driver.operators[1].buffered_input_admission();
    ready.store(true, Ordering::Release);
    event.notify_observers();
    let BufferedInputAdmission::Wait(wait) = admission else {
        panic!("the deferred edge must retain its admission wait");
    };
    driver.frontier_waits.push(wait.clone());
    assert!(matches!(
        driver.freeze_step_frontier_on_worker(),
        WorkerBlockDecision::Retry
    ));
    assert!(matches!(
        driver.step_frontier_on_worker().1,
        WorkerBlockDecision::Runnable
    ));

    blocked(&mut driver, BlockedReason::InputEmpty);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(accepts.load(Ordering::Acquire), 1);
    assert!(driver.edge_chunks[0].is_none());
}

#[test]
fn an_unfinished_driver_without_a_work_or_wait_obligation_fails() {
    let mut source = Probe::new(Role::Source, Arc::new(Observable::new()));
    source.next = NextStep::NeedInput;
    let mut driver = driver(vec![Box::new(source), sink()]);

    let DriverState::Failed(failure) = driver.process(Duration::ZERO) else {
        panic!("a driver cannot requeue with no originating obligation");
    };
    let crate::runtime::task::ExecutionFailureCause::Domain(cause) = failure.cause() else {
        panic!("expected a typed driver failure");
    };
    assert_eq!(
        cause.downcast_ref::<DriverFailure>(),
        Some(&DriverFailure::NoProgressObligation { driver_id: 1 })
    );
}

#[test]
fn a_notification_between_wait_selection_and_parking_requires_an_inline_recheck() {
    let source = Probe::new(Role::Source, Arc::new(Observable::new())).already_waiting();
    let mut driver = driver(vec![Box::new(source), sink()]);
    driver.blocked_terminal = driver.terminal_watch_on_worker();
    let wait = Arc::new(Observable::new());
    let generation = wait.generation();
    wait.notify_observers();

    assert!(
        driver
            .try_block_on_observable(BlockedReason::InputEmpty, wait, generation, None)
            .is_none()
    );
    assert!(driver.blocked_observable_snapshot().is_none());
}

struct PagedGate {
    inner: Probe,
    remaining: usize,
    visited: Arc<AtomicUsize>,
}

impl OperatorLifecycle for PagedGate {
    fn name(&self) -> &str {
        "PAGED_CONTROL_GATE"
    }
}

impl StepOperator for PagedGate {
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if self.remaining == 0 {
            return Ok(ControlStep::Active);
        }
        if !ctx.take_control_visit() {
            return Ok(ControlStep::PagePending);
        }
        self.remaining -= 1;
        self.visited.fetch_add(1, Ordering::AcqRel);
        Ok(if self.remaining == 0 {
            ControlStep::Active
        } else {
            ControlStep::PagePending
        })
    }

    fn initial_step(&self) -> NextStep {
        self.inner.initial_step()
    }
    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        assert_eq!(self.remaining, 0);
        self.inner.try_push(ctx, input)
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.inner.drive(ctx)
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        self.inner.finish(ctx)
    }
}

#[test]
fn zero_slice_resumes_control_pages_before_data_without_revisiting_a_completed_pass() {
    let source = Probe::new(Role::Source, Arc::new(Observable::new()));
    let source_calls = source.calls.clone();
    let gate = Probe::new(Role::Gate, Arc::new(Observable::new()));
    gate.ready.store(true, Ordering::Release);
    let accepted = gate.accepts.clone();
    let visited = Arc::new(AtomicUsize::new(0));
    let mut driver = driver(vec![
        Box::new(source),
        Box::new(PagedGate {
            inner: gate,
            remaining: 2,
            visited: visited.clone(),
        }),
    ]);

    for expected in [1, 2] {
        assert!(matches!(driver.process(Duration::ZERO), DriverState::Ready));
        assert_eq!(visited.load(Ordering::Acquire), expected);
        assert_eq!(source_calls.load(Ordering::Acquire), 0);
        assert_eq!(accepted.load(Ordering::Acquire), 0);
    }

    assert!(matches!(driver.process(Duration::ZERO), DriverState::Ready));
    assert_eq!(source_calls.load(Ordering::Acquire), 1);
    assert_eq!(accepted.load(Ordering::Acquire), 0);
    assert!(matches!(
        driver.process(Duration::ZERO),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    assert_eq!(visited.load(Ordering::Acquire), 2);
    assert_eq!(accepted.load(Ordering::Acquire), 1);
}

#[test]
fn finite_test_driver_resumes_existing_input_work_before_retrying_the_same_raw() {
    let mut receiver = ResumableReceiver::default();
    let offers = receiver.offers.clone();
    let accepts = receiver.accepts.clone();
    let calls = receiver.calls.clone();
    let state = RuntimeState::default();
    let mut helper = crate::exec::pipeline::test_driver::TestDriver::new(&mut receiver, &state);

    helper.accept_without_output(Chunk::default()).unwrap();

    assert_eq!(offers.load(Ordering::Acquire), 2);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(accepts.load(Ordering::Acquire), 1);
    assert!(matches!(helper.next(), NextStep::NeedInput));
}

struct ReservingReceiver {
    inner: ResumableReceiver,
    reservations: Arc<AtomicUsize>,
}

impl OperatorLifecycle for ReservingReceiver {
    fn name(&self) -> &str {
        "RESERVING_RECEIVER"
    }
}

impl StepOperator for ReservingReceiver {
    fn initial_step(&self) -> NextStep {
        self.inner.initial_step()
    }

    fn reserve_upstream(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<UpstreamPull> {
        self.reservations.fetch_add(1, Ordering::AcqRel);
        Ok(if self.inner.calls.load(Ordering::Acquire) == 0 {
            UpstreamPull::Busy
        } else {
            UpstreamPull::Uncovered
        })
    }

    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        self.inner.try_push(ctx, input)
    }

    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.inner.drive(ctx)
    }

    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        self.inner.finish(ctx)
    }
}

#[test]
fn busy_upstream_reservation_advances_the_original_receiver_before_pulling() {
    let source = Probe::new(Role::Source, Arc::new(Observable::new()));
    let pulls = source.calls.clone();
    let receiver = ResumableReceiver::default();
    let calls = receiver.calls.clone();
    let accepted = receiver.accepts.clone();
    let reservations = Arc::new(AtomicUsize::new(0));
    let mut driver = driver(vec![
        Box::new(source),
        Box::new(ReservingReceiver {
            inner: receiver,
            reservations: reservations.clone(),
        }),
    ]);

    assert!(matches!(driver.process(Duration::ZERO), DriverState::Ready));
    assert_eq!(reservations.load(Ordering::Acquire), 1);
    assert_eq!(calls.load(Ordering::Acquire), 0);
    assert_eq!(pulls.load(Ordering::Acquire), 0);

    assert!(matches!(driver.process(Duration::ZERO), DriverState::Ready));
    assert_eq!(reservations.load(Ordering::Acquire), 1);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(pulls.load(Ordering::Acquire), 0);

    assert!(matches!(
        driver.process(Duration::from_secs(1)),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    assert_eq!(reservations.load(Ordering::Acquire), 2);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(pulls.load(Ordering::Acquire), 1);
    assert_eq!(accepted.load(Ordering::Acquire), 1);
}

mod owned_steps;

// The proxy invalidates the private frontier but cannot identify a refund.
#[test]
fn output_and_forwarded_notifications_do_not_report_a_pool_recovery() {
    for forwarded in [false, true] {
        let event = Arc::new(Observable::new());
        let receiver = Probe::new(Role::Gate, event.clone());
        let source = Probe::new(Role::Source, Arc::new(Observable::new()));
        let mut driver = driver(vec![Box::new(source), Box::new(receiver), sink()]);
        blocked(&mut driver, BlockedReason::OutputFull);
        let (endpoint, before, _) = driver.blocked_observable_snapshot().unwrap();
        if forwarded {
            endpoint.notify_observers();
        } else {
            event.notify_observers();
        }
        assert_ne!(endpoint.generation(), before);
        assert_eq!(driver.memory_wake_reason(Instant::now()), MemoryWake::Other);
    }
}
