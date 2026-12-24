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

//! The original prepared driver slots, before the executor's pure handoff.
//! This is cold start/rejection ownership, not a driver-step scheduling layer.

use super::*;
use crate::runtime::dispatch_metrics::ReadyEnqueueCause;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::ExecutionReason;
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection, FailureReason};
use std::{any::Any, mem::ManuallyDrop, num::NonZeroU16};

type Payload = ManuallyDrop<Box<dyn Any + Send>>;

#[derive(Clone, Copy, Debug)]
struct StartFault(u16);
impl std::fmt::Display for StartFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "original driver start/retirement phase {} did not exit",
            self.0
        )
    }
}
impl std::error::Error for StartFault {}
impl FailureProjection for StartFault {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            if [
                ExecutionReason::DriverStartDuplicateSubmission,
                ExecutionReason::DriverRetirementRetainedWork,
            ]
            .into_iter()
            .any(|reason| self.0 == reason.code().get())
            {
                FailureClass::Invariant
            } else {
                FailureClass::Unexpected
            },
            FailureReason::new(
                novarocks_failure_types::domain::EXECUTION,
                NonZeroU16::new(self.0).expect("fixed nonzero start reason"),
            ),
        )
    }
}

/// One borrowed call, its opaque destructor and two diagnostic publications.
/// Every secondary payload remains in this same fixed phase. No Any is a Task source.
pub(crate) struct Phase {
    started: bool,
    returned: bool,
    unknown: bool,
    payloads: [Option<Payload>; 6],
}
impl Phase {
    pub(super) fn new() -> Self {
        Self {
            started: false,
            returned: false,
            unknown: false,
            payloads: std::array::from_fn(|_| None),
        }
    }
    pub(super) fn run<T: Copy>(
        &mut self,
        control: &RuntimeErrorState,
        reason: u16,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        if self.started {
            return None;
        }
        self.started = true;
        match catch_unwind(AssertUnwindSafe(action)) {
            Ok(value) => {
                self.returned = true;
                Some(value)
            }
            Err(payload) => {
                self.unknown = true;
                self.payloads[0] = Some(ManuallyDrop::new(payload));
                self.report(control, reason);
                None
            }
        }
    }
    fn report(&mut self, control: &RuntimeErrorState, reason: u16) {
        let cause = ExecutionFailure::from_domain(StartFault(reason));
        // Health precedes any opaque destructor. Reporting itself has
        // its own two fixed payload pairs and does not recurse.
        for (slot, report) in [
            (
                2,
                RuntimeErrorState::report_unresolved_exit
                    as fn(&RuntimeErrorState, &ExecutionFailure),
            ),
            (4, RuntimeErrorState::report_cleanup),
        ] {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| report(control, &cause))) {
                self.payloads[slot] = Some(ManuallyDrop::new(payload));
            }
        }
        for slot in [0, 2, 4] {
            if let Some(payload) = self.payloads[slot].take()
                && let Err(secondary) =
                    catch_unwind(AssertUnwindSafe(|| drop(ManuallyDrop::into_inner(payload))))
            {
                self.payloads[slot + 1] = Some(ManuallyDrop::new(secondary));
            }
        }
    }
    pub(super) fn run_metadata<T: Copy>(
        &mut self,
        reporter: &crate::runtime::task_control::ExecutionExitReporter,
        reason: u16,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        if self.started {
            return None;
        }
        self.started = true;
        match catch_unwind(AssertUnwindSafe(action)) {
            Ok(value) => {
                self.returned = true;
                Some(value)
            }
            Err(payload) => {
                self.unknown = true;
                self.payloads[0] = Some(ManuallyDrop::new(payload));
                // This original reporter owns only Arc<Health> + Copy origin.
                // The RuntimeErrorState may already have been destroyed.
                reporter.report(StartFault(reason).failure_fact());
                let payload = self.payloads[0].take().unwrap();
                if let Err(secondary) =
                    catch_unwind(AssertUnwindSafe(|| drop(ManuallyDrop::into_inner(payload))))
                {
                    self.payloads[1] = Some(ManuallyDrop::new(secondary));
                }
                None
            }
        }
    }
    pub(super) fn is_unknown(&self) -> bool {
        self.unknown
    }
    fn reset_observation(&mut self) {
        assert!(self.returned && !self.unknown);
        self.started = false;
        self.returned = false;
    }
}

enum Work {
    Prepared(ManuallyDrop<Box<DriverRunner>>),
    Retiring(ManuallyDrop<Box<DriverRunner>>),
    Transferred,
}
struct Slot {
    work: Work,
    attachment: Phase,
    activation: Option<ManuallyDrop<Arc<DriverGroupCompletion>>>,
    activation_held: bool,
    activate: Phase,
    activate_drop: Phase,
    activate_control_drop: Phase,
}
impl Slot {
    fn new(runner: Box<DriverRunner>) -> Self {
        let activation = runner.completion.clone();
        Self {
            work: Work::Prepared(ManuallyDrop::new(runner)),
            attachment: Phase::new(),
            activation: Some(ManuallyDrop::new(activation)),
            activation_held: false,
            activate: Phase::new(),
            activate_drop: Phase::new(),
            activate_control_drop: Phase::new(),
        }
    }
    fn empty(&self) -> bool {
        matches!(self.work, Work::Transferred) && self.activation.is_none()
    }
}

struct State {
    slots: Vec<Option<Slot>>,
    loaned: Vec<bool>,
    drain_started: bool,
    retirement_done: Vec<bool>,
    busy: usize,
    metadata: [Option<Phase>; 8],
    initial_failure: Option<ManuallyDrop<ExecutionFailure>>,
    metadata_complete: bool,
    metadata_unknown: bool,
    submission_started: bool,
}

#[cfg(test)]
type ReserveBatch =
    fn(&ExecutorShared, &mut VecDeque<Box<DriverRunner>>, usize) -> Result<(), TryReserveError>;

/// Prepared owns one handle. Reaper continuations borrow the same original Arc.
/// There is no new per-poll allocation, Task conclusion port or global park map.
pub(crate) struct DriverBatch {
    inner: Arc<BatchOwner>,
    drop_drain: bool,
    #[cfg(test)]
    pub(crate) test_reserve: Option<ReserveBatch>,
}
pub(super) struct BatchOwner {
    state: Mutex<State>,
    pin: Mutex<Option<Arc<Self>>>,
    count: usize,
}
impl DriverBatch {
    fn reserve(
        count: usize,
        memory: Option<&crate::runtime::query_memory::QueryMemoryBinding>,
    ) -> ExecutionResult<Self> {
        use crate::exec::pipeline::executor::{allocation_failure, reserve_task_array};
        let mut slots = Vec::new();
        reserve_task_array::<Option<Slot>>(
            memory,
            count,
            slots.len(),
            slots.capacity(),
            "reserve Task driver slots",
            |additional| slots.try_reserve_exact(additional),
        )?;
        let flags = || {
            let mut flags = Vec::new();
            flags
                .try_reserve_exact(count)
                .map_err(|source| allocation_failure("reserve driver lifecycle flags", source))?;
            Ok::<_, ExecutionFailure>(flags)
        };
        Ok(Self {
            inner: Arc::new(BatchOwner {
                state: Mutex::new(State {
                    loaned: flags()?,
                    drain_started: false,
                    retirement_done: flags()?,
                    busy: 0,
                    slots,
                    metadata: std::array::from_fn(|_| Some(Phase::new())),
                    initial_failure: None,
                    metadata_complete: false,
                    metadata_unknown: false,
                    submission_started: false,
                }),
                pin: Mutex::new(None),
                count: 0,
            }),
            drop_drain: true,
            #[cfg(test)]
            test_reserve: None,
        })
    }

    /// No fallible work or operator callbacks remain. The private owner takes
    /// each prepared slot immediately so unwind drains only the filled prefix.
    fn fill(&mut self, runners: impl Iterator<Item = Box<DriverRunner>>) {
        let owner = Arc::get_mut(&mut self.inner).expect("unpublished batch");
        let state = owner.state.get_mut().expect("private batch");
        for runner in runners {
            state.slots.push(Some(Slot::new(runner)));
            state.loaned.push(false);
            state.retirement_done.push(false);
            owner.count = state.slots.len();
        }
    }

    pub(crate) fn from_drivers(
        drivers: Vec<Driver>,
        ctx: &Arc<TaskContext>,
        time_slice: Duration,
    ) -> ExecutionResult<(Self, Arc<DriverGroupCompletion>)> {
        let memory = ctx.runtime_state().query_memory();
        let count = drivers.len();
        let mut batch = Self::reserve(count, memory)?;
        ctx.check_preparation()?;
        if let Some(binding) = memory {
            binding.check_publication()?;
        }
        let completion =
            DriverGroupCompletion::new_prepared(count, ctx.runtime_state().error_state());
        batch.fill(drivers.into_iter().map(|driver| {
            DriverRunner::new(driver, Arc::clone(&completion), Arc::clone(ctx), time_slice)
        }));
        Ok((batch, completion))
    }

    #[cfg(test)]
    pub(crate) fn new(tasks: DriverRunners) -> Self {
        let mut batch = Self::reserve(tasks.len(), None).unwrap();
        batch.fill(tasks.into_iter());
        batch
    }

    #[cfg(test)]
    pub(crate) fn prepared_prefix(
        count: usize,
        first: Box<DriverRunner>,
    ) -> (Self, impl Fn() -> bool) {
        let mut batch = Self::reserve(count, None).unwrap();
        batch.fill(std::iter::once(first));
        let owner = Arc::downgrade(&batch.inner);
        (batch, move || owner.strong_count() == 0)
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.count
    }
    pub(crate) fn control(&self) -> Option<Arc<RuntimeErrorState>> {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .slots
            .iter()
            .filter_map(Option::as_ref)
            .find_map(|slot| match &slot.work {
                Work::Prepared(runner) | Work::Retiring(runner) => {
                    Some(runner.completion.control.clone())
                }
                Work::Transferred => None,
            })
    }
    pub(crate) fn defer_activation(&self) {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        for slot in state.slots.iter_mut().filter_map(Option::as_mut) {
            if !slot.activation_held
                && let Some(completion) = slot.activation.as_ref()
            {
                completion.defer_start();
                slot.activation_held = true;
            }
        }
    }
    pub(crate) fn activate(&self) {
        for index in 0..self.inner.count {
            let Some(mut loan) = self.inner.loan(index) else {
                continue;
            };
            let slot = loan.slot.as_mut().expect("original activation slot");
            let Some(completion) = slot.activation.as_ref() else {
                continue;
            };
            let control = ManuallyDrop::new(completion.control.clone());
            let health = control.exit_health_reporter();
            if slot
                .activate
                .run(
                    &control,
                    ExecutionReason::DriverStartActivation.code().get(),
                    || completion.activate(),
                )
                .is_some()
            {
                let completion = slot
                    .activation
                    .take()
                    .expect("original activation metadata");
                slot.activate_drop.run(
                    &control,
                    ExecutionReason::DriverStartActivation.code().get(),
                    || drop(ManuallyDrop::into_inner(completion)),
                );
            }
            slot.activate_control_drop.run_metadata(
                &health,
                ExecutionReason::DriverActivationControlDrop.code().get(),
                || drop(ManuallyDrop::into_inner(control)),
            );
            if slot.empty()
                && !slot.attachment.unknown
                && !slot.activate.unknown
                && !slot.activate_drop.unknown
                && !slot.activate_control_drop.unknown
            {
                loan.slot = None;
            }
        }
        self.inner.release_if_finished();
    }
    pub(crate) fn metadata<T: Copy>(
        &self,
        ordinal: usize,
        control: &RuntimeErrorState,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        self.inner.pin();
        let phase = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            let phase = state.metadata[ordinal].take();
            if phase.is_some() {
                state.busy += 1;
            }
            phase
        };
        let mut phase = phase?;
        let reason = match ordinal {
            0 => ExecutionReason::DriverStartRuntimeMetadata,
            1 => ExecutionReason::DriverStartInitialFailurePublication,
            2 => ExecutionReason::DriverStartInitialFailureCaptureDrop,
            3 => ExecutionReason::DriverStartExecutorAdmission,
            6 => ExecutionReason::DriverStartExecutorAdmission,
            7 => ExecutionReason::DriverStartInitialFailureCaptureDrop,
            _ => unreachable!("invalid start metadata phase"),
        };
        let result = phase.run(control, reason.code().get(), action);
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.metadata_unknown |= phase.unknown;
        state.metadata[ordinal] = Some(phase);
        state.busy -= 1;
        result
    }
    pub(crate) fn retire_submit_control(&self, control: Arc<RuntimeErrorState>) {
        let control = ManuallyDrop::new(control);
        let reporter = control.exit_health_reporter();
        self.inner.pin();
        let mut phase = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.busy += 1;
            state.metadata[5]
                .take()
                .expect("one original submit control role")
        };
        phase.run_metadata(
            &reporter,
            ExecutionReason::DriverStartControlDrop.code().get(),
            || drop(ManuallyDrop::into_inner(control)),
        );
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.metadata_unknown |= phase.unknown;
        state.metadata[5] = Some(phase);
        state.busy -= 1;
        drop(state);
        self.inner.release_if_finished();
    }
    #[cfg(not(test))]
    pub(crate) fn record_invariant(&self, control: &RuntimeErrorState) {
        self.inner.pin();
        let mut phase = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.busy += 1;
            state.metadata[4].take().expect("one fixed invariant phase")
        };
        phase.started = true;
        phase.unknown = true;
        phase.report(
            control,
            ExecutionReason::DriverStartDuplicateSubmission.code().get(),
        );
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.metadata_unknown = true;
        state.metadata[4] = Some(phase);
        state.busy -= 1;
    }
    pub(crate) fn install_initial_failure(&self, error: ExecutionFailure) -> ExecutionFailure {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        assert!(state.initial_failure.is_none());
        state.initial_failure = Some(ManuallyDrop::new(error));
        ExecutionFailure::clone(
            state
                .initial_failure
                .as_ref()
                .expect("original failure source"),
        )
    }
    pub(crate) fn dispose_initial_failure(&self, control: &RuntimeErrorState) -> bool {
        self.dispose_failure(control, 2)
    }
    fn dispose_failure(&self, control: &RuntimeErrorState, phase: usize) -> bool {
        let error = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .initial_failure
            .take();
        error.is_none_or(|error| {
            self.metadata(phase, control, || drop(ManuallyDrop::into_inner(error)))
                .is_some()
        })
    }
    pub(super) fn report_queue_failure(
        &self,
        control: &RuntimeErrorState,
        source: TryReserveError,
    ) -> bool {
        let failure = crate::exec::pipeline::executor::allocation_failure(
            "reserve executor ready queue",
            source,
        );
        let proposal = self.install_initial_failure(failure);
        if self
            .metadata(6, control, || control.set_error(proposal))
            .is_none()
        {
            return false;
        }
        self.dispose_failure(control, 7)
    }
    pub(crate) fn begin_submission(&self) -> bool {
        self.inner.pin();
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.submission_started {
            return false;
        }
        state.submission_started = true;
        true
    }
    /// The caller may use this only for audited Core metadata mutation. A
    /// panic restores the slot before an enclosing catch releases its locks.
    #[cfg(test)]
    pub(crate) fn borrow_prepared<T: Copy>(
        &self,
        index: usize,
        action: impl FnOnce(&DriverRunner) -> T,
    ) -> Option<T> {
        let loan = self.inner.loan(index)?;
        let Work::Prepared(runner) = &loan.slot.as_ref()?.work else {
            return None;
        };
        Some(action(runner))
    }
    pub(crate) fn attach(&self, index: usize, attach: impl FnOnce(&DriverRunner)) {
        let Some(mut loan) = self.inner.loan(index) else {
            return;
        };
        let slot = loan.slot.as_mut().expect("original slot loan");
        let Work::Prepared(runner) = &slot.work else {
            return;
        };
        let control = runner.completion.control.clone();
        slot.attachment.run(
            &control,
            ExecutionReason::DriverStartAttachment.code().get(),
            || attach(runner),
        );
        let unknown = slot.attachment.unknown;
        drop(loan);
        if unknown {
            self.inner
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .metadata_unknown = true;
        }
    }
    pub(crate) fn mark_metadata_complete(&self) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .metadata_complete = true;
    }
    /// All possibly foreign attachment work has returned or is in its original
    /// phase. The queue lock covers only pure ownership moves and Core counters.
    pub(crate) fn move_to_queue(
        &self,
        queue: &mut VecDeque<Box<DriverRunner>>,
        shared: &Arc<ExecutorShared>,
    ) {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.metadata_complete = true;
        for entry in &mut state.slots {
            let Some(slot) = entry.as_mut() else {
                continue;
            };
            if matches!(slot.work, Work::Prepared(_)) {
                let Work::Prepared(runner) = std::mem::replace(&mut slot.work, Work::Transferred)
                else {
                    unreachable!("matched original prepared slot")
                };
                let mut runner = ManuallyDrop::into_inner(runner);
                runner.driver_live_guard = Some(LiveDriverGuard::acquire(shared));
                ExecutorShared::push_ready(queue, runner, ReadyEnqueueCause::FirstDispatch);
            }
            if slot.empty() && !slot.attachment.unknown {
                *entry = None;
            }
        }
    }
    pub(crate) fn drain(&self, shutdown_failure: bool) {
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.drain_started {
                return;
            }
            // One original batch owns one continuation, including a repeated
            // convenience-handle Drop after an explicit refusal drain.
            state.drain_started = true;
            state.metadata_complete = true;
        }
        // Only the first drain owns a continuation. Drop must not pin an
        // already retired batch again after the final poll released it.
        self.inner.pin();
        if self.inner.poll_batch(shutdown_failure) == Poll::Pending {
            rejected_driver_reaper().enqueue_entry(ReaperEntry {
                owner: self.inner.clone(),
                shutdown_failure,
            });
        }
    }
}
impl Drop for DriverBatch {
    fn drop(&mut self) {
        // A start-stack unwind cannot drop an unsubmitted raw Vec. In a normal
        // handoff these slots are already empty, so this performs no foreign work.
        if self.drop_drain {
            let never_started = {
                let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                !state.submission_started
                    && !state.metadata[0]
                        .as_ref()
                        .is_some_and(|phase| phase.started)
            };
            if never_started {
                // No start-body obligation was installed. Retire only the
                // redundant metadata clones; do not activate a discarded plan.
                for index in 0..self.inner.count {
                    let Some(mut loan) = self.inner.loan(index) else {
                        continue;
                    };
                    let slot = loan.slot.as_mut().expect("original discarded slot");
                    if let Some(completion) = slot.activation.take() {
                        let control = completion.control.clone();
                        slot.activate_drop.run(
                            &control,
                            ExecutionReason::DriverStartActivation.code().get(),
                            || drop(ManuallyDrop::into_inner(completion)),
                        );
                    }
                }
            }
            self.drain(false);
        }
    }
}

impl BatchOwner {
    fn pin(self: &Arc<Self>) {
        let mut pin = self.pin.lock().unwrap_or_else(|e| e.into_inner());
        if pin.is_none() {
            *pin = Some(self.clone());
        }
    }
    fn release_if_finished(&self) {
        let finished = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.metadata_complete
                && state.busy == 0
                && !state.metadata_unknown
                && state.initial_failure.is_none()
                && state.slots.iter().all(Option::is_none)
        };
        if finished {
            let pin = self.pin.lock().unwrap_or_else(|e| e.into_inner()).take();
            drop(pin);
        }
    }
    fn loan(self: &Arc<Self>, index: usize) -> Option<Loan<'_>> {
        let slot = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let slot = state.slots[index].take()?;
            state.loaned[index] = true;
            state.busy += 1;
            slot
        };
        Some(Loan {
            owner: self,
            index,
            slot: Some(slot),
        })
    }
    fn poll(self: &Arc<Self>, index: usize, shutdown_failure: bool) -> Poll {
        let Some(mut loan) = self.loan(index) else {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            return if state.loaned[index] {
                Poll::Pending
            } else {
                Poll::Exited
            };
        };
        let slot = loan.slot.as_mut().expect("original slot loan");
        if matches!(slot.work, Work::Prepared(_)) {
            let Work::Prepared(runner) = std::mem::replace(&mut slot.work, Work::Transferred)
            else {
                unreachable!("matched original prepared slot")
            };
            let mut runner = ManuallyDrop::into_inner(runner);
            if shutdown_failure && !runner.should_abort() {
                runner.fail(crate::exec::pipeline::driver_failure::DriverFailure::ExecutorShutdown);
            }
            slot.work = Work::Retiring(ManuallyDrop::new(runner));
        }
        let Work::Retiring(runner) = &mut slot.work else {
            return Poll::Exited;
        };
        let result =
            match runner.exit_step(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
                std::task::Poll::Pending => Poll::Pending,
                std::task::Poll::Ready(()) => Poll::Exited,
            };
        if result == Poll::Exited {
            let Work::Retiring(runner) = std::mem::replace(&mut slot.work, Work::Transferred)
            else {
                unreachable!("matched original retiring slot")
            };
            drop(ManuallyDrop::into_inner(runner));
            if slot.empty()
                && !slot.attachment.unknown
                && !slot.activate.unknown
                && !slot.activate_drop.unknown
                && !slot.activate_control_drop.unknown
            {
                loan.slot = None;
            }
        }
        drop(loan);
        result
    }
    fn poll_batch(self: &Arc<Self>, shutdown_failure: bool) -> Poll {
        // The fixed original N is the only traversal extent. A Pending or
        // Unknown sibling cannot prevent another original slot's cleanup.
        for index in 0..self.count {
            if self
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retirement_done[index]
            {
                continue;
            }
            let result = self.poll(index, shutdown_failure);
            if result != Poll::Pending {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.retirement_done[index] = true;
            }
        }
        // A single sweep also covers the reaper's last returned loan.
        self.release_if_finished();
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.retirement_done.iter().any(|done| !done) {
            Poll::Pending
        } else {
            Poll::Exited
        }
    }
}
/// Restores the original holders even if a future Core statement unexpectedly
/// unwinds outside one of the per-phase catches. It never invokes foreign code.
struct Loan<'a> {
    owner: &'a BatchOwner,
    index: usize,
    slot: Option<Slot>,
}
impl Drop for Loan<'_> {
    fn drop(&mut self) {
        let mut state = self.owner.state.lock().unwrap_or_else(|e| e.into_inner());
        assert!(state.slots[self.index].is_none());
        state.slots[self.index] = self.slot.take();
        state.loaned[self.index] = false;
        state.busy -= 1;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Poll {
    Pending,
    Exited,
}

/// One continuation for one original accepted batch, not one per driver or
/// poll. Removing this scheduling entry never releases an Unknown original
/// slot, executor lease, Task remaining count or resource responsibility.
pub(super) struct ReaperEntry {
    owner: Arc<BatchOwner>,
    shutdown_failure: bool,
}
impl ReaperEntry {
    pub(super) fn poll(&self) -> Poll {
        self.owner.poll_batch(self.shutdown_failure)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::pipeline::{
        driver_step::DriverStep,
        operator::{ExitReason, OperatorLifecycle},
        operator_exit::ExitWait,
        shape::{Source, SourceKernel},
        step::{NextStep, StepResult},
    };
    use crate::runtime::{
        runtime_state::RuntimeState,
        task::io::{TaskEvent, TaskEventSink},
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[test]
    fn dropping_an_explicitly_drained_batch_releases_its_last_owner() {
        let batch = DriverBatch::reserve(0, None).unwrap();
        let owner = Arc::downgrade(&batch.inner);
        batch.drain(false);
        drop(batch);
        assert!(owner.upgrade().is_none());
    }

    fn until(test: impl Fn() -> bool) -> bool {
        let end = Instant::now() + Duration::from_secs(3);
        while Instant::now() < end {
            if test() {
                return true;
            }
            thread::yield_now();
        }
        test()
    }
    #[derive(Debug)]
    struct Data {
        bytes: Vec<u8>,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for Data {
        fn drop(&mut self) {
            assert_eq!(self.bytes.len(), 4096);
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Secondary {
        _data: Arc<Data>,
    }
    struct Primary {
        data: Option<Arc<Data>>,
    }
    impl Drop for Primary {
        fn drop(&mut self) {
            std::panic::panic_any(Secondary {
                _data: self.data.take().unwrap(),
            });
        }
    }
    type ContextGate = Arc<(Mutex<(bool, bool)>, Condvar)>;
    struct StorageSink {
        gate: Option<ContextGate>,
        data: Option<Arc<Data>>,
        drop_panics: bool,
    }
    impl TaskEventSink for StorageSink {
        fn record(&self, _: TaskEvent) {}
    }
    impl Drop for StorageSink {
        fn drop(&mut self) {
            if let Some(gate) = &self.gate {
                let mut state = gate.0.lock().unwrap();
                state.0 = true;
                gate.1.notify_all();
                while !state.1 {
                    state = gate.1.wait(state).unwrap();
                }
            }
            if self.drop_panics {
                std::panic::panic_any(Primary {
                    data: self.data.take(),
                });
            }
            drop(self.data.take());
        }
    }
    struct Kernel {
        pending: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        observed: Arc<AtomicBool>,
        drops: Arc<AtomicUsize>,
        observable: Arc<Observable>,
        exit_wait: ExitWait,
    }
    impl Drop for Kernel {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl OperatorLifecycle for Kernel {
        fn name(&self) -> &str {
            "owned_batch_actual_kernel"
        }
        fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
            self.cancelled
                .store(reason == ExitReason::Canceled, Ordering::SeqCst);
            Ok(())
        }
        fn poll_exit(
            &mut self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<ExecutionResult<()>> {
            self.observed.store(true, Ordering::SeqCst);
            self.exit_wait.poll(&self.observable, cx, || {
                Ok(!self.pending.load(Ordering::SeqCst))
            })
        }
    }
    impl SourceKernel for Kernel {
        fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            Ok(StepResult::new(None, NextStep::Finished, 0))
        }
    }
    struct Fixture {
        runner: Box<DriverRunner>,
        storage: Weak<Data>,
        data_drops: Arc<AtomicUsize>,
        kernel_drops: Arc<AtomicUsize>,
        pending: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        observed: Arc<AtomicBool>,
        observable: Arc<Observable>,
    }
    fn fixture(
        id: i32,
        completion: Arc<DriverGroupCompletion>,
        drop_panics: bool,
        pending: bool,
    ) -> Fixture {
        fixture_options(id, completion, drop_panics, pending, None)
    }
    fn fixture_options(
        id: i32,
        completion: Arc<DriverGroupCompletion>,
        drop_panics: bool,
        pending: bool,
        gate: Option<ContextGate>,
    ) -> Fixture {
        let control = completion.control.clone();
        let runtime = Arc::new(RuntimeState::new(None, None, None, None, None, control));
        let data_drops = Arc::new(AtomicUsize::new(0));
        let data = Arc::new(Data {
            bytes: vec![7; 4096],
            dropped: data_drops.clone(),
        });
        let storage = Arc::downgrade(&data);
        let sink: Arc<dyn TaskEventSink> = Arc::new(StorageSink {
            gate,
            data: Some(data),
            drop_panics,
        });
        let context = Arc::new(TaskContext::new_report_neutral(
            None,
            runtime.clone(),
            Some((4300, id.into())),
            sink,
        ));
        let pending = Arc::new(AtomicBool::new(pending));
        let cancelled = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let kernel_drops = Arc::new(AtomicUsize::new(0));
        let observable = Arc::new(Observable::new());
        let kernel = Kernel {
            pending: pending.clone(),
            cancelled: cancelled.clone(),
            observed: observed.clone(),
            drops: kernel_drops.clone(),
            observable: observable.clone(),
            exit_wait: ExitWait::default(),
        };
        let driver = Driver::new(
            id,
            vec![Box::new(Source::new(kernel))],
            None,
            Vec::new(),
            runtime,
            Some((4300, id.into())),
        );
        Fixture {
            runner: DriverRunner::new(driver, completion, context, Duration::from_millis(1)),
            storage,
            data_drops,
            kernel_drops,
            pending,
            cancelled,
            observed,
            observable,
        }
    }

    #[test]
    fn actual_worker_receipt_before_start_activation_is_preserved() {
        let executor = Arc::new(GlobalDriverExecutor::new(1));
        let control = Arc::new(RuntimeErrorState::default());
        let completion = DriverGroupCompletion::new_prepared(1, control);
        let Fixture {
            runner,
            storage,
            data_drops,
            kernel_drops,
            ..
        } = fixture(1, completion.clone(), false, false);
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        *executor.start_activation_gate.lock().unwrap() = Some(gate.clone());
        let submitter = {
            let executor = executor.clone();
            thread::spawn(move || executor.submit(vec![runner]))
        };
        // Real worker processing, last kernel/context storage Drop and the real
        // worker receipt run while only start activation is held. No count is edited.
        let actual_exited = until(|| {
            kernel_drops.load(Ordering::SeqCst) == 1
                && data_drops.load(Ordering::SeqCst) == 1
                && completion.mu.lock().unwrap().remaining == 0
        });
        let no_early_fact = completion.stopped_fact().is_none();
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        let admitted = submitter.join().expect("actual submitter joined");
        let stopped = until(|| completion.stopped_fact().is_some());
        executor.shutdown().expect("actual executor join");
        assert!(actual_exited && no_early_fact && admitted && stopped);
        assert!(storage.upgrade().is_none());
        assert!(completion.stopped_fact().unwrap().conclusion().is_ok());
    }

    #[test]
    fn a_context_drop_panic_returns_its_slot_while_a_pending_sibling_really_exits() {
        let executor = GlobalDriverExecutor::new(1);
        executor.shutdown().unwrap();
        let control = Arc::new(RuntimeErrorState::default());
        let original: ExecutionFailure =
            novarocks_functions::KernelFailure::ResourceExhausted.into();
        control.set_error(original.clone());
        let completion = DriverGroupCompletion::new(2, control.clone());
        let Fixture {
            runner: first,
            storage: held,
            data_drops: held_drops,
            kernel_drops: first_kernel,
            ..
        } = fixture(1, completion.clone(), true, false);
        let Fixture {
            runner: second,
            storage: released,
            data_drops: second_drops,
            kernel_drops: second_kernel,
            pending,
            cancelled,
            observed,
            observable,
        } = fixture(2, completion.clone(), false, true);
        let batch = DriverBatch::new(vec![first, second]);
        let refused = !executor.submit_owned(&batch, false);
        let requested = cancelled.load(Ordering::SeqCst) && observed.load(Ordering::SeqCst);
        let no_forged_stop = completion.stopped_fact().is_none();
        pending.store(false, Ordering::SeqCst);
        observable.notify_observers();
        let both_exited = until(|| {
            completion.stopped_fact().is_some()
                && batch
                    .inner
                    .state
                    .lock()
                    .unwrap()
                    .slots
                    .iter()
                    .all(Option::is_none)
        });
        assert!(refused && requested && no_forged_stop && both_exited);
        assert_eq!(first_kernel.load(Ordering::SeqCst), 1);
        assert_eq!(second_kernel.load(Ordering::SeqCst), 1);
        assert_eq!(second_drops.load(Ordering::SeqCst), 1);
        assert!(released.upgrade().is_none());
        // The second panic payload is leaked with the data it holds.
        assert!(held.upgrade().is_some());
        assert_eq!(held_drops.load(Ordering::SeqCst), 0);
        assert_eq!(completion.remaining_drivers(), 0);
        assert!(control.error().unwrap().same_occurrence(&original));
        assert!(control.local_exit_fault().is_none());
    }

    #[test]
    fn publication_unwind_after_original_acceptance_is_metadata_not_another_required_failure() {
        let executor = GlobalDriverExecutor::new(1);
        let control = Arc::new(RuntimeErrorState::default());
        control
            .stop_observable()
            .add_observer(Arc::new(|| panic!("actual stop notification")));
        let completion = DriverGroupCompletion::new_prepared(1, control.clone());
        let Fixture {
            runner,
            storage,
            data_drops,
            ..
        } = fixture(1, completion.clone(), false, false);
        let batch = DriverBatch::new(vec![runner]);
        let original: ExecutionFailure =
            novarocks_functions::KernelFailure::ResourceExhausted.into();
        let proposal = batch.install_initial_failure(original.clone());
        assert!(
            batch
                .metadata(1, &control, || control.set_error(proposal))
                .is_none()
        );
        assert!(control.is_stopped());
        assert!(batch.dispose_initial_failure(&control));
        assert!(executor.submit_owned(&batch, true));
        let exited = until(|| completion.stopped_fact().is_some());
        executor.shutdown().unwrap();
        assert!(exited);
        assert_eq!(data_drops.load(Ordering::SeqCst), 1);
        assert!(storage.upgrade().is_none());
        assert!(control.error().unwrap().same_occurrence(&original));
        assert!(
            completion
                .stopped_fact()
                .unwrap()
                .conclusion()
                .unwrap_err()
                .same_occurrence(&original)
        );
        let state = batch.inner.state.lock().unwrap();
        assert!(state.metadata_unknown && state.slots.iter().all(Option::is_none));
        assert!(
            state.initial_failure.is_none(),
            "metadata residue owns no source or driver fields"
        );
    }

    #[test]
    fn another_batch_activation_cannot_release_an_inflight_original_start_hold() {
        let executor = Arc::new(GlobalDriverExecutor::new(1));
        let control = Arc::new(RuntimeErrorState::default());
        let completion = DriverGroupCompletion::new_prepared(2, control);
        let Fixture {
            runner: first,
            data_drops: first_data,
            kernel_drops: first_kernel,
            ..
        } = fixture(1, completion.clone(), false, false);
        let Fixture {
            runner: second,
            data_drops: second_data,
            kernel_drops: second_kernel,
            ..
        } = fixture(2, completion.clone(), false, false);
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        *executor.start_activation_gate.lock().unwrap() = Some(gate.clone());
        let first_submit = {
            let executor = executor.clone();
            thread::spawn(move || executor.submit(vec![first]))
        };
        let first_exited = until(|| {
            first_kernel.load(Ordering::SeqCst) == 1
                && first_data.load(Ordering::SeqCst) == 1
                && completion.mu.lock().unwrap().remaining == 1
                && executor.start_activation_gate.lock().unwrap().is_none()
        });
        let second_admitted = executor.submit(vec![second]);
        let both_exited = until(|| {
            second_kernel.load(Ordering::SeqCst) == 1
                && second_data.load(Ordering::SeqCst) == 1
                && completion.mu.lock().unwrap().remaining == 0
        });
        let original_hold_preserved = completion.stopped_fact().is_none();
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        let first_admitted = first_submit.join().expect("actual first submitter joined");
        let stopped = until(|| completion.stopped_fact().is_some());
        executor.shutdown().expect("actual executor join");
        assert!(
            first_exited
                && second_admitted
                && both_exited
                && original_hold_preserved
                && first_admitted
                && stopped
        );
    }

    struct CleanupDependency {
        dependency: Option<Arc<AtomicBool>>,
        release_all: Arc<AtomicBool>,
        closed: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        observations: Arc<AtomicUsize>,
        minimum_observations: usize,
        storage: Option<Arc<Data>>,
        observable: Arc<Observable>,
        exit_wait: ExitWait,
    }
    impl Drop for CleanupDependency {
        fn drop(&mut self) {
            // The dependency is satisfied by the real last data owner exiting,
            // not by cancellation, an edited completion count or a test flag.
            drop(self.storage.take());
            self.closed.store(true, Ordering::SeqCst);
        }
    }
    impl OperatorLifecycle for CleanupDependency {
        fn name(&self) -> &str {
            "rejected_batch_cleanup_dependency"
        }
        fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
            self.cancelled
                .store(reason == ExitReason::Canceled, Ordering::SeqCst);
            Ok(())
        }
        fn poll_exit(
            &mut self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<ExecutionResult<()>> {
            // Nothing notifies: only the reaper's repeated sweep over the
            // original slots can finish this rejected driver.
            let observation = self.observations.fetch_add(1, Ordering::SeqCst) + 1;
            self.exit_wait.poll(&self.observable, cx, || {
                let dependency_done = self
                    .dependency
                    .as_ref()
                    .is_none_or(|closed| closed.load(Ordering::SeqCst));
                Ok(self.release_all.load(Ordering::SeqCst)
                    || (dependency_done && observation >= self.minimum_observations))
            })
        }
    }
    impl SourceKernel for CleanupDependency {
        fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            panic!("a rejected original driver must only drain")
        }
    }
    struct CleanupProbe {
        closed: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        observations: Arc<AtomicUsize>,
        data_drops: Arc<AtomicUsize>,
        storage: Weak<Data>,
    }
    fn dependency_task(
        id: i32,
        completion: Arc<DriverGroupCompletion>,
        dependency: Option<Arc<AtomicBool>>,
        release_all: Arc<AtomicBool>,
        minimum_observations: usize,
    ) -> (Box<DriverRunner>, CleanupProbe) {
        let runtime = Arc::new(RuntimeState::new(
            None,
            None,
            None,
            None,
            None,
            completion.control.clone(),
        ));
        let context = Arc::new(TaskContext::new(
            None,
            runtime.clone(),
            Some((4301, id.into())),
            None,
            None,
        ));
        let data_drops = Arc::new(AtomicUsize::new(0));
        let data = Arc::new(Data {
            bytes: vec![11; 4096],
            dropped: data_drops.clone(),
        });
        let probe = CleanupProbe {
            closed: Arc::new(AtomicBool::new(false)),
            cancelled: Arc::new(AtomicBool::new(false)),
            observations: Arc::new(AtomicUsize::new(0)),
            data_drops,
            storage: Arc::downgrade(&data),
        };
        let kernel = CleanupDependency {
            dependency,
            release_all,
            closed: probe.closed.clone(),
            cancelled: probe.cancelled.clone(),
            observations: probe.observations.clone(),
            minimum_observations,
            storage: Some(data),
            observable: Arc::new(Observable::new()),
            exit_wait: ExitWait::default(),
        };
        let driver = Driver::new(
            id,
            vec![Box::new(Source::new(kernel))],
            None,
            Vec::new(),
            runtime,
            Some((4301, id.into())),
        );
        (
            DriverRunner::new(driver, completion, context, Duration::from_millis(1)),
            probe,
        )
    }
    fn probes_exited(probes: &[CleanupProbe]) -> bool {
        probes.iter().all(|probe| {
            probe.closed.load(Ordering::SeqCst)
                && probe.cancelled.load(Ordering::SeqCst)
                && probe.data_drops.load(Ordering::SeqCst) == 1
                && probe.storage.upgrade().is_none()
        })
    }

    #[test]
    fn rejected_batch_beyond_256_slots_advances_dependent_tail_cleanup() {
        const N: usize = 258;
        let executor = Arc::new(GlobalDriverExecutor::new(1));
        executor.shutdown().unwrap();
        let control = Arc::new(RuntimeErrorState::default());
        let original: ExecutionFailure =
            novarocks_functions::KernelFailure::ResourceExhausted.into();
        control.set_error(original.clone());
        let completion = DriverGroupCompletion::new(N, control.clone());
        let release_all = Arc::new(AtomicBool::new(false));
        let (tail, tail_probe) =
            dependency_task(N as i32, completion.clone(), None, release_all.clone(), 6);
        let mut tasks = Vec::with_capacity(N);
        let mut probes = Vec::with_capacity(N);
        for index in 0..N - 1 {
            let (runner, probe) = dependency_task(
                index as i32,
                completion.clone(),
                Some(tail_probe.closed.clone()),
                release_all.clone(),
                0,
            );
            tasks.push(runner);
            probes.push(probe);
        }
        tasks.push(tail);
        probes.push(tail_probe);
        let submitter = {
            let executor = executor.clone();
            thread::spawn(move || executor.submit(tasks))
        };
        let independently_exited =
            until(|| probes_exited(&probes) && completion.stopped_fact().is_some());
        // Unblock an old broken implementation before joining/asserting. This
        // fallback is never the positive exit oracle under test.
        release_all.store(true, Ordering::SeqCst);
        let admitted = submitter
            .join()
            .expect("actual original batch submitter joined");
        let all_retired = until(|| probes_exited(&probes) && completion.stopped_fact().is_some());
        assert!(independently_exited && all_retired && !admitted);
        assert!(
            probes[N - 1].observations.load(Ordering::SeqCst) >= 6,
            "the real tail close needed repeated polling after first cancellation"
        );
        assert_eq!(completion.remaining_drivers(), 0);
        assert!(control.error().unwrap().same_occurrence(&original));
    }

    #[test]
    fn more_than_256_batches_do_not_block_the_original_dependency_exit() {
        const N: usize = 258;
        let executor = Arc::new(GlobalDriverExecutor::new(1));
        executor.shutdown().unwrap();
        let original: ExecutionFailure =
            novarocks_functions::KernelFailure::ResourceExhausted.into();
        let release_all = Arc::new(AtomicBool::new(false));
        let mut completions = Vec::with_capacity(N);
        for _ in 0..N {
            let control = Arc::new(RuntimeErrorState::default());
            control.set_error(original.clone());
            completions.push(DriverGroupCompletion::new(1, control));
        }
        let (tail, tail_probe) = dependency_task(
            N as i32,
            completions[N - 1].clone(),
            None,
            release_all.clone(),
            6,
        );
        let mut tasks = Vec::with_capacity(N);
        let mut probes = Vec::with_capacity(N);
        for (index, completion) in completions.iter().enumerate().take(N - 1) {
            let (runner, probe) = dependency_task(
                index as i32,
                completion.clone(),
                Some(tail_probe.closed.clone()),
                release_all.clone(),
                0,
            );
            tasks.push(runner);
            probes.push(probe);
        }
        tasks.push(tail);
        probes.push(tail_probe);
        let submitter = {
            let executor = executor.clone();
            thread::spawn(move || {
                let mut all_refused = true;
                for runner in tasks {
                    all_refused &= !executor.submit(vec![runner]);
                }
                all_refused
            })
        };
        let independently_exited = until(|| {
            probes_exited(&probes)
                && completions
                    .iter()
                    .all(|completion| completion.stopped_fact().is_some())
        });
        release_all.store(true, Ordering::SeqCst);
        let all_refused = submitter
            .join()
            .expect("all original batch submissions joined");
        let all_retired = until(|| {
            probes_exited(&probes)
                && completions
                    .iter()
                    .all(|completion| completion.stopped_fact().is_some())
        });
        assert!(independently_exited && all_retired && all_refused);
        assert!(probes[N - 1].observations.load(Ordering::SeqCst) >= 6);
        assert!(completions.iter().all(|completion| {
            completion.remaining_drivers() == 0
                && completion
                    .control
                    .error()
                    .unwrap()
                    .same_occurrence(&original)
        }));
    }

    #[test]
    fn healthy_worker_keeps_original_lease_until_context_drop_really_returns() {
        let executor = GlobalDriverExecutor::new(1);
        let control = Arc::new(RuntimeErrorState::default());
        let completion = DriverGroupCompletion::new(2, control);
        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let Fixture {
            runner: first,
            storage,
            data_drops,
            ..
        } = fixture_options(1, completion.clone(), false, false, Some(gate.clone()));
        let Fixture {
            runner: second,
            data_drops: sibling_drop,
            ..
        } = fixture(2, completion.clone(), false, false);
        assert!(executor.submit(vec![first, second]));
        let entered = until(|| gate.0.lock().unwrap().0);
        let original_owned = executor.shared.live_drivers.load(Ordering::SeqCst) == 2
            && completion.remaining_drivers() == 2
            && completion.stopped_fact().is_none()
            && storage.upgrade().is_some()
            && data_drops.load(Ordering::SeqCst) == 0;
        {
            let mut state = gate.0.lock().unwrap();
            state.1 = true;
            gate.1.notify_all();
        }
        let actual_exit = until(|| {
            data_drops.load(Ordering::SeqCst) == 1
                && sibling_drop.load(Ordering::SeqCst) == 1
                && completion.stopped_fact().is_some()
        });
        executor
            .shutdown()
            .expect("the real worker and dispatcher join");
        assert!(entered && original_owned && actual_exit);
        assert!(storage.upgrade().is_none());
        assert_eq!(completion.remaining_drivers(), 0);
    }

    #[test]
    fn a_cold_context_drop_panic_returns_its_lease_and_the_caller_continues_its_sibling() {
        let shared = Arc::new(ExecutorShared::new());
        let control = Arc::new(RuntimeErrorState::default());
        let original: ExecutionFailure =
            novarocks_functions::KernelFailure::ResourceExhausted.into();
        control.set_error(original.clone());
        let completion = DriverGroupCompletion::new(2, control.clone());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let Fixture {
            mut runner,
            storage,
            data_drops,
            kernel_drops,
            ..
        } = fixture(1, completion.clone(), true, false);
        runner.driver_live_guard = Some(LiveDriverGuard::acquire(&shared));
        assert!(runner.exit_step(&mut cx).is_ready());
        assert_eq!(kernel_drops.load(Ordering::SeqCst), 1);
        assert_eq!(shared.live_drivers.load(Ordering::SeqCst), 0);
        assert_eq!(completion.remaining_drivers(), 1);
        assert!(completion.stopped_fact().is_none());
        // The second panic payload is leaked with the data it holds.
        assert!(storage.upgrade().is_some());
        assert_eq!(data_drops.load(Ordering::SeqCst), 0);
        // A repeated step or the final drop cannot count this driver again.
        assert!(runner.exit_step(&mut cx).is_ready());
        drop(runner);
        assert_eq!(completion.remaining_drivers(), 1);
        let Fixture {
            mut runner,
            data_drops: sibling_drop,
            ..
        } = fixture(2, completion.clone(), false, false);
        runner.driver_live_guard = Some(LiveDriverGuard::acquire(&shared));
        assert!(runner.exit_step(&mut cx).is_ready());
        assert_eq!(sibling_drop.load(Ordering::SeqCst), 1);
        assert_eq!(shared.live_drivers.load(Ordering::SeqCst), 0);
        assert_eq!(completion.remaining_drivers(), 0);
        assert!(completion.stopped_fact().is_some());
        assert!(control.error().unwrap().same_occurrence(&original));
        assert!(control.local_exit_fault().is_none());
    }

    #[test]
    fn a_parked_exit_keeps_its_original_owner_and_the_only_worker_progresses() {
        let executor = GlobalDriverExecutor::new(1);
        let control = Arc::new(RuntimeErrorState::default());
        let completion = DriverGroupCompletion::new(2, control.clone());
        let Fixture {
            runner,
            storage,
            data_drops,
            pending,
            observed,
            observable,
            ..
        } = fixture(1, completion.clone(), false, true);
        let Fixture {
            runner: second,
            data_drops: sibling_drop,
            ..
        } = fixture(2, completion.clone(), false, false);
        assert!(executor.submit(vec![runner, second]));
        // Context payload Drop precedes the same task's lease and completion
        // receipt. Wait for that real retirement before inspecting both slots.
        let sibling_progress = until(|| {
            sibling_drop.load(Ordering::SeqCst) == 1
                && observed.load(Ordering::SeqCst)
                && executor.shared.live_drivers.load(Ordering::SeqCst) == 1
                && completion.remaining_drivers() == 1
        });
        let original_owned = data_drops.load(Ordering::SeqCst) == 0
            && storage.upgrade().is_some()
            && executor.shared.live_drivers.load(Ordering::SeqCst) == 1
            && completion.remaining_drivers() == 1
            && completion.stopped_fact().is_none();
        let no_fabricated_failure =
            control.error().is_none() && control.local_exit_fault().is_none();
        pending.store(false, Ordering::SeqCst);
        observable.notify_observers();
        let actual_exit =
            until(|| data_drops.load(Ordering::SeqCst) == 1 && completion.stopped_fact().is_some());
        executor
            .shutdown()
            .expect("real worker and dispatcher join after the actual exit");
        assert!(
            sibling_progress && original_owned && no_fabricated_failure && actual_exit,
            "sibling_progress={sibling_progress} original_owned={original_owned} no_fabricated_failure={no_fabricated_failure} actual_exit={actual_exit}"
        );
        assert!(storage.upgrade().is_none());
    }

    struct LastControlSource {
        data: Option<Arc<Data>>,
        secondary_panics: bool,
    }
    impl std::fmt::Debug for LastControlSource {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("LastControlSource")
        }
    }
    impl std::fmt::Display for LastControlSource {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("last local control source")
        }
    }
    impl std::error::Error for LastControlSource {}
    impl FailureProjection for LastControlSource {
        fn failure_fact(&self) -> FailureFact {
            StartFault(645).failure_fact()
        }
    }
    struct LastControlPrimary {
        data: Option<Arc<Data>>,
        secondary_panics: bool,
    }
    impl Drop for LastControlSource {
        fn drop(&mut self) {
            std::panic::panic_any(LastControlPrimary {
                data: self.data.take(),
                secondary_panics: self.secondary_panics,
            });
        }
    }
    impl Drop for LastControlPrimary {
        fn drop(&mut self) {
            if self.secondary_panics {
                std::panic::panic_any(Secondary {
                    _data: self.data.take().unwrap(),
                });
            }
            drop(self.data.take());
        }
    }
    fn last_control_case(secondary_panics: bool) {
        let executor = GlobalDriverExecutor::new(1);
        let control = Arc::new(RuntimeErrorState::default());
        let health = control.exit_health_reporter();
        let source_drops = Arc::new(AtomicUsize::new(0));
        let data = Arc::new(Data {
            bytes: vec![13; 4096],
            dropped: source_drops.clone(),
        });
        let source_weak = Arc::downgrade(&data);
        control.set_error(ExecutionFailure::from_domain(LastControlSource {
            data: Some(data),
            secondary_panics,
        }));
        let completion = DriverGroupCompletion::new(1, control.clone());
        let receipt = Arc::new(AtomicUsize::new(0));
        let observed_reason = Arc::new(Mutex::new(None));
        {
            let receipt = receipt.clone();
            let reason = observed_reason.clone();
            completion.bind_test_resources_finisher(move |fact| {
                *reason.lock().unwrap() = Some(fact.conclusion().unwrap_err().failure_fact());
                receipt.fetch_add(1, Ordering::SeqCst);
            });
        }
        let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
        let Fixture { runner: first, .. } =
            fixture_options(1, completion.clone(), false, false, Some(gate.clone()));
        let weak_control = Arc::downgrade(&control);
        let weak_completion = Arc::downgrade(&completion);
        drop(control);
        drop(completion);
        let sibling_control = Arc::new(RuntimeErrorState::default());
        let sibling_completion = DriverGroupCompletion::new(1, sibling_control);
        let Fixture {
            runner: sibling,
            data_drops: sibling_drop,
            ..
        } = fixture(2, sibling_completion.clone(), false, false);
        assert!(executor.submit(vec![first, sibling]));
        // The original submit body's redundant control clone has really
        // retired before the worker attempts the last control destructor.
        let entered = until(|| gate.0.lock().unwrap().0);
        {
            let mut state = gate.0.lock().unwrap();
            state.1 = true;
            gate.1.notify_all();
        }
        let progressed = until(|| {
            receipt.load(Ordering::SeqCst) == 1
                && sibling_drop.load(Ordering::SeqCst) == 1
                && sibling_completion.stopped_fact().is_some()
        });
        executor
            .shutdown()
            .expect("a control drop panic does not retain the task lease or kill the worker");
        assert!(entered && progressed);
        assert_eq!(
            observed_reason.lock().unwrap().unwrap().reason(),
            StartFault(645).failure_fact().reason()
        );
        assert!(weak_control.upgrade().is_none() && weak_completion.upgrade().is_none());
        assert!(health.failure().is_none());
        assert_eq!(
            source_drops.load(Ordering::SeqCst),
            usize::from(!secondary_panics)
        );
        assert_eq!(source_weak.upgrade().is_some(), secondary_panics);
    }
    #[test]
    fn a_last_control_source_drop_panic_is_contained_after_real_work_exit() {
        last_control_case(false);
    }
    #[test]
    fn a_last_control_secondary_panic_leaks_only_its_payload_and_the_worker_progresses() {
        last_control_case(true);
    }
}
