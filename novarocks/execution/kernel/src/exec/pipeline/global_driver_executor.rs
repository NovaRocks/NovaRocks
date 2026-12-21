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
//! Global driver executor and worker pool.
//!
//! Responsibilities:
//! - Schedules driver tasks across worker threads and tracks fragment completion status.
//! - Coordinates task queues, wake-up signaling, and terminal completion callbacks.
//!
//! Key exported interfaces:
//! - Types: `FragmentCompletion`, `DriverTask`, `ExecutorShared`, `GlobalDriverExecutor`.
//! - Functions: `global_driver_executor`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

#[cfg(test)]
use crate::exec::pipeline::operator::OperatorLifecycle;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

use std::collections::{TryReserveError, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::thread;
use std::time::{Duration, Instant};

use super::driver::{Driver, DriverState, PendingFinishWait};
use super::operator::{BlockedReason, DriverBlockDeadline};
use super::schedule::event_scheduler::EventDispatcher;
use super::task_context::TaskContext;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::runtime::dispatch_metrics::{
    DispatchTransition, ReadyEnqueueCause, observe_dispatch, observe_ready_enqueue,
};
use tracing::error;

#[path = "completion_custody.rs"]
pub(crate) mod completion_custody;

#[path = "driver_batch.rs"]
mod driver_batch;
pub(crate) use driver_batch::DriverBatch;
pub(crate) use driver_batch::{Poll as RetirementPoll, Retirement};
pub(crate) struct ParkingPhase {
    phases: [driver_batch::Phase; 2],
}
impl ParkingPhase {
    fn new() -> Self {
        Self {
            phases: std::array::from_fn(|_| driver_batch::Phase::new()),
        }
    }
    fn is_unknown(&self) -> bool {
        self.phases.iter().any(driver_batch::Phase::is_unknown)
    }
}
use driver_batch::{Poll as ReaperPoll, ReaperEntry};

pub(crate) const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
// Drivers synchronously encode online units and destroy their source arrays.
// Runtime ownership fixes this stack independently of test thread settings.
const DRIVER_THREAD_STACK_BYTES: usize = 2 * 1024 * 1024;

/// Completion result payload reported when a fragment finishes execution.
pub struct DriverGroupCompletion {
    mu: Mutex<DriverGroupCompletionState>,
    cv: Condvar,
    resources_finisher: Arc<completion_custody::OnceCustody<DriverGroupStoppedFact>>,
    wall_time: Arc<completion_custody::OnceCustody<DriverGroupStoppedFact>>,
    control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    #[cfg(test)]
    local_completion: std::sync::OnceLock<crate::runtime::local_completion::LocalCompletionPoller>,
}

/// Immutable proof that every submitted driver has actually stopped.
///
/// A failed conclusion may be available before this fact. Observers must use
/// this fact when they release execution-owned resources or publish a stopped
/// lifecycle transition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DriverGroupStoppedFact {
    conclusion: ExecutionResult<()>,
}

impl DriverGroupStoppedFact {
    pub fn conclusion(&self) -> ExecutionResult<()> {
        self.conclusion.clone()
    }
}

struct DriverGroupCompletionState {
    remaining: usize,
    activated: bool,
    // Cold start/capture obligations, separate from actual driver exit receipts.
    start_holds: usize,
    stopped: Option<DriverGroupStoppedFact>,
}

impl DriverGroupCompletion {
    pub fn new(
        driver_count: usize,
        control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    ) -> Arc<Self> {
        let stopped = (driver_count == 0).then(|| DriverGroupStoppedFact {
            conclusion: control.error().map_or(Ok(()), Err),
        });
        Arc::new(Self {
            mu: Mutex::new(DriverGroupCompletionState {
                remaining: driver_count,
                activated: true,
                start_holds: 0,
                stopped,
            }),
            cv: Condvar::new(),
            resources_finisher: completion_custody::OnceCustody::new(
                completion_custody::CompletionKind::PipelineFinisher,
            ),
            wall_time: completion_custody::OnceCustody::new(
                completion_custody::CompletionKind::WallTime,
            ),
            control,
            #[cfg(test)]
            local_completion: std::sync::OnceLock::new(),
        })
    }

    pub(crate) fn new_prepared(
        driver_count: usize,
        control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    ) -> Arc<Self> {
        let completion = Self::new(driver_count, control);
        {
            let mut state = completion.mu.lock().unwrap_or_else(|e| e.into_inner());
            state.activated = false;
            state.stopped = None;
        }
        completion
    }

    pub(crate) fn defer_start(&self) {
        let mut state = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if state.stopped.is_none() {
            state.start_holds = state
                .start_holds
                .checked_add(1)
                .expect("start holders are derived from original prepared slots");
            state.activated = false;
        }
    }

    pub(crate) fn activate(&self) {
        let stopped = {
            let mut state = self.mu.lock().unwrap_or_else(|e| e.into_inner());
            if state.start_holds != 0 {
                state.start_holds -= 1;
            } else if state.activated {
                return;
            }
            if state.start_holds != 0 {
                return;
            }
            state.activated = true;
            if state.remaining != 0 {
                return;
            }
            let stopped = DriverGroupStoppedFact {
                conclusion: self.control.error().map_or(Ok(()), Err),
            };
            state.stopped = Some(stopped.clone());
            self.cv.notify_all();
            stopped
        };
        self.run_completion_work(&stopped);
    }

    pub fn should_abort(&self) -> bool {
        self.control.is_stopped()
    }

    pub fn fail(&self, err: impl Into<ExecutionFailure>) {
        // The shared owner publishes outside the physical completion lock.
        // A parked driver's notification may reenter completion inspection.
        self.control.set_error(err.into())
    }

    pub fn driver_finished(&self) -> bool {
        let stopped = {
            let mut st = self.mu.lock().expect("fragment completion lock");
            if st.remaining == 0 {
                return false;
            }
            // A real exit receipt can precede the start-work capture's exit.
            // Preserve it; activation later publishes only after both facts.
            st.remaining -= 1;
            if st.remaining != 0 || !st.activated {
                return false;
            }

            let conclusion = self.control.error().map_or(Ok(()), Err);
            let stopped = DriverGroupStoppedFact { conclusion };
            st.stopped = Some(stopped.clone());
            self.cv.notify_all();
            stopped
        };
        // The body proof is frozen before either named role. Their independent
        // capture scopes cannot revoke it or suppress the sibling role.
        self.run_completion_work(&stopped);
        true
    }

    /// A failure is the current shared owner's source. Ok only proves that
    /// this group has no remaining drivers, never whole-Task success.
    pub fn conclusion(&self) -> Option<ExecutionResult<()>> {
        if let Some(error) = self.control.error() {
            return Some(Err(error));
        }
        self.mu
            .lock()
            .expect("fragment completion lock")
            .stopped
            .as_ref()
            .map(|_| Ok(()))
    }

    pub fn stopped_fact(&self) -> Option<DriverGroupStoppedFact> {
        self.mu
            .lock()
            .expect("fragment completion lock")
            .stopped
            .clone()
    }

    pub(crate) fn resources_finisher(
        &self,
    ) -> Arc<completion_custody::OnceCustody<DriverGroupStoppedFact>> {
        Arc::clone(&self.resources_finisher)
    }

    pub(crate) fn admit_completion_work(
        &self,
        finisher: novarocks_execution_types::CompletionWork,
        wall_time: novarocks_execution_types::CompletionWork,
    ) {
        self.resources_finisher
            .admit_work(&mut Some(finisher))
            .expect("original dormant finisher has no bound callback or prior work");
        self.wall_time
            .admit_work(&mut Some(wall_time))
            .expect("original dormant wall-time role has no bound callback or prior work");
    }

    #[cfg(test)]
    pub(crate) fn admit_local_completion_poller(
        &self,
        poller: crate::runtime::local_completion::LocalCompletionPoller,
    ) {
        assert!(
            self.local_completion.set(poller).is_ok(),
            "one local completion poller"
        );
    }

    fn run_completion_work(&self, stopped: &DriverGroupStoppedFact) {
        self.wall_time.invoke(stopped, &self.control);
        self.resources_finisher.invoke(stopped, &self.control);
        #[cfg(test)]
        if let Some(poller) = self.local_completion.get() {
            // The original callback's stack and return-publication step have
            // finished before this taskless barrier can invoke its one child.
            poller.run();
        }
    }

    /// Bind the unique original resource owner before submitting its drivers.
    pub(crate) fn bind_resources_finisher(
        &self,
        slot: &mut Option<completion_custody::Callback<DriverGroupStoppedFact>>,
    ) -> ExecutionResult<()> {
        self.resources_finisher.bind(slot)?;
        if let Some(stopped) = self.stopped_fact() {
            self.resources_finisher.invoke(&stopped, &self.control);
            #[cfg(test)]
            if let Some(driver) = self.local_completion.get() {
                driver.run();
            }
        }
        Ok(())
    }

    pub(crate) fn bind_wall_time(
        &self,
        slot: &mut Option<completion_custody::Callback<DriverGroupStoppedFact>>,
    ) -> ExecutionResult<()> {
        self.wall_time.bind(slot)?;
        if let Some(stopped) = self.stopped_fact() {
            self.wall_time.invoke(&stopped, &self.control);
        }
        Ok(())
    }

    pub fn wait(&self) -> ExecutionResult<()> {
        let mut st = self.mu.lock().expect("fragment completion lock");
        while st.remaining > 0 {
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
        drop(st);
        self.control.error().map_or(Ok(()), Err)
    }

    pub fn wait_timeout(&self, timeout: Duration, err: ExecutionFailure) -> ExecutionResult<()> {
        let deadline = Instant::now() + timeout;
        let mut st = self.mu.lock().expect("fragment completion lock");
        while st.remaining > 0 {
            let now = Instant::now();
            if now >= deadline {
                drop(st);
                // Publish the cause and still join the actual driver group.
                self.fail(err);
                return self.wait();
            }
            let (guard, _) = self
                .cv
                .wait_timeout(st, deadline.saturating_duration_since(now))
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
        }
        drop(st);
        self.control.error().map_or(Ok(()), Err)
    }

    #[cfg(test)]
    fn bind_test_resources_finisher(
        &self,
        mut callback: impl FnMut(&DriverGroupStoppedFact) + Send + 'static,
    ) {
        let mut slot: Option<completion_custody::Callback<DriverGroupStoppedFact>> =
            Some(Box::new(move |fact| {
                callback(fact);
                true
            }));
        self.bind_resources_finisher(&mut slot)
            .expect("one test resource owner");
    }
    #[cfg(test)]
    fn bind_test_wall_time(
        &self,
        mut callback: impl FnMut(&DriverGroupStoppedFact) + Send + 'static,
    ) {
        let mut slot: Option<completion_custody::Callback<DriverGroupStoppedFact>> =
            Some(Box::new(move |fact| {
                callback(fact);
                true
            }));
        self.bind_wall_time(&mut slot)
            .expect("one test wall-time owner");
    }

    #[cfg(test)]
    pub(super) fn remaining_drivers(&self) -> usize {
        self.mu.lock().expect("fragment completion lock").remaining
    }
}

/// A temporary collection for transfer. Each runner stays in the original
/// allocation as it moves between the batch, FIFO and blocked table.
pub(crate) type DriverRunners = Vec<Box<DriverRunner>>;

/// Schedulable driver task containing execution context and completion hooks.
pub struct DriverRunner {
    driver: Driver,
    completion: Arc<DriverGroupCompletion>,
    task_ctx: Arc<TaskContext>,
    time_slice: Duration,
    /// Held from admission until the task is dropped.
    driver_live_guard: Option<LiveDriverGuard>,
    /// When the task last entered the ready queue.
    queued_at: Option<Instant>,
}

/// Counts one admitted driver until its task is dropped.
///
/// The executor keeps its workers, and they keep the event dispatcher, until
/// every admitted driver has ended: a closing driver still waits for its
/// finish watches, and only a worker can complete it.
struct LiveDriverGuard {
    shared: Weak<ExecutorShared>,
}

impl LiveDriverGuard {
    fn acquire(shared: &Arc<ExecutorShared>) -> Self {
        shared.live_drivers.fetch_add(1, Ordering::AcqRel);
        Self {
            shared: Arc::downgrade(shared),
        }
    }
}

impl Drop for LiveDriverGuard {
    fn drop(&mut self) {
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        if shared.live_drivers.fetch_sub(1, Ordering::AcqRel) == 1
            && shared.shutdown.load(Ordering::Acquire)
        {
            // Workers read the count under the queue lock before they wait,
            // so taking it here cannot lose their last wake-up. No task is
            // ever dropped while its thread holds this lock.
            let _queue = shared.queue.lock().expect("global executor queue lock");
            shared.cv.notify_all();
        }
    }
}

impl DriverRunner {
    pub(crate) fn new(
        driver: Driver,
        completion: Arc<DriverGroupCompletion>,
        task_ctx: Arc<TaskContext>,
        time_slice: Duration,
    ) -> Box<Self> {
        assert!(
            Arc::ptr_eq(&completion.control, &task_ctx.runtime_state().error_state()),
            "driver completion must use its runtime's exact failure owner"
        );
        Box::new(Self {
            driver,
            completion,
            task_ctx,
            time_slice,
            driver_live_guard: None,
            queued_at: None,
        })
    }

    /// Stamps the task entering the ready queue.
    fn mark_queued(&mut self) {
        self.driver.mark_initial_queue();
        self.queued_at = Some(Instant::now());
        self.driver.observe_memory_activity_state(
            crate::runtime::node_memory::MemoryActivityState::Queued,
        );
    }

    /// Records the ready-queue wait of a task a worker starts.
    fn observe_worker_start(&mut self) {
        if let Some(queued_at) = self.queued_at.take() {
            observe_dispatch(DispatchTransition::EnqueueToWorker, queued_at.elapsed());
        }
    }

    pub(crate) fn driver_id(&self) -> i32 {
        self.driver.driver_id()
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn mark_probe_dependency(&self) -> bool {
        self.driver.mark_probe_dependency()
    }

    pub(crate) fn source_name(&self) -> &str {
        self.driver.source_name()
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn writer_diagnostic(
        &self,
    ) -> Option<(
        crate::runtime::writer_diagnostics::WriterDiagnostics,
        String,
        String,
    )> {
        crate::runtime::writer_diagnostics::WriterDiagnostics::from_runtime(
            self.task_ctx.runtime_state(),
        )
        .map(|scope| {
            (
                scope,
                self.driver.source_name().to_owned(),
                self.driver.sink_name().to_owned(),
            )
        })
    }

    pub(crate) fn task_key(&self) -> Option<(i64, i64)> {
        self.driver.task_key()
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn exchange_test_observer(
        &self,
    ) -> Option<Arc<dyn crate::runtime::exchange::TestEventObserver>> {
        self.task_ctx.runtime_state().exchange_test_observer()
    }

    pub(crate) fn task_ctx(&self) -> &Arc<TaskContext> {
        &self.task_ctx
    }

    pub(crate) fn should_abort(&self) -> bool {
        self.completion.should_abort()
    }

    #[cfg(test)]
    pub(crate) fn has_pending_finish(&mut self) -> bool {
        self.driver.has_pending_finish_on_worker()
    }

    pub(crate) fn should_abort_immediately(&self) -> bool {
        self.should_abort()
    }

    pub(crate) fn active_query_deadline(
        &self,
    ) -> Option<&crate::runtime::query_options::InstalledQueryDeadline> {
        if self.should_abort_immediately() {
            return None;
        }
        self.task_ctx
            .runtime_state()
            .query_options()?
            .query_deadline
            .as_ref()
    }

    pub(crate) fn finish_due_to_abort(self: Box<Self>) -> Option<Box<Self>> {
        Retirement::on_worker(self, true, None)
    }
    fn finish_abort_with_failure(
        self: Box<Self>,
        cause: Option<ExecutionFailure>,
    ) -> Option<Box<Self>> {
        Retirement::on_worker(self, true, cause)
    }
    #[cfg(test)]
    pub(crate) fn reject_due_to_executor_shutdown(self: Box<Self>) -> Option<Box<Self>> {
        Retirement::on_worker_shutdown(self)
    }
    fn finish_abort_for_control(self: Box<Self>, executor_closed: bool) -> Option<Box<Self>> {
        if executor_closed {
            Retirement::on_worker_shutdown(self)
        } else {
            self.finish_due_to_abort()
        }
    }
    pub(crate) fn driver_finished(self: Box<Self>) {
        if let Some(task) = Retirement::on_worker(self, false, None) {
            park_pending_finish(task);
        }
    }
    fn finish_with_failure(self: Box<Self>, cause: ExecutionFailure) {
        if let Some(task) = Retirement::on_worker(self, false, Some(cause)) {
            park_pending_finish(task);
        }
    }

    pub(crate) fn blocked_observable_snapshot(
        &self,
    ) -> Option<(Arc<Observable>, u64, Option<DriverBlockDeadline>)> {
        self.driver.blocked_observable_snapshot()
    }

    pub(crate) fn blocked_terminal_snapshot(&self) -> Option<(Arc<Observable>, u64)> {
        self.driver.blocked_terminal_snapshot()
    }

    pub(crate) fn try_mark_readiness_observer_registered(
        &self,
        observable: &Arc<Observable>,
    ) -> bool {
        self.driver
            .try_mark_readiness_observer_registered(observable)
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn pending_growth(&self) -> Vec<Arc<super::driver_step::GrowthTrace>> {
        self.driver.pending_growth()
    }

    pub(crate) fn begin_memory_park(&mut self) {
        self.driver.begin_memory_park();
    }

    pub(crate) fn set_in_blocked(&self, value: bool) {
        if value {
            self.driver.observe_memory_activity_state(
                crate::runtime::node_memory::MemoryActivityState::Waiting,
            );
        }
        self.driver.set_in_blocked(value);
    }

    /// Asks the driver's operators about pending finish work; see
    /// [`Driver::pending_finish_wait_on_worker`].
    pub(crate) fn refresh_pending_finish_wait(
        &mut self,
    ) -> Result<Option<PendingFinishWait>, crate::runtime::observable::ObservableCapacityError>
    {
        let observation = self.task_ctx.runtime_state().memory_observation();
        crate::runtime::execution_services::run_with_memory_observation(observation, || {
            self.driver.pending_finish_wait_on_worker()
        })
    }

    pub(crate) fn operator_terminal_signal_delivered(&self) -> bool {
        self.driver.operator_terminal_signal_delivered()
    }

    pub(crate) fn try_mark_finish_observer_registered(&self, observable: &Arc<Observable>) -> bool {
        self.driver.try_mark_finish_observer_registered(observable)
    }

    pub(crate) fn set_ready(&mut self) {
        self.driver.set_ready();
    }

    #[cfg(test)]
    pub(crate) fn process_for_test(&mut self, time_slice: Duration) -> DriverState {
        self.driver.process(time_slice)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DriverActivitySnapshot {
    pub queued: usize,
    pub running: usize,
    pub live: usize,
}

struct RunningDriver<'a>(&'a AtomicUsize);

impl<'a> RunningDriver<'a> {
    fn enter(running: &'a AtomicUsize) -> Self {
        running.fetch_add(1, Ordering::AcqRel);
        Self(running)
    }
}

impl Drop for RunningDriver<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Shared executor internals used by global driver executor worker threads.
pub(crate) struct ExecutorShared {
    pub(crate) queue: Mutex<VecDeque<Box<DriverRunner>>>,
    queue_observation: Option<novarocks_memory::lane::LaneShards>,
    pub(crate) cv: Condvar,
    pub(crate) admission_closed: AtomicBool,
    pub(crate) shutdown: AtomicBool,
    /// Admitted drivers that have not ended yet, queued or parked.
    pub(crate) live_drivers: AtomicUsize,
    running_drivers: AtomicUsize,
    #[cfg(test)]
    pub(crate) live_workers: AtomicUsize,
}

impl ExecutorShared {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::with_queue_observation(None)
    }

    fn with_queue_observation(
        queue_observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            queue_observation,
            cv: Condvar::new(),
            admission_closed: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            live_drivers: AtomicUsize::new(0),
            running_drivers: AtomicUsize::new(0),
            #[cfg(test)]
            live_workers: AtomicUsize::new(0),
        }
    }

    pub(crate) fn push_ready(
        queue: &mut VecDeque<Box<DriverRunner>>,
        mut runner: Box<DriverRunner>,
        cause: ReadyEnqueueCause,
    ) {
        debug_assert!(queue.len() < queue.capacity(), "reserve ready queue first");
        runner.mark_queued();
        queue.push_back(runner);
        observe_ready_enqueue(cause);
    }

    fn try_reserve_batch(
        &self,
        queue: &mut VecDeque<Box<DriverRunner>>,
        additional: usize,
    ) -> Result<(), TryReserveError> {
        match &self.queue_observation {
            Some(observation) => observation
                .explicit_owner()
                .try_reserve_deque(queue, additional),
            None => queue.try_reserve(additional),
        }
    }

    pub(crate) fn reserve_queue(&self, queue: &mut VecDeque<Box<DriverRunner>>, additional: usize) {
        if queue.capacity() - queue.len() >= additional {
            return;
        }
        if let Some(observation) = &self.queue_observation {
            observation
                .explicit_owner()
                .reserve_deque(queue, additional);
        } else {
            queue.reserve(additional);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExecutorShutdownPhase {
    Running,
    Joining,
    Joined,
}

struct ExecutorLifecycle {
    phase: ExecutorShutdownPhase,
    workers: Vec<thread::JoinHandle<()>>,
}

struct ExecutorLifecycleOwner {
    state: Mutex<ExecutorLifecycle>,
    cv: Condvar,
}

#[derive(Debug)]
struct ExecutorDrainDeadline {
    timeout: Duration,
    live_drivers: usize,
}
impl std::fmt::Display for ExecutorDrainDeadline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "driver executor did not stop within {} ms ({} live drivers)",
            self.timeout.as_millis(),
            self.live_drivers
        )
    }
}
impl std::error::Error for ExecutorDrainDeadline {}
impl novarocks_failure_types::FailureProjection for ExecutorDrainDeadline {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Control,
            crate::runtime::task::ExecutionReason::ExecutorDrainDeadline.reason(),
        )
    }
}

#[cfg(test)]
type StartActivationGate = Arc<(Mutex<bool>, Condvar)>;

/// Global executor that schedules and runs driver tasks across worker threads.
pub struct GlobalDriverExecutor {
    shared: Arc<ExecutorShared>,
    admission_gate: Mutex<()>,
    event_dispatcher: EventDispatcher,
    lifecycle: Arc<ExecutorLifecycleOwner>,
    #[cfg(test)]
    start_activation_gate: Mutex<Option<StartActivationGate>>,
}

#[cfg(test)]
pub(crate) struct DriverExecutorExitProbes {
    shared: Arc<ExecutorShared>,
    event_exited: Arc<AtomicBool>,
}

#[cfg(test)]
impl DriverExecutorExitProbes {
    pub(crate) fn all_exited(&self) -> bool {
        self.shared.live_workers.load(Ordering::Acquire) == 0
            && self.event_exited.load(Ordering::Acquire)
    }
}

impl GlobalDriverExecutor {
    pub(crate) fn query_deadline_shortened(
        &self,
        clock: &crate::runtime::query_options::InstalledQueryDeadline,
    ) {
        self.event_dispatcher.query_deadline_shortened(clock);
    }

    pub fn new(num_threads: usize) -> Self {
        Self::with_queue_observation(num_threads, None)
    }

    pub(crate) fn activity_snapshot(&self) -> DriverActivitySnapshot {
        DriverActivitySnapshot {
            queued: self
                .shared
                .queue
                .lock()
                .expect("global executor queue lock")
                .len(),
            running: self.shared.running_drivers.load(Ordering::Acquire),
            live: self.shared.live_drivers.load(Ordering::Acquire),
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "Process driver-pool construction and owned worker lifecycle; see ADR-0218."
    )]
    pub(crate) fn with_queue_observation(
        num_threads: usize,
        queue_observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Self {
        let num_threads = num_threads.max(1);
        // The existing bounded cleanup owner exists before any prepared Task
        // can be accepted. Rejection never performs the first thread spawn.
        let _ = rejected_driver_reaper();
        let shared = Arc::new(ExecutorShared::with_queue_observation(
            queue_observation.clone(),
        ));
        let event_dispatcher = EventDispatcher::with_queue_observation(queue_observation);

        let mut workers = Vec::with_capacity(num_threads);
        for index in 0..num_threads {
            let shared_cloned = Arc::clone(&shared);
            workers.push(
                thread::Builder::new()
                    .name(format!("novarocks-driver-{index}"))
                    .stack_size(DRIVER_THREAD_STACK_BYTES)
                    .spawn(move || {
                        novarocks_memory::attribution::roles::enter_registered_thread_role(
                            "driver",
                        );
                        worker_loop(shared_cloned)
                    })
                    .expect("spawn driver worker"),
            );
        }

        Self {
            shared,
            admission_gate: Mutex::new(()),
            #[cfg(test)]
            start_activation_gate: Mutex::new(None),
            event_dispatcher,
            lifecycle: Arc::new(ExecutorLifecycleOwner {
                state: Mutex::new(ExecutorLifecycle {
                    phase: ExecutorShutdownPhase::Running,
                    workers,
                }),
                cv: Condvar::new(),
            }),
        }
    }

    /// Attempts to admit a batch of drivers.
    ///
    /// Returns `false` after shutdown has closed admission. Rejected drivers
    /// receive cooperative cancellation, but a driver with live asynchronous
    /// finish work does not publish a forged stopped fact.
    #[cfg(test)]
    pub(crate) fn submit(&self, tasks: DriverRunners) -> bool {
        let batch = DriverBatch::new(tasks);
        self.submit_owned(&batch, false)
    }

    // Design: ADR-0360 (docs/adr/ADR-0360-assemble-local-pipelines-and-transfer-prepared-drivers.md)
    /// Borrow the original prepared slots. Only the final queue transfer
    /// consumes tasks; every earlier hook runs while its slot still owns it.
    pub(crate) fn submit_owned(
        &self,
        batch: &DriverBatch,
        initial_failure_submitted: bool,
    ) -> bool {
        #[derive(Clone, Copy)]
        enum Admission {
            Accepted,
            Closed,
            Refused,
        }
        batch.defer_activation();
        if !batch.begin_submission() {
            return false;
        }
        if batch.len() == 0 {
            batch.mark_metadata_complete();
            return true;
        }
        let control =
            std::mem::ManuallyDrop::new(batch.control().expect("a nonempty original driver batch"));
        let mut refusal = None;
        let admitted = batch.metadata(3, &control, || {
            if self.shared.admission_closed.load(Ordering::Acquire) {
                return Admission::Closed;
            }
            // One Task shares one scheduler. Component batches can also
            // contain runners from independent Task contexts.
            let mut first = None;
            let mut others = Vec::new();
            for index in 0..batch.len() {
                batch.attach(index, |task| {
                    let scheduler = task.task_ctx().event_scheduler();
                    match &first {
                        None => first = Some(scheduler),
                        Some(original) if !Arc::ptr_eq(original, &scheduler) => {
                            others.push(scheduler)
                        }
                        _ => {}
                    }
                    task.driver.print_pipeline_structure();
                });
            }
            let admission = self
                .admission_gate
                .lock()
                .expect("global executor admission gate lock");
            if self.shared.admission_closed.load(Ordering::Acquire) {
                return Admission::Closed;
            }
            for scheduler in first.iter().chain(&others) {
                scheduler.attach_executor(Arc::clone(&self.shared), &self.event_dispatcher);
            }
            let mut queue = self
                .shared
                .queue
                .lock()
                .expect("global executor queue lock");
            let reserve = ExecutorShared::try_reserve_batch;
            #[cfg(test)]
            let reserve = batch.test_reserve.unwrap_or(reserve);
            if let Err(source) = reserve(&self.shared, &mut queue, batch.len()) {
                refusal = Some(source);
                return Admission::Refused;
            }
            batch.move_to_queue(&mut queue, &self.shared);
            self.shared.cv.notify_all();
            drop(queue);
            drop(admission);
            Admission::Accepted
        });
        let outcome = match admitted {
            Some(admitted) => {
                #[cfg(test)]
                let activation_gate = self.start_activation_gate.lock().unwrap().take();
                #[cfg(test)]
                if let Some(gate) = activation_gate {
                    let (lock, cv) = &*gate;
                    let mut open = lock.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                }
                // Workers can have exited after queue unlock. Their original
                // receipts were preserved until this start-work handoff.
                match admitted {
                    Admission::Accepted => {
                        batch.activate();
                        true
                    }
                    Admission::Closed => {
                        batch.activate();
                        batch.drain(true);
                        false
                    }
                    Admission::Refused => {
                        // An initial proposal can still be awaiting a verdict.
                        // A stopped drain also retains its original failure.
                        let source = refusal.expect("refused queue reservation");
                        if initial_failure_submitted
                            || control.is_stopped()
                            || batch.report_queue_failure(&control, source)
                        {
                            batch.activate();
                        }
                        batch.drain(false);
                        false
                    }
                }
            }
            None => {
                // A metadata/construction unwind is not proof of shutdown and
                // cannot author ExecutorShutdown or allow an Ok stopped fact.
                batch.drain(false);
                false
            }
        };
        batch.retire_submit_control(std::mem::ManuallyDrop::into_inner(control));
        outcome
    }

    /// Close task admission and start abort/drain for every admitted driver.
    ///
    /// The call waits up to the configured bound for every runtime-owned
    /// scheduler thread to join. Cleanup remains owned by the reaper after a
    /// timeout, and repeated calls observe the same lifecycle transition.
    pub fn shutdown(&self) -> ExecutionResult<()> {
        self.shutdown_with_timeout(DEFAULT_SHUTDOWN_TIMEOUT)
    }

    pub(crate) fn shutdown_with_timeout(&self, timeout: Duration) -> ExecutionResult<()> {
        self.start_shutdown_reaper();
        let deadline = Instant::now() + timeout;
        let mut lifecycle = self
            .lifecycle
            .state
            .lock()
            .expect("executor lifecycle lock");
        while lifecycle.phase != ExecutorShutdownPhase::Joined {
            let now = Instant::now();
            if now >= deadline {
                return Err(ExecutionFailure::from_domain(ExecutorDrainDeadline {
                    timeout,
                    live_drivers: self.shared.live_drivers.load(Ordering::Acquire),
                }));
            }
            let (next, wait) = self
                .lifecycle
                .cv
                .wait_timeout(lifecycle, deadline.saturating_duration_since(now))
                .unwrap_or_else(|error| error.into_inner());
            lifecycle = next;
            if wait.timed_out() && lifecycle.phase != ExecutorShutdownPhase::Joined {
                return Err(ExecutionFailure::from_domain(ExecutorDrainDeadline {
                    timeout,
                    live_drivers: self.shared.live_drivers.load(Ordering::Acquire),
                }));
            }
        }
        Ok(())
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The driver service retains and joins the original worker handles; see ADR-0218."
    )]
    fn start_shutdown_reaper(&self) {
        self.begin_shutdown();
        let workers = {
            let mut lifecycle = self
                .lifecycle
                .state
                .lock()
                .expect("executor lifecycle lock");
            if lifecycle.phase != ExecutorShutdownPhase::Running {
                return;
            }
            lifecycle.phase = ExecutorShutdownPhase::Joining;
            std::mem::take(&mut lifecycle.workers)
        };
        let dispatcher = self.event_dispatcher.take_closer();
        let lifecycle = Arc::clone(&self.lifecycle);
        thread::Builder::new()
            .name("driver_executor_reaper".to_string())
            .spawn(move || {
                // Workers leave only once every admitted driver has ended.
                // Until then a closing driver may still wait for a finish
                // watch, which only the dispatcher delivers.
                for worker in workers {
                    let _ = worker.join();
                }
                if let Some(dispatcher) = dispatcher {
                    let leftover = dispatcher.close_and_join();
                    if !leftover.is_empty() {
                        error!(
                            "driver executor closed its event dispatcher with {} unadmitted parked drivers",
                            leftover.len()
                        );
                    }
                }
                let mut state = lifecycle.state.lock().expect("executor lifecycle lock");
                state.phase = ExecutorShutdownPhase::Joined;
                lifecycle.cv.notify_all();
            })
            .expect("spawn driver executor reaper");
    }

    fn begin_shutdown(&self) {
        {
            let _admission = self
                .admission_gate
                .lock()
                .expect("global executor admission gate lock");
            self.shared.admission_closed.store(true, Ordering::Release);
        }
        // Every admitted driver observes the shutdown on a worker, so wake the
        // parked ones. The dispatcher stays open: a closing driver still
        // waits for its asynchronous owners' finish watches.
        self.event_dispatcher.wake_all_blocked();
        let _queue = self
            .shared
            .queue
            .lock()
            .expect("global executor queue lock");
        self.shared.shutdown.store(true, Ordering::Release);
        self.shared.cv.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn exit_probes(&self) -> DriverExecutorExitProbes {
        DriverExecutorExitProbes {
            shared: Arc::clone(&self.shared),
            event_exited: self.event_dispatcher.exit_probe(),
        }
    }
}

impl Drop for GlobalDriverExecutor {
    fn drop(&mut self) {
        // Drop can run on one of the executor's own workers through the last
        // RuntimeState owner. Transfer join ownership to the process reaper so
        // destruction never joins itself or waits for an uncooperative driver.
        self.start_shutdown_reaper();
    }
}

struct RejectedDriverReaperState {
    pending: VecDeque<ReaperEntry>,
}

struct RejectedDriverReaper {
    state: Mutex<RejectedDriverReaperState>,
    wake: Condvar,
    #[cfg(test)]
    threads_started: AtomicUsize,
}

impl RejectedDriverReaper {
    fn enqueue(&self, task: Box<DriverRunner>) {
        self.enqueue_entry(ReaperEntry::from_pending(task));
    }
    fn enqueue_entry(&self, entry: ReaperEntry) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // Original admission bounds accepted work. Blocking on a second,
        // synthetic cleanup quota can deadlock scopes whose exit depends on
        // another accepted batch. Exactly one entry is installed per batch.
        state.pending.push_back(entry);
        self.wake.notify_one();
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "The driver service retains rejected drivers through actual asynchronous finish; see ADR-0218."
)]
fn rejected_driver_reaper() -> &'static Arc<RejectedDriverReaper> {
    static REAPER: OnceLock<Arc<RejectedDriverReaper>> = OnceLock::new();
    REAPER.get_or_init(|| {
        let reaper = Arc::new(RejectedDriverReaper {
            state: Mutex::new(RejectedDriverReaperState {
                pending: VecDeque::new(),
            }),
            wake: Condvar::new(),
            #[cfg(test)]
            threads_started: AtomicUsize::new(0),
        });
        let owner = Arc::clone(&reaper);
        thread::Builder::new()
            .name("rejected_driver_reaper".to_string())
            .spawn(move || run_rejected_driver_reaper(owner))
            .expect("spawn rejected driver reaper");
        reaper
    })
}

fn run_rejected_driver_reaper(reaper: Arc<RejectedDriverReaper>) {
    #[cfg(test)]
    reaper.threads_started.fetch_add(1, Ordering::AcqRel);
    loop {
        let mut pending = {
            let mut state = reaper.state.lock().expect("rejected driver reaper lock");
            while state.pending.is_empty() {
                state = reaper
                    .wake
                    .wait(state)
                    .unwrap_or_else(|error| error.into_inner());
            }
            std::mem::take(&mut state.pending)
        };
        let mut still_pending = VecDeque::new();
        while let Some(entry) = pending.pop_front() {
            match entry.poll() {
                ReaperPoll::Pending => still_pending.push_back(entry),
                ReaperPoll::Exited | ReaperPoll::Unresolved => {
                    // Only this batch's poll-entry has exited. Unknown slots
                    // retain their original holders and completion obligations.
                }
            }
        }
        let mut state = reaper.state.lock().expect("rejected driver reaper lock");
        state.pending.extend(still_pending);
        if !state.pending.is_empty() {
            drop(state);
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Parks a driver whose asynchronous owners still hold finish work on its
/// fragment's event scheduler until one of their finish watches fires.
fn park_pending_finish(task: Box<DriverRunner>) {
    let scheduler = task.task_ctx().event_scheduler();
    let custody = task.driver.exit_custody();
    if !custody.try_begin_parking() {
        rejected_driver_reaper().enqueue(task);
        return;
    }
    let control = std::mem::ManuallyDrop::new(task.completion.control.clone());
    let health = control.exit_health_reporter();
    let mut slot = std::mem::ManuallyDrop::new(Some(task));
    let mut phase = ParkingPhase::new();
    phase.phases[0].run(
        &control,
        crate::runtime::task::ExecutionReason::DriverParking
            .code()
            .get(),
        || {
            if let Err(refusal) = scheduler.add_pending_finish(&mut slot) {
                // Known capacity remains a typed cleanup/resource fact. An actual
                // diagnostic callback panic is separately supervised by this role.
                control.report_cleanup(&ExecutionFailure::from_domain(refusal));
            }
        },
    );
    if let Some(task) = slot.take() {
        rejected_driver_reaper().enqueue(task);
    }
    // A concurrent ready worker may already have retired the original task.
    // Last control/capture Drop has its detached same-health reporter.
    phase.phases[1].run_metadata(
        &health,
        crate::runtime::task::ExecutionReason::DriverParkingControlDrop
            .code()
            .get(),
        || drop(std::mem::ManuallyDrop::into_inner(control)),
    );
    // Captures installed above contain weak scheduler/observable state plus
    // immutable driver identity. The saved roles contain no Task/control field.
    custody.finish_parking(phase.is_unknown().then_some(phase));
}

fn worker_loop(shared: Arc<ExecutorShared>) {
    #[cfg(test)]
    let _worker_guard = WorkerCountGuard::new(&shared.live_workers);
    loop {
        let mut task = {
            let mut queue = shared.queue.lock().expect("global executor queue lock");
            loop {
                if let Some(task) = queue.pop_front() {
                    break task;
                }
                // Stay while an admitted driver is parked: waking it needs a
                // worker, even after shutdown began.
                if shared.shutdown.load(Ordering::Acquire)
                    && shared.live_drivers.load(Ordering::Acquire) == 0
                {
                    return;
                }
                queue = shared
                    .cv
                    .wait(queue)
                    .expect("global executor queue condvar wait");
            }
        };
        task.observe_worker_start();

        // Stop is a hint, not a verdict about a just-handed-off proposal.
        // A delayed stop takes the ordinary failure retirement below, handing
        // off the same occurrence again before its own physical exit.
        if shared.admission_closed.load(Ordering::Acquire) || task.completion.should_abort() {
            if let Some(task) =
                task.finish_abort_for_control(shared.admission_closed.load(Ordering::Acquire))
            {
                park_pending_finish(task);
            }
            continue;
        }

        let observation = task.task_ctx.runtime_state().memory_observation();
        let running = RunningDriver::enter(&shared.running_drivers);
        let state =
            crate::runtime::execution_services::run_with_memory_observation(observation, || {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    task.driver.process(task.time_slice)
                }))
                .unwrap_or_else(|payload| {
                    if crate::exec::operators::scan::is_scan_exit_unwind(payload.as_ref()) {
                        // No output is held in a local Scan frame at this marker.
                        // Its once cleanup/health state is already saved. The next
                        // turn advances the original EOS and actual-exit observers.
                        return DriverState::Ready;
                    }
                    let context = Arc::clone(&task.task_ctx);
                    task.driver.capture_process_panic(payload, |cause| {
                        context.set_final_status(cause);
                    })
                })
            });
        drop(running);

        if shared.admission_closed.load(Ordering::Acquire) || task.completion.should_abort() {
            if let Some(task) =
                task.finish_abort_for_control(shared.admission_closed.load(Ordering::Acquire))
            {
                park_pending_finish(task);
            }
            continue;
        }

        if matches!(
            state,
            DriverState::Ready
                | DriverState::Running
                | DriverState::Blocked(_)
                | DriverState::PendingFinish
        ) {
            task.driver.report_exec_state_if_necessary();
        }

        match state {
            DriverState::Ready | DriverState::Running => {
                if shared.admission_closed.load(Ordering::Acquire) || task.completion.should_abort()
                {
                    if let Some(task) = task
                        .finish_abort_for_control(shared.admission_closed.load(Ordering::Acquire))
                    {
                        park_pending_finish(task);
                    }
                    continue;
                }
                let mut queue = shared.queue.lock().expect("global executor queue lock");
                shared.reserve_queue(&mut queue, 1);
                ExecutorShared::push_ready(&mut queue, task, ReadyEnqueueCause::Yield);
                shared.cv.notify_one();
            }
            DriverState::Blocked(reason) => {
                if task.should_abort_immediately() {
                    if let Some(task) = task.finish_due_to_abort() {
                        park_pending_finish(task);
                    }
                    continue;
                }
                match reason {
                    BlockedReason::InputEmpty
                    | BlockedReason::OutputFull
                    | BlockedReason::Memory => {
                        let scheduler = task.task_ctx().event_scheduler();
                        match scheduler.add_blocked(task, reason.clone()) {
                            Ok(()) => {}
                            Err(task) => {
                                let err = super::driver_failure::DriverFailure::MissingObservable {
                                    driver_id: task.driver_id(),
                                };
                                if let Some(task) = task.finish_abort_with_failure(Some(err.into()))
                                {
                                    park_pending_finish(task);
                                }
                            }
                        }
                    }
                    BlockedReason::Dependency(_) => {
                        let scheduler = task.task_ctx().event_scheduler();
                        match scheduler.add_blocked(task, reason.clone()) {
                            Ok(()) => {}
                            Err(task) => {
                                let err = super::driver_failure::DriverFailure::DependencyScheduleRefused { driver_id: task.driver_id() };
                                if let Some(task) = task.finish_abort_with_failure(Some(err.into()))
                                {
                                    park_pending_finish(task);
                                }
                            }
                        }
                    }
                }
            }
            DriverState::PendingFinish => {
                park_pending_finish(task);
            }
            DriverState::Finished => {
                task.driver_finished();
            }
            DriverState::Canceled => {
                task.finish_with_failure(
                    super::driver_failure::DriverFailure::UnrequestedCancellation.into(),
                );
            }
            DriverState::Failed(err) => {
                task.finish_with_failure(err);
            }
        }
    }
}

#[cfg(test)]
struct WorkerCountGuard<'a>(&'a AtomicUsize);

#[cfg(test)]
impl<'a> WorkerCountGuard<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::AcqRel);
        Self(count)
    }
}

#[cfg(test)]
impl Drop for WorkerCountGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "aggregate_count_host_panic_tests.rs"]
mod original_count_host_panic_tests;
