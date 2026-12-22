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
//! Event-driven scheduler for blocked drivers.
//!
//! Responsibilities:
//! - Associates dependency events with blocked driver keys and wake-up queues.
//! - Coalesces notifications and returns blocked tasks to worker threads.
//! - Filters stale observable identity/generation events without polling operators.
//! - Holds drivers in `PendingFinish` until a finish watch fires or a requested
//!   recheck is due.
//!
//! Key exported interfaces:
//! - Types: `DriverKey`, `EventScheduler`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

#[cfg(test)]
use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::ExecutionResult;

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::thread;
use std::time::Instant;

use crate::exec::pipeline::dependency::DependencyHandle;
use crate::exec::pipeline::global_driver_executor::{DriverRunner, DriverRunners, ExecutorShared};
use crate::exec::pipeline::operator::{BlockedReason, DriverBlockDeadline};
use crate::exec::pipeline::schedule::observer::{Observable, PipelineObserver};
use crate::runtime::dispatch_metrics::{
    DispatchTransition, ReadyEnqueueCause, StaleDispatchEvent, observe_dispatch,
    observe_stale_dispatch,
};
use crate::runtime::query_options::InstalledQueryDeadline;
use tracing::debug;

const EVENT_SCHEDULER_LOG_EVERY: u64 = 1024;
/// Deadline token of a pending-finish recheck. Operator block deadlines carry
/// their operator's token; this one belongs to the driver.
const PENDING_FINISH_RECHECK_TOKEN: u64 = u64::MAX;
const QUERY_DEADLINE_RECHECK_TOKEN: u64 = u64::MAX - 1;
static EVENT_SCHEDULER_MISSING_OBS_LOG_COUNT: AtomicU64 = AtomicU64::new(0);
static EVENT_SCHEDULER_BLOCKED_ADD_LOG_COUNT: AtomicU64 = AtomicU64::new(0);

fn should_sample_log(counter: &AtomicU64) -> bool {
    counter
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(EVENT_SCHEDULER_LOG_EVERY)
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
/// Stable key that identifies a driver in event-scheduler maps and queues.
pub(crate) struct DriverKey {
    task_key: Option<(i64, i64)>,
    driver_id: i32,
}

struct BlockedDriver {
    task: Box<DriverRunner>,
    observable: Option<(Weak<Observable>, u64)>,
    /// Terminal operator's early-finish observable and the generation sampled
    /// before the driver last checked whether it was finished. A newer
    /// generation wakes the driver whatever it is otherwise waiting for.
    terminal: Option<(Weak<Observable>, u64)>,
    block_epoch: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ScheduledDeadline {
    at: Instant,
    operator_token: u64,
    block_epoch: u64,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct DeadlineIndexEntry {
    at: Instant,
    key: DriverKey,
    block_epoch: u64,
    operator_token: u64,
}

impl DeadlineIndexEntry {
    fn new(key: DriverKey, deadline: ScheduledDeadline) -> Self {
        Self {
            at: deadline.at,
            key,
            block_epoch: deadline.block_epoch,
            operator_token: deadline.operator_token,
        }
    }

    fn deadline(self) -> ScheduledDeadline {
        ScheduledDeadline {
            at: self.at,
            operator_token: self.operator_token,
            block_epoch: self.block_epoch,
        }
    }
}

struct RescheduleState {
    queue: VecDeque<DriverKey>,
    /// Keys queued for rescheduling, with when their earliest coalesced
    /// wake-up became effective.
    pending: HashMap<DriverKey, WakeOrigin>,
    deadlines: HashMap<DriverKey, ScheduledDeadline>,
    deadline_index: BTreeSet<DeadlineIndexEntry>,
}

/// When and why a queued key's wake-up became effective.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WakeOrigin {
    at: Instant,
    transition: DispatchTransition,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SchedulerWake {
    Key(DriverKey),
    Deadline(DriverKey, u64, u64),
}

impl RescheduleState {
    fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            pending: HashMap::new(),
            deadlines: HashMap::new(),
            deadline_index: BTreeSet::new(),
        }
    }

    fn enqueue(&mut self, key: DriverKey) -> bool {
        self.enqueue_from(
            key,
            WakeOrigin {
                at: Instant::now(),
                transition: DispatchTransition::WakeToEnqueue,
            },
        )
    }

    /// Queues `key` unless it is queued already; a coalesced wake-up keeps
    /// the earlier origin.
    fn enqueue_from(&mut self, key: DriverKey, origin: WakeOrigin) -> bool {
        if self.pending.contains_key(&key) {
            return false;
        }
        self.pending.insert(key, origin);
        self.queue.push_back(key);
        true
    }

    fn install_deadline(&mut self, key: DriverKey, deadline: ScheduledDeadline) {
        if let Some(previous) = self.deadlines.insert(key, deadline) {
            let removed = self
                .deadline_index
                .remove(&DeadlineIndexEntry::new(key, previous));
            debug_assert!(removed, "deadline map/index drift on replacement");
        }
        let inserted = self
            .deadline_index
            .insert(DeadlineIndexEntry::new(key, deadline));
        debug_assert!(inserted, "duplicate deadline index entry");
    }

    fn remove_deadline(&mut self, key: DriverKey) -> Option<ScheduledDeadline> {
        let deadline = self.deadlines.remove(&key)?;
        let removed = self
            .deadline_index
            .remove(&DeadlineIndexEntry::new(key, deadline));
        debug_assert!(removed, "deadline map/index drift on removal");
        Some(deadline)
    }

    fn clear_deadlines(&mut self) {
        self.deadlines.clear();
        self.deadline_index.clear();
    }

    fn earliest_deadline(&self) -> Option<(DriverKey, ScheduledDeadline)> {
        self.deadline_index
            .first()
            .copied()
            .map(|entry| (entry.key, entry.deadline()))
    }

    fn pop_wake(&mut self, now: Instant) -> Option<SchedulerWake> {
        if let Some((key, deadline)) = self.earliest_deadline()
            && deadline.at <= now
        {
            return Some(SchedulerWake::Deadline(
                key,
                deadline.block_epoch,
                deadline.operator_token,
            ));
        }
        self.queue.pop_front().map(SchedulerWake::Key)
    }
}

impl DriverKey {
    pub(crate) fn new(task_key: Option<(i64, i64)>, driver_id: i32) -> Self {
        Self {
            task_key,
            driver_id,
        }
    }
}

#[derive(Clone)]
struct DispatcherRegistration {
    id: u64,
    state: Weak<EventDispatcherState>,
    scheduler: Weak<EventScheduler>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct DispatcherDeadlineEntry {
    at: Instant,
    scheduler_id: u64,
    generation: u64,
}

struct DispatcherDeadline {
    entry: DispatcherDeadlineEntry,
    scheduler: Weak<EventScheduler>,
}

struct DispatcherReady {
    scheduler_id: u64,
    scheduler: Weak<EventScheduler>,
}

struct EventDispatcherQueues {
    registered: HashMap<u64, Weak<EventScheduler>>,
    ready: VecDeque<DispatcherReady>,
    ready_pending: HashSet<u64>,
    deadlines: HashMap<u64, DispatcherDeadline>,
    deadline_index: BTreeSet<DispatcherDeadlineEntry>,
}

impl EventDispatcherQueues {
    fn new() -> Self {
        Self {
            registered: HashMap::new(),
            ready: VecDeque::new(),
            ready_pending: HashSet::new(),
            deadlines: HashMap::new(),
            deadline_index: BTreeSet::new(),
        }
    }

    fn enqueue(&mut self, scheduler_id: u64, scheduler: Weak<EventScheduler>) -> bool {
        if !self.registered.contains_key(&scheduler_id) || !self.ready_pending.insert(scheduler_id)
        {
            return false;
        }
        self.ready.push_back(DispatcherReady {
            scheduler_id,
            scheduler,
        });
        true
    }

    fn remove_deadline(&mut self, scheduler_id: u64) {
        if let Some(previous) = self.deadlines.remove(&scheduler_id) {
            let removed = self.deadline_index.remove(&previous.entry);
            debug_assert!(removed, "dispatcher deadline map/index drift on removal");
        }
    }

    fn update_deadline(
        &mut self,
        scheduler_id: u64,
        scheduler: Weak<EventScheduler>,
        generation: u64,
        deadline: Option<Instant>,
    ) {
        if !self.registered.contains_key(&scheduler_id) {
            return;
        }
        if self
            .deadlines
            .get(&scheduler_id)
            .is_some_and(|current| current.entry.generation > generation)
        {
            return;
        }
        self.remove_deadline(scheduler_id);
        let Some(at) = deadline else {
            return;
        };
        let entry = DispatcherDeadlineEntry {
            at,
            scheduler_id,
            generation,
        };
        let inserted = self.deadline_index.insert(entry);
        debug_assert!(inserted, "duplicate dispatcher deadline entry");
        self.deadlines
            .insert(scheduler_id, DispatcherDeadline { entry, scheduler });
    }

    fn unregister(&mut self, scheduler_id: u64) {
        self.registered.remove(&scheduler_id);
        self.ready_pending.remove(&scheduler_id);
        self.remove_deadline(scheduler_id);
    }

    fn pop_dispatchable(&mut self, now: Instant) -> Option<DispatcherReady> {
        if let Some(deadline) = self.deadline_index.first().copied()
            && deadline.at <= now
        {
            let scheduled = self
                .deadlines
                .remove(&deadline.scheduler_id)
                .expect("deadline index must have a scheduler");
            let removed = self.deadline_index.remove(&deadline);
            debug_assert!(removed, "dispatcher deadline index drift on dispatch");
            return Some(DispatcherReady {
                scheduler_id: deadline.scheduler_id,
                scheduler: scheduled.scheduler,
            });
        }
        let ready = self.ready.pop_front()?;
        self.ready_pending.remove(&ready.scheduler_id);
        self.remove_deadline(ready.scheduler_id);
        Some(ready)
    }
}

struct EventDispatcherState {
    queues: Mutex<EventDispatcherQueues>,
    queue_observation: Option<novarocks_memory::lane::LaneShards>,
    wake_cv: Condvar,
    shutdown: AtomicBool,
    next_scheduler_id: AtomicU64,
    #[cfg(test)]
    thread_exited: Arc<AtomicBool>,
}

impl EventDispatcherState {
    fn observe_queue<T>(&self, work: impl FnOnce() -> T) -> T {
        match &self.queue_observation {
            Some(owner) => owner.run_service(work),
            None => work(),
        }
    }

    fn register(self: &Arc<Self>, scheduler: &Arc<EventScheduler>) -> DispatcherRegistration {
        let id = self
            .next_scheduler_id
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        let mut queues = self.queues.lock().expect("event dispatcher queue lock");
        if !self.shutdown.load(Ordering::Acquire) {
            self.observe_queue(|| queues.registered.insert(id, Arc::downgrade(scheduler)));
        }
        DispatcherRegistration {
            id,
            state: Arc::downgrade(self),
            scheduler: Arc::downgrade(scheduler),
        }
    }

    fn notify_scheduler(&self, scheduler_id: u64, scheduler: Weak<EventScheduler>) {
        if self.shutdown.load(Ordering::Acquire) {
            return;
        }
        let mut queues = self.queues.lock().expect("event dispatcher queue lock");
        if self.observe_queue(|| queues.enqueue(scheduler_id, scheduler)) {
            self.wake_cv.notify_one();
        }
    }

    fn unregister(&self, scheduler_id: u64) {
        let mut queues = self.queues.lock().expect("event dispatcher queue lock");
        queues.unregister(scheduler_id);
        self.wake_cv.notify_one();
    }

    fn registered_schedulers(&self) -> Vec<Arc<EventScheduler>> {
        self.queues
            .lock()
            .expect("event dispatcher queue lock")
            .registered
            .values()
            .filter_map(Weak::upgrade)
            .collect()
    }

    fn close_and_drain(&self) -> DriverRunners {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return Vec::new();
        }
        let schedulers = {
            let mut queues = self.queues.lock().expect("event dispatcher queue lock");
            let schedulers = queues.registered.values().cloned().collect::<Vec<_>>();
            queues.registered.clear();
            queues.ready.clear();
            queues.ready_pending.clear();
            queues.deadlines.clear();
            queues.deadline_index.clear();
            schedulers
        };
        self.wake_cv.notify_all();
        schedulers
            .into_iter()
            .filter_map(|scheduler| scheduler.upgrade())
            .flat_map(|scheduler| scheduler.shutdown_and_take_blocked())
            .collect()
    }
}

/// The dispatcher thread together with the duty to close it, handed to the
/// executor reaper so the dispatcher outlives every driver that may still
/// wait on it.
pub(crate) struct EventDispatcherCloser {
    state: Arc<EventDispatcherState>,
    thread: thread::JoinHandle<()>,
}

impl EventDispatcherCloser {
    /// Closes the dispatcher, joins its thread and returns drivers that were
    /// still parked on it.
    pub(crate) fn close_and_join(self) -> DriverRunners {
        let tasks = self.state.close_and_drain();
        let _ = self.thread.join();
        tasks
    }
}

/// One process-runtime scheduler thread for every fragment's blocked-driver
/// events. Fragment schedulers retain their own state but never own a thread.
pub(crate) struct EventDispatcher {
    state: Arc<EventDispatcherState>,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
}

impl EventDispatcher {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::with_queue_observation(None)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "Process event-dispatcher construction and owned worker lifecycle; see ADR-0218."
    )]
    pub(crate) fn with_queue_observation(
        queue_observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Self {
        let state = Arc::new(EventDispatcherState {
            queues: Mutex::new(EventDispatcherQueues::new()),
            queue_observation,
            wake_cv: Condvar::new(),
            shutdown: AtomicBool::new(false),
            next_scheduler_id: AtomicU64::new(0),
            #[cfg(test)]
            thread_exited: Arc::new(AtomicBool::new(false)),
        });
        let run_state = Arc::clone(&state);
        let thread = thread::Builder::new()
            .name("event_dispatcher".to_string())
            .spawn(move || run_dispatcher(run_state))
            .expect("spawn shared event dispatcher thread");
        Self {
            state,
            thread: Mutex::new(Some(thread)),
        }
    }

    fn register(&self, scheduler: &Arc<EventScheduler>) -> DispatcherRegistration {
        self.state.register(scheduler)
    }

    #[cfg(test)]
    pub(crate) fn registered_scheduler_count(&self) -> usize {
        self.state
            .queues
            .lock()
            .expect("event dispatcher queue lock")
            .registered
            .len()
    }

    #[cfg(test)]
    pub(crate) fn close_and_drain(&self) -> DriverRunners {
        self.state.close_and_drain()
    }

    /// Wakes every parked driver of every attached fragment once, so each
    /// observes a state change on a worker.
    pub(crate) fn wake_all_blocked(&self) {
        for scheduler in self.state.registered_schedulers() {
            scheduler.enqueue_all_blocked();
        }
    }

    pub(crate) fn query_deadline_shortened(&self, clock: &InstalledQueryDeadline) {
        for scheduler in self.state.registered_schedulers() {
            scheduler.enqueue_blocked_matching(|task| task.active_query_deadline() == Some(clock));
        }
    }

    /// Hands the dispatcher thread and its closing to the caller; `None` once
    /// they were handed out.
    pub(crate) fn take_closer(&self) -> Option<EventDispatcherCloser> {
        let thread = self
            .thread
            .lock()
            .expect("event dispatcher thread lock")
            .take()?;
        Some(EventDispatcherCloser {
            state: Arc::clone(&self.state),
            thread,
        })
    }

    /// Closes and joins the dispatcher unless its closer was handed out, in
    /// which case closing belongs to whoever took it.
    pub(crate) fn shutdown_and_join(&self) {
        if let Some(closer) = self.take_closer() {
            let _ = closer.close_and_join();
        }
    }

    #[cfg(test)]
    pub(crate) fn exit_probe(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.state.thread_exited)
    }
}

impl Drop for EventDispatcher {
    fn drop(&mut self) {
        self.shutdown_and_join();
    }
}

fn run_dispatcher(state: Arc<EventDispatcherState>) {
    #[cfg(test)]
    let _exit_guard = ThreadExitGuard(&state.thread_exited);
    loop {
        let ready = {
            let mut queues = state.queues.lock().expect("event dispatcher queue lock");
            loop {
                if state.shutdown.load(Ordering::Acquire) {
                    return;
                }
                if let Some(ready) = queues.pop_dispatchable(Instant::now()) {
                    break ready;
                }
                let Some(deadline) = queues.deadline_index.first().copied() else {
                    queues = state
                        .wake_cv
                        .wait(queues)
                        .unwrap_or_else(|error| error.into_inner());
                    continue;
                };
                let (next, _) = state
                    .wake_cv
                    .wait_timeout(
                        queues,
                        deadline.at.saturating_duration_since(Instant::now()),
                    )
                    .unwrap_or_else(|error| error.into_inner());
                queues = next;
            }
        };

        let Some(scheduler) = ready.scheduler.upgrade() else {
            state
                .queues
                .lock()
                .expect("event dispatcher queue lock")
                .unregister(ready.scheduler_id);
            continue;
        };
        let progressed = scheduler.dispatch_one();
        let (deadline_generation, deadline) = scheduler.deadline_snapshot();
        let mut queues = state.queues.lock().expect("event dispatcher queue lock");
        state.observe_queue(|| {
            queues.update_deadline(
                ready.scheduler_id,
                Arc::downgrade(&scheduler),
                deadline_generation,
                deadline,
            );
            if progressed {
                queues.enqueue(ready.scheduler_id, Arc::downgrade(&scheduler));
                state.wake_cv.notify_one();
            }
        });
    }
}

#[cfg(test)]
struct ThreadExitGuard<'a>(&'a AtomicBool);

#[cfg(test)]
impl Drop for ThreadExitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Event scheduler that returns notified blocked drivers to executor workers.
pub(crate) struct EventScheduler {
    shared: OnceLock<Arc<ExecutorShared>>,
    dispatcher: OnceLock<DispatcherRegistration>,
    blocked: Mutex<HashMap<DriverKey, BlockedDriver>>,
    reschedule_queue: Mutex<RescheduleState>,
    shutdown: AtomicBool,
    next_block_epoch: AtomicU64,
    deadline_generation: AtomicU64,
    #[cfg(test)]
    dispatch_invocations: AtomicU64,
}

impl EventScheduler {
    pub(crate) fn new() -> Self {
        Self {
            shared: OnceLock::new(),
            dispatcher: OnceLock::new(),
            blocked: Mutex::new(HashMap::new()),
            reschedule_queue: Mutex::new(RescheduleState::new()),
            shutdown: AtomicBool::new(false),
            next_block_epoch: AtomicU64::new(0),
            deadline_generation: AtomicU64::new(0),
            #[cfg(test)]
            dispatch_invocations: AtomicU64::new(0),
        }
    }

    /// Each installed DriverKey can own one pending wake, block and deadline.
    /// Reserve their backing while the original Task is still being prepared.
    /// A later notification can run in another Work's allocator scope.
    pub(crate) fn reserve_driver_slots(
        &self,
        count: usize,
        memory: Option<&crate::runtime::query_memory::QueryMemoryBinding>,
    ) -> ExecutionResult<()> {
        use crate::exec::pipeline::executor::{allocation_failure, reserve_task_array};

        // No dispatcher has access yet. Release the locks before constructing
        // a failure, which may need to capture the original query consumers.
        let state = || {
            self.reschedule_queue
                .lock()
                .expect("event scheduler queue lock")
        };
        let (len, capacity) = {
            let state = state();
            (state.queue.len(), state.queue.capacity())
        };
        reserve_task_array::<DriverKey>(
            memory,
            count,
            len,
            capacity,
            "reserve Task wake queue",
            |additional| state().queue.try_reserve_exact(additional),
        )?;
        let tables = (|| {
            self.blocked
                .lock()
                .expect("event scheduler blocked lock")
                .try_reserve(count)?;
            let mut state = state();
            state.pending.try_reserve(count)?;
            state.deadlines.try_reserve(count)
        })();
        tables.map_err(|source| allocation_failure("reserve Task scheduler storage", source))
    }

    pub(crate) fn attach_executor(
        self: &Arc<Self>,
        shared: Arc<ExecutorShared>,
        dispatcher: &EventDispatcher,
    ) {
        let _ = self.shared.set(shared);
        if self.dispatcher.get().is_none() {
            let registration = dispatcher.register(self);
            if let Err(registration) = self.dispatcher.set(registration)
                && let Some(dispatcher) = registration.state.upgrade()
            {
                dispatcher.unregister(registration.id);
            }
        }
    }

    pub(crate) fn shutdown(&self) {
        let _ = self.shutdown_and_take_blocked();
    }

    pub(crate) fn shutdown_and_take_blocked(&self) -> DriverRunners {
        let mut blocked_guard = self.blocked.lock().expect("event scheduler blocked lock");
        let mut queue_guard = self
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return Vec::new();
        }
        queue_guard.clear_deadlines();
        self.deadline_generation.fetch_add(1, Ordering::AcqRel);
        queue_guard.queue.clear();
        queue_guard.pending.clear();
        drop(queue_guard);
        let tasks = blocked_guard
            .drain()
            .map(|(_, blocked)| blocked.task)
            .collect();
        drop(blocked_guard);
        if let Some(registration) = self.dispatcher.get()
            && let Some(dispatcher) = registration.state.upgrade()
        {
            dispatcher.unregister(registration.id);
        }
        tasks
    }

    pub(crate) fn enqueue(&self, key: DriverKey) {
        if self.shutdown.load(Ordering::Acquire) {
            return;
        }
        let mut state = self
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        if state.enqueue(key) {
            drop(state);
            self.notify_dispatcher();
        }
    }

    pub(crate) fn enqueue_observable(
        &self,
        key: DriverKey,
        observable: &Weak<Observable>,
        generation: u64,
    ) {
        if self.shutdown.load(Ordering::Acquire) {
            return;
        }
        // Always acquire blocked before reschedule. The identity/generation
        // check and queue admission are one atomic scheduler decision, so a
        // delayed callback cannot wake a later block of the same driver key.
        let blocked = self.blocked.lock().expect("event scheduler blocked lock");
        let Some(entry) = blocked.get(&key) else {
            return;
        };
        let newer_than = |recorded: &Option<(Weak<Observable>, u64)>| {
            recorded
                .as_ref()
                .is_some_and(|(current, blocked_generation)| {
                    Weak::ptr_eq(current, observable) && generation > *blocked_generation
                })
        };
        if !newer_than(&entry.observable) && !newer_than(&entry.terminal) {
            // A delayed callback for a transition the parked driver already
            // observed before it parked.
            observe_stale_dispatch(StaleDispatchEvent::Notification);
            return;
        }
        let mut state = self
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        if state.enqueue(key) {
            drop(state);
            self.notify_dispatcher();
        }
    }

    pub(crate) fn enqueue_all_blocked(&self) {
        self.enqueue_blocked_matching(|_| true);
    }

    fn enqueue_blocked_matching(&self, matches: impl Fn(&DriverRunner) -> bool) {
        let blocked = self.blocked.lock().expect("event scheduler blocked lock");
        if blocked.is_empty() {
            return;
        }
        let mut state = self
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        let mut enqueued = false;
        for (&key, driver) in blocked.iter() {
            if matches(&driver.task) {
                enqueued |= state.enqueue(key);
            }
        }
        drop(state);
        if enqueued {
            self.notify_dispatcher();
        }
    }

    /// Called inside the parked-driver lock. Replay publishes the clock before
    /// taking that same lock, so a racing park observes it or gets enqueued.
    fn install_earliest_deadline(
        &self,
        key: DriverKey,
        entry: &BlockedDriver,
        operator: Option<DriverBlockDeadline>,
    ) {
        let query = entry
            .task
            .active_query_deadline()
            .map(|clock| DriverBlockDeadline::new(clock.current(), QUERY_DEADLINE_RECHECK_TOKEN));
        let Some(deadline) = operator
            .into_iter()
            .chain(query)
            .min_by_key(|deadline| deadline.at())
        else {
            return;
        };
        let mut state = self
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        state.install_deadline(
            key,
            ScheduledDeadline {
                at: deadline.at(),
                operator_token: deadline.token(),
                block_epoch: entry.block_epoch,
            },
        );
        self.deadline_generation.fetch_add(1, Ordering::AcqRel);
        drop(state);
        self.notify_dispatcher();
    }

    pub(crate) fn add_blocked(
        self: &Arc<Self>,
        task: Box<DriverRunner>,
        reason: BlockedReason,
    ) -> Result<(), Box<DriverRunner>> {
        match reason {
            BlockedReason::InputEmpty | BlockedReason::OutputFull | BlockedReason::Memory => {
                let Some((observable, generation, deadline)) = task.blocked_observable_snapshot()
                else {
                    if should_sample_log(&EVENT_SCHEDULER_MISSING_OBS_LOG_COUNT) {
                        debug!(
                            "EventScheduler add_blocked: missing frozen observable; reason={:?} task_key={:?} driver_id={}",
                            reason,
                            task.task_key(),
                            task.driver_id()
                        );
                    }
                    return Err(task);
                };
                if should_sample_log(&EVENT_SCHEDULER_BLOCKED_ADD_LOG_COUNT) {
                    debug!(
                        "EventScheduler add_blocked: reason={:?} task_key={:?} driver_id={} generation={} observers_before={}",
                        reason,
                        task.task_key(),
                        task.driver_id(),
                        generation,
                        observable.num_observers()
                    );
                }
                self.park_blocked(task, reason, observable, generation, deadline)
            }
            BlockedReason::Dependency(dep) => self.park_blocked_with_dependency(task, dep),
        }
    }

    /// Whether the executor stopped admitting drivers. Read under the blocked
    /// lock by every parking path: the executor closes admission before it
    /// wakes all parked drivers, so a driver parking concurrently either sees
    /// the closure here or is woken by that pass.
    fn executor_closing(&self) -> bool {
        self.shared
            .get()
            .is_some_and(|shared| shared.admission_closed.load(Ordering::Acquire))
    }

    /// Parks a driver whose asynchronous owners still hold finish work until
    /// one of their finish watches fires or a requested recheck is due.
    ///
    /// The pending question is asked here, on the worker, before any
    /// scheduler lock is taken. A driver whose work ended meanwhile goes
    /// straight back to a worker to complete.
    pub(crate) fn add_pending_finish(
        self: &Arc<Self>,
        slot: &mut Option<Box<DriverRunner>>,
    ) -> Result<bool, crate::runtime::observable::ObservableCapacityError> {
        let task = slot.as_mut().expect("original pending-finish slot");
        let Some(wait) = task.refresh_pending_finish_wait()? else {
            // No foreign observation follows this check before the pure move.
            let Some(shared) = self.shared.get() else {
                return Ok(false);
            };
            let mut queue = shared.queue.lock().expect("global executor queue lock");
            let mut task = slot.take().expect("one ready handoff");
            task.set_ready();
            shared.reserve_queue(&mut queue, 1);
            ExecutorShared::push_ready(&mut queue, task, ReadyEnqueueCause::Notify);
            shared.cv.notify_one();
            return Ok(true);
        };
        let key = DriverKey::new(task.task_key(), task.driver_id());
        let block_epoch = self
            .next_block_epoch
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        self.register_finish_observer(task, Arc::clone(&wait.observable))?;
        let terminal = if task.operator_terminal_signal_delivered() {
            None
        } else {
            task.blocked_terminal_snapshot()
                .filter(|(terminal, _)| !Arc::ptr_eq(terminal, &wait.observable))
        };
        if let Some((terminal, _)) = terminal.as_ref() {
            self.register_readiness_observer(task, Arc::clone(terminal));
        }
        let wake_now = {
            let mut blocked = self.blocked.lock().expect("event scheduler blocked lock");
            if self.shutdown.load(Ordering::Acquire) || blocked.contains_key(&key) {
                return Ok(false);
            }
            // Every preceding call only borrowed the original slot. The map
            // becomes its unique owner at this one pure move.
            let task = slot.take().expect("one blocked handoff");
            blocked.insert(
                key,
                BlockedDriver {
                    task,
                    observable: Some((Arc::downgrade(&wait.observable), wait.generation)),
                    terminal: terminal
                        .as_ref()
                        .map(|(terminal, generation)| (Arc::downgrade(terminal), *generation)),
                    block_epoch,
                },
            );
            let entry = blocked.get(&key).expect("blocked task was just inserted");
            entry.task.set_in_blocked(true);
            // A driver whose operators have not heard of an abort yet needs a
            // turn to deliver it. One that already did only waits for its
            // owners: another abort turn would change nothing.
            let wake_now = (entry.task.should_abort_immediately() || self.executor_closing())
                && !entry.task.operator_terminal_signal_delivered();
            self.install_earliest_deadline(
                key,
                entry,
                wait.recheck_at
                    .map(|at| DriverBlockDeadline::new(at, PENDING_FINISH_RECHECK_TOKEN)),
            );
            wake_now
        };
        if wake_now {
            self.enqueue(key);
        } else {
            // A finish published between the question and parking.
            self.enqueue_observable(
                key,
                &Arc::downgrade(&wait.observable),
                wait.observable.generation(),
            );
            // Both watches can fire before the task enters the blocked map.
            // Rechecking their generations closes both registration races.
            if let Some((terminal, _)) = terminal.as_ref() {
                self.enqueue_observable(key, &Arc::downgrade(terminal), terminal.generation());
            }
        }
        Ok(true)
    }

    fn park_blocked(
        self: &Arc<Self>,
        task: Box<DriverRunner>,
        reason: BlockedReason,
        observable: Arc<Observable>,
        generation: u64,
        deadline: Option<DriverBlockDeadline>,
    ) -> Result<(), Box<DriverRunner>> {
        #[cfg(novarocks_dev_controls)]
        let mut growth = matches!(reason, BlockedReason::Memory).then(|| {
            task.pending_growth()
                .into_iter()
                .map(|record| (record, 0))
                .collect::<Vec<_>>()
        });
        #[cfg(novarocks_dev_controls)]
        let test_observer = task.exchange_test_observer();
        #[cfg(novarocks_dev_controls)]
        let original_task = task
            .task_ctx()
            .runtime_state()
            .error_state()
            .task_identity();
        #[cfg(novarocks_dev_controls)]
        let emit_exchange_marker = test_observer
            .as_ref()
            .is_some_and(|observer| observer.is_active())
            && matches!(reason, BlockedReason::InputEmpty)
            && task.source_name().contains("EXCHANGE");
        #[cfg(novarocks_dev_controls)]
        let exchange_source_name = emit_exchange_marker.then(|| task.source_name().to_owned());
        #[cfg(novarocks_dev_controls)]
        let writer_diagnostic = task.writer_diagnostic();
        #[cfg(novarocks_dev_controls)]
        let mark_probe_dependency = task.mark_probe_dependency();
        let key = DriverKey::new(task.task_key(), task.driver_id());
        let block_epoch = self
            .next_block_epoch
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        self.register_readiness_observer(&task, Arc::clone(&observable));
        let terminal = task
            .blocked_terminal_snapshot()
            .filter(|(terminal, _)| !Arc::ptr_eq(terminal, &observable));
        if let Some((terminal, _)) = terminal.as_ref() {
            self.register_readiness_observer(&task, Arc::clone(terminal));
        }
        #[cfg(novarocks_dev_controls)]
        let parked_at;
        let aborted = {
            let mut blocked = self.blocked.lock().expect("event scheduler blocked lock");
            if self.shutdown.load(Ordering::Acquire) {
                return Err(task);
            }
            blocked.insert(
                key,
                BlockedDriver {
                    task,
                    observable: Some((Arc::downgrade(&observable), generation)),
                    terminal: terminal
                        .as_ref()
                        .map(|(terminal, generation)| (Arc::downgrade(terminal), *generation)),
                    block_epoch,
                },
            );
            let entry = blocked
                .get_mut(&key)
                .expect("blocked task was just inserted");
            if matches!(reason, BlockedReason::Memory) {
                entry.task.begin_memory_park();
            }
            entry.task.set_in_blocked(true);
            #[cfg(novarocks_dev_controls)]
            {
                parked_at = std::time::Instant::now();
                if let Some(records) = &mut growth {
                    for (trace, count) in records {
                        *count = trace.record_park();
                    }
                }
            }
            let aborted = entry.task.should_abort_immediately() || self.executor_closing();
            self.install_earliest_deadline(key, entry, deadline);
            aborted
        };

        #[cfg(novarocks_dev_controls)]
        if let Some(records) = growth {
            for (trace, count) in records {
                trace.park(key.driver_id, block_epoch, parked_at, count);
            }
        }
        #[cfg(novarocks_dev_controls)]
        if emit_exchange_marker && let Some(original_task) = original_task {
            crate::runtime::exchange::emit_exchange_snapshot_marker(
                test_observer.as_deref(),
                || {
                    format!(
                        "event=driver_park task={} attempt={} task_key={:?} driver_id={} reason={:?} frozen_generation={} current_generation={} block_epoch={} source_name={:?}",
                        original_task,
                        original_task.query_execution_id().attempt_id().get(),
                        key.task_key,
                        key.driver_id,
                        reason,
                        generation,
                        observable.generation(),
                        block_epoch,
                        exchange_source_name
                            .as_deref()
                            .expect("active Exchange observer"),
                    )
                },
            );
        }

        #[cfg(novarocks_dev_controls)]
        if let Some((scope, source, sink)) = writer_diagnostic {
            scope.emit("driver_park", || format!(
                "task_key={:?} driver_id={} source={source:?} sink={sink:?} reason={reason:?} mark_probe_dependency={mark_probe_dependency} frozen_generation={generation} current_generation={} block_epoch={block_epoch}",
                key.task_key, key.driver_id, observable.generation()
            ));
        }

        // Registration can race with a transition that already made the task
        // runnable. The generation comparison closes that window without
        // evaluating operator readiness on the scheduler thread.
        if aborted {
            self.enqueue(key);
        } else {
            let current_generation = observable.generation();
            self.enqueue_observable(key, &Arc::downgrade(&observable), current_generation);
            if let Some((terminal, _)) = terminal.as_ref() {
                self.enqueue_observable(key, &Arc::downgrade(terminal), terminal.generation());
            }
        }
        Ok(())
    }

    fn park_blocked_with_dependency(
        self: &Arc<Self>,
        task: Box<DriverRunner>,
        dep: DependencyHandle,
    ) -> Result<(), Box<DriverRunner>> {
        let key = DriverKey::new(task.task_key(), task.driver_id());
        let block_epoch = self
            .next_block_epoch
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        let terminal = task.blocked_terminal_snapshot();
        if let Some((terminal, _)) = terminal.as_ref() {
            self.register_readiness_observer(&task, Arc::clone(terminal));
        }
        let aborted = {
            let mut blocked = self.blocked.lock().expect("event scheduler blocked lock");
            if self.shutdown.load(Ordering::Acquire) {
                return Err(task);
            }
            blocked.insert(
                key,
                BlockedDriver {
                    task,
                    observable: None,
                    terminal: terminal
                        .as_ref()
                        .map(|(terminal, generation)| (Arc::downgrade(terminal), *generation)),
                    block_epoch,
                },
            );
            let entry = blocked.get(&key).expect("blocked task was just inserted");
            entry.task.set_in_blocked(true);
            self.install_earliest_deadline(key, entry, None);
            entry.task.should_abort_immediately() || self.executor_closing()
        };
        let scheduler = Arc::downgrade(self);
        let dep_name = dep.name().to_string();
        let dep_id = dep.id();
        dep.add_waiter(Arc::new(move || {
            if dep_name.starts_with("nljoin_build:") {
                debug!(
                    "Dependency waiter fired: dep_id={} name={} task_key={:?} driver_id={}",
                    dep_id, dep_name, key.task_key, key.driver_id
                );
            }
            if let Some(scheduler) = scheduler.upgrade() {
                scheduler.enqueue(key);
            }
        }));
        if aborted {
            self.enqueue(key);
        } else if let Some((terminal, _)) = terminal.as_ref() {
            self.enqueue_observable(key, &Arc::downgrade(terminal), terminal.generation());
        }
        Ok(())
    }

    /// Watches a driver's finish observable while it waits in `PendingFinish`.
    /// Registration is once per driver and observable identity.
    fn register_finish_observer(
        self: &Arc<Self>,
        task: &DriverRunner,
        observable: Arc<Observable>,
    ) -> Result<(), crate::runtime::observable::ObservableCapacityError> {
        if !task.try_mark_finish_observer_registered(&observable) {
            return Ok(());
        }
        let observer = Arc::new(PipelineObserver::new(
            Arc::downgrade(self),
            Arc::downgrade(&observable),
            DriverKey::new(task.task_key(), task.driver_id()),
            task.driver_id(),
            task.task_key(),
        ));
        self.try_add_observer(observable, observer, ObserverKind::Finish)
    }

    /// Data and stop events can share one driver-owned endpoint. Register
    /// once per endpoint even when the reported blocked reason changes.
    fn register_readiness_observer(
        self: &Arc<Self>,
        task: &DriverRunner,
        observable: Arc<Observable>,
    ) {
        if !task.try_mark_readiness_observer_registered(&observable) {
            return;
        }
        let observer = Arc::new(PipelineObserver::new(
            Arc::downgrade(self),
            Arc::downgrade(&observable),
            DriverKey::new(task.task_key(), task.driver_id()),
            task.driver_id(),
            task.task_key(),
        ));
        self.add_observer(observable, observer, ObserverKind::Readiness);
    }

    fn add_observer(
        &self,
        observable: Arc<Observable>,
        observer: Arc<PipelineObserver>,
        kind: ObserverKind,
    ) {
        self.try_add_observer(observable, observer, kind)
            .expect("observable registration capacity");
    }
    fn try_add_observer(
        &self,
        observable: Arc<Observable>,
        observer: Arc<PipelineObserver>,
        kind: ObserverKind,
    ) -> Result<(), crate::runtime::observable::ObservableCapacityError> {
        let callback: Arc<dyn Fn() + Send + Sync + 'static> = match kind {
            ObserverKind::Readiness => {
                let observer = Arc::clone(&observer);
                Arc::new(move || observer.readiness_trigger())
            }
            ObserverKind::Finish => {
                let observer = Arc::clone(&observer);
                Arc::new(move || observer.finish_trigger())
            }
        };
        observable.try_add_observer(callback)
    }

    fn notify_dispatcher(&self) {
        if let Some(registration) = self.dispatcher.get()
            && let Some(dispatcher) = registration.state.upgrade()
        {
            dispatcher.notify_scheduler(registration.id, registration.scheduler.clone());
        }
    }

    fn deadline_snapshot(&self) -> (u64, Option<Instant>) {
        let state = self
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        let generation = self.deadline_generation.load(Ordering::Acquire);
        (
            generation,
            state.earliest_deadline().map(|(_, deadline)| deadline.at),
        )
    }

    fn dispatch_one(self: &Arc<Self>) -> bool {
        #[cfg(test)]
        self.dispatch_invocations.fetch_add(1, Ordering::Relaxed);
        if self.shutdown.load(Ordering::Acquire) {
            return false;
        }
        let wake = {
            let mut queue = self
                .reschedule_queue
                .lock()
                .expect("event scheduler queue lock");
            queue.pop_wake(Instant::now())
        };
        match wake {
            // Keep `pending` set until `try_schedule_key` removes the blocked
            // task. A callback in this gap is coalesced into the wake-up being
            // delivered.
            Some(SchedulerWake::Key(key)) => self.try_schedule_key(key),
            Some(SchedulerWake::Deadline(key, block_epoch, operator_token)) => {
                self.enqueue_due_deadline(key, block_epoch, operator_token)
            }
            None => return false,
        }
        true
    }

    fn enqueue_due_deadline(&self, key: DriverKey, block_epoch: u64, operator_token: u64) {
        let blocked = self.blocked.lock().expect("event scheduler blocked lock");
        let Some(entry) = blocked.get(&key) else {
            observe_stale_dispatch(StaleDispatchEvent::Deadline);
            return;
        };
        if entry.block_epoch != block_epoch {
            observe_stale_dispatch(StaleDispatchEvent::Deadline);
            return;
        }
        let mut state = self
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        let Some(deadline) = state.deadlines.get(&key).copied() else {
            observe_stale_dispatch(StaleDispatchEvent::Deadline);
            return;
        };
        if deadline.block_epoch != block_epoch
            || deadline.operator_token != operator_token
            || deadline.at > Instant::now()
        {
            observe_stale_dispatch(StaleDispatchEvent::Deadline);
            return;
        }
        state.remove_deadline(key);
        self.deadline_generation.fetch_add(1, Ordering::AcqRel);
        let origin = WakeOrigin {
            at: deadline.at,
            transition: DispatchTransition::DeadlineToEnqueue,
        };
        if state.enqueue_from(key, origin) {
            drop(state);
            self.notify_dispatcher();
        }
    }

    fn try_schedule_key(self: &Arc<Self>, key: DriverKey) {
        #[cfg(novarocks_dev_controls)]
        let mut exchange_marker = None;
        #[cfg(novarocks_dev_controls)]
        let mut writer_marker = None;
        let task = {
            let mut blocked = self.blocked.lock().expect("event scheduler blocked lock");
            let entry = blocked.remove(&key);
            #[cfg(novarocks_dev_controls)]
            if let Some(entry) = entry.as_ref()
                && let Some(scope) = entry.task.writer_diagnostic()
            {
                let generations = entry
                    .observable
                    .as_ref()
                    .and_then(|(observable, generation)| {
                        observable
                            .upgrade()
                            .map(|observable| (*generation, observable.generation()))
                    });
                writer_marker = Some((scope, generations, entry.block_epoch));
            }
            #[cfg(novarocks_dev_controls)]
            if let Some(entry) = entry.as_ref()
                && entry.task.source_name().contains("EXCHANGE")
                && let Some(observer) = entry
                    .task
                    .exchange_test_observer()
                    .filter(|observer| observer.is_active())
            {
                let (blocked_generation, current_generation) = entry
                    .observable
                    .as_ref()
                    .and_then(|(observable, blocked_generation)| {
                        observable
                            .upgrade()
                            .map(|observable| (*blocked_generation, observable.generation()))
                    })
                    .unwrap_or((0, 0));
                exchange_marker = Some((
                    entry
                        .task
                        .task_ctx()
                        .runtime_state()
                        .error_state()
                        .task_identity(),
                    observer,
                    blocked_generation,
                    current_generation,
                    entry.block_epoch,
                ));
            }
            let mut state = self
                .reschedule_queue
                .lock()
                .expect("event scheduler queue lock");
            let origin = state.pending.remove(&key);
            if state.remove_deadline(key).is_some() {
                self.deadline_generation.fetch_add(1, Ordering::AcqRel);
            }
            entry.map(|entry| (entry.task, origin))
        };
        #[cfg(novarocks_dev_controls)]
        if let Some((
            Some(original_task),
            observer,
            blocked_generation,
            current_generation,
            block_epoch,
        )) = exchange_marker
        {
            crate::runtime::exchange::emit_exchange_snapshot_marker(
                Some(observer.as_ref()),
                || {
                    format!(
                        "event=driver_wake task={} attempt={} task_key={:?} driver_id={} blocked_generation={} current_generation={} block_epoch={}",
                        original_task,
                        original_task.query_execution_id().attempt_id().get(),
                        key.task_key,
                        key.driver_id,
                        blocked_generation,
                        current_generation,
                        block_epoch,
                    )
                },
            );
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(((scope, source, sink), generations, epoch)) = writer_marker {
            scope.emit("driver_wake", || format!(
                "task_key={:?} driver_id={} source={source:?} sink={sink:?} generations={generations:?} block_epoch={epoch}",
                key.task_key, key.driver_id
            ));
        }
        let Some((mut task, origin)) = task else {
            return;
        };
        task.set_ready();
        task.set_in_blocked(false);
        let cause = if origin
            .is_some_and(|wake| wake.transition == DispatchTransition::DeadlineToEnqueue)
        {
            ReadyEnqueueCause::DeadlineRecheck
        } else {
            ReadyEnqueueCause::Notify
        };
        self.enqueue_ready(task, cause);
        if let Some(origin) = origin {
            observe_dispatch(origin.transition, origin.at.elapsed());
        }
    }

    fn enqueue_ready(&self, task: Box<DriverRunner>, cause: ReadyEnqueueCause) {
        let Some(shared) = self.shared.get() else {
            debug!("EventScheduler enqueue_ready: executor not attached");
            return;
        };
        let mut queue = shared.queue.lock().expect("global executor queue lock");
        shared.reserve_queue(&mut queue, 1);
        ExecutorShared::push_ready(&mut queue, task, cause);
        shared.cv.notify_one();
    }
}

enum ObserverKind {
    Readiness,
    Finish,
}

#[cfg(test)]
mod tests;
