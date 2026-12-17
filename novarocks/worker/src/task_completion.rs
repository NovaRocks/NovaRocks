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

//! Process-wide completion ownership for tasks.
//!
//! Pipeline workers publish only an immutable stopped fact. One fixed async
//! owner consumes those facts and performs the task's ordered completion work,
//! so a running task does not retain a dedicated supervising OS thread.

use std::collections::HashMap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use novarocks_execution::runtime::task::LocalTaskTerminalFact;
use novarocks_execution_types::task_execution::identity::TaskIdentity;
use tokio::runtime::Handle;
use tokio::sync::{Notify, mpsc};

const COMPLETION_STATE_LOCK: &str = "task completion supervisor state lock";
const COMPLETION_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Refusal at the exact-slot admission owner, before any task can start.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompletionReservationError {
    ShuttingDown,
    Unavailable(novarocks_execution_types::failure::BoundedDetail),
    Duplicate(TaskIdentity),
    StatusIdentity {
        reserved: TaskIdentity,
        reporter: TaskIdentity,
    },
}
impl fmt::Display for CompletionReservationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ShuttingDown => f.write_str("task completion owner is shutting down"),
            Self::Unavailable(detail) => {
                write!(f, "task completion owner is unavailable: {detail}")
            }
            Self::Duplicate(identity) => write!(f, "task {identity} already has a completion slot"),
            Self::StatusIdentity { reserved, reporter } => write!(
                f,
                "completion slot for {reserved} cannot publish status for {reporter}"
            ),
        }
    }
}
impl std::error::Error for CompletionReservationError {}
impl novarocks_execution_types::failure::FailureProjection for CompletionReservationError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        match self {
            Self::ShuttingDown => FailureFact::stop_observation(R::CompletionShuttingDown.reason()),
            Self::Unavailable(_) => {
                FailureFact::new(FailureClass::Unexpected, R::CompletionUnavailable.reason())
            }
            Self::Duplicate(_) => {
                FailureFact::new(FailureClass::Invariant, R::CompletionDuplicate.reason())
            }
            Self::StatusIdentity { .. } => FailureFact::new(
                FailureClass::Invariant,
                R::CompletionStatusIdentity.reason(),
            ),
        }
    }
}

/// Called at most once, borrowing the slot's fact and its captured owners.
/// The slot retains the action until its separately supervised destruction.
pub type TaskCompletionAction = Box<dyn FnMut(&LocalTaskTerminalFact) + Send + 'static>;
/// One terminal callback receives its original observation authority once.
pub type TaskTerminalCallback =
    Box<dyn FnMut(&LocalTaskTerminalFact, crate::TaskTerminalPermit) + Send + 'static>;
/// The Task's original terminal callback and its preissued observation role.
/// Refusal returns this same object; attachment alone invokes no callback.
pub struct TaskTerminalAction {
    body: TaskTerminalCallback,
    observation: Option<crate::TaskTerminalPermit>,
    original: crate::control_runtime::causal_input::CausalInputCustody,
    memory_observation: Option<novarocks_memory::LaneShards>,
    memory_sampler: Option<crate::TaskMemorySampler>,
}
impl TaskTerminalAction {
    pub fn new(observation: crate::TaskTerminalPermit, body: TaskTerminalCallback) -> Self {
        let original = observation.custody();
        Self {
            body,
            observation: Some(observation),
            original,
            memory_observation: None,
            memory_sampler: None,
        }
    }
    pub fn with_memory_observation(mut self, owner: Option<&novarocks_memory::LaneShards>) -> Self {
        self.memory_observation = owner.cloned();
        self
    }

    pub fn with_memory_sampler(mut self, sampler: Option<crate::TaskMemorySampler>) -> Self {
        self.memory_sampler = sampler;
        self
    }

    fn identity(&self) -> TaskIdentity {
        self.observation
            .as_ref()
            .expect("original terminal observation")
            .identity()
    }
    pub(crate) fn bind(&mut self) {
        self.observation
            .as_mut()
            .expect("original terminal observation")
            .bind();
    }
    pub(crate) fn invoke(&mut self, fact: &LocalTaskTerminalFact) -> bool {
        let observation = self
            .observation
            .take()
            .expect("one actual terminal invocation");
        (self.body)(fact, observation);
        self.original.actual_exit_ready().unwrap_or(false)
    }
    pub(crate) fn withdraw_uninvoked(&mut self) -> bool {
        self.observation
            .take()
            .expect("never-invoked original terminal observation")
            .withdraw_uninvoked();
        self.original.actual_exit_ready().unwrap_or(false)
    }
}
enum CompletionAction {
    Standalone(TaskCompletionAction),
    Terminal(TaskTerminalAction),
}
impl CompletionAction {
    fn identity(&self) -> Option<TaskIdentity> {
        match self {
            Self::Standalone(_) => None,
            Self::Terminal(action) => Some(action.identity()),
        }
    }
    fn bind(&mut self) {
        if let Self::Terminal(action) = self {
            action.bind();
        }
    }

    fn invoke(&mut self, fact: &LocalTaskTerminalFact) -> bool {
        match self {
            Self::Standalone(action) => {
                action(fact);
                true
            }
            Self::Terminal(action) => action.invoke(fact),
        }
    }
    fn withdraw_uninvoked(&mut self) -> bool {
        match self {
            Self::Standalone(_) => true,
            Self::Terminal(action) => action.withdraw_uninvoked(),
        }
    }
}
type PanicPayload = Box<dyn std::any::Any + Send + 'static>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CompletionPhase {
    Waiting,
    Queued,
    Running,
    Unresolved,
}

struct CompletionWork {
    action: Option<CompletionAction>,
    fact: Option<LocalTaskTerminalFact>,
    reporter: Option<crate::TaskStatusReporter>,
    // The original independently admitted sender outlives this work's own
    // reporter capture. It is never obtained from a callback-time factory.
    exit: Option<crate::task_lifecycle::CompletionExitNotice>,
    // At most one secondary payload per foreign invocation/destruction phase.
    // These are work custody, never accepted Task causes or wire diagnostics.
    unresolved_payloads: [Option<PanicPayload>; 6],
}

impl CompletionWork {
    fn dispose_panic(&mut self, payload: PanicPayload) {
        if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            let entry = self
                .unresolved_payloads
                .iter_mut()
                .find(|entry| entry.is_none())
                .expect("one unresolved payload per completion phase");
            *entry = Some(secondary);
        }
    }

    fn run_original_holders(&mut self, withdrawn: bool) -> bool {
        let mut failed = false;
        if !withdrawn {
            let Self { action, fact, .. } = self;
            let result = catch_unwind(AssertUnwindSafe(|| {
                action
                    .as_mut()
                    .expect("one completion action")
                    .invoke(fact.as_ref().expect("a committed completion has its fact"))
            }));
            match result {
                Ok(true) => {}
                Ok(false) => failed = true,
                Err(payload) => {
                    failed = true;
                    self.dispose_panic(payload);
                }
            }
        }
        if withdrawn {
            // No callback was invoked. Revoke only its original observation
            // permission; action/fact/reporter destruction remains separate.
            let result = catch_unwind(AssertUnwindSafe(|| {
                self.action
                    .as_mut()
                    .is_none_or(CompletionAction::withdraw_uninvoked)
            }));
            match result {
                Ok(true) => {}
                Ok(false) => failed = true,
                Err(payload) => {
                    failed = true;
                    self.dispose_panic(payload);
                }
            }
        }
        // Each holder is taken exactly once. A failed destructor is never retried.
        if let Some(action) = self.action.take()
            && let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(action)))
        {
            failed = true;
            self.dispose_panic(payload);
        }
        if let Some(fact) = self.fact.take()
            && let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(fact)))
        {
            failed = true;
            self.dispose_panic(payload);
        }
        if let Some(reporter) = self.reporter.take()
            && let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(reporter)))
        {
            failed = true;
            self.dispose_panic(payload);
        }
        failed
    }

    fn run(&mut self, withdrawn: bool) -> bool {
        let memory = match self.action.as_ref() {
            Some(CompletionAction::Terminal(action)) => action.memory_observation.clone(),
            _ => None,
        };
        let mut failed = match memory {
            Some(owner) => owner.run(|| self.run_original_holders(withdrawn)),
            None => self.run_original_holders(withdrawn),
        };
        if let Some(exit) = self.exit.take() {
            // No action, fact or reporter holder from this original work can
            // remain on the success path. A failed phase publishes no stopped
            // fact; the prepaid sender retains its unknown responsibility.
            let result = catch_unwind(AssertUnwindSafe(|| {
                if failed {
                    exit.unresolved();
                } else if withdrawn {
                    exit.withdrawn();
                } else {
                    exit.completed();
                }
            }));
            if let Err(payload) = result {
                failed = true;
                self.dispose_panic(payload);
            }
        }
        !failed
    }
}

/// A dispatch refusal can predate the action or occur after enqueueing it.
/// Notify through the original weak address without taking its exit sender.
struct CompletionTicket {
    health:
        Option<std::sync::Weak<novarocks_execution::runtime::execution_health::ExecutionHealth>>,
}
impl CompletionTicket {
    fn unresolved(&self, identity: TaskIdentity) {
        use novarocks_execution::runtime::execution_health::ExecutionExitOrigin;
        use novarocks_execution_types::failure::{FailureClass, FailureFact};
        if let Some(health) = self.health.as_ref().and_then(std::sync::Weak::upgrade) {
            health.report_unresolved(
                ExecutionExitOrigin::Task {
                    identity,
                    phase: novarocks_execution_types::TaskFailurePhase::Execution,
                },
                FailureFact::new(
                    FailureClass::Unexpected,
                    crate::failure_reason::WorkerFailureReason::CompletionWorkUnresolved.reason(),
                ),
            );
        }
    }
}

struct CompletionSlot {
    ticket: Arc<CompletionTicket>,
    expected_fragment: novarocks_cluster_types::UniqueId,
    work: Arc<Mutex<CompletionWork>>,
    creation_committed: bool,
    fact_received: bool,
    withdrawn: bool,
    phase: CompletionPhase,
    dispatch_panic: Option<std::mem::ManuallyDrop<PanicPayload>>,
}

struct CompletionState {
    accepting: bool,
    slots: HashMap<TaskIdentity, CompletionSlot>,
    failure: Option<String>,
    // Explicit custody if the runtime dies before it can drain. This
    // process owner releases its pin only after every accepted holder exits.
    // Timeout leaves unresolved slots in the original custody.
    custody: Option<Arc<CompletionShared>>,
    owner_panic: Option<std::mem::ManuallyDrop<PanicPayload>>,
}

struct CompletionShared {
    state: Mutex<CompletionState>,
    ready: mpsc::UnboundedSender<TaskIdentity>,
    changed: Notify,
}

impl CompletionShared {
    fn sample_live_memory(&self) {
        let samples = self
            .state
            .lock()
            .expect(COMPLETION_STATE_LOCK)
            .slots
            .values()
            .filter(|slot| slot.phase == CompletionPhase::Waiting && slot.creation_committed)
            .filter_map(|slot| {
                let work = slot.work.try_lock().ok()?;
                match work.action.as_ref()? {
                    CompletionAction::Terminal(action) => action.memory_sampler.clone(),
                    CompletionAction::Standalone(_) => None,
                }
            })
            .collect::<Vec<_>>();
        for sample in samples {
            sample.sample();
        }
    }

    fn fail_locked(state: &mut CompletionState, detail: impl Into<String>) {
        if state.failure.is_none() {
            state.failure = Some(detail.into());
        }
    }

    fn publish(
        &self,
        identity: TaskIdentity,
        ticket: &Arc<CompletionTicket>,
        fact: LocalTaskTerminalFact,
    ) {
        let mut state = self.state.lock().expect(COMPLETION_STATE_LOCK);
        let Some(slot) = state.slots.get_mut(&identity) else {
            return;
        };
        if !Arc::ptr_eq(&slot.ticket, ticket) {
            return;
        }
        if slot.fact_received || slot.withdrawn || slot.phase != CompletionPhase::Waiting {
            return;
        }
        if fact.query_id() != identity.query_execution_id().query_id()
            || fact.task_key() != slot.expected_fragment
        {
            slot.phase = CompletionPhase::Unresolved;
            drop(state);
            ticket.unresolved(identity);
            tracing::warn!(%identity, "Completion received a stopped fact for another fragment");
            self.changed.notify_waiters();
            return;
        }
        // Only Waiting can install a first fact. No job can hold this work
        // lock yet, and duplicate/reentrant publication never takes it.
        assert_eq!(slot.phase, CompletionPhase::Waiting);
        {
            let mut work = slot.work.lock().expect(COMPLETION_STATE_LOCK);
            if let Some(reporter) = &work.reporter {
                reporter.begin_cleanup();
            }
            work.fact = Some(fact);
        }
        slot.fact_received = true;
        if slot.creation_committed {
            self.enqueue_locked(&mut state, identity);
        }
    }

    fn commit_creation(&self, identity: TaskIdentity, ticket: &Arc<CompletionTicket>) {
        let mut state = self.state.lock().expect(COMPLETION_STATE_LOCK);
        let Some(slot) = state.slots.get_mut(&identity) else {
            drop(state);
            ticket.unresolved(identity);
            tracing::warn!(%identity, "Creation committed without its original completion slot");
            self.changed.notify_waiters();
            return;
        };
        if !Arc::ptr_eq(&slot.ticket, ticket) {
            return;
        }
        if slot.creation_committed {
            return;
        }
        assert!(!slot.withdrawn, "a withdrawn creation cannot commit");
        slot.creation_committed = true;
        if slot.fact_received {
            self.enqueue_locked(&mut state, identity);
        }
    }

    fn withdraw_creation(&self, identity: TaskIdentity, ticket: &Arc<CompletionTicket>) {
        let mut state = self.state.lock().expect(COMPLETION_STATE_LOCK);
        let Some(slot) = state.slots.get_mut(&identity) else {
            return;
        };
        if !Arc::ptr_eq(&slot.ticket, ticket) {
            return;
        }
        if slot.creation_committed || slot.withdrawn || slot.phase != CompletionPhase::Waiting {
            return;
        }
        if let Some(reporter) = &slot.work.lock().expect(COMPLETION_STATE_LOCK).reporter {
            reporter.begin_cleanup();
        }
        slot.withdrawn = true;
        self.enqueue_locked(&mut state, identity);
    }

    fn enqueue_locked(&self, state: &mut CompletionState, identity: TaskIdentity) {
        let slot = state
            .slots
            .get_mut(&identity)
            .expect("original Task completion slot");
        assert_eq!(
            slot.phase,
            CompletionPhase::Waiting,
            "each Task completion enters the queue once"
        );
        slot.phase = CompletionPhase::Queued;
        if let Err(error) = self.ready.send(identity) {
            slot.phase = CompletionPhase::Unresolved;
            Self::fail_locked(
                state,
                format!("task {identity} completion ready queue closed: {error}"),
            );
            self.changed.notify_waiters();
        }
    }

    fn start_ready(&self, identity: TaskIdentity) -> (Arc<Mutex<CompletionWork>>, bool) {
        let mut state = self.state.lock().expect(COMPLETION_STATE_LOCK);
        let Some(slot) = state
            .slots
            .get_mut(&identity)
            .filter(|s| s.phase == CompletionPhase::Queued)
        else {
            drop(state);
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "task_completion",
                "Ready queue lost its unique queued slot",
            );
        };
        slot.phase = CompletionPhase::Running;
        (Arc::clone(&slot.work), slot.withdrawn)
    }

    fn finish(&self, identity: TaskIdentity, exited: bool) {
        let (removed, custody, failed) = {
            let mut state = self.state.lock().expect(COMPLETION_STATE_LOCK);
            if exited {
                let removed = state.slots.remove(&identity);
                let custody = state
                    .slots
                    .is_empty()
                    .then(|| state.custody.take())
                    .flatten();
                (removed, custody, None)
            } else {
                let ticket = state.slots.get_mut(&identity).map(|slot| {
                    slot.phase = CompletionPhase::Unresolved;
                    slot.ticket.clone()
                });
                (None, None, ticket)
            }
        };
        // Exited work has no remaining foreign holders. Even metadata removal
        // and custody release occur outside the supervisor state lock.
        drop(removed);
        drop(custody);
        if let Some(ticket) = failed {
            ticket.unresolved(identity);
            tracing::warn!(%identity, "Completion work did not establish its exit");
        }
        self.changed.notify_waiters();
    }

    fn owner_exited(&self) {
        let mut state = self.state.lock().expect(COMPLETION_STATE_LOCK);
        if state.accepting
            || state
                .slots
                .values()
                .any(|slot| slot.phase != CompletionPhase::Unresolved)
        {
            Self::fail_locked(
                &mut state,
                "task completion runtime exited before its accepted work drained",
            );
        }
        state.accepting = false;
        self.changed.notify_waiters();
    }
}

/// A publisher carries identity and no ownership of completion work.
#[derive(Clone)]
pub struct TaskCompletionSignal {
    ticket: Arc<CompletionTicket>,
    identity: TaskIdentity,
    shared: std::sync::Weak<CompletionShared>,
}
impl TaskCompletionSignal {
    pub fn publish(&self, fact: LocalTaskTerminalFact) {
        if let Some(shared) = self.shared.upgrade() {
            shared.publish(self.identity, &self.ticket, fact);
        }
    }
}

/// Creation owns this reservation until commit or explicit rollback disposal.
/// It cannot be cloned; dropping an uncommitted creation invokes no action and
/// fabricates no stopped fact.
pub struct TaskCompletionReservation {
    ticket: Arc<CompletionTicket>,
    identity: TaskIdentity,
    shared: Arc<CompletionShared>,
    committed: std::sync::atomic::AtomicBool,
}
impl TaskCompletionReservation {
    /// The task first reserves its exact original slot, then attaches the
    /// action's captures before creation can commit or a terminal fact arrive.
    /// Rejection returns the original callback without running its destructor.
    pub fn bind_action(
        &mut self,
        action: TaskTerminalAction,
    ) -> Result<(), (CompletionReservationError, TaskTerminalAction)> {
        match self.bind_original_action(CompletionAction::Terminal(action)) {
            Ok(()) => Ok(()),
            Err((error, CompletionAction::Terminal(action))) => Err((error, action)),
            Err((_error, CompletionAction::Standalone(_))) => {
                unreachable!("the original action variant is preserved")
            }
        }
    }
    fn bind_original_action(
        &mut self,
        mut action: CompletionAction,
    ) -> Result<(), (CompletionReservationError, CompletionAction)> {
        if let Some(actual) = action.identity()
            && actual != self.identity
        {
            return Err((
                CompletionReservationError::StatusIdentity {
                    reserved: self.identity,
                    reporter: actual,
                },
                action,
            ));
        }
        let mut state = self.shared.state.lock().expect(COMPLETION_STATE_LOCK);
        let Some(slot) = state.slots.get_mut(&self.identity) else {
            return Err((
                CompletionReservationError::Unavailable(
                    novarocks_execution_types::failure::BoundedDetail::truncating(
                        "original completion slot retired before action binding",
                    ),
                ),
                action,
            ));
        };
        if slot.withdrawn {
            return Err((CompletionReservationError::ShuttingDown, action));
        }
        if !Arc::ptr_eq(&slot.ticket, &self.ticket)
            || slot.creation_committed
            || slot.fact_received
            || slot.phase != CompletionPhase::Waiting
        {
            return Err((CompletionReservationError::Duplicate(self.identity), action));
        }
        let mut work = slot.work.lock().expect(COMPLETION_STATE_LOCK);
        if work.action.is_some() {
            return Err((CompletionReservationError::Duplicate(self.identity), action));
        }
        if let Some(exit) = work.exit.as_mut() {
            exit.bind();
        }
        action.bind();
        work.action = Some(action);
        Ok(())
    }
    pub fn signal(&self) -> TaskCompletionSignal {
        TaskCompletionSignal {
            ticket: Arc::clone(&self.ticket),
            identity: self.identity,
            shared: Arc::downgrade(&self.shared),
        }
    }
    pub fn publish(&self, fact: LocalTaskTerminalFact) {
        self.signal().publish(fact);
    }
    pub fn commit_creation(&self) -> TaskCompletionSignal {
        self.shared.commit_creation(self.identity, &self.ticket);
        self.committed
            .store(true, std::sync::atomic::Ordering::Release);
        self.signal()
    }
}
impl Drop for TaskCompletionReservation {
    fn drop(&mut self) {
        if !self.committed.load(std::sync::atomic::Ordering::Acquire) {
            self.shared.withdraw_creation(self.identity, &self.ticket);
        }
    }
}

struct CompletionOwnerExit(Arc<CompletionShared>);
impl Drop for CompletionOwnerExit {
    fn drop(&mut self) {
        self.0.owner_exited();
    }
}

/// The exact failed slot admission returns these original artifacts to its
/// caller. No action has attached, and no unused authority is replaced.
pub struct TaskCompletionSlotRefusal {
    error: CompletionReservationError,
    reporter: Option<crate::TaskStatusReporter>,
    exit: Option<crate::task_lifecycle::CompletionExitNotice>,
    standalone_action: Option<TaskCompletionAction>,
}
impl std::fmt::Debug for TaskCompletionSlotRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskCompletionSlotRefusal")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
impl TaskCompletionSlotRefusal {
    pub fn into_task_parts(
        self,
    ) -> (
        CompletionReservationError,
        crate::TaskStatusReporter,
        crate::task_lifecycle::CompletionExitNotice,
    ) {
        (
            self.error,
            self.reporter.expect("Task slot received its reporter"),
            self.exit
                .expect("Task slot received its original exit notice"),
        )
    }
}

/// One async owner, with at most one existing-runtime blocking job per exact
/// slot. Running, destruction and unresolved work retain that original slot.
pub struct TaskCompletionSupervisor {
    runtime: Handle,
    shared: Arc<CompletionShared>,
    join: Mutex<Option<tokio::task::JoinHandle<()>>>,
}
impl fmt::Debug for TaskCompletionSupervisor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.state.lock().expect(COMPLETION_STATE_LOCK);
        formatter
            .debug_struct("TaskCompletionSupervisor")
            .field("slots", &state.slots.len())
            .field("failed", &state.failure.is_some())
            .finish()
    }
}
impl TaskCompletionSupervisor {
    #[expect(
        clippy::disallowed_methods,
        reason = "The completion service runs original admitted completion obligations and joins its supervisor; see ADR-0218."
    )]
    pub fn start(runtime: Handle) -> Arc<Self> {
        let (ready, mut receiver) = mpsc::unbounded_channel();
        let shared = Arc::new(CompletionShared {
            state: Mutex::new(CompletionState {
                accepting: true,
                slots: HashMap::new(),
                failure: None,
                custody: None,
                owner_panic: None,
            }),
            ready,
            changed: Notify::new(),
        });
        let owner_shared = Arc::clone(&shared);
        let work_runtime = runtime.clone();
        let join = runtime.spawn(async move {
            let _exit = CompletionOwnerExit(Arc::clone(&owner_shared));
            let mut jobs = FuturesUnordered::<
                futures::future::BoxFuture<'static, (TaskIdentity, Result<bool, tokio::task::JoinError>)>,
            >::new();
            let mut metrics = tokio::time::interval(crate::METRIC_PUBLISH_MIN_INTERVAL);
            metrics.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                let changed = owner_shared.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let state = owner_shared.state.lock().expect(COMPLETION_STATE_LOCK);
                    if !state.accepting && state.slots.values().all(|slot| slot.phase == CompletionPhase::Unresolved) {
                        return;
                    }
                }
                tokio::select! {
                    _ = metrics.tick() => owner_shared.sample_live_memory(),
                    Some((identity, result)) = jobs.next(), if !jobs.is_empty() => {
                        match result {
                            Ok(exited) => owner_shared.finish(identity, exited),
                            Err(error) => {
                                if error.is_panic() {
                                    let payload = std::mem::ManuallyDrop::new(error.into_panic());
                                    let mut state = owner_shared.state.lock().expect(COMPLETION_STATE_LOCK);
                                    state.slots.get_mut(&identity).expect("a failed join retains its exact slot").dispatch_panic = Some(payload);
                                }
                                owner_shared.finish(identity, false);
                            }
                        }
                    }
                    ready = receiver.recv() => {
                        let Some(identity) = ready else { return; };
                        let (work, withdrawn) = owner_shared.start_ready(identity);
                        // The job never owns the sole foreign holder. A runtime
                        // refusal/cancellation leaves it in the charged slot.
                        let spawned = catch_unwind(AssertUnwindSafe(|| {
                            work_runtime.spawn_blocking(move || work.lock().expect(COMPLETION_STATE_LOCK).run(withdrawn))
                        }));
                        match spawned {
                            Ok(job) => jobs.push(async move { (identity, job.await) }.boxed()),
                            Err(payload) => {
                                // Spawn can panic after enqueueing the job. No
                                // JoinHandle proves its exit; retain the opaque
                                // dispatch payload in this exact unresolved slot.
                                let payload = std::mem::ManuallyDrop::new(payload);
                                let mut state = owner_shared.state.lock().expect(COMPLETION_STATE_LOCK);
                                let slot = state.slots.get_mut(&identity).expect("a dispatch retains its exact slot");
                                slot.dispatch_panic = Some(payload);
                                drop(state);
                                owner_shared.finish(identity, false);
                            }
                        }
                    }
                    _ = &mut changed => {}
                }
            }
        });
        Arc::new(Self {
            runtime,
            shared,
            join: Mutex::new(Some(join)),
        })
    }

    /// A bounded standalone completion with no Task lifecycle publication.
    /// Task execution uses reserve_task_slot with its original notice.
    pub fn reserve(
        &self,
        identity: TaskIdentity,
        expected_fragment: novarocks_cluster_types::UniqueId,
        action: TaskCompletionAction,
    ) -> Result<TaskCompletionReservation, CompletionReservationError> {
        match self.reserve_empty(identity, expected_fragment, None, None, Some(action)) {
            Ok(reservation) => Ok(reservation),
            Err(refusal) => {
                // The rejected caller still owns this original action. The
                // admission lock has already exited before its real Drop.
                drop(refusal.standalone_action);
                Err(refusal.error)
            }
        }
    }

    /// Reserve before constructing the terminal action. A normal refusal
    /// returns both original metadata holders and the unused exit authority;
    /// no foreign action captures exist yet and no callback is silently lost.
    #[expect(
        clippy::result_large_err,
        reason = "Refusal returns the exact original finite holders without allocating another unadmitted custody carrier."
    )]
    pub fn reserve_task_slot(
        &self,
        identity: TaskIdentity,
        expected_fragment: novarocks_cluster_types::UniqueId,
        reporter: crate::TaskStatusReporter,
        exit: crate::task_lifecycle::CompletionExitNotice,
    ) -> Result<TaskCompletionReservation, TaskCompletionSlotRefusal> {
        self.reserve_empty(
            identity,
            expected_fragment,
            Some(reporter),
            Some(exit),
            None,
        )
    }
    #[expect(
        clippy::result_large_err,
        reason = "Refusal returns the exact original finite holders without allocating another unadmitted custody carrier."
    )]
    fn reserve_empty(
        &self,
        identity: TaskIdentity,
        expected_fragment: novarocks_cluster_types::UniqueId,
        reporter: Option<crate::TaskStatusReporter>,
        exit: Option<crate::task_lifecycle::CompletionExitNotice>,
        standalone_action: Option<TaskCompletionAction>,
    ) -> Result<TaskCompletionReservation, TaskCompletionSlotRefusal> {
        macro_rules! rejected {
            ($error:expr) => {
                TaskCompletionSlotRefusal {
                    error: $error,
                    reporter,
                    exit,
                    standalone_action,
                }
            };
        }
        if let Some(reporter) = reporter.as_ref()
            && reporter.identity() != identity
        {
            let actual = reporter.identity();
            return Err(rejected!(CompletionReservationError::StatusIdentity {
                reserved: identity,
                reporter: actual
            }));
        }
        if let Some(exit) = exit.as_ref()
            && exit.identity() != identity
        {
            let actual = exit.identity();
            return Err(rejected!(CompletionReservationError::StatusIdentity {
                reserved: identity,
                reporter: actual
            }));
        }
        let mut state = self.shared.state.lock().expect(COMPLETION_STATE_LOCK);
        if state.accepting && self.shared.ready.is_closed() {
            CompletionShared::fail_locked(
                &mut state,
                "task completion runtime is no longer available",
            );
            state.accepting = false;
        }
        if let Some(detail) = &state.failure {
            return Err(rejected!(CompletionReservationError::Unavailable(
                novarocks_execution_types::failure::BoundedDetail::truncating(detail),
            )));
        }
        if !state.accepting {
            return Err(rejected!(CompletionReservationError::ShuttingDown));
        }
        if state.slots.contains_key(&identity) {
            return Err(rejected!(CompletionReservationError::Duplicate(identity)));
        }
        let ticket = Arc::new(CompletionTicket {
            health: reporter
                .as_ref()
                .map(crate::TaskStatusReporter::exit_health),
        });
        state.slots.insert(
            identity,
            CompletionSlot {
                ticket: Arc::clone(&ticket),
                expected_fragment,
                work: Arc::new(Mutex::new(CompletionWork {
                    action: standalone_action.map(CompletionAction::Standalone),
                    fact: None,
                    reporter,
                    exit,
                    unresolved_payloads: std::array::from_fn(|_| None),
                })),
                creation_committed: false,
                fact_received: false,
                withdrawn: false,
                phase: CompletionPhase::Waiting,
                dispatch_panic: None,
            },
        );
        if state.custody.is_none() {
            state.custody = Some(Arc::clone(&self.shared));
        }
        Ok(TaskCompletionReservation {
            ticket,
            identity,
            shared: Arc::clone(&self.shared),
            committed: std::sync::atomic::AtomicBool::new(false),
        })
    }

    pub fn poll_failure(&self) -> Option<String> {
        let mut state = self.shared.state.lock().expect(COMPLETION_STATE_LOCK);
        if state.accepting && self.shared.ready.is_closed() {
            CompletionShared::fail_locked(
                &mut state,
                "Task completion ready channel closed before drain",
            );
            state.accepting = false;
        }
        state.failure.clone()
    }

    pub fn shutdown(&self) -> Result<(), String> {
        if Handle::try_current().is_ok_and(|handle| {
            handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread
        }) {
            return Err(
                "task completion shutdown must be awaited inside a current-thread runtime"
                    .to_string(),
            );
        }
        self.block_on(self.shutdown_async())
    }

    pub async fn shutdown_async(&self) -> Result<(), String> {
        if let Some(detail) = self.poll_failure() {
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "task_completion",
                &detail,
            );
        }
        self.shared
            .state
            .lock()
            .expect(COMPLETION_STATE_LOCK)
            .accepting = false;
        self.shared.changed.notify_waiters();
        let shared = Arc::clone(&self.shared);
        let result = async move {
            tokio::time::timeout(COMPLETION_SHUTDOWN_TIMEOUT, async {
                loop {
                    let changed = shared.changed.notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    {
                        let state = shared.state.lock().expect(COMPLETION_STATE_LOCK);
                        // An earlier failure never skips an accepted sibling.
                        if state
                            .slots
                            .values()
                            .all(|slot| slot.phase == CompletionPhase::Unresolved)
                        {
                            return Ok(());
                        }
                    }
                    changed.await;
                }
            })
            .await
            .map_err(|_| {
                "task completion owner did not drain its exact slots within 5000 ms".to_string()
            })?
        }
        .await;
        // A timeout is an observation, not permission to cancel accepted work.
        if result.is_ok()
            || self
                .shared
                .state
                .lock()
                .expect(COMPLETION_STATE_LOCK)
                .slots
                .values()
                .all(|slot| slot.phase == CompletionPhase::Unresolved)
        {
            let join = self.join.lock().expect(COMPLETION_STATE_LOCK).take();
            if let Some(join) = join
                && let Err(error) = join.await
            {
                if error.is_panic() {
                    let payload = std::mem::ManuallyDrop::new(error.into_panic());
                    let mut state = self.shared.state.lock().expect(COMPLETION_STATE_LOCK);
                    state.owner_panic = Some(payload);
                    if state.custody.is_none() {
                        state.custody = Some(Arc::clone(&self.shared));
                    }
                    CompletionShared::fail_locked(
                        &mut state,
                        "task completion owner panicked before a trustworthy drain",
                    );
                }
                if let Some(detail) = self.poll_failure() {
                    novarocks_process_stop::stop(
                        novarocks_process_stop::Category::SharedCorruption,
                        "task_completion",
                        &detail,
                    );
                }
                return Err("task completion owner stopped unexpectedly".to_string());
            }
        }
        if let Some(detail) = self.poll_failure() {
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "task_completion",
                &detail,
            );
        }
        result
    }

    fn block_on<F>(&self, future: F) -> F::Output
    where
        F: std::future::Future + Send,
        F::Output: Send,
    {
        if Handle::try_current().is_ok() {
            tokio::task::block_in_place(|| self.runtime.block_on(future))
        } else {
            self.runtime.block_on(future)
        }
    }
}
impl Drop for TaskCompletionSupervisor {
    fn drop(&mut self) {
        self.shared
            .state
            .lock()
            .expect(COMPLETION_STATE_LOCK)
            .accepting = false;
        self.shared.changed.notify_waiters();
        // Dropping JoinHandle detaches the existing owner. Never abort work or
        // implicitly destroy its holders because application shutdown timed out.
    }
}

#[cfg(test)]
mod admitted_exit_tests {
    use super::*;
    use crate::task_lifecycle::{CompletionExitCapability, CompletionExitNotice};
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::task::{
        ExecutionFailure, LocalTaskExecutionError, LocalTaskExecutionErrorKind, LocalTaskOutcome,
    };
    use novarocks_execution_types::failure::{
        FailureClass, FailureFact, FailureProjection, FailureReason, domain,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn identity() -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(107001, 107002), AttemptId::new(1).unwrap())
                .unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }
    struct Capture {
        mask: Arc<AtomicUsize>,
        bit: usize,
    }
    impl std::fmt::Debug for Capture {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original completion fact capture")
        }
    }
    impl std::fmt::Display for Capture {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("original completion fact capture")
        }
    }
    impl std::error::Error for Capture {}
    impl FailureProjection for Capture {
        fn failure_fact(&self) -> FailureFact {
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(60002).unwrap()),
            )
        }
    }
    impl Drop for Capture {
        fn drop(&mut self) {
            self.mask.fetch_or(self.bit, Ordering::AcqRel);
        }
    }
    struct Exit {
        mask: Arc<AtomicUsize>,
        outcome: Arc<AtomicUsize>,
        expected_mask: usize,
    }
    impl Exit {
        fn observe(&self, outcome: usize) {
            assert_eq!(
                self.mask.load(Ordering::Acquire),
                self.expected_mask,
                "exit handoff follows each actual original capture destructor"
            );
            assert_eq!(
                self.outcome.swap(outcome, Ordering::AcqRel),
                0,
                "one original finite authority is consumed once"
            );
        }
    }
    impl CompletionExitCapability for Exit {
        fn exited(self: Box<Self>) {
            self.observe(1);
        }
        fn withdrawn(self: Box<Self>) {
            self.observe(2);
        }
        fn revoke_unused(self: Box<Self>) {
            self.observe(3);
        }
        fn unresolved(self: Box<Self>) {
            self.observe(4);
        }
    }
    fn notice(
        mask: &Arc<AtomicUsize>,
        outcome: &Arc<AtomicUsize>,
        expected_mask: usize,
    ) -> CompletionExitNotice {
        CompletionExitNotice::from_admitted_capability(
            identity(),
            Box::new(Exit {
                mask: mask.clone(),
                outcome: outcome.clone(),
                expected_mask,
            }),
        )
    }
    fn work(
        panic_body: bool,
        mask: &Arc<AtomicUsize>,
        outcome: &Arc<AtomicUsize>,
    ) -> CompletionWork {
        let capture = Capture {
            mask: mask.clone(),
            bit: 1,
        };
        let failure = ExecutionFailure::from_domain(Capture {
            mask: mask.clone(),
            bit: 2,
        });
        let mut exit = notice(mask, outcome, 3);
        exit.bind();
        CompletionWork {
            action: Some(CompletionAction::Standalone(Box::new(move |_| {
                let _ = &capture;
                assert!(!panic_body, "original completion action panic");
            }))),
            fact: Some(LocalTaskTerminalFact::new(
                QueryId::new(107001, 107002),
                UniqueId::new(107003, 107004),
                LocalTaskOutcome::Failed(LocalTaskExecutionError::from_failure(
                    LocalTaskExecutionErrorKind::Pipeline,
                    failure,
                )),
                None,
            )),
            reporter: None,
            exit: Some(exit),
            unresolved_payloads: std::array::from_fn(|_| None),
        }
    }
    #[test]
    fn independent_exit_follows_actual_action_and_original_fact_destruction() {
        let mask = Arc::new(AtomicUsize::new(0));
        let outcome = Arc::new(AtomicUsize::new(0));
        let mut work = work(false, &mask, &outcome);
        assert!(work.run(false));
        assert_eq!(mask.load(Ordering::Acquire), 3);
        assert_eq!(outcome.load(Ordering::Acquire), 1);
        assert!(work.action.is_none() && work.fact.is_none() && work.exit.is_none());
    }
    #[test]
    fn a_live_original_action_destructor_blocks_its_independent_exit_notice() {
        struct GatedAction {
            inner: Option<TaskCompletionAction>,
            entered: std::sync::mpsc::Sender<()>,
            release: std::sync::mpsc::Receiver<()>,
        }
        impl GatedAction {
            fn run(&mut self, fact: &LocalTaskTerminalFact) {
                self.inner.as_mut().unwrap()(fact);
            }
        }
        impl Drop for GatedAction {
            fn drop(&mut self) {
                self.entered.send(()).unwrap();
                self.release.recv().unwrap();
                drop(self.inner.take());
            }
        }
        let mask = Arc::new(AtomicUsize::new(0));
        let outcome = Arc::new(AtomicUsize::new(0));
        let mut work = work(false, &mask, &outcome);
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut action = GatedAction {
            inner: work.action.take().map(|action| match action {
                CompletionAction::Standalone(action) => action,
                _ => panic!("this fixture owns its original standalone completion action"),
            }),
            entered: entered_tx,
            release: release_rx,
        };
        work.action = Some(CompletionAction::Standalone(Box::new(move |fact| {
            action.run(fact)
        })));
        let join = std::thread::spawn(move || work.run(false));
        let entered = entered_rx.recv_timeout(Duration::from_secs(5));
        let before_exit = outcome.load(Ordering::Acquire);
        let before_drop = mask.load(Ordering::Acquire);
        release_tx.send(()).unwrap();
        let joined = join.join().unwrap();
        assert!(entered.is_ok());
        assert_eq!(
            before_exit, 0,
            "a live action destructor cannot publish CompletionExited"
        );
        assert_eq!(
            before_drop, 0,
            "both the action capture and original fact are still live"
        );
        assert!(joined);
        assert_eq!(mask.load(Ordering::Acquire), 3);
        assert_eq!(outcome.load(Ordering::Acquire), 1);
    }
    #[test]
    fn a_panicked_original_action_never_emits_the_positive_completion_exit() {
        let mask = Arc::new(AtomicUsize::new(0));
        let outcome = Arc::new(AtomicUsize::new(0));
        let mut work = work(true, &mask, &outcome);
        assert!(!work.run(false));
        assert_eq!(mask.load(Ordering::Acquire), 3);
        assert_eq!(outcome.load(Ordering::Acquire), 4);
    }
    #[test]
    fn withdrawn_action_disposes_its_captures_without_running_or_claiming_runtime_exit() {
        let mask = Arc::new(AtomicUsize::new(0));
        let outcome = Arc::new(AtomicUsize::new(0));
        let mut work = work(true, &mask, &outcome);
        assert!(work.run(true));
        assert_eq!(mask.load(Ordering::Acquire), 3);
        assert_eq!(outcome.load(Ordering::Acquire), 2);
    }
    #[test]
    fn withdrawal_before_action_binding_returns_the_original_undropped_callback() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_time()
            .build()
            .unwrap();
        let supervisor = TaskCompletionSupervisor::start(runtime.handle().clone());
        let mask = Arc::new(AtomicUsize::new(0));
        let outcome = Arc::new(AtomicUsize::new(0));
        let exit = notice(&mask, &outcome, 0);
        let mut reservation = supervisor
            .reserve_empty(
                exit.identity(),
                UniqueId::new(107003, 107004),
                None,
                Some(exit),
                None,
            )
            .unwrap();
        supervisor
            .shared
            .withdraw_creation(reservation.identity, &reservation.ticket);
        supervisor.shutdown().unwrap();
        assert_eq!(
            outcome.load(Ordering::Acquire),
            3,
            "the never-bound original role can be revoked"
        );
        let capture = Capture {
            mask: mask.clone(),
            bit: 1,
        };
        let action: TaskCompletionAction = Box::new(move |_| {
            let _ = &capture;
            panic!("the rejected action cannot run");
        });
        let (refusal, action) =
            match reservation.bind_original_action(CompletionAction::Standalone(action)) {
                Ok(()) => panic!("a drained slot cannot bind an action"),
                Err(refusal) => refusal,
            };
        assert!(matches!(
            refusal,
            CompletionReservationError::Unavailable(_)
        ));
        assert_eq!(
            mask.load(Ordering::Acquire),
            0,
            "rejection transfers the original callback without running its destructor"
        );
        drop(action);
        assert_eq!(mask.load(Ordering::Acquire), 1);
        assert_eq!(
            outcome.load(Ordering::Acquire),
            3,
            "an unattached action cannot invent runtime exit"
        );
    }
    #[test]
    fn an_unattached_original_exit_role_is_revoked_without_a_stopped_fact() {
        let mask = Arc::new(AtomicUsize::new(0));
        let outcome = Arc::new(AtomicUsize::new(0));
        drop(notice(&mask, &outcome, 0));
        assert_eq!(outcome.load(Ordering::Acquire), 3);
    }
}

#[cfg(test)]
mod tests;
