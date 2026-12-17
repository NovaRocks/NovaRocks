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
//! A process-owned finite CPU pool. Jobs own no pool Arc; registrations hold
//! only Weak<Core>. Commit pins the real work until all once cleanup phases
//! and the final work reference actually exit. Pool storage belongs to the
//! worker service. Each Root funds the metadata retained by its own owners.
use std::alloc::Layout;
use std::cell::Cell;
use std::collections::VecDeque;
use std::mem::ManuallyDrop;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::task::Waker;
use std::thread::{self, JoinHandle};

use novarocks_execution::runtime::execution_health::{ExecutionExitOrigin, ExecutionHealth};
#[cfg(test)]
use novarocks_execution::runtime::task::io::{ResultWriteAdmission, ResultWriteCredit};
use novarocks_execution_types::failure::FailureProjection;
use novarocks_memory::LaneShards;
#[cfg(test)]
use novarocks_worker::result_buffer::ResultRetainedBudget;

const MIN_STACK: usize = 1024 * 1024;
const STACK_ALIGNMENT: usize = 64 * 1024;
thread_local! {
    static CURRENT_POOL: Cell<usize> = const { Cell::new(0) };
}

// Domain cleanup is a closed, immutable plan, supplied before installing work.
// No getter is called under a pool lock and execution never grows fault storage.
type PanicPayload = Box<dyn std::any::Any + Send + 'static>;
#[derive(Clone, Copy)]
pub(crate) struct RootCleanupPlan(&'static [u16]);
impl RootCleanupPlan {
    pub(crate) const fn new(phases: &'static [u16]) -> Self {
        Self(phases)
    }
}
/// A read-only receipt for this invocation's original cleanup prefix. The
/// pool issues it from completed callbacks, never from emptied owner fields
/// or the overall job failure bit. Independent later phases may ignore it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RootCleanupPredecessors {
    all_exited: bool,
}
impl RootCleanupPredecessors {
    pub(crate) const fn all_exited(self) -> bool {
        self.all_exited
    }
}
// Design: ADR-0339 (docs/adr/ADR-0339-query-failure-isolation-and-bounded-waits.md)
pub(crate) trait RootProducerJob: Send + Sync {
    /// The admitted work's observation travels with the job across pool threads.
    #[cfg(not(test))]
    fn memory_observation(&self) -> &LaneShards;
    #[cfg(test)]
    fn memory_observation(&self) -> &LaneShards {
        test_job_observation()
    }
    /// Bounded CPU work. Foreign input and error owners leave through
    /// retire_turn while this same slot remains exclusively running.
    fn turn(&self) -> RootProducerTurn;
    #[cfg(not(test))]
    fn retire_turn(&self) -> RootCleanupProgress;
    #[cfg(test)]
    fn retire_turn(&self) -> RootCleanupProgress {
        unreachable!("only jobs with a turn tail can request retirement")
    }
    fn cancel(&self);
    /// Start this original phase once. A bounded action may return Exited
    /// directly. A potentially blocking action transfers its one completion
    /// to an independent executor and returns Pending. Completion may race
    /// the return. Never poll by restarting the phase. Unresolved means that
    /// physical proof was lost, so retain its grants and run only independent
    /// remaining steps. None of these receipts proves whole job/issuer exit.
    fn cleanup_step(
        &self,
        phase: u16,
        predecessors: RootCleanupPredecessors,
        completion: RootCleanupCompletion,
    ) -> RootCleanupProgress;
}

#[cfg(test)]
fn test_activity() -> novarocks_worker::WorkerLocalActivity {
    novarocks_worker::WorkerLocalActivity::with_clock(
        novarocks_execution::runtime::termination::Termination::worker(
            novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
        ),
        Arc::new(novarocks_worker::ProcessMonotonicClock::new()),
    )
}

#[cfg(test)]
pub(crate) fn test_job_observation() -> &'static LaneShards {
    static TEST: std::sync::OnceLock<LaneShards> = std::sync::OnceLock::new();
    TEST.get_or_init(|| {
        crate::worker_test_support::test_local_memory().create_service_observation()
    })
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootCleanupProgress {
    /// The original completion owns the only remaining result.
    Pending,
    /// This one supplied cleanup obligation actually exited.
    Exited,
    /// This obligation has unknown exit; later independent phases still run.
    /// The original job, slot, and pool storage remain in fault custody.
    Unresolved,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootProducerTurn {
    RetireThenYield,
    RetireThenComplete,
    Yielded,
    Blocked,
    Idle,
    Complete,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootProducerExitStatus {
    Pending,
    NoJobInstalled,
    Exited,
    Unresolved,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootExitOwner {
    Preparation,
    Runtime,
}
impl RootExitOwner {
    fn index(self) -> usize {
        match self {
            Self::Preparation => 0,
            Self::Runtime => 1,
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootExitWatchError {
    DifferentWaker,
    MetadataUnavailable,
}
// Exactly two named owners, not a per-driver queue: the unique Root sink
// factory shares one Runtime metadata Waker across all <=64 root drivers.
const EXIT_ROLES: usize = 2;
const META_FAULTS: usize = EXIT_ROLES * 3; // clone, wake, holder destruction

enum RootExitMetadata {
    Root {
        task: novarocks_execution_types::TaskIdentity,
        _reservation: Arc<novarocks_worker::root_result_channel::RootMetadataReservation>,
    },
    #[cfg(test)]
    Test { _credit: ResultWriteCredit },
}
struct ExitState {
    status: RootProducerExitStatus,
    wakers: [Option<Waker>; EXIT_ROLES],
    metadata_failed: bool,
    faults: [Option<ManuallyDrop<PanicPayload>>; META_FAULTS],
}
struct ExitCell {
    state: Mutex<ExitState>,
    core: Weak<Core>,
    health: Arc<ExecutionHealth>,
    ticket: Ticket,
    // The original Root metadata grant follows the actual observation tail.
    _metadata: RootExitMetadata,
}
#[derive(Clone)]
pub(crate) struct RootProducerExitObservation(Arc<ExitCell>);
impl RootProducerExitObservation {
    pub(crate) fn status(&self) -> RootProducerExitStatus {
        self.0
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .status
    }
    /// Only the private Preparation and Runtime metadata Wake implementations
    /// may register: no Task/runtime/input authority or arbitrary domain Fn.
    /// Same-role polling is serial and cannot replace an existing factory.
    pub(crate) fn poll(
        &self,
        role: RootExitOwner,
        waker: &Waker,
    ) -> Result<RootProducerExitStatus, RootExitWatchError> {
        let index = role.index();
        {
            let state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.status != RootProducerExitStatus::Pending {
                return Ok(state.status);
            }
            if state.metadata_failed {
                return Err(RootExitWatchError::MetadataUnavailable);
            }
            if let Some(old) = &state.wakers[index] {
                if old.will_wake(waker) {
                    return Ok(state.status);
                }
                drop(state);
                self.metadata_fault(index * 3, None);
                return Err(RootExitWatchError::DifferentWaker);
            }
        }
        let cloned = match catch_unwind(AssertUnwindSafe(|| waker.clone())) {
            Ok(cloned) => cloned,
            Err(payload) => {
                self.metadata_fault(index * 3, Some(payload));
                return Err(RootExitWatchError::MetadataUnavailable);
            }
        };
        let unused = {
            let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.status == RootProducerExitStatus::Pending
                && !state.metadata_failed
                && state.wakers[index].is_none()
            {
                state.wakers[index] = Some(cloned);
                None
            } else {
                Some(cloned)
            }
        };
        if let Some(unused) = unused {
            self.drop_waker(index, unused);
        }
        Ok(self.status())
    }
    pub(crate) fn clear_preparation(&self) {
        let waker = self
            .0
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .wakers[0]
            .take();
        if let Some(waker) = waker {
            self.drop_waker(0, waker);
        }
    }
    fn origin(&self) -> Option<ExecutionExitOrigin> {
        match &self.0._metadata {
            RootExitMetadata::Root { task, .. } => Some(ExecutionExitOrigin::Task {
                identity: *task,
                phase: novarocks_execution_types::TaskFailurePhase::Execution,
            }),
            #[cfg(test)]
            RootExitMetadata::Test { .. } => None,
        }
    }
    fn report(&self, kind: RootProducerPoolFailure) {
        if let Some(origin) = self.origin() {
            self.0.health.report_unresolved(origin, kind.failure_fact());
        }
    }
    fn metadata_fault(&self, cell: usize, payload: Option<PanicPayload>) {
        {
            let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
            state.metadata_failed = true;
        }
        if let Some(core) = self.0.core.upgrade() {
            let mut state = core.state.lock().expect("root producer pool lock");
            if let Some(slot) = state.slots.get_mut(self.0.ticket.index).filter(|slot| {
                slot.generation == self.0.ticket.generation && slot.phase != Phase::Free
            }) {
                slot.metadata_failed = true;
                if let Some(work) = &slot.local_work {
                    work.unresolved();
                }
            }
            core.changed.notify_all();
        }
        // An observation may outlive slot reuse or even the pool. Only the
        // original Task may be notified, independently of published exit.
        self.report(RootProducerPoolFailure::Metadata);
        if let Some(payload) = payload
            && let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload)))
        {
            let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
            let entry = &mut state.faults[cell];
            // A failed role is disabled; each role's same-phase operation
            // has only one caller before disablement under its contract.
            assert!(
                entry.is_none(),
                "one secondary metadata fault per role phase"
            );
            *entry = Some(ManuallyDrop::new(secondary));
        }
    }
    fn drop_waker(&self, role: usize, waker: Waker) {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(waker))) {
            self.metadata_fault(role * 3 + 2, Some(payload));
        }
    }
    fn publish(&self, status: RootProducerExitStatus) {
        let wakers = {
            let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
            assert_eq!(
                state.status,
                RootProducerExitStatus::Pending,
                "one terminal exit publication"
            );
            state.status = status;
            std::mem::replace(&mut state.wakers, std::array::from_fn(|_| None))
        };
        // The sticky physical proof already exists. These qualified metadata
        // effects cannot undo it or become a second Task conclusion owner.
        for (index, waker) in wakers.into_iter().enumerate() {
            if let Some(waker) = waker {
                if let Err(payload) = catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref())) {
                    self.metadata_fault(index * 3 + 1, Some(payload));
                }
                self.drop_waker(index, waker);
            }
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootProducerPoolFailure {
    Turn,
    Cancel,
    Cleanup,
    JobDrop,
    Metadata,
}
impl std::fmt::Display for RootProducerPoolFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Turn => "root producer turn panicked",
            Self::Cancel => "root producer cancellation panicked",
            Self::Cleanup => "root producer cleanup phase did not establish exit",
            Self::JobDrop => "root producer work destruction panicked",
            Self::Metadata => "root producer metadata observation failed",
        })
    }
}
impl std::error::Error for RootProducerPoolFailure {}
impl FailureProjection for RootProducerPoolFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::Turn => (FailureClass::Unexpected, 611),
            Self::Cancel => (FailureClass::Unexpected, 612),
            Self::Cleanup => (FailureClass::Unexpected, 613),
            Self::JobDrop => (FailureClass::Unexpected, 614),
            // Only qualified private metadata Wakes enter this owner. A
            // different factory or an unwinding operation violates that
            // closed metadata contract; no text inspection classifies it.
            Self::Metadata => (FailureClass::Invariant, 615),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
#[derive(Clone, Copy)]
struct Ticket {
    index: usize,
    generation: u64,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Phase {
    #[default]
    Free,
    Reserved,
    Installed,
    Running,
    Cleanup,
    Disposing,
    Unresolved,
}
#[derive(Default)]
struct Slot {
    generation: u64,
    phase: Phase,
    job: Option<Arc<dyn RootProducerJob>>,
    exit: Option<RootProducerExitObservation>,
    plan: &'static [u16],
    faults: Vec<Option<ManuallyDrop<PanicPayload>>>,
    queued: bool,
    running: bool,
    woken: bool,
    cleaning: bool,
    activated: bool,
    next_cleanup: usize,
    cleanup_result: Option<RootCleanupProgress>,
    local_work: Option<novarocks_worker::WorkerLocalWork>,
    // The ordinal stays fixed until its result has been consumed. Only a
    // normal Exited callback advances this prefix; an unknown gap stays open.
    cleanup_exited_through: usize,
    cancel_requested: bool,
    cancel_called: bool,
    execution_failed: bool,
    metadata_failed: bool,
    late_metadata_panic: Option<ManuallyDrop<PanicPayload>>,
}
struct State {
    slots: Vec<Slot>,
    ready: VecDeque<Ticket>,
    // Only vacant positions whose generation can advance belong here.
    free: Vec<usize>,
    stopping: bool,
    _retained_handles: Vec<JoinHandle<()>>,
    custody: Option<Arc<Core>>,
}
struct Core {
    activity: novarocks_worker::WorkerLocalActivity,
    blocking: tokio::runtime::Handle,
    service: LaneShards,
    state: Mutex<State>,
    changed: Condvar,
    health: Arc<ExecutionHealth>,
}
pub struct RootProducerPool {
    core: Arc<Core>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    #[cfg(test)]
    fixture_budget: Arc<ResultRetainedBudget>,
}
pub(crate) struct RootProducerReservation {
    core: Weak<Core>,
    ticket: Ticket,
    exit: RootProducerExitObservation,
    armed: bool,
}
pub(crate) struct RootProducerRegistration {
    core: Weak<Core>,
    ticket: Ticket,
    exit: RootProducerExitObservation,
}
#[derive(Clone)]
pub(crate) struct RootProducerWake {
    core: Weak<Core>,
    ticket: Ticket,
    _exit: RootProducerExitObservation,
}
pub(crate) struct RootProducerCommitRefusal {
    pub cause: RootProducerControlFailure,
    pub work: Arc<dyn RootProducerJob>,
}
#[derive(Debug)]
pub(crate) enum RootProducerReserveFailure {
    Control(RootProducerControlFailure),
    Layout {
        steps: usize,
        source: std::alloc::LayoutError,
    },
    Allocation {
        requested_bytes: usize,
        source: std::collections::TryReserveError,
    },
    Capacity {
        required: usize,
        actual: usize,
    },
    DuplicatePhase(u16),
}
impl std::fmt::Display for RootProducerReserveFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Control(e) => e.fmt(f),
            Self::Layout { steps, source } => write!(
                f,
                "root cleanup plan with {steps} steps has an invalid backing layout: {source}"
            ),
            Self::Allocation {
                requested_bytes,
                source,
            } => write!(
                f,
                "root cleanup backing could not reserve {requested_bytes} bytes: {source}"
            ),
            Self::DuplicatePhase(id) => write!(f, "root cleanup plan repeats phase {id}"),
            Self::Capacity { required, actual } => write!(
                f,
                "root cleanup backing capacity {actual} differs from requested {required}"
            ),
        }
    }
}
impl std::error::Error for RootProducerReserveFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Control(e) => Some(e),
            Self::Layout { source, .. } => Some(source),
            Self::Allocation { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootProducerReserveFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        if let Self::Control(cause) = self {
            return cause.failure_fact();
        }
        let (class, code) = match self {
            Self::Layout { .. } => (FailureClass::Invariant, 607),
            Self::Allocation { .. } => (FailureClass::Resource, 608),
            Self::Capacity { .. } => (FailureClass::Invariant, 609),
            Self::DuplicatePhase(_) => (FailureClass::Invariant, 610),
            Self::Control(_) => unreachable!(),
        };
        let fact = FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        );
        match self {
            Self::Allocation {
                requested_bytes, ..
            } => fact.with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Process),
                dimension: ResourceDimension::Bytes,
                requested: u64::try_from(*requested_bytes).ok(),
                required_growth: u64::try_from(*requested_bytes).ok(),
                limit: None,
                live: None,
                committed: None,
            }),
            Self::Capacity { required, actual } => fact.with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Process),
                dimension: ResourceDimension::Items,
                requested: u64::try_from(*required).ok(),
                required_growth: u64::try_from(*required).ok(),
                limit: None,
                live: None,
                committed: u64::try_from(*actual).ok(),
            }),
            _ => fact,
        }
    }
}
/// Runtime pool control facts. Startup/CLI diagnostics have a separate
/// lifetime and do not grant Task recovery or rewrite an accepted conclusion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RootProducerControlFailure {
    Exited,
    Stopping,
    RegistrationExpired,
    JobExited,
    Positions { limit: usize },
}
impl std::fmt::Display for RootProducerControlFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Exited => "root producer pool has exited",
            Self::Stopping => "root producer pool is shut down",
            Self::RegistrationExpired => "root producer registration has expired",
            Self::JobExited => "root producer job has exited",
            Self::Positions { .. } => "root producer pool positions are exhausted",
        })
    }
}
impl std::error::Error for RootProducerControlFailure {}
impl novarocks_execution_types::failure::FailureProjection for RootProducerControlFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::Exited => (FailureClass::Control, 600),
            Self::Stopping => (FailureClass::Control, 601),
            Self::RegistrationExpired => (FailureClass::Control, 602),
            Self::JobExited => (FailureClass::Control, 603),
            Self::Positions { .. } => (FailureClass::Resource, 604),
        };
        let fact = FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        );
        if let Self::Positions { limit } = self {
            fact.with_resource(ResourceFacts {
                dimension: ResourceDimension::Positions,
                request_scope: Some(ResourceScope::Request),
                constraint_scope: Some(ResourceScope::Process),
                requested: Some(1),
                required_growth: None,
                limit: u64::try_from(*limit).ok(),
                live: None,
                committed: None,
            })
        } else {
            fact
        }
    }
}

fn array_bytes<T>(count: usize) -> Result<usize, String> {
    Layout::array::<T>(count)
        .map(|layout| layout.size())
        .map_err(|_| "root producer pool array layout overflow".into())
}

/// Exact requested Arc<Core> layout: repr(C) ArcInner has two AtomicUsize
/// counters followed by the aligned Core value. Weak handles keep this
/// allocation after the live Core fields and their heap backings have dropped.
pub(crate) fn weak_core_backing_bytes() -> usize {
    Layout::new::<[usize; 2]>()
        .extend(Layout::new::<Core>())
        .expect("fixed root producer Core Arc layout fits usize")
        .0
        .pad_to_align()
        .size()
}

fn validate_construction_layout(threads: usize, positions: usize) -> Result<(), String> {
    // Slots contain the per-position registration state. OS thread stacks
    // are mapped separately from these service-owned heap backings.
    let sizes = [
        array_bytes::<Slot>(positions)?,
        array_bytes::<Ticket>(positions)?,
        array_bytes::<usize>(positions)?,
        array_bytes::<JoinHandle<()>>(threads)?,
        array_bytes::<Option<ManuallyDrop<PanicPayload>>>(threads)?,
    ];
    sizes
        .into_iter()
        .try_fold(0usize, usize::checked_add)
        .ok_or("root producer pool layout overflow")?;
    Ok(())
}

/// Validated local CPU resources, independent of task transport capacity.
/// This does not advertise result transport or product support.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RootProducerLimits {
    threads: NonZeroUsize,
    positions: NonZeroUsize,
    stack_bytes: usize,
    aligned_stack_bytes: usize,
}
impl RootProducerLimits {
    pub fn try_new(threads: usize, positions: usize, stack_bytes: usize) -> Result<Self, String> {
        let threads = NonZeroUsize::new(threads).ok_or("root producer threads must be positive")?;
        let positions =
            NonZeroUsize::new(positions).ok_or("root producer positions must be positive")?;
        if stack_bytes < MIN_STACK {
            return Err("root producer stack must be at least 1 MiB".into());
        }
        // Cover the audited Darwin 16 KiB and Linux <=64 KiB page rounding.
        let aligned_stack_bytes = stack_bytes
            .checked_next_multiple_of(STACK_ALIGNMENT)
            .ok_or("root producer stack layout overflow")?;
        validate_construction_layout(threads.get(), positions.get())?;
        Ok(Self {
            threads,
            positions,
            stack_bytes,
            aligned_stack_bytes,
        })
    }
    pub fn threads(self) -> NonZeroUsize {
        self.threads
    }
    pub fn positions(self) -> NonZeroUsize {
        self.positions
    }
    pub fn stack_bytes(self) -> usize {
        self.stack_bytes
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "The original Root producer pool owns and joins its workers; see ADR-0218."
)]
fn spawn_worker(worker: Arc<Core>, stack_bytes: usize) -> std::io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .stack_size(stack_bytes)
        .spawn(move || {
            let result = catch_unwind(AssertUnwindSafe(|| {
                novarocks_memory::attribution::roles::enter_registered_thread_role("root_producer");
                run(worker);
            }));
            if let Err(payload) = result {
                std::mem::forget(payload);
                novarocks_process_stop::stop(
                    novarocks_process_stop::Category::SharedCorruption,
                    "root_producer_worker",
                    "Root worker panicked outside a job",
                );
            }
        })
}

impl RootProducerPool {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn thread_count(&self) -> usize {
        self.handles
            .lock()
            .expect("original Root producer handles")
            .len()
    }
    pub(crate) fn start(
        activity: novarocks_worker::WorkerLocalActivity,
        blocking: tokio::runtime::Handle,
        limits: RootProducerLimits,
        service: &LaneShards,
        health: Arc<ExecutionHealth>,
        #[cfg(test)] fixture_budget: Arc<ResultRetainedBudget>,
    ) -> Result<Arc<Self>, String> {
        service.run_service(|| {
            Self::start_with_spawn(
                activity,
                blocking,
                limits,
                service,
                health,
                #[cfg(test)]
                fixture_budget,
                spawn_worker,
            )
        })
    }

    #[cfg(test)]
    pub(crate) fn try_new(
        threads: NonZeroUsize,
        positions: NonZeroUsize,
        stack_bytes: usize,
        budget: Arc<ResultRetainedBudget>,
        health: Arc<ExecutionHealth>,
    ) -> Result<Arc<Self>, String> {
        let limits = RootProducerLimits::try_new(threads.get(), positions.get(), stack_bytes)?;
        Self::start_with_spawn(
            test_activity(),
            crate::worker_test_support::test_worker_data_runtime()
                .handle()
                .clone(),
            limits,
            test_job_observation(),
            health,
            budget,
            spawn_worker,
        )
    }

    fn start_with_spawn(
        activity: novarocks_worker::WorkerLocalActivity,
        blocking: tokio::runtime::Handle,
        limits: RootProducerLimits,
        service: &LaneShards,
        health: Arc<ExecutionHealth>,
        #[cfg(test)] fixture_budget: Arc<ResultRetainedBudget>,
        mut spawn: impl FnMut(Arc<Core>, usize) -> std::io::Result<JoinHandle<()>>,
    ) -> Result<Arc<Self>, String> {
        if !cfg!(all(
            target_pointer_width = "64",
            any(target_vendor = "apple", target_os = "linux")
        )) {
            return Err("root producer pool layout audit requires 64-bit Darwin or Linux".into());
        }
        let threads = limits.threads().get();
        let positions = limits.positions().get();
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(positions)
            .map_err(|_| "root producer slot allocation failed")?;
        slots.resize_with(positions, Slot::default);
        let mut ready = VecDeque::new();
        ready
            .try_reserve_exact(positions)
            .map_err(|_| "root producer queue allocation failed")?;
        let mut free = Vec::new();
        free.try_reserve_exact(positions)
            .map_err(|_| "root producer free index allocation failed")?;
        free.extend((0..positions).rev());
        let mut handles = Vec::new();
        handles
            .try_reserve_exact(threads)
            .map_err(|_| "root producer handle allocation failed")?;

        activity.bind_schedule_observation(service);
        let core = Arc::new(Core {
            activity,
            blocking,
            service: service.clone(),
            state: Mutex::new(State {
                slots,
                ready,
                free,
                stopping: false,
                _retained_handles: Vec::new(),
                custody: None,
            }),
            changed: Condvar::new(),
            health,
        });
        drop(core.state.lock().expect("root producer initial state lock"));
        core.changed.notify_all();
        let pool = Arc::new(Self {
            core,
            handles: Mutex::new(handles),
            #[cfg(test)]
            fixture_budget,
        });
        let mut handles = pool
            .handles
            .lock()
            .expect("root producer initial handles lock");
        for _ in 0..threads {
            // On a partial startup failure the guard drops first, then the
            // pool stops and joins the workers whose handles it already owns.
            let handle = spawn(Arc::clone(&pool.core), limits.aligned_stack_bytes)
                .map_err(|error| format!("root producer thread spawn failed: {error}"))?;
            handles.push(handle);
        }
        drop(handles);
        Ok(pool)
    }
}

pub(crate) fn root_exit_metadata_bytes(
    plan: RootCleanupPlan,
) -> Result<usize, std::alloc::LayoutError> {
    let count = plan
        .0
        .len()
        .checked_add(3)
        .ok_or_else(|| Layout::array::<u8>(usize::MAX).unwrap_err())?;
    let mut bytes = Layout::new::<[usize; 2]>()
        .extend(Layout::new::<ExitCell>())?
        .0
        .pad_to_align()
        .size();
    bytes = bytes
        .checked_add(Layout::array::<Option<ManuallyDrop<PanicPayload>>>(count)?.size())
        .ok_or_else(|| Layout::array::<u8>(usize::MAX).unwrap_err())?;
    #[cfg(target_vendor = "apple")]
    {
        bytes += Layout::new::<(isize, [u8; 56])>().size();
    }
    Ok(bytes)
}
impl RootProducerPool {
    pub(crate) fn reserve(
        &self,
        plan: RootCleanupPlan,
        task: novarocks_execution_types::TaskIdentity,
        metadata: Arc<novarocks_worker::root_result_channel::RootMetadataReservation>,
    ) -> Result<RootProducerReservation, RootProducerReserveFailure> {
        self.reserve_inner(
            plan,
            RootExitMetadata::Root {
                task,
                _reservation: metadata,
            },
        )
    }
    fn reserve_inner(
        &self,
        plan: RootCleanupPlan,
        metadata: RootExitMetadata,
    ) -> Result<RootProducerReservation, RootProducerReserveFailure> {
        {
            let state = self.core.state.lock().expect("root producer pool lock");
            if state.stopping {
                return Err(RootProducerReserveFailure::Control(
                    RootProducerControlFailure::Stopping,
                ));
            }
        }
        for (index, id) in plan.0.iter().enumerate() {
            if plan.0[..index].contains(id) {
                return Err(RootProducerReserveFailure::DuplicatePhase(*id));
            }
        }
        root_exit_metadata_bytes(plan).map_err(|source| RootProducerReserveFailure::Layout {
            steps: plan.0.len(),
            source,
        })?;
        let count = plan.0.len() + 3;
        let requested_bytes = Layout::array::<Option<ManuallyDrop<PanicPayload>>>(count)
            .map_err(|source| RootProducerReserveFailure::Layout {
                steps: plan.0.len(),
                source,
            })?
            .size();
        let mut faults = Vec::new();
        faults.try_reserve_exact(count).map_err(|source| {
            RootProducerReserveFailure::Allocation {
                requested_bytes,
                source,
            }
        })?;
        if faults.capacity() != count {
            return Err(RootProducerReserveFailure::Capacity {
                required: count,
                actual: faults.capacity(),
            });
        }
        faults.resize_with(count, || None);
        let mut state = self.core.state.lock().expect("root producer pool lock");
        if state.stopping {
            return Err(RootProducerReserveFailure::Control(
                RootProducerControlFailure::Stopping,
            ));
        }

        let Some(index) = state.free.pop() else {
            return Err(RootProducerReserveFailure::Control(
                RootProducerControlFailure::Positions {
                    limit: state.slots.len(),
                },
            ));
        };
        let slot = &mut state.slots[index];
        debug_assert_eq!(slot.phase, Phase::Free);
        debug_assert_ne!(slot.generation, u64::MAX);
        let generation = slot.generation + 1;
        let ticket = Ticket { index, generation };
        let exit = RootProducerExitObservation(Arc::new(ExitCell {
            state: Mutex::new(ExitState {
                status: RootProducerExitStatus::Pending,
                wakers: std::array::from_fn(|_| None),
                metadata_failed: false,
                faults: std::array::from_fn(|_| None),
            }),
            core: Arc::downgrade(&self.core),
            health: Arc::clone(&self.core.health),
            ticket,
            _metadata: metadata,
        }));
        let local_work = match exit.origin() {
            Some(ExecutionExitOrigin::Task { identity, .. }) => Some(
                self.core
                    .activity
                    .root_producer(identity, index, generation),
            ),
            _ => None,
        };
        *slot = Slot {
            generation,
            local_work,
            phase: Phase::Reserved,
            exit: Some(exit.clone()),
            plan: plan.0,
            faults,
            ..Slot::default()
        };
        Ok(RootProducerReservation {
            core: Arc::downgrade(&self.core),
            ticket,
            exit,
            armed: true,
        })
    }
    // Fixtures use the same charged reservation state machine. This is not
    // a production admission alternative and never installs a weak work.
    #[cfg(test)]
    pub(crate) fn reserve_for_test(
        &self,
        plan: RootCleanupPlan,
    ) -> Result<RootProducerReservation, RootProducerReserveFailure> {
        let budget = &self.fixture_budget;
        let bytes = root_exit_metadata_bytes(plan).map_err(|source| {
            RootProducerReserveFailure::Layout {
                steps: plan.0.len(),
                source,
            }
        })?;
        let ResultWriteAdmission::Granted(credit) = budget
            .try_reserve_process(bytes)
            .expect("fixture metadata reservation")
        else {
            panic!("fixture metadata must be actually funded");
        };
        self.reserve_inner(plan, RootExitMetadata::Test { _credit: credit })
    }
    pub(crate) fn termination(&self) -> &novarocks_execution::runtime::termination::Termination {
        self.core.activity.termination()
    }

    pub(crate) fn execution_health(&self) -> Arc<ExecutionHealth> {
        Arc::clone(&self.core.health)
    }
    pub fn shutdown(&self) -> Result<(), String> {
        if on_worker(&self.core) {
            return Err("root producer worker cannot join its own pool".into());
        }
        stop(&self.core);
        let mut handles = self.handles.lock().expect("root producer handles lock");
        for handle in handles.drain(..) {
            if let Err(payload) = handle.join() {
                std::mem::forget(payload);
                novarocks_process_stop::stop(
                    novarocks_process_stop::Category::SharedCorruption,
                    "root_producer_worker",
                    "Root worker join failed",
                );
            }
        }
        Ok(())
    }
}
fn on_worker(core: &Arc<Core>) -> bool {
    CURRENT_POOL.with(|p| p.get() == Arc::as_ptr(core) as usize)
}
impl Drop for RootProducerPool {
    fn drop(&mut self) {
        if on_worker(&self.core) {
            stop(&self.core);
        } else {
            let _ = self.shutdown();
        }
        let mut state = self.core.state.lock().expect("root producer pool lock");
        if state.slots.iter().any(|s| s.phase != Phase::Free) {
            state._retained_handles =
                std::mem::take(self.handles.get_mut().expect("root producer handles lock"));
            state.custody = Some(Arc::clone(&self.core));
        }
    }
}
impl RootProducerReservation {
    pub(crate) fn wake_handle(&self) -> RootProducerWake {
        RootProducerWake {
            core: self.core.clone(),
            ticket: self.ticket,
            _exit: self.exit.clone(),
        }
    }
    pub(crate) fn exit_observation(&self) -> RootProducerExitObservation {
        self.exit.clone()
    }
    pub(crate) fn commit(
        mut self,
        work: Arc<dyn RootProducerJob>,
    ) -> Result<RootProducerRegistration, RootProducerCommitRefusal> {
        let Some(core) = self.core.upgrade() else {
            return Err(RootProducerCommitRefusal {
                cause: RootProducerControlFailure::Exited,
                work,
            });
        };
        let cause =
            {
                let mut state = core.state.lock().expect("root producer pool lock");
                if state.stopping {
                    Some(RootProducerControlFailure::Stopping)
                } else if let Some(slot) = state.slots.get_mut(self.ticket.index).filter(|s| {
                    s.generation == self.ticket.generation && s.phase == Phase::Reserved
                }) {
                    slot.job = Some(work.clone());
                    slot.phase = Phase::Installed;
                    if slot.cancel_requested {
                        slot.queued = true;
                        state.ready.push_back(self.ticket);
                    }
                    None
                } else {
                    Some(RootProducerControlFailure::RegistrationExpired)
                }
            };
        if let Some(cause) = cause {
            return Err(RootProducerCommitRefusal { cause, work });
        }
        // This local reference is never the last one: the original slot now
        // strongly owns the installed work before a facade can be published.
        drop(work);
        self.armed = false;
        core.changed.notify_all();
        Ok(RootProducerRegistration {
            core: self.core.clone(),
            ticket: self.ticket,
            exit: self.exit.clone(),
        })
    }
}
impl Drop for RootProducerReservation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(core) = self.core.upgrade() {
            withdraw(&core, self.ticket);
        }
    }
}
impl RootProducerRegistration {
    #[cfg(test)]
    pub(crate) fn exit_observation(&self) -> RootProducerExitObservation {
        self.exit.clone()
    }
    pub(crate) fn wake_handle(&self) -> RootProducerWake {
        RootProducerWake {
            core: self.core.clone(),
            ticket: self.ticket,
            _exit: self.exit.clone(),
        }
    }
    #[cfg(test)]
    pub(crate) fn wake(&self) -> Result<(), RootProducerControlFailure> {
        self.wake_handle().wake()
    }
}
impl Drop for RootProducerRegistration {
    fn drop(&mut self) {
        let _ = self.wake_handle().request_cancel();
    }
}
impl RootProducerWake {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn slot_identity(&self) -> (usize, u64) {
        (self.ticket.index, self.ticket.generation)
    }
    pub(crate) fn begin_cleanup(&self) {
        let Some(core) = self.core.upgrade() else {
            return;
        };
        let state = core.state.lock().expect("root producer pool lock");
        if let Some(slot) = state.slots.get(self.ticket.index)
            && slot.generation == self.ticket.generation
            && let Some(work) = &slot.local_work
        {
            work.begin_cleanup();
        }
    }

    /// Pure metadata request, including while construction owns a Reserved
    /// position. It neither invokes a foreign hook nor proves physical exit.
    pub(crate) fn request_cancel(&self) -> Result<(), RootProducerControlFailure> {
        let core = self
            .core
            .upgrade()
            .ok_or(RootProducerControlFailure::Exited)?;
        let mut state = core.state.lock().expect("root producer pool lock");
        let slot = state
            .slots
            .get_mut(self.ticket.index)
            .filter(|slot| slot.generation == self.ticket.generation && slot.phase != Phase::Free)
            .ok_or(RootProducerControlFailure::RegistrationExpired)?;
        slot.cancel_requested = true;
        if let Some(work) = &slot.local_work {
            work.begin_cleanup();
        }
        if slot.job.is_some() && !matches!(slot.phase, Phase::Disposing | Phase::Unresolved) {
            queue(&mut state, self.ticket);
        }
        drop(state);
        core.changed.notify_all();
        Ok(())
    }
    pub(crate) fn wake(&self) -> Result<(), RootProducerControlFailure> {
        self.wake_impl(true)
    }
    pub(crate) fn wake_active(&self) -> Result<(), RootProducerControlFailure> {
        self.wake_impl(false)
    }
    fn wake_impl(&self, activate: bool) -> Result<(), RootProducerControlFailure> {
        let core = self
            .core
            .upgrade()
            .ok_or(RootProducerControlFailure::Exited)?;
        let mut state = core.state.lock().expect("root producer pool lock");
        if state.stopping {
            return Err(RootProducerControlFailure::Stopping);
        }
        let slot = state
            .slots
            .get_mut(self.ticket.index)
            .filter(|s| s.generation == self.ticket.generation && s.job.is_some())
            .ok_or(RootProducerControlFailure::RegistrationExpired)?;
        if matches!(slot.phase, Phase::Disposing | Phase::Unresolved) {
            return Err(RootProducerControlFailure::JobExited);
        }
        if !activate && !slot.activated {
            return Ok(());
        }
        slot.activated = true;
        queue(&mut state, self.ticket);
        drop(state);
        core.changed.notify_one();
        Ok(())
    }
}
fn queue(state: &mut State, ticket: Ticket) {
    let slot = &mut state.slots[ticket.index];
    if slot.job.is_none() || matches!(slot.phase, Phase::Disposing | Phase::Unresolved) {
        return;
    }
    if slot.cleanup_result == Some(RootCleanupProgress::Pending) {
        return;
    }
    if slot.running {
        slot.woken = true;
    } else if !slot.queued {
        slot.queued = true;
        state.ready.push_back(ticket);
    }
}
fn withdraw(core: &Arc<Core>, ticket: Ticket) {
    let exit = {
        let mut state = core.state.lock().expect("root producer pool lock");
        let Some(slot) = state
            .slots
            .get_mut(ticket.index)
            .filter(|s| s.generation == ticket.generation && s.phase == Phase::Reserved)
        else {
            return;
        };
        slot.phase = Phase::Disposing;
        slot.exit.as_ref().unwrap().clone()
    };
    // Only absence of an installed asynchronous CPU work is proved here.
    // Parent preparation still owns/proves its synchronous construction body.
    settle_exit(core, ticket, exit, RootProducerExitStatus::NoJobInstalled);
}
fn settle_exit(
    core: &Arc<Core>,
    ticket: Ticket,
    exit: RootProducerExitObservation,
    status: RootProducerExitStatus,
) {
    exit.publish(status);
    let retired = {
        let mut state = core.state.lock().expect("root producer pool lock");
        let slot = &mut state.slots[ticket.index];
        if slot.execution_failed || slot.metadata_failed {
            slot.phase = Phase::Unresolved;
            slot.running = false;
            slot.queued = false;
            None
        } else {
            slot.phase = Phase::Disposing;
            Some((slot.exit.take(), std::mem::take(&mut slot.faults)))
        }
    };
    if let Some((pooled_exit, faults)) = retired {
        // All cells are None. Free backing while its original grant is held.
        drop(faults);
        drop(pooled_exit); // local exit prevents a last reference Drop here
        let origin = exit.origin();
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(exit))) {
            {
                let mut state = core.state.lock().expect("root producer pool lock");
                let slot = &mut state.slots[ticket.index];
                slot.metadata_failed = true;
                if let Some(work) = &slot.local_work {
                    work.unresolved();
                }
                slot.phase = Phase::Unresolved;
                slot.running = false;
            }
            if let Some(origin) = origin {
                core.health
                    .report_unresolved(origin, RootProducerPoolFailure::Metadata.failure_fact());
            }
            if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                core.state.lock().expect("root producer pool lock").slots[ticket.index]
                    .late_metadata_panic = Some(ManuallyDrop::new(secondary));
            }
        } else {
            let mut state = core.state.lock().expect("root producer pool lock");
            let slot = &mut state.slots[ticket.index];
            if let Some(work) = slot.local_work.take() {
                work.exited();
            }
            let generation = slot.generation;
            *slot = Slot {
                generation,
                ..Slot::default()
            };
            if generation != u64::MAX {
                state.free.push(ticket.index);
            }
        }
    }
    core.changed.notify_all();
}
fn execution_unresolved(core: &Arc<Core>, ticket: Ticket, kind: RootProducerPoolFailure) {
    let mut state = core.state.lock().expect("root producer pool lock");
    let slot = &mut state.slots[ticket.index];
    // Sticky for this exact installed work. Later independently successful
    // cleanup never clears its responsibility or permits final job disposal.
    let first = !slot.execution_failed;
    slot.execution_failed = true;
    if let Some(work) = &slot.local_work {
        work.unresolved();
    }
    slot.cleaning = true;
    let exit = slot.exit.as_ref().expect("installed Root work").clone();
    drop(state);
    if first {
        exit.report(kind);
    }
}
fn execution_fault(
    core: &Arc<Core>,
    ticket: Ticket,
    kind: RootProducerPoolFailure,
    cell: usize,
    payload: PanicPayload,
    observation: &LaneShards,
) {
    execution_unresolved(core, ticket, kind);
    if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| observation.run(|| drop(payload)))) {
        let mut state = core.state.lock().expect("root producer pool lock");
        let entry = &mut state.slots[ticket.index].faults[cell];
        assert!(entry.is_none(), "each closed plan phase executes once");
        *entry = Some(ManuallyDrop::new(secondary));
    }
}
fn stop(core: &Arc<Core>) {
    let count = {
        let mut state = core.state.lock().expect("root producer pool lock");
        state.stopping = true;
        let State { slots, ready, .. } = &mut *state;
        for (index, slot) in slots.iter_mut().enumerate() {
            if slot.job.is_some() && !matches!(slot.phase, Phase::Disposing | Phase::Unresolved) {
                slot.cancel_requested = true;
                if let Some(work) = &slot.local_work {
                    work.begin_cleanup();
                }
                if slot.cleanup_result == Some(RootCleanupProgress::Pending) {
                    continue;
                }
                if slot.running {
                    slot.woken = true;
                } else if !slot.queued {
                    slot.queued = true;
                    ready.push_back(Ticket {
                        index,
                        generation: slot.generation,
                    });
                }
            }
        }
        slots.len()
    };
    for index in 0..count {
        let ticket = {
            let state = core.state.lock().expect("root producer pool lock");
            Ticket {
                index,
                generation: state.slots[index].generation,
            }
        };
        withdraw(core, ticket);
    }
    core.changed.notify_all();
}
mod cleanup;
pub(crate) use cleanup::RootCleanupCompletion;

#[derive(Clone, Copy)]
enum Call {
    Turn,
    Cancel,
    Cleanup {
        id: u16,
        ordinal: usize,
        predecessors: RootCleanupPredecessors,
    },
    Dispose,
}
fn dispose_on_host(core: &Arc<Core>, ticket: Ticket) {
    let (exit, work, cell) = {
        let mut state = core.state.lock().expect("root producer pool lock");
        let slot = &mut state.slots[ticket.index];
        (
            slot.exit.as_ref().unwrap().clone(),
            if slot.execution_failed {
                None
            } else {
                slot.job.take()
            },
            slot.plan.len() + 2,
        )
    };
    if let Some(work) = work {
        // The scope must outlive the last copy of the job.
        let observation = work.memory_observation().clone();
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| observation.run(|| drop(work)))) {
            execution_fault(
                core,
                ticket,
                RootProducerPoolFailure::JobDrop,
                cell,
                payload,
                &observation,
            );
        }
    }
    let unknown =
        core.state.lock().expect("root producer pool lock").slots[ticket.index].execution_failed;
    settle_exit(
        core,
        ticket,
        exit,
        if unknown {
            RootProducerExitStatus::Unresolved
        } else {
            RootProducerExitStatus::Exited
        },
    );
}

fn run(core: Arc<Core>) {
    CURRENT_POOL.with(|p| p.set(Arc::as_ptr(&core) as usize));
    loop {
        let (ticket, call, borrowed) = {
            let mut state = core.state.lock().expect("root producer pool lock");
            loop {
                if let Some(ticket) = state.ready.pop_front() {
                    let slot = &mut state.slots[ticket.index];
                    // External stale wakes are refused before enqueueing.
                    // Only this queue owns the installed ticket until dequeue.
                    if slot.generation != ticket.generation || !slot.queued || slot.job.is_none() {
                        drop(state);
                        novarocks_process_stop::stop(
                            novarocks_process_stop::Category::SharedCorruption,
                            "root_producer_queue",
                            "Ready queue lost an installed job",
                        );
                    }
                    slot.queued = false;
                    if let Some(result) = slot.cleanup_result.take() {
                        assert_ne!(
                            result,
                            RootCleanupProgress::Pending,
                            "unfinished Root stage was queued"
                        );
                        if result == RootCleanupProgress::Exited
                            && slot.cleanup_exited_through == slot.next_cleanup
                        {
                            slot.cleanup_exited_through += 1;
                        }
                        slot.next_cleanup += 1;
                    }
                    slot.running = true;
                    slot.woken = false;
                    let call = if slot.cancel_requested && !slot.cancel_called {
                        slot.cancel_called = true;
                        slot.cleaning = true;
                        Call::Cancel
                    } else if slot.cleaning {
                        slot.phase = Phase::Cleanup;
                        if let Some(id) = slot.plan.get(slot.next_cleanup).copied() {
                            let ordinal = slot.next_cleanup;
                            slot.cleanup_result = Some(RootCleanupProgress::Pending);
                            Call::Cleanup {
                                id,
                                ordinal,
                                predecessors: RootCleanupPredecessors {
                                    all_exited: slot.cleanup_exited_through == ordinal,
                                },
                            }
                        } else {
                            slot.phase = Phase::Disposing;
                            Call::Dispose
                        }
                    } else {
                        slot.phase = Phase::Running;
                        Call::Turn
                    };
                    let borrowed = if matches!(call, Call::Dispose) {
                        None
                    } else {
                        Some(slot.job.as_ref().unwrap().clone())
                    };
                    break (ticket, call, borrowed);
                }
                if state.stopping
                    && state
                        .slots
                        .iter()
                        .all(|s| !s.running && (s.job.is_none() || s.phase == Phase::Unresolved))
                {
                    CURRENT_POOL.with(|p| p.set(0));
                    return;
                }
                state = core.changed.wait(state).expect("root producer wait lock");
            }
        };
        if matches!(call, Call::Dispose) {
            cleanup::dispose(&core, ticket);
            continue;
        }
        let job = borrowed.as_ref().unwrap();
        let observation = job.memory_observation();
        let mut requeue = true;
        match call {
            Call::Turn => match catch_unwind(AssertUnwindSafe(|| observation.run(|| job.turn()))) {
                Ok(turn) => {
                    if matches!(
                        turn,
                        RootProducerTurn::Complete | RootProducerTurn::RetireThenComplete
                    ) {
                        let mut state = core.state.lock().expect("root producer pool lock");
                        let slot = &mut state.slots[ticket.index];
                        slot.cleaning = true;
                        if let Some(work) = &slot.local_work {
                            work.begin_cleanup();
                        }
                    }
                    if matches!(
                        turn,
                        RootProducerTurn::RetireThenComplete | RootProducerTurn::RetireThenYield
                    ) {
                        cleanup::retire_turn(&core, ticket, borrowed.unwrap());
                        continue;
                    }
                    requeue = !matches!(turn, RootProducerTurn::Idle | RootProducerTurn::Blocked);
                }
                Err(payload) => {
                    execution_fault(
                        &core,
                        ticket,
                        RootProducerPoolFailure::Turn,
                        0,
                        payload,
                        observation,
                    );
                    core.state.lock().expect("root producer pool lock").slots[ticket.index]
                        .cancel_requested = true;
                }
            },
            Call::Cancel => {
                if let Err(payload) =
                    catch_unwind(AssertUnwindSafe(|| observation.run(|| job.cancel())))
                {
                    execution_fault(
                        &core,
                        ticket,
                        RootProducerPoolFailure::Cancel,
                        1,
                        payload,
                        observation,
                    );
                }
            }
            Call::Cleanup {
                id,
                ordinal,
                predecessors,
            } => {
                let completion = RootCleanupCompletion {
                    core: Arc::downgrade(&core),
                    ticket,
                    ordinal,
                };
                let result = catch_unwind(AssertUnwindSafe(|| {
                    observation.run(|| job.cleanup_step(id, predecessors, completion.clone()))
                }));
                match result {
                    Ok(RootCleanupProgress::Pending) => {}
                    Ok(receipt) => {
                        completion.complete(receipt);
                    }
                    Err(payload) => {
                        execution_fault(
                            &core,
                            ticket,
                            RootProducerPoolFailure::Cleanup,
                            ordinal + 2,
                            payload,
                            observation,
                        );
                        completion.complete(RootCleanupProgress::Unresolved);
                    }
                }
            }
            Call::Dispose => unreachable!(),
        }
        // The original strong work remains in the slot. This local borrowed
        // reference cannot perform the last job destructor on an unwind path.
        drop(borrowed);
        finish_call(&core, ticket, requeue);
    }
}

fn finish_call(core: &Arc<Core>, ticket: Ticket, mut requeue: bool) {
    {
        let mut state = core.state.lock().expect("root producer pool lock");
        let slot = &mut state.slots[ticket.index];
        slot.running = false;
        requeue |= slot.woken || slot.cleaning || slot.cancel_requested;
        slot.phase = if slot.cleaning {
            Phase::Cleanup
        } else {
            Phase::Installed
        };
        if requeue && slot.cleanup_result != Some(RootCleanupProgress::Pending) {
            queue(&mut state, ticket);
        }
    }
    core.changed.notify_all();
}
#[cfg(test)]
mod tests;
