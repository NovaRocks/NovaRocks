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

use std::{
    any::Any,
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

pub use novarocks_coordination_types::ExecutorKind;
use tokio::sync::oneshot;

use crate::cancellation::{QueryCancellationReason, QueryCancellationView};

pub(crate) mod bounded_worker;
mod preserving_cpu;
mod queue_slots;
use bounded_worker::{
    BoundedWorkerConfig, BoundedWorkerHandle, BoundedWorkerJob, BoundedWorkerOwner,
};
pub use preserving_cpu::{
    ElasticJobGeometry, ElasticPrepareRefusal, ElasticPreparedJob, ElasticPublishRefusal,
};
pub use queue_slots::CpuQueueWaitError;

// Deep SQL planning and fragment building need more than the platform default stack.
const WORKER_STACK_SIZE_BYTES: usize = 16 * 1024 * 1024;

type CpuResult = Box<dyn Any + Send>;

/// Original opaque failure custody. No formatter or destructor is invoked when
/// classifying or sharing a worker failure. The real receiver owns disposition.
pub struct ExecutorFailurePayload {
    original: Mutex<Box<dyn Any + Send>>,
}
impl ExecutorFailurePayload {
    fn new(original: Box<dyn Any + Send>) -> Arc<Self> {
        Arc::new(Self {
            original: Mutex::new(original),
        })
    }
    fn is<T: Any>(&self) -> bool {
        self.original
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is::<T>()
    }
}
impl std::fmt::Debug for ExecutorFailurePayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExecutorFailurePayload")
    }
}

/// Safe presentation and the same original worker cause remain separate.
/// Cloning this carrier shares its original payload; it never clones that value.
#[derive(Clone, Debug)]
pub enum ExecutorJobFailure {
    Panicked(Arc<ExecutorFailurePayload>),
    ExecutorClosed,
    SubmissionClosed,
    InvalidResultType(Arc<ExecutorFailurePayload>),
}
impl ExecutorJobFailure {
    /// Known requested layout of the original opaque-payload carrier only.
    /// This includes its Arc header and the actual Mutex/Box handle fields.
    /// It excludes the arbitrary original Box pointee and any platform Mutex
    /// backing outside its public inline layout. No capacity is granted.
    pub fn payload_holder_layout() -> Result<
        std::alloc::Layout,
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError,
    > {
        novarocks_scalar_types::owned_resources::layout::arc_layout(std::alloc::Layout::new::<
            ExecutorFailurePayload,
        >())
    }
    pub fn panicked(original: Box<dyn Any + Send>) -> Self {
        Self::Panicked(ExecutorFailurePayload::new(original))
    }
    pub fn is_unexpected(&self) -> bool {
        !matches!(self, Self::SubmissionClosed)
    }
    pub fn original_payload_is<T: Any>(&self) -> bool {
        match self {
            Self::Panicked(payload) | Self::InvalidResultType(payload) => payload.is::<T>(),
            Self::ExecutorClosed | Self::SubmissionClosed => false,
        }
    }
    pub fn shares_original_with(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Panicked(a), Self::Panicked(b))
            | (Self::InvalidResultType(a), Self::InvalidResultType(b)) => Arc::ptr_eq(a, b),
            (Self::ExecutorClosed, Self::ExecutorClosed)
            | (Self::SubmissionClosed, Self::SubmissionClosed) => true,
            _ => false,
        }
    }
}
impl PartialEq for ExecutorJobFailure {
    fn eq(&self, other: &Self) -> bool {
        self.shares_original_with(other)
    }
}
impl Eq for ExecutorJobFailure {}
impl std::fmt::Display for ExecutorJobFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Panicked(_) => "bounded worker worker panicked",
            Self::ExecutorClosed => "bounded worker executor closed before completing the job",
            Self::SubmissionClosed => "query blocking executor closed before admitting work",
            Self::InvalidResultType(_) => "query blocking worker returned an invalid result type",
        })
    }
}
impl std::error::Error for ExecutorJobFailure {}
impl novarocks_failure_types::FailureProjection for ExecutorJobFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::execution_error::QueryFailureReason;
        match self {
            Self::Panicked(_) => QueryFailureReason::ExecutorWorkerPanicked,
            Self::ExecutorClosed | Self::SubmissionClosed => {
                QueryFailureReason::DispatchExecutorClosed
            }
            Self::InvalidResultType(_) => QueryFailureReason::ExecutorSourceContract,
        }
        .failure_fact()
    }
}

// Design: ADR-0316 (docs/adr/ADR-0316-own-coordinator-executors-by-responsibility.md)
/// Unique owner of one elastic instance and its worker joins.
pub struct ElasticExecutorOwner {
    pool: Arc<ElasticWorkerPool>,
}

#[derive(Clone)]
pub struct ElasticExecutor {
    pool: Arc<ElasticWorkerPool>,
}

pub struct DispatchExecutorOwner(ElasticExecutorOwner);

#[derive(Clone)]
pub struct DispatchExecutor(ElasticExecutor);

impl Default for DispatchExecutorOwner {
    fn default() -> Self {
        Self::new()
    }
}

impl DispatchExecutorOwner {
    pub fn new() -> Self {
        Self(ElasticExecutorOwner::new(
            ExecutorKind::Dispatcher,
            "dispatcher-query",
        ))
    }

    pub fn executor(&self) -> DispatchExecutor {
        DispatchExecutor(self.0.executor())
    }

    pub fn observation(&self) -> ElasticExecutorObservation {
        self.0.observation()
    }

    pub async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
        self.0.shutdown_until(deadline).await
    }

    pub fn request_shutdown_for_process_exit(&self) {
        self.0.request_shutdown_for_process_exit();
    }
}

impl DispatchExecutor {
    pub fn submitter(&self) -> &ElasticExecutor {
        &self.0
    }
}

type WorkerId = u64;

enum WorkerCommand {
    Run(Arc<preserving_cpu::CpuWork>),
    Withdraw,
    Shutdown,
}

enum ElasticWorkerState {
    Running,
    Idle(Sender<WorkerCommand>),
    Assigned(Sender<WorkerCommand>),
    Published,
    Retiring,
    Failed {
        // The failed row retains the original work even when no reader needs
        // its contents. Actual thread exit is not failure disposition.
        _original: Arc<preserving_cpu::CpuWork>,
    },
}

struct ElasticWorkerPoolState {
    accepting: bool,
    next_worker_id: WorkerId,
    workers: BTreeMap<WorkerId, ElasticWorkerState>,
    // Accepted starts stay owed through publication AND the original join,
    // even when the actual worker already exited and removed its worker row.
    unjoined_starts: usize,
    joins: BTreeMap<WorkerId, JoinHandle<()>>,
}

impl Default for ElasticWorkerPoolState {
    fn default() -> Self {
        Self {
            accepting: true,
            next_worker_id: 0,
            workers: BTreeMap::new(),
            unjoined_starts: 0,
            joins: BTreeMap::new(),
        }
    }
}

const ELASTIC_IDLE_KEEPALIVE: Duration = Duration::from_secs(60);

struct ElasticWorkerPool {
    idle_keepalive: Duration,
    kind: ExecutorKind,
    thread_prefix: &'static str,
    state: Mutex<ElasticWorkerPoolState>,
    threads: AtomicU64,
    running_jobs: AtomicU64,
    spawn_failures: AtomicU64,
    #[cfg(any(test, novarocks_dev_controls))]
    next_spawn_error: Mutex<Option<std::io::Error>>,
}

impl ElasticWorkerPool {
    fn new(kind: ExecutorKind, thread_prefix: &'static str, idle_keepalive: Duration) -> Self {
        Self {
            idle_keepalive,
            kind,
            thread_prefix,
            state: Mutex::new(ElasticWorkerPoolState::default()),
            threads: AtomicU64::new(0),
            running_jobs: AtomicU64::new(0),
            spawn_failures: AtomicU64::new(0),
            #[cfg(any(test, novarocks_dev_controls))]
            next_spawn_error: Mutex::new(None),
        }
    }

    fn claim(self: &Arc<Self>) -> Result<WorkerClaim, WorkerClaimError> {
        self.claim_with_spawn_gates(|| {}, |_| {})
    }

    fn claim_with_spawn_gates(
        self: &Arc<Self>,
        before_spawn: impl FnOnce(),
        before_join_registration: impl FnOnce(&JoinHandle<()>),
    ) -> Result<WorkerClaim, WorkerClaimError> {
        self.reap_finished();
        let (id, sender, new_receiver) = {
            let mut state = self.state.lock().unwrap();
            if !state.accepting {
                return Err(WorkerClaimError::Closed(self.kind));
            }
            let idle = state.workers.iter().find_map(|(&id, worker)| match worker {
                ElasticWorkerState::Idle(sender) => Some((id, sender.clone())),
                _ => None,
            });
            let claim = if let Some((id, sender)) = idle {
                (id, sender, None)
            } else {
                let id = state
                    .next_worker_id
                    .checked_add(1)
                    .ok_or(WorkerClaimError::Invariant(self.kind, "worker id overflow"))?;
                let unjoined_starts =
                    state
                        .unjoined_starts
                        .checked_add(1)
                        .ok_or(WorkerClaimError::Invariant(
                            self.kind,
                            "worker join obligation count overflow",
                        ))?;
                state.next_worker_id = id;
                state.unjoined_starts = unjoined_starts;
                let (sender, receiver) = mpsc::channel();
                (id, sender, Some(receiver))
            };
            state
                .workers
                .insert(claim.0, ElasticWorkerState::Assigned(claim.1.clone()));
            claim
        };
        if let Some(receiver) = new_receiver {
            before_spawn();
            match self.spawn(id, sender.clone(), receiver) {
                Ok(join) => {
                    before_join_registration(&join);
                    self.state.lock().unwrap().joins.insert(id, join);
                }
                Err(source) => {
                    self.spawn_failures.fetch_add(1, Ordering::Relaxed);
                    let mut state = self.state.lock().unwrap();
                    state.workers.remove(&id);
                    state.unjoined_starts -= 1;
                    return Err(WorkerClaimError::Spawn {
                        executor: self.kind,
                        source,
                    });
                }
            }
        }
        Ok(WorkerClaim {
            pool: self.clone(),
            id,
            sender,
            unpublished: true,
        })
    }

    fn spawn(
        self: &Arc<Self>,
        id: WorkerId,
        sender: Sender<WorkerCommand>,
        receiver: Receiver<WorkerCommand>,
    ) -> std::io::Result<JoinHandle<()>> {
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(error) = self.next_spawn_error.lock().unwrap().take() {
            return Err(error);
        }
        let pool = self.clone();
        #[expect(
            clippy::disallowed_methods,
            reason = "The elastic executor tracks this start and joins the original worker."
        )]
        std::thread::Builder::new()
            .name(format!("{}-{id}", self.thread_prefix))
            .stack_size(WORKER_STACK_SIZE_BYTES)
            .spawn(move || worker_loop(pool, id, sender, receiver))
    }

    fn request_close(&self) {
        let senders = {
            let mut state = self.state.lock().unwrap();
            state.accepting = false;
            let mut senders = Vec::new();
            for worker in state.workers.values_mut() {
                if let ElasticWorkerState::Idle(sender) | ElasticWorkerState::Assigned(sender) =
                    worker
                {
                    senders.push(sender.clone());
                    *worker = ElasticWorkerState::Retiring;
                }
            }
            senders
        };
        for sender in senders {
            let _ = sender.send(WorkerCommand::Shutdown);
        }
    }

    async fn shutdown_until(&self, deadline: Instant) -> Result<(), String> {
        self.request_close();
        loop {
            self.reap_finished();
            let drained = {
                let state = self.state.lock().unwrap();
                state.unjoined_starts == 0
                    && state.joins.is_empty()
                    && !state
                        .workers
                        .values()
                        .any(|worker| matches!(worker, ElasticWorkerState::Failed { .. }))
            };
            if drained {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "{} workers did not exit before shutdown deadline",
                    self.kind.label()
                ));
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn reap_finished(&self) {
        self.reap_finished_with_join_gate(|_| {});
    }

    // The production gate is a zero-sized no-op. Tests may retain the actual
    // original handle between taking it from State and the same lock-free join.
    fn reap_finished_with_join_gate(&self, mut before_join: impl FnMut(&JoinHandle<()>)) {
        let joins = {
            let mut state = self.state.lock().unwrap();
            let completed = state
                .joins
                .iter()
                .filter_map(|(&id, join)| join.is_finished().then_some(id))
                .collect::<Vec<_>>();
            completed
                .into_iter()
                .filter_map(|id| state.joins.remove(&id))
                .collect::<Vec<_>>()
        };
        for join in joins {
            before_join(&join);
            // The original outcome (including a panic payload's destruction)
            // is consumed outside State before this accepted start retires.
            let _ = join.join();
            self.state.lock().unwrap().unjoined_starts -= 1;
        }
    }

    #[cfg(test)]
    fn snapshot(&self) -> ElasticWorkerPoolSnapshot {
        let state = self.state.lock().unwrap();
        ElasticWorkerPoolSnapshot {
            workers: state.workers.len(),
            unjoined_starts: state.unjoined_starts,
            joins: state.joins.len(),
            idle: state
                .workers
                .values()
                .filter(|worker| matches!(worker, ElasticWorkerState::Idle(_)))
                .count(),
            running: state
                .workers
                .values()
                .filter(|worker| matches!(worker, ElasticWorkerState::Running))
                .count(),
            accepting: state.accepting,
        }
    }
}

/// Refusal at the original executor's worker-claim boundary.
#[derive(Debug)]
pub enum WorkerClaimError {
    Closed(ExecutorKind),
    Spawn {
        executor: ExecutorKind,
        source: std::io::Error,
    },
    Invariant(ExecutorKind, &'static str),
}

impl std::fmt::Display for WorkerClaimError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed(kind) => {
                write!(f, "{} executor closed before admitting work", kind.label())
            }
            Self::Spawn { executor, source } => {
                write!(f, "create {} executor thread: {source}", executor.label())
            }
            Self::Invariant(kind, detail) => {
                write!(f, "{} executor source contract: {detail}", kind.label())
            }
        }
    }
}

impl std::error::Error for WorkerClaimError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Spawn { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl novarocks_failure_types::FailureProjection for WorkerClaimError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::execution_error::QueryFailureReason;
        match self {
            Self::Closed(ExecutorKind::Dispatcher) => QueryFailureReason::DispatchExecutorClosed,
            Self::Spawn { .. } => QueryFailureReason::ExecutorThreadSpawnFailed,
            Self::Closed(_) | Self::Invariant(..) => QueryFailureReason::ExecutorSourceContract,
        }
        .failure_fact()
    }
}

/// A worker assigned to a single submission. Dropping an unpublished claim
/// returns that worker to its own instance.
#[must_use]
pub struct WorkerClaim {
    pool: Arc<ElasticWorkerPool>,
    id: WorkerId,
    sender: Sender<WorkerCommand>,
    unpublished: bool,
}

impl WorkerClaim {
    fn publish(
        &mut self,
        job: Arc<preserving_cpu::CpuWork>,
    ) -> Result<ElasticPublication, WorkerClaimError> {
        {
            let mut state = self.pool.state.lock().unwrap();
            if !state.accepting {
                return Err(WorkerClaimError::Closed(self.pool.kind));
            }
            let worker = state
                .workers
                .get_mut(&self.id)
                .ok_or(WorkerClaimError::Invariant(
                    self.pool.kind,
                    "claimed worker exited",
                ))?;
            if !matches!(worker, ElasticWorkerState::Assigned(_)) || !self.unpublished {
                return Err(WorkerClaimError::Invariant(
                    self.pool.kind,
                    "worker is not assigned to an unpublished claim",
                ));
            }
            *worker = ElasticWorkerState::Published;
            self.unpublished = false;
        }
        Ok(ElasticPublication {
            sender: self.sender.clone(),
            job: Some(job),
        })
    }
}

/// An accepted handoff. Release the original source lock before notifying.
#[must_use = "Notify after committing the original source's accepted state"]
pub struct ElasticPublication {
    sender: Sender<WorkerCommand>,
    job: Option<Arc<preserving_cpu::CpuWork>>,
}

impl ElasticPublication {
    pub fn notify(self) {}
}

impl Drop for ElasticPublication {
    fn drop(&mut self) {
        if let Some(job) = self.job.take() {
            let _ = self.sender.send(WorkerCommand::Run(job));
        }
    }
}

impl Drop for WorkerClaim {
    fn drop(&mut self) {
        if self.unpublished {
            let _ = self.sender.send(WorkerCommand::Withdraw);
        }
    }
}

struct ExecutorGauge<'a>(&'a AtomicU64);

impl<'a> ExecutorGauge<'a> {
    fn enter(gauge: &'a AtomicU64) -> Self {
        gauge.fetch_add(1, Ordering::Relaxed);
        Self(gauge)
    }
}

impl Drop for ExecutorGauge<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ElasticWorkerPoolSnapshot {
    workers: usize,
    unjoined_starts: usize,
    joins: usize,
    idle: usize,
    running: usize,
    accepting: bool,
}

fn worker_loop(
    pool: Arc<ElasticWorkerPool>,
    id: WorkerId,
    sender: Sender<WorkerCommand>,
    receiver: Receiver<WorkerCommand>,
) {
    let _thread = ExecutorGauge::enter(&pool.threads);
    let mut command = receiver.recv();
    loop {
        match command {
            Ok(WorkerCommand::Run(job)) => {
                pool.state
                    .lock()
                    .unwrap()
                    .workers
                    .insert(id, ElasticWorkerState::Running);
                job.run(&pool, id);
                job.finish_custody(&pool, id);
                // Do not offer this worker while an original notification
                // can still unwind.
                job.publish_exit(&pool, id);
            }
            Ok(WorkerCommand::Withdraw) => {}
            Ok(WorkerCommand::Shutdown) | Err(_) => break,
        }

        {
            let mut state = pool.state.lock().unwrap();
            if !state.accepting {
                break;
            }
            state
                .workers
                .insert(id, ElasticWorkerState::Idle(sender.clone()));
        }
        command = match receiver.recv_timeout(pool.idle_keepalive) {
            Ok(command) => Ok(command),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let mut state = pool.state.lock().unwrap();
                if !matches!(
                    state.workers.get(&id),
                    Some(ElasticWorkerState::Assigned(_) | ElasticWorkerState::Published)
                ) {
                    state.workers.remove(&id);
                    return;
                }
                drop(state);
                receiver.recv()
            }
        };
    }
    pool.state.lock().unwrap().workers.remove(&id);
}

#[derive(Debug)]
pub enum ExecutorRunError {
    Cancelled(QueryCancellationReason),
    Submission(ElasticPublishRefusal),
    Job(ExecutorJobFailure),
}

impl std::fmt::Display for ExecutorRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled(reason) => write!(f, "executor job cancelled: {reason:?}"),
            Self::Submission(error) => error.fmt(f),
            Self::Job(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ExecutorRunError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Cancelled(_) => None,
            Self::Submission(error) => Some(error),
            Self::Job(error) => Some(error),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatorCpuExecutorConfig {
    worker_threads: NonZeroUsize,
    queue_capacity: NonZeroUsize,
}

impl CoordinatorCpuExecutorConfig {
    pub const fn for_workers(workers: NonZeroUsize) -> Self {
        Self::new(workers, workers)
    }

    pub const fn new(worker_threads: NonZeroUsize, queue_capacity: NonZeroUsize) -> Self {
        Self {
            worker_threads,
            queue_capacity,
        }
    }

    pub const fn worker_threads(self) -> NonZeroUsize {
        self.worker_threads
    }

    pub const fn queue_capacity(self) -> NonZeroUsize {
        self.queue_capacity
    }
}

/// The process owner for bounded synchronous command edges that have not yet
/// acquired an asynchronous provider contract.
pub struct CoordinatorCpuExecutorOwner {
    owner: BoundedWorkerOwner<CpuResult>,
    executor: CoordinatorCpuExecutor,
}

#[derive(Clone)]
pub struct CoordinatorCpuExecutor {
    handle: BoundedWorkerHandle<CpuResult>,
}

/// Original worker teardown failure, retained in the same fixed worker entry.
/// Taking this value moves that exact custody; it does not acknowledge health
/// or prove the held physical source has exited. Drop is explicit disposition.
pub struct CpuWorkerRetirementFailure {
    original: Box<dyn Any + Send>,
}
impl CpuWorkerRetirementFailure {
    fn new(original: Box<dyn Any + Send>) -> Self {
        Self { original }
    }
    pub fn cause(&self) -> Option<&ExecutorJobFailure> {
        self.original
            .downcast_ref::<bounded_worker::WorkerRetirementFailure>()
            .map(|failure| failure.cause())
    }
    pub fn notification(&self, index: usize) -> Option<&ExecutorJobFailure> {
        self.original
            .downcast_ref::<bounded_worker::WorkerRetirementFailure>()?
            .notification(index)
    }
    pub fn original_payload_is<T: Any>(&self) -> bool {
        self.cause().map_or_else(
            || self.original.is::<T>(),
            |cause| cause.original_payload_is::<T>(),
        )
    }
}
impl std::fmt::Debug for CpuWorkerRetirementFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CpuWorkerRetirementFailure")
            .finish_non_exhaustive()
    }
}

pub use bounded_worker::{
    QueuePublishRefusal as CpuQueuePublishRefusal, QueueReserveRefusal as CpuQueueReserveRefusal,
    WorkerActualExitFailure as JobExitFailure,
};

/// Only a position in the original pool, never a workload/finite-source grant.
/// Its private weak identity prevents cross-pool publication without a new ID.
#[must_use = "Keep the original reservation until acceptance or real refusal cleanup"]
pub struct CpuQueueReservation {
    inner: bounded_worker::BoundedWorkerReservation,
}
impl std::fmt::Debug for CpuQueueReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CpuQueueReservation")
            .finish_non_exhaustive()
    }
}
/// A normal preparation refusal preserves the exact unexecuted F.
pub struct CpuQueuePrepareRefusal<F> {
    reason: CpuQueuePublishRefusal,
    work: F,
}
impl<F> CpuQueuePrepareRefusal<F> {
    pub fn reason(&self) -> CpuQueuePublishRefusal {
        self.reason
    }
    pub fn into_work(self) -> F {
        self.work
    }
}
impl<F> std::fmt::Debug for CpuQueuePrepareRefusal<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CpuQueuePrepareRefusal")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

/// A named, concrete blocking source. Its business input/result must already
/// reside in the caller's stable original custody; this borrowed call is never
/// the unique owner. Implement on the provider's private purpose type, not a
/// caller-supplied closure. This trait grants no workload or provider authority.
pub trait ExecutorOriginalJob: Send + Sync + 'static {
    fn run_original(&self);
}

/// A purpose-typed submitter on one original elastic instance.
pub struct OriginalJobSubmitter<O> {
    executor: ElasticExecutor,
    _original: std::marker::PhantomData<fn() -> O>,
}

impl<O> Clone for OriginalJobSubmitter<O> {
    fn clone(&self) -> Self {
        Self {
            executor: self.executor.clone(),
            _original: std::marker::PhantomData,
        }
    }
}

impl<O: ExecutorOriginalJob> OriginalJobSubmitter<O> {
    pub fn claim_worker(&self) -> Result<WorkerClaim, WorkerClaimError> {
        self.executor.claim_worker()
    }

    pub fn prepare_in(
        &self,
        claim: &WorkerClaim,
        original: &Arc<O>,
        receipt: &mut Option<ExecutorJobReceipt<()>>,
    ) -> Result<ElasticPreparedJob, ElasticPublishRefusal> {
        if !Arc::ptr_eq(&claim.pool, &self.executor.pool) {
            return Err(ElasticPublishRefusal::ForeignPool);
        }
        let work = original.clone();
        self.executor
            .prepare_cpu_preserving_in(move || work.run_original(), original, receipt)
            .map_err(|_| ElasticPublishRefusal::Empty)
    }

    pub fn publish_in(
        &self,
        claim: &mut WorkerClaim,
        prepared: &mut Option<ElasticPreparedJob>,
    ) -> Result<ElasticPublication, ElasticPublishRefusal> {
        self.executor.publish_claimed_in(claim, prepared)
    }
}

/// Purpose-typed view of the existing ordinary pool. It has no new worker,
/// queue, source registry, finite stamp, or workload grant. The composition
/// author retains responsibility for the concrete original's authority.
#[cfg(test)]
pub struct FixtureQueueOriginalSubmitter<O> {
    executor: CoordinatorCpuExecutor,
    _original: std::marker::PhantomData<fn() -> O>,
}
#[cfg(test)]
impl<O> Clone for FixtureQueueOriginalSubmitter<O> {
    fn clone(&self) -> Self {
        Self {
            executor: self.executor.clone(),
            _original: std::marker::PhantomData,
        }
    }
}
#[cfg(test)]
fn original_call<O: ExecutorOriginalJob>(original: Arc<O>) -> impl FnOnce() -> CpuResult + Send {
    move || {
        original.run_original();
        Box::new(()) as CpuResult
    }
}
#[cfg(test)]
fn original_call_type<O: ExecutorOriginalJob>() -> std::any::TypeId {
    // Name the same opaque call type without constructing an input or
    // invoking provider code.
    fn returned_type<A, F: 'static>(_: fn(A) -> F) -> std::any::TypeId {
        std::any::TypeId::of::<F>()
    }
    returned_type(original_call::<O>)
}
#[cfg(test)]
impl<O: ExecutorOriginalJob> FixtureQueueOriginalSubmitter<O> {
    /// Same cancellable Semaphore wait; callers select their original deadline
    /// and cancellation around this F while keeping Original outside it.
    pub async fn reserve(&self) -> Result<CpuQueueReservation, CpuQueueReserveRefusal> {
        self.executor.reserve().await
    }
    pub fn try_reserve(&self) -> Result<CpuQueueReservation, CpuQueueReserveRefusal> {
        self.executor.try_reserve()
    }
    /// Installs the independent result/exit receiver before queue publication.
    /// Refusal leaves the original, reservation and receiving slot untouched.
    pub fn prepare_in(
        &self,
        reservation: &CpuQueueReservation,
        original: &Arc<O>,
        receipt: &mut Option<ExecutorJobReceipt<()>>,
    ) -> Result<CpuQueuePreparedJob, CpuQueuePublishRefusal> {
        if self.executor.handle.closed_factory_descriptor().is_some() {
            return Err(CpuQueuePublishRefusal::FactoryMismatch);
        }
        if receipt.is_some() {
            return Err(CpuQueuePublishRefusal::Empty);
        }
        if !self.executor.handle.same_pool(&reservation.inner) {
            return Err(CpuQueuePublishRefusal::ForeignPool);
        }
        let (prepared, original_receipt, exit) = self
            .executor
            .handle
            .prepare(BoundedWorkerJob::new(original_call(Arc::clone(original))));
        *receipt = Some(ExecutorJobReceipt {
            result: Some(original_receipt.receiver),
            exit,
            _result: std::marker::PhantomData,
        });
        Ok(CpuQueuePreparedJob {
            inner: Some(prepared),
        })
    }
    /// Silent same-FIFO publication. Every refusal preserves both original
    /// slots. Notify only after the caller records acceptance outside its lock.
    /// On a normal unpublished refusal, destroy prepared before reservation;
    /// only normal return proves NeverPublishedReturned. Its unused exit
    /// header remains Pending: no worker ran and no actual exit is invented.
    pub fn publish_in(
        &self,
        reservation: &mut Option<CpuQueueReservation>,
        prepared: &mut Option<CpuQueuePreparedJob>,
    ) -> Result<CpuQueuePublication, CpuQueuePublishRefusal> {
        let original = prepared.as_mut().ok_or(CpuQueuePublishRefusal::Empty)?;
        let inner = self.executor.handle.publish_ordinary_in(
            &mut original.inner,
            reservation,
            original_call_type::<O>(),
        )?;
        prepared.take();
        Ok(CpuQueuePublication { inner })
    }
}

/// The actual move-only boxed call and its one existing completion sender.
/// The caller retains the original source and actual input before preparation.
#[must_use = "Publish or dispose the same unexecuted input under its original custody"]
pub struct CpuQueuePreparedJob {
    inner: Option<bounded_worker::BoundedWorkerPrepared<CpuResult>>,
}
impl CpuQueuePreparedJob {
    /// Requested Box-call layout only, excluding capture pointees and result.
    pub fn call_layout(&self) -> std::alloc::Layout {
        self.inner
            .as_ref()
            .expect("unpublished original call")
            .call_layout()
    }
}
impl std::fmt::Debug for CpuQueuePreparedJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CpuQueuePreparedJob")
            .finish_non_exhaustive()
    }
}
/// Same result channel, plus one independent actual-exit header. Keep this
/// stable after poll_result: business output may precede physical source exit.
#[must_use = "Result delivery is distinct from the original physical actual exit"]
pub struct ExecutorJobReceipt<T> {
    result: Option<oneshot::Receiver<Result<CpuResult, ExecutorJobFailure>>>,
    exit: Arc<bounded_worker::BoundedWorkerActualExit>,
    _result: std::marker::PhantomData<fn() -> T>,
}
impl<T: Send + 'static> ExecutorJobReceipt<T> {
    pub fn poll_result(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<T, ExecutorJobFailure>> {
        use std::{future::Future, pin::Pin, task::Poll};
        let Some(receiver) = self.result.as_mut() else {
            return Poll::Ready(Err(ExecutorJobFailure::ExecutorClosed));
        };
        let result = std::task::ready!(Pin::new(receiver).poll(cx));
        self.result.take();
        Poll::Ready(
            result
                .unwrap_or(Err(ExecutorJobFailure::ExecutorClosed))
                .and_then(|value| {
                    value
                        .downcast::<T>()
                        .map(|value| *value)
                        .map_err(|original| {
                            ExecutorJobFailure::InvalidResultType(ExecutorFailurePayload::new(
                                original,
                            ))
                        })
                }),
        )
    }
    pub fn poll_actual_exit(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), JobExitFailure>> {
        self.exit.poll(cx)
    }
    /// Same original failure carrier as the fixed worker entry, independent
    /// of any earlier successful result. No raw payload or guard is copied.
    pub fn actual_exit_failure(&self) -> Option<ExecutorJobFailure> {
        self.exit.failure()
    }
}
impl<T> std::fmt::Debug for ExecutorJobReceipt<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutorJobReceipt").finish_non_exhaustive()
    }
}
/// Notification for an already stable original queue publication. Drop also
/// wakes the original workers; cancelling a caller cannot strand the row.
pub struct CpuQueuePublication {
    inner: bounded_worker::BoundedWorkerPublication<CpuResult>,
}
impl CpuQueuePublication {
    pub fn notify(self) {
        self.inner.notify();
    }
}

/// Known inline/requested layouts of this exact original creator. This is not
/// payment. Oneshot/platform Mutex backing, Waker and call/result pointees are
/// deliberately not inferred from these layouts.
#[derive(Clone, Copy, Debug)]
pub struct CpuQueueGeometry {
    pub reservation_inline: std::alloc::Layout,
    pub prepared_inline: std::alloc::Layout,
    pub receipt_inline: std::alloc::Layout,
    pub publication_inline: std::alloc::Layout,
    pub queue_record_inline: std::alloc::Layout,
    pub worker_entry_inline: std::alloc::Layout,
    pub retirement_failure_box: std::alloc::Layout,
    pub actual_exit_header: std::alloc::Layout,
}

/// Read-only observation of one elastic executor.
#[derive(Clone)]
pub struct ElasticExecutorObservation {
    pool: Arc<ElasticWorkerPool>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ElasticExecutorSnapshot {
    pub threads: u64,
    pub running_jobs: u64,
    pub spawn_failures: u64,
}

impl ElasticExecutorObservation {
    pub fn kind(&self) -> ExecutorKind {
        self.pool.kind
    }

    pub fn snapshot(&self) -> ElasticExecutorSnapshot {
        ElasticExecutorSnapshot {
            threads: self.pool.threads.load(Ordering::Relaxed),
            running_jobs: self.pool.running_jobs.load(Ordering::Relaxed),
            spawn_failures: self.pool.spawn_failures.load(Ordering::Relaxed),
        }
    }
}

impl ElasticExecutorOwner {
    pub fn new(kind: ExecutorKind, thread_prefix: &'static str) -> Self {
        Self::with_keepalive(kind, thread_prefix, ELASTIC_IDLE_KEEPALIVE)
    }

    fn with_keepalive(
        kind: ExecutorKind,
        thread_prefix: &'static str,
        keepalive: Duration,
    ) -> Self {
        Self {
            pool: Arc::new(ElasticWorkerPool::new(kind, thread_prefix, keepalive)),
        }
    }

    pub fn executor(&self) -> ElasticExecutor {
        ElasticExecutor {
            pool: self.pool.clone(),
        }
    }

    pub fn observation(&self) -> ElasticExecutorObservation {
        ElasticExecutorObservation {
            pool: self.pool.clone(),
        }
    }

    /// Stops new CPU work and observes every accepted planning worker.
    pub async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
        self.pool.shutdown_until(deadline).await
    }

    /// Closes CPU admission when the role has committed to process exit.
    pub fn request_shutdown_for_process_exit(&self) {
        self.pool.request_close();
    }
}

impl Drop for ElasticExecutorOwner {
    fn drop(&mut self) {
        self.pool.request_close();
    }
}

impl ElasticExecutor {
    pub fn claim_worker(&self) -> Result<WorkerClaim, WorkerClaimError> {
        self.pool.claim()
    }

    pub fn original_submitter<O: ExecutorOriginalJob>(&self) -> OriginalJobSubmitter<O> {
        OriginalJobSubmitter {
            executor: self.clone(),
            _original: std::marker::PhantomData,
        }
    }

    pub fn start_job<T, F>(&self, work: F) -> Result<ExecutorJobReceipt<T>, ElasticPublishRefusal>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let claim = self.claim_worker().map_err(ElasticPublishRefusal::Claim)?;
        self.start_claimed_job(claim, work)
    }

    pub fn start_claimed_job<T, F>(
        &self,
        mut claim: WorkerClaim,
        work: F,
    ) -> Result<ExecutorJobReceipt<T>, ElasticPublishRefusal>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let mut receipt = None;
        let prepared = self
            .prepare_job_in(work, None, &mut receipt)
            .expect("the original receipt slot is empty");
        self.publish_claimed_in(&mut claim, &mut Some(prepared))?
            .notify();
        Ok(receipt.expect("job preparation installed its original receipt"))
    }

    pub async fn run_job<T, F>(&self, work: F) -> Result<T, ExecutorRunError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let mut receipt = self.start_job(work).map_err(ExecutorRunError::Submission)?;
        std::future::poll_fn(|cx| receipt.poll_result(cx))
            .await
            .map_err(ExecutorRunError::Job)
    }

    pub async fn run_cancellable_job<T, F>(
        &self,
        cancellation: QueryCancellationView,
        work: F,
    ) -> Result<T, ExecutorRunError>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        if let Some(reason) = cancellation.reason() {
            return Err(ExecutorRunError::Cancelled(reason));
        }
        let claim = self
            .claim_worker()
            .map_err(|error| ExecutorRunError::Submission(ElasticPublishRefusal::Claim(error)))?;
        if let Some(reason) = cancellation.reason() {
            return Err(ExecutorRunError::Cancelled(reason));
        }
        let worker_control = cancellation.clone();
        let mut receipt = self
            .start_claimed_job(claim, move || {
                worker_control.reason().map_or_else(|| Ok(work()), Err)
            })
            .map_err(ExecutorRunError::Submission)?;
        tokio::select! {
            biased;
            reason = cancellation.cancelled() => Err(ExecutorRunError::Cancelled(reason)),
            result = std::future::poll_fn(|cx| receipt.poll_result(cx)) => {
                result.map_err(ExecutorRunError::Job)?.map_err(ExecutorRunError::Cancelled)
            }
        }
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn fail_next_thread_spawn_for_test(&self, error: std::io::Error) {
        *self.pool.next_spawn_error.lock().unwrap() = Some(error);
    }
}

impl CoordinatorCpuExecutorOwner {
    pub fn try_new(config: CoordinatorCpuExecutorConfig) -> Result<Self, String> {
        let owner = BoundedWorkerOwner::try_new(BoundedWorkerConfig::new(
            config.worker_threads(),
            config.queue_capacity(),
        ))
        .map_err(|error| format!("open query blocking executor: {error}"))?;
        let executor = CoordinatorCpuExecutor {
            handle: owner.handle(),
        };
        Ok(Self { owner, executor })
    }

    /// Trusted first-party composition only. The one supported kind is the
    /// reviewed FA InternalResultClosedFactory, never a generic FnOnce claim
    /// of finite behavior. The original queue author fences all old raw views.
    pub fn bind_internal_result_closed_factory_for_composition<I, C, T, F>(
        &mut self,
        _factory: fn(I, C) -> F,
    ) -> Result<
        novarocks_workload_control::joint_admission::InternalResultClosedFactoryDescriptor,
        novarocks_workload_control::WorkError,
    >
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let physical_queue_bytes = bounded_worker::queue_record_layout::<CpuResult>()
            .size()
            .checked_add(CoordinatorCpuExecutor::preserving_call_layout::<T, F>().size())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .and_then(std::num::NonZeroU64::new)
            .ok_or(novarocks_workload_control::WorkError::ArithmeticOverflow)?;
        self.executor
            .handle
            .bind_internal_result_closed_factory_for_composition(
                preserving_call_type::<T, F>(),
                physical_queue_bytes,
            )
    }

    pub fn executor(&self) -> CoordinatorCpuExecutor {
        self.executor.clone()
    }

    /// Only already-joined failures are movable. Shutdown retains them on Err;
    /// the role owner must preserve or explicitly dispose this exact value.
    pub fn take_worker_failure(&mut self) -> Option<CpuWorkerRetirementFailure> {
        self.owner.take_worker_failure()
    }

    /// Stops admission and joins the same fixed worker set.
    pub async fn shutdown_until(&mut self, deadline: Instant) -> Result<(), String> {
        self.owner
            .shutdown_until(deadline)
            .await
            .map_err(|error| format!("shut down query blocking executor: {error}"))
    }

    /// Only process teardown may close this executor without waiting.
    pub fn request_shutdown_for_process_exit(&self) {
        self.owner.request_close();
    }
}

fn preserving_call<T, F>(work: F) -> impl FnOnce() -> CpuResult + Send + 'static
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    move || Box::new(work()) as CpuResult
}

fn preserving_call_type<T, F>() -> std::any::TypeId
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    fn output_type<I, O: 'static>(_: fn(I) -> O) -> std::any::TypeId {
        std::any::TypeId::of::<O>()
    }
    output_type(preserving_call::<T, F>)
}

impl CoordinatorCpuExecutor {
    /// The real same call factory's return layout, before allocating a job,
    /// channel, observer header or constructing any F. No single-capture ABI
    /// equivalence is assumed. Capture pointees remain the original author.
    pub fn preserving_call_layout<T, F>() -> std::alloc::Layout
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        fn output_layout<I, O>(_: fn(I) -> O) -> std::alloc::Layout {
            std::alloc::Layout::new::<O>()
        }
        output_layout(preserving_call::<T, F>)
    }

    /// Nonwaiting reservation in this exact original physical queue. A full
    /// queue is ordinary backpressure, independent of logical result retention.
    #[cfg(test)]
    pub fn try_reserve(&self) -> Result<CpuQueueReservation, CpuQueueReserveRefusal> {
        if self.handle.closed_factory_descriptor().is_some() {
            return Err(CpuQueueReserveRefusal::FactoryMismatch);
        }
        self.handle
            .try_reserve()
            .map(|inner| CpuQueueReservation { inner })
    }

    /// Await space in this exact original physical queue without constructing
    /// or taking the caller's input. Dropping the future withdraws its wait.
    /// Registered finite factories require their separate bound entry point.
    #[cfg(test)]
    pub async fn reserve(&self) -> Result<CpuQueueReservation, CpuQueueReserveRefusal> {
        if self.handle.closed_factory_descriptor().is_some() {
            return Err(CpuQueueReserveRefusal::FactoryMismatch);
        }
        let inner = self.handle.reserve().await?;
        if self.handle.closed_factory_descriptor().is_some() {
            return Err(CpuQueueReserveRefusal::FactoryMismatch);
        }
        Ok(CpuQueueReservation { inner })
    }

    /// Await space in the original physical queue without constructing a job.
    /// The caller retains its input and the original control authorities.
    /// Factory identity is checked both before and after the wait.
    pub async fn reserve_internal_result_closed_factory(
        &self,
        binding: &novarocks_workload_control::joint_admission::InternalCpuFactoryBinding,
        cancellation: Option<QueryCancellationView>,
        deadline: Option<Instant>,
    ) -> Result<CpuQueueReservation, CpuQueueWaitError> {
        let matches = || {
            self.handle
                .closed_factory_descriptor()
                .is_some_and(|descriptor| binding.matches_descriptor(&descriptor))
        };
        if !matches() {
            return Err(CpuQueueWaitError::FactoryMismatch);
        }
        let inner = self
            .handle
            .reserve_controlled(queue_slots::QueueWaitControl {
                cancellation,
                deadline: deadline.map(Into::into),
            })
            .await?;
        if !matches() {
            return Err(CpuQueueWaitError::FactoryMismatch);
        }
        Ok(CpuQueueReservation { inner })
    }

    /// Selects a named original on this ordinary executor. This is a typed
    /// call/pool check only; the role/Action must first install its stable
    /// strong receiver and validate the selected provider/purpose separately.
    #[cfg(test)]
    pub fn original_executor<O: ExecutorOriginalJob>(
        &self,
    ) -> Result<FixtureQueueOriginalSubmitter<O>, CpuQueueReserveRefusal> {
        if self.handle.closed_factory_descriptor().is_some() {
            return Err(CpuQueueReserveRefusal::FactoryMismatch);
        }
        Ok(FixtureQueueOriginalSubmitter {
            executor: self.clone(),
            _original: std::marker::PhantomData,
        })
    }

    /// The original caller supplies an empty stable receipt slot before any
    /// queue publication. Refusing a nonempty slot or foreign accepted reservation returns the untouched F.
    /// Invoke only after original admission pays this actual call/frame/input.
    pub fn prepare_preserving_in<T, F>(
        &self,
        physical: &mut novarocks_workload_control::joint_admission::JointLocalGrant<
            CpuQueueReservation,
        >,
        work: F,
        receipt: &mut Option<ExecutorJobReceipt<T>>,
    ) -> Result<CpuQueuePreparedJob, CpuQueuePrepareRefusal<F>>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let factory_matches = match self.handle.closed_factory_descriptor() {
            Some(descriptor) => physical.matches_internal_result_closed_factory(&descriptor),
            None => !physical.is_internal_result_closed_factory(),
        };
        let reason = if !factory_matches
            || !self
                .handle
                .accepts_call_type(preserving_call_type::<T, F>())
        {
            Some(CpuQueuePublishRefusal::FactoryMismatch)
        } else if receipt.is_some() {
            Some(CpuQueuePublishRefusal::Empty)
        } else if !self.handle.same_pool(&physical.physical_mut().inner) {
            Some(CpuQueuePublishRefusal::ForeignPool)
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(CpuQueuePrepareRefusal { reason, work });
        }
        let (prepared, original, exit) = self
            .handle
            .prepare(BoundedWorkerJob::new(preserving_call(work)));
        *receipt = Some(ExecutorJobReceipt {
            result: Some(original.receiver),
            exit,
            _result: std::marker::PhantomData,
        });
        Ok(CpuQueuePreparedJob {
            inner: Some(prepared),
        })
    }

    /// Move only the same accepted grant and prepared call into the original
    /// row. All refusal paths leave both original slots populated/unexecuted.
    /// The same receipt must remain in its original stable caller through exit.
    /// ```compile_fail
    /// use novarocks_query::cpu::{CoordinatorCpuExecutor,
    ///     CpuQueueReservation, CpuQueuePreparedJob};
    /// fn raw_is_not_a_grant(executor: &CoordinatorCpuExecutor,
    ///     mut raw: Option<CpuQueueReservation>,
    ///     mut job: Option<CpuQueuePreparedJob>) {
    ///     executor.publish_joint_in(&mut raw, &mut job);
    /// }
    /// ```
    pub fn publish_joint_in(
        &self,
        physical: &mut Option<
            novarocks_workload_control::joint_admission::JointLocalGrant<CpuQueueReservation>,
        >,
        prepared: &mut Option<CpuQueuePreparedJob>,
    ) -> Result<CpuQueuePublication, CpuQueuePublishRefusal> {
        // Borrow the original prepared field without allocating an adapter.
        let Some(original) = prepared.as_mut() else {
            return Err(CpuQueuePublishRefusal::Empty);
        };
        self.handle
            .publish_joint_in(&mut original.inner, physical)
            .map(|inner| {
                prepared.take();
                CpuQueuePublication { inner }
            })
    }

    pub fn queue_geometry(
        &self,
    ) -> Result<
        CpuQueueGeometry,
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError,
    > {
        Self::queue_geometry_for_composition()
    }

    /// Pure requested layouts of the original queue types. No pool is opened,
    /// reserved, or certified finite by reading this value.
    pub fn queue_geometry_for_composition() -> Result<
        CpuQueueGeometry,
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError,
    > {
        Ok(CpuQueueGeometry {
            reservation_inline: std::alloc::Layout::new::<CpuQueueReservation>(),
            prepared_inline: std::alloc::Layout::new::<CpuQueuePreparedJob>(),
            receipt_inline: std::alloc::Layout::new::<ExecutorJobReceipt<()>>(),
            publication_inline: std::alloc::Layout::new::<CpuQueuePublication>(),
            queue_record_inline: bounded_worker::queue_record_layout::<CpuResult>(),
            worker_entry_inline: bounded_worker::worker_entry_layout(),
            retirement_failure_box: std::alloc::Layout::new::<
                bounded_worker::WorkerRetirementFailure,
            >(),
            actual_exit_header: novarocks_scalar_types::owned_resources::layout::arc_layout(
                std::alloc::Layout::new::<bounded_worker::BoundedWorkerActualExit>(),
            )?,
        })
    }

    /// Original installed physical geometry, for composition checks. Reading
    /// this declaration does not reserve a worker or a waiting queue position.
    pub fn configured_capacity(&self) -> CoordinatorCpuExecutorConfig {
        let snapshot = self.handle.snapshot();
        CoordinatorCpuExecutorConfig::new(
            NonZeroUsize::new(snapshot.worker_threads).expect("installed worker geometry"),
            NonZeroUsize::new(snapshot.queue_capacity).expect("installed queue geometry"),
        )
    }

    /// Runs one already-classified command edge after bounded admission.
    ///
    /// This is intentionally not a generic statement runner: callers must
    /// keep parser admission, CPU compilation, protocol delivery, and every
    /// adapter-owned synchronous effect in separate closures.
    pub async fn execute<T, F>(&self, work: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        // Legacy callers retain their original String-only surface. New owners
        // which must keep opaque causes use the preserving method below.
        self.execute_preserving(work)
            .await
            .map_err(|error| match &error {
                ExecutorJobFailure::SubmissionClosed | ExecutorJobFailure::InvalidResultType(_) => {
                    error.to_string()
                }
                _ => format!("query blocking worker failed: {error}"),
            })
    }

    /// Uses the same original queue, workers and receipt. Cancellation of a
    /// waiter is not completion; preserving callers retain and await this F.
    pub async fn execute_preserving<T, F>(&self, work: F) -> Result<T, ExecutorJobFailure>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.execute_preserving_controlled(None, None, work).await
    }

    pub async fn execute_preserving_controlled<T, F>(
        &self,
        cancellation: Option<QueryCancellationView>,
        deadline: Option<Instant>,
        work: F,
    ) -> Result<T, ExecutorJobFailure>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let receipt = self
            .handle
            .submit_controlled(
                BoundedWorkerJob::new(preserving_call(work)),
                queue_slots::QueueWaitControl {
                    cancellation,
                    deadline: deadline.map(Into::into),
                },
            )
            .await
            .map_err(|refused| {
                // The original unexecuted input exits here, outside queue locks.
                drop(refused.into_job());
                ExecutorJobFailure::SubmissionClosed
            })?;
        receipt
            .complete()
            .await?
            .downcast::<T>()
            .map(|result| *result)
            .map_err(|original| {
                ExecutorJobFailure::InvalidResultType(ExecutorFailurePayload::new(original))
            })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroUsize,
        sync::{
            Arc, Condvar, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use crate::cancellation::{QueryCancellationReason, QueryCancellationSource};

    use super::{
        CoordinatorCpuExecutorConfig, CoordinatorCpuExecutorOwner, DispatchExecutorOwner,
        ElasticExecutor, ElasticExecutorOwner, ElasticPublishRefusal, ExecutorKind,
        ExecutorRunError,
    };

    fn executor(keepalive: Duration) -> ElasticExecutorOwner {
        ElasticExecutorOwner::with_keepalive(
            ExecutorKind::Dispatcher,
            "dispatcher-query",
            keepalive,
        )
    }

    #[tokio::test]
    async fn planning_worker_compiles_branching_recursive_union() {
        use novarocks_sql::compiler::{
            SessionOptimizerSettings, SqlAnalyzeRequest, SqlCatalogSnapshot, SqlCompileControl,
            SqlCompileIntent, SqlCompiler, SqlOptimizeRequest, SqlPlanningEnvironment,
            SqlSessionContext, SqlStatementInput, builtin_sql_function_catalog,
        };
        use novarocks_sql::planning::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
        use novarocks_sql::planning::dml::DmlStatisticsSnapshot;

        struct EmptyCatalog;
        impl PlannerTableProvider for EmptyCatalog {
            fn resolve_table_for_analysis(
                &self,
                _: Option<&str>,
                _: &str,
                _: &str,
            ) -> Result<ResolvedAnalyzerTable, String> {
                Err("recursive sequence has no external table".into())
            }
        }
        impl SqlCatalogSnapshot for EmptyCatalog {
            fn planner_table_provider(&self) -> &dyn PlannerTableProvider {
                self
            }
        }

        let mut owner = DispatchExecutorOwner::new();
        owner
            .executor()
            .submitter()
            .run_job(|| {
                assert!(std::thread::current().name().unwrap().starts_with("dispatcher-query-"));
                let request = SqlAnalyzeRequest::new(
                    SqlStatementInput::parsed_query(crate::completed_plan_fixture::parse_query(
                        "WITH RECURSIVE numbers AS (\n                        SELECT CAST(1 AS BIGINT) AS n, CAST(1 AS BIGINT) AS category\n                        UNION SELECT n + 1, 1 FROM numbers WHERE n < 5\n                        UNION SELECT n, 2 FROM numbers\n                    ) SELECT DISTINCT n, category\n                      FROM numbers ORDER BY n, category",
                    )),
                    SqlCompileIntent::Query,
                    SqlSessionContext {
                        // Three recursive rounds and the probe preserve the original five-level fixture.
                        sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default()
                            .with_recursive_cte_max_depth(3),
                        current_catalog: None,
                        current_database: "default".into(),
                        optimizer_settings: SessionOptimizerSettings::default(),
                    },
                    SqlPlanningEnvironment::Distributed,
                    &EmptyCatalog,
                    builtin_sql_function_catalog(),
                    novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
                    None,
                    crate::completed_plan_fixture::test_constant_policy(),
                    SqlCompileControl::unbounded(),
                );
                let pending = SqlCompiler::analyze(request)
                    .expect("analyze recursive UNION")
                    .into_pending()
                    .expect("recursive UNION requires optimization");
                SqlCompiler::optimize(SqlOptimizeRequest::new(
                    pending,
                    &DmlStatisticsSnapshot::empty(),
                    SqlCompileControl::unbounded(),
                ))
                .expect("optimize recursive UNION on the production planning worker");
            })
            .await
            .expect("planning worker returns without aborting the process");
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .expect("planning worker actually exits");
    }

    #[test]
    fn shutdown_retains_a_start_until_its_real_worker_join_is_published_and_observed() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let mut owner = executor(Duration::from_secs(1));
        let pool = Arc::clone(&owner.pool);
        std::thread::scope(|scope| {
            let (at_spawn, spawn_reached) = std::sync::mpsc::sync_channel(1);
            let (allow_spawn, spawn_allowed) = std::sync::mpsc::sync_channel(0);
            let (exited, worker_exited) = std::sync::mpsc::sync_channel(1);
            let (allow_registration, registration_allowed) = std::sync::mpsc::sync_channel(0);
            let submitter = scope.spawn(move || {
                let claim = pool
                    .claim_with_spawn_gates(
                        move || {
                            at_spawn.send(()).unwrap();
                            spawn_allowed.recv_timeout(Duration::from_secs(5)).unwrap();
                        },
                        move |join| {
                            let deadline = Instant::now() + Duration::from_secs(5);
                            while !join.is_finished() {
                                assert!(Instant::now() < deadline, "original worker did not exit");
                                std::thread::yield_now();
                            }
                            exited.send(()).unwrap();
                            registration_allowed
                                .recv_timeout(Duration::from_secs(5))
                                .unwrap();
                        },
                    )
                    .unwrap();
                ElasticExecutor { pool }.start_claimed_job(claim, || {
                    panic!("shutdown won before publication");
                })
            });
            spawn_reached.recv_timeout(Duration::from_secs(5)).unwrap();
            let before = owner.pool.snapshot();
            assert_eq!(before.unjoined_starts, 1);
            assert_eq!(before.joins, 0);
            let first =
                runtime.block_on(owner.shutdown_until(Instant::now() + Duration::from_millis(20)));
            assert!(
                first.is_err(),
                "the registered start still owes its original join"
            );

            allow_spawn.send(()).unwrap();
            worker_exited.recv_timeout(Duration::from_secs(5)).unwrap();
            let unpublished_exit = owner.pool.snapshot();
            assert_eq!(unpublished_exit.workers, 0);
            assert_eq!(unpublished_exit.joins, 0);
            assert_eq!(unpublished_exit.unjoined_starts, 1);
            let exited_but_unjoined =
                runtime.block_on(owner.shutdown_until(Instant::now() + Duration::from_millis(20)));
            assert!(
                exited_but_unjoined.is_err(),
                "actual exit still owes its original join"
            );

            allow_registration.send(()).unwrap();
            assert!(matches!(
                submitter.join().unwrap(),
                Err(ElasticPublishRefusal::Claim(
                    super::WorkerClaimError::Closed(_)
                ))
            ));
            let (at_join, join_reached) = std::sync::mpsc::sync_channel(1);
            let (allow_join, join_allowed) = std::sync::mpsc::sync_channel(0);
            let joining_pool = Arc::clone(&owner.pool);
            let reaper = scope.spawn(move || {
                joining_pool.reap_finished_with_join_gate(|join| {
                    assert!(join.is_finished());
                    at_join.send(()).unwrap();
                    join_allowed.recv_timeout(Duration::from_secs(5)).unwrap();
                });
            });
            join_reached.recv_timeout(Duration::from_secs(5)).unwrap();
            let joining = owner.pool.snapshot();
            assert_eq!(joining.joins, 0);
            assert_eq!(joining.workers, 0);
            assert_eq!(joining.unjoined_starts, 1);
            let taken_but_unjoined =
                runtime.block_on(owner.shutdown_until(Instant::now() + Duration::from_millis(20)));
            assert!(
                taken_but_unjoined.is_err(),
                "the original join is still in progress"
            );
            allow_join.send(()).unwrap();
            reaper.join().unwrap();
            runtime
                .block_on(owner.shutdown_until(Instant::now() + Duration::from_secs(5)))
                .unwrap();
            let joined = owner.pool.snapshot();
            assert_eq!(joined.unjoined_starts, 0);
            assert_eq!(joined.workers, 0);
            assert_eq!(joined.joins, 0);
        });
    }

    #[tokio::test]
    async fn elastic_cpu_workers_expand_for_every_admitted_job() {
        let mut owner = executor(Duration::from_secs(1));
        let executor = owner.executor();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let active = Arc::new(AtomicUsize::new(0));
        let mut work = Vec::new();
        for value in 0..4 {
            let gate = Arc::clone(&gate);
            let active = Arc::clone(&active);
            let executor = executor.clone();
            #[expect(
                clippy::disallowed_methods,
                reason = "This test owns and joins its concurrent probe so the original CPU job and worker exit can be checked independently."
            )]
            work.push(tokio::spawn(async move {
                executor
                    .run_job(move || {
                        active.fetch_add(1, Ordering::SeqCst);
                        let (lock, ready) = &*gate;
                        let mut open = lock.lock().expect("gate lock");
                        while !*open {
                            open = ready.wait(open).expect("gate wait");
                        }
                        value
                    })
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while active.load(Ordering::SeqCst) != 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all admitted planning jobs started without a fixed queue");
        assert_eq!(executor.pool.snapshot().running, 4);

        let (lock, ready) = &*gate;
        *lock.lock().expect("gate lock") = true;
        ready.notify_all();
        for (expected, work) in work.into_iter().enumerate() {
            assert_eq!(work.await.expect("join").expect("run"), expected);
        }
        drop(executor);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .expect("shut down CPU workers");
    }

    #[tokio::test]
    async fn elastic_cpu_worker_reuses_idle_thread_and_reclaims_it_after_keepalive() {
        let mut owner = executor(Duration::from_millis(20));
        let executor = owner.executor();
        let first = executor
            .run_job(|| std::thread::current().id())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while executor.pool.snapshot().idle != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("first worker did not become idle");
        let second = executor
            .run_job(|| std::thread::current().id())
            .await
            .unwrap();
        assert_eq!(first, second);
        tokio::time::timeout(Duration::from_secs(1), async {
            while executor.pool.snapshot().workers != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("idle worker was not reclaimed");
        drop(executor);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .expect("shut down reclaimed CPU workers");
    }

    #[tokio::test]
    async fn dispatch_executor_starts_the_job_needed_by_its_running_worker() {
        let mut owner = DispatchExecutorOwner::new();
        let dispatch = owner.executor();
        let submit = dispatch.submitter();
        let (entered, running) = tokio::sync::oneshot::channel();
        let (finished, progress) = std::sync::mpsc::sync_channel(1);
        let mut first = submit
            .start_job(move || {
                entered.send(std::thread::current().id()).unwrap();
                progress.recv_timeout(Duration::from_secs(5)).unwrap()
            })
            .unwrap();
        let first_thread = tokio::time::timeout(Duration::from_secs(5), running)
            .await
            .unwrap()
            .unwrap();
        let mut second = submit
            .start_job(move || {
                let second_thread = std::thread::current().id();
                finished.send(second_thread).unwrap();
                second_thread
            })
            .unwrap();
        let second_thread = std::future::poll_fn(|cx| second.poll_result(cx))
            .await
            .unwrap();
        assert_ne!(first_thread, second_thread);
        assert_eq!(
            std::future::poll_fn(|cx| first.poll_result(cx))
                .await
                .unwrap(),
            second_thread
        );
        std::future::poll_fn(|cx| first.poll_actual_exit(cx))
            .await
            .unwrap();
        std::future::poll_fn(|cx| second.poll_actual_exit(cx))
            .await
            .unwrap();
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn panicked_planning_job_reports_failure_and_worker_remains_available() {
        let mut owner = executor(Duration::from_secs(1));
        let executor = owner.executor();
        let error = executor
            .run_job::<(), _>(|| std::panic::panic_any(42_u8))
            .await
            .expect_err("panic must reach the submitting query");
        assert!(matches!(error, ExecutorRunError::Job(cause) if cause.original_payload_is::<u8>()));
        assert_eq!(executor.run_job(|| 7_u8).await.unwrap(), 7);
        drop(executor);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .expect("shut down replacement CPU worker");
    }

    #[tokio::test]
    async fn cancellation_releases_the_waiter_without_claiming_running_work_stopped() {
        let mut owner = executor(Duration::from_secs(1));
        let executor = owner.executor();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let cancellation = QueryCancellationSource::new();
        let ran = Arc::new(AtomicUsize::new(0));
        #[expect(
            clippy::disallowed_methods,
            reason = "This test owns and joins its concurrent probe so the original CPU job and worker exit can be checked independently."
        )]
        let running = tokio::spawn({
            let executor = executor.clone();
            let gate = Arc::clone(&gate);
            let cancellation = cancellation.view();
            let ran = Arc::clone(&ran);
            async move {
                executor
                    .run_cancellable_job(cancellation, move || {
                        ran.fetch_add(1, Ordering::SeqCst);
                        let (lock, ready) = &*gate;
                        let mut open = lock.lock().expect("gate lock");
                        while !*open {
                            open = ready.wait(open).expect("gate wait");
                        }
                    })
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while ran.load(Ordering::SeqCst) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("planning closure did not start");
        assert_eq!(
            cancellation.request(QueryCancellationReason::ClientDisconnected),
            crate::cancellation::QueryCancellationRequestResult::Requested
        );
        assert!(matches!(
            running.await.expect("planning task"),
            Err(ExecutorRunError::Cancelled(
                QueryCancellationReason::ClientDisconnected
            ))
        ));
        assert_eq!(executor.pool.snapshot().running, 1);

        let (lock, ready) = &*gate;
        *lock.lock().expect("gate lock") = true;
        ready.notify_all();
        tokio::time::timeout(Duration::from_secs(1), async {
            while executor.pool.snapshot().running != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual planning work did not exit");
        drop(executor);
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .expect("shut down CPU workers");
    }

    #[tokio::test]
    async fn fixed_blocking_workers_bound_concurrent_work() {
        let owner = CoordinatorCpuExecutorOwner::try_new(CoordinatorCpuExecutorConfig::new(
            NonZeroUsize::new(1).expect("nonzero workers"),
            NonZeroUsize::new(2).expect("nonzero queue"),
        ))
        .expect("open blocking executor");
        let executor = owner.executor();
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let mut work = Vec::new();
        for value in 0..2 {
            let gate = Arc::clone(&gate);
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let executor = executor.clone();
            #[expect(
                clippy::disallowed_methods,
                reason = "This test owns and joins its concurrent probe so the original CPU job and worker exit can be checked independently."
            )]
            work.push(tokio::spawn(async move {
                executor
                    .execute(move || {
                        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(current, Ordering::SeqCst);
                        let (lock, ready) = &*gate;
                        let mut open = lock.lock().expect("gate lock");
                        while !*open {
                            open = ready.wait(open).expect("gate wait");
                        }
                        active.fetch_sub(1, Ordering::SeqCst);
                        value
                    })
                    .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while active.load(Ordering::SeqCst) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("one fixed blocking worker started");
        let (lock, ready) = &*gate;
        *lock.lock().expect("gate lock") = true;
        ready.notify_all();
        for (expected, work) in work.into_iter().enumerate() {
            assert_eq!(work.await.expect("join").expect("run"), expected);
        }
        assert_eq!(peak.load(Ordering::SeqCst), 1);
        drop(executor);
        let mut owner = owner;
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(1))
            .await
            .expect("shut down blocking workers");
    }
}

#[cfg(test)]
mod joint_queue_tests {
    use super::*;
    use novarocks_resource_contract::SharedDependency;
    use novarocks_workload_control::joint_admission::*;
    use novarocks_workload_control::{
        ControlStorageConfig, WorkClass, WorkOwner, WorkRequest, WorkloadConfig, WorkloadControl,
    };
    use std::{
        future::{Future, poll_fn},
        pin::Pin,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
        task::{Context, Poll, Wake, Waker},
    };

    #[tokio::test(flavor = "current_thread")]
    async fn closed_factory_queue_wait_wakes_on_original_capacity_and_withdraws_on_cancel() {
        struct QueueWake(AtomicBool);
        impl Wake for QueueWake {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let mut owner = CoordinatorCpuExecutorOwner::try_new(CoordinatorCpuExecutorConfig::new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        ))
        .unwrap();
        let descriptor = owner
            .bind_internal_result_closed_factory_for_composition(fixture_closed_work)
            .unwrap();
        let executor = owner.executor();
        assert!(matches!(
            executor.reserve().await,
            Err(CpuQueueReserveRefusal::FactoryMismatch)
        ));
        let mut control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        let binding = control
            .bind_internal_result_closed_factory_for_composition(descriptor)
            .unwrap();
        let held = executor
            .reserve_internal_result_closed_factory(&binding, None, None)
            .await
            .unwrap();
        let wake = Arc::new(QueueWake(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let mut cancelled =
            Box::pin(executor.reserve_internal_result_closed_factory(&binding, None, None));
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        drop(cancelled);
        let mut waiting =
            Box::pin(executor.reserve_internal_result_closed_factory(&binding, None, None));
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert_eq!(executor.handle.snapshot().queued, 0);
        assert_eq!(executor.handle.snapshot().running, 0);
        drop(held);
        assert!(wake.0.load(Ordering::SeqCst));
        let Poll::Ready(Ok(acquired)) = waiting.as_mut().poll(&mut cx) else {
            panic!("original queue capacity must wake its surviving waiter")
        };
        drop(waiting);
        drop(acquired);

        let held = executor
            .reserve_internal_result_closed_factory(&binding, None, None)
            .await
            .unwrap();
        let mut waiting =
            Box::pin(executor.reserve_internal_result_closed_factory(&binding, None, None));
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        owner.request_shutdown_for_process_exit();
        assert!(matches!(
            waiting.as_mut().poll(&mut cx),
            Poll::Ready(Err(super::CpuQueueWaitError::Closed))
        ));
        drop(waiting);
        drop(held);
        shutdown(&mut owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_queue_wait_preserves_input_and_withdraws_before_original_capacity_reuse() {
        struct QueueWake(AtomicBool);
        impl Wake for QueueWake {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let (mut owner, executor) = worker();
        let mut held: Vec<_> = (0..3).map(|_| executor.try_reserve().unwrap()).collect();
        assert!(matches!(
            executor.try_reserve(),
            Err(CpuQueueReserveRefusal::Full)
        ));
        let drops = Arc::new(AtomicUsize::new(0));
        let input = Some(Box::new(DropCount(Arc::clone(&drops))));
        let input_pointer = input.as_deref().unwrap() as *const DropCount;
        let wake = Arc::new(QueueWake(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let mut cancelled = Box::pin(executor.reserve());
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        drop(cancelled);
        drop(held.pop().unwrap());
        // A cancelled semaphore waiter must not consume newly available space.
        held.push(executor.try_reserve().unwrap());
        wake.0.store(false, Ordering::SeqCst);
        let mut waiting = Box::pin(executor.reserve());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert!(!wake.0.load(Ordering::SeqCst));
        assert_eq!(input.as_deref().unwrap() as *const DropCount, input_pointer);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert_eq!(executor.handle.snapshot().queued, 0);
        assert_eq!(executor.handle.snapshot().running, 0);
        drop(held.pop().unwrap());
        assert!(wake.0.load(Ordering::SeqCst));
        let Poll::Ready(Ok(acquired)) = waiting.as_mut().poll(&mut cx) else {
            panic!("the same ordinary waiter must acquire the original released slot")
        };
        drop(waiting);
        assert!(matches!(
            executor.try_reserve(),
            Err(CpuQueueReserveRefusal::Full)
        ));
        assert_eq!(input.as_deref().unwrap() as *const DropCount, input_pointer);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert_eq!(executor.handle.snapshot().queued, 0);
        assert_eq!(executor.handle.snapshot().running, 0);
        drop(acquired);
        drop(held);
        drop(input);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        shutdown(&mut owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_queue_close_wakes_pending_reservation_without_creating_work() {
        struct QueueWake(AtomicBool);
        impl Wake for QueueWake {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let (mut owner, executor) = worker();
        let held: Vec<_> = (0..3).map(|_| executor.try_reserve().unwrap()).collect();
        let wake = Arc::new(QueueWake(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let mut waiting = Box::pin(executor.reserve());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert!(!wake.0.load(Ordering::SeqCst));
        owner.request_shutdown_for_process_exit();
        assert!(wake.0.load(Ordering::SeqCst));
        assert!(matches!(
            waiting.as_mut().poll(&mut cx),
            Poll::Ready(Err(CpuQueueReserveRefusal::Closed))
        ));
        assert_eq!(executor.handle.snapshot().queued, 0);
        assert_eq!(executor.handle.snapshot().running, 0);
        drop(waiting);
        drop(held);
        shutdown(&mut owner).await;
    }

    struct OrdinaryOriginal {
        input: String,
        address: usize,
        runs: AtomicUsize,
        output: Mutex<Option<usize>>,
    }
    impl OrdinaryOriginal {
        fn new() -> Arc<Self> {
            let input = String::from("same private opening input");
            let address = input.as_ptr() as usize;
            Arc::new(Self {
                input,
                address,
                runs: AtomicUsize::new(0),
                output: Mutex::new(None),
            })
        }
    }
    impl ExecutorOriginalJob for OrdinaryOriginal {
        fn run_original(&self) {
            assert_eq!(self.input.as_ptr() as usize, self.address);
            assert_eq!(self.runs.fetch_add(1, Ordering::SeqCst), 0);
            *self.output.lock().unwrap() = Some(self.input.len());
        }
    }
    struct OtherOrdinaryOriginal;
    impl ExecutorOriginalJob for OtherOrdinaryOriginal {
        fn run_original(&self) {
            panic!("foreign purpose must not execute");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_original_full_wait_cancels_without_moving_input_then_same_queue_runs_once() {
        let (mut owner, executor) = worker();
        let port = executor.original_executor::<OrdinaryOriginal>().unwrap();
        let original = OrdinaryOriginal::new(); // stable original receiver, outside each waiting F
        let pointer = Arc::as_ptr(&original);
        let mut held: Vec<_> = (0..3).map(|_| executor.try_reserve().unwrap()).collect();
        let mut waiting = Box::pin(port.reserve());
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(waiting); // withdraw only this queue waiter, not the original input
        assert_eq!(Arc::as_ptr(&original), pointer);
        assert_eq!(original.runs.load(Ordering::SeqCst), 0);
        drop(held.pop());
        let mut reservation = Some(port.reserve().await.unwrap());
        assert!(matches!(
            executor.try_reserve(),
            Err(CpuQueueReserveRefusal::Full)
        ));
        let mut receipt = None;
        let mut prepared = Some(
            port.prepare_in(reservation.as_ref().unwrap(), &original, &mut receipt)
                .unwrap(),
        );
        assert!(receipt.is_some());
        assert_eq!(executor.handle.snapshot().queued, 0);
        assert!(original.output.lock().unwrap().is_none());
        port.publish_in(&mut reservation, &mut prepared)
            .unwrap()
            .notify();
        assert!(reservation.is_none() && prepared.is_none());
        let mut receipt = receipt.unwrap();
        result(&mut receipt).await.unwrap();
        exited(&receipt).await.unwrap();
        assert_eq!(original.runs.load(Ordering::SeqCst), 1);
        assert_eq!(*original.output.lock().unwrap(), Some(original.input.len()));
        assert_eq!(Arc::as_ptr(&original), pointer);
        drop(held);
        shutdown(&mut owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_original_wait_uses_callers_absolute_deadline_without_publication() {
        let (mut owner, executor) = worker();
        let port = executor.original_executor::<OrdinaryOriginal>().unwrap();
        let original = OrdinaryOriginal::new();
        let held: Vec<_> = (0..3).map(|_| port.try_reserve().unwrap()).collect();
        let deadline = Instant::now() + Duration::from_millis(20);
        assert!(
            tokio::time::timeout_at(deadline.into(), port.reserve())
                .await
                .is_err()
        );
        assert_eq!(original.runs.load(Ordering::SeqCst), 0);
        assert!(original.output.lock().unwrap().is_none());
        assert_eq!(executor.handle.snapshot().queued, 0);
        drop(held);
        // The elapsed caller's wait did not retain a queue position.
        drop(port.try_reserve().unwrap());
        shutdown(&mut owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_original_stable_result_precedes_actual_exit_and_shutdown_keeps_same_worker() {
        let (mut owner, executor) = worker();
        let port = executor.original_executor::<OrdinaryOriginal>().unwrap();
        let original = OrdinaryOriginal::new();
        let mut reservation = Some(port.try_reserve().unwrap());
        let mut receipt = None;
        let mut prepared = Some(
            port.prepare_in(reservation.as_ref().unwrap(), &original, &mut receipt)
                .unwrap(),
        );
        let mut receipt = receipt.unwrap();
        let (entered, did_enter) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let wake = Waker::from(Arc::new(PausedWake {
            entered,
            release: Mutex::new(released),
            once: AtomicBool::new(false),
        }));
        assert!(
            receipt
                .poll_result(&mut Context::from_waker(&wake))
                .is_pending()
        );
        port.publish_in(&mut reservation, &mut prepared)
            .unwrap()
            .notify();
        receive(&did_enter).await;
        assert_eq!(*original.output.lock().unwrap(), Some(original.input.len()));
        result(&mut receipt).await.unwrap();
        assert!(
            receipt
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(executor.handle.snapshot().running, 1);
        // Pop has returned the original queue position, independently of exit.
        let held: Vec<_> = (0..3).map(|_| executor.try_reserve().unwrap()).collect();
        assert!(
            owner
                .shutdown_until(Instant::now() + Duration::from_millis(20))
                .await
                .is_err()
        );
        assert!(
            receipt
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(original.runs.load(Ordering::SeqCst), 1);
        release.send(()).unwrap();
        exited(&receipt).await.unwrap();
        drop(held);
        shutdown(&mut owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_original_foreign_pool_purpose_and_unpublished_close_preserve_receivers() {
        let (mut owner, executor) = worker();
        let (mut foreign_owner, foreign) = worker();
        let port = executor.original_executor::<OrdinaryOriginal>().unwrap();
        let wrong = executor
            .original_executor::<OtherOrdinaryOriginal>()
            .unwrap();
        let foreign = foreign.original_executor::<OrdinaryOriginal>().unwrap();
        let original = OrdinaryOriginal::new();
        let mut reservation = Some(port.try_reserve().unwrap());
        let mut receipt = None;
        assert_eq!(
            foreign
                .prepare_in(reservation.as_ref().unwrap(), &original, &mut receipt)
                .err(),
            Some(CpuQueuePublishRefusal::ForeignPool)
        );
        assert!(receipt.is_none());
        let mut prepared = Some(
            port.prepare_in(reservation.as_ref().unwrap(), &original, &mut receipt)
                .unwrap(),
        );
        assert_eq!(
            foreign.publish_in(&mut reservation, &mut prepared).err(),
            Some(CpuQueuePublishRefusal::ForeignPool)
        );
        assert_eq!(
            wrong.publish_in(&mut reservation, &mut prepared).err(),
            Some(CpuQueuePublishRefusal::FactoryMismatch)
        );
        assert!(reservation.is_some() && prepared.is_some() && receipt.is_some());
        owner.request_shutdown_for_process_exit();
        assert_eq!(
            port.publish_in(&mut reservation, &mut prepared).err(),
            Some(CpuQueuePublishRefusal::Closed)
        );
        assert!(reservation.is_some() && prepared.is_some());
        drop(prepared.take()); // normal never-published return, not worker actual exit
        drop(reservation.take());
        assert_eq!(original.runs.load(Ordering::SeqCst), 0);
        assert!(
            receipt
                .as_ref()
                .unwrap()
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        shutdown(&mut owner).await;
        shutdown(&mut foreign_owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_original_accepted_before_close_is_destroyed_on_same_worker_without_running() {
        let (mut owner, executor) = worker();
        let parked = park_all_legacy_workers(&executor).await;
        let port = executor.original_executor::<OrdinaryOriginal>().unwrap();
        let original = OrdinaryOriginal::new();
        let mut reservation = Some(port.try_reserve().unwrap());
        let mut receipt = None;
        let mut prepared = Some(
            port.prepare_in(reservation.as_ref().unwrap(), &original, &mut receipt)
                .unwrap(),
        );
        port.publish_in(&mut reservation, &mut prepared)
            .unwrap()
            .notify();
        assert_eq!(executor.handle.snapshot().queued, 1);
        owner.request_shutdown_for_process_exit();
        let mut receipt = receipt.unwrap();
        assert!(
            receipt
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        for release in parked {
            release.send(()).unwrap();
        }
        assert!(matches!(
            result(&mut receipt).await,
            Err(ExecutorJobFailure::ExecutorClosed)
        ));
        exited(&receipt).await.unwrap();
        assert_eq!(original.runs.load(Ordering::SeqCst), 0);
        assert!(original.output.lock().unwrap().is_none());
        shutdown(&mut owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_original_view_cannot_borrow_later_finite_factory_registration() {
        let (mut owner, executor) = worker();
        let port = executor.original_executor::<OrdinaryOriginal>().unwrap();
        owner
            .bind_internal_result_closed_factory_for_composition(fixture_closed_work)
            .unwrap();
        assert!(matches!(
            port.try_reserve(),
            Err(CpuQueueReserveRefusal::FactoryMismatch)
        ));
        assert!(matches!(
            port.reserve().await,
            Err(CpuQueueReserveRefusal::FactoryMismatch)
        ));
        assert!(matches!(
            executor.original_executor::<OrdinaryOriginal>(),
            Err(CpuQueueReserveRefusal::FactoryMismatch)
        ));
        shutdown(&mut owner).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ordinary_original_notification_panic_preserves_raw_cause_and_unproven_exit() {
        let (mut owner, executor) = worker();
        let parked = park_all_legacy_workers(&executor).await;
        let port = executor.original_executor::<OrdinaryOriginal>().unwrap();
        let original = OrdinaryOriginal::new();
        let mut reservation = Some(port.try_reserve().unwrap());
        let mut receipt = None;
        let mut prepared = Some(
            port.prepare_in(reservation.as_ref().unwrap(), &original, &mut receipt)
                .unwrap(),
        );
        let mut receipt = receipt.unwrap();
        let dropped = Arc::new(AtomicUsize::new(0));
        let wake = Waker::from(Arc::new(PanicOnceWake {
            armed: AtomicBool::new(true),
            dropped: Arc::clone(&dropped),
        }));
        assert!(
            receipt
                .poll_result(&mut Context::from_waker(&wake))
                .is_pending()
        );
        port.publish_in(&mut reservation, &mut prepared)
            .unwrap()
            .notify();
        for release in parked {
            release.send(()).unwrap();
        }
        assert_eq!(exited(&receipt).await, Err(JobExitFailure::FailedUnproven));
        result(&mut receipt).await.unwrap(); // stable business result does not erase notification failure
        let cause = receipt.actual_exit_failure().unwrap();
        assert!(cause.original_payload_is::<PanicTag>());
        assert!(
            owner
                .shutdown_until(Instant::now() + Duration::from_secs(5))
                .await
                .is_err()
        );
        let failure = owner.take_worker_failure().unwrap();
        assert!(failure.cause().unwrap().shares_original_with(&cause));
        assert_eq!(original.runs.load(Ordering::SeqCst), 1);
        drop(failure);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(receipt);
        drop(cause);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    fn joint_fixture() -> (WorkloadControl, JointAdmissionHandle, JointProgressDriver) {
        let fixture = joint_fixture_before_ready();
        fixture.0.mark_ready().unwrap();
        fixture
    }
    fn joint_fixture_before_ready() -> (WorkloadControl, JointAdmissionHandle, JointProgressDriver)
    {
        let count = 8;
        let storage = ControlStorageConfig::new(count, &[]);
        let control = WorkloadControl::try_new_counted(WorkloadConfig {
            root_limit: count,
            business_limit: count,
            query_concurrency_limit: count,
            scope_records_limit: count,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        let (handle, driver) = control
            .configure_responsibility(ResponsibilityConfig {
                work_per_turn: std::num::NonZeroUsize::new(7).unwrap(),
            })
            .unwrap();
        control.configure_control_storage(storage).unwrap();
        control
            .configure_result_capacity(novarocks_workload_control::ResultCapacityConfig::V1)
            .unwrap();
        (control, handle, driver)
    }

    fn drive(driver: &mut JointProgressDriver) {
        for _ in 0..10000 {
            if matches!(driver.step(), JointProgress::Idle(_)) {
                return;
            }
        }
        panic!("original proof driver failed to reach idle");
    }
    fn root(
        control: &WorkloadControl,
        driver: &mut JointProgressDriver,
    ) -> novarocks_workload_control::RootWork {
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        let mut proposal = scope.begin_control_binding().unwrap();
        proposal
            .push_dependency(&SharedDependency::LocalHost)
            .unwrap();
        proposal.end_change().unwrap();
        let mut admission = proposal.submit().unwrap();
        drive(driver);
        let Poll::Ready(Ok(mut batch)) =
            Pin::new(&mut admission).poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("control FirstBind");
        };
        batch
            .adjustment
            .as_mut()
            .unwrap()
            .install_control_scope_in(&scope)
            .unwrap()
            .notify();
        drop(batch);
        drive(driver);
        root
    }
    fn request(handle: &JointAdmissionHandle, owner: &WorkOwner) -> JointAdmission {
        let b = bounded_worker::queue_record_layout::<CpuResult>().size() as u64;
        let mut proposal = handle.begin_paid_proposal(owner).unwrap();
        proposal
            .begin_new(
                JointLane::Foreground,
                JointResources::ZERO
                    .with(JointResource::ClaimRecords, 1)
                    .with(JointResource::PhysicalQueueRecords, 1)
                    .with(JointResource::PhysicalQueueBytes, b),
            )
            .unwrap();
        proposal
            .push_dependency(&SharedDependency::LocalHost)
            .unwrap();
        proposal.end_change().unwrap();
        proposal.submit().unwrap()
    }
    fn accept(
        executor: &CoordinatorCpuExecutor,
        request: &mut JointAdmission,
        driver: &mut JointProgressDriver,
    ) -> JointLocalGrant<CpuQueueReservation> {
        drive(driver);
        let mut offer = match request.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("expected original finite offer"),
        };
        let mut original = Some(executor.try_reserve().unwrap());
        let mut stable = None;
        offer
            .accept_in(&mut original, &mut stable)
            .unwrap()
            .notify();
        stable.unwrap()
    }
    fn worker() -> (CoordinatorCpuExecutorOwner, CoordinatorCpuExecutor) {
        let owner = CoordinatorCpuExecutorOwner::try_new(CoordinatorCpuExecutorConfig::new(
            NonZeroUsize::new(3).unwrap(),
            NonZeroUsize::new(3).unwrap(),
        ))
        .unwrap();
        let executor = owner.executor();
        (owner, executor)
    }
    async fn result<T: Send + 'static>(
        receipt: &mut ExecutorJobReceipt<T>,
    ) -> Result<T, ExecutorJobFailure> {
        tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| receipt.poll_result(cx)),
        )
        .await
        .unwrap()
    }
    async fn exited<T: Send + 'static>(
        receipt: &ExecutorJobReceipt<T>,
    ) -> Result<(), JobExitFailure> {
        tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| receipt.poll_actual_exit(cx)),
        )
        .await
        .unwrap()
    }
    async fn receive<T>(receiver: &std::sync::mpsc::Receiver<T>) -> T {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match receiver.try_recv() {
                    Ok(value) => return value,
                    Err(std::sync::mpsc::TryRecvError::Empty) => tokio::task::yield_now().await,
                    Err(error) => panic!("observation channel closed: {error}"),
                }
            }
        })
        .await
        .unwrap()
    }
    async fn shutdown(owner: &mut CoordinatorCpuExecutorOwner) {
        owner
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ungranted_reservations_execute_nothing_and_foreign_publish_preserves_originals() {
        let (control, handle, mut driver) = joint_fixture();
        let root = root(&control, &mut driver);
        let (mut a_owner, a) = worker();
        let (mut b_owner, b) = worker();
        let reservation = a.try_reserve().unwrap();
        assert_eq!(a.handle.snapshot().queued, 0);
        drop(reservation);
        let mut request = request(&handle, &root.owner);
        let mut physical = Some(accept(&a, &mut request, &mut driver));
        let runs = Arc::new(AtomicUsize::new(0));
        let original_runs = Arc::clone(&runs);
        let mut receipt = None;
        let text = String::from("original move-only input");
        let address = text.as_ptr() as usize;
        let work = move || {
            assert_eq!(text.as_ptr() as usize, address);
            assert_eq!(text, "original move-only input");
            original_runs.fetch_add(1, Ordering::SeqCst);
            17usize
        };
        fn quote<T: Send + 'static, F: FnOnce() -> T + Send + 'static>(
            _: &F,
        ) -> std::alloc::Layout {
            CoordinatorCpuExecutor::preserving_call_layout::<T, F>()
        }
        let quoted = quote(&work);
        let mut prepared = Some(
            a.prepare_preserving_in(physical.as_mut().unwrap(), work, &mut receipt)
                .unwrap(),
        );
        assert_eq!(prepared.as_ref().unwrap().call_layout(), quoted);
        assert_eq!(
            b.publish_joint_in(&mut physical, &mut prepared).err(),
            Some(CpuQueuePublishRefusal::ForeignPool)
        );
        assert!(physical.is_some() && prepared.is_some());
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        a.publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        assert!(physical.is_none() && prepared.is_none());
        let mut receipt = receipt.unwrap();
        assert_eq!(result(&mut receipt).await.unwrap(), 17);
        exited(&receipt).await.unwrap();
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        shutdown(&mut a_owner).await;
        shutdown(&mut b_owner).await;
    }

    struct PausedWake {
        entered: std::sync::mpsc::SyncSender<()>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
        once: AtomicBool,
    }
    impl Wake for PausedWake {
        fn wake(self: Arc<Self>) {
            if !self.once.swap(true, Ordering::SeqCst) {
                let _ = self.entered.send(());
                // Bounded even if the controller assertion unwinds.
                let _ = self
                    .release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5));
            }
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn early_result_does_not_release_running_physical_or_publish_actual_exit() {
        let (control, handle, mut driver) = joint_fixture();
        let first = root(&control, &mut driver);
        let second = root(&control, &mut driver);
        let third = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        let mut a = request(&handle, &first.owner);
        let mut physical = Some(accept(&executor, &mut a, &mut driver));
        let mut b = request(&handle, &second.owner);
        let held = accept(&executor, &mut b, &mut driver);
        let mut blocked = request(&handle, &third.owner);
        drive(&mut driver);
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(physical.as_mut().unwrap(), || 23usize, &mut receipt)
                .unwrap(),
        );
        let mut receipt = receipt.unwrap();
        let (entered, did_enter) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let wake = Waker::from(Arc::new(PausedWake {
            entered,
            release: Mutex::new(released),
            once: AtomicBool::new(false),
        }));
        assert!(
            receipt
                .poll_result(&mut Context::from_waker(&wake))
                .is_pending()
        );
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        receive(&did_enter).await;
        assert!(matches!(
            receipt.poll_result(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(23))
        ));
        assert!(
            receipt
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(executor.handle.snapshot().running, 1);
        drive(&mut driver);
        let mut offer = match blocked.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("responsibility registration does not impose a running-job quota"),
        };
        let mut no_physical: Option<CpuQueueReservation> = None;
        offer
            .reobserve_after_drop(&mut no_physical)
            .unwrap()
            .notify();
        drop(offer);
        // A different request's withdrawal cannot end the original running
        // call or manufacture the actual-exit observer's completion.
        assert!(
            receipt
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(blocked);
        release.send(()).unwrap();
        exited(&receipt).await.unwrap();
        let mut blocked = request(&handle, &third.owner);
        drive(&mut driver);
        let mut offer = match blocked.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("a new valid request remains observable after original actual exit"),
        };
        let mut no_physical: Option<CpuQueueReservation> = None;
        offer
            .reobserve_after_drop(&mut no_physical)
            .unwrap()
            .notify();
        drop(offer);
        drop(blocked);
        drop(held);
        shutdown(&mut owner).await;
    }

    struct PanicTag(Arc<AtomicUsize>);
    impl Drop for PanicTag {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[tokio::test]
    async fn caught_call_panic_returns_physical_but_keeps_the_original_payload() {
        let (control, handle, mut driver) = joint_fixture();
        let first = root(&control, &mut driver);
        let second = root(&control, &mut driver);
        let third = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        let mut held_request = request(&handle, &second.owner);
        let held = accept(&executor, &mut held_request, &mut driver);
        let mut pending = request(&handle, &first.owner);
        let mut physical = Some(accept(&executor, &mut pending, &mut driver));
        let dropped = Arc::new(AtomicUsize::new(0));
        let raw = Arc::clone(&dropped);
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    move || -> usize {
                        std::panic::panic_any(PanicTag(raw));
                    },
                    &mut receipt,
                )
                .unwrap(),
        );
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        let mut receipt = receipt.unwrap();
        let cause = result(&mut receipt).await.unwrap_err();
        assert!(cause.original_payload_is::<PanicTag>());
        exited(&receipt).await.unwrap();
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        let mut next = request(&handle, &third.owner);
        drive(&mut driver);
        let mut next_offer = match next.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("CPU returned while same panic payload remains alive"),
        };
        let mut no_physical: Option<CpuQueueReservation> = None;
        next_offer
            .reobserve_after_drop(&mut no_physical)
            .unwrap()
            .notify();
        drop(next_offer);
        drop(next);
        drop(held);
        let reservations = [
            executor.try_reserve().unwrap(),
            executor.try_reserve().unwrap(),
            executor.try_reserve().unwrap(),
        ];
        assert_eq!(
            executor.try_reserve().err(),
            Some(CpuQueueReserveRefusal::Full)
        );
        drop(reservations);
        shutdown(&mut owner).await;
        assert!(owner.take_worker_failure().is_none());
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(cause);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    struct DropGate {
        started: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
        finished: Arc<AtomicBool>,
    }
    impl Drop for DropGate {
        fn drop(&mut self) {
            let _ = self.started.send(());
            let _ = self.release.recv_timeout(Duration::from_secs(5));
            self.finished.store(true, Ordering::SeqCst);
        }
    }
    async fn park_all_legacy_workers(
        executor: &CoordinatorCpuExecutor,
    ) -> Vec<std::sync::mpsc::SyncSender<()>> {
        let mut releases = Vec::new();
        for _ in 0..3 {
            let (start, started) = std::sync::mpsc::sync_channel(1);
            let (release, released) = std::sync::mpsc::sync_channel(1);
            let receipt = executor
                .handle
                .try_submit(BoundedWorkerJob::new(move || {
                    let _ = start.send(());
                    let _ = released.recv_timeout(Duration::from_secs(5));
                    Box::new(()) as CpuResult
                }))
                .unwrap();
            receive(&started).await;
            drop(receipt);
            releases.push(release);
        }
        releases
    }
    #[tokio::test(flavor = "current_thread")]
    async fn close_destroys_the_unexecuted_joint_input_before_physical_exit() {
        let (control, handle, mut driver) = joint_fixture();
        let root = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        // Legacy blockers only force this interoperability close path. They
        // are deliberately not part of a host-finite/profile qualification.
        let parked = park_all_legacy_workers(&executor).await;
        let mut pending = request(&handle, &root.owner);
        let mut physical = Some(accept(&executor, &mut pending, &mut driver));
        let (start, started) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let finished = Arc::new(AtomicBool::new(false));
        let input = DropGate {
            started: start,
            release: released,
            finished: Arc::clone(&finished),
        };
        let runs = Arc::new(AtomicUsize::new(0));
        let actual_runs = Arc::clone(&runs);
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    move || {
                        actual_runs.fetch_add(1, Ordering::SeqCst);
                        drop(input);
                        29usize
                    },
                    &mut receipt,
                )
                .unwrap(),
        );
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        owner.request_shutdown_for_process_exit();
        for release in parked {
            let _ = release.send(());
        }
        receive(&started).await;
        let mut receipt = receipt.unwrap();
        assert!(
            receipt
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert!(!finished.load(Ordering::SeqCst));
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        release.send(()).unwrap();
        assert!(matches!(
            result(&mut receipt).await,
            Err(ExecutorJobFailure::ExecutorClosed)
        ));
        exited(&receipt).await.unwrap();
        assert!(finished.load(Ordering::SeqCst));
        shutdown(&mut owner).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0);
    }

    struct PanicOnDrop(Arc<AtomicUsize>);
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            std::panic::panic_any(PanicTag(Arc::clone(&self.0)));
        }
    }
    #[tokio::test]
    async fn cancelled_input_drop_panic_is_unproven_and_retained_by_the_original_worker_entry() {
        let (control, handle, mut driver) = joint_fixture();
        let root = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        let parked = park_all_legacy_workers(&executor).await;
        let mut pending = request(&handle, &root.owner);
        let mut physical = Some(accept(&executor, &mut pending, &mut driver));
        let dropped = Arc::new(AtomicUsize::new(0));
        let input = PanicOnDrop(Arc::clone(&dropped));
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    move || {
                        drop(input);
                        31usize
                    },
                    &mut receipt,
                )
                .unwrap(),
        );
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        owner.request_shutdown_for_process_exit();
        for release in parked {
            let _ = release.send(());
        }
        let mut receipt = receipt.unwrap();
        let cause = result(&mut receipt).await.unwrap_err();
        assert_eq!(exited(&receipt).await, Err(JobExitFailure::FailedUnproven));
        assert!(cause.original_payload_is::<PanicTag>());
        assert!(
            receipt
                .actual_exit_failure()
                .unwrap()
                .shares_original_with(&cause)
        );
        assert!(
            owner
                .shutdown_until(Instant::now() + Duration::from_secs(5))
                .await
                .is_err()
        );
        let failure = owner
            .take_worker_failure()
            .expect("same fixed joined entry");
        assert!(failure.cause().unwrap().shares_original_with(&cause));
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        // Actual disposition of the opaque entry is not an observer success.
        drop(failure);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(cause);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(receipt);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn undelivered_original_panic_drop_keeps_the_actual_successor_in_the_worker_entry() {
        struct Successor(Arc<AtomicUsize>);
        impl Drop for Successor {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct Original {
            dropped: Arc<AtomicUsize>,
            successor: Option<Successor>,
        }
        impl Drop for Original {
            fn drop(&mut self) {
                self.dropped.fetch_add(1, Ordering::SeqCst);
                let successor = self.successor.take().unwrap();
                if std::thread::panicking() {
                    // A failed prerequisite must not abort the test binary.
                    drop(successor);
                } else {
                    std::panic::panic_any(successor);
                }
            }
        }
        let (control, handle, mut driver) = joint_fixture();
        let root = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        let mut pending = request(&handle, &root.owner);
        let mut physical = Some(accept(&executor, &mut pending, &mut driver));
        let original_drops = Arc::new(AtomicUsize::new(0));
        let successor_drops = Arc::new(AtomicUsize::new(0));
        let input = Original {
            dropped: Arc::clone(&original_drops),
            successor: Some(Successor(Arc::clone(&successor_drops))),
        };
        let (started, did_start) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    move || -> usize {
                        let _ = started.send(());
                        let _ = released.recv_timeout(Duration::from_secs(5));
                        std::panic::panic_any(input);
                    },
                    &mut receipt,
                )
                .unwrap(),
        );
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        receive(&did_start).await;
        let mut receipt = receipt.unwrap();
        // Withdraw this actual result receiver before the original call returns.
        // The same worker must destroy the undelivered original panic payload.
        drop(receipt.result.take());
        release.send(()).unwrap();
        assert_eq!(exited(&receipt).await, Err(JobExitFailure::FailedUnproven));
        let cause = receipt.actual_exit_failure().unwrap();
        assert!(cause.original_payload_is::<Successor>());
        assert_eq!(original_drops.load(Ordering::SeqCst), 1);
        assert_eq!(successor_drops.load(Ordering::SeqCst), 0);
        assert!(
            owner
                .shutdown_until(Instant::now() + Duration::from_secs(5))
                .await
                .is_err()
        );
        let failure = owner.take_worker_failure().unwrap();
        assert!(failure.cause().unwrap().shares_original_with(&cause));
        let alias = cause.clone();
        // Explicit failed-entry disposition and physical guard release are
        // separate from the last raw payload alias. Neither reports source success.
        drop(failure);
        drop(cause);
        drop(receipt);
        assert_eq!(successor_drops.load(Ordering::SeqCst), 0);
        drop(alias);
        assert_eq!(successor_drops.load(Ordering::SeqCst), 1);
    }

    struct DropCount(Arc<AtomicUsize>);
    impl Drop for DropCount {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[tokio::test]
    async fn close_between_reserve_and_publish_returns_both_original_slots_without_execution() {
        let (control, handle, mut driver) = joint_fixture();
        let root = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        let mut pending = request(&handle, &root.owner);
        let mut physical = Some(accept(&executor, &mut pending, &mut driver));
        let dropped = Arc::new(AtomicUsize::new(0));
        let input = DropCount(Arc::clone(&dropped));
        let runs = Arc::new(AtomicUsize::new(0));
        let original_runs = Arc::clone(&runs);
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    move || {
                        original_runs.fetch_add(1, Ordering::SeqCst);
                        drop(input);
                        37usize
                    },
                    &mut receipt,
                )
                .unwrap(),
        );
        owner.request_shutdown_for_process_exit();
        assert_eq!(
            executor
                .publish_joint_in(&mut physical, &mut prepared)
                .err(),
            Some(CpuQueuePublishRefusal::Closed)
        );
        assert!(physical.is_some() && prepared.is_some());
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        let mut receipt = receipt.unwrap();
        assert!(
            receipt
                .poll_result(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        // The source never entered the row. Explicit original-caller cleanup,
        // not the receipt observer, retires these unpublished values in order.
        drop(prepared.take());
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        drop(physical.take());
        shutdown(&mut owner).await;
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert!(
            receipt
                .poll_actual_exit(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn undelivered_output_drop_finishes_before_guard_refund_and_actual_exit() {
        let (control, handle, mut driver) = joint_fixture();
        let first = root(&control, &mut driver);
        let second = root(&control, &mut driver);
        let third = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        let mut held_request = request(&handle, &second.owner);
        let held = accept(&executor, &mut held_request, &mut driver);
        let mut pending = request(&handle, &first.owner);
        let mut physical = Some(accept(&executor, &mut pending, &mut driver));
        let (started, did_start) = std::sync::mpsc::sync_channel(1);
        let (release_work, released_work) = std::sync::mpsc::sync_channel(1);
        let (dropping, did_drop) = std::sync::mpsc::sync_channel(1);
        let (release_drop, released_drop) = std::sync::mpsc::sync_channel(1);
        let finished = Arc::new(AtomicBool::new(false));
        let output = DropGate {
            started: dropping,
            release: released_drop,
            finished: Arc::clone(&finished),
        };
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    move || {
                        let _ = started.send(());
                        let _ = released_work.recv_timeout(Duration::from_secs(5));
                        output
                    },
                    &mut receipt,
                )
                .unwrap(),
        );
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        receive(&did_start).await;
        let receipt = receipt.unwrap();
        // A test-only alias of this same header observes the receipt-drop
        // negative path; production callers keep their original opaque receipt.
        let exit = Arc::clone(&receipt.exit);
        drop(receipt);
        release_work.send(()).unwrap();
        receive(&did_drop).await;
        assert!(!finished.load(Ordering::SeqCst));
        assert!(
            exit.poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(executor.handle.snapshot().running, 1);
        let mut blocked = request(&handle, &third.owner);
        drive(&mut driver);
        let mut offer = match blocked.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("responsibility registration does not impose a running-job quota"),
        };
        let mut no_physical: Option<CpuQueueReservation> = None;
        offer
            .reobserve_after_drop(&mut no_physical)
            .unwrap()
            .notify();
        drop(offer);
        drop(blocked);
        release_drop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), poll_fn(|cx| exit.poll(cx)))
            .await
            .unwrap()
            .unwrap();
        assert!(finished.load(Ordering::SeqCst));
        let mut blocked = request(&handle, &third.owner);
        drive(&mut driver);
        let mut offer = match blocked.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("a new valid request remains observable after actual output Drop"),
        };
        let mut no_physical: Option<CpuQueueReservation> = None;
        offer
            .reobserve_after_drop(&mut no_physical)
            .unwrap()
            .notify();
        drop(offer);
        drop(blocked);
        drop(held);
        shutdown(&mut owner).await;
    }
    struct PanicOnceWake {
        armed: AtomicBool,
        dropped: Arc<AtomicUsize>,
    }
    impl Wake for PanicOnceWake {
        fn wake(self: Arc<Self>) {
            if self.armed.swap(false, Ordering::SeqCst) {
                std::panic::panic_any(PanicTag(Arc::clone(&self.dropped)));
            }
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn successful_result_and_failed_physical_cleanup_share_the_actual_original_cause() {
        let (control, handle, mut driver) = joint_fixture();
        let root = root(&control, &mut driver);
        let (mut owner, executor) = worker();
        let mut pending = request(&handle, &root.owner);
        let mut physical = Some(accept(&executor, &mut pending, &mut driver));
        let (started, did_start) = std::sync::mpsc::sync_channel(1);
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let mut receipt = None;
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    move || {
                        let _ = started.send(());
                        let _ = released.recv_timeout(Duration::from_secs(5));
                        41usize
                    },
                    &mut receipt,
                )
                .unwrap(),
        );
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        receive(&did_start).await;
        let dropped = Arc::new(AtomicUsize::new(0));
        let wake = Waker::from(Arc::new(PanicOnceWake {
            armed: AtomicBool::new(true),
            dropped: Arc::clone(&dropped),
        }));
        let mut progress = Box::pin(control.wait_progress(control.progress_revision()));
        assert!(
            progress
                .as_mut()
                .poll(&mut Context::from_waker(&wake))
                .is_pending()
        );
        release.send(()).unwrap();
        let mut receipt = receipt.unwrap();
        assert_eq!(result(&mut receipt).await.unwrap(), 41);
        assert_eq!(exited(&receipt).await, Err(JobExitFailure::FailedUnproven));
        let cause = receipt
            .actual_exit_failure()
            .expect("successful result is not the physical failure");
        assert!(cause.original_payload_is::<PanicTag>());
        assert!(
            owner
                .shutdown_until(Instant::now() + Duration::from_secs(5))
                .await
                .is_err()
        );
        let retained = owner.take_worker_failure().unwrap();
        assert!(retained.cause().unwrap().shares_original_with(&cause));
        drop(progress);
        drop(retained);
        drop(cause);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(receipt);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    // A real finite test factory; production registers only FA's private
    // make_cpu_work after reviewing its four closed operation paths.
    fn fixture_closed_work(
        runs: Arc<AtomicUsize>,
        value: usize,
    ) -> impl FnOnce() -> usize + Send + 'static {
        move || {
            runs.fetch_add(1, Ordering::SeqCst);
            value
        }
    }
    fn positive_computation(
        handle: &JointAdmissionHandle,
        owner: &WorkOwner,
        driver: &mut JointProgressDriver,
    ) -> InternalComputationGrant {
        let mut proposal = handle.begin_paid_proposal(owner).unwrap();
        proposal
            .begin_new(
                JointLane::Foreground,
                JointResources::ZERO
                    .with(JointResource::ClaimRecords, 1)
                    .with(JointResource::Computations, 1),
            )
            .unwrap();
        proposal
            .push_dependency(&SharedDependency::LocalHost)
            .unwrap();
        proposal.end_change().unwrap();
        let mut admission = proposal.submit().unwrap();
        drive(driver);
        let mut batch = match Pin::new(&mut admission).poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(Ok(batch)) => batch,
            _ => panic!("original positive computation"),
        };
        let mut raw = batch.new_claims.pop();
        let mut grant = None;
        InternalComputationGrant::adopt_in(&owner.scope(), &mut raw, &mut grant)
            .unwrap()
            .notify();
        drop(batch);
        drop(admission);
        grant.unwrap()
    }
    #[tokio::test(flavor = "current_thread")]
    async fn closed_factory_binds_original_wc_pool_and_call_through_real_worker_exit() {
        use novarocks_workload_control::WorkError;
        let (mut control, handle, mut driver) = joint_fixture_before_ready();
        let (mut owner, executor) = worker();
        let old_raw_view = executor.clone();
        let descriptor = owner
            .bind_internal_result_closed_factory_for_composition(fixture_closed_work)
            .unwrap();
        let binding = control
            .bind_internal_result_closed_factory_for_composition(descriptor)
            .unwrap();
        control.mark_ready().unwrap();
        let root = root(&control, &mut driver);
        let computation = positive_computation(&handle, &root.owner, &mut driver);
        // Pure capture remains available, but cannot create an E CPU request
        // in this registered WC. The later bound request reuses the same Q=1
        // original proposal cell and completes on the real worker below.
        let unbound = computation.cpu_action_source(&root.owner.scope()).unwrap();
        assert!(matches!(
            unbound.begin(
                std::num::NonZeroU64::new(1).unwrap(),
                std::num::NonZeroU64::new(1).unwrap()
            ),
            Err(JointAdmissionFailure {
                error: WorkError::Conflict
            })
        ));
        let runs = Arc::new(AtomicUsize::new(0));
        let wrong_drops = Arc::new(AtomicUsize::new(0));
        let wrong = DropCount(Arc::clone(&wrong_drops));
        assert!(matches!(
            old_raw_view
                .execute_preserving(move || -> usize {
                    drop(wrong);
                    panic!("an old raw view cannot execute an unregistered factory");
                })
                .await,
            Err(ExecutorJobFailure::SubmissionClosed)
        ));
        assert_eq!(wrong_drops.load(Ordering::SeqCst), 1);
        assert_eq!(executor.handle.snapshot().queued, 0);
        assert_eq!(executor.handle.snapshot().running, 0);
        assert!(matches!(
            executor.try_reserve(),
            Err(CpuQueueReserveRefusal::FactoryMismatch)
        ));

        let (mut foreign_owner, foreign_executor) = worker();
        let foreign_descriptor = foreign_owner
            .bind_internal_result_closed_factory_for_composition(fixture_closed_work)
            .unwrap();
        let mut foreign_control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        let foreign_binding = foreign_control
            .bind_internal_result_closed_factory_for_composition(foreign_descriptor)
            .unwrap();
        assert!(matches!(
            foreign_binding
                .bind_source(computation.cpu_action_source(&root.owner.scope()).unwrap()),
            Err(WorkError::ForeignAuthority)
        ));
        assert!(matches!(
            foreign_executor
                .reserve_internal_result_closed_factory(&binding, None, None)
                .await,
            Err(super::CpuQueueWaitError::FactoryMismatch)
        ));
        assert!(matches!(
            executor
                .reserve_internal_result_closed_factory(&foreign_binding, None, None)
                .await,
            Err(super::CpuQueueWaitError::FactoryMismatch)
        ));

        fn call_layout<I, C, F: FnOnce() -> usize + Send + 'static>(
            _: fn(I, C) -> F,
        ) -> std::alloc::Layout {
            CoordinatorCpuExecutor::preserving_call_layout::<usize, F>()
        }
        let bytes = bounded_worker::queue_record_layout::<CpuResult>()
            .size()
            .checked_add(call_layout(fixture_closed_work).size())
            .unwrap() as u64;
        let underquoted = binding
            .bind_source(computation.cpu_action_source(&root.owner.scope()).unwrap())
            .unwrap()
            .begin(
                std::num::NonZeroU64::new(1).unwrap(),
                std::num::NonZeroU64::new(1).unwrap(),
            );
        assert!(matches!(
            underquoted,
            Err(JointAdmissionFailure {
                error: WorkError::Conflict
            })
        ));
        let source = binding
            .bind_source(computation.cpu_action_source(&root.owner.scope()).unwrap())
            .unwrap();
        let mut action = source
            .begin(
                std::num::NonZeroU64::new(1).unwrap(),
                std::num::NonZeroU64::new(bytes).unwrap(),
            )
            .unwrap();
        drive(&mut driver);
        let mut physical = None;
        let mut offer = match action.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("same paid closed action"),
        };
        let mut original = Some(
            executor
                .reserve_internal_result_closed_factory(&binding, None, None)
                .await
                .unwrap(),
        );
        offer
            .accept_in(&mut original, &mut physical)
            .unwrap()
            .notify();
        drop(offer);
        assert!(
            physical
                .as_ref()
                .unwrap()
                .is_internal_result_closed_factory()
        );
        assert!(matches!(
            physical.as_ref().unwrap().claims()[0].view(),
            Err(WorkError::Conflict)
        ));
        let wrong = DropCount(Arc::clone(&wrong_drops));
        let mut receipt = None;
        let refused = executor
            .prepare_preserving_in(
                physical.as_mut().unwrap(),
                move || {
                    drop(wrong);
                    0usize
                },
                &mut receipt,
            )
            .unwrap_err();
        assert_eq!(refused.reason(), CpuQueuePublishRefusal::FactoryMismatch);
        assert_eq!(wrong_drops.load(Ordering::SeqCst), 1);
        assert!(receipt.is_none() && physical.is_some());
        drop(refused.into_work());
        assert_eq!(wrong_drops.load(Ordering::SeqCst), 2);
        let mut prepared = Some(
            executor
                .prepare_preserving_in(
                    physical.as_mut().unwrap(),
                    fixture_closed_work(Arc::clone(&runs), 42),
                    &mut receipt,
                )
                .unwrap(),
        );
        assert_eq!(
            prepared.as_ref().unwrap().call_layout(),
            call_layout(fixture_closed_work)
        );
        assert_eq!(runs.load(Ordering::SeqCst), 0);
        assert_eq!(
            foreign_executor
                .publish_joint_in(&mut physical, &mut prepared)
                .err()
                .unwrap(),
            CpuQueuePublishRefusal::ForeignPool
        );
        assert!(physical.is_some() && prepared.is_some() && receipt.is_some());
        executor
            .publish_joint_in(&mut physical, &mut prepared)
            .unwrap()
            .notify();
        let mut receipt = receipt.unwrap();
        assert_eq!(result(&mut receipt).await.unwrap(), 42);
        exited(&receipt).await.unwrap();
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        // Same registered call on the old non-Root path remains ordinary E:
        // no joint grant is minted by the generic execute API.
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(5),
                old_raw_view.execute_preserving(fixture_closed_work(Arc::clone(&runs), 43))
            )
            .await
            .unwrap()
            .unwrap(),
            43
        );
        assert_eq!(runs.load(Ordering::SeqCst), 2);
        drop(receipt);
        drop(action);
        // A real unpublished original reservation can also be disposed by its
        // original caller. Extracting its raw claim cannot turn this finite
        // action into generic growth, a payload grant or an early refund.
        let source = binding
            .bind_source(computation.cpu_action_source(&root.owner.scope()).unwrap())
            .unwrap();
        let mut action = source
            .begin(
                std::num::NonZeroU64::new(1).unwrap(),
                std::num::NonZeroU64::new(bytes).unwrap(),
            )
            .unwrap();
        drive(&mut driver);
        let mut offer = match action.poll_local_offer(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(offer)) => offer,
            _ => panic!("same original physical reservation for explicit refusal cleanup"),
        };
        let mut original = Some(
            executor
                .reserve_internal_result_closed_factory(&binding, None, None)
                .await
                .unwrap(),
        );
        let mut physical = None;
        offer
            .accept_in(&mut original, &mut physical)
            .unwrap()
            .notify();
        drop(offer);
        let mut original_physical = None;
        let mut original_claims = None;
        assert!(
            physical
                .take()
                .unwrap()
                .transfer_in(&mut original_physical, &mut original_claims)
                .is_ok()
        );
        let mut claims = original_claims.take().unwrap().into_iter();
        let mut raw = Some(claims.next().unwrap());
        assert!(claims.next().is_none());
        drop(claims);
        assert!(matches!(
            raw.as_ref().unwrap().view(),
            Err(WorkError::Conflict)
        ));
        assert!(matches!(
            raw.as_mut()
                .unwrap()
                .release_part(JointResources::ZERO.with(JointResource::InternalCpuJobs, 1)),
            Err(WorkError::Conflict)
        ));
        let mut payload = None;
        assert!(matches!(
            RetainedPayloadGrant::adopt_in(&root.owner.scope(), &mut raw, &mut payload),
            Err(WorkError::Conflict)
        ));
        assert!(raw.is_some() && payload.is_none());
        drop(original_physical.take());
        drop(raw);
        drop(action);
        drop(computation);
        let novarocks_workload_control::RootWork {
            owner: work_owner,
            business,
        } = root;
        drop(business);
        work_owner.complete();
        drive(&mut driver);
        shutdown(&mut owner).await;
        shutdown(&mut foreign_owner).await;
    }
}
