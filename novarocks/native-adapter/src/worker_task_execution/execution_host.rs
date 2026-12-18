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

//! The backend task side of execution: one frozen descriptor becomes one
//! prepared, then running, fragment on this backend process.
//!
//! The owner in [`super::registry`] calls the four install steps in commit
//! order and undoes them in reverse, so this host's whole job is to make each
//! step separately undoable:
//!
//! ```text
//! install_receiver          decode + prepare_compiled_fragment -> dormant handle
//! install_inbound_capability register the descriptor for frame admission
//! apply_task_domain         initial splits / edge opens / filters
//! submit_runnable           reserve completion and return a dormant runnable
//! commit_creation           start and attach after Worker installs Live
//! ```
//!
//! The dormant handle is what makes that split honest. Receiver registration
//! is not a step the fragment kernel exposes on its own: it happens inside
//! `prepare_compiled_fragment`, which also builds the pipeline and hands back a
//! [`PreparedTaskExecution`]. So `install_receiver` prepares the whole
//! fragment and parks the handle, transferring its physical receivers into
//! the task's retirement owner. `remove_receiver` synchronously retires those
//! receivers under the Worker's inbound gate, including when another task
//! handle still exists. The Worker's Live commit starts the prepared execution.
//!
//! This host reads nothing from the fragment-based lifecycle registry. Every
//! query-scoped fact it needs arrives through [`TaskParticipationFacts`], which
//! the participation half of execution implements.

use super::prepared_owner::{
    BackendPreparationChild, BackendPreparationUnresolved, PreparedLocalTaskOffer,
};
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::mem::ManuallyDrop;
use std::sync::{Arc, Mutex, Weak};

use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::connector::read_stack::ConnectorSession;
use novarocks_connector_api::connector::{
    ConnectorExecutionReadBinding, ConnectorExecutionWriteBinding, ConnectorStopOwner,
    ConnectorStorageResolver,
};
use novarocks_connector_types::CatalogHandle;
use novarocks_execution::connector::{
    SplitQueueConfig, SplitQueueError, SplitQueueErrorKind, SplitQueueKey, SplitQueueRegistry,
    SplitQueues, SplitSequenceEvidence,
};
use novarocks_execution::exec::node::scan::BoundScanRanges;
use novarocks_execution::runtime::execution_runtime::ExecutionRuntime;
use novarocks_execution::runtime::profile::fragment_root_profiler;
#[cfg(test)]
use novarocks_execution::runtime::task::ExecutionFailureCause;
use novarocks_execution::runtime::task::io::{
    ExchangeDestinationKey, ExchangeEdgeGates, ExchangeFrameTransmitter, ExchangeReceiverPort,
    TaskEvent, TaskEventSink, TaskResultWriter,
};
use novarocks_execution::runtime::task::scan::compiled_scan_nodes;
use novarocks_execution::runtime::task::{
    CompiledTaskSubmission, ExchangeReceiverRetirement, ExecutionFailure, LocalTaskLaunchError,
    LocalTaskOutcome, LocalTaskTerminalFact, RunningTaskExecution, ScanAssignments,
    TaskCancelDetail, TaskInstanceSpec, TaskRuntimeOptions, compiled_sink_kind,
    prepare_compiled_task,
};
use novarocks_execution::runtime_filter::RuntimeFilterSessionRef;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::task_execution::creation::{PreparedTaskFacts, TaskCreationInput};
use novarocks_execution_types::task_execution::descriptor::TaskDescriptor;
use novarocks_execution_types::task_execution::domain::{CodecOwnedContent, DomainVersion};
use novarocks_execution_types::task_execution::identity::{ParticipationRef, TaskIdentity};
use novarocks_execution_types::task_execution::operation::TaskDomainUpdate;
use novarocks_execution_types::task_execution::status::{
    AbortCause, CancelReason, SafeDetail, TaskFailureCategory, TaskOutputFacts,
};
use novarocks_execution_types::{FragmentNodeId, FragmentSinkKind};
use novarocks_proto::connector_read as connector_dto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::connector_read::{
    ConnectorReadDecoder, SPLIT_QUEUE_WINDOW_BYTES, SplitAssignment,
};
use novarocks_rpc_codec::creation::{decode_static_package, take_task_assignment};
use novarocks_rpc_codec::domain::stored_message;
use novarocks_worker::{TaskCompletionSupervisor, TaskInboundCapabilities};
use tracing::debug;

use super::compiled_package::{
    CompiledPackageCompiler, CompiledPackageError, CompiledTaskOptions, TaskPreparationControl,
};
use crate::compiled_runtime_filter::program_runtime_filter_bindings;
use crate::compiled_scan_binding::{CompiledScanTaskFacts, bind_compiled_scans};
use crate::compiled_writer_binding::{CompiledWriteTaskFacts, bind_compiled_writers};
use crate::root_result_session::{RootProducerPool, RpcRootResultSession};
use crate::rpc_query_context::RpcQueryContextRuntime;
use crate::task_instance::{RpcTaskInstanceInput, project_task_instance};
#[cfg(novarocks_dev_controls)]
use crate::task_protocol_fault as fault;
use crate::task_submission::compiled_task_sink_assignment_with_multicast_edges;
use novarocks_local_program::LocalProgram;
use novarocks_worker::read_attempt::{ReceivedReadSplit, TaskReadBindingRegistry};
use novarocks_worker::{
    CatalogReadExecutionResolver, CatalogWriteExecutionResolver, HostRejection, RunnableTask,
    RuntimeFilterSessionResolver, TaskExecutionHost, TaskStatusReporter, TypedScanRuntime,
};

/// Everything one participation contributes to preparing and running a task.
///
/// A task's plan names catalogs, filter channels, and object stores that
/// belong to the *query*, not to the task. The old stack reached into the
/// fragment lifecycle registry for each of them, which is what made a fragment
/// depend on the lifecycle owner's admission permit. Here they are one
/// injected port, implemented by the participation half of execution, so the
/// task side holds no query-wide authority of its own.
pub use crate::established_query_options::EstablishedQueryOptions;

pub trait TaskParticipationFacts: Send + Sync {
    /// Validate a descriptor against the same local Participation authority.
    /// Returns true for the managed lane that requires compiled binding proof.
    fn validate_task_catalogs(
        &self,
        _execution: QueryExecutionId,
        _handles: Option<&[CatalogHandle]>,
    ) -> Result<bool, HostRejection> {
        Ok(false)
    }

    #[cfg(test)]
    fn install_query_context_for_test(
        &self,
        _context: Arc<
            novarocks_execution::runtime::participation_resources::ParticipationResources,
        >,
    ) {
        panic!("this test host does not install fixture resources")
    }
    #[cfg(test)]
    fn release_query_context_for_test(&self, _execution: QueryExecutionId) {
        panic!("this test host does not release fixture resources")
    }
    /// The exact resource owner of this installed Participation.
    fn query_context(
        &self,
        execution: QueryExecutionId,
    ) -> Result<
        Arc<novarocks_execution::runtime::participation_resources::ParticipationResources>,
        HostRejection,
    >;

    /// The immutable execution options installed by this participation.
    fn query_options(
        &self,
        execution: QueryExecutionId,
    ) -> Result<EstablishedQueryOptions, HostRejection>;

    /// The runtime-filter session this query installed on this backend.
    ///
    /// `None` is the ordinary answer for a query with no filter participant.
    /// `expects_bindings` says whether this task's plan actually binds a
    /// filter, so a task that needs one and finds none fails here rather than
    /// silently reading unfiltered.
    fn runtime_filter_session(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
        expects_bindings: bool,
    ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>;

    /// The runtime-filter session of a task whose compiled program binds
    /// exactly `bindings`, by plan-global binding identity.
    ///
    /// The participant this query installed on this backend must host exactly
    /// these bindings for this fragment instance; any difference in either
    /// direction refuses the task. An empty set with no hosted binding is the
    /// ordinary answer `None`.
    fn runtime_filter_session_for_bindings(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
        bindings: &BTreeSet<u32>,
    ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>;

    /// Where a running fragment's runtime-filter evidence goes.
    ///
    /// Row effects and scan-unit outcomes are folded by the participant that
    /// owns the installed consumer identity, and that participant belongs to
    /// the participation.
    fn runtime_filter_event_sink(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
    ) -> Arc<dyn TaskEventSink>;

    /// Offers this task as the participation's dynamic filter carrier.
    ///
    /// The filter participant is the participation's, but a status version and
    /// a retained payload are a task's, so one task has to carry the participation's
    /// terminal feedback to the coordinator. A required scope selects the original
    /// installed producer task. Ordinary feedback uses the first submitted
    /// producer of a publishing channel. A query with no filter participant
    /// on this backend answers `false`, which is the ordinary case.
    fn bind_runtime_filter_feedback(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
        carrier: TaskIdentity,
        producer: novarocks_worker::TaskDynamicFilterWriter,
    ) -> bool;

    /// Delivers one task-scoped dynamic filter the coordinator pushed down.
    fn deliver_task_dynamic_filter(
        &self,
        execution: QueryExecutionId,
        task_key: UniqueId,
        version: DomainVersion,
        payload: &Arc<dyn CodecOwnedContent>,
    ) -> Result<(), HostRejection>;

    /// Binds one catalog for connector read execution inside this query.
    fn catalog_read_execution(
        &self,
        execution: QueryExecutionId,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionReadBinding, novarocks_worker::CatalogExecutionAccessError>;

    /// Binds one catalog for connector write execution inside this query.
    fn catalog_write_execution(
        &self,
        execution: QueryExecutionId,
        handle: &CatalogHandle,
    ) -> Result<ConnectorExecutionWriteBinding, novarocks_worker::CatalogExecutionAccessError>;

    /// The authorized object-store access this query's reads and writes use.
    ///
    /// A participation that was never established, or was already released, has no
    /// resolver at all. That refuses the task's preparation rather than
    /// deferring to read time, because there is no process-level credential a
    /// scan could legitimately fall back to.
    fn storage_resolver(
        &self,
        execution: QueryExecutionId,
    ) -> Result<Arc<dyn ConnectorStorageResolver>, HostRejection>;
}

/// The production [`TaskExecutionHost`].
pub struct RpcTaskExecutionHost {
    queries: RpcQueryContextRuntime,
    participation_facts: Arc<dyn TaskParticipationFacts>,
    capabilities: Arc<TaskInboundCapabilities>,
    exchange_transmitter: Arc<dyn ExchangeFrameTransmitter>,
    result_writer: Arc<dyn TaskResultWriter>,
    result_retained_budget: Arc<novarocks_worker::result_buffer::ResultRetainedBudget>,
    result_retained_limits: novarocks_worker::WorkerResultRetainedLimits,
    root_producer_pool: Arc<RootProducerPool>,
    exchange_receiver_port: Arc<dyn ExchangeReceiverPort>,
    execution_runtime: Arc<ExecutionRuntime>,
    scan_stream_host: novarocks_worker::ScanStreamHost,
    completion_supervisor: Arc<TaskCompletionSupervisor>,
    /// Split delivery, keyed by execution and kernel key so a replaced attempt
    /// gets a fresh queue set and can never inherit a sequence space.
    split_queues: Arc<SplitQueueRegistry<ReceivedReadSplit>>,
    tasks: Mutex<HashMap<TaskIdentity, Arc<TaskRuntime>>>,
    /// The process's exact compiled interpreter. A task cannot select another path.
    compiler: Arc<dyn CompiledPackageCompiler>,
    #[cfg(test)]
    before_running: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    test_pool_pump: Option<novarocks_execution::runtime::node_memory::PoolNotificationPump>,
    #[cfg(novarocks_dev_controls)]
    test_prepared_program: Option<Arc<std::sync::OnceLock<Arc<LocalProgram>>>>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<crate::test_controls::RpcTestControls>>,
}

impl fmt::Debug for RpcTaskExecutionHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RpcTaskExecutionHost")
            .field(
                "prepared_tasks",
                &self.tasks.lock().map(|tasks| tasks.len()),
            )
            .finish_non_exhaustive()
    }
}

type RpcInboundCloseFacts =
    Arc<Mutex<Option<Box<[novarocks_execution_types::ExchangeStreamClose]>>>>;

#[cfg(novarocks_dev_controls)]
fn drop_content_apply_insert(
    controls: &crate::test_controls::RpcTestControls,
    identity: TaskIdentity,
    task_key: UniqueId,
    driver_id: i32,
) -> novarocks_execution::runtime::task::ExecutionResult<bool> {
    let evidence = |detail: String| {
        novarocks_functions::KernelFailure::Internal(novarocks_functions::KernelDiagnostic::new(
            &format!("ContentApply test control: {detail}"),
        ))
    };
    let Some(scope) = controls
        .claim_task(
            novarocks_dev_controls::QueryLifecycleFaultKind::MvContentApplyDropInsert,
            identity,
            false,
        )
        .map_err(evidence)?
    else {
        return Ok(false);
    };
    scope.record_hit().map_err(evidence)?;
    eprintln!(
        "{} execution_id={}:{}:{} driver_id={} task_key={:x}:{:x} token={}",
        novarocks_observation_markers::MV_CONTENT_APPLY_INSERT_DROPPED,
        scope.execution_id.query_id().high(),
        scope.execution_id.query_id().low(),
        scope.execution_id.attempt_id().get(),
        driver_id,
        task_key.high(),
        task_key.low(),
        scope.token,
    );
    Ok(true)
}

#[cfg(novarocks_dev_controls)]
mod split_consumption_hold;

/// One task's execution-side state, from `install_receiver` to
/// `remove_receiver`.
struct TaskRuntime {
    attempt: SplitQueueKey,
    stop: ConnectorStopOwner,
    memory: novarocks_execution::runtime::query_memory::QueryMemoryBinding,
    deadline: Option<novarocks_execution::runtime::query_options::InstalledQueryDeadline>,
    #[cfg(test)]
    split_observer: std::sync::OnceLock<Arc<dyn Fn(u32) + Send + Sync>>,
    sink_kind: FragmentSinkKind,
    /// Only retained output survives task execution. A Session here would
    /// keep its metadata live while participation release waits for that same exit.
    root_channel: Option<Arc<novarocks_worker::root_result_channel::RootResultChannel>>,
    #[cfg(test)]
    root_session_observation: Option<Weak<RpcRootResultSession>>,
    /// The original registered preparation owner survives receiver removal and
    /// submit refusal until explicit runtime handoff or actual stopped drain.
    preparation: Arc<BackendPreparationChild>,
    /// The original Worker capability moves once into the dormant start.
    start: Mutex<Option<novarocks_worker::TaskStartPermit>>,
    terminal: Mutex<Option<novarocks_worker::TaskTerminalPermit>>,
    final_statistics: Mutex<Option<novarocks_worker::TaskStatisticsFinalizer>>,
    completion_exit: Mutex<Option<novarocks_worker::CompletionExitNotice>>,
    /// Physical ingress survives actual driver stop until the original
    /// capability owner closes its route. Taken synchronously on retirement.
    exchange_retirement: Mutex<Option<ExchangeReceiverRetirement>>,
    // Frozen receiver-authored facts survive removal from the live registry.
    normal_close_facts: Mutex<Option<Vec<novarocks_execution_types::ExchangeStreamClose>>>,
    /// Original source-authored facts captured by pre-success validation.
    inbound_close_facts: RpcInboundCloseFacts,
    edges: Arc<ExchangeEdgeGates>,
    splits: Arc<SplitQueues<ReceivedReadSplit>>,
    #[cfg(novarocks_dev_controls)]
    replay_gate: Mutex<Option<Arc<super::task_update_replay_gate::TaskUpdateReplayGate>>>,
    #[cfg(novarocks_dev_controls)]
    split_hold: std::sync::OnceLock<split_consumption_hold::Pause>,
    read_context: Arc<TaskReadBindingRegistry>,
    /// This actual sampling producer is bound during original preparation.
    /// Terminal sealing withdraws its owner; concurrent samples keep only
    /// their original producer loan until that actual call exits.
    execution_counter_sink: Arc<TaskExecutionCounterSink>,
    dynamic_filters: novarocks_worker::TaskDynamicFilterProducer,
}

/// Borrow the installed Task only for the duration of an Apply. Nothing in
/// the decoded split or queue owns a stop callback or extends the deadline.
struct SplitDecodeControl<'a>(&'a TaskRuntime);

impl SplitDecodeControl<'_> {
    fn check(&self) -> Result<(), ExecutionFailure> {
        if self.0.stop.is_stopped() {
            return Err(novarocks_functions::KernelFailure::Cancelled.into());
        }
        if self
            .0
            .deadline
            .as_ref()
            .is_some_and(|clock| std::time::Instant::now() >= clock.current())
        {
            return Err(novarocks_functions::KernelFailure::DeadlineExceeded.into());
        }
        self.0.memory.check_publication()
    }
}

impl novarocks_scalar_types::PureCompileControl for SplitDecodeControl<'_> {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _units: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        #[cfg(test)]
        if let Some(observe) = self.0.split_observer.get() {
            observe(_units);
        }
        self.check().map_err(|failure| {
            novarocks_scalar_types::CompileControlError::Source(
                novarocks_execution::runtime::task::SharedDomainFailure::new(failure),
            )
        })
    }
}

fn split_decode_rejection(
    error: novarocks_rpc_codec::connector_read::ConnectorReadCodecError,
) -> HostRejection {
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    // Keep the original Task failure (including the public memory detail)
    // when the private decoder observed our checkpoint.
    if let novarocks_rpc_codec::ProtocolErrorKind::CompileControl(
        novarocks_scalar_types::CompileControlError::Source(source),
    ) = error.protocol().kind()
        && let Some(original) = source.downcast_ref::<ExecutionFailure>()
    {
        return execution_rejection(original.clone());
    }
    match error.failure_fact().class() {
        FailureClass::Resource | FailureClass::Control => host_failure(error),
        _ => protocol_failure(error),
    }
}

struct PreparedRpcReceiver<'a> {
    runtime: Arc<TaskRuntime>,
    splits: SplitQueueRegistration<'a>,
    stop: PreparationStopGuard,
    installation: novarocks_worker::PreparedTaskInstallation,
    #[cfg(novarocks_dev_controls)]
    test_program: Option<Arc<LocalProgram>>,
}

/// The same original receiver captures, moved under the inbound writer fence.
/// This is not Work admission or an exit receipt. The caller must retain it in
/// the original, already admitted host cleanup Work and invoke its independent
/// stages outside every dependency lock. Dropping an unconsumed capture keeps
/// its original objects retained; it never silently releases a source, receiver
/// or runtime. The production Service/Host trait connection remains separate.
#[must_use = "the original supervised receiver cleanup Work must retain and dispose every capture"]
pub struct RpcReceiverRetirement {
    task: TaskIdentity,
    runtime: ManuallyDrop<Option<Arc<TaskRuntime>>>,
    retirement: ManuallyDrop<Option<ExchangeReceiverRetirement>>,
    queues: ManuallyDrop<Option<Arc<SplitQueueRegistry<ReceivedReadSplit>>>>,
}
impl fmt::Debug for RpcReceiverRetirement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcReceiverRetirement")
            .field("task", &self.task)
            .finish_non_exhaustive()
    }
}
impl RpcReceiverRetirement {
    pub fn identity(&self) -> TaskIdentity {
        self.task
    }

    /// Runs actual stop observers. Only the original supervised host lane may
    /// call this; the writer-fenced capture operation never invokes it.
    pub fn request_stop(&self) {
        self.runtime
            .as_ref()
            .expect("original receiver runtime capture")
            .stop
            .request_stop();
    }

    /// Wakes/disposes the original split queues on that same host lane.
    pub fn close_split_queues(&self) {
        let runtime = self
            .runtime
            .as_ref()
            .expect("original receiver runtime capture");
        self.queues
            .as_ref()
            .expect("original receiver queue capture")
            .close_attempt(runtime.attempt);
    }

    /// Irreversibly neutralize the live construction signal and move its same
    /// rich source to the caller. No source destructor or registration hook is
    /// run here, and absence is not a source/Work-exit observation.
    pub fn take_source_after_ingress(&mut self) -> Option<ExecutionFailure> {
        self.retirement
            .as_mut()?
            .take_construction_stop()?
            .close_after_ingress()
    }

    /// Move the original registration and any still-attached source together.
    /// The caller supervises their independent destruction. Even if source
    /// extraction was not called separately, registration transfer first
    /// closes the real signal and cannot leave a resurrectable rich cache.
    pub fn take_registration_after_ingress(
        &mut self,
    ) -> (Option<ExecutionFailure>, Option<ExchangeReceiverRetirement>) {
        let mut retirement = self.retirement.take();
        let source = retirement
            .as_mut()
            .and_then(|retirement| retirement.take_construction_stop())
            .and_then(|owner| owner.close_after_ingress());
        (source, retirement)
    }

    /// Dispose only this original map's runtime capture on the actual host
    /// lane. Other metadata aliases may remain; this supplies no whole-exit
    /// fact. A moved registration still owes its own supervised exit.
    pub fn dispose_runtime_capture(&mut self) {
        assert!(
            self.retirement.is_none(),
            "move the original receiver registration before runtime disposal"
        );
        drop(self.runtime.take());
    }

    pub fn dispose_queue_capture(&mut self) {
        drop(self.queues.take());
    }
}

#[derive(Clone, Copy, Debug)]
enum ReceiverCaptureLock {
    Tasks,
    Retirement,
}
impl fmt::Display for ReceiverCaptureLock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Tasks => "receiver capture task inventory is poisoned",
            Self::Retirement => "receiver capture retirement inventory is poisoned",
        })
    }
}
impl std::error::Error for ReceiverCaptureLock {}
impl novarocks_execution_types::failure::FailureProjection for ReceiverCaptureLock {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let reason = match self {
            Self::Tasks => BackendPreparationReason::ReceiverTaskInventoryPoisoned,
            Self::Retirement => BackendPreparationReason::ReceiverRetirementInventoryPoisoned,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(
                domain::RPC,
                std::num::NonZeroU16::new(reason as u16).unwrap(),
            ),
        )
    }
}

fn receiver_close_facts(
    runtime: &TaskRuntime,
    descriptor: &TaskDescriptor,
) -> Result<Vec<novarocks_execution_types::ExchangeStreamClose>, HostRejection> {
    if let Some(closes) = runtime
        .inbound_close_facts
        .lock()
        .expect("original pre-success receiver facts")
        .as_ref()
    {
        return Ok(closes.to_vec());
    }
    let retirement = runtime
        .exchange_retirement
        .lock()
        .expect("original receiver author");
    let mut closes = Vec::new();
    for node in descriptor.topology().inbound() {
        let expected = node
            .sources()
            .iter()
            .map(|source| {
                novarocks_execution_types::ExchangeStreamIdentity::try_new(
                    *source,
                    descriptor.identity(),
                    descriptor.task_key(),
                    node.node_id(),
                )
                .expect("original frozen inbound stream")
            })
            .collect::<Vec<_>>();
        let author = retirement.as_ref().ok_or_else(|| {
            internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::ReceiverCloseFactsMissing,
                "registered inbound input has no original receiver close observer",
            ))
        })?;
        let key = novarocks_execution::runtime::task::io::ExchangeReceiverKey {
            task_key: descriptor.task_key(),
            node_id: node.node_id().get(),
        };
        closes.extend(
            author
                .stream_close_facts(key, &expected)
                .map_err(host_failure)?,
        );
    }
    closes.sort_unstable_by_key(|close| close.stream);
    Ok(closes)
}

fn dispose_receiver_capture(captured: Option<RpcReceiverRetirement>) {
    if let Some(mut captured) = captured {
        captured.request_stop();
        captured.close_split_queues();
        let (source, registration) = captured.take_registration_after_ingress();
        // The original physical retirement body owns each foreign destructor.
        drop(source);
        drop(registration);
        captured.dispose_runtime_capture();
        captured.dispose_queue_capture();
    }
}

/// A failed preparation must wake any provider work before resources roll
/// back; an installed task transfers stop responsibility to `remove_receiver`
/// and the runnable's stand-down latch.
struct PreparationStopGuard(Option<ConnectorStopOwner>);

impl PreparationStopGuard {
    fn new(stop: ConnectorStopOwner) -> Self {
        Self(Some(stop))
    }

    fn transfer_to_task(&mut self) {
        self.0 = None;
    }
}

impl Drop for PreparationStopGuard {
    fn drop(&mut self) {
        if let Some(stop) = self.0.take() {
            stop.request_stop();
        }
    }
}

/// Delivers one fragment's events to every owner that has a claim on them.
///
/// A task's events answer to two owners at once: the participation folds
/// runtime-filter evidence under the installed consumer identity, and the task
/// itself owns its metrics. Neither may see the other's facts, and neither may
/// be the one that decides the other's delivery, so the fragment is handed a
/// fan-out rather than a sink that quietly does both jobs.
struct CompositeTaskEventSink {
    sinks: Vec<Arc<dyn TaskEventSink>>,
}

impl CompositeTaskEventSink {
    fn new(sinks: Vec<Arc<dyn TaskEventSink>>) -> Self {
        Self { sinks }
    }
}

impl TaskEventSink for CompositeTaskEventSink {
    fn record(&self, event: TaskEvent) {
        for sink in &self.sinks {
            sink.record(event.clone());
        }
    }
}

/// Samples the original Task's execution counters while its work runs.
struct TaskExecutionCounterSink {
    task_key: UniqueId,
    producer: Mutex<Option<novarocks_worker::TaskStatisticsProducer>>,
}

impl TaskExecutionCounterSink {
    fn new(task_key: UniqueId, producer: novarocks_worker::TaskStatisticsProducer) -> Self {
        Self {
            task_key,
            producer: Mutex::new(Some(producer)),
        }
    }

    fn stop_sampling(&self) {
        let producer = self
            .producer
            .lock()
            .expect("original statistics producer")
            .take();
        // Last producer destruction must occur outside this lock.
        drop(producer);
    }

    fn memory_sampler(&self) -> Option<novarocks_worker::TaskMemorySampler> {
        self.producer
            .lock()
            .expect("original statistics producer")
            .as_ref()
            .and_then(novarocks_worker::TaskStatisticsProducer::memory_sampler)
    }
}

impl TaskEventSink for TaskExecutionCounterSink {
    fn record(&self, event: TaskEvent) {
        let TaskEvent::Progress(progress) = event else {
            return;
        };
        debug_assert_eq!(progress.task_key(), self.task_key);
        let producer = self
            .producer
            .lock()
            .expect("original statistics producer")
            .clone();
        if let Some(producer) = producer {
            producer.sample_execution(None);
        }
    }
}

const TASK_LOCK: &str = "task execution host lock";
const DORMANT_LOCK: &str = "dormant fragment handle lock";

impl RpcTaskExecutionHost {
    #[expect(
        clippy::too_many_arguments,
        reason = "Every execution port this host drives is injected explicitly; \
                  a bundle struct would only move the same list one level away."
    )]
    pub(crate) fn new(
        compiler: Arc<dyn CompiledPackageCompiler>,
        queries: RpcQueryContextRuntime,
        participation_facts: Arc<dyn TaskParticipationFacts>,
        capabilities: Arc<TaskInboundCapabilities>,
        exchange_transmitter: Arc<dyn ExchangeFrameTransmitter>,
        result_writer: Arc<dyn TaskResultWriter>,
        result_retained_budget: Arc<novarocks_worker::result_buffer::ResultRetainedBudget>,
        result_retained_limits: novarocks_worker::WorkerResultRetainedLimits,
        root_producer_pool: Arc<RootProducerPool>,
        exchange_receiver_port: Arc<dyn ExchangeReceiverPort>,
        execution_runtime: Arc<ExecutionRuntime>,
        scan_stream_host: novarocks_worker::ScanStreamHost,
        completion_supervisor: Arc<TaskCompletionSupervisor>,
    ) -> Self {
        Self {
            queries,
            participation_facts,
            capabilities,
            exchange_transmitter,
            result_writer,
            result_retained_budget,
            result_retained_limits,
            root_producer_pool,
            exchange_receiver_port,
            execution_runtime,
            scan_stream_host,
            completion_supervisor,
            split_queues: Arc::new(SplitQueueRegistry::new()),
            tasks: Mutex::new(HashMap::new()),
            compiler,
            #[cfg(test)]
            before_running: Mutex::new(None),
            #[cfg(test)]
            test_pool_pump: None,
            #[cfg(novarocks_dev_controls)]
            test_prepared_program: None,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn with_test_controls(
        mut self,
        controls: Arc<crate::test_controls::RpcTestControls>,
    ) -> Self {
        self.test_controls = Some(controls);
        self
    }

    /// Replaces the fixture compiler while retaining the same package-only path.
    #[cfg(test)]
    pub(crate) fn with_compiled_package_compiler(
        mut self,
        compiler: Arc<dyn CompiledPackageCompiler>,
    ) -> Self {
        self.compiler = compiler;
        self
    }

    fn open_root_result_session(
        &self,
        identity: TaskIdentity,
        sink: Option<&novarocks_local_program::StaticSinkProgram>,
        statistics_source_is_unpivot: bool,
        preparation: &novarocks_worker::TaskPreparationContext,
        preparation_child: &Arc<BackendPreparationChild>,
        memory: &novarocks_execution::runtime::query_memory::QueryMemoryBinding,
    ) -> Result<Option<Arc<RpcRootResultSession>>, HostRejection> {
        let root_session = match sink {
            Some(novarocks_local_program::StaticSinkProgram::RootResult(contract)) => {
                if contract.kind()
                    == novarocks_result_types::RootOutputKind::InternalFacts(
                        novarocks_result_types::InternalResultDomain::StatisticsArtifactV1,
                    )
                    && !statistics_source_is_unpivot
                {
                    return Err(host_failure(RootPreparationFailure::StatisticsSource));
                }
                // V1 input/hydrate coexistence uses the frozen joint root
                // allowance. Legacy Arrow results keep their original limit;
                // both paths still debit the same process budget below.
                let bounded_limits = novarocks_worker::WorkerResultRetainedLimits::try_new(
                    usize::try_from(novarocks_worker::root_result_channel::ROOT_RETAINED_BYTES)
                        .map_err(|source| {
                            host_failure(RootPreparationFailure::LimitWidth {
                                required:
                                    novarocks_worker::root_result_channel::ROOT_RETAINED_BYTES,
                                source,
                            })
                        })?,
                    self.result_retained_limits.per_process().get(),
                )
                .map_err(host_failure)?;
                preparation_child.begin_root_birth().map_err(host_failure)?;
                let channel =
                    novarocks_worker::root_result_channel::RootResultChannel::try_open_with_memory(
                        novarocks_execution::runtime::task::io::RootResultWriteSpec {
                            task: identity,
                            contract: Arc::clone(contract),
                        },
                        Arc::clone(&self.result_retained_budget),
                        bounded_limits,
                        self.execution_runtime.execution_health(),
                        BackendPreparationChild::root_birth_metadata_bytes(),
                        crate::root_result_reader::root_send_metadata_layout_bytes(),
                        Some(memory),
                    );
                let channel = match channel {
                    Ok(channel) => channel,
                    Err(error) => {
                        preparation_child.root_birth_refused();
                        return Err(execution_rejection(error.into_execution()));
                    }
                };
                preparation_child.record_root_birth(&channel);
                let waker = preparation.readiness_waker();
                if let Err(original) = channel.bind_preparation_exit_waker(waker) {
                    // The original birth is already retained. Its real close
                    // precedes returning this invariant refusal to rollback.
                    channel.close(novarocks_execution_types::root_lifetime::RootRetentionClose::ParticipationAborted);
                    drop(original);
                    return Err(internal_failure(BackendPreparationContractFailure::new(
                        BackendPreparationReason::RootExitWakeMismatch,
                        "Root output exit has a different original readiness source",
                    )));
                }
                // The channel is already registered for rollback. A real
                // metadata overage must retain this attempt's original cause.
                if let Err(error) = channel.check_memory_limit() {
                    channel.close(novarocks_execution_types::root_lifetime::RootRetentionClose::ParticipationAborted);
                    return Err(execution_rejection(error.into_execution()));
                }
                match RpcRootResultSession::try_open_prepared(
                    channel.clone(),
                    &self.root_producer_pool,
                    preparation,
                    preparation_child,
                    memory.observation(),
                ) {
                    Ok(session) => {
                        if let Err(error) = channel.check_memory_limit() {
                            channel.close(novarocks_execution_types::root_lifetime::RootRetentionClose::ParticipationAborted);
                            return Err(execution_rejection(error.into_execution()));
                        }
                        Some(session)
                    }
                    Err(error) => {
                        // A session refusal after channel birth still owes an
                        // actual sealed output. This is physical host cleanup,
                        // never an inference from a missing child or Weak.
                        channel.close(novarocks_execution_types::root_lifetime::RootRetentionClose::ParticipationAborted);
                        return Err(host_failure(error));
                    }
                }
            }
            _ => None,
        };
        Ok(root_session)
    }

    /// Receives, provider-validates and compiles the task's package into a
    /// LocalProgram, then prepares its dormant handle and task runtime.
    /// The original Participation supplies query resources. The Task guard
    /// follows local/kernel resources through rollback and actual completion.
    fn prepare_compiled_receiver(
        &self,
        descriptor: &TaskDescriptor,
        input: TaskCreationInput,
        compiler: &dyn CompiledPackageCompiler,
        memory: crate::rpc_query_context::RpcQueryPreparationMemory,
        mut preparation_scope: novarocks_worker::TaskPreparationContext<'_>,
        preparation_child: Arc<BackendPreparationChild>,
    ) -> Result<PreparedRpcReceiver<'_>, HostRejection> {
        let preparation_stop = preparation_scope.view();
        let identity = descriptor.identity();
        let execution = identity.query_execution_id();
        let descriptor_task_key = descriptor.task_key();
        let (static_fragment, assignment) = input.into_parts();
        let carrier = decode_static_package(&static_fragment, FieldPath::root("frozen_fragment"))
            .map_err(protocol_failure)?;
        drop(static_fragment);
        let assignment = take_task_assignment(assignment).ok_or_else(|| {
            internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::MissingAssignment,
                format_args!(
                    "task {identity} creation assignment is not a codec-produced assignment"
                ),
            ))
        })?;

        let established_query_options = self.participation_facts.query_options(execution)?;
        let attempt = SplitQueueKey::new(execution, descriptor_task_key);
        let splits = self.split_queues.open_attempt(
            attempt,
            SplitQueueConfig {
                window_bytes: SPLIT_QUEUE_WINDOW_BYTES,
            },
        );
        // The queue set is opened before the scans bind so a scan can start
        // and block before its first split arrives; the lease rolls it back.
        let lease = SplitQueueRegistration::held(&self.split_queues, attempt);
        let task_stop = ConnectorStopOwner::new();
        let task_control = preparation_scope.runtime_control();
        if let Some(measurements) = task_control.execution_measurements() {
            measurements.bind_memory(memory.binding().memory_context().observe());
        }
        let stop_guard = PreparationStopGuard::new(task_stop.clone());
        let read_context = Arc::new(TaskReadBindingRegistry::new());

        #[cfg(novarocks_dev_controls)]
        let prepared_exit_readiness = preparation_scope.readiness_waker();
        let preparation = preparation_stop.borrow_control();
        let control = TaskPreparationControl::new(task_stop.view(), preparation_stop.clone());
        let type_creation = crate::type_construction::TypeConstruction::try_new(
            task_stop.view(),
            preparation_stop.clone(),
        )
        .map_err(|error| type_construction_failure_to_host(&error))?;
        let type_scopes = super::compiled_package::CompiledTypeScopes::new(&type_creation);
        #[cfg(novarocks_dev_controls)]
        let type_scopes = type_scopes.with_value_observation(
            crate::task_execution_observation::PreparedTaskValueObservation::resolve(
                self.queries.observation_controls().as_deref(),
                identity,
            ),
        );
        let mut request = |layout| type_creation.request_layout(layout);
        let mut opaque = |bytes| type_creation.request_opaque_upper_bound(bytes);
        let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
            type_creation.storage_lifetime(),
            &mut request,
            &mut opaque,
        );
        let mut metadata_journal = super::TypeMaterializationJournal::default();
        let mut type_host =
            super::TypeMaterializationHost::new(&preparation, &mut metadata_journal);
        let mut project_journal = super::ProjectMetadataJournal::default();
        let mut project_host = super::ProjectMetadataHost::new(&preparation, &mut project_journal);
        let compiled = compiler.compile_with_metadata_hosts(
            carrier.package(),
            CompiledTaskOptions {
                pipeline_dop: descriptor.pipeline_dop(),
            },
            &mut creation,
            &type_scopes,
            &control,
            &mut type_host,
            &mut project_host,
        );
        // Fixed local facts only: no metadata text or query-id metric labels.
        tracing::debug!(resource_scope = "be-type-materialization", receipt = ?metadata_journal, "type materialization resource receipt");
        tracing::debug!(resource_scope = "project-compile-metadata", receipt = ?project_journal, "Project compilation resource receipt");
        // The typed invariant reason is static local compiler vocabulary.
        // Keep arbitrary error/provider details out of diagnostics and the wire.
        if let Err(CompiledPackageError::Compile(
            novarocks_local_compiler::FragmentCompileError::Invalid(reason),
        )) = &compiled
        {
            tracing::warn!(
                task = %identity,
                pipeline_dop = descriptor.pipeline_dop().get(),
                reason = *reason,
                "local compiler rejected a fragment invariant"
            );
        }
        if let Err(CompiledPackageError::Compile(
            novarocks_local_compiler::FragmentCompileError::Unsupported { node, feature },
        )) = &compiled
        {
            // Both fields are static compiler vocabulary, never Provider payload.
            tracing::warn!(
                task = %identity,
                pipeline_dop = descriptor.pipeline_dop().get(),
                node = ?node,
                feature = *feature,
                "local compiler rejected an unsupported fragment"
            );
        }
        let compiled = compiled.map_err(|error| compiled_package_rejection(identity, error))?;
        if let Some(node) = compiled.multicast_observation_node()
            && let Some(measurements) = task_control.execution_measurements()
        {
            measurements.bind_multicast_sink(node);
        }
        let program = compiled.program();
        let managed = self
            .participation_facts
            .validate_task_catalogs(execution, descriptor.catalog_handles())?;
        let task_catalogs = if managed {
            let handles = descriptor.share_catalog_handles().ok_or_else(|| {
                super::catalog_authority::rejection(
                    super::catalog_authority::CatalogAuthorityFailure::TaskSubset,
                )
            })?;
            super::catalog_authority::validate_compiled_task_catalogs(program, &handles)?;
            Some(handles)
        } else {
            None
        };
        let typed_runtime = self.typed_scan_runtime(
            execution,
            established_query_options.identity(),
            descriptor_task_key,
            Arc::clone(&read_context),
            Arc::clone(&splits),
            task_catalogs,
        )?;
        let runtime_filters = &compiled.runtime_filters;
        // The bindings this program's runtime-filter sites bind. They decide
        // whether the task needs the participation's filter session. The
        // session must host exactly these bindings for this instance.
        let runtime_filter_bindings =
            program_runtime_filter_bindings(program.graph().requirements(), runtime_filters)
                .map_err(protocol_failure)?;
        let sink = program.graph().sink().ok_or_else(|| {
            internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::MissingSink,
                format_args!("task {identity} compiled program has no static sink"),
            ))
        })?;
        let sink_kind = compiled_sink_kind(Some(sink)).map_err(internal_failure)?;

        let instance_input = project_task_instance(
            descriptor,
            assignment.into_wire().map_err(internal_failure)?,
            established_query_options.runtime().as_ref().clone(),
            sink_kind,
        )
        .map_err(protocol_failure)?;
        let scan_assignments =
            compiled_scan_assignments(identity, descriptor, program, &instance_input)?;
        // Every compiled scan binds its typed source here, before anything is
        // published: a refusal rolls back this attempt's lease and local state.
        let scans = bind_compiled_scans(
            program,
            &CompiledScanTaskFacts {
                control: &control,
                measurements: task_control.execution_measurements(),
                physical_input_bytes: task_control.physical_input_bytes(),
                runtime: &typed_runtime,
                scan_sources: preparation_scope
                    .scan_sources()
                    .with_task_memory(memory.binding())
                    .map_err(|error| {
                        memory_admission_failure_to_host(
                            identity,
                            crate::rpc_query_context::RpcTaskAdmissionError::Binding(error),
                        )
                    })?,
                query_options: &instance_input.query_options,
                identity: established_query_options.identity(),
                stop: task_stop.view(),
                runtime_filters,
                #[cfg(novarocks_dev_controls)]
                observation_controls: self.queries.observation_controls(),
                #[cfg(novarocks_dev_controls)]
                reader_close_hold: self.test_controls.as_ref().map(|controls| {
                    fault::connector_reader_close_hold(Arc::clone(controls), identity)
                }),
            },
        )
        .map_err(protocol_failure)?;
        // Every compiled writer binds its write capability and every finish
        // its carrier validator here, before anything is published; a write
        // execution is opened only when a driver activates.
        let mut writers = bind_compiled_writers(
            program,
            &CompiledWriteTaskFacts {
                physical_written_bytes: task_control.physical_written_bytes(),
                #[cfg(novarocks_dev_controls)]
                test_controls: self.test_controls.clone(),
                #[cfg(novarocks_dev_controls)]
                observation_controls: self.queries.observation_controls(),
                worker_process_id: identity.worker_process_id(),
                runtime: &typed_runtime,
                task_key: descriptor_task_key,
                query_options: &instance_input.query_options,
                identity: established_query_options.identity(),
                stop: task_stop.view(),
            },
            descriptor.topology(),
        )
        .map_err(protocol_failure)?;
        let sink_assignment = compiled_task_sink_assignment_with_multicast_edges(
            sink,
            program.graph().summaries(),
            compiled.multicast_edges(),
            &instance_input.sink_edge_ids,
            descriptor_task_key,
            descriptor.topology(),
        )
        .map_err(protocol_failure)?;
        let instance = TaskInstanceSpec::new(
            novarocks_execution_types::FragmentContractVersion::CURRENT,
            instance_input.query_id,
            instance_input.task_key,
            scan_assignments,
            instance_input.exchange_inputs,
            sink_assignment,
            TaskRuntimeOptions::new(
                instance_input.query_options,
                instance_input.typed_result_sink,
            ),
            instance_input.pipeline_dop,
            instance_input.instance_ordinal,
        );
        let novarocks_worker::TaskPreparationCapture {
            completion_work: admitted_work,
            start,
            terminal,
            statistics,
            dynamic_filters,
            final_statistics,
            completion_exit,
        } = preparation_scope.take_capture().map_err(host_failure)?;
        let kernel_control = Arc::clone(&task_control);
        let root_session = self.open_root_result_session(
            identity,
            program.graph().sink(),
            matches!(
                program.graph().nodes()[program.graph().root().index()].kind(),
                novarocks_local_program::ProgramNodeKind::Unpivot { .. }
            ),
            &preparation_scope,
            &preparation_child,
            memory.binding(),
        )?;
        let root_channel = root_session
            .as_ref()
            .map(|session| Arc::clone(session.channel()));
        #[cfg(test)]
        let root_session_observation = root_session.as_ref().map(Arc::downgrade);
        let root_display_id = i32::try_from(program.graph().root().index()).map_err(|source| {
            internal_failure(BackendPreparationIndexError {
                index: program.graph().root().index(),
                source,
            })
        })?;
        // This is the original Arc birth. Submission and the private loan
        // borrow this same immutable backing, with no recreated program.
        let compiled = compiled.into_preparation();

        let profiler = established_query_options
            .runtime()
            .enable_profile()
            .then(|| fragment_root_profiler(root_display_id));
        let edges = ExchangeEdgeGates::from_frozen_edges(descriptor.topology().outbound())
            .map_err(protocol_failure)?;
        // Hold only the validated queue handles. Registry close drains the
        // map, but the final sample must still see the real FIFO watermarks.
        if !descriptor.split_plan_nodes().is_empty() {
            let mut queues: Vec<_> = descriptor
                .split_plan_nodes()
                .iter()
                .map(|&node| (node, splits.queue(node.get())))
                .collect();
            queues.sort_unstable_by_key(|(node, _)| *node);
            #[cfg(novarocks_dev_controls)]
            if let Some(observations) = self.queries.observation_controls()
                && let Some(observer) = observations
                    .observation_for(
                        novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                        execution,
                    )
                    .map_err(|detail| {
                        internal_failure(BackendPreparationContractFailure::new(
                            BackendPreparationReason::TestControl,
                            detail,
                        ))
                    })?
            {
                for &(node, ref queue) in &queues {
                    let observer = observer.clone();
                    let attribution = memory.binding().memory_context().observe();
                    queue.bind_observer(move |event, stats| {
                        use novarocks_execution::connector::scan_queue::QueueEvent;
                        use novarocks_observation_markers as markers;
                        let node = node.get();
                        let marker = match event {
                            QueueEvent::Offer => markers::TASK_SPLIT_QUEUE_OFFER,
                            QueueEvent::Dequeue => markers::TASK_SPLIT_QUEUE_DEQUEUE,
                            QueueEvent::Close => markers::TASK_SPLIT_QUEUE_CLOSE,
                        };
                        observer.observe(&format!("{marker} execution_id={}:{}:{} backend={} stage={} task={} attempt={} task_key={:x}:{:x} instance={}:{} plan_node={node} queued_bytes={} queued_items={} received={:?} dequeued={:?} sealed={} closed={} task_bytes={} peak_bytes={}",
                            execution.query_id().high(), execution.query_id().low(), execution.attempt_id().get(),
                            identity.worker_process_id(), identity.stage_id().get(), identity.task_id().get(), execution.attempt_id().get(),
                            descriptor_task_key.high(), descriptor_task_key.low(), descriptor_task_key.high(), descriptor_task_key.low(),
                            stats.queued_bytes, stats.queued_splits, stats.max_accepted_sequence, stats.dequeued_through, stats.no_more_splits, stats.closed, attribution.accounted_bytes(), attribution.peak_bytes()));
                    });
                }
            }
            statistics.bind_split_sampler(move || {
                queues
                    .iter()
                    .map(|(node, queue)| queue.progress(*node))
                    .collect()
            });
        }
        let execution_counter_sink = Arc::new(TaskExecutionCounterSink::new(
            descriptor_task_key,
            statistics,
        ));
        let event_sink: Arc<dyn TaskEventSink> = Arc::new(CompositeTaskEventSink::new(vec![
            self.participation_facts
                .runtime_filter_event_sink(execution, descriptor_task_key),
            Arc::clone(&execution_counter_sink) as Arc<dyn TaskEventSink>,
        ]));
        // Resolved before installation, so a task whose bindings differ from
        // what its participation installed for it is refused with nothing to
        // roll back but this attempt's local state.
        let runtime_filter = self
            .participation_facts
            .runtime_filter_session_for_bindings(
                execution,
                descriptor_task_key,
                &runtime_filter_bindings,
            )
            .map_err(|cause| HostRejection::from_domain(TaskFailureCategory::Protocol, cause))?;
        let admission = self
            .queries
            .prepare_admission_with_memory(memory, runtime_filter);
        // Scan sources open their providers only when preparation binds them,
        // which needs the admitted Task memory context installed first.
        typed_runtime
            .install_connector_resource_binding(
                admission.query_memory().expect("validated Task memory"),
            )
            .map_err(internal_failure)?;
        if writers.has_writers() {
            let resources = typed_runtime
                .admitted_connector_resources_for_bound_task(execution)
                .map_err(internal_failure)?;
            writers.install_resources(resources);
        }
        let submission = CompiledTaskSubmission::try_new_with_writers(
            Arc::clone(compiled.program()),
            scans,
            writers,
            instance,
        )
        .map_err(protocol_failure)?;
        // The prepared program keeps its exact Task memory binding through installation.
        let project_binding = admission
            .query_memory()
            .cloned()
            .expect("validated preparation memory reaches admission");
        let mut context = admission
            .into_prepare_context(
                profiler,
                Arc::clone(&self.exchange_transmitter),
                Arc::clone(&self.result_writer),
                event_sink,
                identity,
                task_control,
                admitted_work,
            )
            .with_exchange_receiver_port(Arc::clone(&self.exchange_receiver_port))
            .with_registration_owned_exchange_receivers()
            .with_execution_runtime(Arc::clone(&self.execution_runtime))
            .with_edge_gates(Arc::clone(&edges));
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = &self.test_controls {
            context = context.with_join_build_control(Some(Arc::new(
                crate::join_build_test_control::JoinBuildHold::new(identity, Arc::clone(controls)),
            )));
            let controls = Arc::clone(controls);
            context = context.with_content_apply_insert_control(Arc::new(move |driver_id| {
                drop_content_apply_insert(&controls, identity, descriptor_task_key, driver_id)
            }));
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(observations) = self.queries.observation_controls()
            && let Some(observer) = observations
                .observation_for(
                    novarocks_observation_markers::ObservationAction::ExchangeSnapshot.as_str(),
                    execution,
                )
                .map_err(|detail| {
                    internal_failure(BackendPreparationContractFailure::new(
                        BackendPreparationReason::TestControl,
                        detail,
                    ))
                })?
        {
            if let Some(channel) = &root_channel
                && let Some(progress) = observations
                    .observation_for(
                        novarocks_observation_markers::ObservationAction::RootAcknowledgement
                            .as_str(),
                        execution,
                    )
                    .map_err(|detail| {
                        internal_failure(BackendPreparationContractFailure::new(
                            BackendPreparationReason::TestControl,
                            detail,
                        ))
                    })?
            {
                channel.observe_queue(
                    progress,
                    self.execution_runtime.node_memory().observation_origin(),
                );
            }
            let receiver = novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort::new(self.execution_runtime.clone()).with_test_observer(observer.clone());
            context = context
                .with_exchange_test_observer(Some(observer))
                .with_exchange_receiver_port(Arc::new(receiver));
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(observations) = self.queries.observation_controls()
            && let Some(observer) = observations
                .observation_for(
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    execution,
                )
                .map_err(|detail| {
                    internal_failure(BackendPreparationContractFailure::new(
                        BackendPreparationReason::TestControl,
                        detail,
                    ))
                })?
        {
            if let Some(root) = &root_session {
                let hold = self
                    .test_controls
                    .as_ref()
                    .map(|controls| {
                        controls.claim_task(
                            novarocks_dev_controls::QueryLifecycleFaultKind::RootStagePending,
                            identity,
                            false,
                        )
                    })
                    .transpose()
                    .map_err(|detail| {
                        internal_failure(BackendPreparationContractFailure::new(
                            BackendPreparationReason::TestControl,
                            detail,
                        ))
                    })?
                    .flatten();
                root.bind_task_protocol_observer(
                    Arc::clone(&observer),
                    self.root_producer_pool.thread_count(),
                    hold,
                );
            }
            context = context.with_task_protocol_test_observer(observer);
        }
        if let Some(session) = root_session {
            context = context.with_root_result_session(session);
        }
        let kernel_construction = preparation_child
            .reserve_local_task()
            .map_err(|cause| HostRejection::from_failure(failure_category(&cause), cause))?;
        let prepared = match compiled.rpc_metadata_loan() {
            Some(source) => {
                let mut host = super::project_materialization::CompiledProjectMetadataHost::new(
                    source,
                    &preparation,
                    &control,
                    &mut project_journal,
                );
                novarocks_execution::runtime::task::prepare_compiled_task_with_metadata_host(
                    submission, context, &mut host,
                )
            }
            // Independently assembled products use their original route before
            // any bounded-rpc author or preparation metadata admission.
            None => prepare_compiled_task(submission, context),
        };
        // Bind the complete frozen stream roster and the same Task conclusion
        // owner before Installed can authorize backend delivery. Decoding failures
        // remain originating proposals even when their RPC reply has been lost.
        let prepared = prepared.map_err(|error| preparation_failure_to_host(identity, &error))?;
        for input in descriptor.topology().inbound() {
            let order = compiled
                .program()
                .exchange_inputs()
                .values()
                .find(|binding| {
                    i32::try_from(binding.receiver_node).ok() == Some(input.node_id().get())
                })
                .ok_or_else(|| {
                    internal_failure(BackendPreparationContractFailure::new(
                        BackendPreparationReason::MissingAssignment,
                        "validated Exchange receiver is absent from the compiled program",
                    ))
                })?
                .order;
            let streams = input
                .sources()
                .iter()
                .map(|source| {
                    novarocks_execution_types::ExchangeStreamIdentity::try_new(
                        *source,
                        identity,
                        descriptor.task_key(),
                        input.node_id(),
                    )
                    .map_err(|source| host_failure(RpcInboundCloseFailure::InvalidStream(source)))
                })
                .collect::<Result<Vec<_>, _>>()?;
            self.exchange_receiver_port
                .bind_unit_receiver_with_memory(
                    novarocks_execution::runtime::task::io::ExchangeReceiverKey {
                        task_key: descriptor.task_key(),
                        node_id: input.node_id().get(),
                    },
                    streams,
                    Arc::new(
                        novarocks_execution::runtime::runtime_state::RuntimeErrorState::for_task(
                            Arc::clone(&kernel_control),
                        ),
                    ),
                    self.execution_runtime
                        .exchange_flow_limits()
                        .max_unit_payload_bytes() as u64,
                    project_binding.clone(),
                    order,
                )
                .map_err(host_failure)?;
        }
        let inbound_close_facts = Arc::new(Mutex::new(None));
        let captured_facts = Arc::clone(&inbound_close_facts);
        let receiver = Arc::clone(&self.exchange_receiver_port);
        let inbound_descriptor = descriptor.clone();
        let dormant = prepared.with_success_validator(move || {
            let closes = rpc_inbound_close_facts(receiver.as_ref(), &inbound_descriptor)?;
            validate_rpc_strict_inputs(&inbound_descriptor, &closes)?;
            *captured_facts.lock().expect("backend inbound close facts") =
                Some(closes.into_boxed_slice());
            Ok(())
        });
        kernel_construction.install(dormant, kernel_control);
        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = self.test_controls.as_deref()
            && let Some(cause) = preparation_child
                .inject_prepared_exit_failure(
                    controls,
                    self.scan_stream_host.runtime_for_test(),
                    prepared_exit_readiness,
                )
                .map_err(|detail| {
                    internal_failure(BackendPreparationContractFailure::new(
                        BackendPreparationReason::TestControl,
                        detail,
                    ))
                })?
        {
            return Err(HostRejection::from_failure(failure_category(&cause), cause));
        }

        tracing::debug!(resource_scope = "project-prepare-metadata", receipt = ?project_journal, "Project preparation resource receipt");
        #[cfg(novarocks_dev_controls)]
        crate::task_execution_observation::emit_prepared_task_dop(
            self.queries.observation_controls().as_deref(),
            identity,
            descriptor.task_key(),
            descriptor.pipeline_dop().get(),
        );
        let installation = novarocks_worker::PreparedTaskInstallation::new(
            PreparedTaskFacts::new(sink_kind),
            root_channel.clone(),
        )?;
        if let Some(channel) = &root_channel {
            #[cfg(novarocks_dev_controls)]
            crate::task_execution_observation::emit_prepared_client_root(
                self.queries.observation_controls().as_deref(),
                identity,
                &channel.spec().contract,
            );
        }
        Ok(PreparedRpcReceiver {
            runtime: Arc::new(TaskRuntime {
                attempt,
                stop: task_stop,
                memory: project_binding,
                deadline: established_query_options.runtime().query_deadline.clone(),
                #[cfg(test)]
                split_observer: Default::default(),
                sink_kind,
                preparation: preparation_child,
                start: Mutex::new(Some(start)),
                terminal: Mutex::new(Some(terminal)),
                final_statistics: Mutex::new(Some(final_statistics)),
                completion_exit: Mutex::new(Some(completion_exit)),
                exchange_retirement: Mutex::new(None),
                normal_close_facts: Mutex::new(None),
                inbound_close_facts,
                edges,
                splits,
                #[cfg(novarocks_dev_controls)]
                replay_gate: Mutex::new(None),
                #[cfg(novarocks_dev_controls)]
                split_hold: Default::default(),
                read_context,
                execution_counter_sink,
                dynamic_filters,
                root_channel,
                #[cfg(test)]
                root_session_observation,
            }),
            splits: lease,
            stop: stop_guard,
            installation,
            #[cfg(novarocks_dev_controls)]
            test_program: self
                .test_prepared_program
                .as_ref()
                .map(|_| compiled.program().clone()),
        })
    }

    fn task_runtime(&self, identity: TaskIdentity) -> Option<Arc<TaskRuntime>> {
        self.tasks.lock().expect(TASK_LOCK).get(&identity).cloned()
    }

    /// Capture only the original receiver metadata while the caller's real
    /// inbound writer fence is held. A poisoned inventory remains installed;
    /// neither a lock failure nor an absent field supplies exit evidence.
    fn take_receiver_retirement(
        &self,
        descriptor: &TaskDescriptor,
    ) -> Result<Option<RpcReceiverRetirement>, ReceiverCaptureLock> {
        let mut tasks = self.tasks.lock().map_err(|_| ReceiverCaptureLock::Tasks)?;
        let Some(runtime) = tasks.get(&descriptor.identity()).cloned() else {
            return Ok(None);
        };
        // Until the last fallible lock succeeds, the map retains its original
        // strong runtime. The temporary metadata loan cannot destroy it even
        // when a poisoned-lock error unwinds this short capture operation.
        let retirement = runtime
            .exchange_retirement
            .lock()
            .map_err(|_| ReceiverCaptureLock::Retirement)?
            .take();
        let captured = RpcReceiverRetirement {
            task: descriptor.identity(),
            runtime: ManuallyDrop::new(Some(runtime)),
            retirement: ManuallyDrop::new(retirement),
            queues: ManuallyDrop::new(Some(self.split_queues.clone())),
        };
        // captured strongly owns the same runtime before the map's metadata
        // reference is released. No last-reference Drop can run in this fence.
        drop(tasks.remove(&descriptor.identity()));
        Ok(Some(captured))
    }

    /// Withdraw ingress and move the same original captures under that exact
    /// delivery writer fence. Execute their independent cleanup stages only
    /// after this method returns, in the original admitted host cleanup Work.
    /// This is not connected to the old synchronous Registry retirement path.
    pub fn capture_receiver_after_removal(
        &self,
        descriptor: &TaskDescriptor,
    ) -> Result<Option<RpcReceiverRetirement>, HostRejection> {
        let mut captured = self
            .capabilities
            .remove_with_capture(descriptor, || self.take_receiver_retirement(descriptor))
            .map_err(host_failure)?;
        self.bind_failed_receiver_retirement(descriptor, &mut captured);
        Ok(captured)
    }

    fn bind_failed_receiver_retirement(
        &self,
        descriptor: &TaskDescriptor,
        captured: &mut Option<RpcReceiverRetirement>,
    ) {
        if let Some(captured) = captured
            && let Some(retirement) = captured.retirement.as_mut()
            && self.capabilities.task_route_failure_stopped(descriptor)
        {
            retirement.record_failure_stop();
        }
    }

    /// Close using the actual receiver author's exact facts, preserving strict
    /// MustDrain validation and the original normal-close retained reservation.
    /// Invalid facts transfer no captures. A valid closure only moves metadata
    /// under its writer fence; no receiver hook or opaque destructor runs there.
    /// The Service must bind returned captures to its original cleanup Work;
    /// this method supplies no work/source exit or Task-retirement proof.
    pub fn capture_receiver_after_normal_close(
        &self,
        descriptor: &TaskDescriptor,
        closes: Vec<novarocks_execution_types::ExchangeStreamClose>,
    ) -> Result<Option<RpcReceiverRetirement>, HostRejection> {
        let mut captured = None;
        self.capabilities
            .close_normally_with_facts(descriptor, closes, || {
                captured = Some(self.take_receiver_retirement(descriptor));
            })?;
        // The checked capability operation has returned, releasing both its
        // writer fence and capability state lock. Only neutral error projection
        // happens here; actual capture disposal remains the host's next phase.
        let mut captured = captured
            .expect("the checked normal close invoked its original capture once")
            .map_err(host_failure)?;
        self.bind_failed_receiver_retirement(descriptor, &mut captured);
        Ok(captured)
    }

    /// Assembles the runtime inputs a typed connector scan needs.
    ///
    /// The queue set is opened here rather than on first delivery so a task's
    /// scan can start, and block, before any split has arrived.
    fn typed_scan_runtime(
        &self,
        execution: QueryExecutionId,
        identity: &novarocks_connector_types::OperationIdentity,
        task_key: UniqueId,
        read_context: Arc<TaskReadBindingRegistry>,
        splits: Arc<SplitQueues<ReceivedReadSplit>>,
        task_catalogs: Option<Arc<[CatalogHandle]>>,
    ) -> Result<TypedScanRuntime, HostRejection> {
        // Role-local and credential-free: object-store access stays with the
        // binding owner, which is the participation.
        let session = ConnectorSession::try_new(
            format!(
                "{}:{}:{}",
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get()
            ),
            match identity {
                novarocks_connector_types::OperationIdentity::Statement(subject) => {
                    subject.user().as_ref()
                }
                novarocks_connector_types::OperationIdentity::Background => "",
            },
            "UTC",
            "en_US",
            std::time::SystemTime::now(),
        )
        .map_err(internal_failure)?;

        let facts = Arc::clone(&self.participation_facts);
        let runtime_filter: RuntimeFilterSessionResolver = Arc::new(move || {
            // Resolution is deferred to bind time on purpose: decode happens
            // before the task is installed, and a scan that binds a filter
            // must see the same session the fragment was prepared with.
            facts.runtime_filter_session(execution, task_key, true)
        });
        let facts = Arc::clone(&self.participation_facts);
        let catalog_read_execution: CatalogReadExecutionResolver =
            Arc::new(move |handle| facts.catalog_read_execution(execution, handle));
        let facts = Arc::clone(&self.participation_facts);
        let catalog_write_execution: CatalogWriteExecutionResolver =
            Arc::new(move |handle| facts.catalog_write_execution(execution, handle));

        let participation_storage = self.participation_facts.storage_resolver(execution)?;
        let storage: Arc<dyn ConnectorStorageResolver> = match task_catalogs {
            Some(handles) => Arc::new(super::catalog_authority::TaskCatalogStorageResolver {
                handles,
                participation: participation_storage,
            }),
            None => participation_storage,
        };
        Ok(TypedScanRuntime::new(
            execution,
            catalog_read_execution,
            catalog_write_execution,
            splits,
            session,
            runtime_filter,
            read_context,
            storage,
            self.scan_stream_host.clone(),
        ))
    }

    /// Enqueues one split batch into the queue of the plan node it names.
    ///
    /// Only the delivery is here. Which batches are new, which are idempotent
    /// and which conflict is the domain owner's classification, and the
    /// receipt it publishes comes from its own watermark — not from the queue.
    fn deliver_splits(
        &self,
        runtime: &TaskRuntime,
        identity: TaskIdentity,
        task_key: UniqueId,
        assignment: &SplitAssignment,
        _operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<u64, HostRejection> {
        let node = assignment.plan_node_id();
        let queue = runtime.splits.queue(node);
        let control = SplitDecodeControl(runtime);
        let mut sequences = Vec::with_capacity(assignment.splits().len());
        for split in assignment.splits() {
            control.check().map_err(execution_rejection)?;
            sequences.push(SplitSequenceEvidence::new(
                split.sequence_id(),
                split.plan_node_id(),
            ));
        }
        // Queue state classifies duplicates before any provider payload is
        // decoded, so a retransmission at or below the watermark never
        // recovers provider data.
        // A delivery that lands after this plan node stopped taking input is
        // moot, not illegal. The queue closes when the consumer needs nothing
        // more, which is ordinary early termination: a LIMIT that already has
        // its rows, an exchange whose downstream went away. The coordinator
        // cannot know that happened, so it has done nothing wrong by still
        // delivering, and the splits are genuinely unneeded -- refusing them
        // fails a query that had already read everything it asked for.
        //
        // The answer is the node's measured depth, not an absent one: the
        // coordinator refuses a receipt with no depth, correctly, because an
        // unreported depth is not zero. A closed queue can still be measured,
        // so this reports what it actually holds rather than defaulting.
        //
        // The case that stays a refusal is the coordinator contradicting itself,
        // sending more splits to a node it already sealed. The queue reports
        // that separately as AfterNoMoreSplits under the Protocol category,
        // so respecting its own distinction is all this needs.
        let preflight = match queue.preflight_sequences(node, &sequences) {
            Ok(preflight) => preflight,
            Err(error) if error.kind() == SplitQueueErrorKind::Closed => {
                return Ok(queue.stats().queued_splits as u64);
            }
            Err(error) => return Err(split_queue_rejection(error)),
        };
        control.check().map_err(execution_rejection)?;
        #[cfg(novarocks_dev_controls)]
        if !preflight.new_sequences().is_empty()
            && let Some(controls) = self.test_controls.as_ref()
            && let Some(hold) = split_consumption_hold::reserve(
                controls,
                identity,
                node,
                &queue,
                runtime.stop.view(),
                self.scan_stream_host.runtime_for_test(),
            )
            .map_err(|detail| {
                internal_failure(BackendPreparationContractFailure::new(
                    BackendPreparationReason::TestControl,
                    detail,
                ))
            })?
        {
            runtime.split_hold.set(hold).map_err(|_| {
                internal_failure(BackendPreparationContractFailure::new(
                    BackendPreparationReason::TestControl,
                    "scan consumption pause was already reserved",
                ))
            })?;
        }
        let mut received = Vec::with_capacity(preflight.new_sequences().len());
        if !preflight.new_sequences().is_empty() {
            let binding = runtime.read_context.resolve(node).ok_or_else(|| {
                protocol_failure(BackendPreparationContractFailure::new(BackendPreparationReason::UnknownSplitRead, format_args!(
                    "split assignment names plan node {node}, which has no typed connector read execution"
                )))
            })?;
            let decoder = binding.decoder();
            // A watermark partitions the strictly ordered sequence into a
            // duplicate prefix and a fresh suffix. Never touch private bytes
            // in that prefix, even on a partial retransmission.
            for split in &assignment.splits()[preflight.duplicate_sequences().len()..] {
                control.check().map_err(execution_rejection)?;
                let decoded = decoder
                    .decode_scheduled_split(split, &control)
                    .map_err(split_decode_rejection)?;
                let (evidence, split) = decoded.into_parts();
                received.push(ReceivedReadSplit::new(
                    evidence.sequence_id(),
                    evidence.plan_node_id(),
                    split,
                ));
            }
        }
        control.check().map_err(execution_rejection)?;
        #[cfg(novarocks_dev_controls)]
        let was_sealed = queue.stats().no_more_splits;
        let outcome =
            match queue.offer_splits_checked(node, received, assignment.no_more_splits(), || {
                control.check()
            }) {
                Ok(outcome) => outcome.map_err(execution_rejection)?,
                Err(error) if error.kind() == SplitQueueErrorKind::Closed => {
                    return Ok(queue.stats().queued_splits as u64);
                }
                Err(error) => return Err(split_queue_rejection(error)),
            };
        // Acceptance evidence for distributed runs: it proves a real remote
        // assignment reached this task, which a single-process smoke cannot
        // show. The retired fragment service emitted this from its own
        // delivery path; the cutover moved the work here and has to move the
        // evidence with it, or every case asserting it counts zero on a
        // cluster where splits are in fact being delivered.
        #[cfg(novarocks_dev_controls)]
        if let Some(sink) = self
            .queries
            .observation_controls()
            .as_deref()
            .map(|controls| {
                controls.observation_for(
                    novarocks_observation_markers::ObservationAction::ReaderMarker.as_str(),
                    identity.query_execution_id(),
                )
            })
            .transpose()
            .map_err(|detail| {
                internal_failure(BackendPreparationContractFailure::new(
                    BackendPreparationReason::TestControl,
                    detail,
                ))
            })?
            .flatten()
        {
            let execution_id = identity.query_execution_id();
            let observed_task_key = task_key;
            let duplicate_count = preflight.duplicate_sequences().len();
            sink.observe(&format!(
                "{} execution_id={}:{}:{} task_key={:x}:{:x} plan_node={} enqueued={} duplicate={} accepted_through={} operation={} logical_seal={} split_bytes={}", novarocks_observation_markers::TASK_SPLIT_ASSIGNMENT_ACCEPTED,
                execution_id.query_id().high(),
                execution_id.query_id().low(),
                execution_id.attempt_id().get(),
                observed_task_key.high(),
                observed_task_key.low(),
                node,
                outcome.enqueued.len(),
                duplicate_count,
                outcome.max_accepted_sequence.unwrap_or_default(),
                _operation,
                !was_sealed && outcome.no_more_splits,
                assignment.as_proto().splits.iter().map(|split|prost::Message::encoded_len(split).to_string()).collect::<Vec<_>>().join(","),
            ));
            if duplicate_count > 0 {
                sink.observe(&format!(
                    "{} execution_id={}:{}:{} task_key={:x}:{:x} plan_node={} duplicate={} duplicate_splits_skipped={}", novarocks_observation_markers::TASK_SPLIT_ASSIGNMENT_DUPLICATE,
                    execution_id.query_id().high(),
                    execution_id.query_id().low(),
                    execution_id.attempt_id().get(),
                    observed_task_key.high(),
                    observed_task_key.low(),
                    node,
                    duplicate_count,
                    queue.stats().duplicate_splits_skipped,
                ));
            }
            if outcome.no_more_splits {
                sink.observe(&format!(
                    "{} execution_id={}:{}:{} task_key={:x}:{:x} plan_node={}",
                    novarocks_observation_markers::TASK_SPLIT_NO_MORE,
                    execution_id.query_id().high(),
                    execution_id.query_id().low(),
                    execution_id.attempt_id().get(),
                    observed_task_key.high(),
                    observed_task_key.low(),
                    node,
                ));
            }
        }
        // Measured after the offer, because that is what the sender needs:
        // how full this node's queue is now, not how full it was before it
        // sent. Defaulting it to zero would tell the sender the task is idle
        // and invite it to keep filling a queue that is already full.
        // Only this successful, open-queue duplicate path can release input.
        // Closed/retired answers and an Idempotent registry verdict cannot.
        #[cfg(novarocks_dev_controls)]
        if let Some(gate) = runtime
            .replay_gate
            .lock()
            .expect("task replay gate lock")
            .as_ref()
            && assignment.no_more_splits()
            && !sequences.is_empty()
            && preflight.duplicate_sequences().len() == sequences.len()
        {
            gate.observe_duplicate(
                identity,
                _operation,
                node,
                sequences.first().expect("nonempty").sequence_id(),
                sequences.last().expect("nonempty").sequence_id(),
            );
        }
        Ok(queue.stats().queued_splits as u64)
    }

    /// Recovers the typed split batch a neutral domain payload carries.
    ///
    /// The neutral layer cannot name a generated message, so the payload
    /// arrives as an opaque handle whose stored representation is the exact
    /// assignment the central codec decoded. Re-parsing it here re-applies the
    /// codec's own bounds rather than trusting the handle's shape.
    fn split_assignment(
        payload: &dyn CodecOwnedContent,
        control: &SplitDecodeControl<'_>,
    ) -> Result<SplitAssignment, HostRejection> {
        let raw = stored_message::<connector_dto::SplitAssignment>(payload).ok_or_else(|| {
            internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::WrongSplitCarrier,
                "split domain payload is not a split assignment",
            ))
        })?;
        let raw = raw.clone();
        control.check().map_err(execution_rejection)?;
        let assignment = SplitAssignment::parse(
            raw,
            novarocks_rpc_codec::FieldPath::root("split_assignment"),
        );
        control.check().map_err(execution_rejection)?;
        assignment.map_err(|error| {
            use novarocks_execution_types::failure::{FailureClass, FailureProjection};
            match error.failure_fact().class() {
                FailureClass::Resource | FailureClass::Control => host_failure(error),
                _ => protocol_failure(error),
            }
        })
    }
}

impl TaskExecutionHost for RpcTaskExecutionHost {
    fn close_participation_admission(&self, participation: ParticipationRef) {
        self.capabilities.close_participation(participation);
    }

    fn abort_participation_admission(&self, participation: ParticipationRef) {
        self.capabilities.abort_participation(participation);
    }

    fn forget_participation_admission(&self, participation: ParticipationRef) {
        self.capabilities.forget_participation(participation);
    }

    fn retains_normal_close(&self, participation: ParticipationRef) -> bool {
        self.capabilities.retains_normal_close(participation)
    }

    /// Interprets the winner's static plan and prepares the whole fragment.
    ///
    /// This is the only place a task's static plan is decoded, and only the
    /// backend that won the task's creation reaches it; a create that named an
    /// existing identity was answered by the owner without calling here, so
    /// its body was never read. Everything the plan and the assignment must
    /// agree on is proved before anything is published: the frozen header and
    /// the task's parallelism against the fragment's DOP domain, the scan
    /// nodes the assignment names against the plan's scan sources, and every
    /// static sink branch against the outbound edge bound to it.
    ///
    /// Receiver registration is not separable from preparation: the kernel
    /// registers a task's exchange receivers inside `prepare_compiled_fragment`, which
    /// also builds the pipeline. Before the fallible installation tail, its
    /// dormant kernel and registration enter the original registered child.
    /// A refusal preserves them for the Worker's stopped rollback; this call
    /// returning does not prove that their asynchronous cleanup has exited.
    // Design: ADR-0158 (docs/adr/ADR-0158-task-creation-is-frozen-once-and-replayed-by-identity.md)
    fn install_receiver(
        &self,
        descriptor: &TaskDescriptor,
        input: TaskCreationInput,
        preparation_scope: novarocks_worker::TaskPreparationContext<'_>,
    ) -> Result<novarocks_worker::PreparedTaskInstallation, HostRejection> {
        let preparation_stop = preparation_scope.view();
        let identity = descriptor.identity();
        if preparation_stop.identity() != identity {
            return Err(internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::PreparationTaskMismatch,
                format_args!(
                    "preparation Task {} does not match descriptor {identity}",
                    preparation_stop.identity()
                ),
            )));
        }
        preparation_stop
            .borrow_control()
            .checkpoint()
            .map_err(|error| HostRejection::from_failure(failure_category(&error), error))?;
        if self.task_runtime(identity).is_some() {
            return Err(internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::AlreadyPrepared,
                format_args!("task {identity} already has a prepared fragment"),
            )));
        }

        #[cfg(novarocks_dev_controls)]
        if let Some(controls) = self.test_controls.as_ref() {
            crate::task_protocol_fault::hold_rpc_task_preparation(controls, identity).map_err(
                |detail| {
                    internal_failure(BackendPreparationContractFailure::new(
                        BackendPreparationReason::TestControl,
                        detail,
                    ))
                },
            )?;
        }
        let query_context = self
            .participation_facts
            .query_context(identity.query_execution_id())?;
        let options = self
            .participation_facts
            .query_options(identity.query_execution_id())?;
        let memory = self
            .queries
            .prepare_task_memory(&query_context, identity, options.runtime().as_ref())
            .map_err(|error| memory_admission_failure_to_host(identity, error))?;
        let binding = memory.binding().clone();
        binding
            .validate_task_runtime(identity, &self.execution_runtime)
            .map_err(host_failure)?;
        let observation = binding.observation();
        let mut prepared = binding
            .run_attributed(|| {
                let preparation_child = BackendPreparationChild::register_observed(
                    &preparation_scope,
                    self.execution_runtime.execution_health(),
                    Some(observation.clone()),
                )
                .map_err(|cause| HostRejection::from_failure(failure_category(&cause), cause))?;
                self.prepare_compiled_receiver(
                    descriptor,
                    input,
                    self.compiler.as_ref(),
                    memory,
                    preparation_scope,
                    preparation_child,
                )
            })
            .map_err(execution_rejection)??;
        preparation_stop
            .borrow_control()
            .checkpoint()
            .map_err(|error| HostRejection::from_failure(failure_category(&error), error))?;
        binding.check_publication().map_err(execution_rejection)?;
        *prepared
            .runtime
            .exchange_retirement
            .lock()
            .expect("exchange retirement lock") =
            prepared.runtime.preparation.take_exchange_retirement();
        // Worker applies Create's initial split assignments to the dormant
        // receiver before submit_runnable. Publish the complete binding set
        // after the final preparation checks and before exposing the Task.
        prepared.runtime.read_context.publish();
        self.tasks
            .lock()
            .expect(TASK_LOCK)
            .insert(identity, prepared.runtime);
        #[cfg(novarocks_dev_controls)]
        if let (Some(observation), Some(program)) =
            (&self.test_prepared_program, prepared.test_program.take())
        {
            observation
                .set(program)
                .expect("one installed fixture program");
        }
        prepared.splits.retain();
        prepared.stop.transfer_to_task();
        Ok(prepared.installation)
    }

    /// Retires the installed ingress synchronously. The original preparation
    /// child separately drains any unadopted kernel through actual stopped;
    /// aliases or a late submit refusal cannot turn Pending into Driver Drop.
    fn remove_receiver(&self, descriptor: &TaskDescriptor) {
        let removed = self
            .tasks
            .lock()
            .expect(TASK_LOCK)
            .remove(&descriptor.identity());
        if let Some(runtime) = removed {
            runtime.stop.request_stop();
            // Closing the queues wakes any scan still blocked on a split that
            // will now never arrive.
            self.split_queues.close_attempt(runtime.attempt);
            // The caller has already closed the capability or holds its
            // normal-close writer gate. Do not defer this to Arc::drop.
            if let Some(retirement) = runtime
                .exchange_retirement
                .lock()
                .expect(DORMANT_LOCK)
                .take()
            {
                retirement.retire();
            }
            drop(runtime);
        }
    }

    fn install_inbound_capability(&self, descriptor: &TaskDescriptor) -> Result<(), HostRejection> {
        self.capabilities.install(Arc::new(descriptor.clone()))
    }

    fn remove_inbound_capability(&self, descriptor: &TaskDescriptor) {
        self.capabilities.remove(descriptor);
    }

    fn retire_receiver_checked(
        &self,
        descriptor: &TaskDescriptor,
        retirement: novarocks_worker::TaskIngressRetirement,
    ) -> Result<(), HostRejection> {
        if retirement != novarocks_worker::TaskIngressRetirement::PreserveNormalClose {
            if retirement == novarocks_worker::TaskIngressRetirement::PreserveFailureStop {
                self.capabilities.stop_failed_task(descriptor);
            }
            let captured = self.capture_receiver_after_removal(descriptor)?;
            dispose_receiver_capture(captured);
            return Ok(());
        }
        let runtime = self.task_runtime(descriptor.identity()).ok_or_else(|| {
            host_failure(RpcInboundCloseFailure::MissingRuntime(
                descriptor.identity(),
            ))
        })?;
        let closes = runtime
            .normal_close_facts
            .lock()
            .expect("original terminal receiver facts")
            .take()
            .ok_or_else(|| {
                internal_failure(BackendPreparationContractFailure::new(
                    BackendPreparationReason::ReceiverCloseFactsMissing,
                    "checked normal retirement has no original terminal close facts",
                ))
            })?;
        let captured = self.capture_receiver_after_normal_close(descriptor, closes)?;
        dispose_receiver_capture(captured);
        Ok(())
    }

    /// Reserves the prepared fragment's terminal supervision and returns a
    /// dormant runnable. The Worker starts it after installing the Live record.
    ///
    /// This is the last fallible install step, so a refusal leaves no running
    /// worker behind.
    fn submit_runnable(
        &self,
        descriptor: &TaskDescriptor,
        reporter: TaskStatusReporter,
    ) -> Result<Arc<dyn RunnableTask>, HostRejection> {
        let identity = descriptor.identity();
        if reporter.identity() != identity {
            return Err(internal_failure(
                novarocks_execution::runtime::task_control::TaskControlIdentityMismatch,
            ));
        }
        let execution = identity.query_execution_id();
        let task_key = descriptor.task_key();
        let runtime = self.task_runtime(identity).ok_or_else(|| {
            internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::SubmitWithoutPreparation,
                format_args!("task {identity} was submitted without a prepared fragment"),
            ))
        })?;
        if !runtime.preparation.offer_available() {
            return Err(internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::SubmitTwice,
                format_args!("task {identity} was submitted twice"),
            )));
        }
        // The filter feedback carrier exposes a domain that a channel
        // reduces is advertised through a task's status, and a task has a
        // status owner only once it is being submitted. Before the worker
        // starts, because a producer can close its channel almost immediately
        // after the drivers begin.
        if self.participation_facts.bind_runtime_filter_feedback(
            execution,
            task_key,
            identity,
            runtime.dynamic_filters.writer(),
        ) {
            debug!("task {identity} carries its participation's dynamic filter feedback");
        }

        // Claimed here rather than in the worker: a malformed arming is still
        // reportable as a typed rejection on this path, and the worker has no
        // way to report one. The failure itself is applied after the task
        // publishes RUNNING, so the subject is a task that started.
        #[cfg(novarocks_dev_controls)]
        let injected_execution_failure = if let Some(controls) = self.test_controls.as_ref() {
            fault::task_execution_failure_injected(
                controls,
                identity,
                runtime.root_channel.is_some(),
            )
            .map_err(|detail| {
                internal_failure(BackendPreparationContractFailure::new(
                    BackendPreparationReason::TestControl,
                    detail,
                ))
            })?
        } else {
            None
        };

        let task = Arc::new(BackendRunnableTask::new_with_stop(
            identity,
            task_key,
            runtime.stop.clone(),
            Arc::downgrade(&runtime),
            reporter.clone(),
        ));
        let completion_worker = Arc::downgrade(&task);
        let split_queues = Arc::clone(&self.split_queues);
        let attempt = runtime.attempt;
        let sink_kind = runtime.sink_kind;
        let root_channel = runtime.root_channel.clone();
        let terminal = runtime
            .terminal
            .lock()
            .expect("original terminal observation permit")
            .take()
            .expect("the original prepared Task owns one terminal observation");
        let completion_reporter = reporter.clone();
        let completion_runtime = Arc::clone(&runtime);
        let close_descriptor = descriptor.clone();
        let capabilities = Arc::clone(&self.capabilities);
        let mut final_statistics = runtime
            .final_statistics
            .lock()
            .expect("original statistics finalizer")
            .take();
        assert!(
            final_statistics.is_some(),
            "the original prepared Task owns one statistics finalizer"
        );
        let exit = runtime
            .completion_exit
            .lock()
            .expect("original completion exit notice")
            .take()
            .expect("the original prepared Task owns one completion exit notice");
        let mut completion = self
            .completion_supervisor
            .reserve_task_slot(identity, task_key, reporter.clone(), exit)
            .map_err(|refusal| {
                let (error, reporter, unused_exit) = refusal.into_task_parts();
                // No action was attached. These captures remain under the
                // original preparation invocation until their actual Drop.
                drop(reporter);
                drop(unused_exit);
                host_failure(error)
            })?;
        let action = runtime.preparation.observe(|| {
            novarocks_worker::TaskTerminalAction::new(
                terminal,
                Box::new(move |fact, observation| {
                    let completion_worker = completion_worker
                        .upgrade()
                        .expect("an installed Task retains its runnable until actual completion");
                    if matches!(fact.outcome(), LocalTaskOutcome::Failed(_)) {
                        capabilities.stop_failed_task(&close_descriptor);
                    }
                    // Preserve the kernel's original removal/cancellation
                    // disposition before any fact can make the task retire.
                    // Only the inbound-close owner performs physical cleanup.
                    if let Some(retirement) = completion_runtime
                        .exchange_retirement
                        .lock()
                        .expect(DORMANT_LOCK)
                        .as_mut()
                    {
                        retirement.record_terminal(fact);
                    }
                    let close_facts = receiver_close_facts(&completion_runtime, &close_descriptor);
                    let close_failure = match close_facts {
                        Ok(closes) => {
                            let checked = novarocks_worker::TaskInboundCapabilities::validate_normal_close_facts(
                                &close_descriptor, &closes,
                            );
                            match checked {
                                Ok(()) => {
                                    *completion_runtime.normal_close_facts.lock()
                                        .expect("original receiver close facts") = Some(closes);
                                    None
                                }
                                Err(error) => Some(error),
                            }
                        }
                        Err(error) => Some(error),
                    };
                    let normal_close_validated = close_failure.is_none();
                    split_queues.close_attempt(attempt);
                    let (final_statistics, final_memory, final_split_progress) = final_statistics
                        .take()
                        .expect("one original terminal observation")
                        .seal_with_profile_diagnostics(fact.profile());
                    completion_runtime.execution_counter_sink.stop_sampling();
                    let mut observed = observe_compiled_terminal(
                        &completion_reporter,
                        sink_kind,
                        root_channel.as_deref(),
                        fact,
                        completion_worker.stand_down(),
                        final_statistics,
                    );
                    observed.normal_close_validated = normal_close_validated;
                    observed.final_memory = final_memory;
                    observed.final_split_progress = final_split_progress;
                    if let Some(error) = close_failure
                        && matches!(observed.intent, novarocks_worker::TaskTerminalIntent::SuccessfulProduction { .. })
                    {
                        completion_reporter.failing(error.into_failure(),
                            novarocks_execution_types::TaskFailurePhase::Execution);
                        observed.intent = novarocks_worker::TaskTerminalIntent::FinishExistingTermination { output: None };
                    }
                    observation.handoff(observed).unwrap_or_else(|_retained| {
                        std::panic::panic_any(BackendPreparationUnresolved)
                    });
                    completion_worker.finish();
                }),
            )
            .with_memory_observation(runtime.preparation.memory_observation())
            .with_memory_sampler(runtime.execution_counter_sink.memory_sampler())
        });
        completion.bind_action(action).map_err(|(error, action)| {
            // A refusal returns the original action without disposing it.
            // Its actual Drop remains inside the preparation scope.
            runtime.preparation.observe(|| drop(action));
            host_failure(error)
        })?;

        // The Worker must make the Live record findable before any driver can
        // start or publish completion. The runnable owns this dormant start
        // until the registry calls commit_creation after installing Live.
        let kernel = runtime
            .preparation
            .offer()
            .map_err(|cause| HostRejection::from_failure(failure_category(&cause), cause))?;
        let start = runtime
            .start
            .lock()
            .expect("original Task start permit")
            .take()
            .expect("the same original prepared kernel owns one Worker start permit");
        task.prepare_start(PreparedRpcStart {
            task: Arc::downgrade(&task),
            #[cfg(test)]
            before_running: self.before_running.lock().unwrap().take(),
            kernel,
            completion,
            start,
            #[cfg(novarocks_dev_controls)]
            injected_execution_failure,
        });
        Ok(task)
    }

    #[cfg(novarocks_dev_controls)]
    fn reserve_test_update_consumption(
        &self,
        request: &novarocks_execution_types::UpdateTask,
        control: novarocks_dev_controls::scope::ControlCancellation,
    ) -> Result<Box<dyn novarocks_worker::TestTaskUpdateConsumptionReservation>, HostRejection>
    {
        let runtime = self.task_runtime(request.identity()).ok_or_else(|| {
            internal_failure(
                super::task_update_replay_gate::ReplayReservationFailure::InstalledTaskRequired(
                    request.identity(),
                ),
            )
        })?;
        let controls = self.test_controls.as_ref().ok_or_else(|| {
            internal_failure(
                super::task_update_replay_gate::ReplayReservationFailure::ControlsRequired,
            )
        })?;
        let mut slot = runtime.replay_gate.lock().expect("task replay gate lock");
        if slot.as_ref().is_some_and(|gate| gate.is_held()) {
            return Err(internal_failure(
                super::task_update_replay_gate::ReplayReservationFailure::AlreadyHeld(
                    request.identity(),
                ),
            ));
        }
        let gate = super::task_update_replay_gate::TaskUpdateReplayGate::reserve(
            request,
            &runtime.splits,
            control,
            runtime.stop.view(),
        )
        .map_err(internal_failure)?;
        *slot = Some(Arc::clone(&gate));
        Ok(Box::new(
            super::task_update_replay_gate::ReplayReservation::new(
                gate,
                Arc::clone(controls),
                self.scan_stream_host.runtime_for_test().clone(),
            ),
        ))
    }

    fn apply_task_domain(
        &self,
        descriptor: &TaskDescriptor,
        domain: &TaskDomainUpdate,
        operation: novarocks_execution_types::TaskOperationId,
    ) -> Result<Option<u64>, HostRejection> {
        let identity = descriptor.identity();
        let runtime = self.task_runtime(identity).ok_or_else(|| {
            internal_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::DomainWithoutPreparation,
                format_args!(
                    "domain update reached task {identity}, which has no prepared fragment"
                ),
            ))
        })?;
        match domain {
            TaskDomainUpdate::SplitAssignment(intent) => runtime
                .memory
                .run_attributed(|| {
                    let control = SplitDecodeControl(&runtime);
                    control.check().map_err(execution_rejection)?;
                    let assignment = Self::split_assignment(intent.payload().as_ref(), &control)?;
                    if assignment.plan_node_id() != intent.node().get() {
                        return Err(protocol_failure(BackendPreparationContractFailure::new(
                            BackendPreparationReason::SplitIntentNodeMismatch,
                            format_args!(
                                "split intent names plan node {} but its payload names {}",
                                intent.node(),
                                assignment.plan_node_id()
                            ),
                        )));
                    }
                    self.deliver_splits(
                        &runtime,
                        identity,
                        descriptor.task_key(),
                        &assignment,
                        operation,
                    )
                    .map(Some)
                })
                .map_err(execution_rejection)?,
            TaskDomainUpdate::TaskDynamicFilter { version, payload } => {
                self.participation_facts
                    .deliver_task_dynamic_filter(
                        identity.query_execution_id(),
                        descriptor.task_key(),
                        *version,
                        payload,
                    )
                    // A filter domain has no queue to report.
                    .map(|()| None)
            }
            TaskDomainUpdate::OpenExchangeEdges { version, edges } => {
                // The one place a gated edge starts sending. Logged because a
                // sink whose edge never opens waits silently, and the absence
                // of this line is the evidence that distinguishes "the
                // coordinator never decided" from "the producer never applied it".
                tracing::debug!(
                    task = %identity,
                    version = ?version,
                    edges = ?edges,
                    "opening this task's frozen exchange edges"
                );
                runtime
                    .edges
                    .open(*version, edges)
                    .map(|_| None)
                    .map_err(protocol_failure)
            }
            TaskDomainUpdate::CloseExchangeDestination {
                edge, destination, ..
            } => {
                let frozen = descriptor.topology().edge(*edge)
                    .and_then(|outbound| outbound.destinations().iter().find(|member| member.task() == *destination))
                    .ok_or_else(|| protocol_failure(BackendPreparationContractFailure::new(BackendPreparationReason::UnfrozenExchangeDestination, format_args!("task {identity} did not freeze destination {destination} on edge {edge}"))))?;
                let key = ExchangeDestinationKey::new(
                    frozen.task_key(),
                    frozen.destination_node_id().get(),
                );
                let gate = runtime.edges.gate_for_destination(key)
                    .filter(|gate| gate.edge_id() == *edge)
                    .ok_or_else(|| protocol_failure(BackendPreparationContractFailure::new(BackendPreparationReason::MissingExchangeGate, format_args!("task {identity} has no matching runtime gate for destination {destination} on edge {edge}"))))?;
                runtime
                    .edges
                    .close_destination_normally(gate.destination())
                    .map_err(protocol_failure)?;
                Ok(None)
            }
        }
    }
}

/// Closes one attempt's split queues unless the preparation that opened them
/// reaches its commit point.
///
/// It is a guard rather than a call on each error path because
/// `install_receiver` has several refusals after the queues exist. One missed
/// cleanup would leave a queue set that nothing owns and that only a later
/// attempt on the same key could ever notice.
struct SplitQueueRegistration<'a> {
    registry: &'a SplitQueueRegistry<ReceivedReadSplit>,
    attempt: SplitQueueKey,
    retained: bool,
}

impl<'a> SplitQueueRegistration<'a> {
    const fn held(
        registry: &'a SplitQueueRegistry<ReceivedReadSplit>,
        attempt: SplitQueueKey,
    ) -> Self {
        Self {
            registry,
            attempt,
            retained: false,
        }
    }

    /// Hands the queues to the installed task, which owns them until
    /// `remove_receiver`.
    const fn retain(&mut self) {
        self.retained = true;
    }
}

impl Drop for SplitQueueRegistration<'_> {
    fn drop(&mut self) {
        if !self.retained {
            self.registry.close_attempt(self.attempt);
        }
    }
}

/// What a stand-down actually reaches.
///
/// The kernel's running handle is the only production implementor. Naming it
/// as a capability is what lets the pre-start race be exercised without
/// building a pipeline.
trait TaskStandDown: Send + Sync {
    fn cancel(&self, reason: TaskCancelDetail);
}

impl TaskStandDown for RunningTaskExecution {
    fn cancel(&self, reason: TaskCancelDetail) {
        Self::cancel(self, reason);
    }
}

#[derive(Debug)]
enum RpcInboundCloseFailure {
    InvalidStream(novarocks_execution_types::ExchangeFlowContractError),
    MissingRuntime(TaskIdentity),
    InvalidFacts(TaskIdentity),
    StrictWithdrawn(novarocks_execution_types::ExchangeStreamIdentity),
}
impl fmt::Display for RpcInboundCloseFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidStream(source) => write!(f, "invalid frozen inbound stream: {source}"),
            Self::MissingRuntime(task) => {
                write!(f, "normal inbound retirement has no runtime for {task}")
            }
            Self::InvalidFacts(task) => write!(
                f,
                "receiver close facts do not cover the frozen streams for {task}"
            ),
            Self::StrictWithdrawn(stream) => {
                write!(f, "required inbound stream was not consumed: {stream:?}")
            }
        }
    }
}
impl std::error::Error for RpcInboundCloseFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidStream(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RpcInboundCloseFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(
                domain::RPC,
                std::num::NonZeroU16::new(match self {
                    Self::InvalidStream(_) => 701,
                    Self::MissingRuntime(_) => 702,
                    Self::StrictWithdrawn(_) => 703,
                    Self::InvalidFacts(_) => 704,
                })
                .unwrap(),
            ),
        )
    }
}

fn rpc_inbound_close_facts(
    receiver: &dyn ExchangeReceiverPort,
    descriptor: &TaskDescriptor,
) -> Result<Vec<novarocks_execution_types::ExchangeStreamClose>, ExecutionFailure> {
    use novarocks_execution_types::ExchangeStreamIdentity;
    let mut closes = Vec::new();
    for input in descriptor.topology().inbound() {
        let streams = input
            .sources()
            .iter()
            .map(|source| {
                ExchangeStreamIdentity::try_new(
                    *source,
                    descriptor.identity(),
                    descriptor.task_key(),
                    input.node_id(),
                )
                .map_err(|source| {
                    ExecutionFailure::from_domain(RpcInboundCloseFailure::InvalidStream(source))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut actual = receiver
            .stream_close_facts(
                novarocks_execution::runtime::task::io::ExchangeReceiverKey {
                    task_key: descriptor.task_key(),
                    node_id: input.node_id().get(),
                },
                &streams,
            )
            .map_err(|cause| cause.into_execution())?;
        actual.sort_unstable_by_key(|close| close.stream);
        let mut expected = streams;
        expected.sort_unstable();
        if actual.len() != expected.len()
            || actual
                .iter()
                .zip(&expected)
                .any(|(close, expected)| close.stream != *expected)
        {
            return Err(ExecutionFailure::from_domain(
                RpcInboundCloseFailure::InvalidFacts(descriptor.identity()),
            ));
        }
        closes.extend(actual);
    }
    // Stream identity orders sources before destination nodes, so independently
    // ordered input groups do not form the Worker's canonical complete record.
    closes.sort_unstable_by_key(|close| close.stream);
    Ok(closes)
}

fn validate_rpc_strict_inputs(
    descriptor: &TaskDescriptor,
    closes: &[novarocks_execution_types::ExchangeStreamClose],
) -> Result<(), ExecutionFailure> {
    use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeDeliveryRequirement};
    let strict_nodes = descriptor
        .topology()
        .inbound()
        .iter()
        .filter(|input| input.delivery() == ExchangeDeliveryRequirement::MustDrain)
        .map(|input| input.node_id())
        .collect::<BTreeSet<_>>();
    for close in closes
        .iter()
        .filter(|close| strict_nodes.contains(&close.stream.destination_node()))
    {
        if !matches!(close.disposition, ExchangeCloseDisposition::Consumed { .. }) {
            tracing::warn!(
                task = %descriptor.identity(),
                stream = ?close.stream,
                disposition = ?close.disposition,
                "required inbound exchange stream was not consumed"
            );
            return Err(ExecutionFailure::from_domain(
                RpcInboundCloseFailure::StrictWithdrawn(close.stream),
            ));
        }
    }
    Ok(())
}

/// The first stand-down a task was asked for. It is latched, not queued: a
/// later reason never rewrites the first one. The latch only decides what the
/// fragment is told; the Task's sole owner accepts commands before physical
/// stop and never lets a later abort or failure rewrite accepted cancellation.
#[derive(Debug)]
struct ReceiverConstructionAborted(AbortCause);
impl std::fmt::Display for ReceiverConstructionAborted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "receiver construction aborted: {:?}", self.0)
    }
}
impl std::error::Error for ReceiverConstructionAborted {}
impl novarocks_execution_types::failure::FailureProjection for ReceiverConstructionAborted {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        // The Task command was accepted before the receiver was stopped.
        // Seeing that stop is never a new originating failure, including
        // when the accepted command is a derived peer-failure placeholder.
        FailureFact::stop_observation(FailureReason::new(
            domain::RPC,
            std::num::NonZeroU16::new(22).unwrap(),
        ))
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum StandDown {
    Cancel(CancelReason),
    Quiesce,
    Abort(AbortCause),
}

impl StandDown {
    /// The termination this stand-down proposes to the status owner.
    const fn proposal(self) -> novarocks_worker::TaskStopIntent {
        match self {
            Self::Cancel(reason) => novarocks_worker::TaskStopIntent::Canceled(reason),
            Self::Quiesce => {
                novarocks_worker::TaskStopIntent::Canceled(CancelReason::UpstreamNoLongerNeeded)
            }
            Self::Abort(cause) => novarocks_worker::TaskStopIntent::Aborted(cause),
        }
    }

    fn reason(self) -> TaskCancelDetail {
        match self {
            Self::Cancel(reason) => TaskCancelDetail::new(reason.as_str()),
            Self::Quiesce => TaskCancelDetail::new(CancelReason::UpstreamNoLongerNeeded.as_str()),
            Self::Abort(cause) => TaskCancelDetail::new(cause.as_str()),
        }
    }
}

#[derive(Default)]
struct RunnableState {
    prepared_start: Option<PreparedRpcStart>,
    /// Only an original StartRuntime already attempted this same dormant
    /// start. An earlier stop must not start a never-issued action itself.
    deferred_stop: Option<novarocks_execution::runtime::observable::ObserverSubscription>,
    handle: Option<Arc<dyn TaskStandDown>>,
    stand_down: Option<StandDown>,
    finished: bool,
}

struct PreparedRpcStart {
    task: Weak<BackendRunnableTask>,
    #[cfg(test)]
    before_running: Option<Box<dyn FnOnce() + Send>>,
    kernel: PreparedLocalTaskOffer,
    completion: novarocks_worker::TaskCompletionReservation,
    start: novarocks_worker::TaskStartPermit,
    #[cfg(novarocks_dev_controls)]
    injected_execution_failure: Option<crate::test_controls::RpcFaultClaim>,
}

/// One submitted task, as the owner may address it.
pub struct BackendRunnableTask {
    identity: TaskIdentity,
    task_key: UniqueId,
    stop: ConnectorStopOwner,
    receiver_runtime: Option<Weak<TaskRuntime>>,
    // A real runnable owns a lifecycle reporter. The no-receiver constructor
    // is an explicit test-only physical stand-down fixture, never a Task.
    status: Option<TaskStatusReporter>,
    state: Mutex<RunnableState>,
}

impl fmt::Debug for BackendRunnableTask {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock().expect(RUNNABLE_LOCK);
        formatter
            .debug_struct("BackendRunnableTask")
            .field("identity", &self.identity)
            .field("task_key", &self.task_key)
            .field("started", &state.handle.is_some())
            .field("stand_down", &state.stand_down)
            .field("finished", &state.finished)
            .finish()
    }
}

const RUNNABLE_LOCK: &str = "backend runnable task lock";

impl BackendRunnableTask {
    #[cfg(test)]
    fn new(identity: TaskIdentity, task_key: UniqueId) -> Self {
        Self::new_without_receiver_with_stop(identity, task_key, ConnectorStopOwner::new())
    }

    fn new_with_stop(
        identity: TaskIdentity,
        task_key: UniqueId,
        stop: ConnectorStopOwner,
        receiver_runtime: Weak<TaskRuntime>,
        status: TaskStatusReporter,
    ) -> Self {
        Self {
            identity,
            task_key,
            stop,
            receiver_runtime: Some(receiver_runtime),
            status: Some(status),
            state: Mutex::new(RunnableState::default()),
        }
    }

    #[cfg(test)]
    fn new_without_receiver_with_stop(
        identity: TaskIdentity,
        task_key: UniqueId,
        stop: ConnectorStopOwner,
    ) -> Self {
        Self {
            identity,
            task_key,
            stop,
            receiver_runtime: None,
            status: None,
            state: Mutex::new(RunnableState::default()),
        }
    }

    fn prepare_start(&self, prepared: PreparedRpcStart) {
        let mut state = self.state.lock().expect(RUNNABLE_LOCK);
        assert!(
            state.prepared_start.is_none(),
            "one dormant start per runnable"
        );
        state.prepared_start = Some(prepared);
    }

    fn start_committed(&self) {
        let (prepared, latched_stop) = {
            let mut state = self.state.lock().expect(RUNNABLE_LOCK);
            let prepared = state
                .prepared_start
                .take()
                .expect("a committed task has one dormant start");
            (prepared, state.stand_down.is_some())
        };
        let stopped_before_start = latched_stop
            || self.status.as_ref().is_some_and(|status| {
                let current = status.current().unwrap_or_else(|_missing_owner| {
                    std::panic::panic_any(BackendPreparationUnresolved)
                });
                current.termination().is_some() || current.is_terminal()
            });
        tracing::debug!(pid = std::process::id(), task = ?self.identity,
            stopped_before_start, latched_stop,
            "Original dormant backend start entered its committed physical path");
        self.start_prepared(prepared, stopped_before_start);
    }

    fn start_prepared(&self, prepared: PreparedRpcStart, stopped_before_start: bool) {
        let PreparedRpcStart {
            task,
            #[cfg(test)]
            before_running,
            kernel,
            completion,
            start,
            #[cfg(novarocks_dev_controls)]
            injected_execution_failure,
        } = prepared;
        // A stopped Task still drains the already prepared operators through
        // their real cleanup/exit protocol. The shared Task control prevents
        // provider activation; no synthetic stopped fact bypasses those jobs.
        if stopped_before_start {
            // Never started: withdraw only this unused Running input. The
            // prepared runtime still owes its independent physical teardown.
            drop(start);
        } else {
            #[cfg(test)]
            if let Some(pause) = before_running {
                pause();
            }
            match start.authorize_running() {
                Ok(()) => {}
                Err(novarocks_worker::TaskStartRefusal::Stopped { permit }) => {
                    // A normal Participation stop may win after the observation
                    // above, before its ordered Task stop effect is applied.
                    // Retain this exact dormant start until that effect can
                    // drive real cleanup; do not activate or invent a cause.
                    self.defer_prepared_start(PreparedRpcStart {
                        task,
                        #[cfg(test)]
                        before_running: None,
                        kernel,
                        completion,
                        start: permit,
                        #[cfg(novarocks_dev_controls)]
                        injected_execution_failure,
                    });
                    return;
                }
                Err(_original_refusal) => {
                    // A lost owner or refused causal handoff has its original
                    // finite custody. No kernel activation or synthetic exit
                    // is authorized here; failure takeover retains the rest.
                    std::panic::panic_any(BackendPreparationUnresolved)
                }
            }
        }
        let completion = completion.commit_creation();
        #[cfg(novarocks_dev_controls)]
        let initial_failure = if stopped_before_start {
            None
        } else {
            injected_execution_failure
                .filter(|claim| claim.cancellation().is_active())
                .map(
                    |claim| match fault::record_task_execution_failure(self.identity, &claim) {
                        Ok(()) => fault::injected_task_execution_failure(),
                        Err(error) => error,
                    },
                )
        };
        #[cfg(not(novarocks_dev_controls))]
        let initial_failure = None;
        let running = kernel
            .start(initial_failure)
            .unwrap_or_else(|_| std::panic::panic_any(BackendPreparationUnresolved));
        // The shared Task control closes ordinary activation before this
        // attachment. Replay a concurrent physical stop after releasing the
        // RPC mutex; callbacks may inspect or address this same runnable.
        self.attach(Arc::new(running.clone()));
        // One Core publisher combines the original completion signal and the
        // weak prepared-owner receipt. The actual runnable is already attached.
        kernel
            .finish_handoff(completion)
            .unwrap_or_else(|_| std::panic::panic_any(BackendPreparationUnresolved));
    }

    fn defer_prepared_start(&self, prepared: PreparedRpcStart) {
        // A scope stop fences Running before the Task's ordered conclusion.
        // Worker delivers StopTask through the original control observable.
        let control = prepared.kernel.control();
        let task = prepared.task.clone();
        let subscription = control.stop_observable().subscribe(Arc::new(move || {
            if let Some(task) = task.upgrade() {
                task.resume_stopped_start();
            }
        }));
        let latched = {
            let mut state = self.state.lock().expect(RUNNABLE_LOCK);
            assert!(state.prepared_start.is_none() && state.deferred_stop.is_none());
            state.prepared_start = Some(prepared);
            state.deferred_stop = Some(subscription);
            state.stand_down.is_some()
        };
        // Cover both delivery before subscription and delivery while storing
        // this exact continuation. Only one caller can take it for cleanup.
        if latched || control.is_stopped() {
            self.resume_stopped_start();
        }
    }

    fn resume_stopped_start(&self) {
        let (subscription, prepared) = {
            let mut state = self.state.lock().expect(RUNNABLE_LOCK);
            let Some(subscription) = state.deferred_stop.take() else {
                return;
            };
            (
                subscription,
                state
                    .prepared_start
                    .take()
                    .expect("original deferred start"),
            )
        };
        drop(subscription);
        self.start_prepared(prepared, true);
    }

    /// Publishes the same handle and replays any latched physical stand-down.
    fn attach(&self, handle: Arc<dyn TaskStandDown>) {
        let (latched, replaced) = {
            let mut state = self.state.lock().expect(RUNNABLE_LOCK);
            let replaced = state.handle.replace(Arc::clone(&handle));
            (state.stand_down, replaced)
        };
        drop(replaced);
        if let Some(stand_down) = latched {
            handle.cancel(stand_down.reason());
        }
    }

    /// The stand-down this task was asked for, if any.
    fn stand_down(&self) -> Option<StandDown> {
        self.state.lock().expect(RUNNABLE_LOCK).stand_down
    }

    /// Releases this handle's reference to the running fragment once the
    /// completion owner has its terminal fact, so the kernel handle's last
    /// drop belongs to that owner rather than to a later canceller.
    fn finish(&self) {
        let handle = {
            let mut state = self.state.lock().expect(RUNNABLE_LOCK);
            state.finished = true;
            state.handle.take()
        };
        // Last kernel destruction belongs to the actual completion owner,
        // outside the runnable metadata lock. Root drain is its own original
        // Worker role and is never inferred from a later control request.
        drop(handle);
    }

    fn accept_control(&self, stand_down: StandDown) {
        if let Some(status) = &self.status {
            match stand_down {
                StandDown::Cancel(reason) => {
                    status.canceling(reason);
                }
                StandDown::Quiesce => {
                    status.canceling(CancelReason::UpstreamNoLongerNeeded);
                }
                StandDown::Abort(cause) => {
                    status.aborting(cause);
                }
            }
        }
    }

    fn request(&self, stand_down: StandDown) {
        self.accept_control(stand_down);
        self.request_physical(stand_down);
    }

    fn request_physical(&self, stand_down: StandDown) {
        let (handle, resume_start) = {
            let mut state = self.state.lock().expect(RUNNABLE_LOCK);
            if state.stand_down.is_some() {
                return;
            }
            state.stand_down = Some(stand_down);
            self.stop.request_stop();
            if state.finished {
                (None, false)
            } else {
                (
                    state.handle.as_ref().map(Arc::clone),
                    state.deferred_stop.is_some(),
                )
            }
        };
        if resume_start {
            self.resume_stopped_start();
        }
        // An absent handle leaves the original stand-down latched for attach.
        if let Some(handle) = handle {
            handle.cancel(stand_down.reason());
        }
    }
}

impl RunnableTask for BackendRunnableTask {
    fn commit_creation(&self) {
        self.start_committed();
    }

    fn cancel(&self, reason: CancelReason) {
        self.request(StandDown::Cancel(reason));
    }

    fn quiesce(&self) {
        self.request(StandDown::Quiesce);
    }

    fn abort(&self, cause: AbortCause) {
        self.accept_control(StandDown::Abort(cause));
        // Receiver construction follows the registration's lifetime, not the
        // first kernel stand-down. A later true abort must still stop it.
        if let Some(runtime) = self.receiver_runtime.as_ref().and_then(Weak::upgrade)
            && let Some(retirement) = runtime
                .exchange_retirement
                .lock()
                .expect(DORMANT_LOCK)
                .as_ref()
        {
            retirement.stop_construction(ExecutionFailure::from_domain(
                ReceiverConstructionAborted(cause),
            ));
        }
        // Release the retirement lock before reaching the original latch or
        // kernel cancellation, which may run completion callbacks.
        self.request_physical(StandDown::Abort(cause));
    }
}

/// One compiled terminal callback supplies neutral observation facts; the
/// original rich failure always transfers before the same causal fence.
fn observe_compiled_terminal(
    reporter: &TaskStatusReporter,
    sink_kind: FragmentSinkKind,
    root_channel: Option<&novarocks_worker::root_result_channel::RootResultChannel>,
    fact: &LocalTaskTerminalFact,
    stand_down: Option<StandDown>,
    final_statistics: Option<novarocks_worker::TaskTerminalStatistics>,
) -> novarocks_worker::TaskTerminalObservation {
    use novarocks_worker::{TaskTerminalIntent, TaskTerminalObservation};
    let stand_down = stand_down.or_else(|| {
        if !root_channel.is_some_and(|channel| channel.is_closed()) {
            return None;
        }
        match reporter
            .current()
            .unwrap_or_else(|_missing_owner| std::panic::panic_any(BackendPreparationUnresolved))
            .termination()
        {
            Some(novarocks_execution_types::TerminationDetail::Aborted(cause)) => {
                Some(StandDown::Abort(*cause))
            }
            Some(novarocks_execution_types::TerminationDetail::Canceled(reason)) => {
                Some(StandDown::Cancel(*reason))
            }
            _ => None,
        }
    });
    let participation_handoff = root_channel.is_some_and(|channel| {
        matches!(
            channel.producer_state(),
            novarocks_execution::runtime::task::io::RootProducerState::ParticipationHeld
        )
    });
    let intent = if let Some(stand_down) = stand_down {
        let output = (!matches!(stand_down, StandDown::Abort(_))
            && matches!(fact.outcome(), LocalTaskOutcome::Succeeded)
            && (sink_kind != FragmentSinkKind::Result || participation_handoff))
            .then_some(TaskOutputFacts::new(true));
        match fact.outcome() {
            LocalTaskOutcome::Failed(error) => reporter.failing(
                ExecutionFailure::from_domain(error.clone()),
                novarocks_execution_types::TaskFailurePhase::Execution,
            ),
            _ => match stand_down.proposal() {
                novarocks_worker::TaskStopIntent::Canceled(reason) => reporter.canceling(reason),
                novarocks_worker::TaskStopIntent::Aborted(cause) => reporter.aborting(cause),
            },
        }
        TaskTerminalIntent::FinishExistingTermination { output }
    } else {
        match fact.outcome() {
            LocalTaskOutcome::Succeeded
                if sink_kind != FragmentSinkKind::Result || participation_handoff =>
            {
                TaskTerminalIntent::SuccessfulProduction {
                    completed_output: Some(TaskOutputFacts::new(true)),
                }
            }
            LocalTaskOutcome::Succeeded => {
                reporter.failing(
                    ExecutionFailure::from_domain(RootHandoffMissing),
                    novarocks_execution_types::TaskFailurePhase::Execution,
                );
                TaskTerminalIntent::FinishExistingTermination { output: None }
            }
            LocalTaskOutcome::Cancelled { reason } => {
                reporter.failing(
                    ExecutionFailure::from_domain(reason.clone()),
                    novarocks_execution_types::TaskFailurePhase::Execution,
                );
                TaskTerminalIntent::FinishExistingTermination { output: None }
            }
            LocalTaskOutcome::Failed(error) => {
                reporter.failing(
                    ExecutionFailure::from_domain(error.clone()),
                    novarocks_execution_types::TaskFailurePhase::Execution,
                );
                TaskTerminalIntent::FinishExistingTermination { output: None }
            }
        }
    };
    TaskTerminalObservation {
        intent,
        output_released: true,
        normal_close_validated: false,
        final_memory: None,
        final_split_progress: Default::default(),
        final_statistics,
    }
}

/// The completion owner knows the missing handoff invariant. RPC does not
/// infer it from producer text or treat a canceled kernel as client intent.
#[derive(Debug)]
struct RootHandoffMissing;
impl fmt::Display for RootHandoffMissing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("root stopped without completed participation handoff")
    }
}
impl std::error::Error for RootHandoffMissing {}
impl novarocks_execution_types::failure::FailureProjection for RootHandoffMissing {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(700).unwrap()),
        )
    }
}

/// RPC's exact Task location is context, not another classification of the
/// launch cause. Keep the actual launch envelope and its original source.
#[derive(Debug)]
struct RpcTaskPreparationFailure {
    identity: TaskIdentity,
    source: LocalTaskLaunchError,
}
impl fmt::Display for RpcTaskPreparationFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "task {} could not be prepared: {}",
            self.identity, self.source
        )
    }
}
impl std::error::Error for RpcTaskPreparationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_execution_types::failure::FailureProjection for RpcTaskPreparationFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        novarocks_execution_types::failure::FailureProjection::failure_fact(&self.source)
    }
}
fn preparation_failure_to_host(
    identity: TaskIdentity,
    error: &LocalTaskLaunchError,
) -> HostRejection {
    use novarocks_execution_types::failure::{
        BoundedDetail, FailureProjection, SharedFailureCause, memory_reason,
    };

    let fact = error.failure_fact();
    let category = failure_category(error);
    let detail = error.cause().safe_detail_for_fact(fact);
    let source = RpcTaskPreparationFailure {
        identity,
        source: error.clone(),
    };
    if fact.reason() == memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT {
        // The Task terminal receives this shared cause after the operation
        // response is retired. Keep the original authored detail with it.
        let source = SharedFailureCause::from_prefixed_public_detail(
            source,
            "",
            "",
            BoundedDetail::truncating(detail.as_str()),
        );
        return HostRejection::from_domain_with_detail(category, source, detail);
    }
    let detail = SafeDetail::truncating_display(format_args!(
        "task {identity} could not be prepared during {} ({}): {detail}",
        error.stage(),
        error.kind()
    ));
    HostRejection::from_domain_with_detail(category, source, detail)
}

/// This is only the legacy status category projection. The producer's neutral
/// fact remains the source of semantic classification; no domain is inspected.
pub(super) fn failure_category(
    cause: &(impl novarocks_execution_types::failure::FailureProjection + ?Sized),
) -> TaskFailureCategory {
    use novarocks_execution_types::failure::FailureClass;
    match cause.failure_fact().class() {
        FailureClass::Resource => TaskFailureCategory::ResourceExhausted,
        FailureClass::Unsupported => TaskFailureCategory::Unsupported,
        FailureClass::Invariant | FailureClass::Unexpected => TaskFailureCategory::Internal,
        FailureClass::Data
        | FailureClass::Dependency
        | FailureClass::Representation
        | FailureClass::Control => TaskFailureCategory::Execution,
    }
}

fn split_queue_rejection(error: SplitQueueError) -> HostRejection {
    let category = failure_category(&error);
    if error.kind() == SplitQueueErrorKind::Closed {
        return HostRejection::from_closed_queue(category, error);
    }
    HostRejection::from_domain(category, error)
}

/// The instance scan assignments of a compiled program: an empty range
/// binding for each compiled scan's physical node, because a compiled scan
/// takes every provider relation's work units as runtime splits.
///
/// The descriptor must name exactly those nodes as split-driven: a scan it
/// omits would never be told that no more splits come, and a node it adds
/// has no source to read them. The assignment's initial ranges may name only
/// those nodes, and none of them may carry a frozen range.
fn compiled_scan_assignments(
    identity: TaskIdentity,
    descriptor: &TaskDescriptor,
    program: &LocalProgram,
    instance: &RpcTaskInstanceInput,
) -> Result<ScanAssignments, HostRejection> {
    const _: () = assert!(
        novarocks_physical_plan::PlanLimits::FROZEN.fragment_nodes
            == novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES
    );
    let scan_nodes = compiled_scan_nodes(program)
        .map_err(protocol_failure)?
        .into_values()
        .collect::<BTreeSet<FragmentNodeId>>();
    let split_nodes = descriptor
        .split_plan_nodes()
        .iter()
        .map(|node| FragmentNodeId::new(node.get()))
        .collect::<BTreeSet<_>>();
    if split_nodes != scan_nodes {
        return Err(protocol_failure(BackendPreparationContractFailure::new(
            BackendPreparationReason::CompiledSplitCoverage,
            format_args!(
                "task {identity} names split-driven nodes {:?}, but its compiled scans are {:?}",
                split_nodes, scan_nodes
            ),
        )));
    }
    for (node, ranges) in &instance.raw_scan_ranges {
        if !scan_nodes.contains(node) {
            return Err(protocol_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::UnknownCompiledRangeNode,
                format_args!(
                    "task {identity} assigns scan ranges to node {}, which is not a compiled scan",
                    node.get()
                ),
            )));
        }
        if !ranges.is_empty() {
            return Err(protocol_failure(BackendPreparationContractFailure::new(
                BackendPreparationReason::FrozenRangesForSplitScan,
                format_args!(
                    "task {identity} assigns frozen ranges to compiled scan node {}, whose work \
                 arrives only as splits",
                    node.get()
                ),
            )));
        }
    }
    ScanAssignments::try_new(
        scan_nodes
            .into_iter()
            .map(|node| (node, BoundScanRanges::None))
            .collect(),
    )
    .map_err(internal_failure)
}

/// The task's own stop stays primary; a package this interpreter refuses is
/// content a peer of the same node version must not have sent.
fn compiled_package_rejection(
    identity: TaskIdentity,
    error: CompiledPackageError,
) -> HostRejection {
    let failure = ExecutionFailure::from_domain(error);
    let detail = SafeDetail::truncating_display(format_args!(
        "task {identity} package could not be compiled: {}",
        failure.safe_detail()
    ));
    HostRejection::from_domain_with_detail(failure_category(&failure), failure, detail)
}

#[derive(Debug)]
enum RootPreparationFailure {
    StatisticsSource,
    LimitWidth {
        required: u64,
        source: std::num::TryFromIntError,
    },
}
impl std::fmt::Display for RootPreparationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StatisticsSource => {
                f.write_str("StatisticsArtifactV1 requires its bounded final Unpivot source")
            }
            Self::LimitWidth { required, .. } => write!(
                f,
                "bounded root limit {required} exceeds the target size range"
            ),
        }
    }
}
impl std::error::Error for RootPreparationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::LimitWidth { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootPreparationFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        match self {
            Self::StatisticsSource => FailureFact::new(
                FailureClass::Invariant,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9400).unwrap()),
            ),
            Self::LimitWidth { required, .. } => FailureFact::new(
                FailureClass::Resource,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9401).unwrap()),
            )
            .with_resource(ResourceFacts {
                request_scope: Some(ResourceScope::Task),
                constraint_scope: None,
                dimension: ResourceDimension::Bytes,
                requested: Some(*required),
                required_growth: None,
                limit: u64::try_from(usize::MAX).ok(),
                live: None,
                committed: None,
            }),
        }
    }
}
pub(super) fn execution_rejection(source: ExecutionFailure) -> HostRejection {
    let detail = source.safe_detail();
    HostRejection::from_domain_with_detail(failure_category(&source), source, detail)
}

fn host_failure<E>(source: E) -> HostRejection
where
    E: std::error::Error
        + novarocks_execution_types::failure::FailureProjection
        + Send
        + Sync
        + 'static,
{
    HostRejection::from_domain(failure_category(&source), source)
}

#[derive(Clone, Copy, Debug)]
#[repr(u16)]
enum BackendPreparationReason {
    MissingAssignment = 9600,
    MissingSink = 9601,
    UnknownSplitRead = 9602,
    WrongSplitCarrier = 9603,
    AlreadyPrepared = 9604,
    SubmitWithoutPreparation = 9606,
    SubmitTwice = 9607,
    DomainWithoutPreparation = 9609,
    SplitIntentNodeMismatch = 9610,
    UnfrozenExchangeDestination = 9611,
    MissingExchangeGate = 9612,
    CompiledSplitCoverage = 9613,
    UnknownCompiledRangeNode = 9614,
    FrozenRangesForSplitScan = 9615,
    TestControl = 9620,
    RootIndex = 9621,
    PreparationTaskMismatch = 9622,
    ReceiverTaskInventoryPoisoned = 9623,
    ReceiverRetirementInventoryPoisoned = 9624,
    ReceiverCloseFactsMissing = 9625,
    RootExitWakeMismatch = 9626,
}
#[derive(Debug)]
struct BackendPreparationContractFailure {
    reason: BackendPreparationReason,
    detail: novarocks_execution_types::failure::BoundedDetail,
}
impl BackendPreparationContractFailure {
    fn new(reason: BackendPreparationReason, detail: impl std::fmt::Display) -> Self {
        Self {
            reason,
            detail: novarocks_execution_types::failure::BoundedDetail::truncating_display(detail),
        }
    }
}
impl std::fmt::Display for BackendPreparationContractFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.detail.fmt(f)
    }
}
impl std::error::Error for BackendPreparationContractFailure {}
impl novarocks_execution_types::failure::FailureProjection for BackendPreparationContractFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            if matches!(self.reason, BackendPreparationReason::TestControl) {
                FailureClass::Unexpected
            } else {
                FailureClass::Invariant
            },
            FailureReason::new(
                domain::RPC,
                std::num::NonZeroU16::new(self.reason as u16).unwrap(),
            ),
        )
    }
}
#[derive(Debug)]
struct BackendPreparationIndexError {
    index: usize,
    source: std::num::TryFromIntError,
}
impl std::fmt::Display for BackendPreparationIndexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "compiled root index {} exceeds i32", self.index)
    }
}
impl std::error::Error for BackendPreparationIndexError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_execution_types::failure::FailureProjection for BackendPreparationIndexError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(
                domain::RPC,
                std::num::NonZeroU16::new(BackendPreparationReason::RootIndex as u16).unwrap(),
            ),
        )
    }
}
fn internal_failure<E>(source: E) -> HostRejection
where
    E: std::error::Error
        + novarocks_execution_types::failure::FailureProjection
        + Send
        + Sync
        + 'static,
{
    HostRejection::from_domain(TaskFailureCategory::Internal, source)
}
fn protocol_failure<E>(source: E) -> HostRejection
where
    E: std::error::Error
        + novarocks_execution_types::failure::FailureProjection
        + Send
        + Sync
        + 'static,
{
    HostRejection::from_domain(TaskFailureCategory::Protocol, source)
}

/// Admission already uses the preparation resource category. Keep the exact
/// typed memory cause through this boundary without guessing from its text.
fn memory_admission_failure_to_host(
    identity: TaskIdentity,
    error: crate::rpc_query_context::RpcTaskAdmissionError,
) -> HostRejection {
    let failure = ExecutionFailure::from_domain(error);
    let detail = SafeDetail::truncating_display(format_args!(
        "task {identity} could not be admitted: {}",
        failure.safe_detail()
    ));
    HostRejection::from_domain_with_detail(failure_category(&failure), failure, detail)
}

fn type_construction_failure_to_host(
    error: &crate::type_construction::TypeConstructionError,
) -> HostRejection {
    HostRejection::from_domain(
        failure_category(error),
        ExecutionFailure::from_domain(error.clone()),
    )
}

#[cfg(novarocks_dev_controls)]
#[path = "ordinary_preparation_test_support.rs"]
pub(super) mod ordinary_preparation_test_support;

#[cfg(test)]
pub(crate) mod tests {
    mod compiled_aggregate;
    use super::{
        BackendPreparationContractFailure, BackendPreparationReason, BackendRunnableTask,
        CompositeTaskEventSink, EstablishedQueryOptions, PreparationStopGuard,
        ReceiverConstructionAborted, RootProducerPool, RpcTaskExecutionHost, StandDown,
        TaskCompletionSupervisor, TaskParticipationFacts, TaskStandDown, internal_failure,
        rpc_inbound_close_facts, validate_rpc_strict_inputs,
    };
    use crate::established_query_options::query_options_fingerprint;
    use crate::worker_task_execution::CompiledPackageError;

    use std::collections::{BTreeMap, BTreeSet};
    use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, Weak};
    use std::time::Duration;

    use novarocks_cluster_types::UniqueId;
    use novarocks_connector_api::connector::ConnectorStopOwner;
    use novarocks_connector_api::connector::{
        ConnectorExecutionReadBinding, ConnectorExecutionWriteBinding, ConnectorStorageResolver,
        ResolvedVendedS3Access, StorageAccessRequest,
    };
    use novarocks_connector_types::{CatalogHandle, ConnectorError, ConnectorErrorKind};
    use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
    use novarocks_execution::runtime::execution_runtime::{
        ExecutionRuntime, ExecutionRuntimeConfig,
    };
    use novarocks_execution::runtime::participation_resources::ParticipationResources;
    use novarocks_execution::runtime::profile::{ProfileUnit, RuntimeProfile};
    use novarocks_execution::runtime::query_options::QueryOptions;
    use novarocks_execution::runtime::task::io::{
        ExchangeDestinationKey, NoopTaskEventSink, TaskEvent, TaskEventSink, TaskProgress,
        UnavailableExchangeReceiverPort,
    };
    use novarocks_execution::runtime::task::{
        ExecutionFailure, LocalTaskExecutionError, LocalTaskExecutionErrorKind, TaskCancelDetail,
    };
    use novarocks_execution::runtime_filter::RuntimeFilterSessionRef;
    use novarocks_execution_types::DataStreamPartitionType;
    use novarocks_execution_types::task_execution::creation::{
        CreationContent, FrozenBytes, TaskCreationInput,
    };
    use novarocks_execution_types::task_execution::descriptor::{
        ExchangeDestination, ExchangeEdge, ExchangeInbound, ExchangeSource, ExchangeTopology,
        TaskDescriptor,
    };
    use novarocks_execution_types::task_execution::domain::{
        CodecOwnedContent, ContentFingerprint, DomainVersion, EdgeOpenVersion, ExchangeEdgeId,
        PlanNodeId, SplitOffer, SplitSequence,
    };
    use novarocks_execution_types::task_execution::identity::{ParticipationRef, TaskIdentity};
    use novarocks_execution_types::task_execution::operation::{
        CreateTask, OperationEnvelope, OperationKind, OperationOutcome, ParticipationDomainUpdate,
        ReleaseParticipation, TaskDomainUpdate,
    };
    use novarocks_execution_types::task_execution::status::{
        AbortCause, CancelReason, TaskFailureCategory, TaskOutputFacts, TaskState,
        TerminationDetail,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_execution_types::{FragmentNodeId, FragmentSinkKind};
    use novarocks_proto::{connector_read as connector_dto, novarocks as proto};
    use novarocks_rpc_codec::FieldPath;
    use novarocks_worker::{InboundFrameClaim, IngressRejection, TaskInboundCapabilities};
    use prost::Message;

    use novarocks_native_adapter::exchange_data_plane::{ExchangeRouteQuery, RpcExchangeDataPlane};

    use novarocks_native_adapter::rpc_query_context::RpcQueryContextRuntime;
    use novarocks_worker::{
        HostRejection, ParticipationHost, ReleasedParticipationEvidence, RunnableTask,
        SharedFactsRequest, TaskExecutionHost, TaskStatusReporter,
    };

    #[test]
    fn runtime_scalar_memory_nominal_categories_preserve_original_transport() {
        use novarocks_execution::runtime::task::{ExecutionFailure, ExecutionFailureCause};
        use novarocks_expression::ExprEvaluationFailure;
        use novarocks_functions::{KernelFailure, ScalarResourceError};
        for (failure, expected) in [
            (
                ExprEvaluationFailure::<std::convert::Infallible>::Source(
                    ScalarResourceError::Arithmetic,
                ),
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                ExprEvaluationFailure::Source(ScalarResourceError::SourceModel(
                    "cancelled ResourceExhausted",
                )),
                TaskFailureCategory::Internal,
            ),
            (
                ExprEvaluationFailure::Source(ScalarResourceError::Invariant("ResourceExhausted")),
                TaskFailureCategory::Internal,
            ),
            (
                ExprEvaluationFailure::Kernel(KernelFailure::Cancelled),
                TaskFailureCategory::Execution,
            ),
            (
                ExprEvaluationFailure::Kernel(KernelFailure::ResourceExhausted),
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                ExprEvaluationFailure::Kernel(KernelFailure::InstanceFailed),
                TaskFailureCategory::Internal,
            ),
        ] {
            let error = ExecutionFailure::from(failure.clone());
            assert_eq!(super::failure_category(error.cause()), expected);
            match (failure, error.cause()) {
                (
                    ExprEvaluationFailure::Source(original),
                    ExecutionFailureCause::RuntimeScalarSource(actual),
                ) => assert_eq!(&original, actual),
                (
                    ExprEvaluationFailure::Kernel(original),
                    ExecutionFailureCause::Kernel(actual),
                ) => assert_eq!(&original, actual),
                _ => {
                    panic!("nominal source or host cause must survive without text classification")
                }
            }
        }
    }

    #[test]
    fn project_metadata_nominal_categories_match_compile_and_prepare_without_parsing_text() {
        use super::{
            CompiledPackageError, ExecutionFailureCause, compiled_package_rejection,
            failure_category,
        };
        use novarocks_execution::runtime::{
            preparation_memory::{PreparationMemoryRefusal, PreparationMemoryStop},
            preparation_metadata::PreparationMetadataFailure,
        };
        use novarocks_scalar_types::{
            CompileControlError, MetadataRequestError, ValueTypeError,
            owned_resources::{
                hashmap::HashMapResourceError,
                metadata_materialization::MetadataMaterializationError,
            },
        };
        let task = identity(371, 1, 1);
        let requests = [
            (
                MetadataRequestError::Control(CompileControlError::Cancelled),
                TaskFailureCategory::Execution,
            ),
            (
                MetadataRequestError::Control(CompileControlError::DeadlineExceeded),
                TaskFailureCategory::Execution,
            ),
            (
                MetadataRequestError::Control(CompileControlError::ResourceExhausted),
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                MetadataRequestError::Arithmetic,
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                MetadataRequestError::SourceModel("ResourceExhausted: cancelled"),
                TaskFailureCategory::Internal,
            ),
            (
                MetadataRequestError::ValueType(ValueTypeError::UnknownLogicalMetadata),
                TaskFailureCategory::Internal,
            ),
            (
                MetadataRequestError::Metadata(MetadataMaterializationError::Arithmetic),
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                MetadataRequestError::Metadata(MetadataMaterializationError::Model(
                    HashMapResourceError::Arithmetic("original arithmetic"),
                )),
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                MetadataRequestError::Metadata(MetadataMaterializationError::Model(
                    HashMapResourceError::SourceModel("cancelled"),
                )),
                TaskFailureCategory::Internal,
            ),
            (
                MetadataRequestError::Metadata(MetadataMaterializationError::ValueType(
                    ValueTypeError::TooDeep,
                )),
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                MetadataRequestError::Metadata(
                    MetadataMaterializationError::InsertCountExceededOriginalReservation,
                ),
                TaskFailureCategory::Internal,
            ),
            (
                MetadataRequestError::Metadata(
                    MetadataMaterializationError::MissingOriginalFieldOrigin,
                ),
                TaskFailureCategory::Internal,
            ),
        ];
        for (request, expected) in requests {
            use novarocks_execution_types::failure::FailureProjection;
            let expected_fact = request.failure_fact();
            let cause = ExecutionFailureCause::PreparationMetadata(
                PreparationMetadataFailure::Request(request.clone()),
            );
            assert_eq!(cause.failure_fact(), expected_fact, "{request:?}");
            assert_eq!(failure_category(&cause), expected, "{request:?}");
            let host = compiled_package_rejection(
                task,
                CompiledPackageError::ProjectMetadataRequest(request.clone()),
            );
            assert_eq!(host.category(), expected, "{request:?}");
            assert_eq!(host.failure_fact(), expected_fact, "{request:?}");
            assert_eq!(
                crate::worker_test_support::find_source::<MetadataRequestError>(&host),
                Some(&request)
            );
        }
        for stop in [
            PreparationMemoryStop::Cancel(CancelReason::UpstreamNoLongerNeeded),
            PreparationMemoryStop::Abort(AbortCause::QueryFailed),
            PreparationMemoryStop::Abort(AbortCause::LeaseExpired),
            PreparationMemoryStop::Abort(AbortCause::PeerTaskFailed),
        ] {
            let refusal = PreparationMemoryRefusal::Interrupted(
                novarocks_execution::runtime::task::ExecutionFailure::from_domain(stop),
            );
            let cause = ExecutionFailureCause::PreparationMetadata(
                PreparationMetadataFailure::Host(refusal.clone()),
            );
            assert_eq!(failure_category(&cause), TaskFailureCategory::Execution);
            assert_eq!(
                compiled_package_rejection(task, CompiledPackageError::ProjectMetadata(refusal))
                    .category(),
                TaskFailureCategory::Execution
            );
        }
        let original = ExecutionFailureCause::Kernel(novarocks_functions::KernelFailure::Internal(
            novarocks_functions::KernelDiagnostic::new("ResourceExhausted: cancelled"),
        ));
        assert_eq!(failure_category(&original), TaskFailureCategory::Internal);
    }

    fn unexpected_fixture_failure(
        detail: &str,
    ) -> novarocks_execution::runtime::task::ExecutionFailure {
        novarocks_functions::KernelFailure::Operational(novarocks_functions::KernelDiagnostic::new(
            detail,
        ))
        .into()
    }

    // ------------------------------------------------------------- fixtures

    fn execution(query: i64) -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(query, query + 1),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("nonzero query id")
    }

    fn identity(query: i64, stage: u32, task: u32) -> TaskIdentity {
        TaskIdentity::new(
            execution(query),
            StageId::new(stage).expect("nonzero stage"),
            TaskId::new(task).expect("nonzero task"),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }

    pub(crate) mod creation_body {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/worker_task_execution/execution_host/creation_body.rs"
        ));
    }
    use creation_body::{Body, BodySink};

    /// An assignment this backend's codec did not produce.
    #[derive(Debug)]
    struct ForeignAssignment;

    impl CreationContent for ForeignAssignment {
        fn retained_bytes(&self) -> usize {
            std::mem::size_of::<Self>()
        }
        fn encoded_len(&self) -> usize {
            16
        }

        fn into_stored(self: Box<Self>) -> Box<dyn std::any::Any + Send> {
            self
        }
    }

    fn descriptor_with(
        identity: TaskIdentity,
        task_key: UniqueId,
        pipeline_dop: usize,
        topology: ExchangeTopology,
    ) -> TaskDescriptor {
        TaskDescriptor::try_new(
            identity,
            task_key,
            NonZeroUsize::new(pipeline_dop).expect("nonzero dop"),
            Vec::new(),
            topology,
        )
        .expect("a legal descriptor")
    }

    /// A single-driver Values descriptor with no scans or exchange topology.
    fn consistent_descriptor(identity: TaskIdentity, task_key: UniqueId) -> TaskDescriptor {
        descriptor_with(identity, task_key, 1, ExchangeTopology::default())
    }

    fn establish_fixture_resources(
        queries: &RpcQueryContextRuntime,
        facts: &dyn TaskParticipationFacts,
        execution: QueryExecutionId,
    ) -> Result<(), HostRejection> {
        let options = facts.query_options(execution)?;
        let context = queries
            .establish_query_resources(execution, options.runtime().as_ref())
            .map_err(|error| {
                HostRejection::from_domain(TaskFailureCategory::ResourceExhausted, error)
            })?;
        facts.install_query_context_for_test(context);
        Ok(())
    }

    fn inspect_rpc_receiver(
        host: &Arc<RpcTaskExecutionHost>,
        facts: Arc<dyn TaskParticipationFacts>,
        descriptor: TaskDescriptor,
        input: TaskCreationInput,
        foreign_descriptor: Option<TaskDescriptor>,
        assertion: impl FnOnce(&Result<novarocks_worker::PreparedTaskInstallation, HostRejection>)
        + Send
        + 'static,
    ) {
        let factory = crate::worker_task_execution::tests::node_fixture::factory_from_host(
            Arc::new(AcceptingParticipationHost {
                queries: host.queries.clone(),
                facts,
            }),
        );
        crate::worker_task_execution::tests::node_fixture::inspect_install(
            host.clone(),
            factory,
            host.execution_runtime.execution_health(),
            descriptor,
            input,
            foreign_descriptor,
            assertion,
        );
    }

    fn inbound_topology(node: FragmentNodeId, sources: Vec<ExchangeSource>) -> ExchangeTopology {
        ExchangeTopology::try_new(
            Vec::new(),
            vec![
                ExchangeInbound::try_new(
                    node,
                    sources,
                    novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
                )
                .expect("a legal inbound"),
            ],
        )
        .expect("a legal topology")
    }

    fn claim_frame(
        capabilities: &TaskInboundCapabilities,
        query: ExchangeRouteQuery,
    ) -> InboundFrameClaim {
        capabilities.claim_frame(
            query.stream.destination_task_key(),
            query.stream.destination_node(),
            query.stream.source().task_key(),
            query.stream.source().sender_ordinal(),
            query.sender_count,
        )
    }

    fn outbound_topology(edge: ExchangeEdgeId, target: TaskIdentity) -> ExchangeTopology {
        let destination = ExchangeDestination::new(
            target,
            UniqueId::new(900, 901),
            RuntimeEndpoint::new("127.0.0.1", 9060).expect("a legal endpoint"),
            FragmentNodeId::new(11),
        );
        ExchangeTopology::try_new(
            vec![
                ExchangeEdge::try_new(
                    edge,
                    FragmentNodeId::new(11),
                    DataStreamPartitionType::Unpartitioned,
                    vec![destination],
                    0,
                    NonZeroU32::new(1).expect("nonzero"),
                )
                .expect("a legal edge"),
            ],
            Vec::new(),
        )
        .expect("a legal topology")
    }

    /// A stream sink sending one unpartitioned stream to exchange node 11.
    fn stream_sink(partition: DataStreamPartitionType) -> BodySink {
        BodySink::Stream(partition)
    }

    /// Explicit fixture Participation resources installed by M and taken by R.
    #[derive(Default)]
    struct TestParticipationResources(
        Mutex<BTreeMap<QueryExecutionId, Arc<ParticipationResources>>>,
    );
    impl TestParticipationResources {
        fn rpc_execution_resource_snapshot(
            &self,
        ) -> super::super::RpcQueryExecutionResourceSnapshot {
            let contexts = self.0.lock().unwrap();
            super::super::RpcQueryExecutionResourceSnapshot {
                active_contexts: contexts.len(),
                active_fragments: contexts
                    .values()
                    .map(|context| context.active_tasks())
                    .sum(),
            }
        }
        fn participation(
            &self,
            execution: QueryExecutionId,
        ) -> Option<Arc<ParticipationResources>> {
            self.0.lock().unwrap().get(&execution).cloned()
        }
    }

    /// A participation host that answers every query-scoped question with the
    /// smallest legal value, and counts what it was asked.
    struct StubParticipationFacts {
        local_memory: Arc<novarocks_memory::LocalMemoryManager>,
        query_manager: Arc<TestParticipationResources>,
        query_options: Mutex<QueryOptions>,
        query_options_fingerprint: Mutex<ContentFingerprint>,
        filter_sessions_requested: AtomicUsize,
        /// The binding set of every compiled task's session request, in
        /// request order.
        compiled_filter_bindings: Mutex<Vec<BTreeSet<u32>>>,
        dynamic_filters_delivered: AtomicUsize,
        /// Every task this host offered as the participation's feedback carrier.
        ///
        /// It is the supply observable of the backend half of the dynamic
        /// filter loop: it records the offer, so a submission path that stopped
        /// making one is visible from here.
        feedback_carriers: Mutex<Vec<TaskIdentity>>,
    }

    impl Default for StubParticipationFacts {
        fn default() -> Self {
            let wire = proto::QueryOptions {
                pipeline_dop: 1,
                ..proto::QueryOptions::default()
            };
            Self {
                local_memory: novarocks_native_adapter::worker_test_support::test_local_memory(),
                query_manager: Arc::new(TestParticipationResources::default()),
                query_options: Mutex::new(QueryOptions {
                    pipeline_dop: Some(1),
                    ..QueryOptions::default()
                }),
                query_options_fingerprint: Mutex::new(query_options_fingerprint(wire)),
                filter_sessions_requested: AtomicUsize::new(0),
                compiled_filter_bindings: Mutex::new(Vec::new()),
                dynamic_filters_delivered: AtomicUsize::new(0),
                feedback_carriers: Mutex::new(Vec::new()),
            }
        }
    }

    impl StubParticipationFacts {
        fn set_participation_dop(&self, pipeline_dop: i32) {
            self.query_options
                .lock()
                .expect("stub query options")
                .pipeline_dop = Some(pipeline_dop);
            self.set_wire_options(proto::QueryOptions {
                pipeline_dop,
                ..Default::default()
            });
        }

        fn set_wire_options(&self, wire: proto::QueryOptions) {
            *self
                .query_options_fingerprint
                .lock()
                .expect("stub query options fingerprint") = query_options_fingerprint(wire);
        }
    }

    impl TaskParticipationFacts for StubParticipationFacts {
        fn query_context(
            &self,
            execution: QueryExecutionId,
        ) -> Result<Arc<ParticipationResources>, HostRejection> {
            Ok(self
                .query_manager
                .0
                .lock()
                .unwrap()
                .get(&execution)
                .expect("fixture M installed the same resource owner")
                .clone())
        }
        fn install_query_context_for_test(&self, context: Arc<ParticipationResources>) {
            assert!(
                self.query_manager
                    .0
                    .lock()
                    .unwrap()
                    .insert(context.execution(), context)
                    .is_none()
            );
        }
        fn release_query_context_for_test(&self, execution: QueryExecutionId) {
            let context = self.query_manager.0.lock().unwrap().remove(&execution);
            if let Some(context) = context {
                assert_eq!(context.active_tasks(), 0);
            }
        }
        fn query_options(
            &self,
            _execution: QueryExecutionId,
        ) -> Result<EstablishedQueryOptions, HostRejection> {
            Ok(EstablishedQueryOptions::new(
                Arc::new(
                    self.query_options
                        .lock()
                        .expect("stub query options")
                        .clone(),
                ),
                *self
                    .query_options_fingerprint
                    .lock()
                    .expect("stub query options fingerprint"),
                crate::typed_connector_test_support::test_support::operation_identity(),
            ))
        }

        fn runtime_filter_session(
            &self,
            _execution: QueryExecutionId,
            _task_key: UniqueId,
            _expects_bindings: bool,
        ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>
        {
            self.filter_sessions_requested
                .fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }

        fn runtime_filter_session_for_bindings(
            &self,
            _execution: QueryExecutionId,
            _task_key: UniqueId,
            bindings: &BTreeSet<u32>,
        ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>
        {
            self.compiled_filter_bindings
                .lock()
                .expect("stub compiled filter bindings")
                .push(bindings.clone());
            // No participant is installed in this stub, so it answers exactly
            // as the real host answers a participation that installed none.
            if bindings.is_empty() {
                Ok(None)
            } else {
                Err(
                    novarocks_worker::RuntimeFilterContractError::invalid_contract(format!(
                        "stub participation installed no participant for {bindings:?}"
                    )),
                )
            }
        }

        fn runtime_filter_event_sink(
            &self,
            _execution: QueryExecutionId,
            _task_key: UniqueId,
        ) -> Arc<dyn TaskEventSink> {
            Arc::new(NoopTaskEventSink)
        }

        fn bind_runtime_filter_feedback(
            &self,
            _execution: QueryExecutionId,
            _task_key: UniqueId,
            carrier: TaskIdentity,
            _producer: novarocks_worker::TaskDynamicFilterWriter,
        ) -> bool {
            self.feedback_carriers
                .lock()
                .expect("stub feedback carriers")
                .push(carrier);
            // No participant is installed in this stub, so the offer is
            // recorded and declined exactly as the real host would decline it.
            false
        }

        fn deliver_task_dynamic_filter(
            &self,
            _execution: QueryExecutionId,
            _task_key: UniqueId,
            _version: DomainVersion,
            _payload: &Arc<dyn CodecOwnedContent>,
        ) -> Result<(), HostRejection> {
            self.dynamic_filters_delivered
                .fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn catalog_read_execution(
            &self,
            _execution: QueryExecutionId,
            handle: &CatalogHandle,
        ) -> Result<ConnectorExecutionReadBinding, novarocks_worker::CatalogExecutionAccessError>
        {
            Err(
                novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                    catalog: handle.clone(),
                },
            )
        }

        fn catalog_write_execution(
            &self,
            _execution: QueryExecutionId,
            handle: &CatalogHandle,
        ) -> Result<ConnectorExecutionWriteBinding, novarocks_worker::CatalogExecutionAccessError>
        {
            Err(
                novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                    catalog: handle.clone(),
                },
            )
        }

        fn storage_resolver(
            &self,
            _execution: QueryExecutionId,
        ) -> Result<Arc<dyn ConnectorStorageResolver>, HostRejection> {
            Ok(Arc::new(RefusingStorageResolver))
        }
    }

    /// The fixture vends no credential, so every storage request is refused
    /// rather than answered with a placeholder secret.
    struct RefusingStorageResolver;

    impl ConnectorStorageResolver for RefusingStorageResolver {
        fn resolve_vended_s3(
            &self,
            _request: &StorageAccessRequest,
        ) -> Result<ResolvedVendedS3Access, ConnectorError> {
            Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "this fixture vends no storage credential",
            ))
        }
    }

    fn test_execution_runtime(
        local_memory: Arc<novarocks_memory::LocalMemoryManager>,
    ) -> Arc<ExecutionRuntime> {
        let function_set = crate::test_catalogue::execution_function_set();
        Arc::new(
            ExecutionRuntime::new_worker(
                ExecutionRuntimeConfig {
                    driver_threads: 1,
                    driver_time_slice:
                        novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                    exchange_send_buffer_bytes: 1,
                    partitioning_buffer_bytes: novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                    operator_buffer_chunks: 1,
                    local_exchange_buffer_mem_limit_per_driver: 1,
                    local_exchange_max_buffered_rows: 1,
                    runtime_filter_scan_wait_time_ms_override: None,
                    runtime_filter_wait_timeout_ms_override: None,
                    sink_io_worker_threads: 1,
                    sink_io_max_blocking_threads: 1,
                },
                function_set,
                local_memory,
                novarocks_execution::runtime::execution_runtime::ExchangeFlowLimits::default(),
            )
            .expect("test execution runtime"),
        )
    }

    impl RpcTaskExecutionHost {
        fn with_test_pool(mut self, manager: &novarocks_memory::LocalMemoryManager) -> Self {
            // Keep the pool receiver alive through the fixture's actual Task exits.
            self.test_pool_pump = Some(
                self.execution_runtime
                    .node_memory()
                    .attach_pool(manager.pool_handle().expect("fixture Worker memory pool"))
                    .expect("install the same pool the fixture uses for Participation"),
            );
            self
        }
    }

    fn host(facts: Arc<StubParticipationFacts>) -> RpcTaskExecutionHost {
        let limits = novarocks_worker::WorkerResultRetainedLimits::try_new(
            256 * 1024 * 1024,
            4 * 1024 * 1024 * 1024,
        )
        .expect("valid root test limits");
        let budget =
            novarocks_worker::result_buffer::ResultRetainedBudget::new(limits.per_process());
        let memory = facts.local_memory.clone();
        let runtime = test_execution_runtime(memory.clone());
        let pool = RootProducerPool::try_new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(64).unwrap(),
            1024 * 1024,
            Arc::clone(&budget),
            runtime.execution_health(),
        )
        .expect("finite test producer pool");
        let data_runtime =
            novarocks_native_adapter::worker_test_support::test_worker_data_runtime();
        let completion_supervisor = TaskCompletionSupervisor::start(data_runtime.handle().clone());

        let inbound_capabilities = TaskInboundCapabilities::new();
        RpcTaskExecutionHost::new(
            Arc::new(compiled_package_host::interpreter()),
            RpcQueryContextRuntime::new(memory.clone()),
            facts,
            Arc::clone(&inbound_capabilities),
            novarocks_native_adapter::exchange_transmitter::grpc_exchange_transmitter(
                data_runtime,
                Duration::from_millis(120_000),
                inbound_capabilities,
                #[cfg(novarocks_dev_controls)]
                None,
            ),
            novarocks_native_adapter::task_result_writer::rpc_result_writer(
                Arc::clone(&budget),
                limits.per_root(),
            ),
            budget,
            limits,
            pool,
            Arc::new(UnavailableExchangeReceiverPort),
            Arc::clone(&runtime),
            novarocks_worker::ScanStreamHost::new(
                novarocks_worker::ScanPreparationConfig::default(),
                novarocks_native_adapter::worker_test_support::test_scan_stream_runtime(),
                memory.create_service_observation(),
            ),
            completion_supervisor,
        )
        .with_test_pool(&memory)
    }

    // ---------------------------------------------- inbound capability tests

    #[test]
    fn an_inbound_frame_is_admitted_only_while_its_task_holds_a_capability() {
        let consumer = identity(10, 1, 1);
        let producer = identity(10, 2, 1);
        let producer_key = UniqueId::new(21, 22);
        let node = FragmentNodeId::new(11);
        let task_key = UniqueId::new(31, 32);
        let descriptor = descriptor_with(
            consumer,
            task_key,
            1,
            inbound_topology(node, vec![ExchangeSource::new(producer, producer_key, 0)]),
        );
        let capabilities = TaskInboundCapabilities::new();

        // Before installation the destination simply does not exist.
        assert_eq!(
            capabilities.authorize_frame(task_key, node, producer_key, 0, 1),
            Err(IngressRejection::UnknownDestinationTask)
        );

        capabilities
            .install(Arc::new(descriptor.clone()))
            .expect("first claim on this kernel key");
        let admission = capabilities
            .authorize_frame(task_key, node, producer_key, 0, 1)
            .expect("the frozen route is admitted");
        assert_eq!(admission.destination(), consumer);
        assert_eq!(
            admission.source(),
            ExchangeSource::new(producer, producer_key, 0)
        );

        // Retirement must actually close the door: a capability that outlives
        // its task keeps admitting frames into a receiver nothing drains.
        capabilities.remove(&descriptor);
        assert_eq!(
            capabilities.authorize_frame(task_key, node, producer_key, 0, 1),
            Err(IngressRejection::UnknownDestinationTask)
        );
    }

    #[test]
    fn a_frame_from_a_sender_the_topology_never_froze_is_refused() {
        let consumer = identity(11, 1, 1);
        let producer = identity(11, 2, 1);
        let producer_key = UniqueId::new(41, 42);
        let node = FragmentNodeId::new(11);
        let task_key = UniqueId::new(51, 52);
        let capabilities = TaskInboundCapabilities::new();
        capabilities
            .install(Arc::new(descriptor_with(
                consumer,
                task_key,
                1,
                inbound_topology(node, vec![ExchangeSource::new(producer, producer_key, 0)]),
            )))
            .expect("a legal install");

        // A forged or stale sender key must not reach the receiver.
        assert_eq!(
            capabilities.authorize_frame(task_key, node, UniqueId::new(99, 99), 0, 1),
            Err(IngressRejection::SourceNotFrozen)
        );
        // An inflated sender count would make the receiver wait for senders
        // that will never exist.
        assert_eq!(
            capabilities.authorize_frame(task_key, node, producer_key, 0, 2),
            Err(IngressRejection::SenderCountMismatch {
                expected: 1,
                received: 2,
            })
        );
    }

    #[test]
    fn normal_participation_close_keeps_installed_data_and_abort_revokes_it_while_late_install_stays_fenced()
     {
        let consumer = identity(16, 1, 1);
        let producer = identity(16, 2, 1);
        let producer_key = UniqueId::new(121, 122);
        let node = FragmentNodeId::new(11);
        let task_key = UniqueId::new(131, 132);
        let descriptor = descriptor_with(
            consumer,
            task_key,
            1,
            inbound_topology(node, vec![ExchangeSource::new(producer, producer_key, 0)]),
        );
        let participation = ParticipationRef::new(
            consumer.query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            consumer.worker_process_id(),
        );
        let capabilities = TaskInboundCapabilities::new();
        capabilities
            .install(Arc::new(descriptor.clone()))
            .expect("a legal install");

        capabilities.close_participation(participation);
        assert!(!capabilities.participation_admission_aborted(participation.query_execution_id()));
        let route = || ExchangeRouteQuery {
            stream: novarocks_execution_types::ExchangeStreamIdentity::try_new(
                ExchangeSource::new(producer, producer_key, 0),
                consumer,
                task_key,
                node,
            )
            .unwrap(),
            sender_count: 1,
        };
        assert_eq!(
            claim_frame(&capabilities, route()),
            InboundFrameClaim::Authorized
        );
        capabilities
            .authorize_frame(task_key, node, producer_key, 0, 1)
            .expect("normal close preserves the original installed stream");
        let late = identity(16, 1, 2);
        let late_key = UniqueId::new(141, 142);
        let late_descriptor = descriptor_with(
            late,
            late_key,
            1,
            inbound_topology(node, vec![ExchangeSource::new(producer, producer_key, 0)]),
        );
        let rejection = capabilities
            .install(Arc::new(late_descriptor.clone()))
            .expect_err("normal close fences new receiver installation");
        assert!(rejection.detail().as_str().contains("participation closed"));
        capabilities.abort_participation(participation);
        assert!(capabilities.participation_admission_aborted(participation.query_execution_id()));
        assert_eq!(
            claim_frame(&capabilities, route()),
            InboundFrameClaim::FailureStopped { sender_count: 1 },
        );
        assert_eq!(
            capabilities.authorize_frame(task_key, node, producer_key, 0, 1),
            Err(IngressRejection::UnknownDestinationTask)
        );

        capabilities.remove(&descriptor);
        assert!(capabilities.participation_admission_aborted(participation.query_execution_id()));
        let rejection = capabilities
            .install(Arc::new(late_descriptor))
            .expect_err("a create already in flight cannot reopen a closed participation");
        assert!(rejection.detail().as_str().contains("participation closed"));
    }

    /// The defect this catches: the exchange data plane asked only the
    /// fragment-based lifecycle registry, which has no entry and no
    /// participant manifest for a query that runs on the task protocol. Every
    /// cross-backend frame of every such query was refused as "absent from
    /// every active participant manifest", so every distributed query with an
    /// exchange failed. This is the authority the data plane needs instead:
    /// the task substrate answers from the frozen descriptor, distinguishing
    /// a destination it does not hold from a route it holds and refuses.
    #[test]
    fn the_task_substrate_claims_its_own_destinations_and_refuses_each_mismatch_by_reason() {
        let consumer = identity(14, 1, 1);
        let producer = identity(14, 2, 1);
        let producer_key = UniqueId::new(81, 82);
        let node = FragmentNodeId::new(11);
        let task_key = UniqueId::new(91, 92);
        let descriptor = descriptor_with(
            consumer,
            task_key,
            1,
            inbound_topology(node, vec![ExchangeSource::new(producer, producer_key, 0)]),
        );
        let capabilities = TaskInboundCapabilities::new();

        let query = |destination: UniqueId,
                     destination_node_id: i32,
                     source: UniqueId,
                     sender_ordinal: u32,
                     sender_count: u32| {
            ExchangeRouteQuery {
                stream: novarocks_execution_types::ExchangeStreamIdentity::try_new(
                    ExchangeSource::new(producer, source, sender_ordinal),
                    consumer,
                    destination,
                    FragmentNodeId::new(destination_node_id),
                )
                .unwrap(),
                sender_count,
            }
        };

        // With nothing installed this owner holds no destination. It must not
        // refuse, because the fragment lifecycle may hold the same frame.
        assert_eq!(
            claim_frame(
                &capabilities,
                query(task_key, node.get(), producer_key, 0, 1)
            ),
            InboundFrameClaim::NotHeld
        );

        capabilities
            .install(Arc::new(descriptor.clone()))
            .expect("first claim on this kernel key");

        // The frozen topology authorizes exactly the route the coordinator froze.
        assert_eq!(
            claim_frame(
                &capabilities,
                query(task_key, node.get(), producer_key, 0, 1)
            ),
            InboundFrameClaim::Authorized
        );

        // A destination this process never created stays a disclaimer, not a
        // refusal: another owner may hold it.
        assert_eq!(
            claim_frame(
                &capabilities,
                query(UniqueId::new(1, 1), node.get(), producer_key, 0, 1),
            ),
            InboundFrameClaim::NotHeld
        );

        // Every remaining mismatch is a refusal by this owner, each carrying
        // its own reason so an operator is not told the wrong thing.
        for (case, claim) in [
            (
                "unknown node",
                claim_frame(&capabilities, query(task_key, 12, producer_key, 0, 1)),
            ),
            (
                "unknown source key",
                claim_frame(
                    &capabilities,
                    query(task_key, node.get(), UniqueId::new(99, 99), 0, 1),
                ),
            ),
            (
                "wrong sender count",
                claim_frame(
                    &capabilities,
                    query(task_key, node.get(), producer_key, 0, 2),
                ),
            ),
            (
                "ordinal above the frozen count",
                claim_frame(
                    &capabilities,
                    query(task_key, node.get(), producer_key, 3, 1),
                ),
            ),
        ] {
            let InboundFrameClaim::Refused(detail) = claim else {
                panic!("{case} must be refused by the holding owner, got {claim:?}");
            };
            assert!(
                detail.contains(&consumer.to_string()),
                "{case} refusal must name the holding task: {detail}"
            );
        }

        let unknown_node = claim_frame(&capabilities, query(task_key, 12, producer_key, 0, 1));
        let unknown_source = claim_frame(
            &capabilities,
            query(task_key, node.get(), UniqueId::new(99, 99), 0, 1),
        );
        let wrong_count = claim_frame(
            &capabilities,
            query(task_key, node.get(), producer_key, 0, 2),
        );
        assert_ne!(unknown_node, unknown_source);
        assert_ne!(unknown_source, wrong_count);
        assert_ne!(unknown_node, wrong_count);

        // Retirement withdraws the claim rather than converting it into a
        // refusal, so a frame arriving after teardown reads as unowned.
        capabilities.remove(&descriptor);
        assert_eq!(
            claim_frame(
                &capabilities,
                query(task_key, node.get(), producer_key, 0, 1)
            ),
            InboundFrameClaim::NotHeld
        );
    }

    /// The same defect, asserted at the composition boundary the cluster
    /// actually runs: the RPC data plane must reach the task substrate. Before
    /// this wiring existed the plane held only the fragment lifecycle owner,
    /// so a created task's destination was refused as absent from every
    /// participant manifest and no distributed query with an exchange could
    /// move a single frame.
    #[test]
    fn the_composed_data_plane_admits_a_frame_only_the_task_substrate_holds() {
        let consumer = identity(15, 1, 1);
        let producer = identity(15, 2, 1);
        let producer_key = UniqueId::new(101, 102);
        let node = FragmentNodeId::new(11);
        let task_key = UniqueId::new(111, 112);
        let capabilities = TaskInboundCapabilities::new();
        capabilities
            .install(Arc::new(descriptor_with(
                consumer,
                task_key,
                1,
                inbound_topology(node, vec![ExchangeSource::new(producer, producer_key, 0)]),
            )))
            .expect("a legal install");

        let plane = RpcExchangeDataPlane::new(
            Arc::new(UnavailableExchangeReceiverPort),
            capabilities,
            consumer.worker_process_id(),
        );
        let request = |destination: UniqueId, source: UniqueId| {
            let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
                ExchangeSource::new(producer, source, 0),
                consumer,
                destination,
                node,
            )
            .unwrap();
            novarocks_rpc_codec::exchange_unit_codec::encode_delivery_request(
                novarocks_rpc_codec::exchange_unit_codec::DecodedExchangeUnitFrame {
                    stream,sender_count:1,sender_id:7,backend_number:0,
                    units: vec![novarocks_rpc_codec::exchange_unit_codec::DecodedExchangeUnit {
                        range: novarocks_execution_types::ordered_retained_stream::exchange::ExchangeUnitRange {
                            sequence: novarocks_execution_types::ordered_retained_stream::exchange::ExchangeUnitSequence::FIRST,
                            start_offset: 0,
                            wire_bytes: 1,
                        },
                        payload: bytes::Bytes::from_static(b"x"),
                    }],
                    terminal_end: None,
                    backlog: None,
                })
        };
        let reply = plane
            .deliver_unit(
                request(task_key, producer_key),
                producer.worker_process_id(),
            )
            .unwrap();
        let proto::deliver_exchange_unit_response::Outcome::Refused(authorized_refusal) =
            reply.outcome.unwrap()
        else {
            panic!("unavailable receiver must refuse")
        };
        let reply = plane
            .deliver_unit(
                request(UniqueId::new(1, 1), producer_key),
                producer.worker_process_id(),
            )
            .unwrap();
        let proto::deliver_exchange_unit_response::Outcome::Refused(absent_refusal) =
            reply.outcome.unwrap()
        else {
            panic!("unknown destination must refuse")
        };
        // The authorized route reaches the explicit unavailable receiver; an
        // absent kernel key is rejected by Worker before the receiver port.
        assert_ne!(authorized_refusal, absent_refusal);
    }

    #[test]
    fn two_tasks_cannot_claim_one_kernel_key() {
        let task_key = UniqueId::new(61, 62);
        let first = identity(12, 1, 1);
        let second = identity(12, 1, 2);
        let capabilities = TaskInboundCapabilities::new();
        capabilities
            .install(Arc::new(consistent_descriptor(first, task_key)))
            .expect("first claim");

        // Silently replacing the entry would re-route the first task's frames
        // to the second task's receivers.
        let rejection = capabilities
            .install(Arc::new(consistent_descriptor(second, task_key)))
            .expect_err("a kernel key has exactly one owner");
        assert!(
            rejection.detail().as_str().contains("already holds"),
            "{rejection}"
        );
        assert_eq!(
            capabilities
                .authorize_frame(task_key, FragmentNodeId::new(11), task_key, 0, 1)
                .unwrap_err(),
            IngressRejection::UnknownDestinationNode(FragmentNodeId::new(11)),
            "the original owner still holds the key"
        );
    }

    #[test]
    fn withdrawing_a_capability_never_removes_another_tasks_entry() {
        let task_key = UniqueId::new(71, 72);
        let holder = identity(13, 1, 1);
        let stranger = identity(13, 1, 2);
        let capabilities = TaskInboundCapabilities::new();
        capabilities
            .install(Arc::new(consistent_descriptor(holder, task_key)))
            .expect("a legal install");

        // A rollback and a retirement can name the same kernel key at
        // different times; the loser must not evict the winner.
        capabilities.remove(&consistent_descriptor(stranger, task_key));
        assert_eq!(capabilities.len(), 1);
        capabilities.remove(&consistent_descriptor(holder, task_key));
        assert!(capabilities.is_empty());
    }

    // ------------------------------------------------------- stand-down race

    #[derive(Default)]
    struct RecordingStandDown {
        reasons: Mutex<Vec<String>>,
    }

    impl TaskStandDown for RecordingStandDown {
        fn cancel(&self, reason: TaskCancelDetail) {
            self.reasons
                .lock()
                .expect("reasons")
                .push(reason.detail().to_owned());
        }
    }

    #[test]
    fn replacing_and_finishing_a_runnable_drop_original_handles_outside_its_metadata_lock() {
        struct ReentrantDrop {
            owner: Weak<BackendRunnableTask>,
            unlocked_drops: Arc<std::sync::atomic::AtomicUsize>,
            locked_drops: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl TaskStandDown for ReentrantDrop {
            fn cancel(&self, _: TaskCancelDetail) {}
        }
        impl Drop for ReentrantDrop {
            fn drop(&mut self) {
                let owner = self
                    .owner
                    .upgrade()
                    .expect("the actual runnable outlives this handle");
                let unlocked = owner.state.try_lock().is_ok();
                let observed = if unlocked {
                    &self.unlocked_drops
                } else {
                    &self.locked_drops
                };
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let task = Arc::new(BackendRunnableTask::new_without_receiver_with_stop(
            identity(14, 1, 9),
            UniqueId::new(81, 89),
            ConnectorStopOwner::new(),
        ));
        let unlocked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let locked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let make = || {
            Arc::new(ReentrantDrop {
                owner: Arc::downgrade(&task),
                unlocked_drops: unlocked.clone(),
                locked_drops: locked.clone(),
            }) as Arc<dyn TaskStandDown>
        };
        task.attach(make());
        task.attach(make());
        task.finish();
        assert_eq!(unlocked.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(locked.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn a_stand_down_before_the_fragment_starts_is_replayed_when_it_attaches() {
        let stop = ConnectorStopOwner::new();
        let task = BackendRunnableTask::new_without_receiver_with_stop(
            identity(14, 1, 1),
            UniqueId::new(81, 82),
            stop.clone(),
        );
        let handle = Arc::new(RecordingStandDown::default());

        // The owner may cancel between `submit_runnable` returning and the
        // worker starting the fragment. Dropping that cancel would let the
        // task run to completion after being told to stop.
        task.cancel(CancelReason::UpstreamNoLongerNeeded);
        assert!(stop.is_stopped(), "connector I/O must wake before attach");
        assert!(handle.reasons.lock().expect("reasons").is_empty());

        task.attach(Arc::clone(&handle) as Arc<dyn super::TaskStandDown>);
        assert_eq!(
            *handle.reasons.lock().expect("reasons"),
            vec![CancelReason::UpstreamNoLongerNeeded.as_str().to_owned()]
        );
        assert_eq!(
            task.stand_down(),
            Some(StandDown::Cancel(CancelReason::UpstreamNoLongerNeeded))
        );
    }

    #[test]
    fn the_first_stand_down_wins_and_a_later_one_is_not_replayed() {
        let task = BackendRunnableTask::new(identity(15, 1, 1), UniqueId::new(91, 92));
        let handle = Arc::new(RecordingStandDown::default());

        task.cancel(CancelReason::UpstreamNoLongerNeeded);
        task.abort(AbortCause::QueryFailed);
        task.attach(Arc::clone(&handle) as Arc<dyn super::TaskStandDown>);

        // A second reason must not rewrite the first: the terminal status is
        // composed from this latch, so a rewrite would report the wrong cause.
        assert_eq!(
            *handle.reasons.lock().expect("reasons"),
            vec![CancelReason::UpstreamNoLongerNeeded.as_str().to_owned()]
        );
        assert_eq!(
            task.stand_down(),
            Some(StandDown::Cancel(CancelReason::UpstreamNoLongerNeeded))
        );
    }

    #[test]
    fn a_stand_down_after_the_fragment_started_reaches_it_directly() {
        let stop = ConnectorStopOwner::new();
        let task = BackendRunnableTask::new_without_receiver_with_stop(
            identity(16, 1, 1),
            UniqueId::new(101, 102),
            stop.clone(),
        );
        let handle = Arc::new(RecordingStandDown::default());
        task.attach(Arc::clone(&handle) as Arc<dyn super::TaskStandDown>);
        assert!(handle.reasons.lock().expect("reasons").is_empty());
        assert!(!stop.is_stopped());

        task.abort(AbortCause::LeaseExpired);
        assert!(stop.is_stopped(), "connector I/O must wake after attach");
        assert_eq!(
            *handle.reasons.lock().expect("reasons"),
            vec![AbortCause::LeaseExpired.as_str().to_owned()]
        );

        // Once the worker has its terminal fact a stand-down has nothing left
        // to reach, and must not resurrect a reference to the kernel handle.
        task.finish();
        task.abort(AbortCause::PeerTaskFailed);
        assert_eq!(handle.reasons.lock().expect("reasons").len(), 1);
    }

    #[test]
    fn failed_preparation_stops_issued_connector_views() {
        let stop = ConnectorStopOwner::new();
        let guard = PreparationStopGuard::new(stop.clone());
        let view = stop.view();
        assert!(!view.is_stopped());
        drop(guard);
        assert!(view.is_stopped());

        let committed = ConnectorStopOwner::new();
        let mut guard = PreparationStopGuard::new(committed.clone());
        guard.transfer_to_task();
        drop(guard);
        assert!(!committed.is_stopped());
    }

    // ------------------------------------------------------ install refusals

    /// Asserts a refused install left nothing of this host's own behind: no
    /// prepared task, no open split queue, no requested filter session.
    fn assert_nothing_prepared(host: &RpcTaskExecutionHost, facts: &StubParticipationFacts) {
        assert!(
            host.tasks.lock().expect("host tasks").is_empty(),
            "a refused install parks no dormant fragment"
        );
        assert!(
            host.split_queues.is_empty(),
            "a refused install returns its split queue lease"
        );
        assert_eq!(
            facts.filter_sessions_requested.load(Ordering::SeqCst),
            0,
            "a refused preparation cannot bind a scan runtime-filter session"
        );
        assert!(
            facts
                .compiled_filter_bindings
                .lock()
                .unwrap()
                .iter()
                .all(BTreeSet::is_empty),
            "a refused fixture cannot borrow any undeclared filter binding"
        );
        assert!(
            host.capabilities.is_empty(),
            "a refused install publishes no ingress capability"
        );
    }

    #[test]
    fn a_foreign_preparation_task_is_refused_before_static_decode_or_install() {
        use novarocks_execution_types::failure::{
            FailureClass, FailureProjection, FailureReason, domain,
        };
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(facts.clone()));
        let task = identity(90_801, 1, 1);
        let descriptor = consistent_descriptor(task, UniqueId::new(90_801, 1));
        let foreign = consistent_descriptor(identity(90_801, 1, 2), UniqueId::new(90_801, 2));
        inspect_rpc_receiver(
            &host,
            facts,
            foreign,
            Body::values(1).input(&descriptor),
            Some(descriptor),
            move |result| {
                let refusal = result
                    .as_ref()
                    .expect_err("another Task cannot authorize preparation");
                let fact = refusal.failure_fact();
                assert_eq!(fact.class(), FailureClass::Invariant);
                assert_eq!(
                    fact.reason(),
                    FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9622).unwrap())
                );
            },
        );
        assert!(host.task_runtime(task).is_none());
        assert!(host.split_queues.is_empty());
    }

    /// Assert the operation projection separately from the unchanged domain fact.
    /// Local source inspection must never depend on the safe wire diagnostic.
    fn assert_host_refusal_source<'a, T>(
        refusal: &'a novarocks_worker::HostRejection,
        category: TaskFailureCategory,
        expected: novarocks_execution_types::failure::FailureFact,
        safe_detail: &str,
    ) -> &'a T
    where
        T: std::error::Error + novarocks_execution_types::failure::FailureProjection + 'static,
    {
        use novarocks_execution_types::failure::FailureProjection;
        assert_eq!(refusal.category(), category);
        assert_eq!(refusal.failure_fact(), expected);
        assert_eq!(refusal.detail().as_str(), safe_detail);
        let carrier = crate::worker_test_support::find_source::<ExecutionFailure>(refusal)
            .expect("the original execution carrier remains local");
        assert_eq!(carrier.failure_fact(), expected);
        let author = crate::worker_test_support::find_source::<T>(refusal)
            .expect("the exact producing domain source remains in the original chain");
        assert_eq!(author.failure_fact(), expected);
        author
    }
    fn expected_refusal_fact(
        class: novarocks_execution_types::failure::FailureClass,
        namespace: std::num::NonZeroU16,
        code: u16,
    ) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{FailureFact, FailureReason};
        FailureFact::new(
            class,
            FailureReason::new(namespace, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
    fn assert_protocol_refusal(
        refusal: &novarocks_worker::HostRejection,
        category: TaskFailureCategory,
        code: u16,
        kind: novarocks_rpc_codec::error::ProtocolErrorKind,
        path: FieldPath,
        detail: &str,
    ) {
        use novarocks_execution_types::failure::{FailureClass, domain};
        let author = assert_host_refusal_source::<novarocks_rpc_codec::error::ProtocolError>(
            refusal,
            category,
            expected_refusal_fact(FailureClass::Data, domain::PROTOCOL, code),
            &format!("Data failure (reason 15:{code})"),
        );
        assert_eq!(author.kind(), &kind);
        assert_eq!(author.path(), &path);
        assert_eq!(author.detail(), detail);
    }

    fn assert_backend_preparation_refusal(
        refusal: &novarocks_worker::HostRejection,
        reason: BackendPreparationReason,
        original_detail: &str,
    ) {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureProjection, FailureReason, domain,
        };
        assert_eq!(
            refusal.failure_fact(),
            FailureFact::new(
                FailureClass::Invariant,
                FailureReason::new(
                    domain::RPC,
                    std::num::NonZeroU16::new(reason as u16).unwrap()
                ),
            )
        );
        let carrier = std::error::Error::source(refusal)
            .unwrap()
            .downcast_ref::<novarocks_execution::runtime::task::ExecutionFailure>()
            .expect("the host retains its original execution carrier");
        let novarocks_execution::runtime::task::ExecutionFailureCause::Domain(source) =
            carrier.cause()
        else {
            panic!("the preparation refusal must retain its actual backend author: {carrier:?}");
        };
        let cause = source
            .downcast_ref::<BackendPreparationContractFailure>()
            .expect("the preparation author is retained across the Host boundary");
        assert_eq!(cause.reason as u16, reason as u16);
        assert!(cause.detail.as_str().contains(original_detail), "{cause}");
        // Safe wire detail remains the bounded neutral projection. The local
        // source above, not wire text, carries domain-specific diagnostics.
    }

    #[test]
    fn an_assignment_this_codec_did_not_produce_cannot_be_installed() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let descriptor = consistent_descriptor(identity(17, 1, 1), UniqueId::new(111, 112));

        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            TaskCreationInput::new(Body::values(1).frozen_bytes(), Box::new(ForeignAssignment)),
            None,
            move |result| {
                let rejection = result
                    .as_ref()
                    .expect_err("the original Receiver refuses this input");
                assert_eq!(rejection.category(), TaskFailureCategory::Internal);
                assert_backend_preparation_refusal(
                    rejection,
                    BackendPreparationReason::MissingAssignment,
                    "not a codec-produced assignment",
                );
            },
        );
        assert_nothing_prepared(&host, &facts);
    }

    #[test]
    fn an_unreadable_static_fragment_is_refused_before_anything_is_prepared() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let descriptor = consistent_descriptor(identity(18, 1, 1), UniqueId::new(121, 122));
        let assignment = Body::values(1).input(&descriptor).into_parts().1;

        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            TaskCreationInput::new(
                FrozenBytes::freeze(bytes::Bytes::from_static(&[0x0a, 0x80])),
                assignment,
            ),
            None,
            move |result| {
                let rejection = result
                    .as_ref()
                    .expect_err("the original Receiver refuses this input");
                let original_decoder = proto::FrozenFragment::decode(&[0x0a_u8, 0x80][..])
                    .expect_err("the exact original byte input is malformed protobuf");
                assert_protocol_refusal(
                    rejection,
                    TaskFailureCategory::Protocol,
                    3,
                    novarocks_rpc_codec::error::ProtocolErrorKind::InvalidValue,
                    FieldPath::root("frozen_fragment"),
                    &format!("invalid frozen fragment: {original_decoder}"),
                );
            },
        );
        assert_nothing_prepared(&host, &facts);
    }

    #[test]
    fn a_task_dop_outside_its_fragment_domain_is_refused_before_anything_is_prepared() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        // The descriptor is the only authority over the task's parallelism,
        // and the static fragment froze the domain it must lie in. Preparing
        // at four drivers a fragment frozen for one would run the task at a
        // parallelism its plan was never compiled for.
        let descriptor = descriptor_with(
            identity(19, 1, 1),
            UniqueId::new(141, 142),
            4,
            ExchangeTopology::default(),
        );

        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                let rejection = result
                    .as_ref()
                    .expect_err("the original Receiver refuses this input");
                use novarocks_execution_types::failure::{FailureClass, domain};
                let author = assert_host_refusal_source::<CompiledPackageError>(
                    rejection,
                    TaskFailureCategory::Internal,
                    expected_refusal_fact(FailureClass::Invariant, domain::LOCAL_COMPILER, 2),
                    &format!(
                        "task {} package could not be compiled: Invariant failure (reason 19:2)",
                        descriptor.identity()
                    ),
                );
                assert!(matches!(
                    author,
                    CompiledPackageError::Compile(
                        novarocks_local_compiler::FragmentCompileError::Invalid(
                            "DOP is outside physical domain"
                        )
                    )
                ));
            },
        );
        assert_nothing_prepared(&host, &facts);
    }

    #[test]
    fn a_values_task_cannot_declare_a_split_driven_scan_node() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let descriptor = TaskDescriptor::try_new(
            identity(47_001, 1, 1),
            UniqueId::new(47_001, 1),
            NonZeroUsize::new(1).unwrap(),
            vec![PlanNodeId::new(10).unwrap()],
            ExchangeTopology::default(),
        )
        .unwrap();
        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                let rejection = result
                    .as_ref()
                    .expect_err("the original Receiver refuses this input");
                assert_eq!(rejection.category(), TaskFailureCategory::Protocol);
                assert_backend_preparation_refusal(
                    rejection,
                    BackendPreparationReason::CompiledSplitCoverage,
                    &format!(
                        "names split-driven nodes {:?}, but its compiled scans are {{}}",
                        BTreeSet::from([FragmentNodeId::new(10)])
                    ),
                );
            },
        );
        assert_nothing_prepared(&host, &facts);
    }

    #[test]
    fn a_scan_range_for_a_node_the_static_plan_lacks_is_refused_before_receivers_register() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let descriptor = consistent_descriptor(identity(47, 1, 1), UniqueId::new(149, 150));
        let mut body = Body::values(1);
        body.assignment.initial_scan_ranges = vec![proto::TaskScanRanges {
            plan_node_id: 99,
            ranges: Vec::new(),
        }];

        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let rejection = result
                    .as_ref()
                    .expect_err("the original Receiver refuses this input");
                assert_eq!(rejection.category(), TaskFailureCategory::Protocol);
                assert_backend_preparation_refusal(
                    rejection,
                    BackendPreparationReason::UnknownCompiledRangeNode,
                    "assigns scan ranges to node 99, which is not a compiled scan",
                );
            },
        );
        assert_nothing_prepared(&host, &facts);
    }

    #[test]
    fn a_static_sink_that_disagrees_with_its_assigned_edge_is_refused_before_receivers_register() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let edge = ExchangeEdgeId::new(1).expect("nonzero edge");
        let descriptor = descriptor_with(
            identity(48, 1, 1),
            UniqueId::new(151, 152),
            1,
            outbound_topology(edge, identity(48, 2, 1)),
        );
        // The frozen edge is unpartitioned; the static sink hashes. Binding
        // the one to the other would send rows to destinations the coordinator
        // never planned for that partitioning.
        let body = Body::with_sink(
            1,
            stream_sink(DataStreamPartitionType::HashPartitioned),
            vec![edge.get()],
        );

        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let rejection = result
                    .as_ref()
                    .expect_err("the original Receiver refuses this input");
                assert_protocol_refusal(
                    rejection,
                    TaskFailureCategory::Protocol,
                    6,
                    novarocks_rpc_codec::error::ProtocolErrorKind::InconsistentFields,
                    FieldPath::root("fragment_package").field("sink"),
                    "static sink branch partitioning disagrees with its assigned edge",
                );
            },
        );
        assert_nothing_prepared(&host, &facts);
    }

    #[test]
    fn multicast_binds_equal_node_and_partition_to_exact_physical_edges() {
        let query = 49;
        let producer = identity(query, 1, 1);
        let edge = |id, stage, key| {
            let destination = identity(query, stage, 1);
            let node = FragmentNodeId::new(11);
            ExchangeEdge::try_new(
                ExchangeEdgeId::new(id).unwrap(),
                node,
                DataStreamPartitionType::Unpartitioned,
                vec![ExchangeDestination::new(
                    destination,
                    UniqueId::new(key, 1),
                    RuntimeEndpoint::new("127.0.0.1", 9060).unwrap(),
                    node,
                )],
                0,
                NonZeroU32::MIN,
            )
            .unwrap()
        };
        let topology =
            ExchangeTopology::try_new(vec![edge(3, 3, 79), edge(10, 2, 51)], vec![]).unwrap();
        let descriptor = descriptor_with(producer, UniqueId::new(query, 1), 1, topology);
        let body = Body::multicast();
        for swapped in [true, false] {
            let facts = Arc::new(StubParticipationFacts::default());
            let host = Arc::new(host(Arc::clone(&facts)));
            let mut body = body.clone();
            if swapped {
                body.assignment.sink_edge_ids.swap(0, 1);
            }
            inspect_rpc_receiver(
                &host,
                facts.clone(),
                descriptor.clone(),
                body.input(&descriptor),
                None,
                move |result| {
                    if swapped {
                        let refusal = result
                            .as_ref()
                            .expect_err("the original package order disambiguates the routes");
                        assert_protocol_refusal(
                            refusal,
                            TaskFailureCategory::Protocol,
                            6,
                            novarocks_rpc_codec::error::ProtocolErrorKind::InconsistentFields,
                            crate::task_instance::task_sink_edge_ids_path().index(0),
                            "assigned edge differs from the frozen multicast branch",
                        );
                    } else {
                        assert_eq!(
                            result
                                .as_ref()
                                .expect("correct edges install")
                                .facts()
                                .sink_kind(),
                            FragmentSinkKind::MultiCastDataStream
                        );
                    }
                },
            );
            if swapped {
                assert_nothing_prepared(&host, &facts);
            }
        }
    }

    #[test]
    fn a_fragment_may_use_a_lower_dop_than_its_participation() {
        let facts = Arc::new(StubParticipationFacts::default());
        facts.set_participation_dop(8);
        let host = Arc::new(host(Arc::clone(&facts)));
        let task = identity(46, 1, 1);
        let task_key = UniqueId::new(147, 148);
        let descriptor = consistent_descriptor(task, task_key);

        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            |result| {
                let prepared = result
                    .as_ref()
                    .expect("task-local DOP 1 is legal under participation DOP 8");
                assert_eq!(prepared.facts().sink_kind(), FragmentSinkKind::Result);
            },
        );
        assert_eq!(facts.compiled_filter_bindings.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_domain_update_for_a_task_that_was_never_installed_is_refused() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = host(Arc::clone(&facts));
        let descriptor = consistent_descriptor(identity(20, 1, 1), UniqueId::new(151, 152));

        // Applying a domain to an absent task would advance a token the owner
        // then believes the execution side honoured.
        let rejection = host
            .apply_task_domain(
                &descriptor,
                &TaskDomainUpdate::OpenExchangeEdges {
                    version: EdgeOpenVersion::FIRST,
                    edges: vec![ExchangeEdgeId::new(1).expect("nonzero edge")],
                },
                novarocks_execution_types::testkit::task_operation_id(),
            )
            .expect_err("no prepared fragment exists");
        assert_backend_preparation_refusal(
            &rejection,
            BackendPreparationReason::DomainWithoutPreparation,
            "has no prepared fragment",
        );
        assert_eq!(facts.dynamic_filters_delivered.load(Ordering::SeqCst), 0);
    }

    // ----------------------------------------------------- prepared lifecycle

    #[test]
    fn opaque_result_writer_failure_keeps_nominal_source_in_preparation_projection() {
        use novarocks_execution::runtime::task::io::{
            ResultPresentation, ResultWriteSpec, TaskIoError, TaskIoErrorKind, TaskIoOperation,
            TaskResultSession, TaskResultWriter,
        };
        use novarocks_execution::runtime::task::{
            LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
        };
        struct RefusingWriter {
            opens: AtomicUsize,
            message: &'static str,
        }
        impl TaskResultWriter for RefusingWriter {
            fn open(
                &self,
                _spec: ResultWriteSpec,
            ) -> Result<Arc<dyn TaskResultSession>, TaskIoError> {
                self.opens.fetch_add(1, Ordering::SeqCst);
                Err(TaskIoError::new(
                    TaskIoOperation::ResultOpen,
                    TaskIoErrorKind::Internal,
                    self.message,
                ))
            }
        }
        for (index, message) in [
            "Internal: same launch text",
            "Cancelled",
            "ResourceExhausted",
        ]
        .into_iter()
        .enumerate()
        {
            let task = identity(80_030 + index as i64, 1, 1);
            let writer = RefusingWriter {
                opens: AtomicUsize::new(0),
                message,
            };
            let source = match writer.open(
                ResultWriteSpec::new(
                    UniqueId::new(80_030 + index as i64, 1),
                    ResultPresentation::ArrowIpc,
                    None,
                    true,
                )
                .with_task_identity(task),
            ) {
                Err(original) => original,
                Ok(_) => panic!("the actual callback must refuse opening"),
            };
            let error = LocalTaskLaunchError::from_failure(
                LocalTaskLaunchStage::BuildPipelines,
                LocalTaskLaunchErrorKind::PipelineBuild,
                ExecutionFailure::from_domain(source),
            );
            let refusal = super::preparation_failure_to_host(task, &error);
            assert_eq!(writer.opens.load(Ordering::SeqCst), 1);
            assert_eq!(refusal.category(), TaskFailureCategory::Internal);
            let original = crate::worker_test_support::find_source::<TaskIoError>(&refusal)
                .expect("the actual writer refusal survives the projection");
            assert_eq!(original.kind(), TaskIoErrorKind::Internal);
            assert_eq!(
                original.to_string(),
                format!("{} {}: {message}", original.operation(), original.kind())
            );
            assert!(!refusal.detail().as_str().contains(message));
            assert!(refusal.detail().as_str().contains("Unexpected failure"));
        }
    }

    #[test]
    fn preparation_registration_rolls_back_when_a_prepared_receiver_is_removed() {
        let facts = Arc::new(StubParticipationFacts::default());
        let manager = facts.query_manager.clone();
        let host = Arc::new(host(facts.clone()));
        let descriptor = consistent_descriptor(identity(521, 1, 1), UniqueId::new(521, 522));
        let prepared_manager = manager.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                result
                    .as_ref()
                    .expect("actual preparation registers its original fragment");
                let prepared = prepared_manager.rpc_execution_resource_snapshot();
                assert_eq!(prepared.active_contexts, 1);
                assert_eq!(prepared.active_fragments, 1);
            },
        );
        let removed = manager.rpc_execution_resource_snapshot();
        assert_eq!(removed.active_contexts, 0);
        assert_eq!(removed.active_fragments, 0);
    }

    #[test]
    fn a_prepared_task_opens_only_the_edges_its_descriptor_froze() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let producer = identity(21, 1, 1);
        let consumer = identity(21, 2, 1);
        let task_key = UniqueId::new(161, 162);
        let edge = ExchangeEdgeId::new(1).expect("nonzero edge");
        let descriptor = descriptor_with(producer, task_key, 1, outbound_topology(edge, consumer));
        let body = Body::with_sink(
            1,
            stream_sink(DataStreamPartitionType::Unpartitioned),
            vec![edge.get()],
        );

        let prepared_host = host.clone();
        let prepared_descriptor = descriptor.clone();
        let prepared_facts = facts.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let host = &prepared_host;
                let descriptor = &prepared_descriptor;
                let facts = &prepared_facts;
                let prepared = result
                    .as_ref()
                    .expect("the actual consistent Receiver prepares");
                assert_eq!(
                    prepared.facts().sink_kind(),
                    FragmentSinkKind::DataStream,
                    "the prepared facts report the validated static sink"
                );
                assert_eq!(facts.compiled_filter_bindings.lock().unwrap().len(), 1);

                // An edge the descriptor never froze has no gate, so granting it would
                // be inventing a destination.
                let unknown = host
                    .apply_task_domain(
                        descriptor,
                        &TaskDomainUpdate::OpenExchangeEdges {
                            version: EdgeOpenVersion::FIRST,
                            edges: vec![ExchangeEdgeId::new(9).expect("nonzero edge")],
                        },
                        novarocks_execution_types::testkit::task_operation_id(),
                    )
                    .expect_err("an unfrozen edge cannot be opened");
                use novarocks_execution_types::{
                    DomainConflict,
                    failure::{FailureClass, domain},
                };
                let conflict = assert_host_refusal_source::<DomainConflict>(
                    &unknown,
                    TaskFailureCategory::Protocol,
                    expected_refusal_fact(FailureClass::Invariant, domain::PROTOCOL, 1013),
                    "Invariant failure (reason 15:1013)",
                );
                assert_eq!(conflict, &DomainConflict::UnknownMember);
                assert_eq!(
                    conflict.to_string(),
                    "domain member is not part of the frozen descriptor"
                );

                host.apply_task_domain(
                    descriptor,
                    &TaskDomainUpdate::OpenExchangeEdges {
                        version: EdgeOpenVersion::FIRST,
                        edges: vec![edge],
                    },
                    novarocks_execution_types::testkit::task_operation_id(),
                )
                .expect("a frozen edge opens at version one");
            },
        );
        assert!(host.task_runtime(producer).is_none());
        host.remove_receiver(&descriptor);
        host.remove_receiver(&descriptor);
        host.root_producer_pool.shutdown().unwrap();
    }

    #[test]
    fn a_prepared_task_closes_only_its_exact_frozen_destination() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let producer = identity(121, 1, 1);
        let consumer = identity(121, 2, 1);
        let edge = ExchangeEdgeId::new(1).expect("edge");
        let descriptor = descriptor_with(
            producer,
            UniqueId::new(261, 263),
            1,
            outbound_topology(edge, consumer),
        );
        let body = Body::with_sink(
            1,
            stream_sink(DataStreamPartitionType::Unpartitioned),
            vec![edge.get()],
        );
        let prepared_host = host.clone();
        let prepared_descriptor = descriptor.clone();
        let prepared_facts = facts.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let host = &prepared_host;
                let descriptor = &prepared_descriptor;
                let _facts = &prepared_facts;
                let _prepared = result
                    .as_ref()
                    .expect("the actual consistent Receiver prepares");
                let replacement_process = TaskIdentity::new(
                    consumer.query_execution_id(),
                    consumer.stage_id(),
                    consumer.task_id(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                );
                let close = |destination| TaskDomainUpdate::CloseExchangeDestination {
                    version: DomainVersion::FIRST,
                    edge,
                    destination,
                };
                assert!(
                    host.apply_task_domain(
                        descriptor,
                        &close(replacement_process),
                        novarocks_execution_types::testkit::task_operation_id()
                    )
                    .is_err()
                );
                let gate = host
                    .task_runtime(producer)
                    .expect("runtime")
                    .edges
                    .gate_for_destination(ExchangeDestinationKey::new(UniqueId::new(900, 901), 11))
                    .expect("gate")
                    .clone();
                assert!(!gate.is_normally_canceled());

                host.apply_task_domain(
                    descriptor,
                    &close(consumer),
                    novarocks_execution_types::testkit::task_operation_id(),
                )
                .expect("exact destination closes");
                assert!(gate.is_normally_canceled());
                host.apply_task_domain(
                    descriptor,
                    &close(consumer),
                    novarocks_execution_types::testkit::task_operation_id(),
                )
                .expect("repeat close is harmless");
                host.apply_task_domain(
                    descriptor,
                    &TaskDomainUpdate::OpenExchangeEdges {
                        version: EdgeOpenVersion::FIRST,
                        edges: vec![edge],
                    },
                    novarocks_execution_types::testkit::task_operation_id(),
                )
                .expect("edge grant after close is recorded");
                assert!(
                    gate.is_normally_canceled(),
                    "opening the edge cannot revive a closed destination"
                );
            },
        );
        assert!(host.task_runtime(producer).is_none());
        host.remove_receiver(&descriptor);
        host.remove_receiver(&descriptor);
        host.root_producer_pool.shutdown().unwrap();
    }

    #[test]
    fn a_task_dynamic_filter_is_handed_to_the_participation_participant() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let task = identity(22, 1, 1);
        let task_key = UniqueId::new(171, 172);
        let descriptor = consistent_descriptor(task, task_key);
        let prepared_host = host.clone();
        let prepared_descriptor = descriptor.clone();
        let prepared_facts = facts.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                result.as_ref().expect("the actual Receiver prepares");
                let host = &prepared_host;
                let descriptor = &prepared_descriptor;
                let facts = &prepared_facts;

                // The filter participant belongs to the participation, not to this
                // task: delivering it here would create a second owner of the same
                // installed contract.
                host.apply_task_domain(
                    descriptor,
                    &TaskDomainUpdate::TaskDynamicFilter {
                        version: DomainVersion::new(1).expect("nonzero"),
                        payload: Arc::new(novarocks_rpc_codec::domain::WireContent::new(
                            b"filter",
                            novarocks_proto::filter::RuntimeFilterEnvelope::default(),
                        )),
                    },
                    novarocks_execution_types::testkit::task_operation_id(),
                )
                .expect("the participation host accepts it");
                assert_eq!(facts.dynamic_filters_delivered.load(Ordering::SeqCst), 1);
            },
        );
        assert!(host.task_runtime(task).is_none());
    }

    // ------------------------------------------------------- split delivery

    fn split_intent(
        node: PlanNodeId,
        payload_node: i32,
        splits: Vec<connector_dto::ScheduledSplit>,
        offer: SplitOffer,
    ) -> TaskDomainUpdate {
        let no_more = offer.no_more_splits();
        let assignment = connector_dto::SplitAssignment {
            plan_node_id: payload_node,
            splits,
            no_more_splits: no_more,
        };
        let payload: Arc<dyn CodecOwnedContent> = Arc::new(
            novarocks_rpc_codec::domain::WireContent::new(b"split", assignment),
        );
        TaskDomainUpdate::SplitAssignment(
            novarocks_execution_types::task_execution::operation::SplitAssignmentIntent::new(
                node, offer, payload,
            ),
        )
    }

    #[test]
    fn a_split_payload_of_another_domain_is_refused_rather_than_reinterpreted() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let task = identity(27, 1, 1);
        let descriptor = consistent_descriptor(task, UniqueId::new(221, 222));
        let prepared_host = host.clone();
        let prepared_descriptor = descriptor.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                result.as_ref().expect("the actual Receiver prepares");
                let host = &prepared_host;
                let descriptor = &prepared_descriptor;

                // A well-formed handle of a *different* domain must not be read as a
                // split batch: the queue would then accept sequence numbers that no
                // scheduler ever issued.
                let update = TaskDomainUpdate::SplitAssignment(
            novarocks_execution_types::task_execution::operation::SplitAssignmentIntent::new(
                PlanNodeId::new(10).expect("nonnegative node"),
                SplitOffer::Seal,
                Arc::new(novarocks_rpc_codec::domain::WireContent::new(
                    b"filter",
                    novarocks_proto::filter::RuntimeFilterEnvelope::default(),
                )),
            ),
        );
                let rejection = host
                    .apply_task_domain(
                        descriptor,
                        &update,
                        novarocks_execution_types::testkit::task_operation_id(),
                    )
                    .expect_err("a filter envelope is not a split batch");
                assert_backend_preparation_refusal(
                    &rejection,
                    BackendPreparationReason::WrongSplitCarrier,
                    "not a split assignment",
                );
            },
        );
        assert!(
            host.task_runtime(task).is_none(),
            "original Node cleanup retires the prepared receiver"
        );
    }

    #[test]
    fn a_split_intent_whose_payload_names_another_plan_node_is_refused() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let task = identity(28, 1, 1);
        let descriptor = consistent_descriptor(task, UniqueId::new(231, 232));
        let prepared_host = host.clone();
        let prepared_descriptor = descriptor.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                result.as_ref().expect("the actual Receiver prepares");
                let host = &prepared_host;
                let descriptor = &prepared_descriptor;

                // The intent's node is what the domain classifier advanced a
                // watermark for. Delivering the payload to the node the payload names
                // instead would move a different node's queue than the one the
                // receipt reports.
                let rejection = host
                    .apply_task_domain(
                        descriptor,
                        &split_intent(
                            PlanNodeId::new(10).expect("nonnegative node"),
                            11,
                            Vec::new(),
                            SplitOffer::Seal,
                        ),
                        novarocks_execution_types::testkit::task_operation_id(),
                    )
                    .expect_err("two plan nodes is not one assignment");
                assert_backend_preparation_refusal(
                    &rejection,
                    BackendPreparationReason::SplitIntentNodeMismatch,
                    "but its payload names",
                );
            },
        );
        assert!(
            host.task_runtime(task).is_none(),
            "original Node cleanup retires the prepared receiver"
        );
    }

    #[test]
    fn a_standalone_terminal_marker_seals_a_node_that_never_bound_a_reader() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let task = identity(29, 1, 1);
        let descriptor = consistent_descriptor(task, UniqueId::new(241, 242));
        let prepared_host = host.clone();
        let prepared_descriptor = descriptor.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                result.as_ref().expect("the actual Receiver prepares");
                let host = &prepared_host;
                let descriptor = &prepared_descriptor;

                // An assignment with no splits carries only the terminal marker. It
                // must not demand a typed read execution: a node that was pruned to
                // zero splits still has to be sealed, or its scan waits forever.
                host.apply_task_domain(
                    descriptor,
                    &split_intent(
                        PlanNodeId::new(10).expect("nonnegative node"),
                        10,
                        Vec::new(),
                        SplitOffer::Seal,
                    ),
                    novarocks_execution_types::testkit::task_operation_id(),
                )
                .expect("a terminal marker needs no provider payload");
            },
        );
        assert!(
            host.task_runtime(task).is_none(),
            "original Node cleanup retires the prepared receiver"
        );
    }

    #[test]
    fn splits_for_a_plan_node_with_no_typed_read_execution_are_refused() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(Arc::clone(&facts)));
        let task = identity(30, 1, 1);
        let descriptor = consistent_descriptor(task, UniqueId::new(251, 252));
        let prepared_host = host.clone();
        let prepared_descriptor = descriptor.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            Body::values(1).input(&descriptor),
            None,
            move |result| {
                result.as_ref().expect("the actual Receiver prepares");
                let host = &prepared_host;
                let descriptor = &prepared_descriptor;

                // This fragment's only node is a VALUES node, so nothing registered a
                // connector read. Enqueuing the split anyway would fill a queue that
                // no scan operator will ever drain.
                let rejection = host
            .apply_task_domain(
                descriptor,
                &split_intent(
                    PlanNodeId::new(10).expect("nonnegative node"),
                    10,
                    vec![novarocks_native_adapter::typed_connector_test_support::test_support::split_proto(
                        10, 1,
                    )],
                    SplitOffer::batch(SplitSequence::FIRST, SplitSequence::FIRST, false)
                        .expect("one split"),
                ),
                novarocks_execution_types::testkit::task_operation_id(),
            )
            .expect_err("no typed connector read execution exists");
                assert_backend_preparation_refusal(
                    &rejection,
                    BackendPreparationReason::UnknownSplitRead,
                    "no typed connector read execution",
                );
            },
        );
        assert!(
            host.task_runtime(task).is_none(),
            "original Node cleanup retires the prepared receiver"
        );
    }

    // ------------------------------------------------------ end-to-end submit

    /// Waits for a task to reach a terminal status, or gives up.
    ///
    /// Completion is published by the process owner asynchronously. The bound
    /// only exists so a hang fails the test instead of blocking the suite.

    #[test]
    fn submitting_a_task_offers_it_as_the_participation_dynamic_filter_carrier() {
        let fixture = OwnerFixture::new(26);
        let task = fixture.identity(1);
        let descriptor = consistent_descriptor(task, UniqueId::new(213, 214));
        let reply = fixture.create(&descriptor, &Body::values(1));
        assert_eq!(reply.outcome(), OperationOutcome::Accepted);
        wait_bounded_root_finished(&fixture, task);
        assert_eq!(
            *fixture.facts.feedback_carriers.lock().unwrap(),
            vec![task],
            "actual Submission must offer its original weak RF writer"
        );
        fixture.abort();
    }

    #[test]
    fn typed_input_construction_failures_preserve_their_category() {
        use novarocks_execution::exec::pipeline::operator::input_construction::ConstructionFailure;
        use novarocks_execution::runtime::task::ExecutionFailure;
        use novarocks_scalar_types::CompileControlError;
        for (failure, expected) in [
            (
                ConstructionFailure::MissingOwner,
                TaskFailureCategory::Internal,
            ),
            (
                ConstructionFailure::InvalidSource("ResourceExhausted".into()),
                TaskFailureCategory::Internal,
            ),
            (
                ConstructionFailure::Control(CompileControlError::ResourceExhausted),
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                ConstructionFailure::Control(CompileControlError::Cancelled),
                TaskFailureCategory::Execution,
            ),
            (
                ConstructionFailure::Control(CompileControlError::DeadlineExceeded),
                TaskFailureCategory::Execution,
            ),
        ] {
            let original = ExecutionFailure::from(failure);
            assert_eq!(super::failure_category(original.cause()), expected,);
        }
        let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Cancelled);
        let forwarded =
            ExecutionFailure::from(ConstructionFailure::Caller(Box::new(original.clone())));
        assert_eq!(forwarded, original);
        assert_eq!(
            super::failure_category(forwarded.cause()),
            TaskFailureCategory::Execution,
        );
    }

    fn execution_failure_wire_value(
        task: TaskIdentity,
        origin: &ExecutionFailure,
    ) -> novarocks_execution_types::TaskStatus {
        use novarocks_execution_types::failure::FailureProjection;
        use novarocks_execution_types::{TaskFailure, TaskStatus, TaskStatusVersion};
        let fact = origin.failure_fact();
        TaskStatus::try_new_with_installed(
            task,
            TaskStatusVersion::FIRST,
            TaskState::Failed,
            Some(TerminationDetail::Failed(TaskFailure::new(
                fact,
                origin.safe_detail_for_fact(fact),
            ))),
            TaskOutputFacts::default(),
            true,
        )
        .expect("legal neutral codec fixture")
    }

    #[test]
    fn value_representation_keeps_complete_fact_original_source_site_and_rpc_status_wire() {
        use novarocks_execution::runtime::task::{
            LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage, PipelineOperation,
        };
        use novarocks_execution_types::failure::{
            FailureClass, FailureEvidence, FailureProjection, RepresentationBoundary,
        };
        use novarocks_functions::array_projection::ArrayProjectionFailure;
        use novarocks_value_arrays::{ByteLayout, ValueError};
        for (index, boundary) in [
            RepresentationBoundary::MinimumUnit,
            RepresentationBoundary::SingleOutput,
        ]
        .into_iter()
        .enumerate()
        {
            let representation = ByteLayout::Utf8.representation(
                boundary,
                Some(i32::MAX as u64 + 1),
                Some(i32::MAX as u64),
                Some(index as u64),
            );
            let source = ValueError::Representation(representation);
            let expected = source.failure_fact();
            let kernel =
                novarocks_functions::KernelFailure::from(ArrayProjectionFailure::Value(source));
            let failure = ExecutionFailure::from(kernel).at_operator(7, PipelineOperation::Push);
            let source_pointer = crate::worker_test_support::find_source::<ValueError>(&failure)
                .unwrap() as *const _;
            assert_eq!(failure.failure_fact(), expected);
            assert_eq!(expected.class(), FailureClass::Representation);
            assert_eq!(expected.evidence(), FailureEvidence::Originating);
            assert_eq!(
                super::failure_category(&failure),
                TaskFailureCategory::Execution
            );
            let forwarded = ExecutionFailure::from(
                novarocks_execution::exec::pipeline::operator::ConstructionFailure::Caller(
                    Box::new(failure.clone()),
                ),
            );
            assert!(std::ptr::eq(forwarded.cause(), failure.cause()));
            assert_eq!(forwarded.site(), failure.site());
            let launch = LocalTaskLaunchError::from_failure(
                LocalTaskLaunchStage::BuildPipelines,
                LocalTaskLaunchErrorKind::PipelineBuild,
                failure.clone(),
            );
            let task = identity(80_030 + index as i64, 1, 1);
            let host = super::preparation_failure_to_host(task, &launch);
            assert_eq!(host.failure_fact(), expected);
            assert_eq!(
                crate::worker_test_support::find_source::<ValueError>(&host).unwrap() as *const _,
                source_pointer
            );
            // Source forwarding and wire projection are pure RPC concerns;
            // peer refinement belongs to the original ParticipationCore tests.
            let origin = &forwarded;
            assert_eq!(origin.failure_fact(), expected);
            assert_eq!(origin.site(), failure.site());
            assert_eq!(origin.site().unwrap().operator_ordinal, 7);
            assert_eq!(origin.site().unwrap().operation, PipelineOperation::Push);
            assert_eq!(
                crate::worker_test_support::find_source::<ValueError>(origin).unwrap() as *const _,
                source_pointer
            );
            let status = execution_failure_wire_value(task, origin);
            let wire = novarocks_rpc_codec::status::encode_task_status(&status);
            let decoded = novarocks_rpc_codec::status::decode_task_status(
                &wire,
                FieldPath::root("value_status"),
            )
            .unwrap();
            let Some(TerminationDetail::Failed(wire_failure)) = decoded.termination() else {
                panic!("backend status lost value failure")
            };
            assert_eq!(wire_failure.fact(), expected);
            assert_eq!(wire_failure.fact().representation(), Some(representation));
            assert_eq!(wire_failure.category(), TaskFailureCategory::Execution);
            assert!(wire_failure.detail().as_str().contains("operator 7"));
        }
    }

    #[test]
    fn typed_failure_preparation_preserves_kernel_category_without_stage_or_text_guessing() {
        use novarocks_execution::runtime::task::{
            LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
        };
        use novarocks_functions::{KernelDiagnostic, KernelFailure};
        let diagnostic = || KernelDiagnostic::new("ResourceExhausted: identical diagnostic text");
        for (cause, expected) in [
            (
                KernelFailure::ResourceExhausted,
                TaskFailureCategory::ResourceExhausted,
            ),
            (
                KernelFailure::InvalidProgram(diagnostic()),
                TaskFailureCategory::Internal,
            ),
            (
                KernelFailure::Internal(diagnostic()),
                TaskFailureCategory::Internal,
            ),
            (KernelFailure::InstanceFailed, TaskFailureCategory::Internal),
            (KernelFailure::Cancelled, TaskFailureCategory::Execution),
            (
                KernelFailure::DeadlineExceeded,
                TaskFailureCategory::Execution,
            ),
            (
                KernelFailure::Operational(diagnostic()),
                TaskFailureCategory::Internal,
            ),
        ] {
            for (stage, kind) in [
                (
                    LocalTaskLaunchStage::BuildPipelines,
                    LocalTaskLaunchErrorKind::PipelineBuild,
                ),
                (
                    LocalTaskLaunchStage::BuildRuntimeState,
                    LocalTaskLaunchErrorKind::ResourceUnavailable,
                ),
            ] {
                let error = LocalTaskLaunchError::from_failure(stage, kind, cause.clone().into())
                    .with_cleanup_diagnostics(vec![
                        KernelFailure::Internal(KernelDiagnostic::new(
                            "ResourceExhausted: cleanup failed",
                        ))
                        .into(),
                    ]);
                let task = identity(80_024, 1, 1);
                let refusal = super::preparation_failure_to_host(task, &error);
                assert_eq!(refusal.category(), expected);
                assert!(refusal.detail().as_str().contains(&task.to_string()));
                assert!(refusal.detail().as_str().contains(&stage.to_string()));
                assert!(refusal.detail().as_str().contains(&kind.to_string()));
                assert!(
                    refusal
                        .detail()
                        .as_str()
                        .contains(&format!("reason {}", error.cause().failure_fact().reason()))
                );
                assert!(
                    !refusal
                        .detail()
                        .as_str()
                        .contains("ResourceExhausted: cleanup failed")
                );
                assert!(refusal.detail().as_str().len() <= 512);
                // Follow the actual public Error chain rather than accepting
                // a formatted copy as evidence that the source survived.
                use novarocks_execution_types::failure::FailureProjection;
                use std::error::Error;
                let outer = refusal
                    .source()
                    .unwrap()
                    .downcast_ref::<super::ExecutionFailure>()
                    .unwrap();
                assert_eq!(outer.failure_fact(), error.failure_fact());
                let mut source = refusal.source();
                let mut saw_launch = false;
                let mut saw_original = false;
                while let Some(current) = source {
                    if let Some(carried) = current.downcast_ref::<LocalTaskLaunchError>() {
                        saw_launch = true;
                        assert_eq!((carried.stage(), carried.kind()), (stage, kind));
                        assert!(std::ptr::eq(carried.cause().cause(), error.cause().cause()));
                        assert_eq!(
                            carried.cleanup_diagnostics().len(),
                            error.cleanup_diagnostics().len()
                        );
                        for (held, original) in carried
                            .cleanup_diagnostics()
                            .iter()
                            .zip(error.cleanup_diagnostics())
                        {
                            assert!(std::ptr::eq(held.cause(), original.cause()));
                        }
                    }
                    if let Some(carried) = current.downcast_ref::<super::ExecutionFailure>() {
                        saw_original |= std::ptr::eq(carried.cause(), error.cause().cause());
                    }
                    source = current.source();
                }
                assert!(saw_launch && saw_original);
                assert_eq!(
                    error.cause().cause(),
                    &super::ExecutionFailureCause::Kernel(cause.clone())
                );
            }
        }
        // An opaque operational diagnostic has no external-dependency or
        // capacity fact. Its author projects Unexpected, independent of text,
        // launch stage and secondary cleanup.
        for text in [
            "Internal: identical diagnostic text",
            "Cancelled",
            "required expression row failed",
        ] {
            let error = LocalTaskLaunchError::from_failure(
                LocalTaskLaunchStage::BuildPipelines,
                LocalTaskLaunchErrorKind::PipelineBuild,
                unexpected_fixture_failure(text),
            );
            assert_eq!(
                super::preparation_failure_to_host(identity(80_025, 1, 1), &error).category(),
                TaskFailureCategory::Internal,
            );
        }
    }

    #[test]
    fn preparation_keeps_the_original_local_memory_detail_in_the_task_source() {
        use novarocks_execution::runtime::task::{
            LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
        };
        use novarocks_execution_types::failure::FailureProjection;
        use novarocks_execution_types::local_memory::{
            LocalMemoryConsumers, LocalMemoryLimitFacts,
        };
        use novarocks_memory::{
            AttemptMemoryLimit, ExceededMemoryLimit, ExternalRef, LocalMemoryManager,
            MemoryConsumer,
        };

        let manager = LocalMemoryManager::for_worker(4096, 100, 100).unwrap();
        let query = manager.open_query(ExternalRef::new(2, 3), None).unwrap();
        let memory = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let mut _credit = memory.growth();
        _credit.set_bytes(90).unwrap();
        let original = ExecutionFailure::task_memory_limit(
            &memory,
            ExceededMemoryLimit {
                limit_bytes: 100,
                allocated_bytes: 90,
                delta_bytes: 20,
            },
        );
        let launch = LocalTaskLaunchError::from_failure(
            LocalTaskLaunchStage::BuildPipelines,
            LocalTaskLaunchErrorKind::PipelineBuild,
            original.clone(),
        );
        let refusal = super::preparation_failure_to_host(identity(80_027, 1, 1), &launch);
        assert_eq!(refusal.detail(), &original.safe_detail());
        let published = refusal.into_failure();
        assert_eq!(published.failure_fact(), original.failure_fact());
        let detail = published.safe_detail();
        assert_eq!(detail, original.safe_detail());
        assert_eq!(
            LocalMemoryLimitFacts::from_failure(published.failure_fact(), detail.as_str()),
            Some(LocalMemoryLimitFacts {
                limit_bytes: 100,
                allocated_bytes: 90,
                delta_bytes: 20
            })
        );
        assert_eq!(
            LocalMemoryConsumers::decode(detail.as_str()).unwrap()[0].bytes,
            90
        );
        let carried = crate::worker_test_support::find_source::<LocalTaskLaunchError>(&published)
            .expect("the native preparation source retains its original launch error");
        assert!(std::ptr::eq(carried.cause().cause(), original.cause()));
    }

    #[test]
    fn typed_failure_preparation_preserves_required_row_address_in_final_detail() {
        use novarocks_execution::runtime::task::{
            LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
        };
        use novarocks_expression::RequiredExpressionRowError;
        use novarocks_expression_types::RootOrdinal;
        use novarocks_functions::{RowDataError, Selection};
        let required = RequiredExpressionRowError::try_new(
            RootOrdinal::new(0),
            Selection::try_sparse(101, &[0, 50, 100]).unwrap(),
            RowDataError::new(1, "required root cannot publish a placeholder NULL"),
        )
        .unwrap();
        assert_eq!(required.root(), RootOrdinal::new(0));
        let error = LocalTaskLaunchError::from_failure(
            LocalTaskLaunchStage::BuildPipelines,
            LocalTaskLaunchErrorKind::PipelineBuild,
            required.clone().into(),
        );
        let refusal = super::preparation_failure_to_host(identity(80_026, 1, 1), &error);
        assert_eq!(refusal.category(), TaskFailureCategory::Execution);
        assert_eq!(
            error.cause().cause(),
            &super::ExecutionFailureCause::RequiredRow(required)
        );
        assert!(refusal.detail().as_str().contains("selected ordinal 1"));
        assert!(refusal.detail().as_str().contains("batch row 50"));
    }

    fn assert_original_fragment_source(
        origin: &ExecutionFailure,
        original: &LocalTaskExecutionError,
    ) {
        let actual = crate::worker_test_support::find_source::<LocalTaskExecutionError>(origin)
            .expect("actual ExecutionFailure remains in the source chain");
        assert_eq!(actual.kind(), original.kind());
        assert!(std::ptr::eq(
            actual.cause().cause(),
            original.cause().cause()
        ));
    }

    /// Component-only nominal RF classification through the original reporter.
    /// Misleading message words must not become a Kernel resource category.
    #[test]
    fn typed_failure_runtime_filter_reports_the_original_nominal_payload() {
        use novarocks_execution::runtime::task::{ExecutionFailure, ExecutionFailureCause};
        use novarocks_execution::runtime_filter::contribution::{
            ContributionCodecError, OrderedTupleError,
        };
        use novarocks_execution::runtime_filter::{
            AggregateTopNBoundaryError, RuntimeFilterContractViolation,
            RuntimeFilterContractViolationKind, RuntimeFilterFailure,
        };
        use novarocks_execution_types::task_execution::status::{
            TaskFailurePhase, TerminationDetail,
        };
        let cases = [
            (
                RuntimeFilterFailure::Contract(RuntimeFilterContractViolation::new(
                    RuntimeFilterContractViolationKind::ContractMismatch,
                    "ResourceExhausted: kernel evaluation was cancelled",
                )),
                TaskFailureCategory::Internal,
            ),
            (
                RuntimeFilterFailure::Boundary(AggregateTopNBoundaryError::BoundLoosened),
                TaskFailureCategory::Internal,
            ),
            (
                RuntimeFilterFailure::Tuple(OrderedTupleError::TypeMismatch),
                TaskFailureCategory::Internal,
            ),
            (
                RuntimeFilterFailure::Codec(ContributionCodecError::ResourceLimit),
                TaskFailureCategory::ResourceExhausted,
            ),
        ];
        for (index, (original, expected)) in cases.into_iter().enumerate() {
            let failure: ExecutionFailure = original.clone().into();
            assert_eq!(
                failure.cause(),
                &ExecutionFailureCause::RuntimeFilter(original.clone())
            );
            assert_eq!(super::failure_category(failure.cause()), expected);
            let error = LocalTaskExecutionError::from_failure(
                LocalTaskExecutionErrorKind::Pipeline,
                failure,
            );
            let origin = ExecutionFailure::from_domain(error.clone());
            let status =
                execution_failure_wire_value(identity(80_060 + index as i64, 1, 1), &origin);
            let Some(TerminationDetail::Failed(failure)) = status.termination() else {
                panic!("original nominal failure must be terminal")
            };
            assert_eq!(failure.category(), expected);
            assert_eq!(failure.phase(), TaskFailurePhase::Execution);
            use novarocks_execution_types::failure::FailureProjection;
            assert_original_fragment_source(&origin, &error);
            assert_eq!(origin.failure_fact(), error.failure_fact());
            assert!(
                failure
                    .detail()
                    .as_str()
                    .contains(&format!("reason {}", error.failure_fact().reason()))
            );
            assert!(
                !failure
                    .detail()
                    .as_str()
                    .contains("ResourceExhausted: kernel evaluation was cancelled")
            );
        }
    }

    #[test]
    fn typed_failure_pipeline_text_does_not_claim_kernel_resource_category() {
        let error = LocalTaskExecutionError::from_failure(
            LocalTaskExecutionErrorKind::Pipeline,
            unexpected_fixture_failure(
                "kernel evaluation resources were exhausted: ResourceExhausted",
            ),
        );
        assert_eq!(
            super::failure_category(&error),
            TaskFailureCategory::Internal
        );
        let origin = ExecutionFailure::from_domain(error);
        let status = execution_failure_wire_value(identity(80_020, 1, 1), &origin);
        let Some(TerminationDetail::Failed(failure)) = status.termination() else {
            panic!("expected the explicit failure carrier")
        };
        assert_eq!(failure.category(), TaskFailureCategory::Internal);
    }

    #[test]
    fn typed_failure_required_root_reports_original_selected_and_batch_row() {
        use novarocks_execution_types::task_execution::status::{
            TaskFailurePhase, TerminationDetail,
        };
        use novarocks_expression::RequiredExpressionRowError;
        use novarocks_expression_types::RootOrdinal;
        use novarocks_functions::{RowDataError, Selection};
        let selection = Selection::try_sparse(101, &[0, 50, 100]).unwrap();
        let original = RowDataError::new(1, "required root cannot publish a placeholder NULL");
        let required =
            RequiredExpressionRowError::try_new(RootOrdinal::new(0), selection, original).unwrap();
        assert_eq!(required.root(), RootOrdinal::new(0));
        let error = LocalTaskExecutionError::from_failure(
            LocalTaskExecutionErrorKind::Pipeline,
            required.into(),
        );
        let origin = ExecutionFailure::from_domain(error.clone());
        let status = execution_failure_wire_value(identity(80_021, 1, 1), &origin);
        let Some(TerminationDetail::Failed(failure)) = status.termination() else {
            panic!("required row is an execution failure");
        };
        assert_eq!(failure.category(), TaskFailureCategory::Execution);
        assert_eq!(failure.phase(), TaskFailurePhase::Execution);
        assert!(
            failure
                .detail()
                .as_str()
                .contains("batch row 50 (selected ordinal 1)")
        );
        assert!(
            !failure
                .detail()
                .as_str()
                .contains("required root cannot publish a placeholder NULL")
        );
        assert_original_fragment_source(&origin, &error);
        use novarocks_execution_types::failure::{FailureProjection, FailureRowPosition};
        let origin = &origin;
        assert_eq!(
            origin.failure_fact().row_position(),
            Some(FailureRowPosition {
                selected_ordinal: 1,
                batch_row: 50
            })
        );
        use std::error::Error;
        let mut source = origin.source();
        let mut saw_row = false;
        while let Some(current) = source {
            if let Some(row) = current.downcast_ref::<RequiredExpressionRowError>() {
                saw_row = true;
                assert_eq!(row.batch_row(), 50);
                assert_eq!(row.error().selected_ordinal(), 1);
                assert_eq!(
                    row.error().message(),
                    "required root cannot publish a placeholder NULL"
                );
            }
            source = current.source();
        }
        assert!(saw_row);
    }

    #[test]
    fn receiver_construction_abort_remains_a_stop_observation() {
        use novarocks_execution_types::failure::{FailureEvidence, FailureProjection};
        let observed =
            ExecutionFailure::from_domain(ReceiverConstructionAborted(AbortCause::PeerTaskFailed));
        assert_eq!(
            observed.failure_fact().evidence(),
            FailureEvidence::StopObservation
        );
    }

    /// Only observes the original port's lifecycle; every registration and
    /// delivery still reaches the real execution-runtime registry.
    struct RetirementPort {
        inner: Arc<dyn novarocks_execution::runtime::task::io::ExchangeReceiverPort>,
        removed: AtomicUsize,
        cancelled: AtomicUsize,
        expected_schema: Mutex<Option<novarocks_execution::exec::chunk::ChunkSchemaRef>>,
        task_scope: Option<Mutex<Option<novarocks_memory::MemoryTrackingContext>>>,
    }

    impl novarocks_execution::runtime::task::io::ExchangeReceiverPort for RetirementPort {
        fn register_with_close_observer(
            &self,
            registration: novarocks_execution::runtime::task::io::ExchangeReceiverRegistration,
        ) -> Result<
            novarocks_execution::runtime::exchange::ExchangeReceiverCloseObserver,
            novarocks_execution::runtime::exchange::ExchangeFailure,
        > {
            let schema = registration.expected_chunk_schema.clone();
            let original = self.inner.register_with_close_observer(registration)?;
            *self.expected_schema.lock().unwrap() = Some(schema);
            Ok(original)
        }
        fn close_observer(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
        ) -> Result<
            novarocks_execution::runtime::exchange::ExchangeReceiverCloseObserver,
            novarocks_execution::runtime::exchange::ExchangeFailure,
        > {
            self.inner.close_observer(key)
        }

        fn register(
            &self,
            registration: novarocks_execution::runtime::task::io::ExchangeReceiverRegistration,
        ) -> Result<(), novarocks_execution::runtime::exchange::ExchangeFailure> {
            let schema = registration.expected_chunk_schema.clone();
            self.inner.register(registration)?;
            *self.expected_schema.lock().unwrap() = Some(schema);
            Ok(())
        }
        fn bind_unit_receiver(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
            streams: Vec<novarocks_execution_types::ExchangeStreamIdentity>,
            control: Arc<novarocks_execution::runtime::runtime_state::RuntimeErrorState>,
            max_bytes: u64,
            observation: Option<novarocks_memory::lane::LaneShards>,
        ) -> Result<(), novarocks_execution::runtime::exchange::ExchangeFailure> {
            self.inner
                .bind_unit_receiver(key, streams, control, max_bytes, observation)
        }
        fn bind_unit_receiver_with_memory(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
            streams: Vec<novarocks_execution_types::ExchangeStreamIdentity>,
            control: Arc<novarocks_execution::runtime::runtime_state::RuntimeErrorState>,
            max_bytes: u64,
            memory: novarocks_execution::runtime::query_memory::QueryMemoryBinding,
            order: novarocks_execution_types::ExchangeInputOrder,
        ) -> Result<(), novarocks_execution::runtime::exchange::ExchangeFailure> {
            if let Some(scope) = &self.task_scope {
                *scope.lock().unwrap() = Some(memory.memory_context().clone());
            }
            self.inner
                .bind_unit_receiver_with_memory(key, streams, control, max_bytes, memory, order)
        }
        fn register_unit_demand(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
            entry: novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry,
        ) -> Result<
            novarocks_execution::runtime::task::io::exchange_unit::ExchangeStreamObservation,
            novarocks_execution_types::failure::FailureFact,
        > {
            self.inner.register_unit_demand(key, entry)
        }
        fn receive_unit(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
            frame: novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame,
        ) -> Result<
            novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceipt,
            novarocks_execution_types::failure::FailureFact,
        > {
            self.inner.receive_unit(key, frame)
        }
        fn unit_sender_states(
            &self,
            sender: novarocks_cluster_types::WorkerProcessId,
            after: Option<novarocks_execution_types::ExchangeStreamIdentity>,
            limit: usize,
        ) -> Result<
            Vec<novarocks_execution::runtime::task::io::exchange_unit::ExchangeStreamObservation>,
            novarocks_execution_types::failure::FailureFact,
        > {
            self.inner.unit_sender_states(sender, after, limit)
        }
        fn set_unit_state_listener(
            &self,
            listener:Arc<dyn novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitStateListener>,
        ) -> Result<(), novarocks_execution_types::failure::FailureFact> {
            self.inner.set_unit_state_listener(listener)
        }

        fn cancel(&self, key: novarocks_execution::runtime::task::io::ExchangeReceiverKey) {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
            self.inner.cancel(key);
        }
        fn cancel_failed(&self, key: novarocks_execution::runtime::task::io::ExchangeReceiverKey) {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
            self.inner.cancel_failed(key);
        }
        fn remove(&self, key: novarocks_execution::runtime::task::io::ExchangeReceiverKey) {
            self.removed.fetch_add(1, Ordering::SeqCst);
            self.inner.remove(key);
        }
        fn cancel_task(&self, id: UniqueId) {
            self.inner.cancel_task(id);
        }
        fn receiver_pin(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
            expected: usize,
        ) -> Result<
            novarocks_execution::runtime::exchange::ExchangeReceiverPin,
            novarocks_execution::runtime::exchange::ExchangeFailure,
        > {
            self.inner.receiver_pin(key, expected)
        }
        fn stream_close_facts(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
            expected: &[novarocks_execution_types::ExchangeStreamIdentity],
        ) -> Result<
            Vec<novarocks_execution_types::ExchangeStreamClose>,
            novarocks_execution::runtime::exchange::ExchangeFailure,
        > {
            self.inner.stream_close_facts(key, expected)
        }

        fn snapshot(
            &self,
            key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
        ) -> Option<novarocks_execution::runtime::exchange::ExchangeReceiverSnapshot> {
            self.inner.snapshot(key)
        }
    }

    #[derive(Clone, Copy)]
    enum ReceiverStop {
        Success,
        Quiesce,
        QuiesceThenAbort,
        DuringActivationCallback,
        Abort,
        Rollback,
    }

    // Finite source-fixture encoding only; all decoding and retained storage
    // still belong to the actual registered receiver under test.
    struct FixtureUnitEncoder;
    impl novarocks_arrow_batch_codec::UnitObserver for FixtureUnitEncoder {
        type Error = &'static str;
        fn checkpoint(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_allocation(&mut self, _: std::alloc::Layout) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_metadata_verification(&mut self, _: &[u8]) -> Result<(), Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
        fn copy_body(&mut self, _: &[u8]) -> Result<arrow::buffer::Buffer, Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
        fn before_arrow_decode(
            &mut self,
            _: &arrow::datatypes::Schema,
            _: arrow::ipc::RecordBatch<'_>,
            _: &arrow::buffer::Buffer,
            _: &std::collections::HashMap<i64, arrow::array::ArrayRef>,
            _: novarocks_arrow_batch_codec::DecodeKind,
        ) -> Result<(), Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
        fn before_recipe(
            &mut self,
            _: &[novarocks_arrow_batch_codec::RecipeField<'_>],
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_unit_recipe(
            &mut self,
            _: &novarocks_arrow_batch_codec::BatchRecipe,
            _: &[u8],
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn project_carrier(
            &mut self,
            _: usize,
            _: &arrow::array::ArrayRef,
            _: &arrow::datatypes::DataType,
        ) -> Result<arrow::array::ArrayRef, Self::Error> {
            Err("fixture must already have its admitted scalar or dictionary carrier")
        }
        fn before_encode_batch(
            &mut self,
            _: &novarocks_arrow_batch_codec::BatchRecipe,
            _: &arrow::record_batch::RecordBatch,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn before_decode_message(
            &mut self,
            _: &arrow::datatypes::Schema,
            _: arrow::ipc::RecordBatch<'_>,
            _: &[u8],
        ) -> Result<(), Self::Error> {
            unreachable!("fixture encoder does not decode")
        }
    }

    pub(crate) fn declared_exchange_recipe(
        schema: &novarocks_execution::exec::chunk::ChunkSchemaRef,
    ) -> novarocks_arrow_batch_codec::BatchRecipe {
        use novarocks_arrow_batch_codec::{BatchRecipe, RecipeField, RepresentationPolicy};
        use novarocks_scalar_types::{CarrierNullabilityPolicy, FunctionValueType};
        let declarations = schema
            .slots()
            .iter()
            .map(|slot| {
                FunctionValueType::try_from_typed_binding(slot.typed_binding().clone()).unwrap()
            })
            .collect::<Vec<_>>();
        let fields = schema.arrow_schema_ref();
        let views = fields
            .fields()
            .iter()
            .zip(&declarations)
            .map(|(field, value_type)| RecipeField {
                field,
                value_type,
                representation: if matches!(
                    field.data_type(),
                    arrow::datatypes::DataType::Utf8 | arrow::datatypes::DataType::LargeUtf8
                ) {
                    RepresentationPolicy::CanonicalOrInt32Utf8Dictionary
                } else {
                    RepresentationPolicy::Exact
                },
                nullability: CarrierNullabilityPolicy::Permissive,
            })
            .collect::<Vec<_>>();
        BatchRecipe::try_new(&views, &mut FixtureUnitEncoder).unwrap()
    }

    pub(crate) fn encode_declared_exchange_unit(
        chunk: &novarocks_execution::exec::chunk::Chunk,
    ) -> Vec<u8> {
        let recipe = declared_exchange_recipe(&chunk.chunk_schema_ref());
        novarocks_arrow_batch_codec::encode_unit(
            &recipe,
            chunk.record_batch(),
            &mut FixtureUnitEncoder,
        )
        .unwrap()
    }

    fn receiver_data_payload(port: &RetirementPort) -> Vec<u8> {
        use arrow::array::Int64Array;
        use arrow::datatypes::DataType;
        use novarocks_execution::exec::chunk::Chunk;
        use novarocks_scalar_types::ValueKind;
        let schema = port
            .expected_schema
            .lock()
            .unwrap()
            .clone()
            .expect("actual registered declaration");
        assert_eq!(
            schema.slots().len(),
            1,
            "the original single-column receiver declaration"
        );
        let binding = schema.slots()[0].typed_binding();
        assert_eq!(
            binding.value_type().kind(),
            &ValueKind::Scalar(DataType::Int64)
        );
        assert_eq!(binding.layout().data_type(), &DataType::Int64);
        // These are declared Int64 rows, not inferred execution types.
        // The same original frozen schema validates the actual source chunk.
        let chunk =
            Chunk::try_new_with_columns(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        assert_eq!(chunk.len(), 1);
        let payload = encode_declared_exchange_unit(&chunk);
        assert!(
            !payload.is_empty(),
            "DATA must enter the original prepared unit decoder"
        );
        payload
    }

    fn receiver_unit_frame(
        stream: novarocks_execution_types::ExchangeStreamIdentity,
        payload: Vec<u8>,
        end: bool,
    ) -> novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame {
        novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame::test_single_unit(
            stream, 1, 1, 0, bytes::Bytes::from(payload), end,
        )
    }
    fn register_receiver_unit(
        port: &dyn novarocks_execution::runtime::task::io::ExchangeReceiverPort,
        key: novarocks_execution::runtime::task::io::ExchangeReceiverKey,
        frame: &novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame,
    ) {
        use novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry;
        let first = frame.units.first().expect("one Unit").range;
        port.register_unit_demand(
            key,
            ExchangeDemandEntry::test_backlog(
                frame.stream,
                first.sequence.get(),
                first.start_offset,
                first.wire_bytes,
            ),
        )
        .unwrap();
    }

    #[test]
    fn rpc_strict_input_validation_reads_actual_data_and_empty_end_consumption() {
        use novarocks_execution::runtime::task::io::{
            ExchangeReceiverKey, ExchangeReceiverPort, ExchangeReceiverRegistration,
        };
        use novarocks_execution_types::{
            ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeInbound, ExchangeSource,
            ExchangeStreamIdentity,
        };
        struct Control;
        impl novarocks_scalar_types::PureCompileControl for Control {
            fn checkpoint(
                &self,
                _: novarocks_scalar_types::CompilePhase,
                _: u32,
            ) -> Result<(), novarocks_scalar_types::CompileControlError> {
                Ok(())
            }
        }
        for data in [false, true] {
            let execution = test_execution_runtime(crate::worker_test_support::test_local_memory());
            let port = Arc::new(
                novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort::new(
                    execution,
                ),
            );
            let task = identity(84090 + i64::from(data), 2, 1);

            let kernel = UniqueId::new(84090, 2);
            // Node order deliberately opposes source order. Per-node sorting
            // alone cannot satisfy the Worker's complete-stream contract.
            let inputs = [(73, 3), (74, 1)].map(|(node, stage)| {
                (
                    FragmentNodeId::new(node),
                    ExchangeSource::new(
                        identity(84090 + i64::from(data), stage, 1),
                        UniqueId::new(84090, i64::from(stage)),
                        0,
                    ),
                )
            });
            let topology = ExchangeTopology::try_new(
                Vec::new(),
                inputs
                    .iter()
                    .map(|(node, source)| {
                        ExchangeInbound::try_new(
                            *node,
                            vec![*source],
                            ExchangeDeliveryRequirement::MustDrain,
                        )
                        .unwrap()
                    })
                    .collect(),
            )
            .unwrap();
            let descriptor = descriptor_with(task, kernel, 1, topology);
            let tracker = novarocks_execution::runtime::layout_probe::LayoutProbe::new(
                "strict input close fixture",
            );
            let factory = novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
                novarocks_execution::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                tracker, Arc::new(novarocks_execution::runtime::runtime_state::RuntimeErrorState::default()),
            ).unwrap();
            let ty = novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            );
            let declaration = novarocks_local_program::StaticLayout::try_new_typed_for_compile(
                Arc::new(arrow::datatypes::Schema::new(vec![
                    arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int64, false),
                ])),
                Arc::from([novarocks_local_program::SlotId::new(1)]),
                vec![(ty.typed_binding().clone(), None)],
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                |_| Ok(()),
                &Control,
            )
            .unwrap();
            let schema = factory.create_compiled_chunk_schema(&declaration).unwrap();
            let preparation = super::super::tests::node_fixture::RpcNodePreparation::new(task);
            let control = Arc::new(
                novarocks_execution::runtime::runtime_state::RuntimeErrorState::for_task(
                    preparation.execution_control(),
                ),
            );
            for (node, source) in &inputs {
                let key = ExchangeReceiverKey {
                    task_key: kernel,
                    node_id: node.get(),
                };
                port.register(ExchangeReceiverRegistration {
                    key,
                    expected_senders: 1,
                    wire_chunk_schema: schema.clone(),
                    expected_chunk_schema: schema.clone(),
                    column_binding:
                        novarocks_execution::runtime::exchange::ExchangeColumnBinding::Positional,
                    creation_factory: factory.clone(),
                })
                .unwrap();
                let stream = ExchangeStreamIdentity::try_new(*source, task, kernel, *node).unwrap();
                let payload = if data {
                    let chunk = novarocks_execution::exec::chunk::Chunk::try_new_with_columns(
                        schema.clone(),
                        vec![Arc::new(arrow::array::Int64Array::from(vec![7]))],
                    )
                    .unwrap();
                    encode_declared_exchange_unit(&chunk)
                } else {
                    Vec::new()
                };
                port.bind_unit_receiver(
                    key,
                    vec![stream],
                    Arc::clone(&control),
                    novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
                        as u64,
                    None,
                )
                .unwrap();
                if payload.is_empty() {
                    port.register_unit_demand(key, novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(stream, 1, 0)).unwrap();
                } else {
                    let frame = receiver_unit_frame(stream, payload, true);
                    register_receiver_unit(port.as_ref(), key, &frame);
                    port.receive_unit(key, frame).unwrap();
                }
            }
            for (node, _) in &inputs {
                let key = ExchangeReceiverKey {
                    task_key: kernel,
                    node_id: node.get(),
                };
                let closes = rpc_inbound_close_facts(port.as_ref(), &descriptor).unwrap();
                assert!(
                    closes
                        .iter()
                        .any(|close| close.disposition == ExchangeCloseDisposition::Withdrawn)
                );
                assert!(validate_rpc_strict_inputs(&descriptor, &closes).is_err());
                let receiver = port.receiver_pin(key, 1).unwrap();
                assert!(receiver.has_output_or_finished(1));
                assert!(
                    validate_rpc_strict_inputs(
                        &descriptor,
                        &rpc_inbound_close_facts(port.as_ref(), &descriptor).unwrap()
                    )
                    .is_err(),
                    "readiness cannot author consumption"
                );
                if data {
                    assert!(
                        receiver.complete_input_consumption(1).is_err(),
                        "unread DATA+End cannot be consumed"
                    );
                    assert!(matches!(
                        receiver.consume_unit_for_fixture(1).unwrap(),
                        Some(novarocks_execution::runtime::exchange::ExchangePopResult::Chunk(_))
                    ));
                }
                assert!(matches!(
                    receiver.consume_unit_for_fixture(1).unwrap(),
                    Some(novarocks_execution::runtime::exchange::ExchangePopResult::Finished(_))
                ));
                receiver.complete_input_consumption(1).unwrap();
            }
            let closes = rpc_inbound_close_facts(port.as_ref(), &descriptor).unwrap();
            assert_eq!(closes.len(), inputs.len());
            assert!(closes.iter().all(|close| matches!(
                close.disposition,
                ExchangeCloseDisposition::Consumed { .. }
            )));
            validate_rpc_strict_inputs(&descriptor, &closes).unwrap();
            novarocks_worker::TaskInboundCapabilities::validate_normal_close_facts(
                &descriptor,
                &closes,
            )
            .expect("actual multi-input facts must satisfy the original Worker contract");
            let key = ExchangeReceiverKey {
                task_key: kernel,
                node_id: inputs[0].0.get(),
            };
            port.remove(key);
            assert!(
                rpc_inbound_close_facts(port.as_ref(), &descriptor).is_err(),
                "missing receiver cannot imply Consumed"
            );
        }
    }

    fn receiver_retirement_case(
        mut rpc_host: RpcTaskExecutionHost,
        descriptor: TaskDescriptor,
        input: TaskCreationInput,
        stop: ReceiverStop,
        nonempty_data: bool,
    ) {
        use super::super::tests::node_fixture::{
            RpcNodeFixture, await_original, factory_from_host,
        };
        use novarocks_execution::runtime::task::io::{ExchangeReceiverKey, ExchangeReceiverPort};
        let port = Arc::new(RetirementPort {
            inner: Arc::new(novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort::new(rpc_host.execution_runtime.clone())),
            removed: AtomicUsize::new(0), cancelled: AtomicUsize::new(0), expected_schema: Mutex::new(None),
            task_scope: None,
        });
        rpc_host.exchange_receiver_port = port.clone();
        let host = Arc::new(CountingHost::from_rpc_host(rpc_host));
        let participation = ParticipationRef::new(
            descriptor.identity().query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            descriptor.identity().worker_process_id(),
        );
        // A held activation callback occupies this Participation's original
        // serialized lifecycle group. Close must wait for its true return;
        // another worker cannot bypass that same-group ordering.
        let node = RpcNodeFixture::start(
            participation.worker_process_id(),
            factory_from_host(Arc::new(AcceptingParticipationHost {
                queries: host.inner.queries.clone(),
                facts: host.inner.participation_facts.clone(),
            })),
            host.clone(),
            host.inner.execution_runtime.execution_health(),
            1,
        );
        node.establish(participation);
        let (started, reached_retirement) = std::sync::mpsc::sync_channel(1);
        let gate = Arc::new(PausedRootWorker {
            open: Mutex::new(false),
            changed: std::sync::Condvar::new(),
            started: Mutex::new(Some(started)),
        });
        let retirement_pause = CallbackPause(gate.clone());
        if matches!(stop, ReceiverStop::Rollback) {
            host.reject_submit.store(true, Ordering::Release);
            *host.remove_pause.lock().unwrap() = Some(gate);
        } else {
            *host.retire_pause.lock().unwrap() = Some(gate);
        }
        let (activation_started, activation_entered) = std::sync::mpsc::sync_channel(1);
        let commit_gate = matches!(stop, ReceiverStop::DuringActivationCallback).then(|| {
            let gate = Arc::new(PausedRootWorker {
                open: Mutex::new(false),
                changed: std::sync::Condvar::new(),
                started: Mutex::new(Some(activation_started)),
            });
            *host.commit_pause.lock().unwrap() = Some(gate.clone());
            CallbackPause(gate)
        });
        let request = CreateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            participation,
            descriptor.clone(),
            vec![],
        )
        .unwrap();
        let accepted = node.create(request, input);
        assert!(matches!(
            accepted.reply(),
            novarocks_worker::WorkerCreateReply::Participation(
                novarocks_worker::WorkerParticipationReplyBody::Create {
                    outcome: OperationOutcome::Accepted,
                    ..
                }
            )
        ));
        drop(accepted);
        let until = std::time::Instant::now() + Duration::from_secs(5);
        let reporter = loop {
            if let Some(view) = host
                .reads
                .lock()
                .unwrap()
                .get(&descriptor.identity())
                .cloned()
            {
                break view;
            }
            assert!(
                std::time::Instant::now() < until,
                "original backend submit was not reached"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        if !matches!(stop, ReceiverStop::Rollback) {
            while !reporter.current().unwrap().installed() {
                assert!(
                    std::time::Instant::now() < until,
                    "original Installed publication did not commit"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        if matches!(stop, ReceiverStop::DuringActivationCallback) {
            activation_entered
                .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
                .expect("the original activation callback actually entered its gate");
            assert_eq!(
                reporter.current().unwrap().state(),
                TaskState::Planned,
                "actual Installed precedes the held activation callback"
            );
            assert!(
                !reporter.convergence().unwrap().actual_stopped(),
                "a dormant prepared kernel is not an actual stop receipt"
            );
        }
        let runtime_alias = host
            .inner
            .task_runtime(descriptor.identity())
            .expect("the original receiver runtime remains held before retirement");
        let inbound = &descriptor.topology().inbound()[0];
        let source = inbound.sources()[0];
        let key = ExchangeReceiverKey {
            task_key: descriptor.task_key(),
            node_id: inbound.node_id().get(),
        };
        assert!(port.snapshot(key).is_some());
        let stream = novarocks_execution_types::ExchangeStreamIdentity::try_new(
            source,
            descriptor.identity(),
            key.task_key,
            inbound.node_id(),
        )
        .unwrap();
        let deliver = |unit: novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame| {
            register_receiver_unit(port.as_ref(), key, &unit);
            host.inner.capabilities.with_claimed_stream(unit.stream, |_| {
                host.inner.execution_runtime.exchange_registry().receive_unit(
                    novarocks_execution::runtime::exchange::ExchangeKey {
                        task_key_hi: key.task_key.high(),
                        task_key_lo: key.task_key.low(),
                        node_id: key.node_id,
                    },
                    unit,
                )
            })
        };
        let payload = nonempty_data.then(|| receiver_data_payload(&port));
        let held_delivery = if matches!(stop, ReceiverStop::Abort) && payload.is_some() {
            let (entered, claimed) = std::sync::mpsc::sync_channel(1);
            let (resume, wait_for_retirement) = std::sync::mpsc::sync_channel(1);
            let execution_control = host.controls.lock().unwrap()[&descriptor.identity()]
                .in_phase(novarocks_execution_types::TaskFailurePhase::Execution);
            let capabilities = host.inner.capabilities.clone();
            let delivery = std::thread::spawn(move || {
                capabilities.with_claimed_stream(stream, |_| {
                    entered.send(()).unwrap();
                    wait_for_retirement.recv().unwrap();
                    let saw_original_stop =
                        execution_control.is_stopped() && execution_control.accepted().is_some();
                    if saw_original_stop {
                        execution_control.report_failure(ExecutionFailure::from_domain(
                            ReceiverConstructionAborted(AbortCause::QueryFailed),
                        ));
                    }
                    Ok::<_, ()>(saw_original_stop)
                })
            });
            claimed
                .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
                .expect("the original delivery claimed the receiver before abort");
            Some((resume, delivery))
        } else {
            None
        };
        let control = node.control.clone();
        let deadline = node.deadline();
        let (control_started, control_polled) = std::sync::mpsc::sync_channel(1);
        let control_reply = if matches!(stop, ReceiverStop::Success) {
            if let Some(payload) = &payload {
                let delivered = deliver(receiver_unit_frame(stream, payload.clone(), false));
                assert!(matches!(delivered, Ok(Ok(_))));
            }
            port.register_unit_demand(
                key,
                novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(
                    stream,
                    if payload.is_some() { 2 } else { 1 },
                    payload.as_ref().map_or(0, |data| data.len() as u64),
                ),
            ).expect("actual exact sender End");
            None
        } else if matches!(stop, ReceiverStop::Rollback) {
            None
        } else {
            Some(std::thread::spawn(move || {
                let mut request = Box::pin(async move {
                    match stop {
                        ReceiverStop::Abort => {
                            control
                                .abort(
                                    novarocks_execution_types::AbortParticipation::new(
                                        novarocks_execution_types::testkit::task_operation_id(),
                                        participation,
                                        AbortCause::QueryFailed,
                                    ),
                                    deadline,
                                )
                                .await
                        }
                        _ => {
                            control
                                .quiesce(
                                    novarocks_execution_types::QuiesceParticipation::new(
                                        novarocks_execution_types::testkit::task_operation_id(),
                                        participation,
                                    ),
                                    deadline,
                                )
                                .await
                        }
                    }
                });
                let mut started = Some(control_started);
                await_original(std::future::poll_fn(move |cx| {
                    let result = std::future::Future::poll(request.as_mut(), cx);
                    if let Some(started) = started.take() {
                        let _ = started.send(());
                    }
                    result
                }))
            }))
        };
        if let Some(commit_gate) = commit_gate {
            control_polled
                .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
                .expect("the original Quiesce future was actually polled");
            // Close shares the original group with this active callback. Its
            // actual return must precede the cancellation publication.
            drop(commit_gate);
            while !reporter.current().unwrap().state().is_cancellation() {
                assert!(
                    std::time::Instant::now() < until,
                    "original cancellation was not published after the activation callback returned"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        reached_retirement
            .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
            .expect("the original physical retirement callback");
        assert_eq!(port.removed.load(Ordering::SeqCst), 0);
        assert_eq!(port.cancelled.load(Ordering::SeqCst), 0);
        assert!(
            port.snapshot(key).is_some(),
            "actual runtime stop does not retire ingress"
        );
        if matches!(stop, ReceiverStop::Quiesce)
            && let Some(payload) = &payload
        {
            let delivered = deliver(receiver_unit_frame(stream, payload.clone(), false));
            assert!(
                matches!(delivered, Ok(Ok(_))),
                "DemandDriven normal withdrawal preserves the actual authorized DATA path until physical retirement: {delivered:?}"
            );
        }
        let delivery_observation = held_delivery.map(|(resume, delivery)| {
            // The checked retirement callback has started. The admitted
            // delivery still holds its original receiver read gate here.
            resume.send(()).unwrap();
            delivery.join().unwrap()
        });
        drop(retirement_pause);
        if let Some(reply) = control_reply {
            drop(
                reply
                    .join()
                    .expect("original control waiter")
                    .expect("original control delivery"),
            );
        }
        if matches!(stop, ReceiverStop::QuiesceThenAbort) {
            while port.snapshot(key).is_some() {
                assert!(
                    std::time::Instant::now() < until,
                    "normal receiver retirement must precede the subsequent Abort"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(
                await_original(node.control.abort(
                    novarocks_execution_types::AbortParticipation::new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        participation,
                        AbortCause::QueryFailed,
                    ),
                    node.deadline(),
                ))
                .unwrap(),
            );
            // The RPC acknowledges the logical close decision. The original
            // host delegate's return is the physical admission-close receipt.
            while !host.participation_abort_returned.load(Ordering::Acquire) {
                assert!(
                    std::time::Instant::now() < until,
                    "the original Participation abort admission callback did not return"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while port.snapshot(key).is_some() {
            assert!(
                std::time::Instant::now() < until,
                "original receiver was not physically removed"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            runtime_alias.exchange_retirement.lock().unwrap().is_none(),
            "retirement must not wait for TaskRuntime's last Arc"
        );
        let normal = matches!(
            stop,
            ReceiverStop::Success
                | ReceiverStop::Quiesce
                | ReceiverStop::QuiesceThenAbort
                | ReceiverStop::DuringActivationCallback
        );
        if !matches!(stop, ReceiverStop::Rollback) {
            assert_eq!(
                *host.retired_mode.lock().unwrap(),
                Some(if normal {
                    novarocks_worker::TaskIngressRetirement::PreserveNormalClose
                } else {
                    novarocks_worker::TaskIngressRetirement::Remove
                })
            );
        }
        let claim = host.inner.capabilities.claim_frame(
            key.task_key,
            inbound.node_id(),
            source.task_key(),
            source.sender_ordinal(),
            1,
        );
        if normal && !matches!(stop, ReceiverStop::QuiesceThenAbort) {
            assert!(matches!(claim, InboundFrameClaim::NormallyClosed(_)));
        } else if matches!(stop, ReceiverStop::Abort | ReceiverStop::QuiesceThenAbort) {
            assert_eq!(claim, InboundFrameClaim::FailureStopped { sender_count: 1 });
        } else {
            assert_eq!(claim, InboundFrameClaim::NotHeld);
        }
        if normal && !matches!(stop, ReceiverStop::QuiesceThenAbort) {
            assert!(
                matches!(
                    host.inner.capabilities.claim_frame(
                        key.task_key,
                        inbound.node_id(),
                        UniqueId::new(-1, -1),
                        0,
                        1
                    ),
                    InboundFrameClaim::Refused(_)
                ),
                "normal retention never authorizes a foreign sender identity"
            );
        }
        assert_eq!(
            port.removed.load(Ordering::SeqCst) + port.cancelled.load(Ordering::SeqCst),
            1,
            "one original registration exits exactly once"
        );
        if let Some(delivered) = delivery_observation {
            assert!(
                matches!(delivered, Ok(Ok(true))),
                "an already-claimed delivery must still see the original stop during retirement"
            );
            let health = host.inner.execution_runtime.execution_health();
            assert!(
                health.is_healthy(),
                "the admitted delivery's stop report must preserve health: {:?}",
                health.failure()
            );
        }
        drop(runtime_alias);
        drop(node);
        host.inner.root_producer_pool.shutdown().unwrap();
    }

    // -------------------------------------------------- operator statistics

    /// Records every event it is handed, so a fan-out can be observed.
    #[derive(Default)]
    struct CountingEventSink {
        seen: AtomicUsize,
    }

    impl TaskEventSink for CountingEventSink {
        fn record(&self, _event: TaskEvent) {
            self.seen.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Catches a composition that hands a task's events to one owner only.
    /// The participation folds runtime-filter evidence and the task owns its
    /// metrics; whichever sink were dropped would lose its facts silently,
    /// because a fragment reports through exactly one sink handle.
    #[test]
    fn a_composed_event_sink_delivers_each_event_to_every_owner() {
        let filters = Arc::new(CountingEventSink::default());
        let metrics = Arc::new(CountingEventSink::default());
        let composite = CompositeTaskEventSink::new(vec![
            Arc::clone(&filters) as Arc<dyn TaskEventSink>,
            Arc::clone(&metrics) as Arc<dyn TaskEventSink>,
        ]);

        composite.record(TaskEvent::Progress(TaskProgress::new(
            UniqueId::new(1, 2),
            0,
            0,
            0,
        )));

        assert_eq!(filters.seen.load(Ordering::SeqCst), 1);
        assert_eq!(metrics.seen.load(Ordering::SeqCst), 1);
    }

    /// Catches a progress tick that reports whole-fragment totals as if they
    /// were one operator's, instead of reading the operators' own counters.
    #[test]
    fn a_progress_tick_reports_the_operators_counters_not_the_fragment_totals() {
        let profiler = RuntimeProfile::new("execute_fragment (plan_node_id=10)");
        let common = profiler
            .child("Pipeline (id=0)")
            .child("PipelineDriver (id=0)")
            .child("ValuesSource (id=10)")
            .child("CommonMetrics");
        common.counter_set("PushRowNum", ProfileUnit::Unit, 0);
        common.counter_set("PullRowNum", ProfileUnit::Unit, 7);
        let actual =
            novarocks_execution::runtime::operator_statistics::project_operator_statistics(
                &profiler.to_tree(),
            )
            .into_statistics();
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].plan_node_id(), 10);
        assert_eq!(actual[0].operator().as_str(), "ValuesSource");
        assert_eq!(actual[0].output_rows(), Some(7));
    }

    /// Catches the whole production wiring: a profiled task must carry its
    /// operators' facts in the final info the coordinator reads, keyed by the
    /// plan node the plan named. Before this producer existed the field was
    /// always empty, so an `EXPLAIN ANALYZE` over the task protocol had
    /// nothing to render.
    #[test]
    fn a_profiled_task_reports_its_operator_statistics_in_its_final_info() {
        let fixture = OwnerFixture::profiled(42);
        let task = fixture.identity(1);
        let descriptor = consistent_descriptor(task, UniqueId::new(271, 272));
        let reply = fixture.create(
            &descriptor,
            &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]),
        );
        assert_eq!(reply.outcome(), OperationOutcome::Accepted);
        wait_bounded_root_finished(&fixture, task);
        let final_info = fixture.final_info(task);
        let entries = final_info.operator_statistics();
        assert_eq!(
            entries.len(),
            1,
            "only the actual plan-node-bearing Values operator is attributed"
        );
        assert_eq!(entries[0].plan_node_id(), 10);
        assert_eq!(entries[0].operator().as_str(), "ValuesSource");
        assert_eq!(entries[0].output_rows(), Some(1));
        assert!(!final_info.operator_statistics_truncated());
        fixture.abort();
    }

    #[test]
    fn an_unprofiled_task_reports_original_operator_statistics() {
        let fixture = OwnerFixture::new(43);
        let task = fixture.identity(1);
        let descriptor = consistent_descriptor(task, UniqueId::new(281, 282));
        let reply = fixture.create(
            &descriptor,
            &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]),
        );
        assert_eq!(reply.outcome(), OperationOutcome::Accepted);
        wait_bounded_root_finished(&fixture, task);
        let final_info = fixture.final_info(task);
        let entries = final_info.operator_statistics();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].plan_node_id(), 10);
        assert_eq!(entries[0].operator().as_str(), "ValuesSource");
        assert_eq!(entries[0].input_rows(), Some(0));
        assert_eq!(entries[0].output_rows(), Some(1));
        assert!(!final_info.operator_statistics_truncated());
        fixture.abort();
    }

    // --------------------------------------- codec -> task owner -> this host

    /// This host behind the real task owner, counting how often the owner
    /// reaches its creation-time interpretation.
    struct CountingHost {
        inner: RpcTaskExecutionHost,
        installs: AtomicUsize,
        submit_refusal: Mutex<Option<TaskStatusReporter>>,
        reads: Mutex<BTreeMap<TaskIdentity, TaskStatusReporter>>,
        controls: Mutex<
            BTreeMap<
                TaskIdentity,
                Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>,
            >,
        >,
        reject_submit: AtomicBool,
        commit_pause: Mutex<Option<Arc<PausedRootWorker>>>,
        retire_pause: Mutex<Option<Arc<PausedRootWorker>>>,
        remove_pause: Mutex<Option<Arc<PausedRootWorker>>>,
        retired_mode: Mutex<Option<novarocks_worker::TaskIngressRetirement>>,
        participation_abort_returned: AtomicBool,
    }

    impl CountingHost {
        fn from_rpc_host(inner: RpcTaskExecutionHost) -> Self {
            Self {
                inner,
                installs: AtomicUsize::new(0),
                submit_refusal: Mutex::new(None),
                reads: Mutex::new(BTreeMap::new()),
                controls: Mutex::new(BTreeMap::new()),
                reject_submit: AtomicBool::new(false),
                commit_pause: Mutex::new(None),
                retire_pause: Mutex::new(None),
                remove_pause: Mutex::new(None),
                retired_mode: Mutex::new(None),
                participation_abort_returned: AtomicBool::new(false),
            }
        }
    }

    fn wait_callback_gate(gate: &PausedRootWorker) {
        if let Some(sender) = gate.started.lock().unwrap().take() {
            let _ = sender.send(());
        }
        let mut open = gate.open.lock().unwrap();
        while !*open {
            open = gate.changed.wait(open).unwrap();
        }
    }
    struct PausedRpcStart {
        inner: Arc<dyn RunnableTask>,
        gate: Arc<PausedRootWorker>,
    }
    impl std::fmt::Debug for PausedRpcStart {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("PausedRpcStart").finish_non_exhaustive()
        }
    }
    impl RunnableTask for PausedRpcStart {
        fn commit_creation(&self) {
            wait_callback_gate(&self.gate);
            self.inner.commit_creation();
        }
        fn cancel(&self, reason: CancelReason) {
            self.inner.cancel(reason);
        }
        fn quiesce(&self) {
            self.inner.quiesce();
        }
        fn abort(&self, cause: AbortCause) {
            self.inner.abort(cause);
        }
    }

    impl TaskExecutionHost for CountingHost {
        fn abort_participation_admission(&self, participation: ParticipationRef) {
            self.inner.abort_participation_admission(participation);
            self.participation_abort_returned
                .store(true, Ordering::Release);
        }
        fn retains_normal_close(&self, participation: ParticipationRef) -> bool {
            self.inner.retains_normal_close(participation)
        }
        fn retire_receiver_checked(
            &self,
            descriptor: &TaskDescriptor,
            retirement: novarocks_worker::TaskIngressRetirement,
        ) -> Result<(), HostRejection> {
            *self.retired_mode.lock().unwrap() = Some(retirement);
            if let Some(gate) = self.retire_pause.lock().unwrap().clone() {
                wait_callback_gate(&gate);
            }
            self.inner.retire_receiver_checked(descriptor, retirement)
        }

        fn close_participation_admission(&self, participation: ParticipationRef) {
            self.inner.close_participation_admission(participation);
        }

        fn forget_participation_admission(&self, participation: ParticipationRef) {
            self.inner.forget_participation_admission(participation);
        }

        fn install_receiver(
            &self,
            descriptor: &TaskDescriptor,
            input: TaskCreationInput,
            _preparation_stop: novarocks_worker::TaskPreparationContext<'_>,
        ) -> Result<novarocks_worker::PreparedTaskInstallation, HostRejection> {
            self.controls
                .lock()
                .unwrap()
                .insert(descriptor.identity(), _preparation_stop.runtime_control());
            self.installs.fetch_add(1, Ordering::SeqCst);
            self.inner
                .install_receiver(descriptor, input, _preparation_stop)
        }

        fn remove_receiver(&self, descriptor: &TaskDescriptor) {
            if let Some(gate) = self.remove_pause.lock().unwrap().clone() {
                wait_callback_gate(&gate);
            }
            self.inner.remove_receiver(descriptor);
        }

        fn install_inbound_capability(
            &self,
            descriptor: &TaskDescriptor,
        ) -> Result<(), HostRejection> {
            self.inner.install_inbound_capability(descriptor)
        }

        fn remove_inbound_capability(&self, descriptor: &TaskDescriptor) {
            self.inner.remove_inbound_capability(descriptor);
        }

        fn submit_runnable(
            &self,
            descriptor: &TaskDescriptor,
            reporter: TaskStatusReporter,
        ) -> Result<Arc<dyn RunnableTask>, HostRejection> {
            // The actual submit callback lends this read-only view; cloning
            // it retains no Task Work, source, or lifecycle author.
            self.reads
                .lock()
                .unwrap()
                .insert(descriptor.identity(), reporter.clone());
            if self.reject_submit.swap(false, Ordering::AcqRel) {
                *self.submit_refusal.lock().unwrap() = Some(reporter);
                return Err(internal_failure(BackendPreparationContractFailure::new(
                    BackendPreparationReason::TestControl,
                    "injected submit refusal after actual Receiver preparation",
                )));
            }
            let inner = self.inner.submit_runnable(descriptor, reporter)?;
            let inner: Arc<dyn RunnableTask> = match self.commit_pause.lock().unwrap().clone() {
                Some(gate) => Arc::new(PausedRpcStart { inner, gate }),
                None => inner,
            };

            Ok(inner)
        }

        fn apply_task_domain(
            &self,
            descriptor: &TaskDescriptor,
            domain: &TaskDomainUpdate,
            operation: novarocks_execution_types::TaskOperationId,
        ) -> Result<Option<u64>, HostRejection> {
            self.inner.apply_task_domain(descriptor, domain, operation)
        }
    }

    /// The fixture owns the actual query resources while keeping its unrelated
    /// catalog and runtime-filter ports closed, as those tests declare.
    struct AcceptingParticipationHost {
        queries: RpcQueryContextRuntime,
        facts: Arc<dyn TaskParticipationFacts>,
    }

    impl ParticipationHost for AcceptingParticipationHost {
        fn materialize(&self, request: SharedFactsRequest<'_>) -> Result<(), HostRejection> {
            establish_fixture_resources(
                &self.queries,
                self.facts.as_ref(),
                request.participation().query_execution_id(),
            )
        }
        fn release(&self, participation: ParticipationRef) -> ReleasedParticipationEvidence {
            self.facts
                .release_query_context_for_test(participation.query_execution_id());
            ReleasedParticipationEvidence::none()
        }
        fn advance_shared_domain(
            &self,
            _participation: ParticipationRef,
            _domain: &ParticipationDomainUpdate,
        ) -> Result<(), HostRejection> {
            Ok(())
        }
    }

    fn original_node_for(
        host: &Arc<CountingHost>,
        task: TaskIdentity,
    ) -> (
        super::super::tests::node_fixture::RpcNodeFixture,
        ParticipationRef,
    ) {
        let participation = ParticipationRef::new(
            task.query_execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            task.worker_process_id(),
        );
        let node = super::super::tests::node_fixture::RpcNodeFixture::start(
            task.worker_process_id(),
            super::super::tests::node_fixture::factory_from_host(Arc::new(
                AcceptingParticipationHost {
                    queries: host.inner.queries.clone(),
                    facts: host.inner.participation_facts.clone(),
                },
            )),
            host.clone(),
            host.inner.execution_runtime.execution_health(),
            1,
        );
        node.establish(participation);
        (node, participation)
    }
    fn original_installed_read(host: &CountingHost, task: TaskIdentity) -> TaskStatusReporter {
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(read) = host.reads.lock().unwrap().get(&task).cloned()
                && read.current().unwrap().installed()
            {
                return read;
            }
            assert!(
                std::time::Instant::now() < until,
                "original backend installation did not publish"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    struct OriginalCreate(novarocks_worker::WorkerParticipationReplyBody);
    impl OriginalCreate {
        fn acknowledgement(&self) -> &novarocks_execution_types::CreateTaskReceipt {
            match &self.0 {
                novarocks_worker::WorkerParticipationReplyBody::Create { receipt, .. } => receipt,
                _ => unreachable!("OriginalCreate is constructed only from the actual Create body"),
            }
        }

        fn outcome(&self) -> OperationOutcome {
            match &self.0 {
                novarocks_worker::WorkerParticipationReplyBody::Create { outcome, .. } => *outcome,
                _ => panic!("the original established Participation must reply to Create"),
            }
        }
    }
    impl std::fmt::Debug for OriginalCreate {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter
                .debug_tuple("OriginalCreate")
                .field(&self.outcome())
                .finish()
        }
    }

    /// One established participation on a real task owner whose task host is
    /// this production host.
    struct OwnerFixture {
        node: super::super::tests::node_fixture::RpcNodeFixture,
        host: Arc<CountingHost>,
        participation: ParticipationRef,
        manager: Arc<TestParticipationResources>,
        facts: Arc<StubParticipationFacts>,
    }

    impl OwnerFixture {
        fn new(query: i64) -> Self {
            Self::new_with_participation_dop(query, 1)
        }
        fn new_with_participation_dop(query: i64, dop: i32) -> Self {
            Self::new_with_legacy_root_limit(query, dop, 256 * 1024 * 1024)
        }
        fn new_with_legacy_root_limit(query: i64, dop: i32, legacy_root_bytes: usize) -> Self {
            Self::with_settings(query, dop, legacy_root_bytes, false)
        }
        fn profiled(query: i64) -> Self {
            Self::with_settings(query, 1, 256 * 1024 * 1024, true)
        }
        fn with_settings(query: i64, dop: i32, legacy_root_bytes: usize, profile: bool) -> Self {
            Self::with_host(query, dop, legacy_root_bytes, profile, None, |_| {})
        }
        fn with_host(
            query: i64,
            dop: i32,
            legacy_root_bytes: usize,
            profile: bool,
            history: Option<novarocks_worker::WorkerHistoryCapture>,
            configure: impl FnOnce(&mut RpcTaskExecutionHost),
        ) -> Self {
            let backend = novarocks_cluster_types::testkit::worker_process_id();
            let facts = Arc::new(StubParticipationFacts::default());
            facts.set_participation_dop(dop);
            facts.query_options.lock().unwrap().enable_profile = profile;
            facts.set_wire_options(proto::QueryOptions {
                pipeline_dop: dop,
                enable_profile: profile,
                ..Default::default()
            });

            let manager = Arc::clone(&facts.query_manager);
            let mut inner = host(Arc::clone(&facts));
            inner.result_retained_limits = novarocks_worker::WorkerResultRetainedLimits::try_new(
                legacy_root_bytes,
                inner.result_retained_limits.per_process().get(),
            )
            .unwrap();
            configure(&mut inner);
            let counting = Arc::new(CountingHost::from_rpc_host(inner));
            let node = super::super::tests::node_fixture::RpcNodeFixture::start_observed(
                backend,
                super::super::tests::node_fixture::factory_from_host(Arc::new(
                    AcceptingParticipationHost {
                        queries: counting.inner.queries.clone(),
                        facts: facts.clone(),
                    },
                )),
                counting.clone(),
                counting.inner.execution_runtime.execution_health(),
                1,
                history,
            );
            let participation = ParticipationRef::new(
                execution(query),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                backend,
            );
            node.establish(participation);
            Self {
                node,
                host: counting,
                participation,
                manager,
                facts,
            }
        }

        fn final_info(&self, task: TaskIdentity) -> Arc<novarocks_execution_types::FinalTaskInfo> {
            use super::super::tests::node_fixture::await_original;
            use novarocks_worker_decisions::observation::{
                CoveredObservationFact, CoveredObservationFrame,
            };

            let mut stream = self
                .node
                .control
                .begin_status_subscription(
                    self.participation,
                    novarocks_execution_types::testkit::task_operation_id(),
                    self.node.deadline(),
                    1,
                    0,
                )
                .expect("original Task convergence stream");
            let key = loop {
                let frame = await_original(stream.next()).expect("original Task convergence frame");
                let key = match &frame.selected().frame {
                    CoveredObservationFrame::CatchUp(CoveredObservationFact::TaskConvergence(
                        receipt,
                    ))
                    | CoveredObservationFrame::Live {
                        fact: CoveredObservationFact::TaskConvergence(receipt),
                        ..
                    } if receipt.identity() == task => Some(receipt.final_info_key()),
                    _ => None,
                };
                frame
                    .delivered()
                    .unwrap_or_else(|_| panic!("covered receipt acknowledgment"));
                if let Some(key) = key {
                    break key;
                }
            };
            drop(stream);
            let original = await_original(self.node.control.get_final_task_info(
                self.participation,
                novarocks_execution_types::GetFinalTaskInfo::new(
                    novarocks_execution_types::testkit::task_operation_id(),
                    key,
                ),
                self.node.deadline(),
            ))
            .expect("original Task final-info R");
            let novarocks_worker::WorkerParticipationReplyBody::FinalInfo(frozen) = original.body()
            else {
                panic!("expected the original final-info body")
            };
            assert_eq!(frozen.key(), key);
            frozen.clone()
        }
        fn reporter(&self, task: TaskIdentity) -> TaskStatusReporter {
            let until = std::time::Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(original) = self.host.reads.lock().unwrap().get(&task).cloned() {
                    return original;
                }
                assert!(
                    std::time::Instant::now() < until,
                    "actual backend submit did not lend its read view"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        fn begin_read(
            &self,
            request: &novarocks_execution_types::root_result::RootResultRead,
        ) -> Result<novarocks_worker::WorkerRootRead, novarocks_worker::WorkerRootReadError>
        {
            self.node.control.begin_root_read(
                self.participation,
                novarocks_execution_types::testkit::task_operation_id(),
                self.node.deadline(),
                request,
            )
        }
        fn quiesce(&self) {
            let original =
                super::super::tests::node_fixture::await_original(self.node.control.quiesce(
                    novarocks_execution_types::QuiesceParticipation::new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        self.participation,
                    ),
                    self.node.deadline(),
                ))
                .unwrap();
            assert!(matches!(
                original.body(),
                novarocks_worker::WorkerParticipationReplyBody::Quiesce {
                    outcome: OperationOutcome::Accepted | OperationOutcome::Idempotent,
                    ..
                }
            ));
        }
        fn abort(&self) {
            let original =
                super::super::tests::node_fixture::await_original(self.node.control.abort(
                    novarocks_execution_types::AbortParticipation::new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        self.participation,
                        AbortCause::QueryFailed,
                    ),
                    self.node.deadline(),
                ))
                .unwrap();
            assert!(matches!(
                original.body(),
                novarocks_worker::WorkerParticipationReplyBody::Participation(_)
            ));
        }
        fn release(&self) {
            let until = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                let original =
                    super::super::tests::node_fixture::await_original(self.node.control.release(
                        ReleaseParticipation::new(
                            novarocks_execution_types::testkit::task_operation_id(),
                            self.participation,
                        ),
                        self.node.deadline(),
                    ))
                    .unwrap();
                match original.body() {
                    novarocks_worker::WorkerParticipationReplyBody::Release {
                        release:
                            novarocks_execution_types::ReleaseOutcome::Released
                            | novarocks_execution_types::ReleaseOutcome::AlreadyTerminal,
                        ..
                    } => return,
                    novarocks_worker::WorkerParticipationReplyBody::Release {
                        release: novarocks_execution_types::ReleaseOutcome::NotReady,
                        ..
                    } => {}
                    other => panic!("unexpected original Release: {other:?}"),
                }
                drop(original);
                assert!(
                    std::time::Instant::now() < until,
                    "actual Participation release did not finish"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        fn identity(&self, task: u32) -> TaskIdentity {
            TaskIdentity::new(
                self.participation.query_execution_id(),
                StageId::new(1).expect("nonzero stage"),
                TaskId::new(task).expect("nonzero task"),
                self.participation.worker_process_id(),
            )
        }

        /// Sends one create through the real codec, exactly as the ingress
        /// does: encode the two carriers, decode the operation once, and hand
        /// the owner the neutral request and the creation input it carries.
        fn create(&self, descriptor: &TaskDescriptor, body: &Body) -> OriginalCreate {
            let metadata = novarocks_rpc_codec::creation::encode_creation_metadata(
                self.participation,
                descriptor,
                body.assignment.clone(),
                Vec::new(),
            );
            let operation = novarocks_rpc_codec::operation::encode_create_task(
                OperationEnvelope::with_default_wait(
                    novarocks_execution_types::testkit::task_operation_id(),
                    OperationKind::CreateTask,
                ),
                &body.frozen_bytes(),
                &FrozenBytes::freeze(metadata.encode_to_vec().into()),
            );
            let novarocks_rpc_codec::operation::DecodedOperation::CreateTask(decoded) =
                novarocks_rpc_codec::operation::decode_operation(
                    &operation,
                    FieldPath::root("operation"),
                    std::time::Instant::now(),
                )
                .expect("the codec admits the create")
            else {
                panic!("a create decodes as a create");
            };
            let (request, input): (CreateTask, TaskCreationInput) = decoded.into_parts();
            let original = self.node.create(request, input);
            let novarocks_worker::WorkerCreateReply::Participation(body) = original.reply() else {
                panic!("an established Participation must author the Create reply");
            };
            // Copy only the Core's frozen neutral reply before the original
            // external delivery exits; no Task/Source authority is retained.
            let frozen = body.clone();
            drop(original);
            OriginalCreate(frozen)
        }
    }

    #[test]
    fn release_retires_the_materialized_zero_task_participation_context() {
        let fixture = OwnerFixture::new(60_901);
        let execution = fixture.participation.query_execution_id();
        let original = fixture.facts.query_context(execution).unwrap();
        let query = execution;
        assert_eq!(original.active_tasks(), 0);
        drop(original);
        assert!(fixture.manager.participation(query).is_some());

        fixture.quiesce();
        fixture.release();
        assert!(fixture.manager.participation(query).is_none());
    }

    /// A winning round interprets its body once; a replay of the same
    /// identity, whatever it carries, is answered from the task that round
    /// prepared and never reaches this host.
    #[test]
    fn a_winning_round_prepares_once_and_a_replay_reuses_the_prepared_task() {
        let fixture = OwnerFixture::new(61);
        let identity = fixture.identity(1);
        let edge = ExchangeEdgeId::new(1).expect("nonzero edge");
        let descriptor = descriptor_with(
            identity,
            UniqueId::new(611, 1),
            1,
            outbound_topology(edge, self::identity(61, 2, 1)),
        );
        let winner = Body::with_sink(
            1,
            BodySink::Stream(DataStreamPartitionType::Unpartitioned),
            vec![edge.get()],
        );
        let accepted = fixture.create(&descriptor, &winner);
        assert_eq!(
            accepted.outcome(),
            OperationOutcome::Accepted,
            "{accepted:?}"
        );

        // Every fact a body carries changes -- the parallelism and its frozen
        // domain, the kernel key, the instance ordinal and the sink -- and
        // the replay is still only a request for the task that exists.
        let changed = descriptor_with(
            identity,
            UniqueId::new(611, 2),
            2,
            ExchangeTopology::default(),
        );
        let mut changed_body = Body::with_sink(2, BodySink::Result, Vec::new());
        changed_body.assignment.instance_ordinal = 9;
        let replay = fixture.create(&changed, &changed_body);
        assert_eq!(replay.outcome(), OperationOutcome::Idempotent, "{replay:?}");
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while fixture.host.installs.load(Ordering::SeqCst) == 0 {
            assert!(
                std::time::Instant::now() < until,
                "the original backend install did not run"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            fixture.host.installs.load(Ordering::SeqCst),
            1,
            "only the winning body reaches actual backend interpretation"
        );
        // Entering install_receiver is not the original Installed verdict.
        // Freeze that exact read view before asking whether its winner owns Root.
        let original_read = original_installed_read(&fixture.host, identity);
        let refused = fixture
            .begin_read(&bounded_read(
                identity,
                novarocks_result_types::RootOutputKind::CountOnly,
            ))
            .err()
            .expect("replaying a Result body must not create a Root for the Stream winner");
        assert_eq!(
            refused.kind(),
            novarocks_worker::WorkerRootReadErrorKind::NoRoot
        );
        fixture.abort();
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let status = original_read
                .current()
                .expect("the exact read binding freezes its actual terminal");
            if status.is_terminal() {
                break;
            }
            assert!(
                std::time::Instant::now() < until,
                "the original Stream must actually stop"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn an_abort_fencing_the_original_running_author_resumes_only_stopped_cleanup() {
        let history = novarocks_worker::WorkerHistoryCapture::new(4096);
        let fixture = OwnerFixture::with_host(
            61_901,
            1,
            256 * 1024 * 1024,
            false,
            Some(history.clone()),
            |_| {},
        );
        let identity = fixture.identity(1);
        let edge = ExchangeEdgeId::new(1).unwrap();
        let descriptor = descriptor_with(
            identity,
            UniqueId::new(61_901, 1),
            1,
            outbound_topology(edge, self::identity(61_901, 2, 1)),
        );
        let (entered, reached) = std::sync::mpsc::sync_channel(1);
        let gate = Arc::new(PausedRootWorker {
            open: Mutex::new(false),
            changed: std::sync::Condvar::new(),
            started: Mutex::new(Some(entered)),
        });
        let pause = CallbackPause(gate.clone());
        *fixture.host.inner.before_running.lock().unwrap() =
            Some(Box::new(move || wait_callback_gate(&gate)));
        let body = Body::with_sink(
            1,
            BodySink::Stream(DataStreamPartitionType::Unpartitioned),
            vec![edge.get()],
        );
        assert_eq!(
            fixture.create(&descriptor, &body).outcome(),
            OperationOutcome::Accepted
        );
        reached.recv_timeout(Duration::from_secs(5)).unwrap();
        let read = original_installed_read(&fixture.host, identity);
        assert_eq!(read.current().unwrap().state(), TaskState::Planned);
        assert!(history.drain(4096).complete);
        let control = fixture.node.control.clone();
        let participation = fixture.participation;
        let deadline = fixture.node.deadline();
        let abort = std::thread::spawn(move || {
            super::super::tests::node_fixture::await_original(control.abort(
                novarocks_execution_types::AbortParticipation::new(
                    novarocks_execution_types::testkit::task_operation_id(),
                    participation,
                    AbortCause::QueryFailed,
                ),
                deadline,
            ))
            .unwrap()
        });
        // Observe the real actor fence. Its host close still shares the
        // original lifecycle lane with the paused activation.
        let until = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let observed = history.drain(4096);
            assert!(observed.complete);
            if observed.entries.iter().any(|entry| {
                matches!(
                    entry.fact,
                    novarocks_worker::WorkerHistoryFact::ScopeStopped { .. }
                )
            }) {
                break;
            }
            assert!(std::time::Instant::now() < until);
            std::thread::yield_now();
        }
        assert!(!read.convergence().unwrap().actual_stopped());
        drop(pause);
        drop(abort.join().unwrap());
        let terminal = loop {
            let status = read.current().unwrap();
            assert_ne!(status.state(), TaskState::Running);
            if status.is_terminal() {
                break status;
            }
            assert!(
                std::time::Instant::now() < until,
                "the fenced Stream must physically drain"
            );
            std::thread::yield_now();
        };
        assert_eq!(
            terminal.termination(),
            Some(&TerminationDetail::Aborted(AbortCause::QueryFailed))
        );
        // The terminal snapshot can precede the independently published
        // physical return. Keep the same deadline and original read binding.
        while !read.convergence().unwrap().actual_stopped() {
            assert!(
                std::time::Instant::now() < until,
                "the fenced Stream must actually stop"
            );
            std::thread::yield_now();
        }
        assert_eq!(read.current().unwrap(), terminal);
    }

    /// Accepted preparation spends the Task identity even when the host
    /// refuses its static plan. Replay observes that same terminal; only a
    /// different exact Task identity may own a later legal preparation.
    #[test]
    fn a_refused_first_round_keeps_its_task_terminal_and_a_later_identity_wins() {
        let fixture = OwnerFixture::new(62);
        let identity = fixture.identity(1);
        let descriptor = descriptor_with(
            identity,
            UniqueId::new(621, 1),
            2,
            ExchangeTopology::default(),
        );
        let accepted = fixture.create(&descriptor, &Body::values(1));
        assert_eq!(accepted.outcome(), OperationOutcome::Accepted);
        let original = fixture.node.wait_status(
            fixture.participation,
            identity,
            Duration::from_secs(5),
            |status| status.is_terminal(),
        );
        assert_eq!(original.state(), TaskState::Failed);
        assert!(!original.installed());
        let Some(TerminationDetail::Failed(failure)) = original.termination() else {
            panic!("compiler failure must remain originating")
        };
        assert_eq!(
            failure.phase(),
            novarocks_execution_types::TaskFailurePhase::Preparation
        );
        use novarocks_execution_types::failure::FailureProjection;
        let author = novarocks_local_compiler::FragmentCompileError::Invalid(
            "DOP is outside physical domain",
        );
        assert_eq!(failure.fact(), author.failure_fact());
        assert_eq!(failure.detail().as_str(), "Invariant failure (reason 19:2)");
        let replay = fixture.create(&descriptor, &Body::values(2));
        assert_eq!(replay.outcome(), OperationOutcome::Idempotent);
        assert_eq!(replay.acknowledgement().current_status(), &original);
        assert_eq!(fixture.host.installs.load(Ordering::SeqCst), 1);
        let later = fixture.identity(2);
        let later_descriptor =
            descriptor_with(later, UniqueId::new(621, 2), 2, ExchangeTopology::default());
        let accepted = fixture.create(&later_descriptor, &Body::values(2));
        assert_eq!(accepted.outcome(), OperationOutcome::Accepted);
        wait_bounded_root_finished(&fixture, later);
        assert_eq!(fixture.host.installs.load(Ordering::SeqCst), 2);
        assert!(
            fixture
                .node
                .status(fixture.participation, later)
                .installed()
        );
        assert_eq!(
            fixture.node.status(fixture.participation, identity),
            original
        );
        fixture.abort();
    }

    fn wait_bounded_root_finished(fixture: &OwnerFixture, root: TaskIdentity) {
        let status = fixture.node.wait_status(
            fixture.participation,
            root,
            Duration::from_secs(5),
            |status| status.is_terminal(),
        );
        assert_eq!(
            status.state(),
            TaskState::Finished,
            "unexpected actual Root terminal: {status:?}"
        );
    }

    struct PausedRootWorker {
        open: Mutex<bool>,
        changed: std::sync::Condvar,
        started: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    }
    impl crate::root_producer_pool::RootProducerJob for PausedRootWorker {
        fn turn(&self) -> crate::root_producer_pool::RootProducerTurn {
            if let Some(sender) = self.started.lock().unwrap().take() {
                sender.send(()).unwrap();
            }
            let mut open = self.open.lock().unwrap();
            while !*open {
                open = self.changed.wait(open).unwrap();
            }
            crate::root_producer_pool::RootProducerTurn::Complete
        }
        fn cancel(&self) {
            *self.open.lock().unwrap() = true;
            self.changed.notify_all();
        }
        fn cleanup_step(
            &self,
            _phase: u16,
            _predecessors: crate::root_producer_pool::RootCleanupPredecessors,
            _completion: crate::root_producer_pool::RootCleanupCompletion,
        ) -> crate::root_producer_pool::RootCleanupProgress {
            crate::root_producer_pool::RootCleanupProgress::Exited
        }
    }
    struct RootWorkerPause {
        job: Arc<dyn crate::root_producer_pool::RootProducerJob>,
        _registration: crate::root_producer_pool::RootProducerRegistration,
    }
    impl RootWorkerPause {
        fn new(pool: &Arc<RootProducerPool>) -> Self {
            let (sender, receiver) = std::sync::mpsc::sync_channel(1);
            let job: Arc<dyn crate::root_producer_pool::RootProducerJob> =
                Arc::new(PausedRootWorker {
                    open: Mutex::new(false),
                    changed: std::sync::Condvar::new(),
                    started: Mutex::new(Some(sender)),
                });
            let registration = pool
                .reserve_for_test(crate::root_producer_pool::RootCleanupPlan::new(&[]))
                .unwrap()
                .commit(job.clone())
                .unwrap_or_else(|refusal| panic!("fixture work refused: {}", refusal.cause));
            let pause = Self {
                job,
                _registration: registration,
            };
            pause._registration.wake().unwrap();
            receiver.recv_timeout(Duration::from_secs(5)).unwrap();
            pause
        }
        fn open(&self) {
            self.job.cancel();
        }
    }
    impl Drop for RootWorkerPause {
        fn drop(&mut self) {
            self.open();
        }
    }
    struct CallbackPause(Arc<PausedRootWorker>);
    impl Drop for CallbackPause {
        fn drop(&mut self) {
            *self.0.open.lock().unwrap() = true;
            self.0.changed.notify_all();
        }
    }

    #[test]
    fn preparation_rollback_waits_for_the_real_rpc_root_cleanup_job() {
        let fixture = OwnerFixture::new(91_210);
        let pause = RootWorkerPause::new(&fixture.host.inner.root_producer_pool);
        fixture.host.reject_submit.store(true, Ordering::Release);
        let root = fixture.identity(1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_210, 1));
        let receipt = fixture.create(
            &descriptor,
            &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[]),
        );
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted);
        let by = std::time::Instant::now() + Duration::from_secs(5);
        let reporter = loop {
            if let Some(original) = fixture.host.submit_refusal.lock().unwrap().take() {
                break original;
            }
            assert!(
                std::time::Instant::now() < by,
                "actual backend submit was not reached"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while !reporter.current().unwrap().state().is_failure() {
            assert!(
                std::time::Instant::now() < until,
                "the original preparation refusal did not publish"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let before_exit = reporter
            .convergence()
            .expect("the original read binding is still live");
        // The actual Root job is queued behind the original CPU worker. Open
        // it and join before assertions, so an oracle failure cannot strand it.
        pause.open();
        fixture.host.inner.root_producer_pool.shutdown().unwrap();
        assert!(
            !before_exit.actual_stopped(),
            "a queued Cleanup still owns preparation"
        );
        assert!(
            !before_exit.resources_converged(),
            "actual child exit is independent of source acceptance"
        );
        let status = fixture.node.wait_status(
            fixture.participation,
            root,
            Duration::from_secs(5),
            |status| status.is_terminal(),
        );
        assert_eq!(status.state(), TaskState::Failed);
        assert!(!status.installed());
        let original_host = fixture.host.clone();
        let original_manager = fixture.manager.clone();
        drop(pause);
        drop(fixture);
        assert_eq!(
            original_manager
                .rpc_execution_resource_snapshot()
                .active_fragments,
            0
        );
        let available = original_host
            .inner
            .result_retained_limits
            .per_process()
            .get();
        let novarocks_execution::runtime::task::io::ResultWriteAdmission::Granted(original) =
            original_host
                .inner
                .result_retained_budget
                .try_reserve_process(available)
                .unwrap()
        else {
            panic!("actual Node retirement still retains original rollback capacity")
        };
        drop(original);
    }

    #[test]
    fn prepared_rollback_after_driver_shutdown_releases_its_original_registration() {
        let facts = Arc::new(StubParticipationFacts::default());
        let manager = facts.query_manager.clone();
        let host = Arc::new(host(facts.clone()));
        let pause = RootWorkerPause::new(&host.root_producer_pool);
        let root = identity(91_232, 1, 1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_232, 1));
        let actual = host.clone();
        let callback_host = host.clone();
        let (prepared, prepared_rx) = std::sync::mpsc::sync_channel(1);
        let (done, done_rx) = std::sync::mpsc::sync_channel(1);
        let inspector = std::thread::spawn(move || {
            inspect_rpc_receiver(
                &actual,
                facts,
                descriptor.clone(),
                Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[])
                    .input(&descriptor),
                None,
                move |result| {
                    result
                        .as_ref()
                        .expect("the actual prepared kernel exists before driver shutdown");
                    callback_host
                        .execution_runtime
                        .shutdown_driver_execution()
                        .unwrap();
                    prepared.send(()).unwrap();
                },
            );
            done.send(()).unwrap();
        });
        prepared_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the original preparation shut down its actual driver executor");
        assert_eq!(
            manager.rpc_execution_resource_snapshot().active_fragments,
            1,
            "the original registration remains owned while its Root cleanup cannot run"
        );
        pause.open();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("actual Node rollback must exit after the original Root CPU owner releases");
        inspector.join().unwrap();
        host.root_producer_pool.shutdown().unwrap();
        assert_eq!(
            manager.rpc_execution_resource_snapshot().active_fragments,
            0
        );
        assert!(host.execution_runtime.execution_health().is_healthy());
    }

    #[test]
    fn write_commit_root_origin_handoff_precedes_cleanup_and_acceptance_precedes_stop_observer() {
        use novarocks_execution_types::task_execution::status::TerminationDetail;
        let fixture = OwnerFixture::new(91_208);
        let pause = RootWorkerPause::new(&fixture.host.inner.root_producer_pool);
        let root = fixture.identity(1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_208, 1));
        let receipt = fixture.create(
            &descriptor,
            &Body::bounded_root(
                novarocks_result_types::FrozenRootOutput::InternalFacts(
                    novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1,
                ),
                &[1, 2],
            ),
        );
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted);
        let source = fixture.reporter(root);
        let (channel, original_session) = {
            let runtime = fixture.host.inner.task_runtime(root).unwrap();
            (
                runtime.root_channel.clone().unwrap(),
                runtime.root_session_observation.clone().unwrap(),
            )
        };
        let original_control = fixture
            .host
            .controls
            .lock()
            .unwrap()
            .get(&root)
            .cloned()
            .unwrap();
        let cleanup_entered = Arc::new(AtomicBool::new(false));
        let (stopped, stopped_rx) = std::sync::mpsc::sync_channel(1);
        let notifications = Arc::new(AtomicUsize::new(0));
        let observed = notifications.clone();
        let source_for_stop = original_control.clone();
        let status_for_stop = source.clone();
        let session_at_cleanup = original_session.clone();
        let actual_cleanup_entered = cleanup_entered.clone();
        let stop_observer = original_control
            .stop_observable()
            .subscribe(Arc::new(move || {
                // The exact original pool cleanup callback holds its real
                // phase after channel close and before input disposal.
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while !actual_cleanup_entered.load(Ordering::Acquire) {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the original producer must enter its existing cleanup gate"
                    );
                    std::thread::yield_now();
                }
                let session = original_session
                    .upgrade()
                    .expect("the actual adopted Root Session remains alive at its cleanup gate");
                let accepted = source_for_stop.accepted().expect(
                    "the actual Core published the original Root failure before its stop callback",
                );
                session.assert_write_commit_origin_stop_reentry(
                    accepted
                        .originating_failure()
                        .expect("the accepted conclusion owns its original cause"),
                );
                let published = status_for_stop.current().unwrap();
                assert_eq!(
                    published.state(),
                    TaskState::Failing,
                    "the original failure snapshot is published before its stop observer"
                );
                observed.fetch_add(1, Ordering::Release);
                stopped.send((accepted, published)).unwrap();
            }));
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let gate = Arc::new(PausedRootWorker {
            open: Mutex::new(false),
            changed: std::sync::Condvar::new(),
            started: Mutex::new(None),
        });
        let cleanup_pause = CallbackPause(gate.clone());
        let cleanup_session = session_at_cleanup
            .upgrade()
            .expect("the original adopted Session is still owned before opening its CPU gate");
        cleanup_session.observe_cleanup_close_for_test(Box::new(move || {
            // This callback belongs to the actual original pool cleanup phase1.
            // Generic writable notifications neither nominate nor block it.
            let session = session_at_cleanup
                .upgrade()
                .expect("the original Session remains alive in its actual cleanup callback");
            let transferred = session.assert_write_commit_origin_handoff_at_cleanup();
            cleanup_entered.store(true, Ordering::Release);
            sender.send(transferred).unwrap();
            let mut open = gate.open.lock().unwrap();
            while !*open {
                open = gate.changed.wait(open).unwrap();
            }
        }));
        drop(cleanup_session);
        pause.open();
        let transferred_at_cleanup = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            channel.is_closed(),
            "the original cleanup channel close really returned"
        );
        let (accepted_at_stop, published_at_stop) = stopped_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the actual adopted runtime cut must notify its original Root observer");
        let accepted_at_cleanup = original_control
            .accepted()
            .expect("the same original accepted source remains owned during cleanup");
        assert!(
            Arc::ptr_eq(&accepted_at_stop, &accepted_at_cleanup),
            "the callback and real cleanup observe the same original accepted source"
        );
        assert_eq!(notifications.load(Ordering::Acquire), 1);
        use novarocks_execution_types::failure::FailureProjection;
        assert_eq!(
            accepted_at_stop
                .originating_failure()
                .expect("the original accepted write_commit failure")
                .failure_fact(),
            transferred_at_cleanup,
            "the local handoff and later Core acceptance retain the same original failure fact"
        );
        // All source/reentry/one-notification assertions belong to this real
        // still-live Root cleanup window. Retiring the Task later also wakes
        // stop observers; that different lifetime is not this subscription.
        drop(stop_observer);
        drop(accepted_at_stop);
        drop(accepted_at_cleanup);
        // Release real work and observe its actual terminal before assertions;
        // an intended RED must not strand the producer or its retained input.
        drop(cleanup_pause);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let terminal = loop {
            let status = source.current().unwrap();
            if status.is_terminal() || std::time::Instant::now() >= deadline {
                break status;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        assert_eq!(
            terminal.state(),
            TaskState::Failed,
            "actual codec failure must finish after cleanup"
        );
        let Some(TerminationDetail::Failed(failure)) = published_at_stop.termination() else {
            panic!("actual originating failure required");
        };
        assert_eq!(failure.category(), TaskFailureCategory::Internal);
        assert_eq!(
            published_at_stop.termination(),
            terminal.termination(),
            "cleanup/stop observations cannot replace the accepted origin"
        );
    }

    #[test]
    fn bounded_root_seal_preserves_worker_abort_before_stop_notification_fanout() {
        use novarocks_execution::runtime::task::io::RootWorkExitProgress;
        use novarocks_execution_types::task_execution::status::TerminationDetail;
        for (query, cause) in [
            (91_205, AbortCause::QueryFailed),
            (91_206, AbortCause::PeerTaskFailed),
            (91_207, AbortCause::LeaseExpired),
        ] {
            let fixture = OwnerFixture::new(query);
            let pause = RootWorkerPause::new(&fixture.host.inner.root_producer_pool);
            let (sender, receiver) = std::sync::mpsc::sync_channel(1);
            let fanout_gate = Arc::new(PausedRootWorker {
                open: Mutex::new(false),
                changed: std::sync::Condvar::new(),
                started: Mutex::new(None),
            });
            let fanout_pause = CallbackPause(fanout_gate.clone());
            let root = fixture.identity(1);
            let descriptor = consistent_descriptor(root, UniqueId::new(query, 1));
            let receipt = fixture.create(
                &descriptor,
                &Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]),
            );
            assert_eq!(receipt.outcome(), OperationOutcome::Accepted, "{receipt:?}");
            let source = fixture.reporter(root);
            // Accepted and the host's receiver map precede Worker installation.
            // The original five-second observation budget covers installation
            // and the actual stop-notification gate; it is never restarted.
            let abort_deadline = std::time::Instant::now() + Duration::from_secs(5);
            let installed = loop {
                let current = source.current().unwrap();
                if current.installed() && current.state() == TaskState::Running {
                    break Some(current);
                }
                if current.is_terminal() || std::time::Instant::now() >= abort_deadline {
                    break None;
                }
                std::thread::sleep(Duration::from_millis(1));
            };
            if installed.is_none() {
                pause.open();
                drop(fanout_pause);
                let pool_exit = fixture.host.inner.root_producer_pool.shutdown();
                let completion_exit = fixture.host.inner.completion_supervisor.shutdown();
                assert!(pool_exit.is_ok(), "{pool_exit:?}");
                assert!(completion_exit.is_ok(), "{completion_exit:?}");
                panic!(
                    "the real root was not Installed and Running: {:?}",
                    source.current()
                );
            }
            let (channel, original_session) = {
                let runtime = fixture.host.inner.task_runtime(root).unwrap();
                (
                    runtime.root_channel.clone().unwrap(),
                    // Observe the actual Session before opening the producer gate.
                    // Its receiver can retire independently of the Stop callback.
                    runtime
                        .root_session_observation
                        .as_ref()
                        .unwrap()
                        .upgrade()
                        .expect("original paused Root producer"),
                )
            };
            let original_control = fixture
                .host
                .controls
                .lock()
                .unwrap()
                .get(&root)
                .cloned()
                .expect("the original installed runtime control");
            let notice_control = original_control.clone();
            let notice_source = source.clone();
            let notice_channel = Arc::downgrade(&channel);
            let notification_exited = Arc::new(AtomicBool::new(false));
            let callback_exited = notification_exited.clone();
            let first_notification = AtomicBool::new(true);
            let stop_observer = original_control
                .stop_observable()
                .subscribe(Arc::new(move || {
                    if !first_notification.swap(false, Ordering::AcqRel) {
                        return;
                    }
                    // Sample at the actual execution notification entry. A later
                    // external read cannot stand in for seal/publication order.
                    let sealed = notice_channel
                        .upgrade()
                        .is_some_and(|root| root.is_closed());
                    let published = notice_source.current().unwrap();
                    let accepted = notice_control.accepted();
                    let stopped = notice_control.is_stopped();
                    sender.send((sealed, published, accepted, stopped)).unwrap();
                    let mut open = fanout_gate.open.lock().unwrap();
                    while !*open {
                        open = fanout_gate.changed.wait(open).unwrap();
                    }
                    callback_exited.store(true, Ordering::Release);
                }));
            let control = fixture.node.control.clone();
            let original_deadline = fixture.node.deadline();
            let participation = fixture.participation;
            let abort = std::thread::spawn(move || {
                super::super::tests::node_fixture::await_original(control.abort(
                    novarocks_execution_types::AbortParticipation::new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        participation,
                        cause,
                    ),
                    original_deadline,
                ))
                .expect("the original Abort delivery")
            });
            let reached_fanout = receiver
                .recv_timeout(abort_deadline.saturating_duration_since(std::time::Instant::now()));
            // The callback retains its entry sample while the original
            // physical Stop notification body remains held in the gate.
            pause.open();
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let producer_exited = loop {
                let actual = original_session.producer_exit_progress();
                if actual != RootWorkExitProgress::Pending || std::time::Instant::now() >= deadline
                {
                    break actual;
                }
                std::thread::sleep(Duration::from_millis(1));
            };
            drop(original_session);
            let charged_before_stop_exit = fixture.node.control.metrics_snapshot().active_tasks;
            // Every final assertion follows actual fan-out exit and completion
            // cleanup, even when the intended observation would be RED.
            // End this internal metadata loan while the original Stop body
            // still keeps Task/Participation retirement behind its actual exit.
            let notification_still_running = !notification_exited.load(Ordering::Acquire);
            drop(stop_observer);
            drop(channel);
            drop(fanout_pause);
            // The callback uses a separate executor. Wait for the original
            // terminal observation on the same deadline as producer exit.
            let terminal = loop {
                let current = source.current().unwrap();
                if current.is_terminal() || std::time::Instant::now() >= deadline {
                    break current;
                }
                std::thread::sleep(Duration::from_millis(1));
            };
            let abort_result = abort.join().map(|original| {
                let accepted = matches!(
                    original.body(),
                    novarocks_worker::WorkerParticipationReplyBody::Participation(ack)
                        if ack.outcome == OperationOutcome::Accepted
                );
                // The same real R delivery must exit before Node's true join.
                drop(original);
                accepted
            });
            let pool_exit = fixture.host.inner.root_producer_pool.shutdown();
            let completion_exit = fixture.host.inner.completion_supervisor.shutdown();
            // The Node owns the actual Stop call, report and capture joins.
            // A terminal snapshot alone does not prove any of those exits.
            drop(fixture);
            let (root_sealed, at_seal, accepted, stopped) = reached_fanout.unwrap_or_else(|error| {
                panic!("real stop-notification gate was not reached: {error:?}; pool exit={pool_exit:?}; completion exit={completion_exit:?}")
            });
            assert!(
                root_sealed,
                "Worker must seal the real root before stop-notification fanout"
            );
            assert!(stopped, "the original stop flag precedes its notification");
            let accepted = accepted.expect("the original conclusion precedes stop notification");
            assert_eq!(
                accepted.neutral().conclusion(),
                &novarocks_execution_types::TaskConclusion::Terminated(TerminationDetail::Aborted(
                    cause
                )),
            );
            assert_eq!(
                producer_exited,
                RootWorkExitProgress::Exited,
                "the original Root producer exits independently of the held stop-notification tail"
            );
            assert_eq!(
                charged_before_stop_exit, 1,
                "the same Task capacity remains owned by its still-live Stop call"
            );
            assert!(
                notification_still_running && notification_exited.load(Ordering::Acquire),
                "Root CPU exit does not stand in for the real Stop notification exit"
            );
            assert!(abort_result.unwrap(), "the original Abort was accepted");
            assert_eq!(at_seal.state(), TaskState::Aborting);
            assert_eq!(
                at_seal.termination(),
                Some(&TerminationDetail::Aborted(cause))
            );
            assert_eq!(
                terminal.state(),
                TaskState::Aborted,
                "the real Task must finish after its stop-notification tail exits: {terminal:?}"
            );
            assert_eq!(
                terminal.termination(),
                Some(&TerminationDetail::Aborted(cause))
            );
            assert!(pool_exit.is_ok(), "{pool_exit:?}");
            assert!(completion_exit.is_ok(), "{completion_exit:?}");
        }
    }

    fn bounded_read(
        root: TaskIdentity,
        kind: novarocks_result_types::RootOutputKind,
    ) -> novarocks_execution_types::root_result::RootResultRead {
        novarocks_execution_types::root_result::RootResultRead::try_new(
            root,
            novarocks_result_types::RootProfileId::V1,
            kind,
            Some(NonZeroU64::new(1).unwrap()),
            0,
            Duration::from_millis(1),
        )
        .unwrap()
    }

    fn assert_single_row_end_without_ack(
        fixture: &OwnerFixture,
        root: TaskIdentity,
        data: &novarocks_execution_types::root_result::RootResultData,
        runtime: &tokio::runtime::Runtime,
    ) {
        use novarocks_execution_types::root_result::{RootReadOutcome, RootResultRead};
        use novarocks_result_types::RootProfileId;
        assert_eq!(data.sequence().get(), 1);
        if let Some(end) = data.end_after_data() {
            assert_eq!(end.output_rows, 1);
            assert_eq!(end.sequence.get(), 2);
        }
        // A complete small row may precede knowledge of EOS. Published Data
        // is immutable, so a separate End is equally valid. Read it without
        // ACKing Data; FINISHED was already observed before either read.
        let request = RootResultRead::try_new(
            root,
            RootProfileId::V1,
            data.kind(),
            Some(NonZeroU64::new(2).unwrap()),
            0,
            Duration::from_millis(1),
        )
        .unwrap();
        let read = fixture
            .begin_read(&request)
            .expect("finished root must retain its independent End");
        let delivery = runtime.block_on(read.read()).unwrap();
        assert_eq!(delivery.reply().accepted_consumed, 0);
        let RootReadOutcome::End(end) = &delivery.reply().outcome else {
            panic!("finished root must offer End: {:?}", delivery.reply());
        };
        assert_eq!(end.output_rows, 1);
        assert_eq!(end.sequence.get(), 2);
    }

    #[test]
    fn bounded_root_count_finishes_before_read_and_survives_task_retirement() {
        use novarocks_execution_types::root_result::RootReadOutcome;
        use novarocks_result_types::{FrozenRootOutput, RootOutputKind};
        let fixture = OwnerFixture::new(91_001);
        let root = fixture.identity(1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_001, 1));
        let receipt = fixture.create(
            &descriptor,
            &Body::bounded_root(FrozenRootOutput::CountOnly, &[4, 5, 6]),
        );
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted, "{receipt:?}");
        wait_bounded_root_finished(&fixture, root);
        let retired_by = std::time::Instant::now() + Duration::from_secs(5);
        while fixture.host.inner.task_runtime(root).is_some() {
            assert!(
                std::time::Instant::now() < retired_by,
                "actual producer receiver did not retire"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let read = bounded_read(root, RootOutputKind::CountOnly);
        let first = fixture
            .begin_read(&read)
            .expect("retired producer lost participation output");
        let first = runtime.block_on(first.read()).unwrap();
        assert!(
            matches!(first.reply().outcome, RootReadOutcome::End(end) if end.output_rows == 3 && end.sequence.get() == 1)
        );
        let reply = first.reply().clone();
        drop(first);
        let replay = fixture
            .begin_read(&read)
            .expect("participation cannot replay End");
        let replay = runtime.block_on(replay.read()).unwrap();
        assert_eq!(replay.reply(), &reply);
        fixture.quiesce();
        let control = fixture.node.control.clone();
        let participation = fixture.participation;
        let deadline = fixture.node.deadline();
        let (sent, received) = std::sync::mpsc::sync_channel(1);
        let release = std::thread::spawn(move || {
            loop {
                let original = super::super::tests::node_fixture::await_original(control.release(
                    ReleaseParticipation::new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        participation,
                    ),
                    deadline,
                ))
                .unwrap();
                match original.body() {
                    novarocks_worker::WorkerParticipationReplyBody::Release {
                        release: novarocks_execution_types::ReleaseOutcome::NotReady,
                        ..
                    } => {
                        drop(original);
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    novarocks_worker::WorkerParticipationReplyBody::Release {
                        release:
                            novarocks_execution_types::ReleaseOutcome::Released
                            | novarocks_execution_types::ReleaseOutcome::AlreadyTerminal,
                        ..
                    } => {
                        sent.send(original)
                            .unwrap_or_else(|_| panic!("original Release receiver exited"));
                        break;
                    }
                    other => panic!("unexpected original Release reply: {other:?}"),
                }
            }
        });

        let sealed_by = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if fixture
                .node
                .control
                .try_root_ownership_snapshot()
                .is_some_and(|actual| actual.sealed == 1)
            {
                break;
            }
            assert!(
                std::time::Instant::now() < sealed_by,
                "original Release did not seal Root"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            matches!(
                received.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ),
            "End delivery remains an actual holder"
        );
        let refused = fixture
            .begin_read(&read)
            .err()
            .expect("sealed Root must refuse a new read");
        assert!(
            matches!(
                refused.kind(),
                novarocks_worker::WorkerRootReadErrorKind::AdmissionRefused
            ) || matches!(
                refused.channel_error(),
                Some(novarocks_worker::root_result_channel::RootChannelError::Closed)
            ) || (refused.kind() == novarocks_worker::WorkerRootReadErrorKind::Channel
                && refused.closed_frontier() == Some(0)),
            "the original seal refuses new reads without consuming the held End: {refused:?}"
        );
        drop(refused);
        drop(replay);
        let released = received
            .recv_timeout(Duration::from_secs(5))
            .expect("last delivery exit must release original R");
        assert!(matches!(
            released.body(),
            novarocks_worker::WorkerParticipationReplyBody::Release {
                release: novarocks_execution_types::ReleaseOutcome::Released,
                ..
            }
        ));
        drop(released);
        release.join().unwrap();
        fixture.host.inner.root_producer_pool.shutdown().unwrap();
    }

    #[test]
    fn bounded_root_dop_64_values_collapse_counts_actual_rows_once() {
        use novarocks_execution_types::root_result::RootReadOutcome;
        use novarocks_result_types::{FrozenRootOutput, RootOutputKind};
        let fixture = OwnerFixture::new_with_participation_dop(91_009, 64);
        let root = fixture.identity(1);
        let descriptor = descriptor_with(
            root,
            UniqueId::new(91_009, 1),
            64,
            ExchangeTopology::default(),
        );
        let mut body = Body::bounded_root(FrozenRootOutput::CountOnly, &[1, 2]);
        body.set_dop(64);
        let receipt = fixture.create(&descriptor, &body);
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted, "{receipt:?}");
        wait_bounded_root_finished(&fixture, root);
        let read = fixture
            .begin_read(&bounded_read(root, RootOutputKind::CountOnly))
            .expect("participation lost count");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let delivery = runtime.block_on(read.read()).unwrap();
        assert!(
            matches!(delivery.reply().outcome, RootReadOutcome::End(end) if end.output_rows == 2)
        );
        drop(delivery);
        fixture.abort();
        fixture.host.inner.root_producer_pool.shutdown().unwrap();
    }

    #[test]
    fn bounded_root_client_bytes_finish_without_legacy_arrow_or_ack() {
        use novarocks_execution_types::root_result::RootReadOutcome;
        use novarocks_result_types::{
            ClientRenderSchema, FrozenRootOutput, RenderColumn, RenderField, RenderPresentation,
            RenderType, RootOutputKind,
        };
        let schema = ClientRenderSchema::try_new(
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
            vec![RenderColumn {
                source_ordinal: 0,
                source_slot: Some(0),
                name: "v".into(),
                field: RenderField {
                    nullable: false,
                    render_type: RenderType::SignedInteger(64),
                    presentation: RenderPresentation::TrinoValue,
                },
            }],
            1,
        )
        .unwrap();
        let fixture = OwnerFixture::new_with_legacy_root_limit(91_002, 1, 16 * 1024 * 1024);
        assert_eq!(
            fixture.host.inner.result_retained_limits.per_root().get(),
            16 * 1024 * 1024
        );
        let root = fixture.identity(1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_002, 1));
        let receipt = fixture.create(
            &descriptor,
            &Body::bounded_root(FrozenRootOutput::ClientRows(schema), &[42]),
        );
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted, "{receipt:?}");
        wait_bounded_root_finished(&fixture, root);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let read = fixture
            .begin_read(&bounded_read(root, RootOutputKind::ClientRows))
            .expect("finished root absent");
        let delivery = runtime.block_on(read.read()).unwrap();
        let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
            panic!("root did not encode client bytes")
        };
        assert_eq!(data.body().as_ref(), b"\x04\0\0\0[42]");
        assert_single_row_end_without_ack(&fixture, root, data, &runtime);
        drop(delivery);
        fixture.abort();
        fixture.host.inner.root_producer_pool.shutdown().unwrap();
    }

    #[test]
    fn bounded_statistics_root_runs_real_wire_decode_driver_and_participation_channel() {
        use novarocks_execution_types::root_result::RootReadOutcome;
        use novarocks_result_types::{InternalResultDomain, RootOutputKind};
        let fixture = OwnerFixture::new(91_005);
        let root = fixture.identity(1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_005, 2));
        let receipt = fixture.create(&descriptor, &Body::bounded_statistics());
        assert_eq!(receipt.outcome(), OperationOutcome::Accepted, "{receipt:?}");
        wait_bounded_root_finished(&fixture, root);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let read = fixture
            .begin_read(&bounded_read(
                root,
                RootOutputKind::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
            ))
            .expect("finished statistics root absent");
        let delivery = runtime.block_on(read.read()).unwrap();
        let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
            panic!("statistics root did not encode STA1 bytes");
        };
        assert_eq!(
            data.body().as_ref(),
            &[
                83, 84, 65, 49, 36, 0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 7, 0,
                0, 0, 116, 104, 101, 116, 97, 255, 0, 3
            ]
        );
        assert_single_row_end_without_ack(&fixture, root, data, &runtime);
        drop(delivery);
        fixture.abort();
        fixture.host.inner.root_producer_pool.shutdown().unwrap();
    }

    #[test]
    fn statistics_host_refuses_an_unprotected_source_before_channel_installation() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(facts.clone()));
        let root = identity(91_007, 1, 1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_007, 1));
        let body = Body::bounded_root(
            novarocks_result_types::FrozenRootOutput::InternalFacts(
                novarocks_result_types::InternalResultDomain::StatisticsArtifactV1,
            ),
            &[1],
        );
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let error = result
                    .as_ref()
                    .expect_err("the actual backend install must refuse this input");
                use novarocks_execution_types::failure::{FailureClass, domain};
                let author = assert_host_refusal_source::<super::RootPreparationFailure>(
                    error,
                    TaskFailureCategory::Internal,
                    expected_refusal_fact(FailureClass::Invariant, domain::RPC, 9400),
                    "Invariant failure (reason 13:9400)",
                );
                assert!(matches!(
                    author,
                    super::RootPreparationFailure::StatisticsSource
                ));
                assert_eq!(
                    author.to_string(),
                    "StatisticsArtifactV1 requires its bounded final Unpivot source"
                );
            },
        );
        assert!(host.task_runtime(root).is_none());
        host.root_producer_pool.shutdown().unwrap();
    }

    #[test]
    fn statistics_host_rejects_a_field_id_that_the_generic_unpivot_would_accept() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(facts.clone()));
        let root = identity(91_006, 1, 1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_006, 1));
        let body = Body::bounded_statistics_with_field_id(0);
        let available = host.result_retained_limits.per_process().get();
        let reserve_remaining = |phase| {
            let novarocks_execution::runtime::task::io::ResultWriteAdmission::Granted(credit) =
                host.result_retained_budget
                    .try_reserve_process(available)
                    .unwrap()
            else {
                panic!("Statistics capacity is still retained {phase}");
            };
            drop(credit);
        };
        reserve_remaining("before installation");
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let error = result
                    .as_ref()
                    .expect_err("generic Unpivot must not replace the protected Statistics source");
                assert!(
                    format!("{error:?}")
                        .contains("statistics field IDs must be positive and unique"),
                    "unexpected Statistics preparation refusal: {error:?}"
                );
            },
        );
        assert!(host.task_runtime(root).is_none());
        // Prepare rollback activates asynchronous producer cleanup. Joining
        // proves the last worker pin has exited; shutdown keeps the pool's
        // original fixed reservation, so the full-capacity oracle is unchanged.
        host.root_producer_pool.shutdown().unwrap();
        reserve_remaining("after rollback and physical worker exit");
    }

    #[test]
    fn bounded_root_provisional_install_rolls_back_actual_session_metadata() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(facts.clone()));
        let root = identity(91_003, 1, 1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_003, 1));
        let body = Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[1]);
        let prepared_host = host.clone();
        inspect_rpc_receiver(
            &host,
            facts.clone(),
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                assert_eq!(
                    result
                        .as_ref()
                        .expect("actual bounded Root installs")
                        .facts()
                        .sink_kind(),
                    FragmentSinkKind::Result
                );
                let runtime = prepared_host
                    .task_runtime(root)
                    .expect("the actual provisional receiver");
                let channel = runtime.root_channel.as_ref().expect("the same actual Root");
                assert_eq!(channel.spec().task, root);
                assert!(
                    !channel.physical_idle(),
                    "prepared drivers retain covered Session metadata"
                );
            },
        );
        assert!(host.task_runtime(root).is_none());
        assert_eq!(
            facts
                .query_manager
                .rpc_execution_resource_snapshot()
                .active_fragments,
            0
        );
        host.root_producer_pool.shutdown().unwrap();
        let available = host.result_retained_limits.per_process().get();
        let novarocks_execution::runtime::task::io::ResultWriteAdmission::Granted(original) = host
            .result_retained_budget
            .try_reserve_process(available)
            .unwrap()
        else {
            panic!("actual Node rollback and H still retain original Root capacity")
        };
        drop(original);
    }

    #[test]
    fn bounded_root_unknown_internal_domain_keeps_author_protocol_fact_before_channel_install() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(facts.clone()));
        let root = identity(91_004, 1, 1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_004, 1));
        let mut body = Body::bounded_root(novarocks_result_types::FrozenRootOutput::CountOnly, &[]);
        body.mutate_package(|package| {
            use novarocks_proto::{physical_package_v2::fragment_sink, result::root_output_kind};
            let sink = package.fragment.as_mut().unwrap().sink.as_mut().unwrap();
            let fragment_sink::Kind::RootResult(contract) = sink.kind.as_mut().unwrap() else {
                unreachable!()
            };
            contract.output_kind.as_mut().unwrap().kind =
                Some(root_output_kind::Kind::InternalFacts(1));
        });
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let error = result
                    .as_ref()
                    .expect_err("the actual backend install must refuse this input");
                use novarocks_execution_types::failure::{
                    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
                };
                let failure = error;
                let author = crate::worker_test_support::find_source::<
                    novarocks_rpc_codec::error::ProtocolError,
                >(failure)
                .expect("the exact codec source remains in the local error chain");
                assert!(matches!(
                    author.kind(),
                    novarocks_rpc_codec::error::ProtocolErrorKind::InvalidValue
                ));
                assert_eq!(
                    author.path(),
                    &novarocks_rpc_codec::error::FieldPath::root("fragment.sink.root_result")
                        .field("output_kind")
                        .field("internal_facts")
                );
                let expected = FailureFact::new(
                    FailureClass::Data,
                    FailureReason::new(domain::PROTOCOL, std::num::NonZeroU16::new(3).unwrap()),
                );
                assert_eq!(author.failure_fact(), expected);
                assert_eq!(failure.failure_fact(), expected);
            },
        );
        assert!(host.task_runtime(root).is_none());
        host.root_producer_pool.shutdown().unwrap();
    }
    #[test]
    fn bounded_root_installed_statistics_domain_admits_its_typed_producer() {
        let facts = Arc::new(StubParticipationFacts::default());
        let host = Arc::new(host(facts.clone()));
        let root = identity(91_005, 1, 1);
        let descriptor = consistent_descriptor(root, UniqueId::new(91_005, 1));
        let body = Body::bounded_statistics();
        let installed_host = host.clone();
        inspect_rpc_receiver(
            &host,
            facts,
            descriptor.clone(),
            body.input(&descriptor),
            None,
            move |result| {
                let installed = result
                    .as_ref()
                    .expect("an admitted statistics producer installs its actual typed root");
                assert_eq!(installed.facts().sink_kind(), FragmentSinkKind::Result);
                assert!(installed_host.task_runtime(root).is_some());
            },
        );
        assert!(
            host.task_runtime(root).is_none(),
            "actual Node drain retires the prepared kernel"
        );
        host.root_producer_pool.shutdown().unwrap();
    }

    /// Hosts composed with the compiled-package interpreter: the static
    /// carrier is a physical package, received, provider-validated and
    /// compiled during preparation.
    pub(crate) mod compiled_package_host {
        mod iceberg_read {
            include!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/src/worker_task_execution/execution_host/tests/iceberg_read.rs"
            ));
        }
        mod expression_owner_tests {
            include!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/src/worker_task_execution/execution_host/expression_owner_tests.rs"
            ));
        }
        mod schema_owner_tests {
            include!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/src/worker_task_execution/execution_host/schema_owner_tests.rs"
            ));
        }
        use super::*;
        use std::collections::BTreeMap;

        use crate::compiled_runtime_filter::CompiledRuntimeFilterEndpoints;
        use crate::worker_task_execution::compiled_package::{
            CompiledPackageCompiler, CompiledPackageError, CompiledPackageInterpreter,
            CompiledTaskOptions, CompiledTaskProgram,
        };
        use novarocks_connector_api::PureProviderProgramCatalog;
        use novarocks_functions::{ConstantValidation, PureEngineFunctionCatalog};
        use novarocks_physical_plan::{
            FragmentId, FragmentPackage, FragmentPackageAdmission, FragmentSink,
            FrozenFragmentPruning, NodeKind, PipelineDopDomain, PlanLimits, PlanVersionId,
            PropertyProofProjectionLimits, extract_fragment_packages,
        };
        use novarocks_plan_codec::physical_package_v2::encode_fragment_package;
        use novarocks_plan_codec::physical_package_v2::test_support::{
            decode_limits, types_projection_limits,
        };
        use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
        use novarocks_rpc_codec::creation::decode_task_assignment;
        use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
        use novarocks_sql::compiler::{
            DEFAULT_COMPLETION_LIMITS, SessionOptimizerSettings, SqlCompileControl,
            SqlCompileIntent, SqlCompiler, SqlFinalPlanCompileRequest, SqlPlanningEnvironment,
            SqlSessionContext, SqlStatementInput,
        };

        struct Unbounded;
        impl PureCompileControl for Unbounded {
            fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
                Ok(())
            }
        }

        // Explicit fixture admission; these values are not production defaults.
        pub(crate) fn constants() -> ConstantValidation {
            novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
                max_rows: 16,
                max_array_nodes: 128,
                max_logical_elements: 1024,
                max_retained_buffer_bytes: 1 << 20,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            })
        }

        /// A real sealed RAND-only subset; `SELECT 1` binds no function, but
        /// the compiler refuses an empty pure catalog. Not the Server catalogue.
        pub(crate) fn sealed_rand_subset() -> PureEngineFunctionCatalog {
            crate::test_catalogue::rand_subset()
        }

        pub(crate) fn interpreter() -> CompiledPackageInterpreter<std::convert::Infallible> {
            interpreter_with_functions(Arc::new(sealed_rand_subset()))
        }

        pub(super) fn interpreter_with_functions(
            functions: Arc<PureEngineFunctionCatalog>,
        ) -> CompiledPackageInterpreter<std::convert::Infallible> {
            let providers = PureProviderProgramCatalog::<std::convert::Infallible>::try_new(
                &[],
                vec![],
                &Unbounded,
            )
            .expect("empty provider catalog");
            CompiledPackageInterpreter::new(
                FragmentDecodeResourceModel::try_new(&Unbounded).expect("decode model"),
                decode_limits(),
                functions,
                Arc::new(providers),
            )
        }

        pub(crate) fn window_interpreter() -> CompiledPackageInterpreter<std::convert::Infallible> {
            interpreter_with_functions(crate::test_catalogue::row_number())
        }

        fn compiled_host(facts: Arc<StubParticipationFacts>) -> RpcTaskExecutionHost {
            host(facts).with_compiled_package_compiler(Arc::new(interpreter()))
        }

        /// The real interpreter, with the package's runtime-filter binding
        /// table replaced, so a host can be handed a program and a table that
        /// disagree.
        struct RenumberedCompiler {
            inner: CompiledPackageInterpreter<std::convert::Infallible>,
            runtime_filters: CompiledRuntimeFilterEndpoints,
        }

        impl CompiledPackageCompiler for RenumberedCompiler {
            fn compile(
                &self,
                package: &[u8],
                options: CompiledTaskOptions,
                creation: &mut novarocks_scalar_types::ValueSchemaCreation<
                    '_,
                    crate::worker_task_execution::TypeConstructionError,
                >,
                type_scopes: &crate::worker_task_execution::CompiledTypeScopes<'_, '_>,
                control: &dyn PureCompileControl,
            ) -> Result<CompiledTaskProgram, CompiledPackageError> {
                let mut compiled =
                    self.inner
                        .compile(package, options, creation, type_scopes, control)?;
                compiled.runtime_filters = self.runtime_filters.clone();
                Ok(compiled)
            }
            fn compile_with_metadata_hosts(
                &self,
                package: &[u8],
                options: CompiledTaskOptions,
                creation: &mut novarocks_scalar_types::ValueSchemaCreation<
                    '_,
                    crate::worker_task_execution::TypeConstructionError,
                >,
                type_scopes: &crate::worker_task_execution::CompiledTypeScopes<'_, '_>,
                control: &dyn PureCompileControl,
                type_host: &mut crate::worker_task_execution::TypeMaterializationHost<'_>,
                project_host: &mut crate::worker_task_execution::ProjectMetadataHost<'_>,
            ) -> Result<CompiledTaskProgram, CompiledPackageError> {
                let mut compiled = self.inner.compile_with_metadata_hosts(
                    package,
                    options,
                    creation,
                    type_scopes,
                    control,
                    type_host,
                    project_host,
                )?;
                compiled.runtime_filters = self.runtime_filters.clone();
                Ok(compiled)
            }
        }

        /// The producer fragment of a real `SELECT 1` in v2 bytes, and the
        /// consumer exchange node it streams to.
        struct CandidateTypeFeeAudit {
            verdict: Result<
                usize,
                novarocks_plan_codec::host_projection_v2::ProjectionFailure<
                    novarocks_plan_codec::physical_type_v2::TypeCodecError,
                    crate::type_construction::TypeConstructionError,
                >,
            >,
            original_creator_bytes: usize,
            scoped_creator_bytes: usize,
            remaining_after_exit: i64,
        }

        type NamespaceAuditResult = Result<
            (
                novarocks_physical_plan::ConstantPools,
                novarocks_plan_codec::physical_constant_v2::ConstantNamespaceResourceFacts,
            ),
            novarocks_plan_codec::host_projection_v2::ProjectionFailure<
                novarocks_plan_codec::physical_constant_v2::PhysicalConstantCodecError,
                crate::type_construction::TypeConstructionError,
            >,
        >;

        fn candidate_pool_namespace_audit(
            cap: Option<usize>,
        ) -> (
            NamespaceAuditResult,
            Arc<novarocks_execution::runtime::layout_probe::LayoutProbe>,
            usize,
        ) {
            use crate::type_construction::{TypeConstruction, TypeFactory};
            use novarocks_execution::runtime::layout_probe::LayoutProbe;
            use novarocks_plan_codec::physical_constant_v2::prepare_constant_namespace_input_derived_with_factory_in;
            use novarocks_plan_codec::physical_package_v2::prepare_package_wire_in;
            use novarocks_plan_codec::physical_type_v2::decode_package_type_table_with_factory_in;
            use novarocks_scalar_types::{CompileCheckpoints, ValueSchemaCreation};
            let (raw, _) = select_one_producer();
            // Preserve the actual complete FE package/request/control graph.
            // A second unused record has its own ID and the same real source
            // Field/FVT; unused records remain subject to the whole namespace.
            let mut authored =
                novarocks_proto::physical_package_v2::FragmentPackage::decode(raw.as_slice())
                    .unwrap();
            let mut extra = authored
                .constants
                .first()
                .expect("SELECT 1 uses an admitted constant record")
                .clone();
            extra.id = authored
                .constants
                .iter()
                .map(|record| record.id)
                .max()
                .unwrap()
                .checked_add(1)
                .unwrap();
            authored.constants.push(extra);
            let raw = authored.encode_to_vec();
            let tracker = LayoutProbe::new("candidate cumulative pool namespace");
            let actual = TypeConstruction::try_observed(tracker.clone(), &Unbounded).unwrap();
            let mut work = CompileCheckpoints::try_new(&Unbounded, CompilePhase::Decode).unwrap();
            let model = FragmentDecodeResourceModel::try_new(&Unbounded).unwrap();
            let prepared = prepare_package_wire_in(
                &raw,
                &model,
                decode_limits().wire,
                &mut |_| Ok(()),
                &mut work,
            )
            .unwrap();
            let usage = prepared.projection().usage;
            actual
                .request_opaque_upper_bound(usage.peak_requested_heap_bytes_upper)
                .unwrap();
            let wire = prepared.materialize_in(&mut |_| Ok(()), &mut work).unwrap();
            let source = usage
                .input_bytes
                .checked_add(usage.root_inline_bytes)
                .unwrap()
                .checked_add(usage.peak_requested_heap_bytes_upper)
                .unwrap();
            let mut exact = |layout| actual.request_layout(layout);
            let mut opaque = |bytes| actual.request_opaque_upper_bound(bytes);
            let mut creator =
                ValueSchemaCreation::new(actual.storage_lifetime(), &mut exact, &mut opaque);
            let type_factory = TypeFactory::new(&actual);
            let types = decode_package_type_table_with_factory_in(
                &wire,
                source,
                types_projection_limits(),
                &mut creator,
                &type_factory,
                &mut work,
            )
            .unwrap();
            let factory = TypeFactory::new(&actual);
            let mut admit = |facts: &novarocks_plan_codec::physical_constant_v2::ConstantNamespaceResourceFacts| {
                if cap.is_some_and(|limit| facts.new_allocation_request_bytes_upper_bound > limit) {
                    return Err(CompileControlError::ResourceExhausted.into());
                }
                Ok(())
            };
            let result = prepare_constant_namespace_input_derived_with_factory_in(
                &wire.constants,
                &types,
                types.source_metadata_namespace(),
                &factory,
                &mut admit,
                &mut work,
            )
            .and_then(|prepared| {
                prepared.materialize_with_factory_in(&factory, &mut admit, &mut work)
            });
            let quoted = factory.construction_request_bytes_upper_bound();
            {
                let _factory = factory;
            }
            drop(types);
            {
                let _type_factory = type_factory;
            }
            drop(creator);
            drop(wire);
            drop(work);
            drop(actual);
            (result, tracker, quoted)
        }

        #[test]
        fn candidate_pool_namespace_reports_original_request_facts_and_keeps_caller_refusal() {
            use novarocks_plan_codec::host_projection_v2::ProjectionFailure;
            use novarocks_plan_codec::physical_constant_v2::PhysicalConstantCodecError;
            let (result, tracker, quoted) = candidate_pool_namespace_audit(None);
            let (pools, facts) = result.unwrap();
            assert_eq!(facts.record_count, 2);
            assert_eq!(pools.entries().len(), 2);
            for pool in pools.entries().values() {
                assert_eq!(pool.value(0).unwrap().try_i64().unwrap(), Some(1));
                assert!(!pool.value_type().nullable());
            }
            assert_eq!(
                facts.coexisting_source_and_request_bytes_upper_bound,
                facts
                    .source_retained_bytes
                    .checked_add(facts.new_allocation_request_bytes_upper_bound)
                    .unwrap()
            );
            assert_eq!(
                quoted, facts.new_allocation_request_bytes_upper_bound,
                "actual classified requests/scope headers equal the original complete model once"
            );
            let completed = facts.new_allocation_request_bytes_upper_bound;
            drop(pools);
            assert_eq!(tracker.current(), 0);
            let (exact, tracker, _) = candidate_pool_namespace_audit(Some(completed));
            drop(exact.unwrap());
            assert_eq!(tracker.current(), 0);
            let (refused, tracker, _) =
                candidate_pool_namespace_audit(Some(completed.checked_sub(1).unwrap()));
            assert!(matches!(
                refused,
                Err(ProjectionFailure::Codec(
                    PhysicalConstantCodecError::Control(CompileControlError::ResourceExhausted)
                ))
            ));
            assert_eq!(tracker.current(), 0);
        }

        fn compiled_constant_after_unrelated_main(
            scratch_len: usize,
        ) -> (
            novarocks_functions::ConstantPool,
            Arc<novarocks_execution::runtime::layout_probe::LayoutProbe>,
        ) {
            use crate::type_construction::TypeConstruction;
            use crate::worker_task_execution::CompiledTypeScopes;
            use novarocks_execution::runtime::layout_probe::LayoutProbe;
            use novarocks_scalar_types::ValueSchemaCreation;
            let (bytes, _) = select_one_producer();
            let tracker = LayoutProbe::new("compiled constant late pool");
            let actual = TypeConstruction::try_observed(tracker.clone(), &Unbounded).unwrap();
            actual
                .request_layout(std::alloc::Layout::array::<u64>(scratch_len).unwrap())
                .unwrap();
            let scratch = Vec::<u64>::with_capacity(scratch_len);
            let scopes = CompiledTypeScopes::new(&actual);
            let mut exact = |layout| actual.request_layout(layout);
            let mut opaque = |bytes| actual.request_opaque_upper_bound(bytes);
            let mut creation =
                ValueSchemaCreation::new(actual.storage_lifetime(), &mut exact, &mut opaque);
            let compiled = interpreter()
                .compile(
                    &bytes,
                    CompiledTaskOptions {
                        pipeline_dop: NonZeroUsize::MIN,
                    },
                    &mut creation,
                    &scopes,
                    &Unbounded,
                )
                .unwrap();
            let late = compiled
                .program()
                .units()
                .iter()
                .flat_map(|unit| unit.definitions().nodes())
                .find_map(|node| match node.kind() {
                    novarocks_expression::StaticExprKind::Constant(value) => {
                        Some(value.pool().clone())
                    }
                    _ => None,
                })
                .expect("SELECT 1 retains its actual admitted constant source");
            assert_eq!(late.value(0).unwrap().try_i64().unwrap(), Some(1));
            drop(compiled);
            drop(creation);
            {
                let _scopes = scopes;
            }
            drop(scratch);
            drop(actual);
            (late, tracker)
        }

        #[test]
        fn compiled_constant_pool_outlives_program_without_unrelated_main_or_namespace_map() {
            let (small, small_tracker) = compiled_constant_after_unrelated_main(0);
            let (late, tracker) = compiled_constant_after_unrelated_main(1024);
            assert_eq!(late.value(0).unwrap().try_i64().unwrap(), Some(1));
            assert_eq!(late.field_ref().metadata().len(), 0);
            assert!(tracker.current() > 0);
            assert_eq!(tracker.current(), small_tracker.current());
            let array = late.array_projection();
            let before = tracker.current();
            drop(late);
            assert!(
                tracker.current() < before,
                "array does not retain pool/container scope"
            );
            assert_eq!(array.array().len(), 1);
            drop(array);
            assert_eq!(tracker.current(), 0);
            drop(small);
            assert_eq!(small_tracker.current(), 0);
        }

        fn candidate_type_fee_audit(
            limits: novarocks_plan_codec::physical_type_v2::PackageTypeProjectionLimits,
        ) -> CandidateTypeFeeAudit {
            use crate::type_construction::{TypeConstruction, TypeFactory};
            use novarocks_execution::runtime::layout_probe::LayoutProbe;
            use novarocks_plan_codec::physical_package_v2::prepare_package_wire_in;
            use novarocks_plan_codec::physical_type_v2::decode_package_type_table_with_factory_in;
            use novarocks_scalar_types::{CompileCheckpoints, ValueSchemaCreation};
            use std::cell::Cell;

            let (raw, _) = select_one_producer();
            let tracker = LayoutProbe::new("candidate type fee audit");
            let actual = TypeConstruction::try_observed(tracker.clone(), &Unbounded).unwrap();
            let mut work = CompileCheckpoints::try_new(&Unbounded, CompilePhase::Decode).unwrap();
            let model = FragmentDecodeResourceModel::try_new(&Unbounded).unwrap();
            let prepared = prepare_package_wire_in(
                &raw,
                &model,
                decode_limits().wire,
                &mut |_| Ok(()),
                &mut work,
            )
            .unwrap();
            let usage = prepared.projection().usage;
            // The same wire-author upper and inline input provenance as the real
            // package receiver. It is neither encoded-length floor nor a grant.
            let source = usage
                .input_bytes
                .checked_add(usage.root_inline_bytes)
                .unwrap()
                .checked_add(usage.peak_requested_heap_bytes_upper)
                .unwrap();
            actual
                .request_opaque_upper_bound(usage.peak_requested_heap_bytes_upper)
                .unwrap();
            let wire = prepared.materialize_in(&mut |_| Ok(()), &mut work).unwrap();

            let original = Cell::new(0usize);
            let mut exact = |layout: std::alloc::Layout| {
                actual.request_layout(layout)?;
                original.set(original.get().checked_add(layout.size()).unwrap());
                Ok::<_, crate::type_construction::TypeConstructionError>(())
            };
            let mut opaque = |bytes: usize| {
                actual.request_opaque_upper_bound(bytes)?;
                original.set(original.get().checked_add(bytes).unwrap());
                Ok::<_, crate::type_construction::TypeConstructionError>(())
            };
            let mut creator =
                ValueSchemaCreation::new(actual.storage_lifetime(), &mut exact, &mut opaque);
            let factory = TypeFactory::new(&actual);
            let verdict = decode_package_type_table_with_factory_in(
                &wire,
                source,
                limits,
                &mut creator,
                &factory,
                &mut work,
            )
            .map(|decoded| {
                decoded
                    .creation_request_bytes_upper_bound()
                    .expect("actual strong author completion receipt")
            });
            let original_creator_bytes = original.get();
            let scoped_creator_bytes = factory.construction_request_bytes_upper_bound();
            drop(creator);
            {
                let _factory = factory;
            }
            drop(wire);
            drop(work);
            drop(actual);
            CandidateTypeFeeAudit {
                verdict,
                original_creator_bytes,
                scoped_creator_bytes,
                remaining_after_exit: tracker.current(),
            }
        }

        #[test]
        fn candidate_logical_scopes_classified_actual_requests_equal_the_sole_completed_model_once()
        {
            let audit = candidate_type_fee_audit(types_projection_limits());
            let completed = audit.verdict.unwrap();
            assert!(
                audit.original_creator_bytes > 0,
                "physical/source creator remains responsible for its original part"
            );
            assert!(
                audit.scoped_creator_bytes > 0,
                "actual logical scopes include their private reservation holder"
            );
            assert_eq!(
                audit
                    .original_creator_bytes
                    .checked_add(audit.scoped_creator_bytes)
                    .unwrap(),
                completed,
                "no duplicated logical charge, omitted scope Arc, or doubled source invoice"
            );
            assert_eq!(audit.remaining_after_exit, 0);
        }

        #[test]
        fn candidate_logical_scopes_keep_the_original_near_boundary_cumulative_allocation_cap() {
            use novarocks_plan_codec::host_projection_v2::ProjectionFailure;
            use novarocks_plan_codec::physical_type_v2::TypeCodecError;
            let baseline = candidate_type_fee_audit(types_projection_limits());
            let completed = baseline.verdict.unwrap();
            let mut limits = types_projection_limits();
            limits.max_allocation_request_bytes = completed.checked_sub(1).unwrap();
            let refused = candidate_type_fee_audit(limits);
            assert!(matches!(
                refused.verdict,
                Err(ProjectionFailure::Codec(TypeCodecError::Control(
                    CompileControlError::ResourceExhausted
                )))
            ));
            assert_eq!(
                refused.scoped_creator_bytes, baseline.scoped_creator_bytes,
                "all original logical scopes were traversed; the complete-table cap is not reset for each entity"
            );
            assert!(
                refused.original_creator_bytes + refused.scoped_creator_bytes < completed,
                "the final refused request does not reach either actual payer"
            );
            assert_eq!(refused.remaining_after_exit, 0);
            assert_eq!(baseline.remaining_after_exit, 0);
        }

        fn select_sql_producer(sql: &str) -> (Vec<u8>, u32) {
            sql_producer(sql, false)
        }

        fn sql_producer(sql: &str, window: bool) -> (Vec<u8>, u32) {
            sql_fragment(sql, window, false)
        }

        fn sql_fragment(sql: &str, window: bool, receive: bool) -> (Vec<u8>, u32) {
            let functions = if window {
                crate::test_catalogue::row_number()
            } else {
                Arc::new(sealed_rand_subset())
            };
            let (package, receiver) = sql_fragment_package(sql, window, receive, functions);
            (encode_sql_fixture_package(&package), receiver)
        }

        fn encode_sql_fixture_package(package: &FragmentPackage) -> Vec<u8> {
            encode_fragment_package(package, &SqlCompileControl::unbounded())
                .expect("v2 bytes")
                .encode_to_vec()
        }

        fn sql_fragment_package(
            sql: &str,
            window: bool,
            receive: bool,
            functions: Arc<PureEngineFunctionCatalog>,
        ) -> (FragmentPackage, u32) {
            let control = SqlCompileControl::unbounded();
            let query = novarocks_sql_parser::parser::parse_query(sql).expect("parse test query");
            let request = SqlFinalPlanCompileRequest::new(
                PlanVersionId::try_new([9; 16]).expect("plan version"),
                SqlStatementInput::parsed_query(Box::new(query)),
                SqlCompileIntent::Query,
                SqlSessionContext {
                    sql_semantics: novarocks_sql::sql_mode::SqlSemanticSettings::default(),
                    current_catalog: Some("iceberg".to_string()),
                    current_database: "db".to_string(),
                    optimizer_settings: SessionOptimizerSettings {
                        disabled_rules: vec!["FoldConstant".into()],
                        ..Default::default()
                    },
                },
                SqlPlanningEnvironment::Distributed,
                Arc::new(functions.metadata().clone()),
                functions,
                constants(),
                SqlCompileControl::unbounded(),
                PipelineDopDomain {
                    min: 1,
                    max: 8,
                    requires_power_of_two: true,
                },
                DEFAULT_COMPLETION_LIMITS,
            )
            .try_into_completion()
            .expect("completion request");
            let owner = SqlCompiler::start(request, &control)
                .expect("table-free statement")
                .into_complete()
                .expect("no observation need")
                .into_parts()
                .0
                .with_root_output(novarocks_result_types::RootOutputContract::new(
                    novarocks_result_types::RootProfileId::V1,
                    novarocks_result_types::FrozenRootOutput::CountOnly,
                ))
                .expect("the fixture declares its actual CountOnly RootV1 output");
            let plan = owner.plan();
            let mut pruning = BTreeMap::new();
            let mut admissions = BTreeMap::new();
            for &id in plan.fragments().keys() {
                pruning.insert(
                    id,
                    FrozenFragmentPruning::try_new(id, vec![], &control).unwrap(),
                );
                admissions.insert(
                    id,
                    FragmentPackageAdmission {
                        plan_limits: PlanLimits::FROZEN,
                        source_retained_bytes: 64 << 20,
                        property_projection_limits: PropertyProofProjectionLimits {
                            max_request_bytes: 16 << 20,
                            max_coexisting_bytes: 256 << 20,
                            max_projection_work: 16 << 20,
                        },
                    },
                );
            }
            let mut packages = extract_fragment_packages(
                plan,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &pruning,
                &admissions,
                &control,
            )
            .expect("checked packages");
            let producer = plan
                .fragments()
                .iter()
                .find(|(_, fragment)| {
                    if receive {
                        fragment
                            .nodes()
                            .values()
                            .any(|node| matches!(node.kind, NodeKind::ExchangeSource { .. }))
                    } else if window {
                        fragment
                            .nodes()
                            .values()
                            .any(|node| matches!(node.kind, NodeKind::Window(_)))
                    } else {
                        matches!(fragment.sink(), FragmentSink::Stream { .. })
                    }
                })
                .map(|(id, _)| *id)
                .expect("the requested actual SQL fragment");
            let receiver = plan
                .fragments()
                .values()
                .flat_map(|fragment| fragment.nodes().values())
                .find(|node| matches!(node.kind, NodeKind::ExchangeSource { .. }))
                .map(|node| node.id.get())
                .expect("a gather receiver");
            let package = packages.remove(&producer).expect("producer package");
            let _: FragmentId = producer;
            (package, receiver)
        }

        pub(crate) fn window_producer() -> Vec<u8> {
            sql_producer("SELECT row_number() OVER () AS r", true).0
        }

        pub(crate) fn select_one_producer() -> (Vec<u8>, u32) {
            select_sql_producer("SELECT 1")
        }

        fn package_carrier(package: &[u8]) -> FrozenBytes {
            FrozenBytes::freeze(
                proto::FrozenFragment {
                    package: bytes::Bytes::copy_from_slice(package),
                }
                .encode_to_vec()
                .into(),
            )
        }

        /// A single-driver producer task streaming to `receiver` over edge 3,
        /// whose `split_nodes` take their work as runtime splits.
        fn producer_descriptor(
            identity: TaskIdentity,
            receiver: u32,
            split_nodes: &[i32],
        ) -> TaskDescriptor {
            static NEXT_FRAGMENT_INSTANCE_ID: std::sync::atomic::AtomicI64 =
                std::sync::atomic::AtomicI64::new(1);
            let node = FragmentNodeId::new(i32::try_from(receiver).expect("small node"));
            let destination = ExchangeDestination::new(
                TaskIdentity::new(
                    identity.query_execution_id(),
                    StageId::new(2).expect("nonzero stage"),
                    TaskId::new(1).expect("nonzero task"),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
                UniqueId::new(900, 901),
                RuntimeEndpoint::new("127.0.0.1", 9060).expect("a legal endpoint"),
                node,
            );
            let topology = ExchangeTopology::try_new(
                vec![
                    ExchangeEdge::try_new(
                        ExchangeEdgeId::new(3).expect("nonzero edge"),
                        node,
                        DataStreamPartitionType::Unpartitioned,
                        vec![destination],
                        0,
                        NonZeroU32::new(1).expect("nonzero"),
                    )
                    .expect("a legal edge"),
                ],
                Vec::new(),
            )
            .expect("a legal topology");
            TaskDescriptor::try_new(
                identity,
                UniqueId::new(
                    701,
                    NEXT_FRAGMENT_INSTANCE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                ),
                NonZeroUsize::new(1).expect("nonzero dop"),
                split_nodes
                    .iter()
                    .map(|node| PlanNodeId::new(*node).expect("nonnegative node"))
                    .collect(),
                topology,
            )
            .expect("a legal descriptor")
        }

        fn producer_input(descriptor: &TaskDescriptor, carrier: FrozenBytes) -> TaskCreationInput {
            scan_input(descriptor, carrier, Vec::new())
        }

        /// The producer's assignment, with `initial_scan_ranges` frozen in.
        fn scan_input(
            descriptor: &TaskDescriptor,
            carrier: FrozenBytes,
            initial_scan_ranges: Vec<proto::TaskScanRanges>,
        ) -> TaskCreationInput {
            let assignment = decode_task_assignment(
                proto::TaskAssignment {
                    instance_ordinal: 0,
                    initial_scan_ranges,
                    sink_edge_ids: vec![3],
                },
                descriptor,
                FieldPath::root("assignment"),
            )
            .expect("a structurally legal assignment");
            TaskCreationInput::new(carrier, Box::new(assignment))
        }

        // Normative regression: a normal stop does not revoke a sender's
        // already-authorized DATA path. The old empty-EOS coverage remains.
        #[test]
        fn compiled_receiver_nonempty_data_remains_authorized_after_normal_quiesce() {
            let (package, receiver) = sql_fragment("SELECT CAST(1 AS BIGINT)", false, true);
            for (ordinal, stop) in [ReceiverStop::Success, ReceiverStop::Quiesce]
                .into_iter()
                .enumerate()
            {
                let host = compiled_host(Arc::new(StubParticipationFacts::default()));
                let query = 83_300 + ordinal as i64;
                let descriptor = TaskDescriptor::try_new(
                    identity(query, 1, 1),
                    UniqueId::new(query, 1),
                    NonZeroUsize::new(1).unwrap(),
                    vec![],
                    inbound_topology(
                        FragmentNodeId::new(receiver as i32),
                        vec![ExchangeSource::new(
                            identity(query, 2, 1),
                            UniqueId::new(query, 2),
                            0,
                        )],
                    ),
                )
                .unwrap();
                let assignment = decode_task_assignment(
                    proto::TaskAssignment {
                        instance_ordinal: 0,
                        initial_scan_ranges: vec![],
                        sink_edge_ids: vec![],
                    },
                    &descriptor,
                    FieldPath::root("assignment"),
                )
                .unwrap();
                let input = TaskCreationInput::new(package_carrier(&package), Box::new(assignment));
                receiver_retirement_case(host, descriptor, input, stop, true);
            }
        }

        #[test]
        fn compiled_receiver_nonempty_data_stops_on_true_abort() {
            let (package, receiver) = sql_fragment("SELECT CAST(1 AS BIGINT)", false, true);
            for (ordinal, stop) in [ReceiverStop::Abort, ReceiverStop::QuiesceThenAbort]
                .into_iter()
                .enumerate()
            {
                let host = compiled_host(Arc::new(StubParticipationFacts::default()));
                let query = 83_600 + ordinal as i64;
                let descriptor = TaskDescriptor::try_new(
                    identity(query, 1, 1),
                    UniqueId::new(query, 1),
                    NonZeroUsize::new(1).unwrap(),
                    vec![],
                    inbound_topology(
                        FragmentNodeId::new(receiver as i32),
                        vec![ExchangeSource::new(
                            identity(query, 2, 1),
                            UniqueId::new(query, 2),
                            0,
                        )],
                    ),
                )
                .unwrap();
                let assignment = decode_task_assignment(
                    proto::TaskAssignment {
                        instance_ordinal: 0,
                        initial_scan_ranges: vec![],
                        sink_edge_ids: vec![],
                    },
                    &descriptor,
                    FieldPath::root("assignment"),
                )
                .unwrap();
                let input = TaskCreationInput::new(package_carrier(&package), Box::new(assignment));
                receiver_retirement_case(host, descriptor, input, stop, true);
            }
        }

        #[test]
        fn compiled_receiver_retirement_waits_for_the_original_inbound_gate() {
            for (ordinal, stop) in [
                ReceiverStop::Success,
                ReceiverStop::Quiesce,
                ReceiverStop::DuringActivationCallback,
                ReceiverStop::Abort,
                ReceiverStop::Rollback,
            ]
            .into_iter()
            .enumerate()
            {
                let (package, receiver) = sql_fragment("SELECT 1", false, true);
                let facts = Arc::new(StubParticipationFacts::default());
                let host = compiled_host(facts);
                let query = 83_200 + ordinal as i64;
                let descriptor = TaskDescriptor::try_new(
                    identity(query, 1, 1),
                    UniqueId::new(query, 1),
                    NonZeroUsize::new(1).unwrap(),
                    vec![],
                    inbound_topology(
                        FragmentNodeId::new(receiver as i32),
                        vec![ExchangeSource::new(
                            identity(query, 2, 1),
                            UniqueId::new(query, 2),
                            0,
                        )],
                    ),
                )
                .unwrap();
                let assignment = decode_task_assignment(
                    proto::TaskAssignment {
                        instance_ordinal: 0,
                        initial_scan_ranges: vec![],
                        sink_edge_ids: vec![],
                    },
                    &descriptor,
                    FieldPath::root("assignment"),
                )
                .unwrap();
                let input = TaskCreationInput::new(package_carrier(&package), Box::new(assignment));
                receiver_retirement_case(host, descriptor, input, stop, false);
            }
        }

        // The FE's own producer package is received, compiled and prepared
        // by the compiled host into an ordinary task runtime.
        #[test]
        fn a_compiled_host_installs_the_fes_own_stream_producer_package() {
            let (package, receiver) = select_one_producer();
            let facts = Arc::new(StubParticipationFacts::default());
            let host = Arc::new(compiled_host(Arc::clone(&facts)));
            let identity = super::identity(70, 1, 1);
            let descriptor = producer_descriptor(identity, receiver, &[]);
            let installed_host = host.clone();
            let installed_facts = facts.clone();
            inspect_rpc_receiver(
                &host,
                facts.clone(),
                descriptor.clone(),
                producer_input(&descriptor, package_carrier(&package)),
                None,
                move |result| {
                    let prepared = result.as_ref().expect("the compiled producer installs");
                    assert_eq!(prepared.facts().sink_kind(), FragmentSinkKind::DataStream);
                    assert!(installed_host.task_runtime(identity).is_some());
                    // A program with no runtime-filter site asks for the session of
                    // exactly no binding; no scan binding requests a runtime-filter session.
                    assert_eq!(
                        *installed_facts
                            .compiled_filter_bindings
                            .lock()
                            .expect("stub compiled filter bindings"),
                        vec![BTreeSet::new()]
                    );
                    assert_eq!(
                        installed_facts
                            .filter_sessions_requested
                            .load(Ordering::SeqCst),
                        0
                    );
                },
            );
            host.root_producer_pool.shutdown().unwrap();
            assert!(host.task_runtime(identity).is_none());
        }

        // A package that numbers a runtime-filter binding its compiled
        // program has no site for would bind a session that disagrees with
        // what the coordinator deployed for the fragment. The task is refused
        // as content before any session is requested or anything prepared.
        #[test]
        fn a_compiled_task_whose_program_drops_a_package_binding_is_refused() {
            use crate::compiled_runtime_filter::{
                CompiledRuntimeFilterEndpoint, CompiledRuntimeFilterRole,
            };

            let (package, receiver) = select_one_producer();
            let facts = Arc::new(StubParticipationFacts::default());
            let host = Arc::new(
                host(Arc::clone(&facts)).with_compiled_package_compiler(Arc::new(
                    RenumberedCompiler {
                        inner: interpreter(),
                        runtime_filters: CompiledRuntimeFilterEndpoints::try_from_endpoints([(
                            3,
                            CompiledRuntimeFilterEndpoint::new(
                                7,
                                receiver,
                                CompiledRuntimeFilterRole::Producer,
                            ),
                        )])
                        .expect("one binding"),
                    },
                )),
            );
            let identity = super::identity(73, 1, 1);
            let descriptor = producer_descriptor(identity, receiver, &[]);
            inspect_rpc_receiver(
                &host,
                facts.clone(),
                descriptor.clone(),
                producer_input(&descriptor, package_carrier(&package)),
                None,
                move |result| {
                    let refused = result
                        .as_ref()
                        .expect_err("binding 3 has no site in the program");
                    use novarocks_execution_types::failure::{FailureClass, domain};
                    let author = assert_host_refusal_source::<
                        crate::compiled_runtime_filter::CompiledRuntimeFilterBindingError,
                    >(
                        refused,
                        TaskFailureCategory::Protocol,
                        expected_refusal_fact(FailureClass::Invariant, domain::RPC, 9308),
                        "Invariant failure (reason 13:9308)",
                    );
                    assert!(matches!(author, crate::compiled_runtime_filter::CompiledRuntimeFilterBindingError::MissingRequirement { binding: 3 }));
                    assert_eq!(
                        author.to_string(),
                        "package runtime-filter binding_id=3 has no requirement in its compiled program"
                    );
                },
            );
            assert!(
                facts
                    .compiled_filter_bindings
                    .lock()
                    .expect("stub compiled filter bindings")
                    .is_empty(),
                "no session is requested for a refused program"
            );
            assert!(host.task_runtime(identity).is_none());
        }

        // Exactly one interpreter per process: neither host reads the other
        // interpreter's carrier, and a package it cannot compile is refused
        // as content, before anything is prepared.
        #[test]
        fn compiled_host_refuses_absent_or_malformed_package_before_installation() {
            let (_, receiver) = select_one_producer();
            let facts = Arc::new(StubParticipationFacts::default());
            let compiled = Arc::new(compiled_host(facts.clone()));
            let identity = super::identity(71, 1, 1);
            let descriptor = producer_descriptor(identity, receiver, &[]);
            inspect_rpc_receiver(
                &compiled,
                facts.clone(),
                descriptor.clone(),
                producer_input(
                    &descriptor,
                    FrozenBytes::freeze(proto::FrozenFragment::default().encode_to_vec().into()),
                ),
                None,
                move |result| {
                    let absent = result
                        .as_ref()
                        .expect_err("a compiled host requires its package");
                    assert_protocol_refusal(
                        absent,
                        TaskFailureCategory::Protocol,
                        1,
                        novarocks_rpc_codec::error::ProtocolErrorKind::MissingField,
                        FieldPath::root("frozen_fragment").field("package"),
                        "a compiled carrier requires its fragment package",
                    );
                },
            );
            inspect_rpc_receiver(
                &compiled,
                facts.clone(),
                descriptor.clone(),
                producer_input(&descriptor, package_carrier(b"not a package")),
                None,
                move |result| {
                    let garbage = result.as_ref().expect_err("an unreceivable package");
                    use novarocks_execution_types::failure::{FailureClass, domain};
                    use novarocks_plan_codec::physical_package_v2::{
                        PackageDecodeError, PackageWireError,
                    };
                    let author = assert_host_refusal_source::<CompiledPackageError>(
                        garbage,
                        TaskFailureCategory::Execution,
                        expected_refusal_fact(FailureClass::Data, domain::PLAN_CODEC, 34),
                        &format!(
                            "task {identity} package could not be compiled: Data failure (reason 17:34)"
                        ),
                    );
                    assert!(
                        matches!(
                            author,
                            CompiledPackageError::Decode(PackageDecodeError::Wire(
                                PackageWireError::Protobuf(_)
                            ))
                        ),
                        "a malformed resource prefix is not the original decoder verdict: {author:?}"
                    );
                    let protobuf = crate::worker_test_support::find_source::<prost::DecodeError>(
                        garbage,
                    )
                    .expect("the exact original Prost refusal remains in the local source chain");
                    let direct = novarocks_proto::physical_package_v2::FragmentPackage::decode(
                        &b"not a package"[..],
                    )
                    .expect_err("the original garbage package has an invalid protobuf wire type");
                    assert_eq!(protobuf.to_string(), direct.to_string());
                    assert_eq!(author.to_string(), protobuf.to_string());
                },
            );
            assert!(compiled.task_runtime(identity).is_none());
        }

        #[test]
        fn compiled_interpreter_scoped_logical_leaf_outlives_program_without_parent_charge() {
            use crate::type_construction::{TypeConstruction, TypeScope};
            use crate::worker_task_execution::CompiledTypeScopes;
            use novarocks_execution::runtime::layout_probe::LayoutProbe;
            use novarocks_scalar_types::{ValueKind, ValueSchemaCreation, ValueTypeRef};
            let (bytes, _) = select_sql_producer("SELECT CAST(1 AS BIGINT)");
            let tracker = LayoutProbe::new("compiled logical late leaf");
            let actual = TypeConstruction::try_observed(tracker.clone(), &Unbounded).unwrap();
            let scopes = CompiledTypeScopes::new(&actual);
            let mut exact = |layout| actual.request_layout(layout);
            let mut opaque = |bytes| actual.request_opaque_upper_bound(bytes);
            let mut creation =
                ValueSchemaCreation::new(actual.storage_lifetime(), &mut exact, &mut opaque);
            let compiled = interpreter()
                .compile(
                    &bytes,
                    CompiledTaskOptions {
                        pipeline_dop: NonZeroUsize::MIN,
                    },
                    &mut creation,
                    &scopes,
                    &Unbounded,
                )
                .unwrap();
            let late = compiled
                .program()
                .graph()
                .nodes()
                .iter()
                .find_map(|node| node.output_layout().value_binding_at(0))
                .expect("the BIGINT constant query has a frozen output binding")
                .value_type()
                .clone();
            assert!(matches!(
                late.kind(),
                ValueKind::Scalar(arrow::datatypes::DataType::Int64)
            ));
            drop(compiled);
            drop(creation);
            {
                let _scopes = scopes;
            }
            drop(actual);
            let own = TypeScope::reservation_allocation_layout().unwrap().size()
                + ValueTypeRef::storage_allocation_layout().unwrap().size();
            assert_eq!(
                tracker.current(),
                i64::try_from(own).unwrap(),
                "logical child does not retain package/prost/physical/compiler scratch"
            );
            drop(late);
            assert_eq!(tracker.current(), 0);
        }

        fn complete_binding_after_unrelated_main_backing(
            scratch_len: usize,
        ) -> (
            novarocks_scalar_types::TypedValueBinding,
            Arc<novarocks_execution::runtime::layout_probe::LayoutProbe>,
        ) {
            use crate::type_construction::TypeConstruction;
            use crate::worker_task_execution::CompiledTypeScopes;
            use novarocks_execution::runtime::layout_probe::LayoutProbe;
            use novarocks_scalar_types::ValueSchemaCreation;
            // This literal preserves the original non-null BIGINT custody promise.
            let (bytes, _) = select_sql_producer("SELECT 2147483648");
            let tracker = LayoutProbe::new("compiled complete binding late reference");
            let actual = TypeConstruction::try_observed(tracker.clone(), &Unbounded).unwrap();
            actual
                .request_layout(std::alloc::Layout::array::<u64>(scratch_len).unwrap())
                .unwrap();
            let scratch = Vec::<u64>::with_capacity(scratch_len);
            let scopes = CompiledTypeScopes::new(&actual);
            let mut exact = |layout| actual.request_layout(layout);
            let mut opaque = |bytes| actual.request_opaque_upper_bound(bytes);
            let mut creation =
                ValueSchemaCreation::new(actual.storage_lifetime(), &mut exact, &mut opaque);
            let compiled = interpreter()
                .compile(
                    &bytes,
                    CompiledTaskOptions {
                        pipeline_dop: NonZeroUsize::MIN,
                    },
                    &mut creation,
                    &scopes,
                    &Unbounded,
                )
                .unwrap();
            // Preserve both semantic and physical owners, unlike the previous
            // logical-only child probe. This is the real compiled caller.
            let late = compiled
                .program()
                .graph()
                .nodes()
                .iter()
                .find_map(|node| node.output_layout().value_binding_at(0))
                .expect("the BIGINT literal has a complete frozen binding")
                .clone();
            drop(compiled);
            drop(creation);
            {
                let _scopes = scopes;
            }
            drop(scratch);
            drop(actual);
            (late, tracker)
        }

        fn candidate_nested_type_child_after_unrelated_backing(
            scratch_len: usize,
        ) -> (
            novarocks_scalar_types::TypedValueBinding,
            Arc<novarocks_execution::runtime::layout_probe::LayoutProbe>,
        ) {
            use crate::type_construction::{TypeConstruction, TypeConstructionError, TypeFactory};
            use novarocks_execution::runtime::layout_probe::LayoutProbe;
            use novarocks_plan_codec::physical_package_v2::prepare_package_wire_in;
            use novarocks_plan_codec::physical_type_v2::{
                BorrowedFieldTypeRoot, TypeProjectionLimits,
                decode_package_type_table_with_factory_in, decode_type_table_pure,
                encode_borrowed_type_table_associated_sources_pure_in,
            };
            use novarocks_scalar_types::{
                CompileCheckpoints, FunctionValueType, ValueSchemaCreation,
            };
            // Keep the actual SELECT 1 graph, controls, requests and sources.
            // A legal unused type is admitted by the real type owner; this
            // proves no registration or execution capability for SQL ARRAY.
            let (bytes, _) = select_one_producer();
            let mut authored =
                novarocks_proto::physical_package_v2::FragmentPackage::decode(bytes.as_slice())
                    .unwrap();
            let old = authored.types.as_ref().unwrap();
            let limits = TypeProjectionLimits::INPUT_DERIVED;
            let original = decode_type_table_pure(old, limits, &Unbounded).unwrap();
            let fresh = old
                .value_types
                .iter()
                .map(|v| v.id)
                .max()
                .unwrap()
                .checked_add(1)
                .unwrap();
            let nested = FunctionValueType::new(
                arrow::datatypes::DataType::List(Arc::new(arrow::datatypes::Field::new(
                    "item",
                    arrow::datatypes::DataType::Int64,
                    false,
                ))),
                false,
            );
            let mut values = original.value_types().collect::<Vec<_>>();
            values.push((fresh, &nested));
            let fields = old
                .fields
                .iter()
                .map(|field| BorrowedFieldTypeRoot {
                    id: field.id,
                    field: original.field(field.id).unwrap(),
                    value_type_id: field.value_binding_id,
                })
                .collect::<Vec<_>>();
            let mut encode = CompileCheckpoints::try_new(&Unbounded, CompilePhase::Encode).unwrap();
            let encoded = encode_borrowed_type_table_associated_sources_pure_in(
                &values,
                &fields,
                TypeProjectionLimits::INPUT_DERIVED,
                &mut encode,
            )
            .unwrap()
            .into_wire();
            encode.finish().unwrap();
            authored.types = Some(encoded);
            let bytes = authored.encode_to_vec();
            let tracker = LayoutProbe::new("candidate complete nested type child");
            let actual = TypeConstruction::try_observed(tracker.clone(), &Unbounded).unwrap();
            actual
                .request_layout(std::alloc::Layout::array::<u64>(scratch_len).unwrap())
                .unwrap();
            let scratch = Vec::<u64>::with_capacity(scratch_len);
            let mut work = CompileCheckpoints::try_new(&Unbounded, CompilePhase::Decode).unwrap();
            let model = FragmentDecodeResourceModel::try_new(&Unbounded).unwrap();
            let prepared = prepare_package_wire_in(
                &bytes,
                &model,
                decode_limits().wire,
                &mut |_| Ok(()),
                &mut work,
            )
            .unwrap();
            let usage = prepared.projection().usage;
            let source = usage
                .input_bytes
                .checked_add(usage.root_inline_bytes)
                .unwrap()
                .checked_add(usage.peak_requested_heap_bytes_upper)
                .unwrap();
            actual
                .request_opaque_upper_bound(usage.peak_requested_heap_bytes_upper)
                .unwrap();
            let wire = prepared.materialize_in(&mut |_| Ok(()), &mut work).unwrap();
            let factory = TypeFactory::new(&actual);
            let decoded = {
                let mut exact = |layout| actual.request_layout(layout);
                let mut opaque = |bytes| actual.request_opaque_upper_bound(bytes);
                let mut creation =
                    ValueSchemaCreation::new(actual.storage_lifetime(), &mut exact, &mut opaque);
                decode_package_type_table_with_factory_in(
                    &wire,
                    source,
                    types_projection_limits(),
                    &mut creation,
                    &factory,
                    &mut work,
                )
                .unwrap()
            };
            let root = decoded
                .value_type(fresh)
                .expect("sole author published the complete unused List declaration");
            assert_eq!(root, &nested);
            let child = root
                .typed_binding()
                .child_at_observed(
                    0,
                    actual.storage_lifetime(),
                    |_| panic!("actual cached child must not allocate a projection"),
                    |units| {
                        for _ in 0..units {
                            work.step().map_err(TypeConstructionError::Control)?;
                        }
                        Ok::<_, TypeConstructionError>(())
                    },
                )
                .unwrap()
                .unwrap();
            drop(decoded);
            drop(wire);
            work.finish().unwrap();
            {
                let _factory = factory;
            }
            drop(scratch);
            drop(actual);
            (child, tracker)
        }

        #[test]
        fn candidate_type_owner_late_nested_child_releases_parent_layout_and_unrelated_main() {
            let (minimal, minimal_tracker) = candidate_nested_type_child_after_unrelated_backing(0);
            let (late, tracker) = candidate_nested_type_child_after_unrelated_backing(512);
            assert_eq!(late, minimal);
            assert_eq!(
                late.layout().data_type(),
                &arrow::datatypes::DataType::Int64
            );
            assert!(tracker.current() > 0);
            assert_eq!(
                tracker.current(),
                minimal_tracker.current(),
                "the child cannot pin parent layout/name/pointer backing or package scratch"
            );
            let own = 2 * crate::type_construction::TypeScope::reservation_allocation_layout()
                .unwrap()
                .size()
                + novarocks_scalar_types::ValueTypeRef::storage_allocation_layout()
                    .unwrap()
                    .size()
                + novarocks_scalar_types::ValueLayout::storage_allocation_layout()
                    .unwrap()
                    .size();
            assert_eq!(tracker.current(), i64::try_from(own).unwrap());
            drop(late);
            assert_eq!(tracker.current(), 0);
            drop(minimal);
            assert_eq!(minimal_tracker.current(), 0);
        }

        #[test]
        fn compiled_interpreter_complete_binding_does_not_pin_unrelated_main_backing() {
            let (minimal, minimal_tracker) = complete_binding_after_unrelated_main_backing(0);
            let (late, tracker) = complete_binding_after_unrelated_main_backing(512);
            assert_eq!(late, minimal);
            assert_eq!(
                late.layout().data_type(),
                &arrow::datatypes::DataType::Int64
            );
            assert!(!late.value_type().nullable());
            assert!(
                tracker.current() > 0,
                "the complete semantic and physical holders are live"
            );
            assert_eq!(
                tracker.current(),
                minimal_tracker.current(),
                "the unrelated actual Vec and main package/compiler allowance have exited while the complete binding remains live"
            );
            drop(late);
            assert_eq!(
                tracker.current(),
                0,
                "last full binding releases its real finite responsibility"
            );
            drop(minimal);
            assert_eq!(minimal_tracker.current(), 0);
        }

        #[test]
        fn compiled_interpreter_first_actual_tracker_cause_has_no_control_tail() {
            use crate::type_construction::{TypeConstruction, TypeConstructionError};
            use crate::worker_task_execution::CompiledTypeScopes;
            use novarocks_execution::runtime::layout_probe::LayoutProbe;
            use novarocks_scalar_types::ValueSchemaCreation;
            use std::sync::atomic::{AtomicUsize, Ordering};
            struct Trace(AtomicUsize);
            impl PureCompileControl for Trace {
                fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
                    self.0.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            }
            let (bytes, _) = select_one_producer();
            let tracker = LayoutProbe::new("compiled first typed refusal");
            let control = Trace(AtomicUsize::new(0));
            let actual = TypeConstruction::try_observed(tracker.clone(), &control).unwrap();
            let prior = tracker.current();
            tracker.reject_above(prior);
            let scopes = CompiledTypeScopes::new(&actual);
            let refused_at = std::cell::Cell::new(None);
            let mut exact = |layout| {
                let result = actual.request_layout(layout);
                if result.is_err() {
                    refused_at.set(Some(control.0.load(Ordering::SeqCst)));
                }
                result
            };
            let mut opaque = |bytes| {
                let result = actual.request_opaque_upper_bound(bytes);
                if result.is_err() {
                    refused_at.set(Some(control.0.load(Ordering::SeqCst)));
                }
                result
            };
            let mut creation =
                ValueSchemaCreation::new(actual.storage_lifetime(), &mut exact, &mut opaque);
            let result = interpreter().compile(
                &bytes,
                CompiledTaskOptions {
                    pipeline_dop: NonZeroUsize::MIN,
                },
                &mut creation,
                &scopes,
                &control,
            );
            let Err(CompiledPackageError::Construction(TypeConstructionError::Capacity(original))) =
                result
            else {
                panic!("original typed tracker cause was replaced");
            };
            assert!(original.detail().contains("compiled first typed refusal"));
            assert_eq!(
                Some(control.0.load(Ordering::SeqCst)),
                refused_at.get(),
                "no control footer after first H"
            );
            assert_eq!(
                tracker.current(),
                prior,
                "failed prospective request is rolled back"
            );
            drop(creation);
            {
                let _scopes = scopes;
            }
            drop(actual);
            assert_eq!(tracker.current(), 0);
        }

        /// A participation that leases the fixture catalog with its installed
        /// read execution; every other fact is the stub's.
        #[derive(Default)]
        struct ScanParticipationFacts(
            StubParticipationFacts,
            Option<ConnectorExecutionReadBinding>,
        );

        impl TaskParticipationFacts for ScanParticipationFacts {
            fn query_context(
                &self,
                execution: QueryExecutionId,
            ) -> Result<Arc<ParticipationResources>, HostRejection> {
                self.0.query_context(execution)
            }
            fn install_query_context_for_test(&self, context: Arc<ParticipationResources>) {
                self.0.install_query_context_for_test(context)
            }
            fn release_query_context_for_test(&self, execution: QueryExecutionId) {
                self.0.release_query_context_for_test(execution)
            }
            fn query_options(
                &self,
                execution: QueryExecutionId,
            ) -> Result<EstablishedQueryOptions, HostRejection> {
                self.0.query_options(execution)
            }

            fn runtime_filter_session(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                expects_bindings: bool,
            ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>
            {
                self.0
                    .runtime_filter_session(execution, task_key, expects_bindings)
            }

            fn runtime_filter_session_for_bindings(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                bindings: &BTreeSet<u32>,
            ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>
            {
                self.0
                    .runtime_filter_session_for_bindings(execution, task_key, bindings)
            }

            fn runtime_filter_event_sink(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
            ) -> Arc<dyn TaskEventSink> {
                self.0.runtime_filter_event_sink(execution, task_key)
            }

            fn bind_runtime_filter_feedback(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                carrier: TaskIdentity,
                producer: novarocks_worker::TaskDynamicFilterWriter,
            ) -> bool {
                self.0
                    .bind_runtime_filter_feedback(execution, task_key, carrier, producer)
            }

            fn deliver_task_dynamic_filter(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                version: DomainVersion,
                payload: &Arc<dyn CodecOwnedContent>,
            ) -> Result<(), HostRejection> {
                self.0
                    .deliver_task_dynamic_filter(execution, task_key, version, payload)
            }

            fn catalog_read_execution(
                &self,
                _execution: QueryExecutionId,
                handle: &CatalogHandle,
            ) -> Result<ConnectorExecutionReadBinding, novarocks_worker::CatalogExecutionAccessError>
            {
                let installed = self.1.clone().unwrap_or_else(
                    crate::typed_connector_test_support::test_support::installed_read_execution,
                );
                if installed.binding().catalog_handle() == handle {
                    Ok(installed)
                } else {
                    Err(
                        novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                            catalog: handle.clone(),
                        },
                    )
                }
            }

            fn catalog_write_execution(
                &self,
                execution: QueryExecutionId,
                handle: &CatalogHandle,
            ) -> Result<ConnectorExecutionWriteBinding, novarocks_worker::CatalogExecutionAccessError>
            {
                self.0.catalog_write_execution(execution, handle)
            }

            fn storage_resolver(
                &self,
                execution: QueryExecutionId,
            ) -> Result<Arc<dyn ConnectorStorageResolver>, HostRejection> {
                self.0.storage_resolver(execution)
            }
        }

        /// A compiled host whose provider catalog seals fixture reads.
        fn scan_host(facts: Arc<ScanParticipationFacts>) -> RpcTaskExecutionHost {
            let data_runtime =
                novarocks_native_adapter::worker_test_support::test_worker_data_runtime();
            let completion_supervisor =
                TaskCompletionSupervisor::start(data_runtime.handle().clone());
            let limits = novarocks_worker::WorkerResultRetainedLimits::try_new(
                256 * 1024 * 1024,
                4 * 1024 * 1024 * 1024,
            )
            .expect("valid root test limits");
            let budget =
                novarocks_worker::result_buffer::ResultRetainedBudget::new(limits.per_process());
            let memory = facts.0.local_memory.clone();
            let runtime = test_execution_runtime(memory.clone());
            let pool = RootProducerPool::try_new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(64).unwrap(),
                1024 * 1024,
                Arc::clone(&budget),
                runtime.execution_health(),
            )
            .expect("finite test producer pool");

            let inbound_capabilities = TaskInboundCapabilities::new();
            RpcTaskExecutionHost::new(
                Arc::new(interpreter()),
                RpcQueryContextRuntime::new(memory.clone()),
                facts,
                Arc::clone(&inbound_capabilities),
                novarocks_native_adapter::exchange_transmitter::grpc_exchange_transmitter(
                    data_runtime,
                    Duration::from_millis(120_000),
                    inbound_capabilities,
                    #[cfg(novarocks_dev_controls)]
                    None,
                ),
                novarocks_native_adapter::task_result_writer::rpc_result_writer(
                    Arc::clone(&budget),
                    limits.per_root(),
                ),
                budget,
                limits,
                pool,
                Arc::new(UnavailableExchangeReceiverPort),
                Arc::clone(&runtime),
                novarocks_worker::ScanStreamHost::new(
                    novarocks_worker::ScanPreparationConfig::default(),
                    novarocks_native_adapter::worker_test_support::test_scan_stream_runtime(),
                    memory.create_service_observation(),
                ),
                completion_supervisor,
            )
            .with_test_pool(&memory)
            .with_compiled_package_compiler(Arc::new(CompiledPackageInterpreter::new(
                FragmentDecodeResourceModel::try_new(&Unbounded).expect("decode model"),
                decode_limits(),
                crate::test_catalogue::scan_predicate(),
                Arc::new(crate::compiled_scan_binding::tests::fixture_providers()),
            )))
        }

        fn empty_scan_ranges(node: i32) -> proto::TaskScanRanges {
            proto::TaskScanRanges {
                plan_node_id: node,
                ranges: Vec::new(),
            }
        }

        // A compiled scan package is compiled, its scan bound to the
        // installed read execution, and prepared; a split delivered to the
        // task is decoded by that execution and read by the compiled scan's
        // own driver, which reaches the fixture provider.
        #[test]
        fn a_compiled_host_runs_a_scan_package_from_its_delivered_splits() {
            use super::super::super::tests::node_fixture::await_original;
            use crate::compiled_scan_binding::tests::{SCAN_NODE, scan_producer_package};
            let (package, receiver) = scan_producer_package();
            let facts = Arc::new(ScanParticipationFacts::default());
            let host = Arc::new(CountingHost::from_rpc_host(scan_host(facts.clone())));
            let identity = super::identity(72, 1, 1);
            let descriptor = producer_descriptor(identity, receiver, &[SCAN_NODE]);
            let (node, participation) = original_node_for(&host, identity);
            let (started, reached) = std::sync::mpsc::sync_channel(1);
            let gate = Arc::new(PausedRootWorker {
                open: Mutex::new(false),
                changed: std::sync::Condvar::new(),
                started: Mutex::new(Some(started)),
            });
            let retirement = CallbackPause(gate.clone());
            *host.retire_pause.lock().unwrap() = Some(gate);
            let accepted = node.create(
                CreateTask::try_new(
                    novarocks_execution_types::testkit::task_operation_id(),
                    participation,
                    descriptor.clone(),
                    vec![],
                )
                .unwrap(),
                scan_input(
                    &descriptor,
                    package_carrier(&package),
                    vec![empty_scan_ranges(SCAN_NODE)],
                ),
            );
            assert!(matches!(
                accepted.reply(),
                novarocks_worker::WorkerCreateReply::Participation(
                    novarocks_worker::WorkerParticipationReplyBody::Create {
                        outcome: OperationOutcome::Accepted,
                        ..
                    }
                )
            ));
            drop(accepted);
            let read = original_installed_read(&host, identity);
            assert_eq!(
                *facts.0.compiled_filter_bindings.lock().unwrap(),
                vec![BTreeSet::new()]
            );
            // The stop callback borrows the original accepted source while
            // execution borrowing is still open. The later retirement gate
            // cannot authorize a fresh getter after that gate has closed.
            let control = host
                .controls
                .lock()
                .unwrap()
                .get(&identity)
                .cloned()
                .unwrap();
            let weak_control = Arc::downgrade(&control);
            let original_at_stop = Arc::new(Mutex::new(None));
            let captured = original_at_stop.clone();
            let observed_stop = AtomicBool::new(false);
            let stop_subscription = control.stop_observable().subscribe(Arc::new(move || {
                // Closing later execution borrowing notifies this same
                // observable again, but cannot lend the source a second time.
                if observed_stop.swap(true, Ordering::AcqRel) {
                    return;
                }
                let original = weak_control
                    .upgrade()
                    .and_then(|control| control.accepted())
                    .expect("the real stop callback borrows the accepted provider source");
                *captured.lock().unwrap() = Some(original);
            }));
            drop(control);
            let updated = await_original(
                node.control.update_task(
                    participation,
                    novarocks_execution_types::UpdateTask::try_new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        identity,
                        vec![split_intent(
                            PlanNodeId::new(SCAN_NODE).unwrap(),
                            SCAN_NODE,
                            vec![
                                crate::typed_connector_test_support::test_support::split_proto(
                                    SCAN_NODE, 1,
                                ),
                            ],
                            SplitOffer::batch(SplitSequence::FIRST, SplitSequence::FIRST, true)
                                .unwrap(),
                        )],
                    )
                    .unwrap(),
                    node.deadline(),
                    node.ingress_responsibility(),
                ),
            )
            .expect("the original split R");
            assert!(matches!(
                updated.body(),
                novarocks_worker::WorkerParticipationReplyBody::TaskDomain {
                    outcome: OperationOutcome::Accepted,
                    ..
                }
            ));
            drop(updated);
            reached
                .recv_timeout(Duration::from_secs(5))
                .expect("actual provider exit precedes its original retirement callback");
            let status = read.current().unwrap();
            assert_eq!(status.state(), TaskState::Failed);
            let Some(TerminationDetail::Failed(failure)) = status.termination() else {
                panic!("the actual provider refusal remains originating")
            };
            use novarocks_execution_types::failure::{
                FailureClass, FailureFact, FailureProjection, FailureReason, domain,
            };
            assert_eq!(failure.category(), TaskFailureCategory::Internal);
            assert_eq!(
                failure.phase(),
                novarocks_execution_types::TaskFailurePhase::Execution
            );
            assert_eq!(
                failure.detail().as_str(),
                "Unexpected failure (reason 4:10) at operator 0 during Pull"
            );
            let accepted = original_at_stop
                .lock()
                .unwrap()
                .take()
                .expect("the actual stop callback retained the original provider refusal");
            let original = accepted
                .originating_failure()
                .expect("retain the original local provider source");
            assert_eq!(
                original.failure_fact(),
                FailureFact::new(
                    FailureClass::Unexpected,
                    FailureReason::new(domain::CONNECTOR, std::num::NonZeroU16::new(10).unwrap())
                )
            );
            let mut cursor: Option<&(dyn std::error::Error + 'static)> = Some(original);
            let mut provider = None;
            while let Some(current) = cursor {
                if let Some(source) =
                    current.downcast_ref::<novarocks_connector_types::ConnectorError>()
                {
                    provider = Some(source);
                    break;
                }
                cursor = current.source();
            }
            let provider =
                provider.expect("the actual ConnectorError survives its original source chain");
            assert_eq!(
                provider.kind(),
                novarocks_connector_types::ConnectorErrorKind::Internal
            );
            assert_eq!(provider.message(), "fixture page provider is never read");
            assert!(!provider.retryable_before_progress());
            drop(accepted);
            drop(stop_subscription);
            drop(retirement);
            drop(node);
            assert!(host.inner.task_runtime(identity).is_none());
            host.inner.root_producer_pool.shutdown().unwrap();
        }

        #[test]
        fn a_compiled_system_scan_opens_its_delivered_unit_and_closes_on_abort() {
            use super::super::super::tests::node_fixture::await_original;
            use crate::compiled_scan_binding::tests::{SCAN_NODE, system_scan_producer_package};
            use crate::typed_connector_test_support::test_support::{
                PendingReadProbe, installed_pending_read_execution,
            };
            let probe = Arc::new(PendingReadProbe::default());
            let facts = Arc::new(ScanParticipationFacts(
                StubParticipationFacts::default(),
                Some(installed_pending_read_execution(probe.clone())),
            ));
            let host = Arc::new(CountingHost::from_rpc_host(scan_host(facts)));
            let identity = super::identity(74, 1, 1);
            let (package, receiver) = system_scan_producer_package();
            let descriptor = producer_descriptor(identity, receiver, &[SCAN_NODE]);
            let (node, participation) = original_node_for(&host, identity);
            let accepted = node.create(
                CreateTask::try_new(
                    novarocks_execution_types::testkit::task_operation_id(),
                    participation,
                    descriptor.clone(),
                    vec![],
                )
                .unwrap(),
                scan_input(
                    &descriptor,
                    package_carrier(&package),
                    vec![empty_scan_ranges(SCAN_NODE)],
                ),
            );
            assert!(matches!(
                accepted.reply(),
                novarocks_worker::WorkerCreateReply::Participation(
                    novarocks_worker::WorkerParticipationReplyBody::Create {
                        outcome: OperationOutcome::Accepted,
                        ..
                    }
                )
            ));
            drop(accepted);
            let read = original_installed_read(&host, identity);
            let updated = await_original(
                node.control.update_task(
                    participation,
                    novarocks_execution_types::UpdateTask::try_new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        identity,
                        vec![split_intent(
                            PlanNodeId::new(SCAN_NODE).unwrap(),
                            SCAN_NODE,
                            vec![
                                crate::typed_connector_test_support::test_support::split_proto(
                                    SCAN_NODE, 1,
                                ),
                            ],
                            SplitOffer::batch(SplitSequence::FIRST, SplitSequence::FIRST, true)
                                .unwrap(),
                        )],
                    )
                    .unwrap(),
                    node.deadline(),
                    node.ingress_responsibility(),
                ),
            )
            .expect("the original system-split R");
            assert!(matches!(
                updated.body(),
                novarocks_worker::WorkerParticipationReplyBody::TaskDomain {
                    outcome: OperationOutcome::Accepted,
                    ..
                }
            ));
            drop(updated);
            let until = std::time::Instant::now() + Duration::from_secs(6);
            while probe.opens.load(Ordering::Acquire) != 1 {
                assert!(
                    std::time::Instant::now() < until,
                    "actual provider reader did not open"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            assert_eq!(
                probe.identity.lock().unwrap().as_ref(),
                Some(&crate::typed_connector_test_support::test_support::operation_identity())
            );
            assert_eq!(probe.user.lock().unwrap().as_deref(), Some("alice"));
            assert!(
                !read.current().unwrap().is_terminal(),
                "the pending reader still owns its Task"
            );
            drop(
                await_original(node.control.abort(
                    novarocks_execution_types::AbortParticipation::new(
                        novarocks_execution_types::testkit::task_operation_id(),
                        participation,
                        AbortCause::QueryFailed,
                    ),
                    node.deadline(),
                ))
                .expect("the original abort R"),
            );
            // Abort acknowledges its accepted close decision before the
            // original reader and kernel finish their physical teardown.
            let terminal =
                node.wait_status(participation, identity, Duration::from_secs(5), |status| {
                    status.is_terminal()
                });
            assert_eq!(terminal.state(), TaskState::Aborted);
            drop(node);
            assert_eq!(
                probe.closes.load(Ordering::Acquire),
                1,
                "the original opened page stream actually closes once"
            );
            assert!(host.inner.task_runtime(identity).is_none());
            host.inner.root_producer_pool.shutdown().unwrap();
        }

        // The descriptor and the assignment must address exactly the compiled
        // scans, and only with split-driven work; every refusal leaves no
        // prepared task and no open split queue behind.
        #[test]
        fn a_compiled_scan_task_addresses_exactly_its_scans_by_splits() {
            use crate::compiled_scan_binding::tests::{SCAN_NODE, scan_producer_package};

            let (package, receiver) = scan_producer_package();
            let facts = Arc::new(ScanParticipationFacts::default());
            let host = Arc::new(scan_host(facts.clone()));
            let refusal = |identity: TaskIdentity,
                           split_nodes: &[i32],
                           initial,
                           reason: BackendPreparationReason,
                           original_detail: &str| {
                let descriptor = producer_descriptor(identity, receiver, split_nodes);
                let original_detail = original_detail.to_owned();
                inspect_rpc_receiver(
                    &host,
                    facts.clone(),
                    descriptor.clone(),
                    scan_input(&descriptor, package_carrier(&package), initial),
                    None,
                    move |result| {
                        let rejection = result
                            .as_ref()
                            .expect_err("the actual compiled scan input is refused");
                        use novarocks_execution_types::failure::{FailureClass, domain};
                        let author = assert_host_refusal_source::<BackendPreparationContractFailure>(
                            rejection,
                            TaskFailureCategory::Protocol,
                            expected_refusal_fact(
                                FailureClass::Invariant,
                                domain::RPC,
                                reason as u16,
                            ),
                            &format!("Invariant failure (reason 13:{})", reason as u16),
                        );
                        assert_eq!(author.reason as u16, reason as u16);
                        assert_eq!(author.detail.as_str(), original_detail);
                    },
                );
                assert!(host.task_runtime(identity).is_none());
                assert!(host.split_queues.is_empty(), "the split lease rolled back");
            };

            let unsplit = super::identity(73, 1, 1);
            refusal(
                unsplit,
                &[],
                Vec::new(),
                BackendPreparationReason::CompiledSplitCoverage,
                &format!(
                    "task {unsplit} names split-driven nodes {{}}, but its compiled scans are {{FragmentNodeId(10)}}"
                ),
            );
            let foreign = super::identity(74, 1, 1);
            refusal(
                foreign,
                &[SCAN_NODE, SCAN_NODE + 2],
                Vec::new(),
                BackendPreparationReason::CompiledSplitCoverage,
                &format!(
                    "task {foreign} names split-driven nodes {{FragmentNodeId(10), FragmentNodeId(12)}}, but its compiled scans are {{FragmentNodeId(10)}}"
                ),
            );
            let stray = super::identity(75, 1, 1);
            refusal(
                stray,
                &[SCAN_NODE],
                vec![empty_scan_ranges(SCAN_NODE + 2)],
                BackendPreparationReason::UnknownCompiledRangeNode,
                &format!(
                    "task {stray} assigns scan ranges to node 12, which is not a compiled scan"
                ),
            );
        }

        /// A participation that leases the test write catalog with a recording
        /// write execution; every other fact is the stub's.
        #[derive(Default)]
        struct WriteParticipationFacts {
            stub: StubParticipationFacts,
            execution: Option<Arc<crate::connector_write_test_support::RecordingWriteExecution>>,
        }

        impl TaskParticipationFacts for WriteParticipationFacts {
            fn query_context(
                &self,
                execution: QueryExecutionId,
            ) -> Result<Arc<ParticipationResources>, HostRejection> {
                self.stub.query_context(execution)
            }
            fn install_query_context_for_test(&self, context: Arc<ParticipationResources>) {
                self.stub.install_query_context_for_test(context)
            }
            fn release_query_context_for_test(&self, execution: QueryExecutionId) {
                self.stub.release_query_context_for_test(execution)
            }
            fn query_options(
                &self,
                execution: QueryExecutionId,
            ) -> Result<EstablishedQueryOptions, HostRejection> {
                self.stub.query_options(execution)
            }

            fn runtime_filter_session(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                expects_bindings: bool,
            ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>
            {
                self.stub
                    .runtime_filter_session(execution, task_key, expects_bindings)
            }

            fn runtime_filter_session_for_bindings(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                bindings: &BTreeSet<u32>,
            ) -> Result<Option<RuntimeFilterSessionRef>, novarocks_worker::RuntimeFilterContractError>
            {
                self.stub
                    .runtime_filter_session_for_bindings(execution, task_key, bindings)
            }

            fn runtime_filter_event_sink(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
            ) -> Arc<dyn TaskEventSink> {
                self.stub.runtime_filter_event_sink(execution, task_key)
            }

            fn bind_runtime_filter_feedback(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                carrier: TaskIdentity,
                producer: novarocks_worker::TaskDynamicFilterWriter,
            ) -> bool {
                self.stub
                    .bind_runtime_filter_feedback(execution, task_key, carrier, producer)
            }

            fn deliver_task_dynamic_filter(
                &self,
                execution: QueryExecutionId,
                task_key: UniqueId,
                version: DomainVersion,
                payload: &Arc<dyn CodecOwnedContent>,
            ) -> Result<(), HostRejection> {
                self.stub
                    .deliver_task_dynamic_filter(execution, task_key, version, payload)
            }

            fn catalog_read_execution(
                &self,
                execution: QueryExecutionId,
                handle: &CatalogHandle,
            ) -> Result<ConnectorExecutionReadBinding, novarocks_worker::CatalogExecutionAccessError>
            {
                self.stub.catalog_read_execution(execution, handle)
            }

            fn catalog_write_execution(
                &self,
                execution: QueryExecutionId,
                handle: &CatalogHandle,
            ) -> Result<ConnectorExecutionWriteBinding, novarocks_worker::CatalogExecutionAccessError>
            {
                let leased = crate::connector_write_test_support::test_write_catalog_handle();
                match &self.execution {
                    Some(recording) if handle == &leased => {
                        Ok(crate::connector_write_test_support::test_write_binding(
                            Arc::clone(recording),
                        ))
                    }
                    _ => self.stub.catalog_write_execution(execution, handle),
                }
            }

            fn storage_resolver(
                &self,
                execution: QueryExecutionId,
            ) -> Result<Arc<dyn ConnectorStorageResolver>, HostRejection> {
                self.stub.storage_resolver(execution)
            }
        }

        /// A compiled host whose provider catalog seals the test provider's
        /// writer recipes.
        fn writer_host(facts: Arc<WriteParticipationFacts>) -> RpcTaskExecutionHost {
            let data_runtime =
                novarocks_native_adapter::worker_test_support::test_worker_data_runtime();
            let completion_supervisor =
                TaskCompletionSupervisor::start(data_runtime.handle().clone());
            let limits = novarocks_worker::WorkerResultRetainedLimits::try_new(
                256 * 1024 * 1024,
                4 * 1024 * 1024 * 1024,
            )
            .expect("valid root test limits");
            let budget =
                novarocks_worker::result_buffer::ResultRetainedBudget::new(limits.per_process());
            let memory = facts.stub.local_memory.clone();
            let runtime = test_execution_runtime(memory.clone());
            let pool = RootProducerPool::try_new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(64).unwrap(),
                1024 * 1024,
                Arc::clone(&budget),
                runtime.execution_health(),
            )
            .expect("finite test producer pool");

            let inbound_capabilities = TaskInboundCapabilities::new();
            RpcTaskExecutionHost::new(
                Arc::new(interpreter()),
                RpcQueryContextRuntime::new(memory.clone()),
                facts,
                Arc::clone(&inbound_capabilities),
                novarocks_native_adapter::exchange_transmitter::grpc_exchange_transmitter(
                    data_runtime,
                    Duration::from_millis(120_000),
                    inbound_capabilities,
                    #[cfg(novarocks_dev_controls)]
                    None,
                ),
                novarocks_native_adapter::task_result_writer::rpc_result_writer(
                    Arc::clone(&budget),
                    limits.per_root(),
                ),
                budget,
                limits,
                pool,
                Arc::new(UnavailableExchangeReceiverPort),
                Arc::clone(&runtime),
                novarocks_worker::ScanStreamHost::new(
                    novarocks_worker::ScanPreparationConfig::default(),
                    novarocks_native_adapter::worker_test_support::test_scan_stream_runtime(),
                    memory.create_service_observation(),
                ),
                completion_supervisor,
            )
            .with_test_pool(&memory)
            .with_compiled_package_compiler(Arc::new(CompiledPackageInterpreter::new(
                FragmentDecodeResourceModel::try_new(&Unbounded).expect("decode model"),
                decode_limits(),
                Arc::new(sealed_rand_subset()),
                Arc::new(crate::compiled_writer_binding::tests::writer_providers()),
            )))
        }

        /// A single-driver writer task streaming to `receiver` over edge 3, as
        /// fragment instance `task_key`. The sink-commit port is process-wide, so
        /// each test task owns its own instance.
        fn writer_descriptor(
            identity: TaskIdentity,
            receiver: u32,
            task_key: UniqueId,
        ) -> TaskDescriptor {
            let node = FragmentNodeId::new(i32::try_from(receiver).expect("small node"));
            let destination = ExchangeDestination::new(
                TaskIdentity::new(
                    identity.query_execution_id(),
                    StageId::new(2).expect("nonzero stage"),
                    TaskId::new(1).expect("nonzero task"),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
                UniqueId::new(900, 901),
                RuntimeEndpoint::new("127.0.0.1", 9060).expect("a legal endpoint"),
                node,
            );
            let topology = ExchangeTopology::try_new(
                vec![
                    ExchangeEdge::try_new(
                        ExchangeEdgeId::new(3).expect("nonzero edge"),
                        node,
                        DataStreamPartitionType::Unpartitioned,
                        vec![destination],
                        0,
                        NonZeroU32::new(1).expect("nonzero"),
                    )
                    .expect("a legal edge"),
                ],
                Vec::new(),
            )
            .expect("a legal topology");
            TaskDescriptor::try_new(
                identity,
                task_key,
                NonZeroUsize::new(1).expect("nonzero dop"),
                Vec::new(),
                topology,
            )
            .expect("a legal descriptor")
        }

        // A compiled writer package is received, provider-validated and
        // compiled, its writer bound to the write execution the query leased
        // for the recipe's own catalog, and prepared into an ordinary task
        // runtime streaming its writer relation. Nothing is opened yet.
        #[test]
        fn a_compiled_host_installs_a_writer_package_with_its_leased_write_capability() {
            use crate::compiled_writer_binding::tests::writer_producer_package;

            let (package, receiver) = writer_producer_package();
            let recording =
                Arc::new(crate::connector_write_test_support::RecordingWriteExecution::new());
            let facts = Arc::new(WriteParticipationFacts {
                stub: StubParticipationFacts::default(),
                execution: Some(recording.clone()),
            });
            let host = Arc::new(writer_host(facts.clone()));
            let identity = super::identity(76, 1, 1);
            let descriptor = writer_descriptor(identity, receiver, UniqueId::new(801, 802));
            let prepared_host = host.clone();
            inspect_rpc_receiver(
                &host,
                facts,
                descriptor.clone(),
                producer_input(&descriptor, package_carrier(&package)),
                None,
                move |result| {
                    let prepared = result
                        .as_ref()
                        .expect("actual compiled writer producer installs");
                    assert_eq!(prepared.facts().sink_kind(), FragmentSinkKind::DataStream);
                    assert!(prepared_host.task_runtime(identity).is_some());
                    assert!(
                        recording.opened().is_empty(),
                        "a writer opens only when a driver activates"
                    );
                },
            );
            assert!(host.task_runtime(identity).is_none());
        }

        // Without a write execution leased for the recipe's catalog the
        // writer has no capability on this backend: the task is refused
        // before anything is registered.
        #[test]
        fn a_compiled_writer_without_a_leased_write_execution_is_refused() {
            use crate::compiled_writer_binding::tests::writer_producer_package;

            let (package, receiver) = writer_producer_package();
            let facts = Arc::new(WriteParticipationFacts::default());
            let host = Arc::new(writer_host(facts.clone()));
            let identity = super::identity(77, 1, 1);
            let descriptor = writer_descriptor(identity, receiver, UniqueId::new(803, 804));
            inspect_rpc_receiver(
                &host,
                facts,
                descriptor.clone(),
                producer_input(&descriptor, package_carrier(&package)),
                None,
                move |result| {
                    let rejection = result.as_ref().expect_err("an unleased writer is refused");
                    use novarocks_execution_types::failure::{FailureClass, domain};
                    let author = assert_host_refusal_source::<
                        novarocks_worker::CatalogExecutionAccessError,
                    >(
                        rejection,
                        TaskFailureCategory::Protocol,
                        expected_refusal_fact(FailureClass::Dependency, domain::WORKER, 140),
                        "Dependency failure (reason 10:140)",
                    );
                    assert_eq!(
                        author,
                        &novarocks_worker::CatalogExecutionAccessError::LeaseUnavailable {
                            catalog: crate::connector_write_test_support::test_write_catalog_handle(
                            ),
                        }
                    );
                    let binding = crate::worker_test_support::find_source::<
                        crate::compiled_writer_binding::CompiledWriterBindingError,
                    >(rejection)
                    .expect("the original compiled writer site is retained");
                    assert_eq!(binding.node(), Some(1));
                    assert_eq!(binding.detail(), author.to_string());
                },
            );
            assert!(host.task_runtime(identity).is_none());
            assert!(host.split_queues.is_empty(), "the split lease rolled back");
        }
    }
}

#[cfg(test)]
#[path = "memory_admission_projection_tests.rs"]
mod memory_admission_projection_tests;
