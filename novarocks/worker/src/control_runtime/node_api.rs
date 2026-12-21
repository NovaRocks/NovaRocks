// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Public application port over the one original Worker node. The RPC adapter owns
//! wire projection; this port retains the actual R delivery and Root holders.
//! Deadlines use the same process-clock origin as the node's actual pollers.

use super::{
    control_request::ControlRequestDelivery,
    loading::TaskCreatePayload,
    node::{NodeCreateHandle, NodeHostRefusal, WorkerNodeHost},
    node_execution_host::{NodeRootDelivery, NodeRootRead, RootReadError},
    request_endpoint::RequestDelivery,
};
use crate::{
    TaskRootDrainPermit,
    root_result_channel::{RootChannelError, RootDeliveryOwner, RootMetadataReservation},
};
use novarocks_execution_types::{
    AbortNodeExecution, CreateTask, NodeExecutionCreationHeader, NodeExecutionRef,
    ReleaseNodeExecution, TaskCreationInput, TaskOperationId,
    root_result::{RootResultRead, RootResultReply},
};
use novarocks_worker_decisions::{control::ControlInput, node_execution::NodeExecutionCommand};
use std::{fmt, mem::ManuallyDrop, sync::Arc};

pub use novarocks_worker_decisions::{
    control::ControlReplyBody as WorkerControlReplyBody,
    node_execution::{
        NodeExecutionReplyBody as WorkerNodeExecutionReplyBody,
        RequestResult as WorkerRequestResult,
    },
    retention::MonotonicInstant as WorkerMonotonicInstant,
};

/// The original admitted transport responsibility, not a new request permit.
/// Trusted role composition implements this only for admission bookkeeping:
/// Drop may return scheduler credits, but must perform no I/O, user callback,
/// or destruction of a rich input. Rich inputs have their separate host job.
pub trait WorkerIngressBacking: Send + Sync + 'static {}

/// One validated batch item's responsibility for its original ingress owner.
/// Sharing the underlying owner grants neither another runtime permit nor
/// another item; only the bounded ingress projection constructs these values.
/// The wrapper is deliberately not Clone and has no empty/default form.
pub struct WorkerIngressResponsibility {
    _original: Arc<dyn WorkerIngressBacking>,
}
impl WorkerIngressResponsibility {
    pub fn from_admitted(original: Arc<dyn WorkerIngressBacking>) -> Self {
        Self {
            _original: original,
        }
    }
}
impl fmt::Debug for WorkerIngressResponsibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerIngressResponsibility")
            .finish_non_exhaustive()
    }
}

/// Diagnostics for the actual local decision. These values carry no port,
/// execution borrow, accounting reference or new authority to submit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessMemoryTarget {
    pub node_execution: NodeExecutionRef,
    pub task: novarocks_execution_types::TaskIdentity,
    pub payload: novarocks_worker_decisions::creation::PayloadId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessMemoryAttempt {
    pub node_execution: NodeExecutionRef,
    /// First eligible original Task in this attempt, if any.
    pub target: Option<ProcessMemoryTarget>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcessMemoryCandidate {
    pub query: novarocks_execution_types::QueryId,
    pub accounted_bytes: i64,
    pub outstanding_growth_bytes: u64,
    pub estimated_bytes: u64,
    pub attempts: Vec<ProcessMemoryAttempt>,
}

/// A transferred proposal can also have a discarded source. The original
/// Task publication alone proves which conclusion won.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessMemorySubmission {
    pub at: std::time::Instant,
    pub transferred: bool,
    pub discarded: bool,
    pub error: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessMemoryOutcome {
    ProcessChanged,
    Stopping,
    BalancesUnavailable,
    BelowLimit,
    NoTarget,
    Stale,
    Submitted,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcessMemoryProtection {
    pub candidates: Vec<ProcessMemoryCandidate>,
    pub selected: Option<ProcessMemoryTarget>,
    pub outcome: ProcessMemoryOutcome,
    pub submission: Option<ProcessMemorySubmission>,
}

impl ProcessMemoryProtection {
    pub(super) fn skipped(outcome: ProcessMemoryOutcome) -> Self {
        Self {
            candidates: Vec::new(),
            selected: None,
            outcome,
            submission: None,
        }
    }
}

impl WorkerTaskControl {
    /// One post-purge decision on this original process. The role supplies
    /// the final stop check. Only an actual submission starts the next interval.
    pub fn protect_process_memory(
        &self,
        process: novarocks_cluster_types::WorkerProcessId,
        memory: &novarocks_memory::LocalMemoryManager,
        limit_bytes: u64,
        resident_after_purge_bytes: u64,
        still_open: impl FnOnce() -> bool,
    ) -> ProcessMemoryProtection {
        if process != self.backend {
            return ProcessMemoryProtection::skipped(ProcessMemoryOutcome::ProcessChanged);
        }
        self.node.protect_process_memory(
            process,
            memory,
            limit_bytes,
            resident_after_purge_bytes,
            still_open,
        )
    }
}

/// A clone shares the same original node, directory, identity issuer and
/// admitted owners. It creates neither a registry nor an alternate driver.
#[derive(Clone)]
pub struct WorkerTaskControl {
    node: Arc<WorkerNodeHost>,
    clock: Arc<dyn crate::WorkerMonotonicClock>,
    backend: novarocks_cluster_types::WorkerProcessId,
}
/// Each flag means an original is still awaiting handoff after a real Full.
/// A Create or ordinary Update can also add work to process rejection cleanup.
/// A creation header has its own read, observation and disposal work.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WorkerIngressPressure {
    pub creation_header: bool,
    pub process_rejection: bool,
    pub create: bool,
    pub rejected_update: bool,
    pub update: bool,
}

enum WorkerRefusalCustody {
    Opaque(ManuallyDrop<NodeHostRefusal>),
    /// The existing paid Root cleanup owns the rich original and ingress.
    /// This original negative diagnostic carries no source or capacity.
    Neutral(super::node::NeutralNodeRequestRefusal),
}

/// An unaccepted handoff can still own original opaque sources or a partial
/// admission. It must move to its real recovery/disposal owner; ordinary Drop
/// cannot erase those originals or run their foreign destruction here.
/// A closed pre-admission input already accepted by the original Root's
/// physical cleanup owner retains only its same negative diagnostic here.
#[must_use = "Retain the refused original custody until its actual supervised disposition"]
pub struct WorkerRequestRefusal {
    original: WorkerRefusalCustody,
}
impl WorkerRequestRefusal {
    pub fn stage(&self) -> &'static str {
        match &self.original {
            WorkerRefusalCustody::Opaque(original) => original.operation,
            WorkerRefusalCustody::Neutral(original) => original.stage(),
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub fn root_work_scope_closed(&self) -> bool {
        match &self.original {
            WorkerRefusalCustody::Opaque(original) => original.root_work_scope_closed(),
            WorkerRefusalCustody::Neutral(_) => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn into_original_for_test(self) -> NodeHostRefusal {
        match self.original {
            WorkerRefusalCustody::Opaque(original) => ManuallyDrop::into_inner(original),
            WorkerRefusalCustody::Neutral(original) => original.into_original_for_test(),
        }
    }
}
impl fmt::Debug for WorkerRequestRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerRequestRefusal")
            .field("stage", &self.stage())
            .finish_non_exhaustive()
    }
}
#[derive(Debug)]
pub enum WorkerRequestError {
    StartupIncomplete,
    HandoffRefused(WorkerRequestRefusal),
    ForeignProcess(novarocks_cluster_types::WorkerProcessId),
    /// The actual request owner failed before admission or its same original
    /// reply observer failed. Existing commitments and physical exits remain
    /// independently owned facts.
    OwnerFailed,
}
impl fmt::Display for WorkerRequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StartupIncomplete => f.write_str("the Worker has not completed startup"),
            Self::ForeignProcess(actual) => {
                write!(
                    f,
                    "the request targets a different Worker process (local: {actual})"
                )
            }
            Self::HandoffRefused(refusal) => write!(
                f,
                "original Worker handoff was refused at {}",
                refusal.stage()
            ),
            Self::OwnerFailed => f.write_str("the original Worker request owner failed"),
        }
    }
}
impl std::error::Error for WorkerRequestError {}
impl From<NodeHostRefusal> for WorkerRequestError {
    fn from(original: NodeHostRefusal) -> Self {
        Self::HandoffRefused(WorkerRequestRefusal {
            original: WorkerRefusalCustody::Opaque(ManuallyDrop::new(original)),
        })
    }
}
impl From<super::node::NodeRequestRefusal> for WorkerRequestError {
    fn from(original: super::node::NodeRequestRefusal) -> Self {
        match original {
            super::node::NodeRequestRefusal::OwnerFailed => Self::OwnerFailed,
            super::node::NodeRequestRefusal::Invariant(original) => original.into(),
            super::node::NodeRequestRefusal::Neutral(original) => {
                Self::HandoffRefused(WorkerRequestRefusal {
                    original: WorkerRefusalCustody::Neutral(original),
                })
            }
        }
    }
}
/// Borrow only the original complete Core decision. Keeping this value keeps
/// that same R's external delivery leg; no synthetic receipt is constructed.
#[must_use = "Hold the original delivery through its actual response lifetime"]
pub struct WorkerControlDelivery {
    original: ControlRequestDelivery,
}
impl WorkerControlDelivery {
    pub fn operation(&self) -> TaskOperationId {
        self.original.request().operation
    }
    pub fn body(&self) -> &WorkerControlReplyBody {
        match self.original.body() {
            super::control_request::DirectoryDecision::Reply(body) => body,
            super::control_request::DirectoryDecision::ForwardClose => {
                unreachable!("Close routing is handled by the original Worker call")
            }
        }
    }
}
#[must_use = "Hold the original delivery through its actual response lifetime"]
pub struct WorkerNodeExecutionDelivery {
    original: RequestDelivery<WorkerNodeExecutionReplyBody>,
}
/// Both close operations consult the directory before entering a hosted instance.
pub enum WorkerCloseDelivery {
    Directory(WorkerControlDelivery),
    Hosted(WorkerNodeExecutionDelivery),
}
pub enum WorkerCreateDelivery {
    NodeExecution(WorkerNodeExecutionDelivery),
    BeforeNodeExecution(WorkerControlDelivery),
}
pub enum WorkerCreateReply<'a> {
    NodeExecution(&'a WorkerNodeExecutionReplyBody),
    Root(&'a WorkerControlReplyBody),
}
impl WorkerCreateDelivery {
    pub fn operation(&self) -> TaskOperationId {
        match self {
            Self::NodeExecution(original) => original.operation(),
            Self::BeforeNodeExecution(original) => original.operation(),
        }
    }
    pub fn reply(&self) -> WorkerCreateReply<'_> {
        match self {
            Self::NodeExecution(original) => WorkerCreateReply::NodeExecution(original.body()),
            Self::BeforeNodeExecution(original) => WorkerCreateReply::Root(original.body()),
        }
    }
}
impl WorkerNodeExecutionDelivery {
    pub fn operation(&self) -> TaskOperationId {
        self.original.request().operation
    }
    pub fn body(&self) -> &WorkerNodeExecutionReplyBody {
        self.original.body()
    }
}

#[must_use = "Hold the original paid R through its actual response lifetime"]
pub struct WorkerTaskDelivery {
    original: RequestDelivery<
        WorkerNodeExecutionReplyBody,
        crate::task_proposal_ingress::RequestMetadata,
    >,
}
impl WorkerTaskDelivery {
    pub fn operation(&self) -> TaskOperationId {
        self.original.request().operation
    }
    pub fn body(&self) -> &WorkerNodeExecutionReplyBody {
        self.original.body()
    }
    #[cfg(test)]
    pub(crate) fn request_deadline_for_test(&self) -> WorkerMonotonicInstant {
        self.original.request().deadline
    }
}
/// An admitted cancellation retains its exact original R delivery. A lookup
/// refusal is only a neutral pre-admission fact and owns no replacement R.
#[must_use = "Project the original cancellation decision without discarding its delivery"]
pub enum WorkerCancelOutcome {
    Task(WorkerTaskDelivery),
    NodeExecution(WorkerNodeExecutionDelivery),
    Refused {
        operation: TaskOperationId,
        reason: novarocks_worker_decisions::node_execution::TaskControlRefusal,
    },
}

impl WorkerTaskControl {
    /// Process composition is the only constructor. Numeric source/payload
    /// addresses below all come from this same original node's checked issuer.
    pub(crate) fn from_node(
        node: Arc<WorkerNodeHost>,
        clock: Arc<dyn crate::WorkerMonotonicClock>,
        backend: novarocks_cluster_types::WorkerProcessId,
    ) -> Self {
        Self {
            node,
            clock,
            backend,
        }
    }

    /// Snapshot only. Recheck immediately before refusing an ordinary batch.
    /// Pure closes, cancellation, release and Abort never consult this signal.
    pub fn ingress_pressure(&self) -> WorkerIngressPressure {
        use super::request_ready::handoff::Source;
        WorkerIngressPressure {
            creation_header: self.node.handoff_blocked(Source::HeaderRead)
                || self.node.handoff_blocked(Source::HeaderCleanup),
            process_rejection: self.node.handoff_blocked(Source::ProcessRejection),
            create: self.node.handoff_blocked(Source::Create),
            rejected_update: self.node.handoff_blocked(Source::RejectedUpdate),
            update: self.node.handoff_blocked(Source::Update),
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub fn worker_process_id(&self) -> novarocks_cluster_types::WorkerProcessId {
        self.backend
    }

    pub fn now(&self) -> WorkerMonotonicInstant {
        self.clock.now()
    }

    pub async fn update_task(
        &self,
        node_execution: NodeExecutionRef,
        original: novarocks_execution_types::UpdateTask,
        deadline: WorkerMonotonicInstant,
        ingress: WorkerIngressResponsibility,
    ) -> Result<WorkerTaskDelivery, WorkerRequestError> {
        let handle = self
            .node
            .submit_task_domain(node_execution, original, deadline, ingress)?;
        let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
        Ok(WorkerTaskDelivery { original })
    }
    pub async fn advance_node_execution_domain(
        &self,
        original: novarocks_execution_types::AdvanceNodeExecutionDomain,
        deadline: WorkerMonotonicInstant,
        ingress: WorkerIngressResponsibility,
    ) -> Result<WorkerNodeExecutionDelivery, WorkerRequestError> {
        self.advance_node_execution_domain_inner(
            original,
            deadline,
            ingress,
            #[cfg(novarocks_dev_controls)]
            false,
        )
        .await
    }
    #[cfg(novarocks_dev_controls)]
    #[doc(hidden)]
    pub async fn advance_node_execution_domain_selected(
        &self,
        original: novarocks_execution_types::AdvanceNodeExecutionDomain,
        deadline: WorkerMonotonicInstant,
        ingress: WorkerIngressResponsibility,
        panic_on_advance: bool,
    ) -> Result<WorkerNodeExecutionDelivery, WorkerRequestError> {
        self.advance_node_execution_domain_inner(original, deadline, ingress, panic_on_advance)
            .await
    }

    async fn advance_node_execution_domain_inner(
        &self,
        original: novarocks_execution_types::AdvanceNodeExecutionDomain,
        deadline: WorkerMonotonicInstant,
        ingress: WorkerIngressResponsibility,
        #[cfg(novarocks_dev_controls)] panic_on_advance: bool,
    ) -> Result<WorkerNodeExecutionDelivery, WorkerRequestError> {
        let handle = self.node.submit_node_execution_domain(
            original,
            deadline,
            ingress,
            #[cfg(novarocks_dev_controls)]
            panic_on_advance,
        )?;
        let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
        Ok(WorkerNodeExecutionDelivery { original })
    }

    pub fn node_execution_for_task(
        &self,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<NodeExecutionRef> {
        self.node.task_node_execution(task)
    }
    #[cfg(novarocks_dev_controls)]
    pub fn live_task_execution_control_for_test(
        &self,
        identity: novarocks_execution_types::TaskIdentity,
    ) -> Option<Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>> {
        self.node.live_task_execution_control_for_test(identity)
    }

    pub async fn cancel(
        &self,
        request: novarocks_execution_types::CancelTask,
        deadline: WorkerMonotonicInstant,
    ) -> Result<WorkerCancelOutcome, WorkerRequestError> {
        let operation = request.envelope().operation_id();
        match self.node.submit_cancel_task(request, deadline)? {
            super::node::NodeCancelHandle::Task(handle) => {
                let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
                Ok(WorkerCancelOutcome::Task(WorkerTaskDelivery { original }))
            }
            super::node::NodeCancelHandle::NodeExecution(handle) => {
                let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
                Ok(WorkerCancelOutcome::NodeExecution(
                    WorkerNodeExecutionDelivery { original },
                ))
            }
            super::node::NodeCancelHandle::Refused(reason) => {
                Ok(WorkerCancelOutcome::Refused { operation, reason })
            }
        }
    }

    pub async fn establish(
        &self,
        request: NodeExecutionCreationHeader,
        deadline: WorkerMonotonicInstant,
    ) -> Result<WorkerControlDelivery, WorkerRequestError> {
        if !self.node.serving().snapshot().started() {
            return Err(WorkerRequestError::StartupIncomplete);
        }
        let operation = request.envelope().operation_id();
        let handle = self.node.submit_establish(
            self.node.next_source(),
            operation,
            deadline,
            request,
            self.node.next_payload(),
        )?;
        let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
        Ok(WorkerControlDelivery { original })
    }
    pub async fn create(
        &self,
        request: Arc<CreateTask>,
        input: TaskCreationInput,
        ingress_retained_bytes: usize,
        deadline: WorkerMonotonicInstant,
        ingress: WorkerIngressResponsibility,
    ) -> Result<WorkerCreateDelivery, WorkerRequestError> {
        let payload = TaskCreatePayload {
            id: self.node.next_payload(),
            request,
            input,
            ingress_retained_bytes,
        };
        // Node constructs the actual TaskHostBinding from its own held
        // NodeExecution, original runtime generation, ports and identity issuer.
        let handle =
            self.node
                .submit_task_create(self.node.next_source(), deadline, payload, ingress)?;
        match handle {
            NodeCreateHandle::NodeExecution(handle) => {
                let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
                Ok(WorkerCreateDelivery::NodeExecution(
                    WorkerNodeExecutionDelivery { original },
                ))
            }
            NodeCreateHandle::BeforeNodeExecution(handle) => {
                let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
                Ok(WorkerCreateDelivery::BeforeNodeExecution(
                    WorkerControlDelivery { original },
                ))
            }
        }
    }
    async fn node_execution_request(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: WorkerMonotonicInstant,
        command: NodeExecutionCommand,
        #[cfg(novarocks_dev_controls)] panic_on_release: bool,
    ) -> Result<WorkerNodeExecutionDelivery, WorkerRequestError> {
        let handle = self.node.submit_node_execution_control(
            node_execution,
            self.node.next_source(),
            operation,
            deadline,
            command,
            #[cfg(novarocks_dev_controls)]
            panic_on_release,
        )?;
        let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
        Ok(WorkerNodeExecutionDelivery { original })
    }

    pub async fn abort(
        &self,
        request: AbortNodeExecution,
        deadline: WorkerMonotonicInstant,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        self.close(
            request.node_execution(),
            request.envelope().operation_id(),
            deadline,
            Some(request.cause()),
            #[cfg(novarocks_dev_controls)]
            false,
        )
        .await
    }
    async fn close(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: WorkerMonotonicInstant,
        cause: Option<novarocks_execution_types::AbortCause>,
        #[cfg(novarocks_dev_controls)] panic_on_release: bool,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        use super::control_request::DirectoryDecision;
        let (root, hosted) = match cause {
            Some(cause) => (
                ControlInput::Abort {
                    node_execution,
                    cause,
                },
                NodeExecutionCommand::Abort { cause },
            ),
            None => (
                ControlInput::Release { node_execution },
                NodeExecutionCommand::Release,
            ),
        };
        let route = self
            .node
            .submit_control(self.node.next_source(), operation, deadline, root)?;
        let original = route.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
        match original.body() {
            DirectoryDecision::Reply(_) => {
                Ok(WorkerCloseDelivery::Directory(WorkerControlDelivery {
                    original,
                }))
            }
            DirectoryDecision::ForwardClose => {
                let delivery = self
                    .node_execution_request(
                        node_execution,
                        operation,
                        deadline,
                        hosted,
                        #[cfg(novarocks_dev_controls)]
                        panic_on_release,
                    )
                    .await?;
                Ok(WorkerCloseDelivery::Hosted(delivery))
            }
        }
    }
    /// Diagnostic reads have no authority to refresh active or retained state.
    pub async fn get_final_node_execution_info(
        &self,
        node_execution: NodeExecutionRef,
        deadline: std::time::Instant,
    ) -> Result<crate::FinalNodeExecutionEvidence, novarocks_execution_types::OperationOutcome>
    {
        use novarocks_execution_types::OperationOutcome;
        if node_execution.worker_process_id() != self.backend {
            return Err(OperationOutcome::IdentityMismatch);
        }
        let (read, expiry) = self
            .node
            .final_node_execution_read(node_execution)
            .ok_or(OperationOutcome::Gone)?;
        let expired = || {
            expiry
                .get()
                .is_some_and(|origin| origin.has_expired(self.now()))
        };
        if expired() {
            return Err(OperationOutcome::Gone);
        }
        let result = super::lifecycle_read::await_final_node_execution(read, deadline).await;
        if expired() {
            return Err(OperationOutcome::Gone);
        }
        result
    }

    pub async fn release(
        &self,
        request: ReleaseNodeExecution,
        deadline: WorkerMonotonicInstant,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        self.release_inner(
            request,
            deadline,
            #[cfg(novarocks_dev_controls)]
            false,
        )
        .await
    }
    #[cfg(novarocks_dev_controls)]
    #[doc(hidden)]
    pub async fn release_selected(
        &self,
        request: ReleaseNodeExecution,
        deadline: WorkerMonotonicInstant,
        panic_on_release: bool,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        self.release_inner(request, deadline, panic_on_release)
            .await
    }

    async fn release_inner(
        &self,
        request: ReleaseNodeExecution,
        deadline: WorkerMonotonicInstant,
        #[cfg(novarocks_dev_controls)] panic_on_release: bool,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        self.close(
            request.node_execution(),
            request.envelope().operation_id(),
            deadline,
            None,
            #[cfg(novarocks_dev_controls)]
            panic_on_release,
        )
        .await
    }

    /// Inject at the original holder's failure notice. No new Work,
    /// conclusion, custody transfer or exit receipt is created here.
    #[cfg(novarocks_dev_controls)]
    pub fn report_selected_work_failure(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<(), &'static str> {
        self.node.report_selected_work_failure(node_execution)
    }
    /// This admission intentionally precedes metadata/ACK/payload pregrant.
    /// Only the returned admitted owner can perform the subsequent async read.
    pub fn begin_root_read(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: WorkerMonotonicInstant,
        request: &RootResultRead,
    ) -> Result<WorkerRootRead, WorkerRootReadError> {
        if request.root_task().worker_process_id() != self.backend {
            return Err(WorkerRootReadError::from_original(
                RootReadError::ForeignProcess,
            ));
        }
        let original = self
            .node
            .begin_root_read(
                node_execution,
                self.node.next_source(),
                operation,
                deadline,
                request,
            )
            .map_err(WorkerRootReadError::from_original)?;
        Ok(WorkerRootRead { original })
    }
    pub fn begin_task_root_read(
        &self,
        operation: TaskOperationId,
        deadline: WorkerMonotonicInstant,
        request: &RootResultRead,
    ) -> Result<WorkerRootRead, WorkerRootReadError> {
        if request.root_task().worker_process_id() != self.backend {
            return Err(WorkerRootReadError::from_original(
                RootReadError::ForeignProcess,
            ));
        }
        let node_execution = self
            .node
            .task_node_execution(request.root_task())
            .ok_or_else(|| WorkerRootReadError::from_original(RootReadError::UnknownTask))?;
        self.begin_root_read(node_execution, operation, deadline, request)
    }
}

/// These preserve the actual route/admission facts. Absence is not a Gone
/// receipt, and an admission refusal is not a fabricated channel verdict.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerRootReadErrorKind {
    ForeignProcess,
    UnknownNodeExecution,
    NodeExecutionRemoved,
    AdmissionRefused,
    TaskNotReady,
    NoRoot,
    Channel,
    UnknownTask,
    Capacity,
    WrongOwner,
}
#[derive(Debug)]
pub struct WorkerRootReadError {
    kind: WorkerRootReadErrorKind,
    // Its partial addresses refer to actual originals retained by Node. This
    // error itself owns metadata only, never those Work or source originals.
    original: RootReadError,
}
impl WorkerRootReadError {
    fn from_original(original: RootReadError) -> Self {
        use super::task::TaskRootReadError;
        let kind = match &original {
            RootReadError::ForeignProcess => WorkerRootReadErrorKind::ForeignProcess,
            RootReadError::UnknownNodeExecution => WorkerRootReadErrorKind::UnknownNodeExecution,
            RootReadError::NodeExecutionRemoved => WorkerRootReadErrorKind::NodeExecutionRemoved,
            RootReadError::Request(_) => WorkerRootReadErrorKind::AdmissionRefused,
            RootReadError::Task(
                TaskRootReadError::NotInstalled | TaskRootReadError::OwnerNotReady,
            ) => WorkerRootReadErrorKind::TaskNotReady,
            RootReadError::Task(TaskRootReadError::NoRoot) => WorkerRootReadErrorKind::NoRoot,
            RootReadError::Task(TaskRootReadError::Channel(_))
            | RootReadError::Channel(_)
            | RootReadError::Closed { .. } => WorkerRootReadErrorKind::Channel,
            RootReadError::UnknownTask => WorkerRootReadErrorKind::UnknownTask,
            RootReadError::Capacity(_) => WorkerRootReadErrorKind::Capacity,
            RootReadError::WrongOwner => WorkerRootReadErrorKind::WrongOwner,
        };
        Self { kind, original }
    }
    pub fn kind(&self) -> WorkerRootReadErrorKind {
        self.kind
    }
    /// The original sealed channel's applied ACK frontier, without a new read.
    pub fn closed_frontier(&self) -> Option<u64> {
        match &self.original {
            RootReadError::Closed { accepted_consumed } => Some(*accepted_consumed),
            _ => None,
        }
    }
    pub fn channel_error(&self) -> Option<RootChannelError> {
        match &self.original {
            RootReadError::Channel(error)
            | RootReadError::Task(super::task::TaskRootReadError::Channel(error)) => {
                Some(error.clone())
            }
            _ => None,
        }
    }
    pub fn deferral(&self) -> Option<novarocks_execution_types::root_result::RootReadDeferral> {
        use super::task::TaskRootReadError;
        use novarocks_execution_types::root_result::RootReadDeferral;
        match &self.original {
            RootReadError::Task(
                TaskRootReadError::NotInstalled | TaskRootReadError::OwnerNotReady,
            ) => Some(RootReadDeferral::Preparing),
            RootReadError::Capacity(facts) => Some(RootReadDeferral::ReadHoldersBusy(*facts)),
            RootReadError::Channel(RootChannelError::Capacity(cause))
            | RootReadError::Task(TaskRootReadError::Channel(RootChannelError::Capacity(cause))) => {
                Some(RootReadDeferral::ReadHoldersBusy(cause.resource_facts()))
            }
            _ => None,
        }
    }
}
impl fmt::Display for WorkerRootReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "original Worker Root read refused: {:?}", self.kind)
    }
}
impl std::error::Error for WorkerRootReadError {}
impl novarocks_execution_types::failure::FailureProjection for WorkerRootReadError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use super::node_execution_host::NodeExecutionRequestError;
        use super::task::TaskRootReadError;
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_control_runtime::transaction::RuntimeError;
        use novarocks_control_runtime_core::capacity::CapacityError;
        use novarocks_execution_types::failure::{FailureClass, FailureFact};
        let (class, reason) = match &self.original {
            RootReadError::ForeignProcess => (FailureClass::Data, R::RootReadIdentity),
            RootReadError::Closed { .. } => {
                return RootChannelError::Closed.failure_fact();
            }
            RootReadError::Channel(error)
            | RootReadError::Task(TaskRootReadError::Channel(error)) => {
                return error.failure_fact();
            }
            RootReadError::UnknownNodeExecution | RootReadError::NodeExecutionRemoved => {
                (FailureClass::Data, R::NodeExecutionMissing)
            }
            RootReadError::UnknownTask | RootReadError::Task(TaskRootReadError::NoRoot) => {
                (FailureClass::Data, R::RootReadUnknown)
            }
            RootReadError::Task(
                TaskRootReadError::NotInstalled | TaskRootReadError::OwnerNotReady,
            ) => (FailureClass::Control, R::RootControlReadAdmission),
            RootReadError::Capacity(facts) => {
                return FailureFact::new(
                    FailureClass::Resource,
                    R::RootControlReadCapacity.reason(),
                )
                .with_resource(*facts);
            }
            RootReadError::Request(original) => match &original.error {
                NodeExecutionRequestError::Runtime(RuntimeError::Capacity(
                    CapacityError::Exhausted(_),
                )) => (FailureClass::Resource, R::RootControlReadCapacity),
                NodeExecutionRequestError::AdmissionClosed => {
                    (FailureClass::Control, R::RootControlReadAdmission)
                }
                NodeExecutionRequestError::UnknownTask => (FailureClass::Data, R::RootReadUnknown),
                NodeExecutionRequestError::TaskNotReady => {
                    (FailureClass::Control, R::RootControlReadAdmission)
                }
                _ => (FailureClass::Invariant, R::ProtocolOwnerFailed),
            },
            RootReadError::WrongOwner => (FailureClass::Invariant, R::ProtocolOwnerFailed),
        };
        FailureFact::new(class, reason.reason())
    }
}
#[must_use = "The original admitted Root R owns this read and its actual data holder"]
pub struct WorkerRootRead {
    original: NodeRootRead,
}
impl WorkerRootRead {
    pub fn try_reserve_send_metadata(
        &self,
        bytes: usize,
    ) -> Result<RootMetadataReservation, RootChannelError> {
        self.original.try_reserve_send_metadata(bytes)
    }
    pub fn apply_consumed(&self) -> Result<u64, RootChannelError> {
        self.original.apply_consumed()
    }
    pub fn accepted_consumed(&self) -> u64 {
        self.original.accepted_consumed()
    }
    pub async fn read(self) -> Result<WorkerRootDelivery, WorkerRootReadError> {
        let original = self
            .original
            .read()
            .await
            .map_err(WorkerRootReadError::from_original)?;
        Ok(WorkerRootDelivery { original })
    }
}
#[must_use = "Keep the same Root delivery through the last physical send/backing alias"]
pub struct WorkerRootDelivery {
    original: NodeRootDelivery,
}
impl WorkerRootDelivery {
    pub fn reply(&self) -> &RootResultReply {
        self.original.reply()
    }
    pub fn take_drain_permit(&mut self) -> Option<TaskRootDrainPermit> {
        self.original.take_drain_permit()
    }
    pub fn into_parts(
        self,
    ) -> (
        RootResultReply,
        RootDeliveryOwner,
        Option<TaskRootDrainPermit>,
    ) {
        self.original.into_parts()
    }
}

/// The one admitted covered observation R. Frames borrow its original external
/// delivery; neither polling nor dropping a frame advances source coverage.
pub struct WorkerObservationStream {
    original: super::node_execution_host::requests::observation::NodeExecutionObservationStream,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerObservationErrorKind {
    NodeExecutionRemoved,
    OwnerFailed,
    FrameOutstanding,
    IntakeRejected,
    SourceRejected,
}
#[derive(Debug)]
pub struct WorkerObservationError {
    original:
        super::node_execution_host::requests::observation::NodeExecutionObservationStreamError,
}
impl WorkerObservationError {
    pub fn kind(&self) -> WorkerObservationErrorKind {
        use super::node_execution_host::requests::observation::NodeExecutionObservationStreamError as E;
        match &self.original {
            E::NodeExecutionRemoved => WorkerObservationErrorKind::NodeExecutionRemoved,
            E::FrameOutstanding => WorkerObservationErrorKind::FrameOutstanding,
            E::IntakeRejected(_) => WorkerObservationErrorKind::IntakeRejected,
            E::Source(_) => WorkerObservationErrorKind::SourceRejected,
            E::UnknownRequest | E::OwnerFailed | E::Intake(_) => {
                WorkerObservationErrorKind::OwnerFailed
            }
        }
    }
    pub fn source_refusal(
        &self,
    ) -> Option<&novarocks_worker_decisions::observation::CoveredSubscriptionError> {
        use super::{
            node_execution_host::observation::NodeExecutionObservationError as S,
            node_execution_host::requests::observation::NodeExecutionObservationStreamError as E,
        };
        match &self.original {
            E::Source(error) => match error.as_ref() {
                S::Source(refusal) => Some(refusal),
                _ => None,
            },
            _ => None,
        }
    }
    pub fn intake_reply(&self) -> Option<&WorkerNodeExecutionReplyBody> {
        match &self.original {
            super::node_execution_host::requests::observation::NodeExecutionObservationStreamError::IntakeRejected(body) => Some(body),
            _ => None,
        }
    }
}
impl fmt::Display for WorkerObservationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "original covered observation {:?}", self.kind())
    }
}
impl std::error::Error for WorkerObservationError {}
#[must_use = "A selected frame is acknowledged only after actual ordered transport acceptance"]
pub struct WorkerObservationFrameDelivery {
    original: super::node_execution_host::requests::observation::ObservationFrameDelivery,
}
impl WorkerObservationFrameDelivery {
    pub fn selected(&self) -> &novarocks_worker_decisions::observation::SelectedCoveredObservation {
        self.original.selected()
    }
    pub fn delivered(
        self,
    ) -> Result<
        novarocks_worker_decisions::observation::CoveredObservationBookmark,
        (WorkerObservationError, Self),
    > {
        match self.original.delivered() {
            Ok(bookmark) => Ok(bookmark),
            Err((original, frame)) => Err((
                WorkerObservationError { original },
                Self { original: frame },
            )),
        }
    }
}
impl WorkerObservationStream {
    /// The last frame can still be held after this transport has ended.
    pub fn end(&mut self) {
        self.original.end();
    }

    pub fn poll_next(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<WorkerObservationFrameDelivery, WorkerObservationError>> {
        self.original.poll_next(cx).map(|result| {
            result
                .map(|original| WorkerObservationFrameDelivery { original })
                .map_err(|original| WorkerObservationError { original })
        })
    }
    pub async fn next(&mut self) -> Result<WorkerObservationFrameDelivery, WorkerObservationError> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }
    /// Issues a bookmark of this same source's real delivered prefix. This
    /// neither acknowledges a selected frame nor opens a new request.
    pub fn bookmark(
        &self,
    ) -> Result<
        novarocks_worker_decisions::observation::CoveredObservationBookmark,
        WorkerObservationError,
    > {
        self.original
            .bookmark()
            .map_err(|original| WorkerObservationError { original })
    }
}
impl WorkerTaskControl {
    pub fn begin_status_subscription(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: WorkerMonotonicInstant,
        generation: u64,
        resume_revision: u64,
    ) -> Result<WorkerObservationStream, WorkerRequestError> {
        if node_execution.worker_process_id() != self.backend {
            return Err(WorkerRequestError::ForeignProcess(self.backend));
        }
        let original = self.node.begin_status_subscription(
            node_execution,
            self.node.next_source(),
            operation,
            deadline,
            generation,
            resume_revision,
        )?;
        Ok(WorkerObservationStream { original })
    }
}

/// A read keeps its exact original causal or positively sealed-source R until
/// the real external reply exits. Both variants carry the Core's original body.
#[must_use = "Retain the actual read delivery through response projection and send"]
pub struct WorkerTaskReadDelivery {
    // The original loan returns before its external endpoint is ended.
    payload: Option<super::task_read_payload::DynamicFilterReadDelivery>,
    original: TaskReadDelivery,
}
enum TaskReadDelivery {
    Live(
        RequestDelivery<
            WorkerNodeExecutionReplyBody,
            crate::task_proposal_ingress::RequestMetadata,
        >,
    ),
    Sealed(RequestDelivery<WorkerNodeExecutionReplyBody>),
}
impl WorkerTaskReadDelivery {
    pub fn dynamic_filter_payload(
        &self,
    ) -> Option<(
        novarocks_execution_types::DomainVersion,
        &dyn novarocks_execution_types::task_execution::domain::CodecOwnedContent,
    )> {
        self.payload
            .as_ref()
            .map(|loan| (loan.version(), loan.payload()))
    }
    pub fn operation(&self) -> TaskOperationId {
        match &self.original {
            TaskReadDelivery::Live(original) => original.request().operation,
            TaskReadDelivery::Sealed(original) => original.request().operation,
        }
    }
    pub fn body(&self) -> &WorkerNodeExecutionReplyBody {
        match &self.original {
            TaskReadDelivery::Live(original) => original.body(),
            TaskReadDelivery::Sealed(original) => original.body(),
        }
    }
}
impl WorkerTaskControl {
    async fn task_read(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: WorkerMonotonicInstant,
        command: NodeExecutionCommand,
    ) -> Result<WorkerTaskReadDelivery, WorkerRequestError> {
        use super::node::NodeTaskReadHandle;
        let (original, payload) =
            match self
                .node
                .submit_task_read(node_execution, operation, deadline, command)?
            {
                NodeTaskReadHandle::Live(handle, shared) => {
                    let original = handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?;
                    let payload = match &shared {
                        Some(shared) => shared
                            .take_ready()
                            .map_err(|_| WorkerRequestError::OwnerFailed)?,
                        None => None,
                    };
                    match (original.body(), &payload) {
                        (
                            WorkerNodeExecutionReplyBody::ReadPayload {
                                version,
                                payload: id,
                                ..
                            },
                            Some(loan),
                        ) if *version == loan.version() && *id == loan.payload_id() => {}
                        (WorkerNodeExecutionReplyBody::ReadPayload { .. }, _) | (_, Some(_)) => {
                            return Err(WorkerRequestError::OwnerFailed);
                        }
                        _ => {}
                    }
                    (TaskReadDelivery::Live(original), payload)
                }
                NodeTaskReadHandle::Sealed(handle) => (
                    TaskReadDelivery::Sealed(
                        handle.await.map_err(|_| WorkerRequestError::OwnerFailed)?,
                    ),
                    None,
                ),
            };
        Ok(WorkerTaskReadDelivery { payload, original })
    }
    pub async fn get_final_task_info(
        &self,
        node_execution: NodeExecutionRef,
        request: novarocks_execution_types::GetFinalTaskInfo,
        deadline: WorkerMonotonicInstant,
    ) -> Result<WorkerTaskReadDelivery, WorkerRequestError> {
        self.task_read(
            node_execution,
            request.envelope().operation_id(),
            deadline,
            NodeExecutionCommand::GetFinalInfo {
                task: request.identity(),
                stop_version: request.key().stop_version(),
            },
        )
        .await
    }
    pub async fn get_dynamic_filters(
        &self,
        node_execution: NodeExecutionRef,
        request: novarocks_execution_types::FetchTaskDynamicFilters,
        deadline: WorkerMonotonicInstant,
    ) -> Result<WorkerTaskReadDelivery, WorkerRequestError> {
        self.task_read(
            node_execution,
            request.envelope().operation_id(),
            deadline,
            NodeExecutionCommand::GetDynamicFilters {
                task: request.identity(),
                acknowledged: request.acknowledged_version(),
            },
        )
        .await
    }
}

impl WorkerTaskControl {
    /// Actual charged-resource samples; not queue counts or convergence proof.
    pub fn metrics_snapshot(&self) -> super::node_metrics::WorkerNodeMetricsSnapshot {
        self.node.metrics_snapshot()
    }
}

impl WorkerTaskControl {
    /// Nonblocking reads of the actual charged-preparation owner and physical
    /// fair queue. Busy means unavailable, never zero or a stale replay.
    pub fn try_preparation_snapshot(
        &self,
    ) -> Result<
        Option<super::node_metrics::WorkerPreparationSnapshot>,
        super::node_metrics::WorkerPreparationObservationError,
    > {
        self.node.try_preparation_snapshot()
    }
}

impl WorkerTaskControl {
    /// Nonblocking original registered Root census, not a settlement receipt.
    /// Busy, incomplete, poisoned or overflowing observations are unavailable.
    pub fn try_root_ownership_snapshot(
        &self,
    ) -> Option<crate::root_result_channel::RootOwnershipSnapshot> {
        self.node.try_root_ownership_snapshot()
    }
}

impl WorkerTaskControl {
    /// Independent raw samples of the original production poller slots. None
    /// means unavailable; no duration, phase or timestamp grants a health,
    /// scheduling, termination, physical-exit or resource-retirement verdict.
    pub fn try_control_plane_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerControlPlaneSnapshot> {
        self.node.try_control_plane_snapshot()
    }
    /// On-demand blockers from this exact NodeExecution's original Work tree.
    /// Roles used to run control/detachment are excluded. None is unavailable,
    /// absent, or already detached; it must not be read as an empty exit receipt.
    pub fn node_execution_detachment_blockers(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<
        Option<super::node_metrics::WorkerDetachmentBlockers>,
        novarocks_control_runtime::transaction::RuntimeError,
    > {
        self.node.node_execution_detachment_blockers(node_execution)
    }
    /// Cumulative original-owner diagnostics. These independently sampled
    /// counters are neither a coherent instant nor a capacity/exit receipt.
    pub fn runtime_observation_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerRuntimeObservationSnapshot> {
        self.node.runtime_observation_snapshot()
    }
    /// Advance at most `budget` original inventory records without blocking.
    /// Only a completing page carries a fresh interval; no cached inventory
    /// is supplied for busy or incomplete traversals.
    pub fn try_runtime_inventory_page(
        &self,
        budget: usize,
    ) -> Result<
        Option<super::node_metrics::WorkerRuntimeInventoryPage>,
        super::node_metrics::WorkerRuntimeObservationError,
    > {
        self.node.try_runtime_inventory_page(budget)
    }
}

impl WorkerTaskControl {
    /// Current original execution custody and physical Root borrows. Cold
    /// retention does not grant capacity reuse or prove final Scope removal.
    /// Busy, incomplete, poisoned or overflowing owners are unavailable.
    pub fn try_execution_quiescence_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerExecutionQuiescenceSnapshot> {
        self.node.try_execution_quiescence_snapshot()
    }
}

impl WorkerTaskControl {
    /// Original retained owners, sampled without waiting for any owner lock.
    /// Missing/busy/poisoned census omits the sample, never substitutes zero.
    pub fn try_protocol_retention_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerProtocolRetentionSnapshot> {
        self.node.try_protocol_retention_snapshot()
    }
}
