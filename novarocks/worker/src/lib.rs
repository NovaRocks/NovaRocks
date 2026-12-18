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

#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; the production library is linted separately; see ADR-0218."
    )
)]

//! Worker-owned policy for task execution.
//!
//! The execution contract supplies immutable cross-process facts. This crate
//! decides how one worker admits those facts, advances local lifecycle state,
//! fences exchange input, and accounts for its process-local time. It owns no
//! transport model and has no dependency on a query application or coordinator.

/// Capabilities compiled by this owner; activation still requires a role session.
pub const fn compiled_test_capabilities() -> (&'static str, &'static [&'static str]) {
    (
        env!("CARGO_PKG_NAME"),
        &[
            #[cfg(novarocks_dev_controls)]
            "test-controls",
        ],
    )
}

use std::num::NonZeroUsize;

mod admission_epoch;
mod catalog_manager;
mod catalog_manager_config;
mod clock;
pub mod connector_batch_transform;
pub mod connector_write_runtime;
mod control_admission;
mod control_runtime;
pub mod control_runtime_policy;
mod convergence;
mod credential_slot;
mod domain;
mod drain;
mod failure_reason;
pub mod guarded_bytes;
mod host;
mod inbound_capability;
mod ingress;
mod lease;
mod lifecycle;
mod local_activity;
mod operation;
pub mod read_attempt;
mod receipt;
mod reliable_transport;
pub mod result_batch;
pub mod result_buffer;
pub mod root_result_channel;
mod runtime_filter_error;
mod settlement;
mod task_completion;
mod task_completion_set;
mod task_conclusion;
mod task_creation_cost;
mod task_creation_gate;
mod task_diagnostics;
mod task_domain_execution;
pub use local_activity::{WorkerLocalActivity, WorkerLocalWork};
mod task_execution_ports;
mod task_lifecycle;
mod task_port;
mod task_preparation;
mod task_proposal_ingress;
mod task_protocol_event;
pub use task_preparation::{
    TaskPreparationChild, TaskPreparationChildExit, TaskPreparationChildRegistrationFailure,
    TaskPreparationOutputExit,
};
mod task_preparation_limits;
mod task_reporter;
pub use host::{
    TaskPreparationCapture, TaskPreparationCaptureTaken, TaskPreparationContext,
    TaskPreparationView, TaskScanSourceIssuer,
};
pub mod typed_connector_runtime;
pub mod typed_page_source;
mod typed_preparation_flow;
pub mod typed_scan_filter;
mod typed_scan_runtime;

/// Worker-owned runtime-filter artifacts and local resource contracts.
pub mod runtime_filter {
    pub mod artifact;
    pub mod artifact_query;
    pub mod codec;
    pub mod domain;
    pub mod execution_session;
    pub mod final_domain;
    pub mod fixture;
    pub mod materializer;
    pub mod observation;
    pub mod participant;
    pub mod participant_ingress;
    pub mod typed_scan;
}

pub use admission_epoch::WorkerAdmissionEpochAuthority;
pub use catalog_manager::{
    CatalogManager, CatalogManagerError, CatalogPinSnapshot, CatalogPruneResult,
    ConnectorExecutionRoleBindingFactorySet, DevMemoryCatalogDefinitions, DevMemoryCatalogSetError,
    StaticCatalogDefinitionError, StaticCatalogDefinitions,
};
pub use catalog_manager_config::{CatalogManagerConfig, DEFAULT_MAX_RETAINED_CATALOGS};
pub use clock::{ManualClock, ProcessMonotonicClock, WorkerMonotonicClock};
pub use control_runtime::lifecycle_read::TaskReadError;
pub use control_runtime::node_api::{
    ProcessMemoryAttempt, ProcessMemoryCandidate, ProcessMemoryOutcome, ProcessMemoryProtection,
    ProcessMemorySubmission, ProcessMemoryTarget, WorkerCancelOutcome, WorkerControlDelivery,
    WorkerControlReplyBody, WorkerCreateDelivery, WorkerCreateReply, WorkerIngressBacking,
    WorkerIngressResponsibility, WorkerMonotonicInstant, WorkerParticipationDelivery,
    WorkerParticipationReplyBody, WorkerRequestError, WorkerRequestRefusal, WorkerRequestResult,
    WorkerRootDelivery, WorkerRootRead, WorkerRootReadError, WorkerRootReadErrorKind,
    WorkerTaskControl, WorkerTaskDelivery,
};
pub use control_runtime::node_bootstrap::{
    NODE_CONTROL_STEP_BUDGET, NODE_PARTICIPATION_STEP_BUDGET, NodeAdmissionTicketConfig,
    NodeControlConfig, NodeParticipationCoreConfig, NodeWorkers, WorkerNodeConfig,
    WorkerNodeRuntime, WorkerNodeShutdownError, WorkerNodeStartRefusal,
};
pub use control_runtime::node_geometry::{NodeGeometry, NodeGeometryError, NodeGeometryInputs};
pub use control_runtime::node_metrics::WorkerDetachmentBlockers;
pub use control_runtime::node_metrics::{
    WorkerAdmissionSnapshot, WorkerCapacityRefusalKind, WorkerControlPlanePhase,
    WorkerControlPlaneSnapshot, WorkerControlPlaneTimerSnapshot, WorkerControlPlaneWorkerSnapshot,
    WorkerExecutionQuiescenceSnapshot, WorkerNodeMetricsSnapshot,
    WorkerParticipationRetentionSnapshot, WorkerPreparationObservationError,
    WorkerPreparationSnapshot, WorkerProtocolRetentionSnapshot, WorkerRuntimeInputClass,
    WorkerRuntimeInventory, WorkerRuntimeInventoryPage, WorkerRuntimeObservationError,
    WorkerRuntimeObservationSnapshot,
};
pub use control_runtime::operator_statistics::{
    StatisticsSubmission, TaskMemorySampler, TaskStatisticsFinalizer, TaskStatisticsProducer,
};
pub use control_runtime::participation_host::observation::{
    ObservationProjection, ObservationProjectionError,
};
#[cfg(any(test, novarocks_dev_controls))]
pub use control_runtime::participation_host::work_issuer::ParticipationWorkTestOwner;
pub use control_runtime::participation_host::work_issuer::{
    InstanceWorkIssuer, ParticipationInstanceGrant, ParticipationWorkError, ParticipationWorkWake,
    RuntimeFilterSenderWork,
};
/// Fixed Work labels used only for low-cardinality diagnostics.
pub use control_runtime::work_labels::WORK_DIAGNOSTIC_LABELS;
pub use convergence::{
    TaskConvergence, TaskConvergenceAdvance, TaskConvergenceRejection, TaskConvergenceSnapshot,
};
pub use credential_slot::ParticipationCredentialSlot;
pub use domain::{
    DomainPolicyRejection, ParticipationDomains, TaskDomains, commit_task_domain_updates,
    plan_task_domain_updates, task_domain_reaches_execution, validate_task_domain_membership,
};
pub use drain::{WorkerDrainState, WorkerServingState};
#[cfg(novarocks_dev_controls)]
pub use host::TestTaskUpdateConsumptionReservation;
pub use host::{
    FrozenCodecContent, HostRejection, ParticipationHost, ParticipationHostFactory,
    ParticipationHostInstance, ParticipationMaterializationControl, PreparationControlLoan,
    PreparedTaskInstallation, ReleasedParticipationEvidence, RunnableTask, SharedFactsRequest,
    TaskExecutionHost, TaskIngressRetirement,
};
pub use inbound_capability::{
    InboundFrameAdmission, InboundFrameClaim, InboundFrameDelivery, InboundRetentionSnapshot,
    NormalClosedInbound, TaskInboundCapabilities,
};
pub use ingress::{IngressRejection, authorize_inbound_frame};
pub use lease::{InstalledLease, LeaseBounds, LeaseProgression, MonotonicInstant, RequestHorizon};
pub use lifecycle::{
    LatchOutcome, OperationAdmission, ParticipationEvent, ParticipationOperationKind,
    ParticipationTransition, RootDrainAction, TaskTransition, TerminationLatch,
    classify_operation_admission, classify_participation_transition, classify_root_drain,
    classify_task_transition,
};
pub use novarocks_control_runtime::history::{
    HistoryCapture as WorkerHistoryCapture, HistorySlice as WorkerHistorySlice,
};
pub use novarocks_control_runtime_core::history::EffectHistoryPhase as WorkerEffectHistoryPhase;
pub use novarocks_control_runtime_core::history::HistoryFact as WorkerHistoryFact;
pub use novarocks_execution_types::AdmissionEpochCapability;
pub use novarocks_worker_decisions::admission::AdmissionTicketObservation as NodeAdmissionTicketObservation;
pub use novarocks_worker_decisions::observation::{
    CoveredObservationBookmark as NodeCoveredObservationBookmark,
    CoveredObservationFact as NodeCoveredObservationFact,
    CoveredObservationFrame as NodeCoveredObservationFrame,
};
pub use novarocks_worker_decisions::participation::{
    TerminalIntent as TaskTerminalIntent, TerminalObservation as TaskTerminalObservation,
    TerminalStatistics as TaskTerminalStatistics,
};

pub use operation::OperationWaitCaps;
pub use receipt::{
    AdmissionTicketOutcome, CancelTaskOutcome, CreateTaskOutcome, DynamicFilterReadOutcome,
    FinalTaskInfoOutcome, OperationReceipt, ParticipationOutcome, QuiesceParticipationOutcome,
    ReleaseAcknowledgement, ReleaseParticipationOutcome, TaskDynamicFilterRead, UpdateTaskOutcome,
};
pub use reliable_transport::{
    ReliableTransportAckOutcome, ReliableTransportFailOpenReason, ReliableTransportFailureOutcome,
    ReliableTransportPolicy, ReliableTransportResourceLimit, ReliableTransportSendOutcome,
    ReliableTransportState, ReliableTransportStateError, ReliableTransportTick,
};
pub use runtime_filter_error::{RuntimeFilterContractError, RuntimeFilterContractErrorCode};

pub use novarocks_worker_decisions::participation::ParticipationAbortOrigin;
pub use task_completion::{
    CompletionReservationError, TaskCompletionAction, TaskCompletionReservation,
    TaskCompletionSignal, TaskCompletionSlotRefusal, TaskCompletionSupervisor, TaskTerminalAction,
    TaskTerminalCallback,
};
pub use task_creation_gate::{NoopTaskCreationGate, TaskCreationGate};
pub use task_diagnostics::{
    PreparedCleanupDiagnostic, TaskDiagnosticKind, TaskSecondaryDiagnostic,
    TaskSecondaryDiagnosticsSnapshot,
};
pub use task_domain_execution::{
    DomainExecutionRejection, apply_planned_task_domain_updates, apply_task_domain_updates,
    commit_task_domain_execution_updates, plan_task_domain_execution_updates,
    validate_task_domain_execution_membership,
};
pub use task_execution_ports::{
    ParticipationLifecycleObserver, TaskExecutionMetrics, TaskExecutionPorts, TaskProtocolObserver,
    TaskResultLifecycle,
};
pub use task_lifecycle::{
    CompletionExitCapability, CompletionExitNotice, TaskLifecycleHandoffError,
    TaskRootDrainCapability, TaskRootDrainFuture, TaskRootDrainOutcome, TaskRootDrainPermit,
    TaskStartPermit, TaskStartRefusal, TaskStopIntent, TaskTerminalPermit,
};
pub use task_protocol_event::{
    ParticipationLifecycleEvent, ParticipationLifecycleFact, RuntimeFilterReleaseObservation,
    TaskProtocolEvent,
};

pub use task_preparation_limits::{METRIC_PUBLISH_MIN_INTERVAL, TaskPreparationLimits};
pub use task_reporter::TaskStatusReporter;
pub use typed_preparation_flow::ScanPreparationTimer;
pub use typed_scan_runtime::{
    CatalogExecutionAccessError, CatalogReadExecutionResolver, CatalogWriteExecutionResolver,
    ConnectorResourceBindingError, RuntimeFilterSessionResolver, ScanPreparationConfig,
    ScanStreamHost, TypedConnectorReadDescriptor, TypedScanRuntime,
};

/// Positive, ordered joint retained-result limits owned by one worker process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerResultRetainedLimits {
    per_root: NonZeroUsize,
    per_process: NonZeroUsize,
}

/// The immutable result policy is installed before a channel can reserve.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResultRetainedPolicyError {
    ZeroRoot,
    ZeroProcess,
    RootExceedsProcess { per_root: usize, per_process: usize },
}
impl std::fmt::Display for ResultRetainedPolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ZeroRoot => {
                f.write_str("per-root joint result retained-byte cap must be greater than 0")
            }
            Self::ZeroProcess => {
                f.write_str("per-process joint result retained-byte cap must be greater than 0")
            }
            Self::RootExceedsProcess {
                per_root,
                per_process,
            } => write!(
                f,
                "per-root joint result retained-byte cap {per_root} must not exceed per-process cap {per_process}"
            ),
        }
    }
}
impl std::error::Error for ResultRetainedPolicyError {}
impl novarocks_execution_types::failure::FailureProjection for ResultRetainedPolicyError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Invariant,
            match self {
                Self::ZeroRoot => R::ResultPolicyZeroRoot,
                Self::ZeroProcess => R::ResultPolicyZeroProcess,
                Self::RootExceedsProcess { .. } => R::ResultPolicyRootExceedsProcess,
            }
            .reason(),
        )
    }
}

impl WorkerResultRetainedLimits {
    pub fn try_new(per_root: usize, per_process: usize) -> Result<Self, ResultRetainedPolicyError> {
        let per_root = NonZeroUsize::new(per_root).ok_or(ResultRetainedPolicyError::ZeroRoot)?;
        let per_process =
            NonZeroUsize::new(per_process).ok_or(ResultRetainedPolicyError::ZeroProcess)?;
        if per_root > per_process {
            return Err(ResultRetainedPolicyError::RootExceedsProcess {
                per_root: per_root.get(),
                per_process: per_process.get(),
            });
        }
        Ok(Self {
            per_root,
            per_process,
        })
    }
    pub fn per_root(self) -> NonZeroUsize {
        self.per_root
    }
    pub fn per_process(self) -> NonZeroUsize {
        self.per_process
    }
}

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");

pub use control_runtime::node_api::{
    WorkerObservationError, WorkerObservationErrorKind, WorkerObservationFrameDelivery,
    WorkerObservationStream,
};

pub use novarocks_worker_decisions::observation::CoveredSubscriptionError as NodeCoveredSubscriptionError;

pub use control_runtime::node_api::WorkerTaskReadDelivery;

pub use control_runtime::dynamic_filters::{
    DynamicFilterSubmission, TaskDynamicFilterCommittedNotice, TaskDynamicFilterProducer,
    TaskDynamicFilterWriter,
};

#[cfg(test)]
mod result_policy_failure_tests {
    use super::*;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    #[test]
    fn immutable_policy_refusal_is_not_a_live_capacity_denial() {
        let cases = [
            (0, 1, ResultRetainedPolicyError::ZeroRoot),
            (1, 0, ResultRetainedPolicyError::ZeroProcess),
            (
                2,
                1,
                ResultRetainedPolicyError::RootExceedsProcess {
                    per_root: 2,
                    per_process: 1,
                },
            ),
        ];
        for (root, process, expected) in cases {
            let actual = WorkerResultRetainedLimits::try_new(root, process).unwrap_err();
            assert_eq!(actual, expected);
            assert_eq!(actual.failure_fact().class(), FailureClass::Invariant);
            assert_eq!(actual.failure_fact().resource(), None);
        }
        let valid = WorkerResultRetainedLimits::try_new(8, 16).unwrap();
        assert_eq!((valid.per_root().get(), valid.per_process().get()), (8, 16));
    }
}
