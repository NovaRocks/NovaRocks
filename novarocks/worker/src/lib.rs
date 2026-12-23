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

mod catalog_manager;
mod catalog_manager_config;
mod clock;
pub mod connector_batch_transform;
pub mod connector_write_runtime;
mod control_admission;
#[expect(
    dead_code,
    reason = "Only pre-switch fixtures still compile against this module."
)]
mod control_runtime;
pub mod control_runtime_policy;
mod convergence;
mod coordination;
pub mod node_coordination {
    pub use crate::coordination::{
        api::*,
        metrics::*,
        root::{WorkerRootDelivery, WorkerRootRead, WorkerRootReadError, WorkerRootReadErrorKind},
        subscription::{
            ObservationProjection, ObservationProjectionError, WorkerObservationError,
            WorkerObservationErrorKind, WorkerObservationFrameDelivery, WorkerObservationStream,
        },
        worker_control::{
            WorkerNodeConfig, WorkerNodeRuntime, WorkerNodeShutdownError, WorkerNodeStartRefusal,
        },
    };
    pub use novarocks_resource_api::stop::StopToken;
}
pub use coordination::ports::{
    ExecutionOutcome, PreparationFailure, PreparationWork, PreparedTask, StoppedExecution,
    TaskEndpoints, TaskPreparer,
};
pub use task_creation_cost::TaskCreationProjection;
mod credential_slot;
mod domain;
mod drain;
mod failure_reason;
pub mod guarded_bytes;
mod host;
mod inbound_capability;
mod lifecycle;
mod local_activity;
pub mod read_attempt;
mod receipt;
mod reliable_transport;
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
pub mod connector_page_source;
mod connector_preparation_flow;
pub mod connector_scan_filter;
mod connector_scan_runtime;
pub mod connector_scan_source;

/// Worker-owned runtime-filter artifacts and local resource contracts.
pub mod runtime_filter {
    pub mod artifact;
    pub mod artifact_query;
    pub mod codec;
    pub mod connector_scan;
    pub mod domain;
    pub mod execution_session;
    pub mod final_domain;
    pub mod fixture;
    pub mod materializer;
    pub mod observation;
    pub mod participant;
    pub mod participant_ingress;
}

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
    ProcessMemorySubmission, ProcessMemoryTarget, WorkerCancelOutcome, WorkerCloseDelivery,
    WorkerControlDelivery, WorkerControlReplyBody, WorkerCreateDelivery, WorkerCreateReply,
    WorkerIngressBacking, WorkerIngressPressure, WorkerIngressResponsibility,
    WorkerMonotonicInstant, WorkerNodeExecutionDelivery, WorkerNodeExecutionReplyBody,
    WorkerRequestError, WorkerRequestRefusal, WorkerRequestResult, WorkerRootDelivery,
    WorkerRootRead, WorkerRootReadError, WorkerRootReadErrorKind, WorkerTaskControl,
    WorkerTaskDelivery,
};
pub use control_runtime::node_bootstrap::{
    NodeControlConfig, NodeExecutionConfig, NodeWorkers, WorkerNodeConfig, WorkerNodeRuntime,
    WorkerNodeShutdownError, WorkerNodeStartRefusal,
};
pub use control_runtime::node_execution_host::observation::{
    ObservationProjection, ObservationProjectionError,
};
#[cfg(any(test, novarocks_dev_controls))]
pub use control_runtime::node_execution_host::work_issuer::NodeExecutionWorkTestOwner;
pub use control_runtime::node_execution_host::work_issuer::{
    InstanceWorkIssuer, NodeExecutionInstanceGrant, NodeExecutionWorkError, NodeExecutionWorkWake,
    RuntimeFilterSenderWork,
};
pub use control_runtime::node_geometry::{NodeGeometry, NodeGeometryError, NodeGeometryInputs};
pub use control_runtime::node_metrics::WorkerDetachmentBlockers;
pub use control_runtime::node_metrics::{
    WorkerCapacityRefusalKind, WorkerControlPlanePhase, WorkerControlPlaneSnapshot,
    WorkerControlPlaneTimerSnapshot, WorkerControlPlaneWorkerSnapshot,
    WorkerExecutionQuiescenceSnapshot, WorkerNodeExecutionRetentionSnapshot,
    WorkerNodeMetricsSnapshot, WorkerPreparationObservationError, WorkerPreparationSnapshot,
    WorkerProtocolRetentionSnapshot, WorkerRuntimeInputClass, WorkerRuntimeInventory,
    WorkerRuntimeInventoryPage, WorkerRuntimeObservationError, WorkerRuntimeObservationSnapshot,
};
pub use control_runtime::operator_stats::StatisticsSubmission;
/// Fixed Work labels used only for low-cardinality diagnostics.
pub use control_runtime::work_labels::WORK_DIAGNOSTIC_LABELS;
pub use convergence::{
    TaskConvergence, TaskConvergenceAdvance, TaskConvergenceRejection, TaskConvergenceSnapshot,
};
pub use coordination::ports::{
    TaskDynamicFilterProducer, TaskDynamicFilterWriter, TaskMemorySampler, TaskStatisticsFinalizer,
    TaskStatisticsProducer,
};
pub use credential_slot::NodeExecutionCredentialSlot;
pub use domain::NodeExecutionDomains;
pub use drain::{WorkerDrainState, WorkerServingState};
pub use host::{
    FinalNodeExecutionEvidence, FrozenCodecContent, HostRejection, NodeExecutionHost,
    NodeExecutionHostFactory, NodeExecutionHostInstance, NodeExecutionMaterializationControl,
    PreparationControlLoan, PreparedTaskInstallation, RunnableTask, SharedFactsRequest,
    TaskExecutionHost, TaskIngressRetirement,
};
pub use inbound_capability::{
    InboundFrameAdmission, InboundFrameClaim, InboundRetentionSnapshot, NormalClosedInbound,
    TaskInboundCapabilities,
};
pub use lifecycle::{
    LatchOutcome, NodeExecutionEvent, NodeExecutionOperationKind, NodeExecutionTransition,
    OperationAdmission, RootDrainAction, TaskTransition, TerminationLatch,
    classify_node_execution_transition, classify_operation_admission, classify_root_drain,
    classify_task_transition,
};
pub use novarocks_control_runtime::history::{
    HistoryCapture as WorkerHistoryCapture, HistorySlice as WorkerHistorySlice,
};
pub use novarocks_control_runtime_core::history::EffectHistoryPhase as WorkerEffectHistoryPhase;
pub use novarocks_control_runtime_core::history::HistoryFact as WorkerHistoryFact;
pub use novarocks_worker_decisions::node_execution::{
    TerminalIntent as TaskTerminalIntent, TerminalObservation as TaskTerminalObservation,
    TerminalStatistics as TaskTerminalStatistics,
};
pub use novarocks_worker_decisions::observation::{
    CoveredObservationBookmark as NodeCoveredObservationBookmark,
    CoveredObservationFact as NodeCoveredObservationFact,
    CoveredObservationFrame as NodeCoveredObservationFrame,
};
pub use novarocks_worker_decisions::retention::MonotonicInstant;

pub use novarocks_execution_types::OperationWaitCaps;
pub use receipt::{
    CancelTaskOutcome, CreateTaskOutcome, DynamicFilterReadOutcome, FinalTaskInfoOutcome,
    NodeExecutionOutcome, OperationReceipt, TaskDynamicFilterRead, UpdateTaskOutcome,
};
pub use reliable_transport::{
    ReliableTransportAckOutcome, ReliableTransportFailOpenReason, ReliableTransportFailureOutcome,
    ReliableTransportPolicy, ReliableTransportResourceLimit, ReliableTransportSendOutcome,
    ReliableTransportState, ReliableTransportStateError, ReliableTransportTick,
};
pub use runtime_filter_error::{RuntimeFilterContractError, RuntimeFilterContractErrorCode};

pub use novarocks_worker_decisions::node_execution::NodeExecutionAbortOrigin;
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
pub use task_execution_ports::{
    NodeExecutionLifecycleObserver, TaskExecutionMetrics, TaskExecutionPorts, TaskProtocolObserver,
};
pub use task_lifecycle::{
    CompletionExitCapability, CompletionExitNotice, TaskLifecycleHandoffError,
    TaskRootDrainCapability, TaskRootDrainFuture, TaskRootDrainOutcome, TaskRootDrainPermit,
    TaskStartPermit, TaskStartRefusal, TaskStopIntent, TaskTerminalPermit,
};
pub use task_protocol_event::{
    NodeExecutionLifecycleEvent, NodeExecutionLifecycleFact, RuntimeFilterSealObservation,
    TaskProtocolEvent,
};

pub use connector_preparation_flow::ScanPreparationTimer;
pub use connector_scan_runtime::{
    CatalogExecutionAccessError, CatalogReadExecutionResolver, CatalogWriteExecutionResolver,
    ConnectorReadDescriptor, ConnectorResourceBindingError, ConnectorScanRuntime,
    RuntimeFilterSessionResolver, ScanPreparationConfig, ScanStreamHost,
};
pub use task_preparation_limits::{METRIC_PUBLISH_MIN_INTERVAL, TaskPreparationLimits};
pub use task_reporter::TaskStatusReporter;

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
    DynamicFilterSubmission, TaskDynamicFilterCommittedNotice,
};
pub use coordination::shared::{FilterSenders, SharedHostFactory};
