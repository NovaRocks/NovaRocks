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

//! Neutral effect values. Captures, permits, SDK carriers and their destructors
//! stay in the host. Completing an effect means handoff, never actual exit.

use crate::config::DispatchLane;
use crate::failure::AttemptFailure;
use crate::port_output::AttemptToLogical;
use crate::start::PayloadRef;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::{AttemptActionId, AttemptRequestToken, MonotonicInstant};
use novarocks_execution_types::{
    AbortParticipation, CancelTask, ContentFingerprint, CredentialDomainId, CredentialEpoch,
    DomainVersion, EdgeOpenVersion, ExchangeEdgeId, OperationEnvelope, ParticipationRef,
    PlanNodeId, ReleaseParticipation, SplitOffer, TaskIdentity, TaskOperationId, TaskStatusVersion,
};
use std::num::NonZeroU64;

pub type AttemptEffectId = AttemptActionId;

/// A host-computed fingerprint is passive data; the core never hashes a rich
/// carrier or confidential material during an actor turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrozenContentRef {
    pub resource: PayloadRef,
    pub fingerprint: ContentFingerprint,
    pub queued_bytes: usize,
}

#[derive(Clone, Debug)]
pub enum TaskDomainIntent {
    SplitAssignment {
        node: PlanNodeId,
        offer: SplitOffer,
        payload: PayloadRef,
        queued_bytes: usize,
    },
    TaskDynamicFilter {
        version: DomainVersion,
        payload: FrozenContentRef,
    },
    OpenExchangeEdges {
        version: EdgeOpenVersion,
        edges: Vec<ExchangeEdgeId>,
    },
    CloseExchangeDestination {
        version: DomainVersion,
        edge: ExchangeEdgeId,
        destination: TaskIdentity,
    },
}

#[derive(Clone, Debug)]
pub enum ParticipationDomainIntent {
    CatalogBinding {
        version: DomainVersion,
        payload: FrozenContentRef,
    },
    SharedDynamicFilter {
        version: DomainVersion,
        payload: FrozenContentRef,
    },
    Credential {
        domain: CredentialDomainId,
        epoch: CredentialEpoch,
        material: PayloadRef,
        queued_bytes: usize,
    },
}

/// Typed request metadata is frozen once. Original rich material is resolved
/// only by the executor, which keeps the same allocation for exact replay.
#[derive(Clone, Debug)]
pub enum OperationIntent {
    CreationHeader {
        envelope: OperationEnvelope,
        participation: ParticipationRef,
        material: PayloadRef,
    },
    CreateTask {
        envelope: OperationEnvelope,
        identity: TaskIdentity,
        creation: PayloadRef,
    },
    UpdateTask {
        envelope: OperationEnvelope,
        identity: TaskIdentity,
        domains: std::sync::Arc<[TaskDomainIntent]>,
    },
    AdvanceParticipationDomain {
        envelope: OperationEnvelope,
        participation: ParticipationRef,
        domain: ParticipationDomainIntent,
    },
    CancelTask(CancelTask),
    AbortParticipation(AbortParticipation),
    ReleaseParticipation(ReleaseParticipation),
}

#[derive(Clone, Debug)]
pub struct DispatchBatch {
    pub backend: WorkerProcessId,
    pub lane: DispatchLane,
    pub control_progress: bool,
    pub operations: Box<[OperationIntent]>,
    /// Includes both no-progress and statement bounds. Recheck before writing.
    pub deadline: MonotonicInstant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EffectClass {
    Business,
    Publication,
    Reply,
    Cleanup,
    Settlement,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PumpKind {
    SplitAssignment,
    DynamicFilters,
}

#[derive(Clone, Debug)]
pub enum Publication {
    ProtocolBatch(crate::publication::ProtocolPublication),
    Counter(novarocks_coordination_types::CounterObservation),
    FinalTaskInfo(crate::input::FinalTaskInfoRef),
    TaskSummary(TaskSummaryPublication),
    Diagnostics(crate::publication::DiagnosticPublication),
    DevRootObservation {
        task: TaskIdentity,
        status_version: TaskStatusVersion,
        installed: bool,
    },
}

#[derive(Clone, Copy, Debug)]
pub enum TaskSummaryPublication {
    Available {
        reference: crate::input::FinalTaskInfoRef,
        retain_for_profile: bool,
    },
    Missing {
        task: TaskIdentity,
        reason: crate::publication::DiagnosticMissing,
    },
}

#[derive(Clone, Debug)]
pub enum EffectBody {
    SendBatch {
        batch: DispatchBatch,
    },
    Withdraw {
        effect: AttemptEffectId,
    },
    /// Drain the original local pumps while convergence replies remain live.
    PrepareLocalConvergence,
    /// No remaining observer can start a read or consume a new counter.
    CloseObservations,
    OpenSubscription(std::sync::Arc<crate::observation::SubscriptionRequest>),
    /// Update the same generation's applied request record. This does not
    /// alter or restart the immutable RPC. Reopen uses explicit Close/Open.
    CloseSubscription {
        participation: ParticipationRef,
        generation: NonZeroU64,
    },
    ConfirmReadState {
        token: AttemptRequestToken,
        participation: ParticipationRef,
        generation: NonZeroU64,
        requested_at: MonotonicInstant,
    },
    /// Exact local lifecycle read on the original canonical Source. The
    /// original endpoint and access/capture credentials remain in that Source.
    ObserveProcess {
        request: AttemptRequestToken,
        participation: ParticipationRef,
    },
    StartPump {
        pump: PayloadRef,
        kind: PumpKind,
    },
    StopPump {
        pump: PayloadRef,
    },
    ReadDynamicFilters {
        operation: TaskOperationId,
        request: AttemptRequestToken,
        task: TaskIdentity,
        acknowledged: Option<DomainVersion>,
        advertised: DomainVersion,
    },
    AdmitDynamicFilterFeedback {
        request: AttemptRequestToken,
        task: TaskIdentity,
        version: DomainVersion,
        feedback: PayloadRef,
    },
    CollectParticipationInfo {
        request: AttemptRequestToken,
        participation: ParticipationRef,
        deadline: MonotonicInstant,
    },
    CollectDiagnostics {
        request: AttemptRequestToken,
        task: TaskIdentity,
        stop_version: novarocks_execution_types::TaskStopVersion,
        deadline: Option<MonotonicInstant>,
    },
    /// Resolve the original late/rejected diagnostic object for credentialed
    /// disposal on its same Source. The object never enters the poller.
    DisposeDiagnosticInfo {
        request: AttemptRequestToken,
        task: TaskIdentity,
        information: crate::input::FinalTaskInfoRef,
    },
    ReleaseCreationPayload {
        task: TaskIdentity,
        payload: PayloadRef,
    },
    Port(AttemptToLogical<AttemptFailure>),
    Publish(Publication),
    /// Latest complete queue facts accepted by the original attempt. This
    /// notification neither acknowledges an operation nor advances a cursor.
    PumpSplitProgress {
        pump: PayloadRef,
        task: TaskIdentity,
        version: novarocks_execution_types::TaskStatusVersion,
        queues: novarocks_execution_types::SplitProgressSnapshot,
        terminal: bool,
        operation_limit: usize,
        update_wait: novarocks_execution_types::MaxWait,
    },
    /// Local admission is reported even when no remote operation was released.
    PumpUpdateAdmitted {
        pump: PayloadRef,
        delivery: crate::input::SplitDeliveryRef,
        settlement: Option<crate::split_delivery::SplitDeliverySettlement>,
    },
    /// The association begins only at the original operation release point.
    PumpOperationReleased {
        pump: PayloadRef,
        delivery: crate::input::SplitDeliveryRef,
        operation: TaskOperationId,
    },
    /// Preserve the exact receipt, including split watermarks and queue depth.
    PumpOperationSettled {
        pump: PayloadRef,
        delivery: crate::input::SplitDeliveryRef,
        operation: TaskOperationId,
        settlement: crate::split_delivery::SplitDeliverySettlement,
    },
}

#[derive(Clone, Debug)]
pub struct AttemptEffect {
    pub id: AttemptEffectId,
    pub class: EffectClass,
    pub body: EffectBody,
}

impl TaskDomainIntent {
    pub const fn kind(&self) -> novarocks_execution_types::TaskDomainKind {
        use novarocks_execution_types::TaskDomainKind as K;
        match self {
            Self::SplitAssignment { .. } => K::SplitAssignment,
            Self::TaskDynamicFilter { .. } => K::TaskDynamicFilter,
            Self::OpenExchangeEdges { .. } => K::OpenExchangeEdges,
            Self::CloseExchangeDestination { .. } => K::CloseExchangeDestination,
        }
    }
}

impl ParticipationDomainIntent {
    pub const fn kind(&self) -> novarocks_execution_types::ParticipationDomainKind {
        use novarocks_execution_types::ParticipationDomainKind as K;
        match self {
            Self::CatalogBinding { .. } => K::CatalogBinding,
            Self::SharedDynamicFilter { .. } => K::SharedDynamicFilter,
            Self::Credential { .. } => K::Credential,
        }
    }
}

impl OperationIntent {
    pub fn envelope(&self) -> OperationEnvelope {
        match self {
            Self::CreationHeader { envelope, .. }
            | Self::CreateTask { envelope, .. }
            | Self::UpdateTask { envelope, .. }
            | Self::AdvanceParticipationDomain { envelope, .. } => *envelope,
            Self::CancelTask(r) => r.envelope(),
            Self::AbortParticipation(r) => r.envelope(),
            Self::ReleaseParticipation(r) => r.envelope(),
        }
    }
    pub fn with_max_wait(self, wait: novarocks_execution_types::MaxWait) -> Self {
        let new = OperationEnvelope::new(self.operation_id(), self.kind(), wait);
        match self {
            Self::CreationHeader {
                participation,
                material,
                ..
            } => Self::CreationHeader {
                envelope: new,
                participation,
                material,
            },
            Self::CreateTask {
                identity, creation, ..
            } => Self::CreateTask {
                envelope: new,
                identity,
                creation,
            },
            Self::UpdateTask {
                identity, domains, ..
            } => Self::UpdateTask {
                envelope: new,
                identity,
                domains,
            },
            Self::AdvanceParticipationDomain {
                participation,
                domain,
                ..
            } => Self::AdvanceParticipationDomain {
                envelope: new,
                participation,
                domain,
            },
            Self::CancelTask(r) => Self::CancelTask(r.with_max_wait(wait)),
            Self::AbortParticipation(r) => Self::AbortParticipation(r.with_max_wait(wait)),
            Self::ReleaseParticipation(r) => Self::ReleaseParticipation(r.with_max_wait(wait)),
        }
    }
    pub fn operation_id(&self) -> TaskOperationId {
        self.envelope().operation_id()
    }
    pub fn kind(&self) -> novarocks_execution_types::OperationKind {
        self.envelope().kind()
    }
    pub fn lane(&self) -> DispatchLane {
        if self.requires_control_progress() {
            DispatchLane::Control
        } else {
            DispatchLane::Ordinary
        }
    }
    pub fn worker_process_id(&self) -> WorkerProcessId {
        match self {
            Self::CreationHeader { participation, .. }
            | Self::AdvanceParticipationDomain { participation, .. } => {
                participation.worker_process_id()
            }
            Self::CreateTask { identity, .. } | Self::UpdateTask { identity, .. } => {
                identity.worker_process_id()
            }
            Self::CancelTask(r) => r.identity().worker_process_id(),
            Self::AbortParticipation(r) => r.participation().worker_process_id(),
            Self::ReleaseParticipation(r) => r.participation().worker_process_id(),
        }
    }
    pub fn requires_control_progress(&self) -> bool {
        match self {
            Self::UpdateTask { domains, .. } => {
                !domains.is_empty()
                    && domains
                        .iter()
                        .all(|d| matches!(d, TaskDomainIntent::CloseExchangeDestination { .. }))
            }
            Self::CancelTask(_) | Self::AbortParticipation(_) | Self::ReleaseParticipation(_) => {
                true
            }
            _ => false,
        }
    }
}
