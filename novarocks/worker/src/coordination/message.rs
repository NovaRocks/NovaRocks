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

//! All decisions for an instance, including control, share one arrival order.
use super::reply::ReplySlot;
use crate::{
    ExecutionOutcome, HostRejection, MonotonicInstant, PreparedTaskInstallation,
    TaskCreationProjection, TaskEndpoints, WorkerControlReplyBody, WorkerIngressResponsibility,
    WorkerNodeExecutionReplyBody, WorkerRequestError,
};
use novarocks_execution_types::{
    AbortNodeExecution, AdvanceNodeExecutionDomain, CancelTask, CreateTask, DomainVersion,
    NodeExecutionCreationHeader, ReleaseNodeExecution, TaskCreationInput, TaskDomainApplication,
    TaskIdentity, TaskOperationId, TaskStopVersion, UpdateTask,
};
use novarocks_worker_decisions::{
    node_execution::{DomainRefusal, RootDrainVerdict, TaskUpdateRefusal},
    observation::SubscriptionId,
    proposal_summary::ProposalSummary,
};
use std::num::NonZeroU64;
use std::sync::Arc;

pub(crate) enum RequestKind {
    Header(NodeExecutionCreationHeader),
    Create {
        request: Arc<CreateTask>,
        input: TaskCreationInput,
        projection: TaskCreationProjection,
        ingress: WorkerIngressResponsibility,
    },
    Update(UpdateTask, WorkerIngressResponsibility),
    Advance(AdvanceNodeExecutionDomain, WorkerIngressResponsibility),
    Cancel(CancelTask),
    Abort(AbortNodeExecution),
    Release(ReleaseNodeExecution),
    FinalInfo {
        task: TaskIdentity,
        stop_version: TaskStopVersion,
    },
    DynamicFilters {
        task: TaskIdentity,
        acknowledged: Option<DomainVersion>,
    },
}

pub(crate) enum Reply {
    Control(Arc<WorkerControlReplyBody>),
    Node(Arc<WorkerNodeExecutionReplyBody>),
}

pub(crate) type RequestReply = Result<Reply, WorkerRequestError>;

pub(crate) struct NodeRequest {
    pub arrival: MonotonicInstant,
    pub deadline: MonotonicInstant,
    pub operation: TaskOperationId,
    pub kind: RequestKind,
    pub reply: ReplySlot<RequestReply>,
}

pub(crate) enum StreamEvent {
    Open {
        generation: u64,
        resume_revision: u64,
        reply: ReplySlot<RequestReply>,
    },
    End(SubscriptionId),
}

pub(crate) enum NodeMessage {
    Request(Box<NodeRequest>),
    Subscription(StreamEvent),
    Materialized(Result<(), HostRejection>),
    Installed {
        task: TaskIdentity,
        endpoints: Arc<dyn TaskEndpoints>,
        installation: Box<PreparedTaskInstallation>,
    },
    ReadyToRun {
        task: TaskIdentity,
    },
    Proposals {
        task: TaskIdentity,
        batch: Box<ProposalSummary>,
    },
    DriversStopped {
        task: TaskIdentity,
    },
    ExecutionOutcome {
        task: TaskIdentity,
        outcome: Box<ExecutionOutcome>,
    },
    UpdateApplied {
        task: TaskIdentity,
        operation: NonZeroU64,
        result: Result<TaskDomainApplication, TaskUpdateRefusal>,
    },
    SharedUpdateApplied {
        operation: NonZeroU64,
        result: Result<(), Box<DomainRefusal>>,
    },
    FilterPublished {
        task: TaskIdentity,
        version: DomainVersion,
        domain_count: u32,
    },
    SnapshotReady {
        task: TaskIdentity,
    },
    RootEndAcknowledged {
        task: TaskIdentity,
        reply: ReplySlot<RootDrainVerdict>,
    },
    DeliveryFailed {
        failure: HostRejection,
    },
    Drain,
    IngressClosed,
    OwnerFenced,
}
