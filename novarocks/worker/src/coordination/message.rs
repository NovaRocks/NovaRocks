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
    NodeExecutionCreationHeader, NodeExecutionDomainUpdate, TaskCreationInput,
    TaskDomainApplication, TaskDomainUpdate, TaskIdentity, TaskOperationId, TaskStopVersion,
    UpdateTask,
};
use novarocks_worker_decisions::{
    node_execution::{DomainRefusal, RootDrainVerdict, TaskUpdateRefusal},
    observation::SubscriptionId,
    proposal_summary::{Proposal, ProposalSummary, SourceId},
};
use std::{
    collections::VecDeque,
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::Notify;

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
    Release,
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
    DynamicFilters(
        Arc<WorkerNodeExecutionReplyBody>,
        crate::TaskDynamicFilterRead,
    ),
}

pub(crate) type RequestReply = Result<Reply, WorkerRequestError>;

pub(crate) struct NodeRequest {
    pub arrival: MonotonicInstant,
    pub deadline: MonotonicInstant,
    pub operation: TaskOperationId,
    pub kind: RequestKind,
    pub reply: ReplySlot<RequestReply>,
    #[cfg(novarocks_dev_controls)]
    pub inject_panic: bool,
    body_bytes: u64,
}

pub(crate) enum StreamEvent {
    Open {
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        generation: u64,
        resume_revision: u64,
        reply: ReplySlot<super::subscription::OpenResult>,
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
    EvidenceSealed(crate::FinalNodeExecutionEvidence),
    DeliveryFailed {
        failure: HostRejection,
    },
    Drain,
    IngressClosed,
    OwnerFenced,
    Tick,
    #[cfg(test)]
    Panic,
    #[cfg(novarocks_dev_controls)]
    WorkFailed,
}

impl NodeRequest {
    pub fn new(
        arrival: MonotonicInstant,
        deadline: MonotonicInstant,
        operation: TaskOperationId,
        kind: RequestKind,
        reply: ReplySlot<RequestReply>,
    ) -> Self {
        let body_bytes = kind.body_bytes();
        Self {
            arrival,
            deadline,
            operation,
            kind,
            reply,
            #[cfg(novarocks_dev_controls)]
            inject_panic: false,
            body_bytes,
        }
    }
}

impl RequestKind {
    /// Count the waiting RPC bodies once, independently of ingress and
    /// preparation charges. Read the codec's cached lengths outside the lock.
    fn body_bytes(&self) -> u64 {
        let bytes = match self {
            RequestKind::Header(header) => header
                .catalog_binding()
                .encoded_len()
                .saturating_add(header.initial_runtime_filter().encoded_len())
                .saturating_add(header.query_options().encoded_len())
                .saturating_add(header.initial_credential().material().encoded_len()),
            RequestKind::Create { input, .. } => input.fragment_package().len(),
            RequestKind::Update(update, _ingress) => match update.domain() {
                TaskDomainUpdate::SplitAssignment(batch) => batch.payload().encoded_len(),
                TaskDomainUpdate::TaskDynamicFilter { payload, .. } => payload.encoded_len(),
                TaskDomainUpdate::OpenExchangeEdges { edges } => {
                    std::mem::size_of_val(edges.as_slice())
                }
                TaskDomainUpdate::CloseExchangeDestination { destinations } => {
                    std::mem::size_of_val(destinations.as_slice())
                }
            },
            RequestKind::Advance(update, _ingress) => match update.domain() {
                NodeExecutionDomainUpdate::CatalogBinding { payload, .. }
                | NodeExecutionDomainUpdate::SharedDynamicFilter { payload, .. } => {
                    payload.encoded_len()
                }
                NodeExecutionDomainUpdate::Credential(update) => update.material().encoded_len(),
            },
            RequestKind::Cancel(_)
            | RequestKind::Abort(_)
            | RequestKind::Release
            | RequestKind::FinalInfo { .. }
            | RequestKind::DynamicFilters { .. } => 0,
        };
        bytes as u64
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct QueueSnapshot {
    pub messages: usize,
    pub body_bytes: u64,
    pub oldest: Option<Instant>,
}

struct Entry {
    message: NodeMessage,
    enqueued: Instant,
    body_bytes: u64,
}

#[derive(Default)]
struct Queue {
    items: VecDeque<Entry>,
    body_bytes: u128,
    // The marked prefix is immutable, even when its last message has the
    // same Task as a new proposal. Only the unmarked tail can be extended.
    remaining: usize,
    closed: bool,
}

impl Queue {
    fn push(&mut self, message: NodeMessage, body_bytes: u64) {
        self.items.push_back(Entry {
            message,
            enqueued: Instant::now(),
            body_bytes,
        });
        self.body_bytes += u128::from(body_bytes);
    }
}

#[derive(Default)]
pub(crate) struct Sender {
    queue: Mutex<Queue>,
    ready: Notify,
}

impl Sender {
    /// A closed address returns the original item to its caller. Never route it
    /// to a new instance, even when the directory now lists the same identity.
    pub fn send(&self, message: NodeMessage) -> Result<(), NodeMessage> {
        let bytes = match &message {
            NodeMessage::Request(request) => request.body_bytes,
            _ => 0,
        };
        let mut queue = self.queue.lock().expect("node inbox");
        if queue.closed {
            return Err(message);
        }
        queue.push(message, bytes);
        drop(queue);
        self.ready.notify_one();
        Ok(())
    }

    /// Only neutral facts enter the lock. The reporter retains custody of
    /// discarded sources and all sources returned with an undelivered proposal.
    pub fn propose(
        &self,
        task: TaskIdentity,
        proposal: Proposal,
    ) -> Result<Option<SourceId>, Proposal> {
        let mut queue = self.queue.lock().expect("node inbox");
        if queue.closed {
            return Err(proposal);
        }
        if queue.items.len() > queue.remaining
            && let Some(Entry {
                message: NodeMessage::Proposals { task: tail, batch },
                ..
            }) = queue.items.back_mut()
            && *tail == task
        {
            return Ok(batch.push(proposal));
        }
        let mut batch = Box::<ProposalSummary>::default();
        let discarded = batch.push(proposal);
        queue.push(NodeMessage::Proposals { task, batch }, 0);
        drop(queue);
        self.ready.notify_one();
        Ok(discarded)
    }

    pub fn snapshot(&self) -> QueueSnapshot {
        let queue = self.queue.lock().expect("node inbox");
        QueueSnapshot {
            messages: queue.items.len(),
            body_bytes: u64::try_from(queue.body_bytes).unwrap_or(u64::MAX),
            oldest: queue.items.front().map(|item| item.enqueued),
        }
    }
}

#[derive(Default)]
pub(crate) struct Inbox {
    pub sender: Arc<Sender>,
}

impl Inbox {
    pub async fn ready(&self) {
        while self
            .sender
            .queue
            .lock()
            .expect("node inbox")
            .items
            .is_empty()
        {
            self.sender.ready.notified().await;
        }
    }

    pub fn mark_batch(&mut self) {
        let mut queue = self.sender.queue.lock().expect("node inbox");
        queue.remaining = queue.items.len();
    }

    pub fn next_in_batch(&mut self) -> Option<NodeMessage> {
        let mut queue = self.sender.queue.lock().expect("node inbox");
        queue.remaining = queue.remaining.checked_sub(1)?;
        let entry = queue.items.pop_front().expect("marked node message");
        queue.body_bytes -= u128::from(entry.body_bytes);
        Some(entry.message)
    }

    /// The supervisor can still mark and settle every original pending item.
    pub fn close(&mut self) {
        self.sender.queue.lock().expect("node inbox").closed = true;
    }
}

impl Drop for Inbox {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests;
