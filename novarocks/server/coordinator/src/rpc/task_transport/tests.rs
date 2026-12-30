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

//! Wire-level coverage of the task carrier.
//!
//! Every test drives the real client against a loopback Tonic peer built
//! from the coordinator's own generated stub, so batch framing, receipt
//! attribution, status streaming, and the deployment JWT interceptor are
//! exercised rather than mocked.

use super::wire::*;
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordinator_rpc::transport::Client;
use novarocks_execution_types::{RuntimeEndpoint, WorkerProcessDescriptor};
use novarocks_rpc_codec::rpc::RpcEndpointDomain;
use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
};

use std::collections::VecDeque;

use novarocks_execution::task_execution::{
    AbortCause, AbortNodeExecution, CancelReason, CancelTask, CreateTaskReceipt,
    CredentialDomainId, CredentialEpoch, CredentialUpdate, DomainVersion, NodeExecutionReceipt,
    NodeExecutionState, TaskDomainUpdate, TaskFinalCounters, TaskOutputFacts, TaskState,
    TaskStatus, TaskStatusVersion, TaskStopVersion, UpdateTask,
};
use novarocks_execution_types::{AttemptId, QueryId};
use novarocks_execution_types::{
    PlanNodeSplitReceipt, SplitWatermark, TaskDomainReceipt, UpdateTaskReceipt,
};
use novarocks_execution_types::{QueryExecutionId, StageId, TaskId};
use novarocks_proto::{catalog, filter};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::domain::{WireContent, WireCredential};
use novarocks_rpc_codec::operation::{
    CREATION_HEADER_FILTER_DOMAIN_TAG, CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
};
use novarocks_rpc_codec::operation::{
    CoveredCatchUpComplete, CoveredObservationBookmark, decode_revision_status_subscription,
    encode_node_execution_ack, encode_operation_outcome, encode_revision_status_event,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use novarocks_rpc_transport::generated::worker_service_server::{
    WorkerService, WorkerServiceServer,
};

use super::*;

// -----------------------------------------------------------------------
// Fixtures
// -----------------------------------------------------------------------

fn execution_id() -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(0x7a5c, 0x0006),
        AttemptId::new(1).expect("attempt one is nonzero"),
    )
    .expect("a nonzero query id")
}

fn identity(task: u32, backend: WorkerProcessId) -> TaskIdentity {
    TaskIdentity::new(
        execution_id(),
        StageId::new(1).expect("a nonzero stage id"),
        TaskId::new(task).expect("a nonzero task id"),
        backend,
    )
}

fn status_at(identity: TaskIdentity, version: TaskStatusVersion) -> TaskStatus {
    TaskStatus::try_new(
        identity,
        version,
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .expect("a running task status")
}

fn node_execution(backend: WorkerProcessId) -> NodeExecutionRef {
    NodeExecutionRef::new(
        execution_id(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    )
}

fn cancel_intent(task: u32, backend: WorkerProcessId) -> OperationIntent {
    OperationIntent::CancelTask(CancelTask::new(
        novarocks_execution_types::testkit::task_operation_id(),
        identity(task, backend),
        CancelReason::UpstreamNoLongerNeeded,
    ))
}

fn abort_intent(node_execution: NodeExecutionRef) -> OperationIntent {
    OperationIntent::AbortNodeExecution(AbortNodeExecution::new(
        novarocks_execution_types::testkit::task_operation_id(),
        node_execution,
        AbortCause::QueryFailed,
        novarocks_execution_types::testkit::protocol_retention(),
    ))
}

fn update_intent(task: u32, backend: WorkerProcessId, version: u64) -> OperationIntent {
    OperationIntent::UpdateTask(Arc::new(
        UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            identity(task, backend),
            TaskDomainUpdate::TaskDynamicFilter {
                version: DomainVersion::new(version).expect("a positive domain version"),
                payload: Arc::new(WireContent::new(
                    b"novarocks.test.task_dynamic_filter.v1",
                    filter::RuntimeFilterEnvelope::default(),
                )),
            },
        )
        .expect("one domain is an update"),
    ))
}

fn released_batch(backend: WorkerProcessId, intents: Vec<OperationIntent>) -> Vec<OperationIntent> {
    assert!(intents.iter().all(|i| i.worker_process_id() == backend));
    intents
}

fn creation_header(
    node: NodeExecutionRef,
    id: TaskOperationId,
    expected: proto::QueryOptions,
) -> NodeExecutionCreationHeader {
    NodeExecutionCreationHeader::new(
        id,
        node,
        Arc::new(WireContent::new(
            novarocks_rpc_codec::domain::MANAGED_CATALOG_DOMAIN_TAG,
            novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment::Static(Vec::new())
                .into_proto(),
        )),
        Arc::new(WireContent::new(
            CREATION_HEADER_FILTER_DOMAIN_TAG,
            proto::RuntimeFilterContribution::default(),
        )),
        Arc::new(WireContent::new(
            CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
            expected,
        )),
        CredentialUpdate::new(
            CredentialDomainId::new(1),
            CredentialEpoch::FIRST,
            Arc::new(
                WireCredential::decode(&[], FieldPath::root("credential"))
                    .expect("an empty credential table is legal"),
            ),
        ),
        novarocks_connector_types::testkit::statement_operation_identity(),
        novarocks_execution_types::testkit::node_execution_timing(),
    )
}

#[test]
fn a_creation_header_encodes_the_query_options_owned_by_its_intent() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let expected = proto::QueryOptions {
        query_memory_limit_per_node_bytes: Some(4096),
        task_concurrency: Some(4),
        ..proto::QueryOptions::default()
    };
    let request = creation_header(
        node_execution(backend),
        novarocks_execution_types::testkit::task_operation_id(),
        expected,
    );
    let encoded = encode_header(&request).unwrap();
    assert_eq!(encoded.query_options, Some(expected));
    assert_eq!(
        codec::wire_size::creation_header(&request).unwrap(),
        prost::Message::encoded_len(&proto::ApplyTaskOperationsRequest {
            creation_header: Some(encoded),
            ..Default::default()
        })
    );
}

#[test]
fn both_managed_catalog_assignments_survive_header_encoding() {
    use catalog::node_execution_catalog_assignment::Mode;
    use novarocks_rpc_codec::domain::MANAGED_CATALOG_DOMAIN_TAG;

    let handles = catalog::CatalogHandles {
        handles: vec![catalog::CatalogHandle {
            catalog_name: "lake".into(),
            version: vec![0x11; 32],
        }],
    };
    for mode in [
        Mode::StaticHandles(handles),
        Mode::DevMemory(catalog::DevelopmentCatalogAssignment {
            required_handles: Some(Default::default()),
            definitions: Vec::new(),
        }),
    ] {
        let binding = Arc::new(WireContent::new(
            MANAGED_CATALOG_DOMAIN_TAG,
            catalog::NodeExecutionCatalogAssignment { mode: Some(mode) },
        ));
        let request = NodeExecutionCreationHeader::new(
            novarocks_execution_types::testkit::task_operation_id(),
            node_execution(novarocks_cluster_types::testkit::worker_process_id()),
            binding,
            Arc::new(WireContent::new(
                CREATION_HEADER_FILTER_DOMAIN_TAG,
                proto::RuntimeFilterContribution::default(),
            )),
            Arc::new(WireContent::new(
                CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
                proto::QueryOptions::default(),
            )),
            CredentialUpdate::new(
                CredentialDomainId::new(1),
                CredentialEpoch::FIRST,
                Arc::new(WireCredential::decode(&[], FieldPath::root("credential")).unwrap()),
            ),
            novarocks_connector_types::testkit::statement_operation_identity(),
            novarocks_execution_types::testkit::node_execution_timing(),
        );
        let intent = OperationIntent::CreationHeader(Arc::new(request));
        let batch =
            encode_apply_batch(std::slice::from_ref(&intent), TransportBudget::DEFAULT).unwrap();
        let EncodedMethodRequest::Ordinary(request) = batch.request else {
            panic!("ordinary header required")
        };
        assert!(request.operations.is_empty());
        assert!(
            request
                .creation_header
                .unwrap()
                .catalog_assignment
                .unwrap()
                .mode
                .is_some()
        );
    }
}

// -----------------------------------------------------------------------
// The loopback peer
// -----------------------------------------------------------------------

/// How the peer answers one `ApplyTaskOperations`.
#[derive(Clone, Debug)]
enum ApplyAnswer {
    /// One receipt per request item, in request order.
    Outcomes(Vec<OperationOutcome>),
    /// The same receipts, reversed.
    Reversed(Vec<OperationOutcome>),
    /// The same receipts with the last one missing.
    Truncated(Vec<OperationOutcome>),
    /// One receipt per request item, each with its own body.
    WithAck(Vec<(OperationOutcome, Option<proto::task_operation_verdict::Ack>)>),
    DelayAbort(NodeExecutionRef, Arc<tokio::sync::Notify>),
    IdentityMismatchAfter(Arc<tokio::sync::Notify>),
    DamagedDuplicate,
    /// Accept what the request actually carries.
    Matching,
    MatchingAfter(Arc<tokio::sync::Notify>),
    Reject(tonic::Code),
    RejectWithMessage(tonic::Code, &'static str),
}

/// How the peer answers one `SubscribeTaskStatus`.
enum SubscribeAnswer {
    /// Deliver these events, then close the stream.
    EventsThenClose(Vec<proto::TaskStatusStreamEvent>),
    /// Deliver these events and keep the stream open.
    EventsThenHold(Vec<proto::TaskStatusStreamEvent>),
    Reject(tonic::Code),
    ForeignProcess(WorkerProcessId),
    StallOpening,
}

/// One fixed healthy external peer script for the installed-host test. These
/// are wire facts authored by this peer, never FE local-work exit reports.
/// Only the fixed external test peer waits here. A release is persistent;
/// registration precedes checking it, and canceled RPCs drop their waiter.
struct SingleRootIoGate {
    released: std::sync::atomic::AtomicBool,
    waiters: std::sync::atomic::AtomicUsize,
    changed: tokio::sync::Notify,
}

struct SingleRootIoWaiter<'a>(&'a std::sync::atomic::AtomicUsize);
impl Drop for SingleRootIoWaiter<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

impl SingleRootIoGate {
    fn new() -> Self {
        Self {
            released: std::sync::atomic::AtomicBool::new(false),
            waiters: std::sync::atomic::AtomicUsize::new(0),
            changed: tokio::sync::Notify::new(),
        }
    }

    async fn wait(&self) {
        use std::sync::atomic::Ordering;
        self.waiters.fetch_add(1, Ordering::AcqRel);
        let _waiter = SingleRootIoWaiter(&self.waiters);
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.released.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    fn waiting(&self) -> bool {
        self.waiters.load(std::sync::atomic::Ordering::Acquire) != 0
    }

    fn release(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::Release);
        self.changed.notify_waiters();
    }
}

pub(crate) struct SingleRootReleaseGuard(Arc<SingleRootIoGate>);

impl Drop for SingleRootReleaseGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

pub(crate) struct FinalInfoGuard(Arc<SingleRootIoGate>);

impl FinalInfoGuard {
    pub(crate) fn waiting(&self) -> bool {
        self.0.waiters.load(std::sync::atomic::Ordering::Acquire) > 0
    }
}

impl Drop for FinalInfoGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// The default peer remains the original empty root. EncodedData is one
/// caller-authored canonical segment; this peer never encodes domain values or
/// derives a row count from an artifact, query, Task status or payload length.
enum SingleRootResult {
    EndOnly,
    EncodedData {
        data: novarocks_execution_types::root_result::RootResultData,
        output_rows: u64,
    },
}

enum SingleRootTerminal {
    Finished,
    Failed(Box<novarocks_execution_types::TaskFailure>),
}
struct SingleRootFinalInfo {
    operators: Vec<novarocks_execution_types::OperatorStats>,
    truncated: bool,
    requested: bool,
}

struct SingleRootLifecycle {
    exchange_updates:
        std::collections::BTreeMap<TaskIdentity, three_task_recipe::ScriptedExchangeUpdates>,
    other_tasks: std::collections::BTreeMap<TaskIdentity, three_task_recipe::OtherTaskSlot>,
    final_info: std::collections::BTreeMap<TaskIdentity, SingleRootFinalInfo>,
    snapshot: Option<Arc<SingleRootIoGate>>,
    scans: Arc<[novarocks_execution_types::SplitProgress]>,
    root_data_gate: Option<Arc<SingleRootIoGate>>,
    root_end_gate: Option<Arc<SingleRootIoGate>>,
    release_gate: Option<Arc<SingleRootIoGate>>,
    final_info_gate: Option<Arc<SingleRootIoGate>>,
    /// The root finishes, but its Worker never reports the actual stop.
    stop_withheld: bool,
    root: TaskIdentity,
    kind: novarocks_result_types::RootOutputKind,
    result: SingleRootResult,
    terminal: Option<SingleRootTerminal>,
    failing_revision: Option<u64>,
    node_execution: Option<NodeExecutionRef>,
    revision: u64,
    generation: Option<NonZeroU64>,
    running_revision: Option<u64>,
    status_revision: Option<u64>,
    task_revision: Option<u64>,
    root_end_offered: bool,
    root_offered_through: u64,
    root_consumed: u64,
    established: bool,
    created: bool,
    released: bool,
    abort_cause: Option<AbortCause>,
    close_finished_tasks_on_abort: bool,
}

impl SingleRootLifecycle {
    fn bind_node_execution(&mut self, node_execution: NodeExecutionRef) -> Result<(), Status> {
        if self.root.verify_node_execution(node_execution).is_err()
            || self
                .node_execution
                .is_some_and(|original| original != node_execution)
        {
            return Err(Status::failed_precondition(
                "single-root peer node execution mismatch",
            ));
        }
        self.node_execution = Some(node_execution);
        Ok(())
    }

    fn next_revision(&mut self) -> u64 {
        self.revision = self
            .revision
            .checked_add(1)
            .expect("the declared finite peer facts fit");
        self.revision
    }

    fn require_node_execution(&self, node_execution: NodeExecutionRef) -> Result<(), Status> {
        if self.node_execution != Some(node_execution)
            || self.root.verify_node_execution(node_execution).is_err()
        {
            return Err(Status::failed_precondition(
                "single-root peer node execution mismatch",
            ));
        }
        Ok(())
    }

    fn running_status(&self) -> TaskStatus {
        TaskStatus::try_new(
            self.root,
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::default(),
        )
        .expect("the fixed peer started its one installed root")
        .with_split_progress(self.scans.clone())
    }

    fn finished_status(&self) -> TaskStatus {
        TaskStatus::try_new(
            self.root,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .expect("the fixed peer finished its one installed root")
        .with_split_progress(self.scans.clone())
    }

    fn current_status(&self) -> TaskStatus {
        match &self.terminal {
            None => self.running_status(),
            Some(SingleRootTerminal::Finished) => self.finished_status(),
            Some(SingleRootTerminal::Failed(original)) => TaskStatus::try_new(
                self.root,
                TaskStatusVersion::new(4).unwrap(),
                TaskState::Failed,
                Some(novarocks_execution_types::TerminationDetail::Failed(
                    original.as_ref().clone(),
                )),
                TaskOutputFacts::default(),
            )
            .expect("the original fixed Task failure retains its exact phase and fact"),
        }
    }
    fn assign_terminal_revisions(&mut self) {
        if matches!(self.terminal, Some(SingleRootTerminal::Failed(_))) {
            self.failing_revision = Some(self.next_revision());
        }
        self.status_revision = Some(self.next_revision());
        if !self.stop_withheld {
            self.task_revision = Some(self.next_revision());
        }
    }
    fn terminal_frames(&self) -> Vec<proto::TaskStatusStreamEvent> {
        let Some(terminal) = &self.terminal else {
            return Vec::new();
        };
        let mut frames = Vec::new();
        if let SingleRootTerminal::Failed(original) = terminal {
            let failing = TaskStatus::try_new(
                self.root,
                TaskStatusVersion::new(3).unwrap(),
                TaskState::Failing,
                Some(novarocks_execution_types::TerminationDetail::Failed(
                    original.as_ref().clone(),
                )),
                TaskOutputFacts::default(),
            )
            .expect("the same original cause is present on the legal Failing prefix");
            frames.push(self.frame(
                CoveredStatusStreamFact::Status(failing),
                self.failing_revision,
            ));
        }
        frames.push(self.frame(
            CoveredStatusStreamFact::Status(self.current_status()),
            self.status_revision,
        ));
        if self.stop_withheld {
            return frames;
        }
        frames.push(self.frame(
            CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                self.root,
                TaskStopVersion::FIRST,
                novarocks_execution_types::TaskExecutionCounters::default(),
            )),
            self.task_revision,
        ));
        frames
    }
    fn completion_frames(&self) -> Vec<proto::TaskStatusStreamEvent> {
        let mut frames = vec![self.frame(
            CoveredStatusStreamFact::Status(self.running_status()),
            self.running_revision,
        )];
        frames.extend(self.terminal_frames());
        frames
    }

    fn frame(
        &self,
        fact: CoveredStatusStreamFact,
        source_revision: Option<u64>,
    ) -> proto::TaskStatusStreamEvent {
        encode_revision_status_event(&CoveredStatusStreamEvent {
            fact,
            source_revision,
        })
        .expect("fixed single-root peer fact encodes")
    }
}

struct HeartbeatFixture {
    trust: Arc<novarocks_rpc_trust::RpcTrust>,
    descriptor: proto::WorkerProcessDescriptor,
}

/// What the peer does with one Root read instead of answering it.
pub(super) enum RootAnswer {
    Reject(Status),
    /// Accept the call and never answer, like a connection that went silent.
    Stall,
}

#[derive(Default)]
struct PeerState {
    root_answers: VecDeque<RootAnswer>,
    /// The connection each decoded Root read arrived on, in arrival order.
    root_sockets: Vec<std::net::SocketAddr>,
    filter_error: Option<Status>,
    filter_reads: usize,
    original_root_socket: Option<std::net::SocketAddr>,
    single_root: Option<SingleRootLifecycle>,
    node_execution_only: Option<node_execution_recipe::NodeExecutionOnly>,
    applied: Vec<proto::ApplyTaskOperationsRequest>,
    controls: Vec<proto::ApplyTaskControlOperationsRequest>,
    control_requests: usize,
    heartbeat: Option<HeartbeatFixture>,
    heartbeats: Vec<proto::HeartbeatRequest>,
    last_heartbeat: Option<std::time::Instant>,
    last_control: Option<std::time::Instant>,
    apply_answers: VecDeque<ApplyAnswer>,
    subscribed: Vec<proto::SubscribeTaskStatusRequest>,
    subscribe_answers: VecDeque<SubscribeAnswer>,
    held: Vec<tokio::sync::mpsc::Sender<Result<proto::TaskStatusStreamEvent, Status>>>,
}

#[derive(Clone)]
struct TaskWirePeer {
    state: Arc<Mutex<PeerState>>,
    domain: RpcEndpointDomain,
}

impl Default for TaskWirePeer {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(PeerState::default())),
            domain: RpcEndpointDomain::WorkerData,
        }
    }
}

// Decode the actual header before admitting any Task in this RPC.
fn abort_ack(node: NodeExecutionRef) -> proto::task_operation_verdict::Ack {
    proto::task_operation_verdict::Ack::NodeExecution(
        encode_node_execution_ack(
            &NodeExecutionReceipt::new(node, NodeExecutionState::Aborting)
                .with_termination_cause(Some(AbortCause::QueryFailed)),
        )
        .unwrap(),
    )
}

fn matching_receipts(
    request: &proto::ApplyTaskOperationsRequest,
    control: Option<Vec<codec::DecodedOperation>>,
) -> Result<Vec<(OperationOutcome, Option<proto::task_operation_verdict::Ack>)>, Status> {
    let operations = match control {
        Some(operations) => operations,
        None => {
            codec::decode_ordinary_operation_batch(
                request,
                novarocks_rpc_codec::TransportBudget::DEFAULT,
                FieldPath::root("test_peer"),
                std::time::Instant::now(),
            )
            .map_err(|_| Status::invalid_argument("invalid ordinary batch"))?
            .operations
        }
    };
    operations
        .iter()
        .map(|operation| {
            let codec::DecodedOperation::UpdateTask(update) = operation else {
                return Ok((OperationOutcome::Accepted, None));
            };
            let receipt = match update.domain() {
                TaskDomainUpdate::OpenExchangeEdges { edges } => {
                    TaskDomainReceipt::OpenExchangeEdges {
                        opened: edges.clone(),
                    }
                }
                TaskDomainUpdate::CloseExchangeDestination { destinations } => {
                    TaskDomainReceipt::CloseExchangeDestination {
                        destinations: destinations.clone(),
                    }
                }
                TaskDomainUpdate::SplitAssignment(split) => {
                    TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(
                        split.node(),
                        SplitWatermark::empty().apply_offer(split.offer()),
                        false,
                    ))
                }
                _ => return Err(Status::invalid_argument("unexpected update")),
            };
            let ack =
                codec::encode_update_task_ack(&UpdateTaskReceipt::new(update.identity(), receipt))
                    .expect("update receipt");
            Ok((
                OperationOutcome::Accepted,
                Some(proto::task_operation_verdict::Ack::UpdateTask(ack)),
            ))
        })
        .collect()
}

fn accept_header(
    request: &proto::ApplyTaskOperationsRequest,
    bind: impl FnOnce(NodeExecutionRef) -> Result<bool, Status>,
) -> Result<Option<proto::TaskOperationReceipt>, Status> {
    let Some(wire) = &request.creation_header else {
        return Ok(None);
    };
    let header =
        codec::decode_creation_header(wire, FieldPath::root("header"), std::time::Instant::now())
            .map_err(|_| Status::invalid_argument("invalid creation header"))?;
    let node_execution = header.node_execution();
    let replay = bind(node_execution)?;
    Ok(Some(proto::TaskOperationReceipt {
        operation_id: wire.envelope.as_ref().and_then(|e| e.operation_id.clone()),
        result: Some(proto::task_operation_receipt::Result::Verdict(
            proto::TaskOperationVerdict {
                outcome: encode_operation_outcome(if replay {
                    OperationOutcome::Idempotent
                } else {
                    OperationOutcome::Accepted
                }),
                ack: Some(proto::task_operation_verdict::Ack::NodeExecution(
                    encode_node_execution_ack(&NodeExecutionReceipt::new(
                        node_execution,
                        NodeExecutionState::Active,
                    ))
                    .unwrap(),
                )),
                ..Default::default()
            },
        )),
    }))
}

impl TaskWirePeer {
    async fn apply_operations(
        &self,
        request: Request<proto::ApplyTaskOperationsRequest>,
        control: Option<Vec<codec::DecodedOperation>>,
    ) -> Result<Response<proto::ApplyTaskOperationsResponse>, Status> {
        let request = request.into_inner();
        if self
            .state
            .lock()
            .expect("peer state")
            .node_execution_only
            .is_some()
        {
            return self.apply_node_execution_only(request, control);
        }
        let scripted = self.state.lock().expect("peer state").single_root.is_some();
        if scripted {
            return self.apply_single_root(request, control).await;
        }
        let answer = {
            let mut state = self.state.lock().expect("peer state");
            state.applied.push(request.clone());
            state
                .apply_answers
                .pop_front()
                .unwrap_or(ApplyAnswer::Outcomes(vec![
                    OperationOutcome::Accepted;
                    request.operations.len()
                ]))
        };
        let (outcomes, reversed, truncated) = match answer {
            ApplyAnswer::Outcomes(outcomes) => (
                outcomes
                    .into_iter()
                    .map(|outcome| (outcome, None))
                    .collect(),
                false,
                false,
            ),
            ApplyAnswer::Reversed(outcomes) => (
                outcomes
                    .into_iter()
                    .map(|outcome| (outcome, None))
                    .collect(),
                true,
                false,
            ),
            ApplyAnswer::Truncated(outcomes) => (
                outcomes
                    .into_iter()
                    .map(|outcome| (outcome, None))
                    .collect(),
                false,
                true,
            ),
            ApplyAnswer::DamagedDuplicate => {
                let first = &request.operations[0];
                let id = first.envelope.as_ref().unwrap().operation_id.clone();
                return Ok(Response::new(proto::ApplyTaskOperationsResponse {
                    header_receipt: None,
                    receipts: vec![
                        proto::TaskOperationReceipt {
                            operation_id: id.clone(),
                            result: Some(proto::task_operation_receipt::Result::Verdict(
                                proto::TaskOperationVerdict {
                                    outcome: encode_operation_outcome(
                                        OperationOutcome::IdentityMismatch,
                                    ),
                                    ..Default::default()
                                },
                            )),
                        },
                        proto::TaskOperationReceipt {
                            operation_id: id,
                            result: None,
                        },
                    ],
                }));
            }
            ApplyAnswer::WithAck(items) => (items, false, false),
            ApplyAnswer::Matching => (matching_receipts(&request, control)?, false, false),
            ApplyAnswer::MatchingAfter(release) => {
                release.notified().await;
                (matching_receipts(&request, control)?, false, false)
            }
            ApplyAnswer::DelayAbort(node, release) => {
                release.notified().await;
                (
                    vec![(OperationOutcome::Accepted, Some(abort_ack(node)))],
                    false,
                    false,
                )
            }
            ApplyAnswer::IdentityMismatchAfter(release) => {
                release.notified().await;
                (
                    vec![(OperationOutcome::IdentityMismatch, None); request.operations.len()],
                    false,
                    false,
                )
            }
            ApplyAnswer::Reject(code) => {
                return Err(Status::new(code, "task wire test peer rejection"));
            }
            ApplyAnswer::RejectWithMessage(code, message) => {
                return Err(Status::new(code, message));
            }
        };
        let mut receipts = request
            .operations
            .iter()
            .zip(outcomes)
            .map(|(operation, (outcome, ack))| proto::TaskOperationReceipt {
                operation_id: operation
                    .envelope
                    .as_ref()
                    .and_then(|envelope| envelope.operation_id.clone()),
                result: Some(proto::task_operation_receipt::Result::Verdict(
                    proto::TaskOperationVerdict {
                        outcome: encode_operation_outcome(outcome),
                        safe_detail: String::new(),
                        safe_field_path: None,
                        ack,
                    },
                )),
            })
            .collect::<Vec<_>>();
        if reversed {
            receipts.reverse();
        }
        if truncated {
            receipts.pop();
        }
        Ok(Response::new(proto::ApplyTaskOperationsResponse {
            header_receipt: accept_header(&request, |_| Ok(false))?,
            receipts,
        }))
    }

    /// Fixed single-root branch only; the existing generic wire tests keep
    /// their original explicit answer queues. Unknown commands never succeed.
    async fn apply_single_root(
        &self,
        request: proto::ApplyTaskOperationsRequest,
        control: Option<Vec<codec::DecodedOperation>>,
    ) -> Result<Response<proto::ApplyTaskOperationsResponse>, Status> {
        use novarocks_rpc_codec::operation::DecodedOperation as D;
        let decoded = if let Some(control) = control {
            control
        } else {
            request
                .operations
                .iter()
                .map(|operation| {
                    codec::decode_operation(operation, FieldPath::root("single_root_peer")).map_err(
                        |_| Status::invalid_argument("single-root operation did not decode"),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let release_gate = {
            let state = self.state.lock().expect("peer state");
            let script = state
                .single_root
                .as_ref()
                .expect("enabled fixed single-root script");
            script
                .release_gate
                .as_ref()
                .filter(|_| {
                    decoded.iter().any(|operation| {
                        matches!(
                            operation,
                            D::ReleaseNodeExecution(original)
                                if script.require_node_execution(original.node_execution()).is_ok()
                        )
                    })
                })
                .cloned()
        };
        if let Some(gate) = release_gate {
            // Hold this original Release RPC before mutating the peer. Its
            // WorkerData RPC must remain free to deliver the real Root ACK.
            gate.wait().await;
        }
        let mut state = self.state.lock().expect("peer state");
        state.applied.push(request.clone());
        let PeerState {
            single_root, held, ..
        } = &mut *state;
        let script = single_root
            .as_mut()
            .expect("enabled fixed single-root script");
        let header_receipt = accept_header(&request, |p| {
            script.bind_node_execution(p)?;
            if script.released || script.abort_cause.is_some() {
                return Err(Status::failed_precondition("closed node execution"));
            }
            Ok(std::mem::replace(&mut script.established, true))
        })?;
        let mut receipts = Vec::with_capacity(request.operations.len());
        for (wire, operation) in request.operations.iter().zip(decoded) {
            let original_revision = script.revision;
            let mut finish = false;
            let mut release = false;
            let mut outcome = OperationOutcome::Accepted;
            let ack = match operation {
                D::CreateTask(create) => {
                    script.require_node_execution(create.request().node_execution())?;
                    let task = create.request().identity();
                    if !script.declares_task(task)
                        || script.released
                        || script.abort_cause.is_some()
                    {
                        return Err(Status::failed_precondition(
                            "single-root Create is not admitted",
                        ));
                    }
                    if !script.established {
                        outcome = OperationOutcome::NotReady;
                        None
                    } else {
                        script.bind_exchange_descriptor(create.request().descriptor())?;
                        if task != script.root {
                            let (status, frames) = script.create_other_task(task)?;
                            for frame in frames {
                                Self::queue_single_root_frame(held, frame)?;
                            }
                            Some(Self::create_ack(task, status))
                        } else {
                            let status = if script.created {
                                script.current_status()
                            } else {
                                TaskStatus::created(script.root)
                                    .with_installed()
                                    .with_split_progress(script.scans.clone())
                            };
                            finish = !script.created;
                            if finish {
                                // Each actual modeled publication owns its revision.
                                // Running is published even when a later catch-up
                                // retains only the latest Finished snapshot.
                                script.running_revision = Some(script.next_revision());
                                if script.terminal.is_some() {
                                    script.assign_terminal_revisions();
                                }
                            }
                            script.created = true;
                            Some(Self::create_ack(script.root, status))
                        }
                    }
                }
                D::UpdateTask(update) => {
                    let (receipt, applied) = script.update_exchange_domains(&update)?;
                    outcome = if applied {
                        OperationOutcome::Accepted
                    } else {
                        OperationOutcome::Idempotent
                    };
                    Some(proto::task_operation_verdict::Ack::UpdateTask(
                        codec::encode_update_task_ack(&receipt).ok_or_else(|| {
                            Status::internal("the original finite exchange receipt did not encode")
                        })?,
                    ))
                }
                D::ReleaseNodeExecution(original) => {
                    script.require_node_execution(original.node_execution())?;
                    release = !script.released && script.abort_cause.is_none();
                    if !release {
                        outcome = OperationOutcome::NodeExecutionTerminalReceipt;
                    }
                    script.released |= release;
                    let mut receipt = encode_node_execution_ack(&NodeExecutionReceipt::new(
                        original.node_execution(),
                        if outcome == OperationOutcome::Accepted {
                            NodeExecutionState::Releasing
                        } else {
                            NodeExecutionState::TerminalRetained
                        },
                    ))
                    .expect("the original single-root release encodes");
                    receipt.termination_cause =
                        script.abort_cause.map(codec::encode_abort_cause_field);
                    Some(proto::task_operation_verdict::Ack::NodeExecution(receipt))
                }
                D::AbortNodeExecution(abort) => {
                    script.require_node_execution(abort.node_execution())?;
                    if !script.released && script.abort_cause.is_none() {
                        script.abort_cause = Some(abort.cause());
                    } else {
                        outcome = OperationOutcome::NodeExecutionTerminalReceipt;
                    }
                    Some(proto::task_operation_verdict::Ack::NodeExecution(
                        encode_node_execution_ack(
                            &NodeExecutionReceipt::new(
                                abort.node_execution(),
                                if script.released
                                    || (script.close_finished_tasks_on_abort
                                        && script.created
                                        && script.created_tasks().len()
                                            == script.other_tasks.len() + 1
                                        && script
                                            .created_tasks()
                                            .into_iter()
                                            .all(|task| script.static_stopped(task)))
                                {
                                    // This original Abort supplies the fence. The same peer
                                    // already authored actual_stopped for EVERY declared Task.
                                    // No FE local exit or Release is claimed by this receipt.
                                    NodeExecutionState::TerminalRetained
                                } else {
                                    NodeExecutionState::Aborting
                                },
                            )
                            .with_termination_cause(script.abort_cause),
                        )
                        .expect("the original abort cause and closed state encode"),
                    ))
                }
                D::CancelTask(cancel) => {
                    if !script.declares_task(cancel.identity()) {
                        return Err(Status::failed_precondition(
                            "single-root cancel identity mismatch",
                        ));
                    }
                    // Preserve the declared Task's original terminal status
                    // when cancellation observes its completed script.
                    outcome = if (cancel.identity() == script.root
                        && script.created
                        && script.terminal.is_some())
                        || script.other_task_terminal(cancel.identity())
                    {
                        OperationOutcome::Idempotent
                    } else if script.other_task_created(cancel.identity()) {
                        let frames =
                            script.cancel_other_task(cancel.identity(), cancel.reason())?;
                        for frame in frames {
                            Self::queue_single_root_frame(held, frame)?;
                        }
                        OperationOutcome::Accepted
                    } else {
                        OperationOutcome::NotReady
                    };
                    None
                }
                _ => {
                    return Err(Status::failed_precondition(
                        "operation is outside the fixed single-root script",
                    ));
                }
            };
            if finish {
                for frame in script.completion_frames() {
                    Self::queue_single_root_frame(held, frame)?;
                }
            }
            if script.revision > original_revision
                && let Some(generation) = script.generation
            {
                Self::queue_single_root_frame(
                    held,
                    revision_bookmark(generation, script.revision),
                )?;
            }
            // A Worker keeps the stream open while a stop is still owed.
            if release && !script.stop_withheld {
                // Real server EOF after the ordered facts and Bookmark.
                held.clear();
            }
            receipts.push(proto::TaskOperationReceipt {
                operation_id: wire
                    .envelope
                    .as_ref()
                    .and_then(|envelope| envelope.operation_id.clone()),
                result: Some(proto::task_operation_receipt::Result::Verdict(
                    proto::TaskOperationVerdict {
                        outcome: encode_operation_outcome(outcome),
                        safe_detail: String::new(),
                        safe_field_path: None,
                        ack,
                    },
                )),
            });
        }
        Ok(Response::new(proto::ApplyTaskOperationsResponse {
            header_receipt,
            receipts,
        }))
    }

    fn queue_single_root_frame(
        held: &[tokio::sync::mpsc::Sender<Result<proto::TaskStatusStreamEvent, Status>>],
        frame: proto::TaskStatusStreamEvent,
    ) -> Result<(), Status> {
        // A fixed script has at most one open stream and at most eight declared frames.
        // Enqueue under the original PeerState gate so Create cannot overtake
        // its subscription's catch-up snapshot. No extra sender job exists.
        if let Some(sender) = held.last().filter(|sender| !sender.is_closed()) {
            sender
                .try_send(Ok(frame))
                .map_err(|_| Status::resource_exhausted("single-root stream did not drain"))?;
        }
        Ok(())
    }

    fn subscribe_single_root(
        &self,
        request: proto::SubscribeTaskStatusRequest,
    ) -> Result<Response<StatusStream>, Status> {
        let three_tasks = self
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .is_some_and(|script| !script.other_tasks.is_empty());
        if three_tasks {
            return self.subscribe_three_task_root(request);
        }
        let decoded = decode_revision_status_subscription(
            &request,
            FieldPath::root("single_root_subscription"),
        )
        .map_err(|_| Status::invalid_argument("single-root subscription did not decode"))?;
        let (sender, receiver) = tokio::sync::mpsc::channel(16);
        let mut state = self.state.lock().expect("peer state");
        state.subscribed.push(request);
        let PeerState {
            single_root, held, ..
        } = &mut *state;
        let script = single_root
            .as_mut()
            .expect("enabled fixed single-root script");
        script.bind_node_execution(decoded.node_execution)?;
        let resume = decoded.resume_revision;
        if resume > script.revision || held.iter().any(|sender| !sender.is_closed()) {
            return Err(Status::failed_precondition(
                "single-root subscription has a future revision or live predecessor",
            ));
        }
        held.clear();
        script.generation = Some(decoded.generation);
        if script
            .status_revision
            .or(script.running_revision)
            .is_some_and(|revision| revision > resume)
        {
            sender
                .try_send(Ok(script.frame(
                    CoveredStatusStreamFact::Status(script.current_status()),
                    None,
                )))
                .expect("fixed status snapshot fits");
        }
        if script
            .task_revision
            .is_some_and(|revision| revision > resume)
        {
            let task = CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                script.root,
                TaskStopVersion::FIRST,
                novarocks_execution_types::TaskExecutionCounters::default(),
            ));
            sender
                .try_send(Ok(script.frame(task, None)))
                .expect("fixed final counters snapshot fits");
        }
        sender
            .try_send(Ok(script.frame(
                CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                    generation: decoded.generation.get(),
                    initial_cut: script.revision,
                }),
                None,
            )))
            .expect("fixed catch-up cut fits the original channel");
        sender
            .try_send(Ok(revision_bookmark(decoded.generation, script.revision)))
            .expect("fixed Bookmark fits the original channel");
        if !script.released || script.stop_withheld {
            held.push(sender);
        }
        drop(state);
        Ok(Response::new(ReceiverStream::new(receiver)))
    }

    fn create_ack(task: TaskIdentity, status: TaskStatus) -> proto::task_operation_verdict::Ack {
        proto::task_operation_verdict::Ack::CreateTask(codec::encode_create_task_ack(
            &CreateTaskReceipt::new(task, status),
        ))
    }

    fn rejected(rpc: &str) -> Status {
        Status::failed_precondition(format!("task wire test peer rejects {rpc}"))
    }

    fn expect_apply(&self, answer: ApplyAnswer) {
        self.state
            .lock()
            .expect("peer state")
            .apply_answers
            .push_back(answer);
    }

    fn expect_subscribe(&self, answer: SubscribeAnswer) {
        self.state
            .lock()
            .expect("peer state")
            .subscribe_answers
            .push_back(answer);
    }

    fn applied(&self) -> Vec<proto::ApplyTaskOperationsRequest> {
        self.state.lock().expect("peer state").applied.clone()
    }

    fn control_requests(&self) -> usize {
        self.state.lock().expect("peer state").control_requests
    }

    fn subscribed(&self) -> Vec<proto::SubscribeTaskStatusRequest> {
        self.state.lock().expect("peer state").subscribed.clone()
    }

    fn open_held_subscriptions(&self) -> usize {
        self.state
            .lock()
            .expect("peer state")
            .held
            .iter()
            .filter(|sender| !sender.is_closed())
            .count()
    }

    fn close_held_subscriptions(&self) {
        self.state.lock().expect("peer state").held.clear();
    }
}

type StatusStream = ReceiverStream<Result<proto::TaskStatusStreamEvent, Status>>;

#[tonic::async_trait]
impl WorkerService for TaskWirePeer {
    type SubscribeExchangeGrantsStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<proto::ExchangeGrantBatch, tonic::Status>>
                + Send
                + 'static,
        >,
    >;

    async fn deliver_exchange_unit(
        &self,
        _request: tonic::Request<proto::DeliverExchangeUnitRequest>,
    ) -> Result<tonic::Response<proto::DeliverExchangeUnitResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange unit delivery is not installed",
        ))
    }

    async fn register_exchange_demand(
        &self,
        _request: tonic::Request<proto::RegisterExchangeDemandRequest>,
    ) -> Result<tonic::Response<proto::RegisterExchangeDemandResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange demand registration is not installed",
        ))
    }

    async fn subscribe_exchange_grants(
        &self,
        _request: tonic::Request<proto::SubscribeExchangeGrantsRequest>,
    ) -> Result<tonic::Response<Self::SubscribeExchangeGrantsStream>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange grant subscription is not installed",
        ))
    }

    type SubscribeTaskStatusStream = StatusStream;

    async fn apply_task_operations(
        &self,
        request: Request<proto::ApplyTaskOperationsRequest>,
    ) -> Result<Response<proto::ApplyTaskOperationsResponse>, Status> {
        if !RpcMethod::ApplyTaskOperations.is_allowed_at(self.domain) {
            return Err(Self::rejected("wrong endpoint domain"));
        }
        self.apply_operations(request, None).await
    }

    async fn apply_task_control_operations(
        &self,
        request: Request<proto::ApplyTaskControlOperationsRequest>,
    ) -> Result<Response<proto::ApplyTaskOperationsResponse>, Status> {
        if !RpcMethod::ApplyTaskControlOperations.is_allowed_at(self.domain) {
            return Err(Self::rejected("wrong endpoint domain"));
        }
        {
            let mut state = self.state.lock().expect("peer state");
            state.last_control = Some(std::time::Instant::now());
            state.control_requests += 1;
        }
        let request = request.into_inner();
        self.state
            .lock()
            .expect("peer state")
            .controls
            .push(request.clone());
        let decoded = codec::decode_control_operation_batch(
            &request,
            novarocks_rpc_codec::TransportBudget::DEFAULT,
            FieldPath::root("test_peer"),
        )
        .map_err(|_| Status::invalid_argument("invalid control batch"))?;
        let operations = request
            .operations
            .into_iter()
            .map(|operation| {
                let body = match operation.control.expect("control body") {
                    // Withdrawals have no ordinary body. Record the original envelope
                    // for correlation and apply the independently decoded control.
                    proto::task_control_operation::Control::WithdrawExchangeDestinations(_) => {
                        return proto::TaskOperation {
                            envelope: operation.envelope,
                            operation: None,
                        };
                    }
                    proto::task_control_operation::Control::CancelTask(cancel) => {
                        proto::task_operation::Operation::CancelTask(cancel)
                    }
                    proto::task_control_operation::Control::AbortNodeExecution(abort) => {
                        proto::task_operation::Operation::AbortNodeExecution(abort)
                    }
                    proto::task_control_operation::Control::ReleaseNodeExecution(release) => {
                        proto::task_operation::Operation::ReleaseNodeExecution(release)
                    }
                };
                proto::TaskOperation {
                    envelope: operation.envelope,
                    operation: Some(body),
                }
            })
            .collect();
        self.apply_operations(
            Request::new(proto::ApplyTaskOperationsRequest {
                creation_header: None,
                response_max_bytes: request.response_max_bytes,
                operations,
            }),
            Some(decoded),
        )
        .await
    }

    async fn subscribe_task_status(
        &self,
        request: Request<proto::SubscribeTaskStatusRequest>,
    ) -> Result<Response<Self::SubscribeTaskStatusStream>, Status> {
        if !RpcMethod::SubscribeTaskStatus.is_allowed_at(self.domain) {
            return Err(Self::rejected("wrong endpoint domain"));
        }
        if self
            .state
            .lock()
            .expect("peer state")
            .node_execution_only
            .is_some()
        {
            return self.subscribe_node_execution_only(request.into_inner());
        }
        let (scripted, first_response) = {
            let state = self.state.lock().expect("peer state");
            let script = state.single_root.as_ref();
            (
                script.is_some(),
                script.and_then(|script| script.snapshot.clone()),
            )
        };
        if let Some(gate) = first_response {
            // Actual request arrival is observable, but response headers and
            // the original catch-up stream are held until explicit release.
            gate.wait().await;
        }
        if scripted {
            return self.subscribe_single_root(request.into_inner());
        }
        let answer = {
            let mut state = self.state.lock().expect("peer state");
            state.subscribed.push(request.into_inner());
            state
                .subscribe_answers
                .pop_front()
                .unwrap_or(SubscribeAnswer::EventsThenHold(Vec::new()))
        };
        let (events, hold) = match answer {
            SubscribeAnswer::StallOpening => return std::future::pending().await,
            SubscribeAnswer::EventsThenClose(events) => (events, false),
            SubscribeAnswer::EventsThenHold(events) => (events, true),
            SubscribeAnswer::Reject(code) => {
                return Err(Status::new(code, "task wire test peer rejection"));
            }
            SubscribeAnswer::ForeignProcess(actual) => {
                return Err(novarocks_rpc_transport::process_refusal::process_refusal(
                    actual,
                ));
            }
        };
        let (sender, receiver) = tokio::sync::mpsc::channel(16);
        for event in events {
            sender.send(Ok(event)).await.expect("test stream capacity");
        }
        if hold {
            // Retaining the sender keeps the stream open, which is how a
            // healthy subscription looks between events.
            self.state.lock().expect("peer state").held.push(sender);
        }
        Ok(Response::new(ReceiverStream::new(receiver)))
    }

    async fn fetch_task_dynamic_filters(
        &self,
        _request: Request<proto::FetchTaskDynamicFiltersRequest>,
    ) -> Result<Response<proto::FetchTaskDynamicFiltersResponse>, Status> {
        let mut state = self.state.lock().unwrap();
        state.filter_reads += 1;
        Err(state
            .filter_error
            .take()
            .unwrap_or_else(|| Self::rejected("FetchTaskDynamicFilters")))
    }

    async fn get_final_node_execution_info(
        &self,
        request: Request<proto::GetFinalNodeExecutionInfoRequest>,
    ) -> Result<Response<proto::GetFinalNodeExecutionInfoResponse>, Status> {
        let read = codec::decode_final_node_execution_read(
            request.get_ref(),
            FieldPath::root("get_final_node_execution_info"),
        )
        .map_err(|_| Status::invalid_argument("invalid original diagnostic read"))?;
        let state = self.state.lock().expect("peer state");
        let closed = state.single_root.as_ref().is_some_and(|s| {
            s.node_execution == Some(read.node_execution) && (s.released || s.abort_cause.is_some())
        }) || state
            .node_execution_only
            .as_ref()
            .is_some_and(|s| s.released(read.node_execution));
        if !closed {
            return Err(Status::failed_precondition("node execution has not closed"));
        }
        use novarocks_rpc_codec::lifecycle::terminal::{
            QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1,
            QueryTerminalProfileContributionTelemetry,
        };
        let empty = QueryTerminalProfileContributionTelemetry::parse(
            proto::QueryTerminalProfileContributionTelemetry {
                telemetry: Some(
                    proto::query_terminal_profile_contribution_telemetry::Telemetry::Available(
                        proto::QueryTerminalProfileContributionV1 {
                            version: QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1,
                            ..Default::default()
                        },
                    ),
                ),
            },
        )
        .unwrap();
        Ok(Response::new(codec::encode_final_node_execution_info(
            read.node_execution,
            Ok(&empty),
        )))
    }

    async fn get_final_task_info(
        &self,
        request: Request<proto::GetFinalTaskInfoRequest>,
    ) -> Result<Response<proto::GetFinalTaskInfoResponse>, Status> {
        let gate = {
            let state = self.state.lock().expect("peer state");
            state
                .single_root
                .as_ref()
                .and_then(|script| script.final_info_gate.clone())
        };
        if let Some(gate) = gate {
            gate.wait().await;
        }
        let mut state = self.state.lock().expect("peer state");
        if let Some(original) = state.node_execution_only.as_mut() {
            return original.final_info(request.into_inner());
        }
        let Some(script) = state
            .single_root
            .as_mut()
            .filter(|s| !s.final_info.is_empty())
        else {
            // Existing peers remain explicitly unsupported unless the caller
            // supplied bounded original diagnostic payloads before Create.
            return Err(Self::rejected("GetFinalTaskInfo"));
        };
        let request = novarocks_rpc_codec::operation::decode_get_final_task_info(
            &request.into_inner(),
            novarocks_execution_types::testkit::task_operation_id(),
            FieldPath::root("get_final_task_info"),
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let task = request.identity();
        // This is the SAME status already authored by this peer's original
        // Create/covered subscription. Root End never manufactures Finished.
        script.static_status(task).ok_or_else(|| {
            Status::failed_precondition("final info requires the original created Task")
        })?;
        let key = novarocks_execution_types::FinalTaskInfoKey::new(
            task,
            novarocks_execution_types::TaskStopVersion::FIRST,
        );
        if request.key() != key {
            return Err(Status::failed_precondition(
                "the original actual-stop address is required",
            ));
        }
        let original = script.final_info.get_mut(&task).ok_or_else(|| {
            Status::failed_precondition("final info payload is not declared for this Task")
        })?;
        if original.requested {
            return Err(Status::failed_precondition(
                "the original final-info read was already consumed",
            ));
        }
        let info = novarocks_execution_types::FinalTaskInfo::try_new(
            key,
            original.operators.clone(),
            original.truncated,
        )
        .map_err(|error| Status::failed_precondition(error.to_string()))?;
        original.requested = true;
        Ok(Response::new(proto::GetFinalTaskInfoResponse {
            result: Some(proto::get_final_task_info_response::Result::Info(
                novarocks_rpc_codec::status::encode_final_task_info(&info),
            )),
        }))
    }

    async fn fetch_root_result(
        &self,
        request: Request<proto::FetchRootResultRequest>,
    ) -> Result<Response<proto::FetchRootResultResponse>, Status> {
        use novarocks_execution_types::root_result::{
            RootReadDeferral, RootReadDeferred, RootReadOutcome, RootReadResponse, RootResultEnd,
            RootResultReply,
        };
        // Unconfigured generic peers retain their original method rejection,
        // including malformed requests. Only the explicit script parses V1.
        let scripted = { self.state.lock().expect("peer state").single_root.is_some() };
        if !scripted {
            return Err(Self::rejected("FetchRootResult"));
        }
        if !RpcMethod::FetchRootResult.is_allowed_at(self.domain) {
            return Err(Self::rejected("wrong root endpoint domain"));
        }
        let original_root_socket = request.remote_addr();
        let wire = request.into_inner();
        if prost::Message::encoded_len(&wire)
            > novarocks_result_types::RootProfileV1::ENVELOPE_BYTES
        {
            return Err(Status::resource_exhausted(
                "fixed root request exceeds its V1 envelope",
            ));
        }
        let read = novarocks_rpc_codec::root_result::transport::decode_read(
            &wire,
            FieldPath::root("single_root_read"),
        )
        .map_err(|_| Status::invalid_argument("single-root read did not decode"))?;
        let answer = {
            let mut state = self.state.lock().expect("peer state");
            state.root_sockets.extend(original_root_socket);
            state.root_answers.pop_front()
        };
        match answer {
            Some(RootAnswer::Reject(status)) => return Err(status),
            Some(RootAnswer::Stall) => return std::future::pending().await,
            None => {}
        }
        let result_gate = {
            let state = self.state.lock().expect("peer state");
            let script = state
                .single_root
                .as_ref()
                .ok_or_else(|| Self::rejected("root is not installed"))?;
            if read.root_task() != script.root
                || read.kind() != script.kind
                || read.profile() != novarocks_result_types::RootProfileId::V1
            {
                return Err(Status::failed_precondition(
                    "root read differs from its explicit fixture declaration",
                ));
            }
            if read.consumed() > script.root_offered_through {
                return Err(Status::invalid_argument(
                    "root ACK exceeds the actual offered sequence",
                ));
            }
            match read.wanted().map(|value| value.get()) {
                Some(1) if script.created && !script.released && script.root_consumed < 1 => {
                    script.root_data_gate.clone()
                }
                Some(2) if script.created && !script.released && script.root_consumed < 2 => {
                    script.root_end_gate.clone()
                }
                _ => None,
            }
        };
        if let Some(gate) = result_gate {
            {
                let mut state = self.state.lock().expect("peer state");
                if state.original_root_socket.is_none() {
                    state.original_root_socket = original_root_socket;
                }
            }
            // Hold this SAME real RPC future, outside the peer state lock.
            // No DATA/End/ACK fact is offered by releasing the test gate.
            gate.wait().await;
        }
        let response = {
            let mut state = self.state.lock().expect("peer state");
            let script = state
                .single_root
                .as_mut()
                .ok_or_else(|| Self::rejected("root is not installed"))?;
            if read.root_task() != script.root
                || read.kind() != script.kind
                || read.profile() != novarocks_result_types::RootProfileId::V1
            {
                return Err(Status::failed_precondition(
                    "root read differs from its explicit fixture declaration",
                ));
            }
            if !script.created {
                RootReadResponse::Deferred(RootReadDeferred::for_request(
                    &read,
                    RootReadDeferral::Preparing,
                ))
            } else {
                if read.consumed() > script.root_offered_through {
                    return Err(Status::invalid_argument(
                        "root ACK exceeds the actual offered sequence",
                    ));
                }
                if !script.released {
                    script.root_consumed = script.root_consumed.max(read.consumed());
                    if let Some(gate) = &script.release_gate
                        && script.root_end_offered
                        && read.wanted().is_none()
                        && read.consumed() == script.root_offered_through
                    {
                        gate.release();
                    }
                }
                let outcome = if script.released {
                    RootReadOutcome::AwaitTerminalControl
                } else if read.wanted().is_none() {
                    RootReadOutcome::AckOnly
                } else if read.wanted().unwrap().get() <= script.root_consumed {
                    RootReadOutcome::Retired
                } else {
                    let wanted = read.wanted().unwrap().get();
                    match (&script.result, wanted) {
                        (SingleRootResult::EndOnly, 1) => {
                            script.root_offered_through = 1;
                            script.root_end_offered = true;
                            RootReadOutcome::End(RootResultEnd {
                                sequence: std::num::NonZeroU64::MIN,
                                output_rows: 0,
                            })
                        }
                        (SingleRootResult::EncodedData { data, .. }, 1) => {
                            script.root_offered_through = script.root_offered_through.max(1);
                            RootReadOutcome::Data(data.clone())
                        }
                        (SingleRootResult::EncodedData { output_rows, .. }, 2)
                            if script.root_offered_through >= 1 =>
                        {
                            script.root_offered_through = 2;
                            script.root_end_offered = true;
                            RootReadOutcome::End(RootResultEnd {
                                sequence: std::num::NonZeroU64::new(2).unwrap(),
                                output_rows: *output_rows,
                            })
                        }
                        (SingleRootResult::EndOnly, _) => {
                            return Err(Status::invalid_argument(
                                "fixed empty root has no later sequence",
                            ));
                        }
                        (SingleRootResult::EncodedData { .. }, _) => {
                            return Err(Status::invalid_argument(
                                "fixed encoded root read skips or exceeds its declared sequence",
                            ));
                        }
                    }
                };
                RootReadResponse::Reply(RootResultReply {
                    root_task: script.root,
                    profile: read.profile(),
                    kind: script.kind,
                    accepted_consumed: script.root_consumed,
                    outcome,
                })
            }
        };
        let encoded = novarocks_rpc_codec::root_result::transport::encode_response(&response)
            .map_err(|_| Status::internal("the fixed root reply did not encode"))?;
        Ok(Response::new(encoded))
    }

    async fn transmit_runtime_filter_envelope(
        &self,
        _request: Request<filter::RuntimeFilterEnvelope>,
    ) -> Result<Response<filter::RuntimeFilterEnvelopeResponse>, Status> {
        Err(Self::rejected("TransmitRuntimeFilterEnvelope"))
    }

    async fn prune_catalogs(
        &self,
        _request: Request<catalog::PruneCatalogsRequest>,
    ) -> Result<Response<catalog::PruneCatalogsResponse>, Status> {
        Err(Self::rejected("PruneCatalogs"))
    }

    async fn get_memory_info(
        &self,
        _request: tonic::Request<proto::GetMemoryInfoRequest>,
    ) -> Result<tonic::Response<proto::GetMemoryInfoResponse>, tonic::Status> {
        Err(tonic::Status::resource_exhausted(
            "complete memory report too large",
        ))
    }

    async fn get_node_status(
        &self,
        _request: tonic::Request<proto::GetNodeStatusRequest>,
    ) -> Result<tonic::Response<proto::GetNodeStatusResponse>, tonic::Status> {
        Err(tonic::Status::resource_exhausted(
            "complete memory report too large",
        ))
    }

    async fn fetch_catalog_manifest_page(
        &self,
        _request: Request<proto::FetchCatalogManifestPageRequest>,
    ) -> Result<Response<proto::FetchCatalogManifestPageResponse>, Status> {
        Err(Self::rejected("FetchCatalogManifestPage"))
    }

    async fn heartbeat(
        &self,
        request: Request<proto::HeartbeatRequest>,
    ) -> Result<Response<proto::HeartbeatResponse>, Status> {
        if !RpcMethod::Heartbeat.is_allowed_at(self.domain) {
            return Err(Self::rejected("wrong endpoint domain"));
        }
        let descriptor = {
            let mut state = self.state.lock().expect("peer state");
            let heartbeat = state
                .heartbeat
                .as_ref()
                .ok_or_else(|| Self::rejected("missing heartbeat fixture"))?;
            let caller = heartbeat
                .trust
                .verify_metadata(request.metadata())
                .map_err(|_| Status::unauthenticated("caller authentication failed"))?;
            if !matches!(
                caller.process_identity(),
                Some(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(_))
            ) {
                return Err(Status::permission_denied(
                    "heartbeat requires a coordinator",
                ));
            }
            let descriptor = heartbeat.descriptor.clone();
            state.last_heartbeat = Some(std::time::Instant::now());
            state.heartbeats.push(request.into_inner());
            descriptor
        };
        Ok(Response::new(proto::HeartbeatResponse {
            num_cores: 2,
            descriptor: Some(descriptor),
            reported_state: proto::WorkerReportedState::Running as i32,
        }))
    }
}

#[tokio::test]
async fn generic_peer_rejects_root_before_parsing_an_unconfigured_request() {
    let data = TaskWirePeer::default();
    let mut control = data.clone();
    control.domain = RpcEndpointDomain::WorkerControl;
    let data_error = data
        .fetch_root_result(Request::new(proto::FetchRootResultRequest::default()))
        .await
        .unwrap_err();
    let control_error = control
        .fetch_root_result(Request::new(proto::FetchRootResultRequest::default()))
        .await
        .unwrap_err();
    let idle = {
        let state = data.state.lock().expect("peer state");
        state.single_root.is_none()
            && state.applied.is_empty()
            && state.subscribed.is_empty()
            && state.held.is_empty()
    };
    // No server or stream was started; release the original peer objects
    // before checking the saved protocol refusal facts.
    drop((data, control));
    assert!(idle);
    for error in [data_error, control_error] {
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            "task wire test peer rejects FetchRootResult"
        );
    }
}

/// Two independent sockets for one shared process fixture.
pub(crate) struct Loopback {
    root_connections: Option<original_root_connection::OriginalRootConnections>,
    peer: TaskWirePeer,
    endpoint: RuntimeEndpoint,
    pub(crate) control_endpoint: RuntimeEndpoint,
    shutdown: [Option<tokio::sync::oneshot::Sender<()>>; 2],
    served: [tokio::task::JoinHandle<()>; 2],
}

impl Loopback {
    pub(crate) fn expect_covered_opening_blackhole(&self) {
        self.peer.expect_subscribe(SubscribeAnswer::StallOpening);
    }
}
impl Loopback {
    async fn serve(
        peer: TaskWirePeer,
    ) -> (
        RuntimeEndpoint,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the loopback task peer");
        Self::serve_listener(peer, listener).await
    }

    async fn serve_listener(
        peer: TaskWirePeer,
        listener: tokio::net::TcpListener,
    ) -> (
        RuntimeEndpoint,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let address = listener.local_addr().expect("loopback address");
        let incoming = futures::stream::unfold(listener, |listener| async {
            let item = listener.accept().await.map(|(stream, _)| stream);
            Some((item, listener))
        });
        let (shutdown, stop) = tokio::sync::oneshot::channel();
        let served = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(
                    WorkerServiceServer::new(peer)
                        .max_decoding_message_size(128 * 1024 * 1024)
                        .max_encoding_message_size(128 * 1024 * 1024),
                )
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stop.await;
                })
                .await
                .expect("serve the loopback task peer");
        });
        (
            RuntimeEndpoint::new("127.0.0.1", i32::from(address.port()))
                .expect("valid loopback endpoint"),
            shutdown,
            served,
        )
    }

    pub(crate) async fn start() -> Self {
        let peer = TaskWirePeer::default();
        let (endpoint, data_shutdown, data_served) = Self::serve(peer.clone()).await;
        let mut control_peer = peer.clone();
        control_peer.domain = RpcEndpointDomain::WorkerControl;
        let (control_endpoint, control_shutdown, control_served) = Self::serve(control_peer).await;
        assert_ne!(endpoint, control_endpoint);
        Self {
            root_connections: None,
            peer,
            endpoint,
            control_endpoint,
            shutdown: [Some(data_shutdown), Some(control_shutdown)],
            served: [data_served, control_served],
        }
    }

    /// Same first-party codec/service, with physical access to this peer's
    /// accepted WorkerData sockets, where FetchRootResult actually runs.
    /// WorkerControl stays separate; default start() stays unchanged.
    pub(crate) async fn start_with_original_root_connection_control() -> Self {
        let peer = TaskWirePeer::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connections = original_root_connection::OriginalRootConnections::default();
        let (endpoint, data_shutdown, data_served) =
            original_root_connection::serve(peer.clone(), listener, connections.clone()).await;
        let mut control_peer = peer.clone();
        control_peer.domain = RpcEndpointDomain::WorkerControl;
        let (control_endpoint, control_shutdown, control_served) = Self::serve(control_peer).await;
        assert_ne!(endpoint, control_endpoint);
        Self {
            root_connections: Some(connections),
            peer,
            endpoint,
            control_endpoint,
            shutdown: [Some(data_shutdown), Some(control_shutdown)],
            served: [data_served, control_served],
        }
    }

    /// Configure once, after the original manifest supplies its exact root.
    pub(crate) fn enable_single_root_lifecycle(
        &self,
        root: TaskIdentity,
        kind: novarocks_result_types::RootOutputKind,
    ) {
        self.enable_single_root_result(root, kind, SingleRootResult::EndOnly);
    }

    /// Configure one original canonical DATA segment followed by End. The
    /// caller supplies its frozen kind and exact Root output_rows; this peer
    /// neither constructs a domain artifact nor interprets those bytes.
    /// Invalid/oversized DATA refuses before mutating the original peer.
    pub(crate) fn enable_single_root_encoded_result(
        &self,
        root: TaskIdentity,
        kind: novarocks_result_types::RootOutputKind,
        canonical_body: bytes::Bytes,
        output_rows: u64,
    ) -> Result<(), novarocks_execution_types::root_result::RootResultError> {
        let data = novarocks_execution_types::root_result::RootResultData::try_new(
            kind,
            std::num::NonZeroU64::MIN,
            canonical_body,
            None,
        )?;
        self.enable_single_root_result(
            root,
            kind,
            SingleRootResult::EncodedData { data, output_rows },
        );
        Ok(())
    }

    fn enable_single_root_result(
        &self,
        root: TaskIdentity,
        kind: novarocks_result_types::RootOutputKind,
        result: SingleRootResult,
    ) {
        let mut state = self.peer.state.lock().expect("peer state");
        assert!(
            state.single_root.is_none()
                && state.node_execution_only.is_none()
                && state.applied.is_empty()
                && state.subscribed.is_empty()
                && state.apply_answers.is_empty()
                && state.subscribe_answers.is_empty()
                && state.held.is_empty(),
            "configure the fixed peer before the original runtime starts"
        );
        state.single_root = Some(SingleRootLifecycle {
            exchange_updates: std::collections::BTreeMap::new(),
            other_tasks: std::collections::BTreeMap::new(),
            final_info: std::collections::BTreeMap::new(),
            root_data_gate: None,
            root_end_gate: None,
            release_gate: None,
            final_info_gate: None,
            stop_withheld: false,
            snapshot: None,
            scans: Arc::default(),
            root,
            kind,
            result,
            terminal: Some(SingleRootTerminal::Finished),
            failing_revision: None,
            node_execution: None,
            revision: 0,
            generation: None,
            running_revision: None,
            status_revision: None,
            task_revision: None,
            root_end_offered: false,
            root_offered_through: 0,
            root_consumed: 0,
            established: false,
            created: false,
            released: false,
            abort_cause: None,
            close_finished_tasks_on_abort: false,
        });
    }

    /// Supply only the bounded diagnostic payload. The terminal status comes
    /// from this SAME peer's actual original Task lifecycle when the RPC runs.
    /// Configuration refuses before moving a payload for a foreign/started Task.
    pub(crate) fn enable_original_final_task_info(
        &self,
        task: TaskIdentity,
        operators: Vec<novarocks_execution_types::OperatorStats>,
        truncated: bool,
    ) -> Result<(), Status> {
        if operators.len() > novarocks_execution_types::status::FINAL_TASK_INFO_MAX_OPERATORS {
            return Err(Status::resource_exhausted(
                "original final-info payload exceeds its bound",
            ));
        }
        let mut state = self.peer.state.lock().expect("peer state");
        if let Some(original) = state.node_execution_only.as_mut() {
            return original.declare_final_info(task, operators, truncated);
        }
        let script = state.single_root.as_mut().ok_or_else(|| {
            Status::failed_precondition("declare the original root before its diagnostic payload")
        })?;
        if !script.declares_task(task)
            || script.static_status(task).is_some()
            || script.final_info.contains_key(&task)
        {
            return Err(Status::failed_precondition(
                "original final-info payload is foreign or already fixed",
            ));
        }
        script.final_info.insert(
            task,
            SingleRootFinalInfo {
                operators,
                truncated,
                requested: false,
            },
        );
        Ok(())
    }

    /// Actual successful codec/RPC reads, without exposing any Source or owner.
    pub(crate) fn original_final_task_info_reads(&self) -> Vec<TaskIdentity> {
        let state = self.peer.state.lock().expect("peer state");
        if let Some(original) = state.node_execution_only.as_ref() {
            return original.final_info_reads();
        }
        state.single_root.as_ref().map_or_else(Vec::new, |script| {
            script
                .final_info
                .iter()
                .filter_map(|(task, info)| info.requested.then_some(*task))
                .collect()
        })
    }

    /// Positive Worker Abort closure only at the actual RPC, after every
    /// original roster member has its positive actual_stopped fact. Freezing
    /// this option emits no receipt, Release, process fact or FE local exit.
    pub(crate) fn close_original_stopped_roster_on_abort(&self) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("declare original Root first"))?;
        if script.created || script.close_finished_tasks_on_abort {
            return Err(Status::failed_precondition(
                "original Abort closure mode freezes before Create",
            ));
        }
        script.close_finished_tasks_on_abort = true;
        Ok(())
    }

    /// Hold the original Release until the peer accepts its final Root ACK.
    /// Dropping the guard unblocks the RPC on test unwind.
    pub(crate) fn hold_single_root_release_for_final_ack(
        &self,
    ) -> Result<SingleRootReleaseGuard, Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("declare original Root first"))?;
        if script.created || script.release_gate.is_some() {
            return Err(Status::failed_precondition(
                "original Release gate freezes once before Create",
            ));
        }
        let gate = Arc::new(SingleRootIoGate::new());
        script.release_gate = Some(gate.clone());
        Ok(SingleRootReleaseGuard(gate))
    }

    /// The query this peer served has exited, so it may serve another one.
    pub(crate) fn forget_single_root(&self) {
        let mut state = self.peer.state.lock().expect("peer state");
        state.single_root = None;
        state.applied.clear();
        state.subscribed.clear();
        state.held.clear();
    }

    /// The root finishes and its node closes, yet its stop never arrives.
    pub(crate) fn withhold_single_root_stop(&self) {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state.single_root.as_mut().expect("root is declared");
        assert!(!script.created);
        script.stop_withheld = true;
    }

    /// Hold every final Task read at the Worker until the guard is dropped.
    pub(crate) fn hold_final_task_info(&self) -> FinalInfoGuard {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state.single_root.as_mut().expect("root is declared");
        let gate = Arc::new(SingleRootIoGate::new());
        assert!(script.final_info_gate.replace(gate.clone()).is_none());
        FinalInfoGuard(gate)
    }

    /// Configure before Create. This withholds only terminal publications,
    /// not any RPC, Root DATA/End, AP turn or subscription's running facts.
    pub(crate) fn defer_single_root_terminal(&self) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("root is not declared"))?;
        if script.created {
            return Err(Status::failed_precondition(
                "defer precedes original Create",
            ));
        }
        script.terminal = None;
        Ok(())
    }
    /// Original typed status frames travel through the same covered RPC stream.
    /// Failure has the legal Running2 -> Failing3 -> Failed4 prefix.
    pub(crate) fn publish_single_root_terminal(
        &self,
        original: Option<novarocks_execution_types::TaskFailure>,
    ) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let PeerState {
            single_root, held, ..
        } = &mut *state;
        let script = single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("root is not declared"))?;
        if !script.created
            || script.terminal.is_some()
            || script.released
            || script.abort_cause.is_some()
        {
            return Err(Status::failed_precondition(
                "original deferred terminal is not live",
            ));
        }
        script.terminal = Some(match original {
            Some(original) => SingleRootTerminal::Failed(Box::new(original)),
            None => SingleRootTerminal::Finished,
        });
        script.assign_terminal_revisions();
        for frame in script.terminal_frames() {
            TaskWirePeer::queue_single_root_frame(held, frame)?;
        }
        if let Some(generation) = script.generation {
            TaskWirePeer::queue_single_root_frame(
                held,
                revision_bookmark(generation, script.revision),
            )?;
        }
        Ok(())
    }

    /// Hold this SAME first Root RPC before offering any DATA or End. Used
    /// for real connection-loss observation, independently of Task terminal.
    pub(crate) fn defer_single_root_first_reply(&self) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state.single_root.as_mut().ok_or_else(|| {
            Status::failed_precondition("declare original Root before its RPC gate")
        })?;
        if script.created || script.root_data_gate.is_some() {
            return Err(Status::failed_precondition(
                "first Root reply gate precedes Create",
            ));
        }
        script.root_data_gate = Some(Arc::new(SingleRootIoGate::new()));
        Ok(())
    }
    pub(crate) fn single_root_first_reply_waiting(&self) -> bool {
        self.peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .and_then(|script| script.root_data_gate.as_ref())
            .is_some_and(|gate| gate.waiting())
    }

    pub(crate) fn initial_snapshot_ready(&self) -> bool {
        let state = self.peer.state.lock().unwrap();
        let script = state.single_root.as_ref().unwrap();
        script.created && script.snapshot.as_ref().unwrap().waiting()
    }

    pub(crate) fn hold_initial_scan_snapshot(
        &self,
        scans: Arc<[novarocks_execution_types::SplitProgress]>,
    ) {
        let mut state = self.peer.state.lock().unwrap();
        let script = state.single_root.as_mut().unwrap();
        assert!(!script.created && script.snapshot.is_none());
        script.scans = scans;
        script.snapshot = Some(Arc::new(SingleRootIoGate::new()));
    }

    pub(crate) fn release_single_root_first_subscription(&self) {
        let gate = {
            self.peer
                .state
                .lock()
                .unwrap()
                .single_root
                .as_ref()
                .unwrap()
                .snapshot
                .clone()
                .unwrap()
        };
        gate.release();
    }

    pub(crate) fn single_root_result_progress(&self) -> (bool, u64) {
        self.peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .map_or((false, 0), |original| {
                (original.root_end_offered, original.root_consumed)
            })
    }

    pub(crate) fn single_root_release_observed(&self) -> bool {
        self.peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .is_some_and(|script| script.released)
    }

    pub(crate) fn single_root_abort_observed(&self) -> bool {
        self.peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .is_some_and(|script| script.abort_cause.is_some())
    }

    pub(crate) fn descriptor(&self, process: WorkerProcessId) -> WorkerProcessDescriptor {
        test_descriptor(
            process,
            self.endpoint.clone(),
            self.control_endpoint.clone(),
        )
    }

    pub(crate) fn subscription_requests(&self) -> Vec<proto::SubscribeTaskStatusRequest> {
        self.peer.subscribed()
    }

    pub(crate) fn close_held_subscriptions(&self) {
        self.peer.close_held_subscriptions();
    }

    /// First-party test-peer scripting only: these are the same original
    /// covered response channel and captured physical request inventory.
    pub(crate) fn expect_covered_frames_then_hold(
        &self,
        frames: Vec<proto::TaskStatusStreamEvent>,
    ) {
        self.peer
            .expect_subscribe(SubscribeAnswer::EventsThenHold(frames));
    }
    pub(crate) fn expect_covered_rejection(&self, code: tonic::Code) {
        self.peer.expect_subscribe(SubscribeAnswer::Reject(code));
    }

    pub(super) fn expect_root_answer(&self, answer: RootAnswer) {
        let mut state = self.peer.state.lock().expect("peer state");
        state.root_answers.push_back(answer);
    }

    pub(super) fn root_sockets(&self) -> Vec<std::net::SocketAddr> {
        let state = self.peer.state.lock().expect("peer state");
        state.root_sockets.clone()
    }

    pub(crate) fn expect_covered_foreign_process(&self, actual: WorkerProcessId) {
        self.peer
            .expect_subscribe(SubscribeAnswer::ForeignProcess(actual));
    }

    pub(crate) fn expect_covered_frames_then_close(
        &self,
        frames: Vec<proto::TaskStatusStreamEvent>,
    ) {
        self.peer
            .expect_subscribe(SubscribeAnswer::EventsThenClose(frames));
    }

    pub(crate) fn open_covered_subscriptions(&self) -> usize {
        self.peer.open_held_subscriptions()
    }
    pub(crate) fn expect_control_probes(
        &self,
        runtime: &CoordinatorDataRuntime,
        target: NodeExecutionRef,
    ) -> WorkerProcessDescriptor {
        let descriptor = WorkerProcessDescriptor::try_new(
            target.worker_process_id(),
            self.endpoint.clone(),
            self.control_endpoint.clone(),
            runtime.rpc_trust().deployment_id().as_str(),
            "task-wire-test",
            novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
            Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
        )
        .unwrap();
        install_heartbeat_fixture(
            runtime,
            self,
            novarocks_rpc_codec::membership::WorkerProcessDescriptor::from_contract(
                descriptor.clone(),
            )
            .as_proto()
            .clone(),
        );
        self.accept_abort(target);
        descriptor
    }

    pub(crate) fn control_arrivals(&self) -> (std::time::Instant, std::time::Instant) {
        let state = self.peer.state.lock().unwrap();
        assert_eq!(state.heartbeats.len(), 1);
        assert_eq!(state.control_requests, 1);
        (state.last_heartbeat.unwrap(), state.last_control.unwrap())
    }

    pub(crate) fn reject_filter_read(&self, status: Status) {
        self.peer.state.lock().unwrap().filter_error = Some(status);
    }
    pub(crate) fn filter_read_count(&self) -> usize {
        self.peer.state.lock().unwrap().filter_reads
    }
    pub(crate) fn applied_requests(&self) -> Vec<proto::ApplyTaskOperationsRequest> {
        self.peer.applied()
    }
    pub(in crate::rpc) async fn probe_ordinary_submission(
        &self,
        runtime: &CoordinatorDataRuntime,
        backend: WorkerProcessId,
    ) {
        let client = Client::for_backend(self.descriptor(backend), runtime.calls.clone());
        let _original = runtime.apply_send_port().enter().unwrap();
        let method = RpcMethod::ApplyTaskOperations;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let call = client.ready_apply(method, deadline).await.unwrap();
        let submitted = std::sync::atomic::AtomicBool::new(false);
        let intent = update_intent(1, backend, 1);
        let sent = SentOperation::from(&intent);
        let batch = encode_apply_batch(&[intent], runtime.transport_budget()).unwrap();
        self.peer.expect_apply(ApplyAnswer::Outcomes(vec![
            OperationOutcome::ResourceExhausted,
        ]));
        let response = call.submit(batch.request, 1, deadline, || {
            submitted.store(true, std::sync::atomic::Ordering::SeqCst)
        });
        assert!(!submitted.load(std::sync::atomic::Ordering::SeqCst));
        let response = tokio::time::timeout_at(deadline, response)
            .await
            .unwrap()
            .unwrap();
        assert!(submitted.load(std::sync::atomic::Ordering::SeqCst));
        let items = response
            .project(&[sent])
            .into_iter()
            .map(project_receipt)
            .collect::<Vec<_>>();
        assert_eq!(
            items[0].acknowledgement.worker_outcome(),
            Some(OperationOutcome::ResourceExhausted)
        );
        assert!(!items[0].reply_contract_violation);
    }

    pub(crate) fn expect_duplicate_receipts(&self) {
        self.peer.expect_apply(ApplyAnswer::DamagedDuplicate);
    }

    pub(crate) fn expect_matching_receipts(&self) {
        self.peer.expect_apply(ApplyAnswer::Matching);
    }

    /// Record the next request at once and withhold its receipt until released.
    pub(crate) fn expect_matching_receipts_after(&self, release: Arc<tokio::sync::Notify>) {
        self.peer.expect_apply(ApplyAnswer::MatchingAfter(release));
    }

    pub(crate) fn applied_controls(&self) -> Vec<proto::ApplyTaskControlOperationsRequest> {
        self.peer.state.lock().unwrap().controls.clone()
    }

    pub(crate) fn expect_transport_unknown(&self) {
        self.peer
            .expect_apply(ApplyAnswer::Reject(tonic::Code::Unavailable));
    }

    pub(crate) fn control_requests(&self) -> usize {
        self.peer.control_requests()
    }

    pub(in crate::rpc) fn accept_create(&self, task: TaskIdentity) {
        self.peer.expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::Accepted,
            Some(TaskWirePeer::create_ack(task, TaskStatus::created(task))),
        )]));
    }

    pub(in crate::rpc) fn accept_release(&self, node_execution: NodeExecutionRef) {
        self.peer.expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::Accepted,
            Some(proto::task_operation_verdict::Ack::NodeExecution(
                encode_node_execution_ack(&NodeExecutionReceipt::new(
                    node_execution,
                    NodeExecutionState::Releasing,
                ))
                .unwrap(),
            )),
        )]));
    }
    pub(in crate::rpc) fn terminal_release(&self, node_execution: NodeExecutionRef) {
        let ack = encode_node_execution_ack(&NodeExecutionReceipt::new(
            node_execution,
            NodeExecutionState::TerminalRetained,
        ))
        .unwrap();
        self.peer.expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::NodeExecutionTerminalReceipt,
            Some(proto::task_operation_verdict::Ack::NodeExecution(ack)),
        )]));
    }
    pub(crate) fn accept_abort(&self, node: NodeExecutionRef) {
        self.peer.expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::Accepted,
            Some(abort_ack(node)),
        )]));
    }

    pub(crate) fn delay_abort(&self, node: NodeExecutionRef, release: Arc<tokio::sync::Notify>) {
        self.peer
            .expect_apply(ApplyAnswer::DelayAbort(node, release));
    }

    /// Return a prepared ordinary RPC without polling its submission. The test
    /// holds this exact future across the attempt failure and checks the reply.
    pub(crate) async fn pending_header(
        &self,
        runtime: &CoordinatorDataRuntime,
        node: NodeExecutionRef,
    ) -> impl std::future::Future<Output = novarocks_coordination::intent::OperationAcknowledgement>
    + use<> {
        let client = Client::for_backend(
            self.descriptor(node.worker_process_id()),
            runtime.calls.clone(),
        );
        let active = runtime.apply_send_port().enter().unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let call = client
            .ready_apply(RpcMethod::ApplyTaskOperations, deadline)
            .await
            .unwrap();
        let id = novarocks_execution_types::testkit::task_operation_id();
        let intent = OperationIntent::CreationHeader(Arc::new(creation_header(
            node,
            id,
            proto::QueryOptions {
                task_concurrency: Some(4),
                query_memory_limit_per_node_bytes: Some(4096),
                ..Default::default()
            },
        )));
        let sent = SentOperation::from(&intent);
        let batch = encode_apply_batch(&[intent], runtime.transport_budget()).unwrap();
        async move {
            let mut submitted = false;
            let response = call
                .submit(batch.request, 1, deadline, || submitted = true)
                .await
                .unwrap();
            assert!(submitted);
            drop(active);
            let mut items = response.project(&[sent]).into_iter().map(project_receipt);
            let item = items.next().unwrap();
            assert!(items.next().is_none() && !item.reply_contract_violation);
            let ack = item.acknowledgement;
            assert_eq!(ack.operation_id(), id);
            assert_eq!(ack.worker_outcome(), Some(OperationOutcome::Accepted));
            assert!(
                matches!(ack.payload(), AckPayload::NodeExecution(r) if r.node_execution() == node)
            );
            ack
        }
    }

    pub(in crate::rpc) fn fail_abort_owner(&self) {
        self.peer
            .expect_apply(ApplyAnswer::Outcomes(vec![OperationOutcome::OwnerFailed]));
    }

    pub(in crate::rpc) fn reject_identity_mismatch_after(&self, release: Arc<tokio::sync::Notify>) {
        self.peer
            .expect_apply(ApplyAnswer::IdentityMismatchAfter(release));
    }

    /// Shut down the accepted TCP socket of the SAME held Root RPC and refuse
    /// every later dial of that endpoint, so that the outage lasts. Actual
    /// Tonic ConnectedInfo identifies the socket. Control connections and this
    /// original server remain live; settle() consumes its SAME final Join.
    pub(crate) fn disconnect_original_root_connection(&self) {
        let remote = self
            .peer
            .state
            .lock()
            .expect("peer state")
            .original_root_socket
            .expect("the original held Root RPC recorded its actual connection");
        let live = self
            .root_connections
            .as_ref()
            .expect("controlled original Root peer")
            .accepted
            .lock()
            .unwrap()
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .filter(|connection| connection.remote == remote)
            .collect::<Vec<_>>();
        assert_eq!(live.len(), 1, "one SAME actual accepted Root socket");
        self.root_connections
            .as_ref()
            .expect("controlled original Root peer")
            .refuse_dials
            .notify_one();
        assert!(
            live[0]
                .shutdown_original()
                .expect("shut down that actual original socket once")
        );
        // No typed failure/Ready/exit is emitted. RPC independently observes IO.
    }

    pub(crate) async fn settle(&mut self) -> bool {
        for shutdown in &mut self.shutdown {
            if let Some(shutdown) = shutdown.take() {
                let _ = shutdown.send(());
            }
        }
        let mut joined = true;
        for original in &mut self.served {
            original.abort();
            let result = original.await;
            joined &= result.is_ok() || result.is_err_and(|error| error.is_cancelled());
        }
        joined
    }
}

fn test_descriptor(
    process: WorkerProcessId,
    data: RuntimeEndpoint,
    control: RuntimeEndpoint,
) -> WorkerProcessDescriptor {
    WorkerProcessDescriptor::try_new(
        process,
        data,
        control,
        "task-wire-test",
        "task-wire-test",
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
    )
    .expect("independent fixture endpoints")
}

impl Drop for Loopback {
    fn drop(&mut self) {
        for shutdown in &mut self.shutdown {
            if let Some(shutdown) = shutdown.take() {
                let _ = shutdown.send(());
            }
        }
        for served in &self.served {
            served.abort();
        }
    }
}

mod fixtures;
use fixtures::*;
use novarocks_coordinator_rpc::transport::ChannelAcquisitionError;
mod governed_wire;
mod message_limits;
mod root_frontier;
fn decode_ack(
    kind: OperationKind,
    address: AckAddress,
    receipt: &proto::TaskOperationReceipt,
) -> Result<AckPayload, String> {
    project_ack_payload(kind, address, receipt).map(|projection| projection.payload)
}
fn timed_intents(intents: &[OperationIntent], short: usize) -> Vec<EncodedMethodBatch> {
    intents
        .iter()
        .enumerate()
        .map(|(index, intent)| {
            let wait =
                novarocks_execution_types::MaxWait::new(Duration::from_millis(if index == short {
                    100
                } else {
                    300_000
                }))
                .unwrap();
            let timed = match intent {
                OperationIntent::CancelTask(c) => {
                    OperationIntent::CancelTask(c.with_max_wait(wait))
                }
                OperationIntent::UpdateTask(u) => {
                    OperationIntent::UpdateTask(Arc::new((**u).clone().with_max_wait(wait)))
                }
                _ => unreachable!(),
            };
            encode_apply_batch(&[timed], TransportBudget::DEFAULT).unwrap()
        })
        .collect()
}
#[tokio::test(flavor = "multi_thread")]
async fn one_control_batch_preserves_all_three_original_receipts() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let intents = (1..=3)
        .map(|id| cancel_intent(id, backend))
        .collect::<Vec<_>>();
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Outcomes(vec![
        OperationOutcome::ResourceExhausted; 3
    ]));
    let received = submit_batch(&fixture, released_batch(backend, intents)).await;
    for ack in &received {
        assert_eq!(
            ack.worker_outcome(),
            Some(OperationOutcome::ResourceExhausted)
        );
        assert!(ack.governance_failure().is_none());
    }
    assert_eq!(fixture.loopback.peer.control_requests(), 1);
    drop(received);
    let WireFixture {
        mut loopback,
        client,
        mut runtime,
        governed,
    } = fixture;
    drop(client);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let apply = runtime.drain_original_apply_until(deadline).await;
    let outgoing = runtime.drain_rpc_outgoing_until(deadline).await;
    let peer_exit = loopback.settle().await;
    drop((runtime, loopback));
    let shutdown = governed.finish();
    if apply.is_err() || outgoing.is_err() || !peer_exit || shutdown.is_err() {
        std::panic::panic_any((apply, outgoing, peer_exit, shutdown));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn canonical_reply_alias_survives_original_send_and_physical_exit() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let intent = cancel_intent(1, backend);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Outcomes(vec![
            OperationOutcome::ResourceExhausted,
        ]));
    let mut acks = submit_batch(&fixture, released_batch(backend, vec![intent])).await;
    let original = acks.pop().unwrap();
    let retained = original.clone();
    assert!(
        original.shares_original_canonical_with(&retained),
        "both values borrow the same original canonical receipt"
    );
    drop(original);
    assert_eq!(fixture.loopback.peer.control_requests(), 1);
    message_limits::close(fixture).await;
    assert_eq!(
        retained.worker_outcome(),
        Some(OperationOutcome::ResourceExhausted)
    );
    drop(retained);
}

#[tokio::test(flavor = "multi_thread")]
async fn frozen_descriptor_routes_ordinary_and_control_runs_to_independent_sockets() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    assert_ne!(fixture.loopback.endpoint, fixture.loopback.control_endpoint);
    let runs = [update_intent(1, backend, 1), cancel_intent(1, backend)]
        .map(|i| encode_apply_batch(&[i], TransportBudget::DEFAULT).unwrap());
    assert_eq!(runs.len(), 2);
    for run in runs {
        send_operations(
            &fixture.client,
            run.request,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("the correct socket accepts its method");
    }
    assert_eq!(fixture.loopback.peer.applied().len(), 2);
    assert_eq!(fixture.loopback.peer.control_requests(), 1);

    // Deliberately bypass the frozen client selector to prove each actual
    // peer rejects the other socket's method, before consuming its grammar.
    let mut data = novarocks_coordinator_rpc::transport::Client::endpoint_for_test(
        fixture.loopback.endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerData,
        backend,
        fixture.runtime.calls.clone(),
    )
    .grpc_with_channel_error_for_test(RpcMethod::ApplyTaskOperations)
    .await
    .unwrap();
    let error = data
        .apply_task_control_operations(proto::ApplyTaskControlOperationsRequest {
            response_max_bytes: 0,
            operations: Vec::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let mut control = novarocks_coordinator_rpc::transport::Client::endpoint_for_test(
        fixture.loopback.control_endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerControl,
        backend,
        fixture.runtime.calls.clone(),
    )
    .grpc_with_channel_error_for_test(RpcMethod::ApplyTaskControlOperations)
    .await
    .unwrap();
    let error = control
        .apply_task_operations(proto::ApplyTaskOperationsRequest {
            creation_header: None,
            response_max_bytes: 0,
            operations: Vec::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(fixture.loopback.peer.applied().len(), 2);
    assert_eq!(fixture.loopback.peer.control_requests(), 1);
    drop((data, control));
    message_limits::close(fixture).await;
}

fn install_heartbeat_fixture(
    runtime: &CoordinatorDataRuntime,
    loopback: &Loopback,
    descriptor: proto::WorkerProcessDescriptor,
) {
    let trust = Arc::clone(runtime.rpc_trust());
    trust
        .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(
            novarocks_cluster_types::testkit::coordinator_process_id(),
        ))
        .unwrap();
    loopback.peer.state.lock().unwrap().heartbeat = Some(HeartbeatFixture { trust, descriptor });
}

#[tokio::test(flavor = "multi_thread")]
async fn heartbeat_and_exact_control_share_one_socket_and_keep_the_whole_descriptor() {
    use novarocks_coordination::HeartbeatOutcome;
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let loopback = Loopback::start().await;
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let descriptor = WorkerProcessDescriptor::try_new(
        backend,
        loopback.endpoint.clone(),
        loopback.control_endpoint.clone(),
        runtime.rpc_trust().deployment_id().as_str(),
        "task-wire-test",
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
    )
    .unwrap();
    install_heartbeat_fixture(
        &runtime,
        &loopback,
        novarocks_rpc_codec::membership::WorkerProcessDescriptor::from_contract(descriptor.clone())
            .as_proto()
            .clone(),
    );
    let generation = novarocks_coordination::topology::HeartbeatChannelGeneration::new();
    let address = loopback.control_endpoint.rpc_endpoint().clone();
    runtime.register_heartbeat_channel(&address, &generation);
    let outcome = novarocks_coordinator_rpc::membership::heartbeat(
        &runtime,
        address,
        generation,
        Duration::from_secs(5),
        descriptor.node_version(),
        false,
    )
    .await;
    let HeartbeatOutcome::Ok {
        descriptor: observed,
        ..
    } = outcome.outcome.expect("no local probe failure")
    else {
        panic!("control heartbeat must complete");
    };
    assert_eq!(observed, descriptor);
    assert_eq!(loopback.peer.state.lock().unwrap().heartbeats.len(), 1);
    let exact = Client::endpoint_for_test(
        loopback.control_endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerControl,
        backend,
        runtime.calls.clone(),
    );
    let (_client, _acquired) = exact
        .grpc_with_channel_identity_for_test(RpcMethod::FetchCatalogManifestPage)
        .await
        .unwrap();
    assert_eq!(
        runtime
            .transport_admission()
            .coordinator_outgoing_snapshot()
            .unwrap()
            .control_connections,
        1,
    );
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut data = Client::endpoint_for_test(
        loopback.endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerData,
        backend,
        runtime.calls.clone(),
    )
    .grpc_with_channel_error_for_test(RpcMethod::ApplyTaskOperations)
    .await
    .unwrap();
    assert_eq!(
        data.heartbeat(proto::HeartbeatRequest {})
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(loopback.peer.state.lock().unwrap().heartbeats.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn heartbeat_transport_keeps_foreign_installation_absence_distinct_from_rejection() {
    use novarocks_cluster_types::NodeVersion;
    use novarocks_coordination::HeartbeatOutcome;
    use novarocks_execution_types::{
        CatalogManagementMode, CatalogManifestCommitment, CatalogManifestRoot,
    };
    use novarocks_rpc_codec::membership::WorkerProcessDescriptor as WireDescriptor;
    use novarocks_rpc_transport::generated::worker_service_client::WorkerServiceClient;

    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut loopback = Loopback::start().await;
    let local_version = NodeVersion::try_new("local-release").unwrap();
    let foreign_version = NodeVersion::try_new("foreign-release").unwrap();
    let process_id = novarocks_cluster_types::testkit::worker_process_id();
    let descriptor = WorkerProcessDescriptor::try_new(
        process_id,
        loopback.endpoint.clone(),
        loopback.control_endpoint.clone(),
        runtime.rpc_trust().deployment_id().as_str(),
        "worker-test-build",
        local_version.clone(),
        Some(novarocks_cluster_types::InstallationNodeId::try_new("Worker-west_4").unwrap()),
    )
    .unwrap()
    .with_catalog_manifest(CatalogManifestCommitment::new(
        CatalogManagementMode::Static,
        CatalogManifestRoot::from_bytes([0x63; 32]),
    ))
    .unwrap();
    let valid = WireDescriptor::from_contract(descriptor.clone())
        .as_proto()
        .clone();
    install_heartbeat_fixture(&runtime, &loopback, valid);

    let address = loopback.control_endpoint.rpc_endpoint().clone();
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut no_auth = WorkerServiceClient::new(channel);
    let error = no_auth
        .heartbeat(proto::HeartbeatRequest {})
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unauthenticated);
    assert!(loopback.peer.state.lock().unwrap().heartbeats.is_empty());

    let generation = novarocks_coordination::topology::HeartbeatChannelGeneration::new();
    runtime.register_heartbeat_channel(&address, &generation);
    let probe = || {
        novarocks_coordinator_rpc::membership::heartbeat(
            &runtime,
            address.clone(),
            generation.clone(),
            Duration::from_secs(5),
            &local_version,
            true,
        )
    };
    let outcome = probe().await;
    assert!(outcome.channel.is_some());
    let HeartbeatOutcome::Ok {
        descriptor: observed,
        ..
    } = outcome.outcome.expect("no local probe failure")
    else {
        panic!("authorized same-version worker must report its complete descriptor");
    };
    assert_eq!(observed, descriptor);
    assert_eq!(observed.node_id().unwrap().as_str(), "Worker-west_4");
    drop(outcome.channel);

    for node_id in [None, Some("invalid node id".into())] {
        loopback
            .peer
            .state
            .lock()
            .unwrap()
            .heartbeat
            .as_mut()
            .unwrap()
            .descriptor
            .node_id = node_id;
        let outcome = probe().await;
        assert!(outcome.channel.is_none());
        let HeartbeatOutcome::Failed { err } = outcome.outcome.expect("no local probe failure")
        else {
            panic!("invalid same-version descriptor must be rejected");
        };
        assert!(err.contains("worker_process_descriptor.node_id"), "{err}");
    }

    {
        let mut state = loopback.peer.state.lock().unwrap();
        let raw = &mut state.heartbeat.as_mut().unwrap().descriptor;
        raw.node_version = Some(foreign_version.as_str().to_owned());
        raw.node_id = None;
    }
    let outcome = probe().await;
    assert!(outcome.channel.is_some());
    let HeartbeatOutcome::Ok {
        descriptor: observed,
        ..
    } = outcome.outcome.expect("no local probe failure")
    else {
        panic!("authorized identifiable foreign worker remains observable");
    };
    assert_eq!(observed.process_id(), process_id);
    assert_eq!(observed.node_version(), &foreign_version);
    assert!(observed.node_id().is_none());
    assert!(observed.catalog_manifest().is_none());
    assert_eq!(loopback.peer.state.lock().unwrap().heartbeats.len(), 4);
    drop(outcome.channel);
    drop(no_auth);
    assert!(loopback.settle().await);
}

#[test]
fn task_cancel_selects_the_control_method() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let batch = released_batch(backend, vec![cancel_intent(1, backend)]);
    assert_eq!(
        novarocks_coordinator_rpc::wire::operation_method(&batch[0]),
        RpcMethod::ApplyTaskControlOperations
    );
}

#[test]
fn mixed_operation_shapes_keep_order_across_method_batches() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let intents = [
        update_intent(1, backend, 1),
        cancel_intent(2, backend),
        cancel_intent(1, backend),
        update_intent(1, backend, 2),
    ];
    let expected_ids = intents
        .iter()
        .map(OperationIntent::operation_id)
        .collect::<Vec<_>>();
    assert!(encode_apply_batch(&intents, TransportBudget::DEFAULT).is_err());
    let batches = intents
        .iter()
        .map(|i| encode_apply_batch(std::slice::from_ref(i), TransportBudget::DEFAULT).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        batches.iter().map(|batch| batch.items).collect::<Vec<_>>(),
        vec![1, 1, 1, 1]
    );
    let actual_ids = batches
        .iter()
        .flat_map(|batch| match &batch.request {
            EncodedMethodRequest::Ordinary(request) => request
                .operations
                .iter()
                .map(|operation| operation.envelope.as_ref().unwrap().operation_id.clone())
                .collect::<Vec<_>>(),
            EncodedMethodRequest::Control(request) => request
                .operations
                .iter()
                .map(|operation| operation.envelope.as_ref().unwrap().operation_id.clone())
                .collect::<Vec<_>>(),
        })
        .collect::<Vec<_>>();
    let expected_wire_ids = expected_ids
        .into_iter()
        .map(|id| {
            Some(proto::TaskOperationId {
                value: id.to_bytes().to_vec(),
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(actual_ids, expected_wire_ids);
    assert!(matches!(
        batches[0].request,
        EncodedMethodRequest::Ordinary(_)
    ));
    assert!(matches!(
        batches[1].request,
        EncodedMethodRequest::Control(_)
    ));
    assert!(matches!(
        batches[2].request,
        EncodedMethodRequest::Control(_)
    ));
    assert!(matches!(
        batches[3].request,
        EncodedMethodRequest::Ordinary(_)
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_control_run_does_not_restart_its_expired_submit_deadline() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let intents = [update_intent(1, backend, 1), cancel_intent(1, backend)];
    let batches = timed_intents(&intents, 1);
    assert_eq!(batches.len(), 2);
    // Model time already consumed by an earlier run without sleeping or
    // depending on scheduler timing. The ordinary item still has time;
    // the later control item had only 100 ms from the same submit origin.
    let submitted_at = tokio::time::Instant::now() - Duration::from_secs(10);
    let client = &fixture.client;
    let mut batches = batches.into_iter();
    let first = batches.next().expect("ordinary run");
    let first_expiry = first.expires_at(submitted_at);
    send_operations(client, first.request, first_expiry)
        .await
        .expect("ordinary run still has time");
    let second = batches.next().expect("control run");
    assert!(matches!(&second.request, EncodedMethodRequest::Control(_)));
    let second_expiry = second.expires_at(submitted_at);
    assert_eq!(
        send_operations(client, second.request, second_expiry).await,
        Err(FixtureFailure::Unsent),
        "expired control run must not reach its RPC"
    );
    assert_eq!(fixture.loopback.peer.control_requests(), 0);
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn adjacent_control_items_with_different_waits_keep_each_submit_deadline() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let intents = [
        update_intent(1, backend, 1),
        cancel_intent(1, backend),
        cancel_intent(2, backend),
    ];
    let batches = timed_intents(&intents, 1);
    assert_eq!(
        batches.iter().map(|batch| batch.items).collect::<Vec<_>>(),
        [1, 1, 1]
    );
    let submitted_at = tokio::time::Instant::now() - Duration::from_secs(10);
    let client = &fixture.client;
    let mut batches = batches.into_iter();
    let first = batches.next().unwrap();
    let deadline = first.expires_at(submitted_at);
    send_operations(client, first.request, deadline)
        .await
        .unwrap();
    let short = batches.next().unwrap();
    let deadline = short.expires_at(submitted_at);
    assert_eq!(
        send_operations(client, short.request, deadline).await,
        Err(FixtureFailure::Unsent)
    );
    assert_eq!(fixture.loopback.peer.control_requests(), 0);
    let long = batches.next().unwrap();
    let deadline = long.expires_at(submitted_at);
    send_operations(client, long.request, deadline)
        .await
        .unwrap();
    assert_eq!(fixture.loopback.peer.control_requests(), 1);
    message_limits::close(fixture).await;
}

#[tokio::test]
async fn submitting_after_original_role_drain_rejects_the_original_batch_without_a_send() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let mut fixture = wire_fixture(Loopback::start().await, backend);
    let port = fixture.runtime.apply_send_port().clone();
    let held = port.enter().unwrap();
    assert!(
        fixture
            .runtime
            .drain_original_apply_until(std::time::Instant::now())
            .await
            .is_err()
    );
    assert!(port.enter().is_err());
    assert!(fixture.loopback.peer.applied().is_empty());
    drop(held);
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partial_batch_failure_is_settled_per_item_in_request_order() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let batch = released_batch(
        backend,
        vec![
            cancel_intent(1, backend),
            cancel_intent(2, backend),
            cancel_intent(3, backend),
        ],
    );
    let expected = batch
        .iter()
        .map(OperationIntent::operation_id)
        .collect::<Vec<_>>();
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Outcomes(vec![
            OperationOutcome::Accepted,
            OperationOutcome::TerminalRejected,
            OperationOutcome::Idempotent,
        ]));

    let acks = submit_batch(&fixture, batch).await;

    assert_eq!(
        acks.iter()
            .map(OperationAcknowledgement::operation_id)
            .collect::<Vec<_>>(),
        expected,
        "receipts are handed back in request order"
    );
    assert_eq!(
        acks.iter()
            .map(OperationAcknowledgement::worker_outcome)
            .collect::<Vec<_>>(),
        vec![
            Some(OperationOutcome::Accepted),
            Some(OperationOutcome::TerminalRejected),
            Some(OperationOutcome::Idempotent),
        ],
        "one item's failure leaves every other item exactly as its own receipt reports"
    );
    assert_eq!(
        fixture.loopback.peer.applied().len(),
        1,
        "one batch, one RPC"
    );
    assert_eq!(fixture.loopback.peer.control_requests(), 1);
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reordered_receipts_are_refused() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let batch = released_batch(
        backend,
        vec![cancel_intent(1, backend), cancel_intent(2, backend)],
    );
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Reversed(vec![
            OperationOutcome::Accepted,
            OperationOutcome::TerminalRejected,
        ]));

    let replies = projected(&fixture, batch).await;
    assert!(replies.iter().all(|p| p.reply_contract_violation));
    assert_eq!(
        replies[0].acknowledgement.worker_outcome(),
        Some(OperationOutcome::Accepted)
    );
    assert_eq!(
        replies[1].acknowledgement.worker_outcome(),
        Some(OperationOutcome::TerminalRejected)
    );
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_receipt_batch_is_refused() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let batch = released_batch(
        backend,
        vec![cancel_intent(1, backend), cancel_intent(2, backend)],
    );
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Truncated(vec![
            OperationOutcome::Accepted,
            OperationOutcome::Accepted,
        ]));

    let replies = projected(&fixture, batch).await;
    assert!(replies.iter().all(|p| p.reply_contract_violation));
    assert_eq!(
        replies[0].acknowledgement.worker_outcome(),
        Some(OperationOutcome::Accepted)
    );
    assert_eq!(
        replies[1].acknowledgement.dispatch_result(),
        OperationDispatchResult::ApplyReplyContractViolation
    );
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn local_reply_preflight_failure_preserves_remote_effect_without_worker_verdict_or_replay() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let batch = released_batch(backend, vec![cancel_intent(1, backend)]);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::Accepted,
            Some(proto::task_operation_verdict::Ack::CreateTask(
                proto::CreateTaskAck {
                    current_status: Some(proto::TaskStatus {
                        split_progress: vec![
                            proto::SplitProgress::default();
                            novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES + 1
                        ],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
        )]));
    let acks = submit_batch(&fixture, batch).await;
    assert_eq!(
        fixture.loopback.peer.applied().len(),
        1,
        "the remote effect was dispatched once before its reply was refused locally"
    );
    assert_eq!(
        acks[0].dispatch_result(),
        OperationDispatchResult::ApplyReplyContractViolation
    );
    assert_eq!(
        acks[0].worker_outcome(),
        None,
        "a local decoder never mints a Worker verdict"
    );
    assert_eq!(*acks[0].payload(), AckPayload::None);
    message_limits::close(fixture).await;
}

struct GoAwayWireProof {
    stream_id: u32,
    last_stream_id: u32,
    reason: u32,
    body: Vec<u8>,
}

// This is a real HTTP/2 wire peer, not a manufactured h2::Error. The
// request is received but never handed to a Task application before the
// real GOAWAY declares last_stream_id=0. The client library owns parsing
// that frame and constructing its original tonic Status/source chain.
async fn receive_then_goaway(
    socket: &mut tokio::net::TcpStream,
    reason: h2::Reason,
) -> anyhow::Result<GoAwayWireProof> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut preface = [0; 24];
    socket.read_exact(&mut preface).await?;
    anyhow::ensure!(
        &preface == b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
        "actual client preface differs"
    );
    socket.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await?;
    let mut stream_id = None;
    let mut body = Vec::new();
    loop {
        let mut header = [0; 9];
        socket.read_exact(&mut header).await?;
        let len =
            (usize::from(header[0]) << 16) | (usize::from(header[1]) << 8) | usize::from(header[2]);
        // Empty peer SETTINGS leave the protocol's default frame size.
        anyhow::ensure!(len <= 16_384, "client exceeded default HTTP/2 frame size");
        let id = u32::from_be_bytes(header[5..9].try_into()?) & 0x7fff_ffff;
        let mut payload = vec![0; len];
        socket.read_exact(&mut payload).await?;
        match header[3] {
            4 => {
                anyhow::ensure!(id == 0, "SETTINGS addressed an application stream");
                if header[4] & 1 == 0 {
                    socket.write_all(&[0, 0, 0, 4, 1, 0, 0, 0, 0]).await?;
                }
            }
            6 => {
                anyhow::ensure!(id == 0 && len == 8, "invalid client PING");
                if header[4] & 1 == 0 {
                    socket.write_all(&[0, 0, 8, 6, 1, 0, 0, 0, 0]).await?;
                    socket.write_all(&payload).await?;
                }
            }
            1 => {
                anyhow::ensure!(id > 0 && id & 1 == 1, "invalid client request stream");
                anyhow::ensure!(
                    stream_id.is_none_or(|original| original == id),
                    "a second request preceded the controlled GOAWAY"
                );
                stream_id = Some(id);
                anyhow::ensure!(
                    header[4] & 1 == 0,
                    "unary request ended without its real message"
                );
            }
            0 => {
                anyhow::ensure!(
                    stream_id == Some(id),
                    "DATA differs from original request stream"
                );
                let bytes = if header[4] & 8 != 0 {
                    let padding = usize::from(
                        *payload
                            .first()
                            .ok_or_else(|| anyhow::anyhow!("missing DATA padding length"))?,
                    );
                    anyhow::ensure!(padding < len, "invalid DATA padding");
                    &payload[1..len - padding]
                } else {
                    payload.as_slice()
                };
                body.extend_from_slice(bytes);
                anyhow::ensure!(
                    body.len()
                        <= novarocks_rpc_codec::operation::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES + 5,
                    "test request exceeded its original codec bound"
                );
                if header[4] & 1 != 0 {
                    break;
                }
            }
            2 | 8 | 9 => {}
            kind => anyhow::bail!("unexpected client frame before GOAWAY: {kind}"),
        }
    }
    anyhow::ensure!(
        body.len() >= 5 && body[0] == 0,
        "missing uncompressed unary message"
    );
    anyhow::ensure!(
        u32::from_be_bytes(body[1..5].try_into()?) as usize == body.len() - 5,
        "unary message length differs"
    );
    let _request = <proto::ApplyTaskOperationsRequest as prost::Message>::decode(&body[5..])?;
    let last_stream_id = 0u32;
    let mut frame = vec![0, 0, 8, 7, 0, 0, 0, 0, 0];
    frame.extend_from_slice(&last_stream_id.to_be_bytes());
    frame.extend_from_slice(&u32::from(reason).to_be_bytes());
    socket.write_all(&frame).await?;
    socket.flush().await?;
    Ok(GoAwayWireProof {
        stream_id: stream_id.ok_or_else(|| anyhow::anyhow!("no original request stream"))?,
        last_stream_id,
        reason: u32::from(reason),
        body,
    })
}

async fn goaway_loopback(
    reason: h2::Reason,
) -> anyhow::Result<(Loopback, tokio::sync::oneshot::Receiver<GoAwayWireProof>)> {
    let peer = TaskWirePeer::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let endpoint =
        RuntimeEndpoint::new("127.0.0.1", i32::from(address.port())).map_err(anyhow::Error::msg)?;
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let (observed, proof) = tokio::sync::oneshot::channel();
    let healthy = peer.clone();
    let served = tokio::spawn(async move {
        let (mut original_socket, _) = listener
            .accept()
            .await
            .expect("accept original RPC connection");
        let original = receive_then_goaway(&mut original_socket, reason)
            .await
            .expect("send real controlled GOAWAY");
        let _ = observed.send(original);
        // A transparent Hyper reconnect, or an allowed exact replay, uses
        // this same endpoint and the existing real Tonic receipt author.
        let incoming = futures::stream::unfold(listener, |listener| async {
            let accepted = listener.accept().await.map(|(socket, _)| socket);
            Some((accepted, listener))
        });
        tonic::transport::Server::builder()
            .add_service(WorkerServiceServer::new(healthy))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = stopped.await;
            })
            .await
            .expect("serve subsequent original RPC connection");
        // Keep the first socket alive until the original owner stops; an
        // injected EOF must not replace the real GOAWAY source evidence.
        drop(original_socket);
    });
    let mut control_peer = peer.clone();
    control_peer.domain = RpcEndpointDomain::WorkerControl;
    let (control_endpoint, control_shutdown, control_served) = Loopback::serve(control_peer).await;
    Ok((
        Loopback {
            root_connections: None,
            peer,
            endpoint,
            control_endpoint,
            shutdown: [Some(shutdown), Some(control_shutdown)],
            served: [served, control_served],
        },
        proof,
    ))
}

async fn real_goaway_conformance_case(reason: h2::Reason) -> anyhow::Result<()> {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    // Dynamic-filter updates select ApplyTaskOperations/Submission. The
    // old cancellation fixture would exercise the separate Control lane.
    let intent = update_intent(1, backend, 1);
    let wire = proto::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 0,
        operations: vec![encode_operation(&intent).map_err(anyhow::Error::msg)?],
    };
    let encoded = prost::Message::encode_to_vec(&wire);
    let mut expected = vec![0];
    expected.extend_from_slice(&u32::try_from(encoded.len())?.to_be_bytes());
    expected.extend_from_slice(&encoded);
    let (loopback, proof) = goaway_loopback(reason).await?;
    let fixture = wire_fixture(loopback, backend);
    let client = &fixture.client;
    let operation = tokio::time::timeout(Duration::from_secs(5), async {
        let method = RpcMethod::ApplyTaskOperations;
        let (mut grpc, acquired) = client.operation_grpc_with_channel_identity_for_test(method).await.map_err(|error| anyhow::anyhow!("{error}"))?;
        let response = fixture_apply_request(&mut grpc, Request::new(wire.clone()), method, wire.operations.len(), client.method_message_limits(method).1).await;
        let proof = proof.await?;
        anyhow::ensure!(proof.stream_id > proof.last_stream_id && proof.last_stream_id == 0, "actual stream did not exceed actual GOAWAY last id");
        anyhow::ensure!(proof.reason == u32::from(reason) && proof.body == expected, "actual frame or original request bytes differ");
        let mut receipt = None;
        let observation = match response {
            Ok(reply) => {
                receipt = Some(reply.into_inner());
                (None, None, None)
            }
            Err(status) => {
                let code = status.code();
                let observed = task_operation_h2_source(&status);
                let classified = classify_apply_status(&status);
                eprintln!("REAL_GOAWAY_CONFORMANCE reason={} stream={} last={} code={:?} h2_source={:?} classified={:?}", proof.reason, proof.stream_id, proof.last_stream_id, code, observed, classified);
                drop(status);
                if reason == h2::Reason::NO_ERROR && classified == OperationDispatchResult::TransportUnknown {
                    client.invalidate_channel_if_current(method, &acquired);
                    let (mut grpc, _) = client.operation_grpc_with_channel_identity_for_test(method).await.map_err(|error| anyhow::anyhow!("{error}"))?;
                    receipt = Some(fixture_apply_request(&mut grpc, Request::new(wire.clone()), method, wire.operations.len(), client.method_message_limits(method).1).await?.into_inner());
                }
                (Some(code), observed, Some(classified))
            }
        };
        if let Some(reply) = receipt {
            let headers = decode_receipt_batch(&reply, &[intent.operation_id()], None, FieldPath::root("real_goaway_receipt"))?.receipts;
            anyhow::ensure!(headers.len() == 1 && headers[0].outcome() == OperationOutcome::Accepted, "original wire receipt did not accept the same operation");
            let applied = fixture.loopback.peer.applied();
            anyhow::ensure!(applied.len() == 1 && applied[0] == wire, "reconnect/replay changed the immutable request");
            eprintln!("REAL_GOAWAY_CONFORMANCE actual_wire_receipt=true transparent_recovery={}", observation.0.is_none());
        }
        Ok::<_, anyhow::Error>(observation)
    }).await;
    message_limits::close(fixture).await;
    let (code, observed, classified) = operation
        .map_err(|_| anyhow::anyhow!("real GOAWAY conformance five-second watchdog"))??;
    match code {
        Some(tonic::Code::Internal) => {
            let observed = observed.ok_or_else(|| {
                anyhow::anyhow!(
                    "actual Internal status did not retain typed H2; no typed classifier proof"
                )
            })?;
            anyhow::ensure!(
                observed.reason == Some(u32::from(reason))
                    && observed.is_remote
                    && observed.is_go_away
                    && !observed.is_reset,
                "actual Internal source differs from controlled remote GOAWAY"
            );
            assert_eq!(
                classified,
                Some(if reason == h2::Reason::NO_ERROR {
                    OperationDispatchResult::TransportUnknown
                } else {
                    OperationDispatchResult::UnclassifiedRejection
                }),
                "classify the real typed transport source, never its message"
            );
        }
        Some(code) => {
            eprintln!(
                "REAL_GOAWAY_CONFORMANCE counterevidence=no_Internal actual_code={code:?} h2_source={observed:?} classified={classified:?}"
            );
            anyhow::ensure!(
                classified == Some(OperationDispatchResult::TransportUnknown),
                "non-Internal outcome must retain its existing classifier contract"
            );
        }
        None => {
            eprintln!(
                "REAL_GOAWAY_CONFORMANCE counterevidence=transparent_success no_Internal_or_typed_failure"
            );
            anyhow::ensure!(
                reason == h2::Reason::NO_ERROR,
                "protocol error transparently recovered without exposing an error"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn real_network_no_error_goaway_observes_actual_status_and_retry_contract()
-> anyhow::Result<()> {
    real_goaway_conformance_case(h2::Reason::NO_ERROR).await
}

#[tokio::test(flavor = "multi_thread")]
async fn real_network_protocol_error_goaway_keeps_typed_internal_rejected() -> anyhow::Result<()> {
    real_goaway_conformance_case(h2::Reason::PROTOCOL_ERROR).await
}

#[tokio::test(flavor = "multi_thread")]
async fn real_network_remote_internal_same_literal_has_no_h2_source_and_is_rejected()
-> anyhow::Result<()> {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::RejectWithMessage(
            tonic::Code::Internal,
            "h2 protocol error: http2 error",
        ));
    let request = proto::ApplyTaskOperationsRequest {
        response_max_bytes: 0,
        creation_header: None,
        operations: vec![
            encode_operation(&update_intent(1, backend, 1)).map_err(anyhow::Error::msg)?,
        ],
    };
    let operation = tokio::time::timeout(Duration::from_secs(5), async {
        let client = &fixture.client;
        let (mut grpc, _) = client
            .grpc_with_channel_identity_for_test(RpcMethod::ApplyTaskOperations)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let result = grpc.apply_task_operations(Request::new(request)).await;
        match result {
            Err(status) => Ok::<_, anyhow::Error>((
                status.code(),
                status.message().to_owned(),
                task_operation_h2_source(&status),
                classify_apply_status(&status),
            )),
            Ok(_) => anyhow::bail!("remote Internal unexpectedly returned a receipt"),
        }
    })
    .await;
    message_limits::close(fixture).await;
    let (code, message, source, classified) =
        operation.map_err(|_| anyhow::anyhow!("remote Internal five-second watchdog"))??;
    assert_eq!(code, tonic::Code::Internal);
    assert_eq!(message, "h2 protocol error: http2 error");
    assert!(
        source.is_none(),
        "remote wire status has no local typed H2 cause"
    );
    assert_eq!(classified, OperationDispatchResult::UnclassifiedRejection);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_transport_outcome_is_retryable_and_resends_the_identical_request() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let intent = cancel_intent(1, backend);
    let batch = released_batch(backend, vec![intent.clone()]);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Reject(tonic::Code::Unavailable));

    let first = submit_batch(&fixture, released_batch(backend, vec![intent])).await;
    assert_eq!(
        first[0].dispatch_result(),
        OperationDispatchResult::TransportUnknown
    );

    // The owner replays the same immutable intent, so the same bytes go
    // back out under the same operation id.
    let second = submit_batch(&fixture, batch).await;
    assert_eq!(second[0].worker_outcome(), Some(OperationOutcome::Accepted));
    assert_eq!(second[0].operation_id(), first[0].operation_id());

    let applied = fixture.loopback.peer.applied();
    assert_eq!(applied.len(), 2);
    assert_eq!(
        applied[0], applied[1],
        "a retry resends the identical request rather than a new one"
    );
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_typed_rejection_is_not_retried() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let batch = released_batch(backend, vec![cancel_intent(1, backend)]);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Reject(tonic::Code::InvalidArgument));

    let acks = submit_batch(&fixture, batch).await;

    assert_eq!(
        acks[0].dispatch_result(),
        OperationDispatchResult::UnclassifiedRejection
    );
    assert_eq!(acks[0].worker_outcome(), None);
    message_limits::close(fixture).await;
}

#[tokio::test]
async fn a_process_mismatch_fails_the_attempt_without_sending() {
    let frozen = novarocks_cluster_types::testkit::worker_process_id();
    let replacement = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, frozen);
    let foreign = cancel_intent(1, replacement);
    assert!(!fixture.client.matches_backend(foreign.worker_process_id()));
    assert!(fixture.loopback.peer.applied().is_empty());
    // The same outcome arriving through an actual validated response
    // retains its Worker branch; local refusal does not widen that branch.
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::Outcomes(vec![
            OperationOutcome::IdentityMismatch,
        ]));
    let remote = submit_batch(
        &fixture,
        released_batch(frozen, vec![cancel_intent(2, frozen)]),
    )
    .await;
    assert_eq!(
        remote[0].worker_outcome(),
        Some(OperationOutcome::IdentityMismatch)
    );
    assert!(remote[0].local_failure().is_none());
    assert_eq!(fixture.loopback.peer.applied().len(), 1);
    message_limits::close(fixture).await;
}

#[test]
fn the_transport_status_classification_is_exact() {
    for code in [
        tonic::Code::Unavailable,
        tonic::Code::DeadlineExceeded,
        tonic::Code::Cancelled,
        tonic::Code::Unknown,
    ] {
        let result = classify_apply_status(&Status::new(code, "unknown outcome"));
        assert_eq!(result, OperationDispatchResult::TransportUnknown);
    }
    assert_eq!(
        classify_apply_status(&Status::new(tonic::Code::ResourceExhausted, "full")),
        OperationDispatchResult::IngressRejected(
            novarocks_coordination_types::IngressRejection::UnclassifiedCapacity
        )
    );
    let mut body = Status::resource_exhausted("ignored detail");
    body.metadata_mut().insert(
        "x-novarocks-ingress-rejection",
        tonic::metadata::MetadataValue::from_static("body_limit"),
    );
    assert_eq!(
        classify_apply_status(&body),
        OperationDispatchResult::IngressRejected(
            novarocks_coordination_types::IngressRejection::BodyLimit
        )
    );
    for code in [
        tonic::Code::InvalidArgument,
        tonic::Code::NotFound,
        tonic::Code::AlreadyExists,
        tonic::Code::PermissionDenied,
        tonic::Code::FailedPrecondition,
        tonic::Code::Aborted,
        tonic::Code::Unimplemented,
        tonic::Code::Internal,
        tonic::Code::DataLoss,
        tonic::Code::Unauthenticated,
    ] {
        let result = classify_apply_status(&Status::new(code, "settled"));
        assert!(
            matches!(result, OperationDispatchResult::UnclassifiedRejection),
            "{code:?} must not be resent"
        );
    }
    assert_eq!(
        classify_apply_status(&Status::out_of_range("actual frame exceeds response limit")),
        OperationDispatchResult::UnclassifiedRejection,
    );
    use novarocks_coordination_types::IngressRejection as Reason;
    use novarocks_rpc_transport::ingress::IngressRejection as Mark;
    for (mark, reason) in [
        (Mark::DataJobsFull, Reason::DataJobsFull),
        (Mark::RequestPreflight, Reason::RequestPreflight),
    ] {
        assert_eq!(
            classify_apply_status(&mark.status("detail")),
            OperationDispatchResult::IngressRejected(reason)
        );
    }
    assert!(matches!(
        ChannelAcquisitionError::fatal("bad material").apply_rejection(),
        Some(OperationDispatchResult::NonWorkerRejected)
    ));
    assert!(
        ChannelAcquisitionError::retryable_network("dial failed")
            .apply_rejection()
            .is_none()
    );
}

#[test]
fn reply_capacity_verdict_is_a_known_unapplied_worker_result() {
    use novarocks_attempt::input::OperationReplyResult;
    use novarocks_coordination_types::AttemptActionId;

    let operation_id = novarocks_execution_types::testkit::task_operation_id();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let sent = SentOperation {
        operation_id,
        kind: OperationKind::CreateTask,
        address: AckAddress::Task(identity(1, backend)),
    };
    let response = proto::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: vec![codec::encode_reply_capacity_refusal(operation_id)],
    };
    let ack = project_apply_response(&[sent], &response)
        .remove(0)
        .acknowledgement;
    assert!(!ack.is_applied());
    assert_eq!(
        ack.worker_outcome(),
        Some(OperationOutcome::ReplyCapacityExceeded)
    );
    let original = ack
        .attempt_observation(
            operation_id,
            AttemptActionId::new(NonZeroU64::MIN),
            false,
            None,
        )
        .unwrap();
    assert!(matches!(
        original.reply.result,
        OperationReplyResult::Worker(ref result)
            if result.outcome() == OperationOutcome::ReplyCapacityExceeded
    ));
}

// -----------------------------------------------------------------------
// The status subscription
// -----------------------------------------------------------------------

fn revision_bookmark(generation: NonZeroU64, revision: u64) -> proto::TaskStatusStreamEvent {
    encode_revision_status_event(&CoveredStatusStreamEvent {
        fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
            generation: generation.get(),
            sequence: revision + 1,
            covered_prefix: revision,
            source_cut: revision,
        }),
        source_revision: None,
    })
    .unwrap()
}

fn covered_validation_request(node_execution: NodeExecutionRef) -> RevisionStatusSubscription {
    RevisionStatusSubscription {
        node_execution,
        generation: NonZeroU64::new(3).unwrap(),
        resume_revision: 0,
    }
}

#[test]
fn covered_identity_violations_retain_their_typed_failure_for_every_carrier() {
    use super::wire::{CoveredEventValidationError, validate_covered_event_node_execution};
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let exact_node_execution = node_execution(backend);
    let exact_task = identity(1, backend);
    let request = covered_validation_request(exact_node_execution);
    let other_query =
        QueryExecutionId::new(QueryId::new(91, 92), AttemptId::new(1).unwrap()).unwrap();
    for (query, process, expected) in [
        (
            exact_node_execution.query_execution_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
            CoveredEventValidationError::ProcessMismatch,
        ),
        (
            other_query,
            backend,
            CoveredEventValidationError::QueryMismatch,
        ),
    ] {
        let foreign_task =
            TaskIdentity::new(query, exact_task.stage_id(), exact_task.task_id(), process);
        let facts = [
            CoveredStatusStreamFact::Status(status_at(foreign_task, TaskStatusVersion::FIRST)),
            CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                foreign_task,
                TaskStopVersion::FIRST,
                novarocks_execution_types::TaskExecutionCounters::default(),
            )),
        ];
        for fact in facts {
            let event = CoveredStatusStreamEvent {
                fact,
                source_revision: None,
            };
            let error = validate_covered_event_node_execution(&request, &event)
                .expect_err("foreign identity must be rejected");
            assert_eq!(error, expected, "{event:?}");
        }
    }
}

#[test]
fn covered_generation_violations_are_protocol_rejections() {
    use super::wire::{CoveredEventValidationError, validate_covered_event_node_execution};
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let request = covered_validation_request(node_execution(backend));
    for fact in [
        CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
            generation: 4,
            initial_cut: 1,
        }),
        CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
            generation: 4,
            sequence: 1,
            covered_prefix: 0,
            source_cut: 1,
        }),
    ] {
        let event = CoveredStatusStreamEvent {
            fact,
            source_revision: None,
        };
        assert!(
            matches!(
                validate_covered_event_node_execution(&request, &event).unwrap_err(),
                CoveredEventValidationError::Protocol(_)
            ),
            "{event:?}"
        );
    }
    for fact in [
        CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
            generation: 3,
            initial_cut: 1,
        }),
        CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
            generation: 3,
            sequence: 1,
            covered_prefix: 0,
            source_cut: 1,
        }),
    ] {
        let event = CoveredStatusStreamEvent {
            fact,
            source_revision: None,
        };
        validate_covered_event_node_execution(&request, &event)
            .expect("exact version and generation remain valid");
    }
}

#[test]
fn rpc_domain_failure_reaches_the_original_ack_without_proving_task_acceptance() {
    use novarocks_execution_types::failure::*;
    use novarocks_execution_types::operation::{
        DomainFailureOutcome, OperationDomainFailure, OperationResult,
    };
    let fact = FailureFact::new(
        FailureClass::Representation,
        FailureReason::new(
            std::num::NonZeroU16::new(u16::MAX).unwrap(),
            std::num::NonZeroU16::new(65001).unwrap(),
        ),
    )
    .with_row_position(FailureRowPosition {
        selected_ordinal: 0,
        batch_row: 19,
    });
    let failure = OperationDomainFailure::new(
        fact,
        novarocks_execution_types::SafeDetail::new("producer representation boundary").unwrap(),
    );
    let operation_id = novarocks_execution_types::testkit::task_operation_id();
    let wire = codec::encode_receipt(
        operation_id,
        OperationResult::DomainFailure {
            outcome: DomainFailureOutcome::InvalidStateOrRequest,
            failure: failure.clone(),
        },
    );
    let header = codec::decode_receipt_header(&wire, FieldPath::root("receipt")).unwrap();
    let item = SentOperation {
        operation_id,
        kind: OperationKind::CreateTask,
        address: AckAddress::None,
    };
    let ack = project_acknowledgement(&item, &header, &wire).acknowledgement;
    assert!(!ack.is_applied());
    assert!(matches!(ack.payload(), AckPayload::None));
    assert_eq!(
        ack.worker_outcome(),
        Some(OperationOutcome::InvalidStateOrRequest)
    );
    let OperationResult::DomainFailure {
        failure: carried, ..
    } = ack.worker_header().unwrap()
    else {
        panic!("domain branch")
    };
    assert_eq!(carried, failure);
}

#[test]
fn an_applied_create_acknowledgement_carries_the_task_status() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let mine = identity(1, backend);
    let status = TaskStatus::created(mine);
    let ack = proto::task_operation_verdict::Ack::CreateTask(codec::encode_create_task_ack(
        &CreateTaskReceipt::new(mine, status.clone()),
    ));
    let receipt = proto::TaskOperationReceipt {
        operation_id: None,
        result: Some(proto::task_operation_receipt::Result::Verdict(
            proto::TaskOperationVerdict {
                outcome: 0,
                safe_detail: String::new(),
                safe_field_path: None,
                ack: Some(ack.clone()),
            },
        )),
    };

    let payload = decode_ack(OperationKind::CreateTask, AckAddress::Task(mine), &receipt)
        .expect("its own acknowledgement decodes");
    let AckPayload::Create(decoded) = payload else {
        panic!("a create acknowledgement decodes as a create payload");
    };
    assert_eq!(decoded.identity(), mine);
    assert_eq!(decoded.current_status().state(), status.state());

    // The same body addressed elsewhere is not this request's proof.
    let theirs = identity(2, backend);
    assert!(
        decode_ack(
            OperationKind::CreateTask,
            AckAddress::Task(theirs),
            &receipt
        )
        .is_err(),
        "an acknowledgement for another task must not settle this one"
    );

    // An applied create with no body at all is a protocol violation, not
    // a create that installed nothing.
    let empty = {
        let mut value = receipt.clone();
        let Some(proto::task_operation_receipt::Result::Verdict(verdict)) = &mut value.result
        else {
            panic!("fixture requires a protocol verdict")
        };
        verdict.ack = None;
        value
    };
    assert!(
        decode_ack(OperationKind::CreateTask, AckAddress::Task(mine), &empty).is_err(),
        "an applied create must carry its acknowledgement"
    );

    // A body of the wrong kind is refused rather than read as empty.
    assert!(
        decode_ack(OperationKind::UpdateTask, AckAddress::Task(mine), &receipt).is_err(),
        "a create body must not settle an update"
    );
}

#[tokio::test]
async fn an_applied_operation_whose_body_cannot_be_read_settles_as_a_refusal() {
    // An applied Abort requires a receipt identifying the original node execution.
    // A Create body cannot settle its closure.
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let batch = released_batch(backend, vec![abort_intent(node_execution(backend))]);
    let task = identity(1, backend);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::Accepted,
            Some(proto::task_operation_verdict::Ack::CreateTask(
                codec::encode_create_task_ack(&CreateTaskReceipt::new(
                    task,
                    TaskStatus::created(task),
                )),
            )),
        )]));

    let acks = submit_batch(&fixture, batch).await;
    assert_eq!(
        acks[0].dispatch_result(),
        OperationDispatchResult::ApplyReplyContractViolation
    );
    assert_eq!(*acks[0].payload(), AckPayload::None);
    message_limits::close(fixture).await;
}

#[test]
fn owner_failure_never_consumes_a_success_or_closure_acknowledgement() {
    for kind in [
        OperationKind::CreationHeader,
        OperationKind::CreateTask,
        OperationKind::UpdateTask,
        OperationKind::UpdateNodeExecution,
        OperationKind::AbortNodeExecution,
        OperationKind::ReleaseNodeExecution,
    ] {
        assert!(!consumes_ack_body_for_outcome(
            kind,
            OperationOutcome::OwnerFailed
        ));
    }
}

#[test]
fn owner_failed_subscription_rejection_is_fatal_but_network_loss_can_resubscribe() {
    assert!(
        novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(
            tonic::Status::failed_precondition("the node execution protocol owner failed")
        )
        .rejected()
    );
    assert!(
        !novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(
            tonic::Status::unavailable("connection closed")
        )
        .rejected()
    );
}

#[tokio::test]
async fn owner_failed_abort_keeps_its_exact_verdict_without_a_closure_body() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::OwnerFailed,
            None,
        )]));
    let acks = submit_batch(
        &fixture,
        released_batch(backend, vec![abort_intent(node_execution(backend))]),
    )
    .await;
    assert_eq!(
        acks[0].worker_outcome(),
        Some(OperationOutcome::OwnerFailed)
    );
    assert_eq!(*acks[0].payload(), AckPayload::None);
    message_limits::close(fixture).await;
}

#[tokio::test]
async fn repeated_release_requires_the_original_terminal_receipt() {
    use novarocks_execution_types::ReleaseNodeExecution;
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let node_execution = node_execution(backend);
    let fixture = wire_fixture(Loopback::start().await, backend);
    let state = NodeExecutionState::TerminalRetained;
    let outcome = OperationOutcome::NodeExecutionTerminalReceipt;
    let ack = proto::task_operation_verdict::Ack::NodeExecution(
        encode_node_execution_ack(&NodeExecutionReceipt::new(node_execution, state)).unwrap(),
    );
    for body in [Some(ack), None] {
        let missing = body.is_none();
        fixture
            .loopback
            .peer
            .expect_apply(ApplyAnswer::WithAck(vec![(outcome, body)]));
        let intent = OperationIntent::ReleaseNodeExecution(ReleaseNodeExecution::new(
            novarocks_execution_types::testkit::task_operation_id(),
            node_execution,
            novarocks_execution_types::testkit::protocol_retention(),
        ));
        let acks = submit_batch(&fixture, released_batch(backend, vec![intent])).await;
        if missing {
            assert_eq!(
                acks[0].dispatch_result(),
                OperationDispatchResult::ApplyReplyContractViolation
            );
        } else {
            assert_eq!(acks[0].worker_outcome(), Some(outcome));
            assert!(matches!(
                acks[0].payload(),
                AckPayload::NodeExecution(receipt)
                    if receipt.node_execution() == node_execution && receipt.state() == state
            ));
        }
    }
    message_limits::close(fixture).await;
}

#[tokio::test]
async fn every_legal_abort_closing_outcome_keeps_its_node_execution_receipt() {
    for (outcome, state) in [
        (OperationOutcome::Accepted, NodeExecutionState::Aborting),
        (OperationOutcome::Idempotent, NodeExecutionState::Aborting),
        (
            OperationOutcome::NodeExecutionTerminalReceipt,
            NodeExecutionState::Releasing,
        ),
        (OperationOutcome::Gone, NodeExecutionState::Gone),
    ] {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let node_execution = node_execution(backend);
        let fixture = wire_fixture(Loopback::start().await, backend);
        fixture
            .loopback
            .peer
            .expect_apply(ApplyAnswer::WithAck(vec![(
                outcome,
                Some(proto::task_operation_verdict::Ack::NodeExecution(
                    encode_node_execution_ack(
                        &NodeExecutionReceipt::new(node_execution, state)
                            .with_termination_cause(Some(AbortCause::QueryFailed)),
                    )
                    .expect("a closing node execution receipt encodes"),
                )),
            )]));
        let acks = submit_batch(
            &fixture,
            released_batch(backend, vec![abort_intent(node_execution)]),
        )
        .await;
        assert_eq!(acks[0].worker_outcome(), Some(outcome));
        assert!(matches!(
            acks[0].payload(),
            AckPayload::NodeExecution(receipt)
                if receipt.node_execution() == node_execution && receipt.state() == state
        ));
        message_limits::close(fixture).await;
    }
}

#[tokio::test]
async fn a_legal_abort_closing_outcome_without_its_body_fails_closed() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::NodeExecutionTerminalReceipt,
            None,
        )]));
    let acks = submit_batch(
        &fixture,
        released_batch(backend, vec![abort_intent(node_execution(backend))]),
    )
    .await;
    assert_eq!(
        acks[0].dispatch_result(),
        OperationDispatchResult::ApplyReplyContractViolation
    );
    assert_eq!(*acks[0].payload(), AckPayload::None);
    message_limits::close(fixture).await;
}

/// A cancel's status body is on the wire but has exactly one consumer, and
/// it is not this path. This pins that as a decision rather than an
/// oversight: an unread body must not turn an applied cancel into a
/// refusal.
#[tokio::test]
async fn a_cancel_settles_on_its_outcome_and_ignores_its_status_body() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let batch = released_batch(backend, vec![cancel_intent(1, backend)]);
    let task = identity(1, backend);
    fixture
        .loopback
        .peer
        .expect_apply(ApplyAnswer::WithAck(vec![(
            OperationOutcome::Accepted,
            Some(proto::task_operation_verdict::Ack::CancelTask(
                novarocks_rpc_codec::status::encode_task_status(&TaskStatus::created(task)),
            )),
        )]));

    let acks = submit_batch(&fixture, batch).await;
    assert_eq!(acks[0].worker_outcome(), Some(OperationOutcome::Accepted));
    assert_eq!(*acks[0].payload(), AckPayload::None);
    message_limits::close(fixture).await;
}

mod node_execution_recipe;
mod original_root_connection;
mod three_task_recipe;

// Only the sender has the original slot identities and can distinguish a bad
// envelope from an independently provable effect in another slot.
#[test]
fn a_missing_or_rejected_header_cannot_erase_an_accepted_sibling() {
    use novarocks_execution_types::operation::OperationResult;
    use novarocks_execution_types::testkit::task_operation_id;
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let task = identity(1, backend);
    let header = SentOperation {
        operation_id: task_operation_id(),
        kind: OperationKind::CreationHeader,
        address: AckAddress::NodeExecution(node_execution(backend)),
    };
    let create = SentOperation {
        operation_id: task_operation_id(),
        kind: OperationKind::CreateTask,
        address: AckAddress::Task(task),
    };
    let created = codec::encode_receipt(
        create.operation_id,
        OperationResult::Verdict {
            outcome: OperationOutcome::Accepted,
            detail: None,
            acknowledgement: Some(TaskWirePeer::create_ack(task, TaskStatus::created(task))),
        },
    );
    let rejected = codec::encode_receipt(
        header.operation_id,
        OperationResult::Verdict {
            outcome: OperationOutcome::TerminalRejected,
            detail: None,
            acknowledgement: None,
        },
    );
    for header_receipt in [None, Some(rejected)] {
        let projected = project_apply_response(
            &[header, create],
            &proto::ApplyTaskOperationsResponse {
                header_receipt,
                receipts: vec![created.clone()],
            },
        );
        assert_eq!(projected.len(), 2);
        assert!(projected.iter().all(|p| p.reply_contract_violation));
        assert_eq!(
            projected[0].acknowledgement.dispatch_result(),
            OperationDispatchResult::ApplyReplyContractViolation
        );
        assert_eq!(
            projected[1].acknowledgement.worker_outcome(),
            Some(OperationOutcome::Accepted)
        );
        assert!(matches!(
            projected[1].acknowledgement.payload(),
            AckPayload::Create(_)
        ));
    }
}

#[test]
fn duplicate_apply_receipts_do_not_resolve_the_ambiguous_operation() {
    use novarocks_execution_types::operation::OperationResult;
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let a = SentOperation::from(&cancel_intent(1, backend));
    let b = SentOperation::from(&cancel_intent(2, backend));
    let receipt = |sent: SentOperation, outcome| {
        codec::encode_receipt(
            sent.operation_id,
            OperationResult::Verdict {
                outcome,
                detail: None,
                acknowledgement: None,
            },
        )
    };
    let c = SentOperation::from(&cancel_intent(3, backend));
    let mut missing = receipt(b, OperationOutcome::Accepted);
    missing.result = None;
    let facts = project_apply_response(
        &[a, b, c],
        &proto::ApplyTaskOperationsResponse {
            header_receipt: None,
            receipts: vec![
                receipt(a, OperationOutcome::Accepted),
                missing,
                receipt(c, OperationOutcome::TerminalRejected),
            ],
        },
    );
    assert!(facts.iter().all(|p| p.reply_contract_violation));
    assert_eq!(
        facts[0].acknowledgement.worker_outcome(),
        Some(OperationOutcome::Accepted)
    );
    assert_eq!(
        facts[1].acknowledgement.dispatch_result(),
        OperationDispatchResult::ApplyReplyContractViolation
    );
    assert_eq!(
        facts[2].acknowledgement.worker_outcome(),
        Some(OperationOutcome::TerminalRejected)
    );
    let projected = project_apply_response(
        &[a, b],
        &proto::ApplyTaskOperationsResponse {
            header_receipt: None,
            receipts: vec![
                receipt(a, OperationOutcome::Accepted),
                receipt(a, OperationOutcome::TerminalRejected),
                receipt(b, OperationOutcome::Accepted),
            ],
        },
    );
    assert_eq!(projected.len(), 2);
    assert!(projected.iter().all(|p| p.reply_contract_violation));
    assert_eq!(
        projected[0].acknowledgement.dispatch_result(),
        OperationDispatchResult::ApplyReplyContractViolation
    );
    assert_eq!(
        projected[1].acknowledgement.worker_outcome(),
        Some(OperationOutcome::Accepted)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_refuses_an_unmatched_original_receipt_count_before_local_submission() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    {
        let _active = fixture.runtime.apply_send_port().enter().unwrap();
        let call = fixture
            .client
            .ready_apply(RpcMethod::ApplyTaskOperations, deadline)
            .await
            .unwrap();
        let request = encode_apply_batch(
            &[update_intent(1, backend, 1)],
            fixture.runtime.transport_budget(),
        )
        .unwrap();
        let result = call
            .submit(request.request, 2, deadline, || {
                panic!("mismatched receipt count must not submit")
            })
            .await;
        assert!(matches!(
            result,
            Err(OperationDispatchResult::NonWorkerRejected)
        ));
        assert!(fixture.loopback.applied_requests().is_empty());
    }
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_duplicate_with_no_result_does_not_retire_the_replying_connection() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    {
        let _active = fixture.runtime.apply_send_port().enter().unwrap();
        let method = RpcMethod::ApplyTaskControlOperations;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let intents = [cancel_intent(1, backend), cancel_intent(2, backend)];
        let sent = intents.iter().map(SentOperation::from).collect::<Vec<_>>();
        let batch = encode_apply_batch(&intents, fixture.runtime.transport_budget()).unwrap();
        let (_, original) = fixture
            .client
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        fixture
            .loopback
            .peer
            .expect_apply(ApplyAnswer::DamagedDuplicate);
        let call = fixture.client.ready_apply(method, deadline).await.unwrap();
        let mut submissions = 0;
        let reply = call
            .submit(batch.request, sent.len(), deadline, || submissions += 1)
            .await
            .unwrap();
        let facts = reply.project(&sent);
        assert_eq!(submissions, 1);
        assert_eq!(facts.len(), 2);
        assert!(
            facts
                .iter()
                .all(|f| f.reply_contract_violation && f.result.is_err())
        );
        assert!(!original.is_retired());
        assert!(
            fixture
                .runtime
                .cached_channel_for_test(original.slot())
                .unwrap()
                .same_generation_for_test(&original)
        );
    }
    message_limits::close(fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_submission_distinguishes_stale_ready_expiry_and_lost_response() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let fixture = wire_fixture(Loopback::start().await, backend);
    {
        let _active = fixture.runtime.apply_send_port().enter().unwrap();
        let method = RpcMethod::ApplyTaskControlOperations;
        let end = tokio::time::Instant::now() + Duration::from_secs(5);
        let request = || {
            encode_apply_batch(
                &[cancel_intent(1, backend)],
                fixture.runtime.transport_budget(),
            )
            .unwrap()
            .request
        };
        let (_, first) = fixture
            .client
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        let ready = fixture.client.ready_apply(method, end).await.unwrap();
        let error = ready
            .submit(request(), 1, tokio::time::Instant::now(), || {
                panic!("expired call submitted")
            })
            .await;
        assert!(matches!(
            error,
            Err(OperationDispatchResult::NonWorkerRejected)
        ));
        assert!(!first.is_retired());
        let ready = fixture.client.ready_apply(method, end).await.unwrap();
        assert!(fixture.client.invalidate_channel_if_current(method, &first));
        let (_, replacement) = fixture
            .client
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        let error = ready
            .submit(request(), 1, end, || panic!("retired call submitted"))
            .await;
        assert!(matches!(
            error,
            Err(OperationDispatchResult::DefinitelyUnsent)
        ));
        assert!(fixture.loopback.applied_requests().is_empty());
        assert!(!replacement.is_retired());

        let ready = fixture.client.ready_apply(method, end).await.unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        fixture
            .loopback
            .reject_identity_mismatch_after(release.clone());
        let mut submitted = 0;
        let result = ready
            .submit(
                request(),
                1,
                tokio::time::Instant::now() + Duration::from_millis(250),
                || submitted += 1,
            )
            .await;
        release.notify_one();
        assert_eq!(submitted, 1);
        assert!(matches!(
            result,
            Err(OperationDispatchResult::TransportUnknown)
        ));
        assert!(replacement.is_retired());
    }
    message_limits::close(fixture).await;
}
