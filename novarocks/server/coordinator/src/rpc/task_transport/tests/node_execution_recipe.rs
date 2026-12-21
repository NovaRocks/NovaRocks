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

//! Finite RPC facts for one original non-Root node execution.
//! No Root identity, output kind, result segment, End or ACK exists here.
//! These external facts are not BE execution or FE local-exit evidence.
use super::*;

use novarocks_rpc_codec::operation::DecodedOperation as D;
use std::collections::BTreeMap;

#[derive(Default)]
struct TaskSlot {
    descriptor: Option<three_task_recipe::ScriptedExchangeUpdates>,
    status: Option<TaskStatus>,
    status_revision: Option<u64>,
    stopped_revision: Option<u64>,
    final_info: Option<SingleRootFinalInfo>,
}
pub(super) struct NodeExecutionOnly {
    node_execution: NodeExecutionRef,
    tasks: BTreeMap<TaskIdentity, TaskSlot>,
    revision: u64,
    generation: Option<NonZeroU64>,
    established: bool,
    abort_cause: Option<AbortCause>,
    released: bool,
}
impl NodeExecutionOnly {
    fn new(node_execution: NodeExecutionRef, declared: &[TaskIdentity]) -> Result<Self, Status> {
        if !matches!(declared.len(), 1 | 2)
            || declared
                .iter()
                .any(|task| task.verify_node_execution(node_execution).is_err())
        {
            return Err(Status::failed_precondition(
                "node-execution-only roster differs from its exact node execution",
            ));
        }
        let tasks = declared
            .iter()
            .copied()
            .map(|task| (task, TaskSlot::default()))
            .collect::<BTreeMap<_, _>>();
        if tasks.len() != declared.len() {
            return Err(Status::failed_precondition(
                "node-execution-only roster repeats a Task",
            ));
        }
        Ok(Self {
            node_execution,
            tasks,
            revision: 0,
            generation: None,
            established: false,
            abort_cause: None,
            released: false,
        })
    }
    fn next_revision(&mut self) -> u64 {
        self.revision = self
            .revision
            .checked_add(1)
            .expect("finite original peer revisions");
        self.revision
    }
    fn require_node_execution(&self, node_execution: NodeExecutionRef) -> Result<(), Status> {
        if self.node_execution != node_execution {
            return Err(Status::failed_precondition(
                "node-execution-only identity mismatch",
            ));
        }
        Ok(())
    }
    fn frame(
        &self,
        fact: CoveredStatusStreamFact,
        revision: Option<u64>,
    ) -> proto::TaskStatusStreamEvent {
        encode_revision_status_event(&CoveredStatusStreamEvent {
            fact,
            source_revision: revision,
        })
        .expect("finite original node execution fact encodes")
    }
    pub(super) fn statuses(&self) -> Vec<TaskStatus> {
        self.tasks
            .values()
            .filter_map(|slot| slot.status.clone())
            .collect()
    }
    pub(super) fn final_info_reads(&self) -> Vec<TaskIdentity> {
        self.tasks
            .iter()
            .filter_map(|(task, slot)| {
                slot.final_info
                    .as_ref()
                    .is_some_and(|info| info.requested)
                    .then_some(*task)
            })
            .collect()
    }
    pub(super) fn released(&self, expected: NodeExecutionRef) -> bool {
        self.node_execution == expected && self.released
    }
    pub(super) fn declare_final_info(
        &mut self,
        task: TaskIdentity,
        operators: Vec<novarocks_execution_types::OperatorStats>,
        truncated: bool,
    ) -> Result<(), Status> {
        if operators.len() > novarocks_execution_types::status::FINAL_TASK_INFO_MAX_OPERATORS {
            return Err(Status::resource_exhausted(
                "original final-info payload exceeds its bound",
            ));
        }
        let slot = self.tasks.get_mut(&task).ok_or_else(|| {
            Status::failed_precondition("foreign node-execution-only final-info Task")
        })?;
        if slot.status.is_some() || slot.final_info.is_some() {
            return Err(Status::failed_precondition(
                "original final-info payload is already fixed",
            ));
        }
        slot.final_info = Some(SingleRootFinalInfo {
            operators,
            truncated,
            requested: false,
        });
        Ok(())
    }
    pub(super) fn final_info(
        &mut self,
        request: proto::GetFinalTaskInfoRequest,
    ) -> Result<Response<proto::GetFinalTaskInfoResponse>, Status> {
        let request = codec::decode_get_final_task_info(
            &request,
            novarocks_execution_types::testkit::task_operation_id(),
            FieldPath::root("node_execution_only_final_info"),
        )
        .map_err(|_| {
            Status::invalid_argument("node-execution-only final-info request did not decode")
        })?;
        let task = request.identity();
        let slot = self
            .tasks
            .get_mut(&task)
            .ok_or_else(|| Status::failed_precondition("foreign final-info Task"))?;
        slot.stopped_revision
            .filter(|_| slot.status.is_some())
            .ok_or_else(|| {
                Status::failed_precondition(
                    "final info requires the original created terminal Task",
                )
            })?;
        let key = novarocks_execution_types::FinalTaskInfoKey::new(task, TaskStopVersion::FIRST);
        if request.key() != key {
            return Err(Status::failed_precondition(
                "the original actual-stop address is required",
            ));
        }
        let original = slot.final_info.as_mut().ok_or_else(|| {
            Status::failed_precondition("original final-info payload is not declared")
        })?;
        if original.requested {
            return Err(Status::failed_precondition(
                "original final-info read already consumed",
            ));
        }
        let info = novarocks_execution_types::FinalTaskInfo::try_new(
            key,
            original.operators.clone(),
            original.truncated,
        )
        .map_err(|_| Status::failed_precondition("original final-info contract refused"))?;
        original.requested = true;
        Ok(Response::new(proto::GetFinalTaskInfoResponse {
            result: Some(proto::get_final_task_info_response::Result::Info(
                novarocks_rpc_codec::status::encode_final_task_info(&info),
            )),
        }))
    }
    fn create(
        &mut self,
        descriptor: &novarocks_execution_types::TaskDescriptor,
    ) -> Result<(TaskStatus, Vec<proto::TaskStatusStreamEvent>), Status> {
        let task = descriptor.identity();
        let slot = self.tasks.get(&task).ok_or_else(|| {
            Status::failed_precondition("Create names an undeclared node-execution-only Task")
        })?;
        if let Some(original) = &slot.descriptor {
            if !original.matches(descriptor) {
                return Err(Status::failed_precondition(
                    "Create replay changed its original descriptor",
                ));
            }
            return Ok((slot.status.clone().unwrap(), Vec::new()));
        }
        if !self.established || self.abort_cause.is_some() || self.released {
            return Err(Status::failed_precondition(
                "node-execution-only Create is not admitted",
            ));
        }
        let running = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::default(),
        )
        .unwrap();
        let finished = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .unwrap();
        let running_revision = self.next_revision();
        let finished_revision = self.next_revision();
        let stopped_revision = self.next_revision();
        let slot = self.tasks.get_mut(&task).unwrap();
        slot.descriptor = Some(three_task_recipe::ScriptedExchangeUpdates::new(
            descriptor.clone(),
        ));
        slot.status = Some(finished.clone());
        slot.status_revision = Some(finished_revision);
        slot.stopped_revision = Some(stopped_revision);
        Ok((
            TaskStatus::created(task).with_installed(),
            vec![
                self.frame(
                    CoveredStatusStreamFact::Status(running),
                    Some(running_revision),
                ),
                self.frame(
                    CoveredStatusStreamFact::Status(finished),
                    Some(finished_revision),
                ),
                self.frame(
                    CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                        task,
                        TaskStopVersion::FIRST,
                        novarocks_execution_types::TaskExecutionCounters::default(),
                    )),
                    Some(stopped_revision),
                ),
            ],
        ))
    }
    fn apply(
        &mut self,
        request: &proto::ApplyTaskOperationsRequest,
        held: &[tokio::sync::mpsc::Sender<Result<proto::TaskStatusStreamEvent, Status>>],
        control: Option<Vec<codec::DecodedOperation>>,
    ) -> Result<Response<proto::ApplyTaskOperationsResponse>, Status> {
        let decoded = if let Some(control) = control {
            control
        } else {
            request
                .operations
                .iter()
                .map(|wire| {
                    codec::decode_operation(wire, FieldPath::root("node_execution_only")).map_err(
                        |_| {
                            Status::invalid_argument("node-execution-only operation did not decode")
                        },
                    )
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let header_receipt = accept_header(request, |p| {
            self.require_node_execution(p)?;
            if self.released || self.abort_cause.is_some() {
                return Err(Status::failed_precondition("closed node execution"));
            }
            Ok(std::mem::replace(&mut self.established, true))
        })?;
        let mut receipts = Vec::with_capacity(request.operations.len());
        for (wire, operation) in request.operations.iter().zip(decoded) {
            let mut outcome = OperationOutcome::Accepted;
            let mut frames = Vec::new();
            let ack = match operation {
                D::CreateTask(create) => {
                    self.require_node_execution(create.request().node_execution())?;
                    let (status, published) = self.create(create.request().descriptor())?;
                    frames = published;
                    Some(TaskWirePeer::create_ack(
                        create.request().identity(),
                        status,
                    ))
                }
                D::UpdateTask(update) => {
                    let request = &update;
                    if !self.established
                        || self.released
                        || ((self.abort_cause.is_some())
                            && matches!(
                                request.domain(),
                                TaskDomainUpdate::OpenExchangeEdges { .. }
                            ))
                    {
                        return Err(Status::failed_precondition(
                            "Update follows its original node execution fence",
                        ));
                    }
                    let original = self
                        .tasks
                        .get_mut(&request.identity())
                        .and_then(|slot| slot.descriptor.as_mut())
                        .ok_or_else(|| {
                            Status::failed_precondition("Update precedes the same original Create")
                        })?;
                    let (receipt, applied) = original.apply(request)?;
                    if !applied {
                        outcome = OperationOutcome::Idempotent;
                    }
                    Some(proto::task_operation_verdict::Ack::UpdateTask(
                        codec::encode_update_task_ack(&receipt).ok_or_else(|| {
                            Status::internal(
                                "original node execution update receipt did not encode",
                            )
                        })?,
                    ))
                }
                D::ReleaseNodeExecution(release) => {
                    self.require_node_execution(release.node_execution())?;
                    if !self.released && self.abort_cause.is_none() {
                        self.released = true;
                    } else {
                        outcome = OperationOutcome::NodeExecutionTerminalReceipt;
                    }
                    let mut receipt = encode_node_execution_ack(&NodeExecutionReceipt::new(
                        self.node_execution,
                        if outcome == OperationOutcome::Accepted {
                            NodeExecutionState::Releasing
                        } else {
                            NodeExecutionState::TerminalRetained
                        },
                    ))
                    .unwrap();
                    receipt.termination_cause =
                        self.abort_cause.map(codec::encode_abort_cause_field);
                    Some(proto::task_operation_verdict::Ack::NodeExecution(receipt))
                }
                D::AbortNodeExecution(abort) => {
                    self.require_node_execution(abort.node_execution())?;
                    if self.released || self.abort_cause.is_some() {
                        outcome = OperationOutcome::NodeExecutionTerminalReceipt;
                    } else if self.abort_cause.is_none() {
                        self.abort_cause = Some(abort.cause());
                    }
                    let state = if self.released
                        || self
                            .tasks
                            .values()
                            .all(|slot| slot.stopped_revision.is_some())
                    {
                        NodeExecutionState::TerminalRetained
                    } else {
                        NodeExecutionState::Aborting
                    };
                    Some(proto::task_operation_verdict::Ack::NodeExecution(
                        encode_node_execution_ack(
                            &NodeExecutionReceipt::new(self.node_execution, state)
                                .with_termination_cause(self.abort_cause),
                        )
                        .unwrap(),
                    ))
                }
                D::CancelTask(cancel) => {
                    let slot = self.tasks.get(&cancel.identity()).ok_or_else(|| {
                        Status::failed_precondition(
                            "Cancel names a foreign node-execution-only Task",
                        )
                    })?;
                    outcome = if slot.stopped_revision.is_some() {
                        OperationOutcome::Idempotent
                    } else {
                        OperationOutcome::NotReady
                    };
                    None
                }
                _ => {
                    return Err(Status::failed_precondition(
                        "operation is outside the finite node-execution-only recipe",
                    ));
                }
            };
            if !frames.is_empty() {
                for frame in frames {
                    TaskWirePeer::queue_single_root_frame(held, frame)?;
                }
                if let Some(generation) = self.generation {
                    TaskWirePeer::queue_single_root_frame(
                        held,
                        revision_bookmark(generation, self.revision),
                    )?;
                }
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
    fn subscribe(
        &mut self,
        request: &proto::SubscribeTaskStatusRequest,
        held: &mut Vec<tokio::sync::mpsc::Sender<Result<proto::TaskStatusStreamEvent, Status>>>,
    ) -> Result<Response<StatusStream>, Status> {
        let decoded = decode_revision_status_subscription(
            request,
            FieldPath::root("node_execution_only_subscription"),
        )
        .map_err(|_| Status::invalid_argument("node-execution-only subscription did not decode"))?;
        self.require_node_execution(decoded.node_execution)?;
        let resume = decoded.resume_revision;
        if resume > self.revision || held.iter().any(|sender| !sender.is_closed()) {
            return Err(Status::failed_precondition(
                "subscription has a future revision or live predecessor",
            ));
        }
        held.clear();
        self.generation = Some(decoded.generation);
        let (sender, receiver) = tokio::sync::mpsc::channel(16);
        for (task, slot) in &self.tasks {
            if slot
                .status_revision
                .is_some_and(|revision| revision > resume)
            {
                let status = slot
                    .status
                    .clone()
                    .expect("recorded status revision names a Task");
                sender
                    .try_send(Ok(self.frame(CoveredStatusStreamFact::Status(status), None)))
                    .expect("finite node execution status fits");
            }
            if slot
                .stopped_revision
                .is_some_and(|revision| revision > resume)
            {
                let fact =
                    CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                        *task,
                        TaskStopVersion::FIRST,
                        novarocks_execution_types::TaskExecutionCounters::default(),
                    ));
                sender
                    .try_send(Ok(self.frame(fact, None)))
                    .expect("finite final counters fits");
            }
        }
        sender
            .try_send(Ok(self.frame(
                CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                    generation: decoded.generation.get(),
                    initial_cut: self.revision,
                }),
                None,
            )))
            .map_err(|_| {
                Status::resource_exhausted("finite node execution catch-up did not fit")
            })?;
        sender
            .try_send(Ok(revision_bookmark(decoded.generation, self.revision)))
            .expect("finite node execution Bookmark fits");
        if !self.released {
            held.push(sender);
        }
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}
impl Loopback {
    pub(crate) fn enable_original_node_execution_lifecycle(
        &self,
        descriptor: &WorkerProcessDescriptor,
        node_execution: NodeExecutionRef,
        tasks: &[TaskIdentity],
    ) -> Result<(), Status> {
        if descriptor.endpoint() != &self.endpoint
            || descriptor.control_endpoint() != &self.control_endpoint
            || descriptor.process_id() != node_execution.worker_process_id()
            || !matches!(tasks.len(), 1 | 2)
            || tasks
                .iter()
                .any(|task| task.verify_node_execution(node_execution).is_err())
        {
            return Err(Status::failed_precondition(
                "node-execution-only roster differs from its original peer",
            ));
        }
        let original = NodeExecutionOnly::new(node_execution, tasks)?;
        let mut state = self.peer.state.lock().expect("peer state");
        if state.single_root.is_some()
            || state.node_execution_only.is_some()
            || !state.applied.is_empty()
            || !state.subscribed.is_empty()
            || !state.apply_answers.is_empty()
            || !state.subscribe_answers.is_empty()
            || !state.held.is_empty()
        {
            return Err(Status::failed_precondition(
                "configure exact node execution before its original runtime starts",
            ));
        }
        state.node_execution_only = Some(original);
        Ok(())
    }
    pub(crate) fn original_node_execution_release_observed(
        &self,
        expected: NodeExecutionRef,
    ) -> bool {
        self.peer
            .state
            .lock()
            .expect("peer state")
            .node_execution_only
            .as_ref()
            .is_some_and(|original| original.released(expected))
    }
}
impl TaskWirePeer {
    pub(super) fn apply_node_execution_only(
        &self,
        request: proto::ApplyTaskOperationsRequest,
        control: Option<Vec<codec::DecodedOperation>>,
    ) -> Result<Response<proto::ApplyTaskOperationsResponse>, Status> {
        let mut state = self.state.lock().expect("peer state");
        state.applied.push(request.clone());
        let PeerState {
            node_execution_only,
            held,
            ..
        } = &mut *state;
        let response = node_execution_only
            .as_mut()
            .expect("exact original node execution recipe")
            .apply(&request, held, control)?;
        if node_execution_only.as_ref().unwrap().released {
            held.clear();
        }
        Ok(response)
    }
    pub(super) fn subscribe_node_execution_only(
        &self,
        request: proto::SubscribeTaskStatusRequest,
    ) -> Result<Response<StatusStream>, Status> {
        let mut state = self.state.lock().expect("peer state");
        state.subscribed.push(request.clone());
        let PeerState {
            node_execution_only,
            held,
            ..
        } = &mut *state;
        node_execution_only
            .as_mut()
            .expect("exact original node execution recipe")
            .subscribe(&request, held)
    }
}

#[tokio::test]
async fn node_execution_only_peer_has_no_root_result_even_for_its_declared_task() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let part = node_execution(backend);
    let declared = identity(1, backend);
    let peer = TaskWirePeer::default();
    peer.state.lock().unwrap().node_execution_only =
        Some(NodeExecutionOnly::new(part, &[declared]).unwrap());
    let refused = peer
        .fetch_root_result(Request::new(proto::FetchRootResultRequest::default()))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    let state = peer.state.lock().unwrap();
    assert!(state.single_root.is_none());
    assert!(state.applied.is_empty() && state.subscribed.is_empty());
    assert!(
        state
            .node_execution_only
            .as_ref()
            .unwrap()
            .statuses()
            .is_empty()
    );
}

#[test]
fn node_execution_only_roster_rejects_foreign_and_duplicate_tasks_before_any_rpc() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let part = node_execution(backend);
    let declared = identity(1, backend);
    let foreign = identity(1, novarocks_cluster_types::testkit::worker_process_id());
    assert_eq!(
        NodeExecutionOnly::new(part, &[foreign])
            .err()
            .unwrap()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        NodeExecutionOnly::new(part, &[declared, declared])
            .err()
            .unwrap()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let original = NodeExecutionOnly::new(part, &[declared]).unwrap();
    assert_eq!(original.node_execution, part);
    assert!(original.statuses().is_empty() && !original.established);
}
