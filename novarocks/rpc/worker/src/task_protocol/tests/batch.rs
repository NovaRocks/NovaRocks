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

//! Private adapter tests exercise the actual decoder, response preflight,
//! ordered ownership transfers and the shared Tower arrival time.
use super::super::*;
use novarocks_execution_types::{
    AttemptId, NodeExecutionReceipt, NodeExecutionRef, NodeExecutionState, OperationKind,
    OperationOutcome, OperationWaitCaps, QueryExecutionId, QueryId, StageId, TaskId,
    TaskOperationId, testkit::task_operation_id as id,
};
use novarocks_proto::common;
use novarocks_rpc_codec::{
    identity::{encode_node_execution_ref, encode_task_operation_id},
    operation::{decode_receipt_header, encode_node_execution_ack},
};
use std::collections::VecDeque;
use std::sync::Mutex;

struct RecordingAuthor {
    pressure: novarocks_worker::WorkerIngressPressure,
    block_create_after_header: bool,
    calls: Mutex<Vec<(TaskOperationId, OperationKind, Instant)>>,
    decisions: Mutex<VecDeque<OperationOutcome>>,
    caps: OperationWaitCaps,
    require_owner: bool,
    query_deadline: Mutex<Option<Instant>>,
}
impl RecordingAuthor {
    fn new(decisions: Vec<OperationOutcome>) -> Self {
        Self {
            pressure: Default::default(),
            block_create_after_header: false,
            calls: Mutex::new(Vec::new()),
            decisions: Mutex::new(decisions.into()),
            caps: OperationWaitCaps::DEFAULT,
            require_owner: false,
            query_deadline: Mutex::new(None),
        }
    }
    fn record(
        &self,
        id: TaskOperationId,
        kind: OperationKind,
        deadline: Instant,
        header: Option<NodeExecutionRef>,
    ) -> proto::TaskOperationReceipt {
        self.calls.lock().unwrap().push((id, kind, deadline));
        let outcome = self
            .decisions
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected original operation");
        let acknowledgement = header
            .filter(|_| {
                matches!(
                    outcome,
                    OperationOutcome::Accepted | OperationOutcome::Idempotent
                )
            })
            .map(|owner| {
                TaskOperationReceiptAck::NodeExecution(
                    encode_node_execution_ack(
                        &NodeExecutionReceipt::new(owner, NodeExecutionState::Active),
                        None,
                    )
                    .unwrap(),
                )
            });
        encode_receipt(
            id,
            novarocks_execution_types::operation::OperationResult::Verdict {
                outcome,
                detail: None,
                acknowledgement,
            },
        )
    }
    fn called(&self) -> Vec<TaskOperationId> {
        assert!(self.decisions.lock().unwrap().is_empty());
        self.calls.lock().unwrap().iter().map(|x| x.0).collect()
    }
}
#[tonic::async_trait]
impl TaskOperationBatchApplier for RecordingAuthor {
    fn ingress_pressure(&self) -> novarocks_worker::WorkerIngressPressure {
        let mut pressure = self.pressure;
        if self.block_create_after_header
            && self
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|(_, kind, _)| *kind == OperationKind::CreationHeader)
        {
            pressure.create = true;
        }
        pressure
    }

    fn wait_caps(&self) -> OperationWaitCaps {
        self.caps
    }
    fn validate_ingress_ownership(
        &self,
        owner: Option<&Arc<RpcIngressOwnership>>,
    ) -> Result<(), tonic::Status> {
        if self.require_owner && owner.is_none() {
            return Err(tonic::Status::unauthenticated("original owner missing"));
        }
        Ok(())
    }
    async fn apply_task_operation(
        &self,
        operation: DecodedOperation,
        deadline: Instant,
        _: Option<Arc<RpcIngressOwnership>>,
    ) -> Result<proto::TaskOperationReceipt, tonic::Status> {
        Ok(self.record(
            operation.envelope().operation_id(),
            operation.kind(),
            deadline,
            None,
        ))
    }
    async fn apply_creation_header(
        &self,
        header: DecodedCreationHeader,
        deadline: Instant,
        _: Option<Arc<RpcIngressOwnership>>,
    ) -> Result<proto::TaskOperationReceipt, tonic::Status> {
        *self.query_deadline.lock().unwrap() = header
            .as_neutral()
            .expect("valid creation header")
            .query_deadline();
        Ok(self.record(
            header.envelope().operation_id(),
            OperationKind::CreationHeader,
            deadline,
            Some(header.node_execution()),
        ))
    }
}
fn node_execution() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(31, 32), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
fn timing() -> TaskIngressTiming {
    let now = Instant::now();
    TaskIngressTiming::new(now, now + Duration::from_secs(60))
}
fn ordinary(operations: Vec<proto::TaskOperation>) -> proto::ApplyTaskOperationsRequest {
    proto::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 64 * 1024 * 1024,
        operations,
    }
}
fn control(operations: Vec<proto::TaskOperation>) -> proto::ApplyTaskControlOperationsRequest {
    proto::ApplyTaskControlOperationsRequest {
        response_max_bytes: 64 * 1024 * 1024,
        operations: operations.into_iter().map(to_control_operation).collect(),
    }
}
fn to_control_operation(operation: proto::TaskOperation) -> proto::TaskControlOperation {
    let control = match operation.operation.expect("a control command") {
        proto::task_operation::Operation::CancelTask(cancel) => {
            proto::task_control_operation::Control::CancelTask(cancel)
        }
        proto::task_operation::Operation::AbortNodeExecution(abort) => {
            proto::task_control_operation::Control::AbortNodeExecution(abort)
        }
        proto::task_operation::Operation::ReleaseNodeExecution(release) => {
            proto::task_control_operation::Control::ReleaseNodeExecution(release)
        }
        _ => panic!("ordinary operation cannot be sent to control method"),
    };
    proto::TaskControlOperation {
        envelope: operation.envelope,
        control: Some(control),
    }
}

fn envelope(operation: TaskOperationId) -> proto::TaskOperationEnvelope {
    proto::TaskOperationEnvelope {
        operation_id: Some(encode_task_operation_id(operation)),
        max_wait_millis: 5_000,
    }
}

fn release(node_execution: NodeExecutionRef, operation: TaskOperationId) -> proto::TaskOperation {
    proto::TaskOperation {
        envelope: Some(envelope(operation)),
        operation: Some(proto::task_operation::Operation::ReleaseNodeExecution(
            proto::ReleaseNodeExecutionRequest {
                node_execution: Some(encode_node_execution_ref(node_execution)),
            },
        )),
    }
}

fn cancel(identity: TaskIdentity, operation: TaskOperationId) -> proto::TaskOperation {
    proto::TaskOperation {
        envelope: Some(envelope(operation)),
        operation: Some(proto::task_operation::Operation::CancelTask(
            proto::CancelTaskRequest {
                identity: Some(encode_task_identity(identity)),
                reason: proto::TaskCancelReason::UpstreamNoLongerNeeded as i32,
            },
        )),
    }
}

fn query_options() -> proto::QueryOptions {
    proto::QueryOptions {
        pipeline_dop: 2,
        ..Default::default()
    }
}

fn task(p: NodeExecutionRef, n: u32) -> TaskIdentity {
    TaskIdentity::new(
        p.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(n).unwrap(),
        p.worker_process_id(),
    )
}
fn create(p: NodeExecutionRef, n: u32, operation: TaskOperationId) -> proto::TaskOperation {
    let descriptor = proto::TaskDescriptor {
        identity: Some(encode_task_identity(task(p, n))),
        task_key: Some(common::UniqueId {
            hi: 42,
            lo: i64::from(n),
        }),
        pipeline_dop: 2,
        split_plan_nodes: Vec::new(),
        topology: Some(proto::TaskExchangeTopology::default()),
        catalog_handles: None,
    };
    let metadata = proto::CreationMetadata {
        node_execution: Some(encode_node_execution_ref(p)),
        descriptor: Some(descriptor),
        initial_domains: Vec::new(),
        assignment: Some(proto::TaskAssignment::default()),
    };
    let fragment = proto::FrozenFragment {
        package: bytes::Bytes::from_static(b"opaque"),
    };
    proto::TaskOperation {
        envelope: Some(envelope(operation)),
        operation: Some(proto::task_operation::Operation::CreateTask(
            proto::CreateTaskRequest {
                creation_metadata: metadata.encode_to_vec().into(),
                frozen_fragment: fragment.encode_to_vec().into(),
            },
        )),
    }
}
fn batch(
    p: NodeExecutionRef,
    op: TaskOperationId,
    ids: &[TaskOperationId],
) -> proto::ApplyTaskOperationsRequest {
    let mut request = ordinary(
        ids.iter()
            .enumerate()
            .map(|(index, &id)| create(p, index as u32 + 1, id))
            .collect(),
    );
    request.creation_header = Some(proto::NodeExecutionCreationHeader {
        envelope: Some(envelope(op)),
        identity: Some(proto::node_execution_creation_header::Identity::Background(
            proto::NodeExecutionBackgroundIdentity {},
        )),
        node_execution: Some(encode_node_execution_ref(p)),
        catalog_assignment: Some(
            novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment::Static(Vec::new())
                .into_proto(),
        ),
        initial_runtime_filter: Some(Default::default()),
        initial_credential: Some(proto::NodeExecutionCredentialDomain {
            credential_domain_id: 1,
            epoch: 1,
            descriptors: Vec::new(),
        }),
        query_options: Some(query_options()),
        query_deadline_remaining_ms: None,
    });
    request
}
fn result(receipt: &proto::TaskOperationReceipt) -> (TaskOperationId, OperationOutcome) {
    let header = decode_receipt_header(receipt, FieldPath::root("receipt")).unwrap();
    (header.operation_id(), header.outcome())
}
fn results(
    response: &proto::ApplyTaskOperationsResponse,
) -> Vec<(TaskOperationId, OperationOutcome)> {
    response
        .header_receipt
        .iter()
        .chain(&response.receipts)
        .map(result)
        .collect()
}
use OperationOutcome::{
    Accepted, Idempotent, NodeExecutionConflict, NodeExecutionNotEstablished, OperationTimedOut,
    ReplyCapacityExceeded, ResourceExhausted,
};
#[tokio::test]
async fn ordinary_then_control_methods_preserve_receipt_order() {
    let p = node_execution();
    let (h, a, b, c, d) = (id(), id(), id(), id(), id());
    let author = RecordingAuthor::new(vec![
        Accepted,
        ResourceExhausted,
        Accepted,
        Idempotent,
        Accepted,
    ]);
    let response = apply_task_operations(&author, batch(p, h, &[a, b]))
        .await
        .unwrap();
    assert!(response.header_receipt.is_some());
    assert_eq!(
        results(&response),
        [(h, Accepted), (a, ResourceExhausted), (b, Accepted)]
    );
    let response =
        apply_task_control_operations(&author, control(vec![cancel(task(p, 1), c), release(p, d)]))
            .await
            .unwrap();
    assert!(response.header_receipt.is_none());
    assert_eq!(results(&response), [(c, Idempotent), (d, Accepted)]);
    assert_eq!(author.called(), [h, a, b, c, d]);
}
#[tokio::test]
async fn one_refused_control_item_leaves_its_sibling_untouched() {
    let p = node_execution();
    let (a, b) = (id(), id());
    let author = RecordingAuthor::new(vec![ResourceExhausted, Accepted]);
    let response =
        apply_task_control_operations(&author, control(vec![cancel(task(p, 1), a), release(p, b)]))
            .await
            .unwrap();
    assert_eq!(results(&response), [(a, ResourceExhausted), (b, Accepted)]);
    assert_eq!(author.called(), [a, b]);
}
#[tokio::test]
async fn reply_capacity_refuses_release_without_applying_it() {
    let p = node_execution();
    let a = id();
    let author = RecordingAuthor::new(vec![]);
    let mut request = control(vec![release(p, a)]);
    request.response_max_bytes = wire_size::minimum_reply_capacity_refusal().unwrap() as u64;
    let response = apply_task_control_operations(&author, request)
        .await
        .unwrap();
    assert_eq!(results(&response), [(a, ReplyCapacityExceeded)]);
    assert!(author.called().is_empty());
}
#[tokio::test]
async fn reply_capacity_reserves_every_refusal_before_visiting_an_ordinary_item() {
    let p = node_execution();
    let (h, a) = (id(), id());
    let author = RecordingAuthor::new(vec![]);
    let mut request = batch(p, h, &[a]);
    request.response_max_bytes =
        2 * wire_size::minimum_reply_capacity_refusal().unwrap() as u64 - 1;
    let err = apply_task_operations(&author, request).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(author.called().is_empty());
}
#[tokio::test]
async fn operation_waits_are_measured_from_tower_arrival_per_item() {
    let p = node_execution();
    let (h, a, b) = (id(), id(), id());
    let author = RecordingAuthor::new(vec![Accepted, Accepted]);
    let mut request = batch(p, h, &[a, b]);
    request
        .creation_header
        .as_mut()
        .unwrap()
        .query_deadline_remaining_ms = Some(9000);
    let now = Instant::now();
    let timing = TaskIngressTiming::new(now - Duration::from_secs(1), now + Duration::from_secs(5));
    request.operations[0]
        .envelope
        .as_mut()
        .unwrap()
        .max_wait_millis = 999;
    request.operations[1]
        .envelope
        .as_mut()
        .unwrap()
        .max_wait_millis = 3000;
    let response = apply_task_operations_at(&author, request, timing)
        .await
        .unwrap();
    assert_eq!(
        results(&response),
        [(h, Accepted), (a, OperationTimedOut), (b, Accepted)]
    );
    assert_eq!(author.called(), [h, b]);
    assert_eq!(
        *author.query_deadline.lock().unwrap(),
        Some(now + Duration::from_secs(8))
    );
    let calls = author.calls.lock().unwrap();
    assert_eq!(calls[0].2, now + Duration::from_secs(4));
    assert_eq!(calls[1].2, now + Duration::from_secs(2));
}
#[tokio::test]
async fn refused_creation_header_has_no_task_side_effects() {
    let p = node_execution();
    let (h, a, b) = (id(), id(), id());
    let author = RecordingAuthor::new(vec![NodeExecutionConflict]);
    let response = apply_task_operations(&author, batch(p, h, &[a, b]))
        .await
        .unwrap();
    assert_eq!(
        results(&response),
        [
            (h, NodeExecutionConflict),
            (a, NodeExecutionNotEstablished),
            (b, NodeExecutionNotEstablished)
        ]
    );
    assert_eq!(author.called(), [h]);
}
#[tokio::test]
async fn malformed_later_item_rejects_the_batch_before_header_handoff() {
    let p = node_execution();
    let mut request = batch(p, id(), &[id(), id()]);
    request.operations[1].envelope = None;
    let author = RecordingAuthor::new(vec![]);
    assert_eq!(
        apply_task_operations(&author, request)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert!(author.called().is_empty());
}
#[tokio::test]
async fn header_alone_and_all_tasks_refused_still_report_the_original_header() {
    let p = node_execution();
    let (h, a, replay) = (id(), id(), id());
    let author = RecordingAuthor::new(vec![Accepted, Idempotent, ResourceExhausted]);
    let first = apply_task_operations(&author, batch(p, h, &[]))
        .await
        .unwrap();
    assert_eq!(results(&first), [(h, Accepted)]);
    let second = apply_task_operations(&author, batch(p, replay, &[a]))
        .await
        .unwrap();
    assert_eq!(
        results(&second),
        [(replay, Idempotent), (a, ResourceExhausted)]
    );
    assert_eq!(author.called(), [h, replay, a]);
}
#[tokio::test]
async fn no_ingress_owner_means_no_header_or_task_handoff() {
    let mut author = RecordingAuthor::new(vec![]);
    author.require_owner = true;
    assert_eq!(
        apply_task_operations(&author, batch(node_execution(), id(), &[id()]))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert!(author.called().is_empty());
}
#[tokio::test]
async fn a_late_header_cannot_override_the_ingress_deadline() {
    let p = node_execution();
    let (h, a) = (id(), id());
    let author = RecordingAuthor::new(vec![]);
    let now = Instant::now();
    let response = apply_task_operations_at(
        &author,
        batch(p, h, &[a]),
        TaskIngressTiming::new(now - Duration::from_secs(1), now),
    )
    .await
    .unwrap();
    assert_eq!(
        results(&response),
        [(h, OperationTimedOut), (a, NodeExecutionNotEstablished)]
    );
    assert!(author.called().is_empty());
}
#[tokio::test]
async fn malformed_header_wait_is_rejected_before_handoff() {
    let mut request = batch(node_execution(), id(), &[]);
    request
        .creation_header
        .as_mut()
        .unwrap()
        .envelope
        .as_mut()
        .unwrap()
        .max_wait_millis = 0;
    let author = RecordingAuthor::new(vec![]);
    assert_eq!(
        apply_task_operations(&author, request)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert!(author.called().is_empty());
}
#[tokio::test]
async fn a_batch_over_the_old_item_count_fits_within_actual_byte_limits() {
    let ids = (0..41).map(|_| id()).collect::<Vec<_>>();
    let author = RecordingAuthor::new(vec![Accepted; 42]);
    let h = id();
    let response = apply_task_operations(&author, batch(node_execution(), h, &ids))
        .await
        .unwrap();
    assert_eq!(response.receipts.len(), ids.len());
    assert_eq!(
        author.called(),
        std::iter::once(h).chain(ids).collect::<Vec<_>>()
    );
}
#[tokio::test]
async fn worker_clamps_each_dispatch_lane_to_its_local_limit() {
    let mut author = RecordingAuthor::new(vec![Accepted, Accepted, Accepted]);
    author.caps = OperationWaitCaps::new(Duration::from_secs(2), Duration::from_secs(1)).unwrap();
    let p = node_execution();
    let clock = timing();
    let (h, a, b) = (id(), id(), id());
    apply_task_operations_at(&author, batch(p, h, &[a]), clock)
        .await
        .unwrap();
    apply_task_control_operations_at(&author, control(vec![release(p, b)]), clock)
        .await
        .unwrap();
    assert_eq!(author.called(), [h, a, b]);
    let calls = author.calls.lock().unwrap();
    assert_eq!(calls[0].2, clock.arrival + Duration::from_secs(2));
    assert_eq!(calls[1].2, calls[0].2);
    assert_eq!(calls[2].2, clock.arrival + Duration::from_secs(1));
}
#[test]
fn zero_is_not_a_serviceable_wait_cap() {
    assert!(OperationWaitCaps::new(Duration::ZERO, Duration::from_secs(1)).is_none());
    assert!(OperationWaitCaps::new(Duration::from_secs(1), Duration::ZERO).is_none());
}

#[tokio::test]
async fn a_partial_create_batch_keeps_every_original_decision_in_order() {
    let (header, a, b, c) = (id(), id(), id(), id());
    let mut request = batch(node_execution(), header, &[a, b, c]);
    request.operations[1]
        .envelope
        .as_mut()
        .unwrap()
        .max_wait_millis = 1;
    let author = RecordingAuthor::new(vec![Idempotent, Accepted, ResourceExhausted]);
    let now = Instant::now();
    let reply = apply_task_operations_at(
        &author,
        request,
        TaskIngressTiming::new(now - Duration::from_secs(1), now + Duration::from_secs(3)),
    )
    .await
    .unwrap();
    assert_eq!(
        results(&reply),
        [
            (header, Idempotent),
            (a, Accepted),
            (b, OperationTimedOut),
            (c, ResourceExhausted)
        ]
    );
    assert_eq!(author.called(), [header, a, c]);
}

#[tokio::test]
async fn apply_decoders_enforce_the_listener_limit_for_each_method() {
    use crate::{rpc_ingress::RpcIngressService, rpc_server::RpcIngressConfig};
    use axum::{
        body::Body,
        http::{Request, Response},
    };
    use novarocks_rpc_codec::rpc::{RpcEndpointDomain, RpcMethod};
    use prost::Message;
    use tower::ServiceExt;

    for control_lane in [false, true] {
        let (method, domain) = if control_lane {
            (
                RpcMethod::ApplyTaskControlOperations,
                RpcEndpointDomain::WorkerControl,
            )
        } else {
            (
                RpcMethod::ApplyTaskOperations,
                RpcEndpointDomain::WorkerData,
            )
        };
        let p = node_execution();
        let op = id();
        let ordinary_request = ordinary(vec![create(p, 1, op)]);
        let control_request = control(vec![release(p, op)]);
        let size = if control_lane {
            control_request.encoded_len()
        } else {
            ordinary_request.encoded_len()
        };
        let larger = RpcIngressConfig::default().ordinary_request_max_bytes + 1;
        for limit in [size - 1, size, larger] {
            let service = tower::service_fn(|request: Request<Body>| async move {
                let mut response = Response::new(tonic::body::empty_body());
                let owner = request
                    .extensions()
                    .get::<Arc<RpcIngressOwnership>>()
                    .unwrap();
                response.extensions_mut().insert(Arc::clone(owner));
                Ok::<_, std::convert::Infallible>(response)
            });
            let config = RpcIngressConfig {
                ordinary_request_max_bytes: if control_lane { larger } else { limit },
                control_request_max_bytes: if control_lane { limit } else { 1 },
                ..RpcIngressConfig::default()
            };
            let service = RpcIngressService::new(service, config, "test", false, domain);
            let request = Request::builder()
                .uri(method.contract().path)
                .body(Body::empty())
                .unwrap();
            let mut response = service.oneshot(request).await.unwrap();
            let owner = response
                .extensions_mut()
                .remove::<Arc<RpcIngressOwnership>>()
                .unwrap();
            let effective = method.limits(config.message_limits());
            assert_eq!(effective.request_max_bytes, limit);
            assert_eq!(owner.response_max_bytes(), effective.response_max_bytes);
            let author = RecordingAuthor::new(if limit >= size {
                vec![Accepted]
            } else {
                vec![]
            });
            let result = if control_lane {
                apply_task_control_operations_with_ownership_at(
                    &author,
                    control_request.clone(),
                    timing(),
                    Some(owner),
                )
                .await
            } else {
                apply_task_operations_with_ownership_at(
                    &author,
                    ordinary_request.clone(),
                    timing(),
                    Some(owner),
                )
                .await
            };
            if limit >= size {
                assert_eq!(results(&result.unwrap()), [(op, Accepted)]);
                assert_eq!(author.called(), [op]);
            } else {
                assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
                assert!(author.called().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn only_dispatchable_originals_can_backpressure_the_whole_batch() {
    use novarocks_rpc_transport::ingress::IngressRejection;
    let p = node_execution();
    let (h, a) = (id(), id());
    let mut author = RecordingAuthor::new(vec![]);
    author.pressure.creation_header = true;
    author.pressure.create = true;
    let refusal = wire_size::minimum_reply_capacity_refusal().unwrap() as u64;
    let mut request = batch(p, h, &[]);
    request.response_max_bytes = refusal - 1;
    assert_eq!(
        apply_task_operations(&author, request.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    request.response_max_bytes = refusal;
    assert_eq!(
        results(&apply_task_operations(&author, request).await.unwrap()),
        [(h, ReplyCapacityExceeded)]
    );
    let mut expired = batch(p, h, &[a]);
    expired
        .creation_header
        .as_mut()
        .unwrap()
        .envelope
        .as_mut()
        .unwrap()
        .max_wait_millis = 1;
    let now = Instant::now();
    let elapsed =
        TaskIngressTiming::new(now - Duration::from_secs(1), now + Duration::from_secs(10));
    let out = apply_task_operations_at(&author, expired, elapsed)
        .await
        .unwrap();
    assert_eq!(
        results(&out),
        [(h, OperationTimedOut), (a, NodeExecutionNotEstablished)]
    );
    let busy = apply_task_operations(&author, batch(p, h, &[]))
        .await
        .unwrap_err();
    assert_eq!(
        IngressRejection::from_status(&busy),
        Some(IngressRejection::HandoffBlocked)
    );
    author.pressure.creation_header = false;
    let busy = apply_task_operations(&author, batch(p, h, &[a]))
        .await
        .unwrap_err();
    assert_eq!(
        IngressRejection::from_status(&busy),
        Some(IngressRejection::HandoffBlocked)
    );
    let busy = apply_task_operations(&author, ordinary(vec![create(p, 1, a)]))
        .await
        .unwrap_err();
    assert_eq!(
        IngressRejection::from_status(&busy),
        Some(IngressRejection::HandoffBlocked)
    );
    assert!(author.called().is_empty());
    author
        .decisions
        .lock()
        .unwrap()
        .extend([Accepted, Accepted, Accepted]);
    let out = apply_task_control_operations(&author, control(vec![release(p, a)]))
        .await
        .unwrap();
    assert_eq!(results(&out), [(a, Accepted)]);
    author.pressure.create = false;
    author.pressure.update = true;
    let out = apply_task_operations(&author, batch(p, h, &[a]))
        .await
        .unwrap();
    assert_eq!(results(&out), [(h, Accepted), (a, Accepted)]);
    assert_eq!(author.called(), [a, h, a]);
}

#[tokio::test]
async fn handoff_pressure_after_header_preserves_the_original_receipts() {
    let (header, task) = (id(), id());
    let mut author = RecordingAuthor::new(vec![Accepted, ResourceExhausted]);
    author.block_create_after_header = true;
    assert!(!author.ingress_pressure().create);
    let response = apply_task_operations(&author, batch(node_execution(), header, &[task]))
        .await
        .unwrap();
    assert!(author.ingress_pressure().create);
    assert_eq!(
        results(&response),
        [(header, Accepted), (task, ResourceExhausted)]
    );
    assert_eq!(author.called(), [header, task]);
}
