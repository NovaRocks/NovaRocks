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

// Exercise the real channel, decoder and receipt projection with a scripted peer.
use super::*;

pub(super) struct WireFixture {
    pub(super) loopback: Loopback,
    pub(super) client: Client,
    pub(super) runtime: CoordinatorDataRuntime,
    pub(super) governed: governed_wire::GovernedWireRole,
}

pub(super) fn wire_fixture(loopback: Loopback, backend: WorkerProcessId) -> WireFixture {
    wire_fixture_with_budget(loopback, backend, TransportBudget::DEFAULT)
}
pub(super) fn wire_fixture_with_budget(
    loopback: Loopback,
    backend: WorkerProcessId,
    budget: TransportBudget,
) -> WireFixture {
    let runtime =
        CoordinatorDataRuntime::new_with_task_budget(tokio::runtime::Handle::current(), budget);
    let client = Client::for_backend(loopback.descriptor(backend), runtime.calls.clone());
    WireFixture {
        loopback,
        client,
        runtime,
        governed: governed_wire::GovernedWireRole::new(),
    }
}
#[derive(Debug, PartialEq, Eq)]
pub(super) enum FixtureFailure {
    Unsent,
    Dispatch(OperationDispatchResult),
}
pub(super) async fn projected(
    fixture: &WireFixture,
    intents: Vec<OperationIntent>,
) -> Vec<AcknowledgementProjection> {
    let _original = fixture.runtime.apply_send_port().enter().unwrap();
    let sent = intents.iter().map(SentOperation::from).collect::<Vec<_>>();
    let batch = encode_apply_batch(&intents, fixture.runtime.transport_budget()).unwrap();
    let end = batch.expires_at(tokio::time::Instant::now());
    match send_operations(&fixture.client, batch.request, end).await {
        Ok(response) => project_apply_response(&sent, &response),
        Err(FixtureFailure::Unsent) => panic!("expected the fixture to dispatch this batch"),
        Err(FixtureFailure::Dispatch(failure)) => sent
            .iter()
            .map(|s| AcknowledgementProjection {
                acknowledgement: OperationAcknowledgement::from_dispatch_result(
                    s.operation_id,
                    s.kind,
                    failure,
                    AckPayload::None,
                ),
                termination: None,
                unreadable_ack: None,
                reply_contract_violation: failure
                    == OperationDispatchResult::ApplyReplyContractViolation,
            })
            .collect(),
    }
}
pub(super) async fn submit_batch(
    fixture: &WireFixture,
    intents: Vec<OperationIntent>,
) -> Vec<OperationAcknowledgement> {
    let count = intents.len();
    let projected = projected(fixture, intents).await;
    assert_eq!(projected.len(), count);
    projected.into_iter().map(|p| p.acknowledgement).collect()
}
pub(super) async fn fixture_apply_request<T: prost::Message + Send + 'static>(
    grpc: &mut novarocks_coordinator_rpc::transport::AuthenticatedOperationTestGrpc,
    request: tonic::Request<T>,
    method: RpcMethod,
    original_count: usize,
    response_max: usize,
) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
    let reply = novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan::for_response(
        original_count,
        response_max,
    )
    .expect("the fixture retains its original request count and method limit");
    let encoding = novarocks_rpc_transport::rpc_codec::UnaryEncodingPlan::for_original_operation(
        request.get_ref().encoded_len(),
    )
    .expect("a fixture method request is nonempty");
    let path = match method {
        RpcMethod::ApplyTaskOperations => "/novarocks.WorkerService/ApplyTaskOperations",
        RpcMethod::ApplyTaskControlOperations => {
            "/novarocks.WorkerService/ApplyTaskControlOperations"
        }
        _ => unreachable!("only original Apply fixtures use this codec"),
    };
    grpc.ready()
        .await
        .map_err(|error| tonic::Status::unknown(format!("Service was not ready: {error}")))?;
    grpc.unary(
        request,
        tonic::codegen::http::uri::PathAndQuery::from_static(path),
        novarocks_rpc_transport::rpc_codec::RpcProstCodec::with_original_operation_plans(
            reply, encoding,
        ),
    )
    .await
}
pub(super) async fn send_operations(
    client: &Client,
    request: EncodedMethodRequest,
    expires_at: tokio::time::Instant,
) -> Result<proto::ApplyTaskOperationsResponse, FixtureFailure> {
    let method = match &request {
        EncodedMethodRequest::Ordinary(_) => RpcMethod::ApplyTaskOperations,
        EncodedMethodRequest::Control(_) => RpcMethod::ApplyTaskControlOperations,
    };
    let (mut grpc, acquired) = tokio::time::timeout_at(
        expires_at,
        client.operation_grpc_with_channel_identity_for_test(method),
    )
    .await
    .map_err(|_| FixtureFailure::Unsent)?
    .map_err(|error| {
        let outcome = error
            .apply_rejection()
            .map(FixtureFailure::Dispatch)
            .unwrap_or(FixtureFailure::Unsent);
        tracing::warn!(detail = %error, "task operation channel acquisition failed");
        outcome
    })?;
    let remaining = expires_at.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return Err(FixtureFailure::Unsent);
    }
    let response_max = client.method_message_limits(method).1;
    let call = async {
        match request {
            EncodedMethodRequest::Ordinary(request) => {
                let original_count =
                    request.operations.len() + usize::from(request.creation_header.is_some());
                let mut wire = tonic::Request::new(request);
                wire.set_timeout(remaining);
                let rpc =
                    fixture_apply_request(&mut grpc, wire, method, original_count, response_max);
                rpc.await
            }
            EncodedMethodRequest::Control(request) => {
                let original_count = request.operations.len();
                let mut wire = tonic::Request::new(request);
                wire.set_timeout(remaining);
                let rpc =
                    fixture_apply_request(&mut grpc, wire, method, original_count, response_max);
                rpc.await
            }
        }
    };
    let outcome = match tokio::time::timeout_at(expires_at, call).await {
        Ok(result) => result.map(tonic::Response::into_inner).map_err(|status| {
            let outcome = classify_apply_status(&status);
            tracing::warn!(
                code = ?status.code(),
                detail = status.message(),
                "task operation rpc failed"
            );
            outcome
        }),
        Err(_) => Err(OperationDispatchResult::TransportUnknown),
    };
    if matches!(outcome, Err(OperationDispatchResult::TransportUnknown)) {
        // An unknown outcome may have poisoned this stream. An old request
        // cannot evict a replacement channel already installed by another
        // attempt or by membership reconciliation.
        client.invalidate_channel_if_current(method, &acquired);
    }
    outcome.map_err(FixtureFailure::Dispatch)
}
