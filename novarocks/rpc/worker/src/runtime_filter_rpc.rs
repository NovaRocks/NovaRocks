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

//! Worker RPC ingress and response delivery for runtime filters.
#[cfg(novarocks_dev_controls)]
use novarocks_cluster_types::UniqueId;
#[cfg(novarocks_dev_controls)]
use novarocks_execution::runtime_filter::RuntimeFilterChannelId;
#[cfg(novarocks_dev_controls)]
use novarocks_execution_types::QueryId;
use novarocks_proto as proto;
#[cfg(novarocks_dev_controls)]
use novarocks_rpc_codec::lifecycle::{AttemptId, QueryExecutionId};
use novarocks_worker_execution::runtime_filter::domain::BackendAcceptStatus;
#[cfg(novarocks_dev_controls)]
use novarocks_worker_execution::runtime_filter::domain::{
    BackendEnvelopeKind, BackendIngressResult, BackendParticipantIdentity,
};
#[cfg(novarocks_dev_controls)]
use novarocks_worker_execution::runtime_filter_envelope::WorkerRpcRouteIdentity;
use novarocks_worker_execution::runtime_filter_envelope::{
    RpcFilterIngressError, WorkerRuntimeFilterEnvelopeIngress, decode_runtime_filter_delivery,
};
use std::sync::Arc;

fn into_status(source: RpcFilterIngressError) -> tonic::Status {
    tonic::Status::invalid_argument(source.to_string())
}
#[expect(
    clippy::result_large_err,
    reason = "The RPC transport adapter returns tonic status directly."
)]
#[cfg(test)]
pub fn handle_runtime_filter_envelope(
    ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
    request: proto::filter::RuntimeFilterEnvelope,
) -> Result<proto::filter::RuntimeFilterEnvelopeResponse, tonic::Status> {
    handle_runtime_filter_envelope_until(
        ingress,
        request,
        crate::task_protocol::TaskIngressTiming::test_deadline(),
    )
}

pub(crate) fn handle_runtime_filter_envelope_until(
    ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
    request: proto::filter::RuntimeFilterEnvelope,
    deadline: std::time::Instant,
) -> Result<proto::filter::RuntimeFilterEnvelopeResponse, tonic::Status> {
    let decoded = decode_runtime_filter_delivery(request).map_err(into_status)?;
    crate::rpc_ingress::check_deadline(deadline)?;
    let delivery = decoded.deliver(ingress.as_ref());
    let result = delivery.result;
    #[cfg(novarocks_dev_controls)]
    if drop_accepted_membership_response(
        ingress.as_ref(),
        &result,
        delivery.kind,
        delivery.participant.query_id(),
        delivery.participant.deployment_epoch(),
        delivery.channel_id,
        delivery.route,
    )? {
        return Err(tonic::Status::deadline_exceeded(
            "runner-owned runtime-filter task membership response dropped after Accepted",
        ));
    }
    let acked_route_identity = Some(delivery.acked_route_identity);
    let (accept_status, rejection_reason) = match result.status() {
        BackendAcceptStatus::Accepted => (
            proto::filter::RuntimeFilterAcceptStatus::Accepted,
            String::new(),
        ),
        BackendAcceptStatus::Duplicate => (
            proto::filter::RuntimeFilterAcceptStatus::Duplicate,
            String::new(),
        ),
        BackendAcceptStatus::Rejected => (
            proto::filter::RuntimeFilterAcceptStatus::Rejected,
            result
                .rejection_reason()
                .expect("rejected ingress result has a non-empty reason")
                .to_string(),
        ),
    };

    Ok(proto::filter::RuntimeFilterEnvelopeResponse {
        acked_route_identity,
        accept_status: accept_status as i32,
        rejection_reason,
    })
}

/// The test fault is deliberately claimed only after the domain owner has
/// admitted a Task membership.  The token is consumed before the error is
/// returned, so the exact retry reaches the ordinary domain dedupe owner and
/// receives its Duplicate acknowledgement.
#[cfg(novarocks_dev_controls)]
#[expect(
    clippy::result_large_err,
    reason = "The RPC transport adapter returns tonic status directly."
)]
fn drop_accepted_membership_response(
    ingress: &dyn WorkerRuntimeFilterEnvelopeIngress,
    result: &BackendIngressResult,
    kind: BackendEnvelopeKind,
    query_id: UniqueId,
    deployment_epoch: u64,
    channel_id: RuntimeFilterChannelId,
    route: WorkerRpcRouteIdentity,
) -> Result<bool, tonic::Status> {
    if kind != BackendEnvelopeKind::TaskMembership
        || result.status() != BackendAcceptStatus::Accepted
    {
        return Ok(false);
    }
    let Some(controls) = ingress.test_controls() else {
        return Ok(false);
    };
    let execution_id = runtime_filter_fault_execution_id(query_id, deployment_epoch)?;
    use novarocks_dev_controls::QueryLifecycleFaultKind::{
        RuntimeFilterContributionAckDrop, RuntimeFilterContributionAckDropRendezvous,
    };
    let claim = |kind| {
        controls
            .claim_receiver(kind, execution_id)
            .map_err(tonic::Status::failed_precondition)
    };
    if let Some(scope) = claim(RuntimeFilterContributionAckDropRendezvous)? {
        scope
            .record_hit()
            .map_err(tonic::Status::failed_precondition)?;
        let route = route
            .as_producer_instance()
            .expect("only task membership routes reach the ACK-drop rendezvous");
        if let Err(error) = ingress.arm_accepted_membership_retry_rendezvous(
            BackendParticipantIdentity::new(query_id, deployment_epoch),
            channel_id,
            route,
            scope.clone(),
        ) {
            // A hit does not establish that this still-live receiver was
            // held. Preserve that distinction even if the peer retries.
            scope
                .record_replay_exit(novarocks_dev_controls::target_binding::ReplayExit::RolledBack)
                .map_err(tonic::Status::failed_precondition)?;
            return Err(tonic::Status::failed_precondition(error));
        }
    } else if let Some(scope) = claim(RuntimeFilterContributionAckDrop)? {
        scope
            .record_hit()
            .map_err(tonic::Status::failed_precondition)?;
    } else {
        return Ok(false);
    }
    Ok(true)
}

#[cfg(novarocks_dev_controls)]
#[expect(
    clippy::result_large_err,
    reason = "The RPC transport adapter returns tonic status directly."
)]
fn runtime_filter_fault_execution_id(
    query_id: UniqueId,
    deployment_epoch: u64,
) -> Result<QueryExecutionId, tonic::Status> {
    QueryExecutionId::new(
        QueryId::new(query_id.high(), query_id.low()),
        AttemptId::new(deployment_epoch).map_err(|error| {
            tonic::Status::failed_precondition(format!(
                "runtime filter fault deployment epoch is not a valid attempt: {error}"
            ))
        })?,
    )
    .map_err(|error| {
        tonic::Status::failed_precondition(format!(
            "runtime filter fault execution identity is invalid: {error}"
        ))
    })
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod typed_ingress_failure_tests {

    use super::*;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection, SharedFailureCause};
    use novarocks_rpc_codec::runtime_filter::RpcFilterEnvelopeError;
    use std::error::Error;
    #[test]
    fn original_backend_transport_source_survives_until_wire_projection() {
        let original =
            novarocks_worker_execution::runtime_filter::domain::BackendProducerOpenMetadata::try_new(0)
                .unwrap_err();
        let expected = original.failure_fact();
        let typed = RpcFilterIngressError::Domain(SharedFailureCause::new(original));
        assert_eq!(typed.failure_fact(), expected);
        assert!(
            typed
                .source()
                .unwrap()
                .source()
                .unwrap()
                .is::<novarocks_worker_execution::runtime_filter::domain::BackendTransportError>()
        );
        let status = into_status(typed);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }
    #[test]
    fn rpc_route_and_wire_shape_are_authored_before_transport_status() {
        let original = RpcFilterEnvelopeError::DigestWidth;
        let typed = RpcFilterIngressError::from(original);
        assert_eq!(typed.failure_fact(), original.failure_fact());
        assert_eq!(typed.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(
            into_status(typed).message(),
            "runtime filter schema digest must be exactly 32 bytes"
        );
    }
}
