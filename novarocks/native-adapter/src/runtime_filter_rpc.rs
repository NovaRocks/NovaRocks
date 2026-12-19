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
use novarocks_worker::runtime_filter::domain::BackendAcceptStatus;
#[cfg(novarocks_dev_controls)]
use novarocks_worker::runtime_filter::domain::{
    BackendEnvelopeKind, BackendIngressResult, BackendParticipantIdentity,
};
#[cfg(novarocks_dev_controls)]
use novarocks_worker_execution::runtime_filter_envelope::WorkerRpcRouteIdentity;
use novarocks_worker_execution::runtime_filter_envelope::{
    RpcFilterIngressError, WorkerRuntimeFilterEnvelopeIngress, deliver_runtime_filter_envelope,
};
use std::sync::Arc;

fn into_status(source: RpcFilterIngressError) -> tonic::Status {
    tonic::Status::invalid_argument(source.to_string())
}
#[expect(
    clippy::result_large_err,
    reason = "The RPC transport adapter returns tonic status directly."
)]
pub fn handle_runtime_filter_envelope(
    ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
    request: proto::filter::RuntimeFilterEnvelope,
) -> Result<proto::filter::RuntimeFilterEnvelopeResponse, tonic::Status> {
    let delivery =
        deliver_runtime_filter_envelope(Arc::clone(&ingress), request).map_err(into_status)?;
    let result = delivery.result;
    #[cfg(novarocks_dev_controls)]
    if drop_accepted_contribution_response(
        ingress.as_ref(),
        &result,
        delivery.kind,
        delivery.participant.query_id(),
        delivery.participant.deployment_epoch(),
        delivery.channel_id,
        delivery.route,
    )? {
        return Err(tonic::Status::deadline_exceeded(
            "runner-owned runtime-filter contribution response dropped after Accepted",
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
/// admitted a Contribution.  The token is consumed before the error is
/// returned, so the exact retry reaches the ordinary domain dedupe owner and
/// receives its Duplicate acknowledgement.
#[cfg(novarocks_dev_controls)]
#[expect(
    clippy::result_large_err,
    reason = "The RPC transport adapter returns tonic status directly."
)]
fn drop_accepted_contribution_response(
    ingress: &dyn WorkerRuntimeFilterEnvelopeIngress,
    result: &BackendIngressResult,
    kind: BackendEnvelopeKind,
    query_id: UniqueId,
    deployment_epoch: u64,
    channel_id: RuntimeFilterChannelId,
    route: WorkerRpcRouteIdentity,
) -> Result<bool, tonic::Status> {
    if kind != BackendEnvelopeKind::Contribution || result.status() != BackendAcceptStatus::Accepted
    {
        return Ok(false);
    }
    let Some(controls) = ingress.test_controls() else {
        return Ok(false);
    };
    let execution_id = runtime_filter_fault_execution_id(query_id, deployment_epoch)?;
    let (scope,rendezvous)=if let Some(scope)=controls.claim_receiver(novarocks_dev_controls::QueryLifecycleFaultKind::RuntimeFilterContributionAckDropRendezvous,execution_id).map_err(tonic::Status::failed_precondition)?{(scope,true)}else{
        let Some(scope)=controls.claim_receiver(novarocks_dev_controls::QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,execution_id).map_err(tonic::Status::failed_precondition)? else{return Ok(false);};
        (scope,false)
    };
    scope
        .record_hit()
        .map_err(tonic::Status::failed_precondition)?;
    if rendezvous {
        ingress
            .arm_accepted_contribution_retry_rendezvous(
                BackendParticipantIdentity::new(query_id, deployment_epoch),
                channel_id,
                match route {
                    WorkerRpcRouteIdentity::Contribution(route) => route,
                    _ => unreachable!("only contribution routes reach the ACK-drop rendezvous"),
                },
                scope,
            )
            .map_err(tonic::Status::failed_precondition)?;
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
mod tests {
    use std::sync::{Arc, Mutex};

    use tonic::Code;

    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime_filter::{
        PartitionId, RuntimeFilterBindingId as BindingId, RuntimeFilterChannelId as ChannelId,
    };
    use novarocks_proto as proto;

    use novarocks_worker::runtime_filter::domain::{
        BackendAcceptStatus as RuntimeFilterAcceptStatus,
        BackendEnvelopeKind as RuntimeFilterEnvelopeKind,
        BackendIngressResult as RuntimeFilterIngressResult, BackendParticipantIdentity,
        BackendProducerOpenMetadata, BackendRouteEdgeId as RouteEdgeId,
        BackendTransportSequence as ProducerSequence,
    };

    use super::handle_runtime_filter_envelope;
    #[cfg(novarocks_dev_controls)]
    use super::{drop_accepted_contribution_response, runtime_filter_fault_execution_id};
    use novarocks_worker_execution::runtime_filter_envelope::{
        WorkerRpcContributionRouteIdentity, WorkerRpcRouteIdentity,
        WorkerRuntimeFilterEnvelope as RuntimeFilterEnvelope,
        WorkerRuntimeFilterEnvelopeIngress as RuntimeFilterEnvelopeIngress,
        decode_runtime_filter_envelope_response, encode_runtime_filter_envelope,
        runtime_filter_envelope_encoded_len,
    };

    /// Owner-local wire length oracle: generated Prost encoding and actual
    /// encoded bytes, with real field presence and delimiter transitions. This
    /// short isolated test owns no runtime, service, or lifecycle controller.
    #[test]
    fn runtime_filter_exact_borrowed_payload_length_matches_the_original_wire_author() {
        use prost::Message;
        use proto::filter::RuntimeFilterEnvelopeKind as Kind;
        for kind in [
            Kind::Contribution,
            Kind::Artifact,
            Kind::FinalArtifact,
            Kind::ProducerUnavailable,
            Kind::Unavailable,
            Kind::DegradedLogical,
            Kind::ProducerClosed,
            Kind::CompletedWithoutArtifact,
        ] {
            let mut wire = valid_wire_envelope(kind);
            let lengths: &[usize] = if wire.payload.is_empty() {
                &[0]
            } else {
                &[1, 127, 128, 16383, 16384]
            };
            for len in lengths {
                wire.payload = vec![0xA5; *len];
                let ingress =
                    Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
                handle_runtime_filter_envelope(ingress.clone(), wire.clone()).unwrap();
                let envelope = ingress.take().pop().unwrap();
                let pointer = envelope.payload().as_ptr();
                let encoded = encode_runtime_filter_envelope(&envelope);
                assert_eq!(encoded, wire);
                let exact = runtime_filter_envelope_encoded_len(&envelope).unwrap();
                assert_eq!(exact, encoded.encoded_len());
                assert_eq!(exact, encoded.encode_to_vec().len());
                assert_eq!(envelope.payload().as_ptr(), pointer);
            }
        }
    }

    #[derive(Debug)]
    struct RecordingIngress {
        envelopes: Mutex<Vec<RuntimeFilterEnvelope>>,
        result: RuntimeFilterIngressResult,
    }

    impl RecordingIngress {
        fn new(result: RuntimeFilterIngressResult) -> Self {
            Self {
                envelopes: Mutex::new(Vec::new()),
                result,
            }
        }

        fn take(&self) -> Vec<RuntimeFilterEnvelope> {
            std::mem::take(&mut *self.envelopes.lock().unwrap())
        }

        fn is_empty(&self) -> bool {
            self.envelopes.lock().unwrap().is_empty()
        }
    }

    impl RuntimeFilterEnvelopeIngress for RecordingIngress {
        fn accept(&self, envelope: RuntimeFilterEnvelope) -> RuntimeFilterIngressResult {
            self.envelopes.lock().unwrap().push(envelope);
            self.result.clone()
        }
    }

    fn contribution_route() -> proto::filter::RuntimeFilterRouteIdentity {
        proto::filter::RuntimeFilterRouteIdentity {
            value: Some(
                proto::filter::runtime_filter_route_identity::Value::Contribution(
                    proto::filter::RuntimeFilterContributionRouteIdentity {
                        producer_binding_id: 17,
                        task_key: Some(proto::common::UniqueId { hi: 18, lo: 19 }),
                        partition_id: 20,
                        sequence: 21,
                    },
                ),
            ),
        }
    }

    fn delivery_route() -> proto::filter::RuntimeFilterRouteIdentity {
        proto::filter::RuntimeFilterRouteIdentity {
            value: Some(
                proto::filter::runtime_filter_route_identity::Value::Delivery(
                    proto::filter::RuntimeFilterDeliveryRouteIdentity {
                        route_edge_id: 22,
                        sequence: 23,
                    },
                ),
            ),
        }
    }

    fn producer_instance_route() -> proto::filter::RuntimeFilterRouteIdentity {
        proto::filter::RuntimeFilterRouteIdentity {
            value: Some(
                proto::filter::runtime_filter_route_identity::Value::ProducerInstance(
                    proto::filter::RuntimeFilterProducerInstanceRouteIdentity {
                        producer_binding_id: 17,
                        task_key: Some(proto::common::UniqueId { hi: 18, lo: 19 }),
                    },
                ),
            ),
        }
    }

    fn valid_wire_envelope(
        kind: proto::filter::RuntimeFilterEnvelopeKind,
    ) -> proto::filter::RuntimeFilterEnvelope {
        let (route_identity, payload, producer_open) = match kind {
            proto::filter::RuntimeFilterEnvelopeKind::Contribution => (
                contribution_route(),
                b"contribution".to_vec(),
                Some(proto::filter::RuntimeFilterProducerOpenMetadata {
                    local_partition_count: 24,
                }),
            ),
            proto::filter::RuntimeFilterEnvelopeKind::Artifact => {
                (delivery_route(), b"artifact".to_vec(), None)
            }
            proto::filter::RuntimeFilterEnvelopeKind::FinalArtifact => {
                (delivery_route(), b"final-artifact".to_vec(), None)
            }
            proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed => (
                contribution_route(),
                Vec::new(),
                Some(proto::filter::RuntimeFilterProducerOpenMetadata {
                    local_partition_count: 24,
                }),
            ),
            proto::filter::RuntimeFilterEnvelopeKind::ProducerUnavailable => (
                producer_instance_route(),
                b"producer-unavailable".to_vec(),
                None,
            ),
            proto::filter::RuntimeFilterEnvelopeKind::Unavailable => {
                (delivery_route(), b"unavailable".to_vec(), None)
            }
            proto::filter::RuntimeFilterEnvelopeKind::Ack => {
                (contribution_route(), Vec::new(), None)
            }
            proto::filter::RuntimeFilterEnvelopeKind::CompletedWithoutArtifact => {
                (delivery_route(), Vec::new(), None)
            }
            proto::filter::RuntimeFilterEnvelopeKind::DegradedLogical => {
                (delivery_route(), b"degraded-logical".to_vec(), None)
            }
            proto::filter::RuntimeFilterEnvelopeKind::Unspecified => {
                panic!("unspecified kind is not a valid fixture")
            }
        };
        proto::filter::RuntimeFilterEnvelope {
            kind: kind as i32,
            query_id: Some(proto::common::UniqueId { hi: 11, lo: 12 }),
            channel_id: 13,
            deployment_epoch: 14,
            route_identity: Some(route_identity),
            schema_digest: vec![15; 32],
            payload,
            producer_open,
        }
    }

    #[test]
    fn all_valid_kinds_reach_ingress_with_exact_domain_values() {
        let cases = [
            (
                proto::filter::RuntimeFilterEnvelopeKind::Contribution,
                RuntimeFilterEnvelopeKind::Contribution,
                b"contribution".as_slice(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::Artifact,
                RuntimeFilterEnvelopeKind::Artifact,
                b"artifact".as_slice(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::FinalArtifact,
                RuntimeFilterEnvelopeKind::FinalArtifact,
                b"final-artifact".as_slice(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed,
                RuntimeFilterEnvelopeKind::ProducerClosed,
                b"".as_slice(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::ProducerUnavailable,
                RuntimeFilterEnvelopeKind::ProducerUnavailable,
                b"producer-unavailable".as_slice(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::Unavailable,
                RuntimeFilterEnvelopeKind::Unavailable,
                b"unavailable".as_slice(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::CompletedWithoutArtifact,
                RuntimeFilterEnvelopeKind::CompletedWithoutArtifact,
                b"".as_slice(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::DegradedLogical,
                RuntimeFilterEnvelopeKind::DegradedLogical,
                b"degraded-logical".as_slice(),
            ),
            // Ack is intentionally excluded: RFD-4/M3 requires an Ack envelope to
            // carry an accept status (`RuntimeFilterEnvelope::accept_status`), and
            // this wire message has no field to source one from, so it can no
            // longer reach ingress as "valid" through this generic decode path.
            // See `ack_kind_is_rejected_for_missing_wire_accept_status` below.
        ];

        for (wire_kind, domain_kind, expected_payload) in cases {
            let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
            handle_runtime_filter_envelope(ingress.clone(), valid_wire_envelope(wire_kind))
                .unwrap();

            let envelopes = ingress.take();
            assert_eq!(envelopes.len(), 1);
            let envelope = &envelopes[0];
            assert_eq!(envelope.kind(), domain_kind);
            assert_eq!(envelope.query_id(), UniqueId::new(11, 12));
            assert_eq!(envelope.channel_id(), ChannelId::new(13));
            assert_eq!(envelope.deployment_epoch(), 14);
            assert_eq!(envelope.schema_digest(), &[15; 32]);
            assert_eq!(envelope.payload(), expected_payload);

            match domain_kind {
                RuntimeFilterEnvelopeKind::Contribution
                | RuntimeFilterEnvelopeKind::ProducerClosed
                | RuntimeFilterEnvelopeKind::Ack => {
                    let identity = envelope
                        .route_identity()
                        .as_contribution()
                        .expect("contribution identity");
                    assert_eq!(identity.producer_binding_id(), BindingId::new(17));
                    assert_eq!(identity.task_key(), UniqueId::new(18, 19));
                    assert_eq!(identity.partition_id(), PartitionId::new(20));
                    assert_eq!(identity.sequence(), ProducerSequence::new(21));
                }
                RuntimeFilterEnvelopeKind::ProducerUnavailable => {
                    let identity = envelope
                        .route_identity()
                        .as_producer_instance()
                        .expect("producer-instance identity");
                    assert_eq!(identity.producer_binding_id(), BindingId::new(17));
                    assert_eq!(identity.task_key(), UniqueId::new(18, 19));
                }
                RuntimeFilterEnvelopeKind::Artifact
                | RuntimeFilterEnvelopeKind::FinalArtifact
                | RuntimeFilterEnvelopeKind::Unavailable
                | RuntimeFilterEnvelopeKind::CompletedWithoutArtifact
                | RuntimeFilterEnvelopeKind::DegradedLogical => {
                    let identity = envelope
                        .route_identity()
                        .as_delivery()
                        .expect("delivery identity");
                    assert_eq!(identity.route_edge_id(), RouteEdgeId::new(22));
                    assert_eq!(identity.sequence(), ProducerSequence::new(23));
                }
            }
        }
    }

    #[test]
    fn ack_kind_is_rejected_for_missing_wire_accept_status() {
        // `valid_wire_envelope` builds an otherwise well-formed Ack wire envelope, but
        // this wire message has no field to carry the accept status that RFD-4/M3
        // requires domain-side (`RuntimeFilterEnvelope::accept_status`). The adapter
        // always decodes a bare Ack with no accept status, so it is now unconditionally
        // rejected before it ever reaches ingress.
        let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
        let error = handle_runtime_filter_envelope(
            ingress.clone(),
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Ack),
        )
        .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(
            error.message(),
            "runtime filter envelope kind Ack requires an accept status"
        );
        assert!(ingress.is_empty());
    }

    #[test]
    fn unknown_proto_envelope_kind_is_rejected_before_ingress() {
        let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.kind = i32::MAX;

        let error = handle_runtime_filter_envelope(ingress.clone(), request).unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(error.message(), "runtime filter envelope kind is unknown");
        assert!(ingress.is_empty());
    }

    #[test]
    fn partial_unique_ids_reach_ingress_as_exact_domain_values() {
        let cases = [
            (UniqueId::new(0, 29), UniqueId::new(18, 19)),
            (UniqueId::new(31, 0), UniqueId::new(18, 19)),
            (UniqueId::new(11, 12), UniqueId::new(0, 37)),
            (UniqueId::new(11, 12), UniqueId::new(41, 0)),
        ];

        for (query_id, task_key) in cases {
            let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
            let mut request =
                valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
            request.query_id = Some(proto::common::UniqueId {
                hi: query_id.high(),
                lo: query_id.low(),
            });
            let Some(proto::filter::runtime_filter_route_identity::Value::Contribution(identity)) =
                request.route_identity.as_mut().unwrap().value.as_mut()
            else {
                unreachable!()
            };
            identity.task_key = Some(proto::common::UniqueId {
                hi: task_key.high(),
                lo: task_key.low(),
            });

            let response = handle_runtime_filter_envelope(ingress.clone(), request).unwrap();
            assert_eq!(
                response.accept_status,
                proto::filter::RuntimeFilterAcceptStatus::Accepted as i32
            );

            let envelopes = ingress.take();
            assert_eq!(envelopes.len(), 1);
            let envelope = &envelopes[0];
            assert_eq!(envelope.query_id(), query_id);
            let identity = envelope
                .route_identity()
                .as_contribution()
                .expect("contribution identity");
            assert_eq!(identity.task_key(), task_key);
        }
    }

    #[test]
    fn zero_based_contribution_coordinates_reach_ingress_unchanged() {
        for kind in [
            proto::filter::RuntimeFilterEnvelopeKind::Contribution,
            proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed,
        ] {
            let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
            let mut request = valid_wire_envelope(kind);
            let Some(proto::filter::runtime_filter_route_identity::Value::Contribution(identity)) =
                request.route_identity.as_mut().unwrap().value.as_mut()
            else {
                unreachable!()
            };
            identity.partition_id = 0;
            identity.sequence = 0;

            handle_runtime_filter_envelope(ingress.clone(), request).unwrap();

            let envelopes = ingress.take();
            assert_eq!(envelopes.len(), 1);
            let identity = envelopes[0]
                .route_identity()
                .as_contribution()
                .expect("contribution identity");
            assert_eq!(identity.partition_id(), PartitionId::new(0));
            assert_eq!(identity.sequence(), ProducerSequence::new(0));
        }
    }

    #[test]
    fn adapter_rejects_missing_zero_and_forbidden_open_metadata_before_ingress() {
        let mut malformed = Vec::new();
        for kind in [
            proto::filter::RuntimeFilterEnvelopeKind::Contribution,
            proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed,
        ] {
            let mut missing = valid_wire_envelope(kind);
            missing.producer_open = None;
            malformed.push(missing);

            let mut zero = valid_wire_envelope(kind);
            zero.producer_open = Some(proto::filter::RuntimeFilterProducerOpenMetadata {
                local_partition_count: 0,
            });
            malformed.push(zero);
        }
        for kind in [
            proto::filter::RuntimeFilterEnvelopeKind::Artifact,
            proto::filter::RuntimeFilterEnvelopeKind::Unavailable,
            proto::filter::RuntimeFilterEnvelopeKind::Ack,
        ] {
            let mut forbidden = valid_wire_envelope(kind);
            forbidden.producer_open = Some(proto::filter::RuntimeFilterProducerOpenMetadata {
                local_partition_count: 24,
            });
            malformed.push(forbidden);
        }

        for request in malformed {
            let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
            let result = handle_runtime_filter_envelope(ingress.clone(), request);
            assert!(
                result.is_err(),
                "invalid producer-open metadata must be rejected"
            );
            assert_eq!(result.unwrap_err().code(), Code::InvalidArgument);
            assert!(ingress.is_empty());
        }
    }

    #[test]
    fn forbidden_producer_open_presence_precedes_zero_count_validation() {
        for kind in [
            proto::filter::RuntimeFilterEnvelopeKind::Artifact,
            proto::filter::RuntimeFilterEnvelopeKind::Unavailable,
            proto::filter::RuntimeFilterEnvelopeKind::Ack,
        ] {
            let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
            let mut request = valid_wire_envelope(kind);
            request.producer_open = Some(proto::filter::RuntimeFilterProducerOpenMetadata {
                local_partition_count: 0,
            });

            let error = handle_runtime_filter_envelope(ingress.clone(), request).unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument);
            assert_eq!(
                error.message(),
                format!(
                    "runtime filter envelope kind {:?} forbids producer-open metadata",
                    match kind {
                        proto::filter::RuntimeFilterEnvelopeKind::Artifact =>
                            RuntimeFilterEnvelopeKind::Artifact,
                        proto::filter::RuntimeFilterEnvelopeKind::Unavailable =>
                            RuntimeFilterEnvelopeKind::Unavailable,
                        proto::filter::RuntimeFilterEnvelopeKind::Ack =>
                            RuntimeFilterEnvelopeKind::Ack,
                        _ => unreachable!(),
                    }
                )
            );
            assert!(ingress.is_empty());
        }
    }

    #[test]
    fn adapter_preserves_exact_count_for_contribution_and_closed() {
        for (kind, local_partition_count) in [
            (proto::filter::RuntimeFilterEnvelopeKind::Contribution, 37),
            (
                proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed,
                u32::MAX,
            ),
        ] {
            let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
            let mut request = valid_wire_envelope(kind);
            request.producer_open = Some(proto::filter::RuntimeFilterProducerOpenMetadata {
                local_partition_count,
            });

            handle_runtime_filter_envelope(ingress.clone(), request).unwrap();
            let envelopes = ingress.take();
            assert_eq!(envelopes.len(), 1);
            assert_eq!(
                envelopes[0]
                    .producer_open()
                    .map(|metadata| metadata.local_partition_count().get()),
                Some(local_partition_count)
            );
        }
    }

    #[test]
    fn ingress_results_map_exactly_and_echo_validated_route() {
        let cases = [
            (
                RuntimeFilterIngressResult::accepted(),
                proto::filter::RuntimeFilterAcceptStatus::Accepted,
                "",
            ),
            (
                RuntimeFilterIngressResult::duplicate(),
                proto::filter::RuntimeFilterAcceptStatus::Duplicate,
                "",
            ),
            (
                RuntimeFilterIngressResult::rejected("not authorized").unwrap(),
                proto::filter::RuntimeFilterAcceptStatus::Rejected,
                "not authorized",
            ),
        ];

        for (result, expected_status, expected_reason) in cases {
            let ingress = Arc::new(RecordingIngress::new(result));
            let request =
                valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
            let expected_route = request.route_identity;
            let response = handle_runtime_filter_envelope(ingress.clone(), request).unwrap();

            assert_eq!(response.accept_status, expected_status as i32);
            assert_eq!(response.rejection_reason, expected_reason);
            assert_eq!(response.acked_route_identity, expected_route);
            assert_eq!(ingress.take().len(), 1);
        }
    }

    #[cfg(novarocks_dev_controls)]
    #[test]
    fn contribution_ack_drop_fault_never_claims_non_accepted_or_non_contribution_results() {
        let query_id = UniqueId::new(11, 12);
        for (result, kind) in [
            (
                RuntimeFilterIngressResult::duplicate(),
                RuntimeFilterEnvelopeKind::Contribution,
            ),
            (
                RuntimeFilterIngressResult::rejected("rejected").unwrap(),
                RuntimeFilterEnvelopeKind::Contribution,
            ),
            (
                RuntimeFilterIngressResult::accepted(),
                RuntimeFilterEnvelopeKind::Artifact,
            ),
        ] {
            let ingress = RecordingIngress::new(RuntimeFilterIngressResult::accepted());
            assert!(
                !drop_accepted_contribution_response(
                    &ingress,
                    &result,
                    kind,
                    query_id,
                    14,
                    ChannelId::new(13),
                    novarocks_rpc_codec::runtime_filter::decode_route_identity(
                        &contribution_route()
                    )
                    .expect("valid contribution route")
                    .into(),
                )
                .expect("ineligible runtime-filter response cannot claim a fault"),
                "only accepted Contribution responses may consume the fault token"
            );
        }
    }

    #[cfg(novarocks_dev_controls)]
    #[test]
    fn contribution_ack_drop_fault_uses_the_backend_query_and_attempt_identity() {
        let execution_id = runtime_filter_fault_execution_id(UniqueId::new(11, 12), 14)
            .expect("positive deployment epoch is an attempt id");
        assert_eq!(execution_id.query_id().high(), 11);
        assert_eq!(execution_id.query_id().low(), 12);
        assert_eq!(execution_id.attempt_id().get(), 14);
    }

    #[test]
    fn backend_rpc_envelope_preserves_the_frozen_wire_fields() {
        let envelope = RuntimeFilterEnvelope::new(
            RuntimeFilterEnvelopeKind::Contribution,
            BackendParticipantIdentity::new(UniqueId::new(11, 12), 14),
            ChannelId::new(13),
            WorkerRpcRouteIdentity::contribution(WorkerRpcContributionRouteIdentity::new(
                BindingId::new(17),
                UniqueId::new(18, 19),
                PartitionId::new(20),
                ProducerSequence::new(21),
            )),
            Some(BackendProducerOpenMetadata::try_new(24).unwrap()),
            None,
            [15; 32],
            b"contribution".as_slice(),
        )
        .unwrap();

        assert_eq!(
            encode_runtime_filter_envelope(&envelope),
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution)
        );
    }

    #[test]
    fn ack_response_decode_preserves_route_and_accept_disposition() {
        for (status, reason, expected) in [
            (
                proto::filter::RuntimeFilterAcceptStatus::Accepted,
                "",
                RuntimeFilterAcceptStatus::Accepted,
            ),
            (
                proto::filter::RuntimeFilterAcceptStatus::Duplicate,
                "",
                RuntimeFilterAcceptStatus::Duplicate,
            ),
            (
                proto::filter::RuntimeFilterAcceptStatus::Rejected,
                "rejected by route authority",
                RuntimeFilterAcceptStatus::Rejected,
            ),
        ] {
            let (route, decoded) = decode_runtime_filter_envelope_response(
                proto::filter::RuntimeFilterEnvelopeResponse {
                    acked_route_identity: Some(contribution_route()),
                    accept_status: status as i32,
                    rejection_reason: reason.to_string(),
                },
            )
            .unwrap();
            assert_eq!(decoded, expected);
            assert!(route.as_contribution().is_some());
        }
    }

    #[test]
    fn malformed_wire_is_invalid_argument_and_never_reaches_ingress() {
        let mut malformed = Vec::new();

        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.kind = proto::filter::RuntimeFilterEnvelopeKind::Unspecified as i32;
        malformed.push(request);
        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.kind = 99;
        malformed.push(request);

        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.query_id = None;
        malformed.push(request);
        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.query_id = Some(proto::common::UniqueId { hi: 0, lo: 0 });
        malformed.push(request);
        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.channel_id = 0;
        malformed.push(request);
        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.deployment_epoch = 0;
        malformed.push(request);

        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.route_identity = None;
        malformed.push(request);
        let mut request =
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
        request.route_identity = Some(proto::filter::RuntimeFilterRouteIdentity { value: None });
        malformed.push(request);

        for mutate in [
            |identity: &mut proto::filter::RuntimeFilterContributionRouteIdentity| {
                identity.producer_binding_id = 0
            },
            |identity: &mut proto::filter::RuntimeFilterContributionRouteIdentity| {
                identity.task_key = None
            },
            |identity: &mut proto::filter::RuntimeFilterContributionRouteIdentity| {
                identity.task_key = Some(proto::common::UniqueId { hi: 0, lo: 0 })
            },
        ] {
            let mut request =
                valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
            let Some(proto::filter::runtime_filter_route_identity::Value::Contribution(identity)) =
                request.route_identity.as_mut().unwrap().value.as_mut()
            else {
                unreachable!()
            };
            mutate(identity);
            malformed.push(request);
        }

        for mutate in [
            |identity: &mut proto::filter::RuntimeFilterDeliveryRouteIdentity| {
                identity.route_edge_id = 0
            },
            |identity: &mut proto::filter::RuntimeFilterDeliveryRouteIdentity| {
                identity.sequence = 0
            },
        ] {
            let mut request =
                valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Artifact);
            let Some(proto::filter::runtime_filter_route_identity::Value::Delivery(identity)) =
                request.route_identity.as_mut().unwrap().value.as_mut()
            else {
                unreachable!()
            };
            mutate(identity);
            malformed.push(request);
        }

        for (kind, wrong_route) in [
            (
                proto::filter::RuntimeFilterEnvelopeKind::Contribution,
                delivery_route(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::Artifact,
                contribution_route(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed,
                delivery_route(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::Unavailable,
                contribution_route(),
            ),
        ] {
            let mut request = valid_wire_envelope(kind);
            request.route_identity = Some(wrong_route);
            malformed.push(request);
        }

        for digest_len in [0, 31, 33] {
            let mut request =
                valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution);
            request.schema_digest = vec![15; digest_len];
            malformed.push(request);
        }

        for (kind, payload) in [
            (
                proto::filter::RuntimeFilterEnvelopeKind::Contribution,
                Vec::new(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::Artifact,
                Vec::new(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed,
                b"unexpected".to_vec(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::Unavailable,
                Vec::new(),
            ),
            (
                proto::filter::RuntimeFilterEnvelopeKind::Ack,
                b"unexpected".to_vec(),
            ),
        ] {
            let mut request = valid_wire_envelope(kind);
            request.payload = payload;
            malformed.push(request);
        }

        assert_eq!(malformed.len(), 25);
        for request in malformed {
            let ingress = Arc::new(RecordingIngress::new(RuntimeFilterIngressResult::accepted()));
            let error = handle_runtime_filter_envelope(ingress.clone(), request).unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{error}");
            assert!(ingress.is_empty());
        }
    }

    #[test]
    fn domain_rejection_is_not_a_tonic_error() {
        let ingress = Arc::new(RecordingIngress::new(
            RuntimeFilterIngressResult::rejected("semantic rejection").unwrap(),
        ));
        // Any kind that reaches ingress exercises this mapping; Contribution is used
        // here (rather than Ack) because it does not require a wire-sourced accept
        // status to be well-formed.
        let response = handle_runtime_filter_envelope(
            ingress,
            valid_wire_envelope(proto::filter::RuntimeFilterEnvelopeKind::Contribution),
        )
        .expect("domain rejection must produce a response");

        assert_eq!(
            response.accept_status,
            proto::filter::RuntimeFilterAcceptStatus::Rejected as i32
        );
        assert_eq!(response.rejection_reason, "semantic rejection");
    }
}

#[cfg(test)]
mod typed_ingress_failure_tests {

    use super::*;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection, SharedFailureCause};
    use novarocks_rpc_codec::runtime_filter::RpcFilterEnvelopeError;
    use std::error::Error;
    #[test]
    fn original_backend_transport_source_survives_until_wire_projection() {
        let original =
            novarocks_worker::runtime_filter::domain::BackendProducerOpenMetadata::try_new(0)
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
                .is::<novarocks_worker::runtime_filter::domain::BackendTransportError>()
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
