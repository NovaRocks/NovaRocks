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

//! Worker-owned runtime-filter ingress verdicts after runtime route decoding.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::DataType;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    CanonicalContributionBytes, LiveTerminal, PartitionId, ProducerSequence,
    RuntimeFilterBindingId, RuntimeFilterChannelId, RuntimeFilterContribution,
    RuntimeFilterContributionKind, RuntimeFilterExecutionContract, RuntimeFilterMembershipSchema,
    RuntimeFilterNullSemantics, RuntimeFilterProducerKind, RuntimeFilterProducerOpenRequest,
    RuntimeFilterSnapshot, RuntimeFilterSubmitOutcome, UnavailableReason,
};
use sha2::{Digest, Sha256};

use super::artifact_query::{WorkerMembershipQuery, WorkerOrderedQuery};
use super::codec::{artifact as artifact_codec, producer as producer_codec};
use super::domain::{
    BackendChannelIdentity, BackendConsumerDelivery, BackendDeliveryAdmission,
    BackendDeliveryPreparation, BackendDeliveryRouteIdentity, BackendEnvelopeKind,
    BackendIngressDedupe, BackendIngressResult, BackendParticipantIdentity,
    BackendParticipantInstall, BackendProducerStreamIdentity, BackendRouteEdgeId, BackendRouteRole,
    BackendTransportSequence, WorkerRuntimeFilterEvent, WorkerRuntimeFilterEventObserver,
    WorkerRuntimeFilterSession,
};
use super::observation::RuntimeFilterObservationEmitter;
use super::participant::RuntimeFilterMemoryDelivery;
use novarocks_execution::runtime_filter::RuntimeFilterQuery;

const DELIVERY_REJECTION: &str = "runtime filter ingress rejected [artifact-delivery]: delivery violates the installed artifact contract";
const WORK_PUBLICATION_REJECTION: &str = "runtime filter ingress rejected [work-publication]: the installed sender Work refused retained delivery";

struct DeliveryReservation<'a> {
    dedupe: &'a BackendIngressDedupe,
    route: BackendDeliveryRouteIdentity,
    version: Option<novarocks_execution::runtime_filter::LogicalVersion>,
    committed: bool,
}

impl Drop for DeliveryReservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.dedupe.abort_delivery(self.route, self.version);
        }
    }
}

/// Exact delivery route recovered from the RPC envelope. It deliberately
/// lacks a consumer binding: that binding is resolved only from Worker-owned
/// installed consumer state.
pub struct DeliveryIngressRoute {
    channel_id: RuntimeFilterChannelId,
    route_edge_id: BackendRouteEdgeId,
    sequence: BackendTransportSequence,
}

impl DeliveryIngressRoute {
    pub const fn new(
        channel_id: RuntimeFilterChannelId,
        route_edge_id: BackendRouteEdgeId,
        sequence: BackendTransportSequence,
    ) -> Self {
        Self {
            channel_id,
            route_edge_id,
            sequence,
        }
    }
}

/// Decoded artifact-delivery facts whose contract interpretation belongs to Worker.
pub struct DeliveryIngressFrame<'a> {
    kind: BackendEnvelopeKind,
    schema_digest: [u8; 32],
    payload: &'a [u8],
}

impl<'a> DeliveryIngressFrame<'a> {
    pub const fn new(
        kind: BackendEnvelopeKind,
        schema_digest: [u8; 32],
        payload: &'a [u8],
    ) -> Self {
        Self {
            kind,
            schema_digest,
            payload,
        }
    }
}

/// Applies a decoded artifact-delivery frame against Worker-owned consumer state.
pub fn dispatch_delivery_frame(
    install: &BackendParticipantInstall,
    consumer_sessions: &BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
    delivery_dedupe: &BackendIngressDedupe,
    memory_delivery: Option<&RuntimeFilterMemoryDelivery>,
    route: DeliveryIngressRoute,
    frame: DeliveryIngressFrame<'_>,
) -> BackendIngressResult {
    let Ok(edge) =
        install
            .routing()
            .authorize_delivery(route.channel_id, route.route_edge_id, frame.kind)
    else {
        return rejected(
            "runtime filter ingress rejected [artifact-delivery]: route is not authorized for this delivery",
        );
    };
    let unowned = || {
        rejected(
            "runtime filter ingress rejected [artifact-delivery]: no installed consumer owns this route",
        )
    };
    let BackendRouteRole::Consumer(binding_id) = edge.target().role() else {
        return unowned();
    };
    let Some(session) = consumer_sessions.get(&binding_id) else {
        return unowned();
    };
    if session.channel().channel_id() != route.channel_id {
        return rejected(
            "runtime filter ingress rejected [artifact-delivery]: route resolves to a different channel",
        );
    }
    let Some(consumer) = session.channel().consumers().get(&binding_id) else {
        return unowned();
    };
    if !consumer.route_edge_ids().contains(&route.route_edge_id) {
        return unowned();
    }
    let terminal = match frame.kind {
        BackendEnvelopeKind::FinalArtifact => Some(LiveTerminal::Completed),
        BackendEnvelopeKind::CompletedWithoutArtifact => {
            Some(LiveTerminal::CompletedWithoutArtifact)
        }
        _ => None,
    };
    let delivery_route = BackendDeliveryRouteIdentity::new(
        BackendChannelIdentity::new(install.participant(), binding_id, route.channel_id),
        route.route_edge_id,
        route.sequence,
    );
    let (exact_digest, content_digest) = delivery_digests(&frame);
    if let Some(replayed) = delivery_dedupe.committed_replay(delivery_route, exact_digest) {
        return match replayed {
            BackendDeliveryAdmission::Duplicate => BackendIngressResult::duplicate(),
            _ => rejected(
                "runtime filter ingress rejected [artifact-delivery]: replay content conflicts with an admitted delivery",
            ),
        };
    }
    let prepare = || {
        let outcome = decode_delivery(binding_id, session, consumer, &frame)?;
        let version = match &outcome {
            BackendConsumerDelivery::Published(snapshot) => Some(snapshot.logical_version()),
            _ => None,
        };
        let outcome = match delivery_dedupe.prepare_delivery(
            delivery_route,
            version,
            frame.kind == BackendEnvelopeKind::FinalArtifact,
            exact_digest,
            content_digest,
        ) {
            BackendDeliveryPreparation::Fresh => Some(outcome),
            BackendDeliveryPreparation::DuplicateNeedsCommit => None,
            BackendDeliveryPreparation::Duplicate => return Err(BackendIngressResult::duplicate()),
            BackendDeliveryPreparation::Conflict => {
                return Err(rejected(
                    "runtime filter ingress rejected [artifact-delivery]: replay content conflicts with an admitted delivery",
                ));
            }
            BackendDeliveryPreparation::ResourceLimit => {
                return Err(rejected(
                    "runtime filter ingress rejected [artifact-delivery]: delivery replay identity limit exceeded",
                ));
            }
        };

        Ok((
            outcome,
            DeliveryReservation {
                dedupe: delivery_dedupe,
                route: delivery_route,
                version,
                committed: false,
            },
        ))
    };
    let candidate = match memory_delivery {
        Some(delivery) => match delivery.prepare(prepare) {
            Ok(candidate) => candidate,
            Err(_) => return rejected(WORK_PUBLICATION_REJECTION),
        },
        None => prepare(),
    };
    let (outcome, mut reservation) = match candidate {
        Ok(candidate) => candidate,
        Err(verdict) => return verdict,
    };
    let version = reservation.version;
    let verdict = if let Some(outcome) = outcome {
        if session
            .publish_materialized(binding_id, route.route_edge_id, outcome, terminal)
            .is_err()
        {
            return rejected(
                "runtime filter ingress rejected [artifact-delivery]: subscription publication rejected the delivery",
            );
        }
        BackendIngressResult::accepted()
    } else {
        BackendIngressResult::duplicate()
    };
    delivery_dedupe.commit_delivery(
        delivery_route,
        version,
        frame.kind == BackendEnvelopeKind::FinalArtifact,
        exact_digest,
        content_digest,
    );
    reservation.committed = true;
    verdict
}

fn decode_delivery(
    binding_id: RuntimeFilterBindingId,
    session: &WorkerRuntimeFilterSession,
    consumer: &super::domain::BackendConsumerInstall,
    frame: &DeliveryIngressFrame<'_>,
) -> Result<BackendConsumerDelivery, BackendIngressResult> {
    Ok(match frame.kind {
        BackendEnvelopeKind::Artifact | BackendEnvelopeKind::FinalArtifact => {
            let placeholder = match execution_placeholder_membership_schema() {
                Ok(schema) => schema,
                Err(()) => return Err(rejected(DELIVERY_REJECTION)),
            };
            let (schema, order_contract, contract_digest) = match consumer.contract().contract() {
                RuntimeFilterExecutionContract::Membership(schema) => {
                    (schema, None, schema.digest())
                }
                RuntimeFilterExecutionContract::Ordered(order) => {
                    let Some(key) = order.keys().first() else {
                        return Err(rejected(DELIVERY_REJECTION));
                    };
                    let _ = key;
                    (&placeholder, Some(order.as_ref()), order.digest())
                }
            };
            let bundle = artifact_codec::decode_artifact_bundle(
                frame.payload,
                &frame.schema_digest,
                artifact_codec::ArtifactDecodeExpectation {
                    profile: consumer.profile(),
                    schema,
                    order_contract,
                },
                session.channel().max_artifact_bytes(),
            );
            let Ok(bundle) = bundle else {
                return Err(rejected(
                    "runtime filter ingress rejected [artifact-delivery]: artifact frame violates the installed profile or contract",
                ));
            };
            let Some((_, _artifact)) = bundle.artifacts().first() else {
                return Err(rejected(
                    "runtime filter ingress rejected [artifact-delivery]: artifact frame contains no physical artifact",
                ));
            };
            let query = match consumer.contract().contract() {
                RuntimeFilterExecutionContract::Membership(schema) => {
                    WorkerMembershipQuery::membership_typed(&bundle, schema)
                        .map(|q| RuntimeFilterQuery::Membership(Arc::new(q)))
                }
                RuntimeFilterExecutionContract::Ordered(order) => {
                    WorkerOrderedQuery::ordered(&bundle, order)
                        .map(|q| RuntimeFilterQuery::Ordered(Arc::new(q)))
                }
            };
            let Ok(query) = query else {
                return Err(rejected(
                    "runtime filter ingress rejected [artifact-delivery]: artifact does not provide the installed evaluator",
                ));
            };
            BackendConsumerDelivery::Published(Arc::new(RuntimeFilterSnapshot::new(
                binding_id,
                bundle.version(),
                contract_digest,
                query,
            )))
        }
        BackendEnvelopeKind::Unavailable => {
            let Ok(reason) = artifact_codec::decode_unavailable(
                frame.payload,
                &frame.schema_digest,
                consumer.profile(),
                session.channel().max_artifact_bytes(),
            ) else {
                return Err(rejected(
                    "runtime filter ingress rejected [artifact-delivery]: unavailable frame violates the installed profile",
                ));
            };
            BackendConsumerDelivery::Unavailable(reason)
        }
        BackendEnvelopeKind::DegradedLogical => {
            if producer_codec::decode_producer_failure(frame.payload).is_err() {
                return Err(rejected(
                    "runtime filter ingress rejected [artifact-delivery]: degraded frame is malformed",
                ));
            }
            BackendConsumerDelivery::Unavailable(UnavailableReason::ProducerFailed)
        }
        BackendEnvelopeKind::CompletedWithoutArtifact => {
            BackendConsumerDelivery::Unavailable(UnavailableReason::IncompleteCoverage)
        }
        _ => {
            return Err(rejected(
                "runtime filter ingress rejected [artifact-delivery]: envelope kind is not a delivery",
            ));
        }
    })
}

/// Exact producer coordinates recovered by the RPC ingress adapter.
pub struct ProducerIngressRoute {
    channel_id: RuntimeFilterChannelId,
    binding_id: RuntimeFilterBindingId,
    task_key: UniqueId,
    partition: PartitionId,
    sequence: ProducerSequence,
    local_partition_count: u32,
}

impl ProducerIngressRoute {
    pub const fn new(
        channel_id: RuntimeFilterChannelId,
        binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition: PartitionId,
        sequence: ProducerSequence,
        local_partition_count: u32,
    ) -> Self {
        Self {
            channel_id,
            binding_id,
            task_key,
            partition,
            sequence,
            local_partition_count,
        }
    }
}

/// Decoded producer command whose interpretation belongs to the Worker.
pub enum ProducerIngressCommand {
    Contribution {
        schema_digest: [u8; 32],
        payload: CanonicalContributionBytes,
    },
    Closed,
}

/// Applies a decoded contribution or close frame against one installed participant.
///
/// The RPC adapter extracts the exact wire facts, but Worker owns the
/// installed-route decision, producer-open validation, local session mutation,
/// and its observation evidence.
pub fn dispatch_producer_frame(
    install: &BackendParticipantInstall,
    producer_sessions: &BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
    observation: &RuntimeFilterObservationEmitter,
    route: ProducerIngressRoute,
    command: ProducerIngressCommand,
) -> BackendIngressResult {
    let envelope_kind = match command {
        ProducerIngressCommand::Contribution { .. } => BackendEnvelopeKind::Contribution,
        ProducerIngressCommand::Closed => BackendEnvelopeKind::ProducerClosed,
    };
    if install
        .routing()
        .authorize_contribution(
            route.channel_id,
            route.binding_id,
            route.task_key,
            envelope_kind,
        )
        .is_err()
    {
        return rejected(
            "runtime filter ingress rejected [route-authority]: producer route is not installed",
        );
    }
    let Some(session) = producer_sessions.get(&route.binding_id) else {
        return rejected(
            "runtime filter ingress rejected [producer-binding]: producer binding is not installed",
        );
    };
    if session.channel().channel_id() != route.channel_id {
        return rejected(
            "runtime filter ingress rejected [producer-binding]: producer binding is installed for a different channel",
        );
    }
    let Some(channel_install) = session.channel().producer() else {
        return rejected(
            "runtime filter ingress rejected [producer-binding]: producer binding is not installed in its channel",
        );
    };
    if session
        .register_producer(
            route.binding_id,
            route.task_key,
            RuntimeFilterProducerOpenRequest::new(
                channel_install.contract().clone(),
                route.local_partition_count,
            ),
        )
        .is_err()
    {
        return rejected(
            "runtime filter ingress rejected [producer-open]: producer open does not match the installed binding",
        );
    }
    observation.register_producer_instance(
        BackendChannelIdentity::new(install.participant(), route.binding_id, route.channel_id),
        route.task_key,
        route.local_partition_count,
    );
    match command {
        ProducerIngressCommand::Contribution {
            schema_digest,
            payload,
        } => match session.submit(
            route.binding_id,
            route.task_key,
            route.partition,
            route.sequence,
            RuntimeFilterContribution::from_shared(
                contribution_kind(channel_install.contract().kind()),
                schema_digest,
                payload,
            ),
        ) {
            Ok(submission) => {
                record_contribution_outcome(
                    observation,
                    install.participant(),
                    route.binding_id,
                    route.channel_id,
                    route.task_key,
                    route.partition,
                    route.sequence,
                    submission.outcome(),
                );
                if matches!(
                    submission.outcome(),
                    RuntimeFilterSubmitOutcome::Duplicate | RuntimeFilterSubmitOutcome::Stale
                ) {
                    BackendIngressResult::duplicate()
                } else {
                    BackendIngressResult::accepted()
                }
            }
            Err(_) => rejected(
                "runtime filter ingress rejected [contribution]: contribution violates the installed execution contract",
            ),
        },
        ProducerIngressCommand::Closed => match session.close_partition(
            route.binding_id,
            route.task_key,
            route.partition,
            route.sequence,
        ) {
            Ok(RuntimeFilterSubmitOutcome::TerminalNoop) => BackendIngressResult::duplicate(),
            Ok(_) => BackendIngressResult::accepted(),
            Err(_) => rejected(
                "runtime filter ingress rejected [producer-close]: close violates the installed producer route",
            ),
        },
    }
}

/// Records the Worker-owned outcome of an already-authorized contribution.
pub fn record_contribution_outcome(
    observation: &RuntimeFilterObservationEmitter,
    participant: BackendParticipantIdentity,
    binding_id: RuntimeFilterBindingId,
    channel_id: RuntimeFilterChannelId,
    task_key: UniqueId,
    partition: PartitionId,
    sequence: ProducerSequence,
    outcome: RuntimeFilterSubmitOutcome,
) {
    let stream = BackendProducerStreamIdentity::new(
        BackendChannelIdentity::new(participant, binding_id, channel_id),
        task_key,
        partition,
    );
    observation.record(match outcome {
        RuntimeFilterSubmitOutcome::Duplicate => {
            WorkerRuntimeFilterEvent::ContributionDuplicateIgnored {
                stream,
                sequence: sequence.get(),
            }
        }
        RuntimeFilterSubmitOutcome::Stale => WorkerRuntimeFilterEvent::ContributionStaleIgnored {
            stream,
            sequence: sequence.get(),
        },
        _ => WorkerRuntimeFilterEvent::ContributionAccepted {
            stream,
            sequence: sequence.get(),
        },
    });
}

pub(super) fn dispatch_membership(
    install: &BackendParticipantInstall,
    sessions: &BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
    channel: RuntimeFilterChannelId,
    binding: RuntimeFilterBindingId,
    task: UniqueId,
    digest: [u8; 32],
    payload: &[u8],
) -> BackendIngressResult {
    if !install
        .routing()
        .authorize_contribution(channel, binding, task, BackendEnvelopeKind::TaskMembership)
        .is_ok_and(|edge| matches!(edge.peer(), super::domain::BackendRoutePeer::Remote { .. }))
    {
        return rejected(
            "runtime filter ingress rejected [route-authority]: membership task is not installed",
        );
    }
    let Some(session) = sessions
        .get(&binding)
        .filter(|s| s.channel().channel_id() == channel)
    else {
        return rejected(
            "runtime filter ingress rejected [producer-binding]: unknown membership binding",
        );
    };
    match session.receive_membership(binding, task, digest, payload) {
        Ok(RuntimeFilterSubmitOutcome::Duplicate) => BackendIngressResult::duplicate(),
        Ok(_) => BackendIngressResult::accepted(),
        Err(error) => BackendIngressResult::rejected(format!(
            "runtime filter ingress rejected [task-membership]: {error}"
        ))
        .expect("membership rejection is nonempty"),
    }
}

/// Applies a decoded producer-failure frame against one installed participant.
///
/// Runtime decoding deliberately remains outside this function. Once the
/// adapter has supplied exact route coordinates, installed-route authorization
/// and the local session verdict are Worker responsibilities.
pub fn dispatch_producer_failure(
    install: &BackendParticipantInstall,
    producer_sessions: &BTreeMap<RuntimeFilterBindingId, Arc<WorkerRuntimeFilterSession>>,
    channel_id: RuntimeFilterChannelId,
    binding_id: RuntimeFilterBindingId,
    task_key: UniqueId,
    payload: &[u8],
) -> BackendIngressResult {
    if !install
        .routing()
        .authorize_contribution(
            channel_id,
            binding_id,
            task_key,
            BackendEnvelopeKind::ProducerUnavailable,
        )
        .is_ok_and(|edge| matches!(edge.peer(), super::domain::BackendRoutePeer::Remote { .. }))
    {
        return rejected(
            "runtime filter ingress rejected [route-authority]: producer failure route is not installed",
        );
    }
    let Some(session) = producer_sessions.get(&binding_id) else {
        return rejected(
            "runtime filter ingress rejected [producer-binding]: producer binding is not installed",
        );
    };
    if session.channel().channel_id() != channel_id {
        return rejected(
            "runtime filter ingress rejected [producer-binding]: producer binding is installed for a different channel",
        );
    }
    let Ok(reason) = producer_codec::decode_producer_failure(payload) else {
        return rejected("runtime filter ingress rejected [producer-failure]: invalid reason");
    };
    match session.fail(binding_id, task_key, reason) {
        Ok(RuntimeFilterSubmitOutcome::TerminalNoop | RuntimeFilterSubmitOutcome::Duplicate) => {
            BackendIngressResult::duplicate()
        }
        Ok(_) => BackendIngressResult::accepted(),
        Err(_) => rejected(
            "runtime filter ingress rejected [producer-failure]: failure violates the installed producer route",
        ),
    }
}

fn rejected(reason: &'static str) -> BackendIngressResult {
    BackendIngressResult::rejected(reason).expect("runtime-filter rejection reason is non-empty")
}

fn contribution_kind(kind: RuntimeFilterProducerKind) -> RuntimeFilterContributionKind {
    match kind {
        RuntimeFilterProducerKind::Membership => RuntimeFilterContributionKind::Membership,
        RuntimeFilterProducerKind::OrderedBound => RuntimeFilterContributionKind::OrderedBound,
    }
}

fn delivery_digests(frame: &DeliveryIngressFrame<'_>) -> ([u8; 32], [u8; 32]) {
    let mut content = Sha256::new();
    content.update(frame.schema_digest);
    content.update(frame.payload);
    let content_digest: [u8; 32] = content.finalize().into();

    let mut exact = Sha256::new();
    exact.update([delivery_kind_tag(frame.kind)]);
    exact.update(content_digest);
    (exact.finalize().into(), content_digest)
}

fn delivery_kind_tag(kind: BackendEnvelopeKind) -> u8 {
    match kind {
        BackendEnvelopeKind::Artifact => 1,
        BackendEnvelopeKind::FinalArtifact => 2,
        BackendEnvelopeKind::Unavailable => 3,
        BackendEnvelopeKind::CompletedWithoutArtifact => 4,
        BackendEnvelopeKind::DegradedLogical => 5,
        BackendEnvelopeKind::Contribution => 6,
        BackendEnvelopeKind::ProducerClosed => 7,
        BackendEnvelopeKind::ProducerUnavailable => 8,
        BackendEnvelopeKind::TaskMembership => 9,
        BackendEnvelopeKind::Ack => 9,
    }
}

fn execution_placeholder_membership_schema() -> Result<RuntimeFilterMembershipSchema, ()> {
    RuntimeFilterMembershipSchema::new(&DataType::Boolean, RuntimeFilterNullSemantics::NeverMatches)
        .map_err(|_| ())
}

#[cfg(test)]
mod tests;
