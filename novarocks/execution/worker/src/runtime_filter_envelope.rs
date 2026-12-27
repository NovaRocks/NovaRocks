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

//! Bind validated runtime filter fields to the installed participant.
use novarocks_execution_types::failure::{FailureFact, FailureProjection, SharedFailureCause};
use novarocks_rpc_codec::runtime_filter::{
    self as wire, EnvelopeFields, Route, RpcFilterEnvelopeError,
    RuntimeFilterEnvelopeLengthOverflow,
};
use std::sync::Arc;

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::{
    CanonicalContributionBytes, PartitionId, RuntimeFilterBindingId, RuntimeFilterChannelId,
};
use novarocks_proto as proto;
use novarocks_worker::runtime_filter::domain::{
    BackendAcceptStatus, BackendEnvelopeKind, BackendIngressResult, BackendParticipantIdentity,
    BackendProducerOpenMetadata, BackendRouteEdgeId, BackendTransportSequence,
};
#[derive(Debug)]
pub enum RpcFilterIngressError {
    Envelope(RpcFilterEnvelopeError),
    Domain(SharedFailureCause),
}
impl From<RpcFilterEnvelopeError> for RpcFilterIngressError {
    fn from(source: RpcFilterEnvelopeError) -> Self {
        Self::Envelope(source)
    }
}
impl std::fmt::Display for RpcFilterIngressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Envelope(source) => source.fmt(f),
            Self::Domain(source) => source.fmt(f),
        }
    }
}
impl std::error::Error for RpcFilterIngressError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Envelope(source) => Some(source),
            Self::Domain(source) => Some(source),
        }
    }
}
impl FailureProjection for RpcFilterIngressError {
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Envelope(source) => source.failure_fact(),
            Self::Domain(source) => source.failure_fact(),
        }
    }
}
/// The RPC adapter's typed, Backend-owned ingress boundary. The query
/// lifecycle registry owns the later install/routing authorization; this port
/// only receives a wire-valid envelope and reports its exact ACK disposition.
pub trait WorkerRuntimeFilterEnvelopeIngress: Send + Sync {
    #[cfg(novarocks_dev_controls)]
    fn test_controls(&self) -> Option<std::sync::Arc<crate::test_controls::RpcTestControls>> {
        None
    }

    fn accept(&self, envelope: WorkerRuntimeFilterEnvelope) -> BackendIngressResult;

    /// Arms a debug-only rendezvous on the exact participant that just
    /// accepted a Contribution whose response will be dropped. The normal
    /// production protocol has no such hold: it exists only so the system
    /// scenario can prove the exact retry reaches a still-live receiver.
    #[cfg(novarocks_dev_controls)]
    fn arm_accepted_membership_retry_rendezvous(
        &self,
        _participant: BackendParticipantIdentity,
        _channel_id: RuntimeFilterChannelId,
        _route: BackendRpcProducerInstanceRouteIdentity,
        _claim: crate::test_controls::RpcFaultClaim,
    ) -> Result<(), String> {
        Err("Runtime filter ingress does not support a contribution rendezvous".into())
    }
}

/// Runtime-filter coordinates as they exist on the RPC wire before a
/// participant resolves them against an installed route graph.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum WorkerRpcRouteIdentity {
    Contribution(WorkerRpcContributionRouteIdentity),
    Delivery(BackendRpcDeliveryRouteIdentity),
    ProducerInstance(BackendRpcProducerInstanceRouteIdentity),
}

impl WorkerRpcRouteIdentity {
    pub const fn contribution(identity: WorkerRpcContributionRouteIdentity) -> Self {
        Self::Contribution(identity)
    }

    pub const fn delivery(identity: BackendRpcDeliveryRouteIdentity) -> Self {
        Self::Delivery(identity)
    }

    pub const fn producer_instance(identity: BackendRpcProducerInstanceRouteIdentity) -> Self {
        Self::ProducerInstance(identity)
    }

    pub const fn as_contribution(&self) -> Option<WorkerRpcContributionRouteIdentity> {
        match self {
            Self::Contribution(identity) => Some(*identity),
            _ => None,
        }
    }

    pub const fn as_delivery(&self) -> Option<BackendRpcDeliveryRouteIdentity> {
        match self {
            Self::Delivery(identity) => Some(*identity),
            _ => None,
        }
    }

    pub const fn as_producer_instance(&self) -> Option<BackendRpcProducerInstanceRouteIdentity> {
        match self {
            Self::ProducerInstance(identity) => Some(*identity),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WorkerRpcContributionRouteIdentity {
    producer_binding_id: RuntimeFilterBindingId,
    task_key: UniqueId,
    partition_id: PartitionId,
    sequence: BackendTransportSequence,
}

impl WorkerRpcContributionRouteIdentity {
    pub const fn new(
        producer_binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
        partition_id: PartitionId,
        sequence: BackendTransportSequence,
    ) -> Self {
        Self {
            producer_binding_id,
            task_key,
            partition_id,
            sequence,
        }
    }

    pub const fn producer_binding_id(self) -> RuntimeFilterBindingId {
        self.producer_binding_id
    }

    pub const fn task_key(self) -> UniqueId {
        self.task_key
    }

    pub const fn partition_id(self) -> PartitionId {
        self.partition_id
    }

    pub const fn sequence(self) -> BackendTransportSequence {
        self.sequence
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BackendRpcDeliveryRouteIdentity {
    route_edge_id: BackendRouteEdgeId,
    sequence: BackendTransportSequence,
}

impl BackendRpcDeliveryRouteIdentity {
    pub const fn new(
        route_edge_id: BackendRouteEdgeId,
        sequence: BackendTransportSequence,
    ) -> Self {
        Self {
            route_edge_id,
            sequence,
        }
    }

    pub const fn route_edge_id(self) -> BackendRouteEdgeId {
        self.route_edge_id
    }

    pub const fn sequence(self) -> BackendTransportSequence {
        self.sequence
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BackendRpcProducerInstanceRouteIdentity {
    producer_binding_id: RuntimeFilterBindingId,
    task_key: UniqueId,
}

impl BackendRpcProducerInstanceRouteIdentity {
    pub const fn new(producer_binding_id: RuntimeFilterBindingId, task_key: UniqueId) -> Self {
        Self {
            producer_binding_id,
            task_key,
        }
    }

    pub const fn producer_binding_id(self) -> RuntimeFilterBindingId {
        self.producer_binding_id
    }

    pub const fn task_key(self) -> UniqueId {
        self.task_key
    }
}

/// Strictly decoded RPC envelope. It intentionally precedes route-graph
/// authorization, so delivery routes do not invent a consumer binding absent
/// from the frozen protobuf shape.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerRuntimeFilterEnvelope {
    kind: BackendEnvelopeKind,
    participant: BackendParticipantIdentity,
    channel_id: RuntimeFilterChannelId,
    route_identity: WorkerRpcRouteIdentity,
    producer_open: Option<BackendProducerOpenMetadata>,
    accept_status: Option<BackendAcceptStatus>,
    schema_digest: [u8; 32],
    payload: CanonicalContributionBytes,
}

#[allow(
    dead_code,
    reason = "Retained for target-specific integration and regression coverage."
)]
impl WorkerRuntimeFilterEnvelope {
    pub fn new(
        kind: BackendEnvelopeKind,
        participant: BackendParticipantIdentity,
        channel_id: RuntimeFilterChannelId,
        route_identity: WorkerRpcRouteIdentity,
        producer_open: Option<BackendProducerOpenMetadata>,
        accept_status: Option<BackendAcceptStatus>,
        schema_digest: [u8; 32],
        payload: impl Into<CanonicalContributionBytes>,
    ) -> Result<Self, RpcFilterEnvelopeError> {
        let wire_kind = encode_kind(kind);
        wire::validate_rpc_route(wire_kind, route_identity.into())?;
        wire::validate_rpc_presence(wire_kind, producer_open.is_some(), accept_status.is_some())?;
        let payload = payload.into();
        if wire::rpc_kind_requires_payload(wire_kind) && payload.is_empty() {
            return Err(RpcFilterEnvelopeError::PayloadRequired(wire_kind));
        }
        if !wire::rpc_kind_requires_payload(wire_kind) && !payload.is_empty() {
            return Err(RpcFilterEnvelopeError::PayloadForbidden(wire_kind));
        }
        Ok(Self {
            kind,
            participant,
            channel_id,
            route_identity,
            producer_open,
            accept_status,
            schema_digest,
            payload,
        })
    }

    pub const fn kind(&self) -> BackendEnvelopeKind {
        self.kind
    }

    pub const fn participant(&self) -> BackendParticipantIdentity {
        self.participant
    }

    pub const fn query_id(&self) -> UniqueId {
        self.participant.query_id()
    }

    pub const fn deployment_epoch(&self) -> u64 {
        self.participant.deployment_epoch()
    }

    pub const fn channel_id(&self) -> RuntimeFilterChannelId {
        self.channel_id
    }

    pub const fn route_identity(&self) -> &WorkerRpcRouteIdentity {
        &self.route_identity
    }

    pub const fn producer_open(&self) -> Option<BackendProducerOpenMetadata> {
        self.producer_open
    }

    pub const fn accept_status(&self) -> Option<BackendAcceptStatus> {
        self.accept_status
    }

    pub const fn schema_digest(&self) -> &[u8; 32] {
        &self.schema_digest
    }

    pub fn payload(&self) -> &[u8] {
        self.payload.as_ref()
    }

    pub(crate) fn payload_carrier(&self) -> &CanonicalContributionBytes {
        &self.payload
    }
}

impl From<WorkerRpcRouteIdentity> for Route {
    fn from(route: WorkerRpcRouteIdentity) -> Self {
        match route {
            WorkerRpcRouteIdentity::Contribution(v) => Route::Contribution {
                producer_binding_id: v.producer_binding_id().get(),
                task_key: v.task_key(),
                partition_id: v.partition_id().get(),
                sequence: v.sequence().get(),
            },
            WorkerRpcRouteIdentity::Delivery(v) => Route::Delivery {
                route_edge_id: v.route_edge_id().get(),
                sequence: v.sequence().get(),
            },
            WorkerRpcRouteIdentity::ProducerInstance(v) => Route::ProducerInstance {
                producer_binding_id: v.producer_binding_id().get(),
                task_key: v.task_key(),
            },
        }
    }
}
impl From<Route> for WorkerRpcRouteIdentity {
    fn from(route: Route) -> Self {
        match route {
            Route::Contribution {
                producer_binding_id,
                task_key,
                partition_id,
                sequence,
            } => Self::Contribution(WorkerRpcContributionRouteIdentity::new(
                RuntimeFilterBindingId::new(producer_binding_id),
                task_key,
                PartitionId::new(partition_id),
                BackendTransportSequence::new(sequence),
            )),
            Route::Delivery {
                route_edge_id,
                sequence,
            } => Self::Delivery(BackendRpcDeliveryRouteIdentity::new(
                BackendRouteEdgeId::new(route_edge_id),
                BackendTransportSequence::new(sequence),
            )),
            Route::ProducerInstance {
                producer_binding_id,
                task_key,
            } => Self::ProducerInstance(BackendRpcProducerInstanceRouteIdentity::new(
                RuntimeFilterBindingId::new(producer_binding_id),
                task_key,
            )),
        }
    }
}
fn fields(envelope: &WorkerRuntimeFilterEnvelope) -> EnvelopeFields {
    EnvelopeFields {
        kind: encode_kind(envelope.kind()),
        query_id: envelope.query_id(),
        channel_id: envelope.channel_id().get(),
        deployment_epoch: envelope.deployment_epoch(),
        route: (*envelope.route_identity()).into(),
        local_partition_count: envelope
            .producer_open()
            .map(|v| v.local_partition_count().get()),
    }
}
pub fn encode_runtime_filter_envelope(
    envelope: &WorkerRuntimeFilterEnvelope,
) -> proto::filter::RuntimeFilterEnvelope {
    fields(envelope).encode(
        envelope.schema_digest().to_vec(),
        envelope.payload().to_vec(),
    )
}
pub fn runtime_filter_envelope_encoded_len(
    envelope: &WorkerRuntimeFilterEnvelope,
) -> Result<usize, RuntimeFilterEnvelopeLengthOverflow> {
    fields(envelope).encoded_len(envelope.schema_digest().len(), envelope.payload().len())
}
pub fn decode_runtime_filter_envelope_response(
    response: proto::filter::RuntimeFilterEnvelopeResponse,
) -> Result<(WorkerRpcRouteIdentity, BackendAcceptStatus), String> {
    use proto::filter::RuntimeFilterAcceptStatus;
    let (route, status) = wire::decode_response(response)?;
    Ok((
        route.into(),
        match status {
            RuntimeFilterAcceptStatus::Accepted => BackendAcceptStatus::Accepted,
            RuntimeFilterAcceptStatus::Duplicate => BackendAcceptStatus::Duplicate,
            RuntimeFilterAcceptStatus::Rejected => BackendAcceptStatus::Rejected,
            RuntimeFilterAcceptStatus::Unspecified => {
                return Err("runtime filter ACK accept status must be specified".to_string());
            }
        },
    ))
}
pub struct RuntimeFilterDelivery {
    pub result: BackendIngressResult,
    pub kind: BackendEnvelopeKind,
    pub participant: BackendParticipantIdentity,
    pub channel_id: RuntimeFilterChannelId,
    pub route: WorkerRpcRouteIdentity,
    pub acked_route_identity: proto::filter::RuntimeFilterRouteIdentity,
}
pub fn deliver_runtime_filter_envelope(
    ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
    request: proto::filter::RuntimeFilterEnvelope,
) -> Result<RuntimeFilterDelivery, RpcFilterIngressError> {
    Ok(decode_runtime_filter_delivery(request)?.deliver(ingress.as_ref()))
}

/// Decoding can take place before the RPC owner rechecks its deadline.
pub struct DecodedRuntimeFilterDelivery {
    envelope: WorkerRuntimeFilterEnvelope,
    route_identity: proto::filter::RuntimeFilterRouteIdentity,
}

pub fn decode_runtime_filter_delivery(
    request: proto::filter::RuntimeFilterEnvelope,
) -> Result<DecodedRuntimeFilterDelivery, RpcFilterIngressError> {
    let wire::DecodedEnvelope {
        fields,
        route_identity,
        schema_digest,
        payload,
    } = wire::decode(request)?;
    let kind = decode_kind(fields.kind)?;
    let participant = BackendParticipantIdentity::new(fields.query_id, fields.deployment_epoch);
    let channel_id = RuntimeFilterChannelId::new(fields.channel_id);
    let route = fields.route.into();
    let producer_open = fields
        .local_partition_count
        .map(BackendProducerOpenMetadata::try_new)
        .transpose()
        .map_err(transport_error)?;
    let envelope = WorkerRuntimeFilterEnvelope::new(
        kind,
        participant,
        channel_id,
        route,
        producer_open,
        None,
        wire::digest(&schema_digest)?,
        payload,
    )
    .map_err(transport_error)?;
    Ok(DecodedRuntimeFilterDelivery {
        envelope,
        route_identity,
    })
}

impl DecodedRuntimeFilterDelivery {
    pub fn deliver(
        self,
        ingress: &dyn WorkerRuntimeFilterEnvelopeIngress,
    ) -> RuntimeFilterDelivery {
        RuntimeFilterDelivery {
            kind: self.envelope.kind(),
            participant: self.envelope.participant(),
            channel_id: self.envelope.channel_id(),
            route: *self.envelope.route_identity(),
            result: ingress.accept(self.envelope),
            acked_route_identity: self.route_identity,
        }
    }
}
fn decode_kind(
    kind: proto::filter::RuntimeFilterEnvelopeKind,
) -> Result<BackendEnvelopeKind, RpcFilterIngressError> {
    match kind {
        proto::filter::RuntimeFilterEnvelopeKind::Unspecified => {
            Err(invalid_argument(RpcFilterEnvelopeError::UnspecifiedKind))
        }
        proto::filter::RuntimeFilterEnvelopeKind::Contribution => {
            Ok(BackendEnvelopeKind::Contribution)
        }
        proto::filter::RuntimeFilterEnvelopeKind::Artifact => Ok(BackendEnvelopeKind::Artifact),
        proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed => {
            Ok(BackendEnvelopeKind::ProducerClosed)
        }
        proto::filter::RuntimeFilterEnvelopeKind::TaskMembership => {
            Ok(BackendEnvelopeKind::TaskMembership)
        }
        proto::filter::RuntimeFilterEnvelopeKind::ProducerUnavailable => {
            Ok(BackendEnvelopeKind::ProducerUnavailable)
        }
        proto::filter::RuntimeFilterEnvelopeKind::Unavailable => {
            Ok(BackendEnvelopeKind::Unavailable)
        }
        proto::filter::RuntimeFilterEnvelopeKind::Ack => Ok(BackendEnvelopeKind::Ack),
        proto::filter::RuntimeFilterEnvelopeKind::CompletedWithoutArtifact => {
            Ok(BackendEnvelopeKind::CompletedWithoutArtifact)
        }
        proto::filter::RuntimeFilterEnvelopeKind::DegradedLogical => {
            Ok(BackendEnvelopeKind::DegradedLogical)
        }
        proto::filter::RuntimeFilterEnvelopeKind::FinalArtifact => {
            Ok(BackendEnvelopeKind::FinalArtifact)
        }
    }
}

fn encode_kind(kind: BackendEnvelopeKind) -> proto::filter::RuntimeFilterEnvelopeKind {
    use BackendEnvelopeKind;

    match kind {
        BackendEnvelopeKind::Contribution => proto::filter::RuntimeFilterEnvelopeKind::Contribution,
        BackendEnvelopeKind::Artifact => proto::filter::RuntimeFilterEnvelopeKind::Artifact,
        BackendEnvelopeKind::ProducerClosed => {
            proto::filter::RuntimeFilterEnvelopeKind::ProducerClosed
        }
        BackendEnvelopeKind::TaskMembership => {
            proto::filter::RuntimeFilterEnvelopeKind::TaskMembership
        }
        BackendEnvelopeKind::ProducerUnavailable => {
            proto::filter::RuntimeFilterEnvelopeKind::ProducerUnavailable
        }
        BackendEnvelopeKind::Unavailable => proto::filter::RuntimeFilterEnvelopeKind::Unavailable,
        BackendEnvelopeKind::Ack => proto::filter::RuntimeFilterEnvelopeKind::Ack,
        BackendEnvelopeKind::CompletedWithoutArtifact => {
            proto::filter::RuntimeFilterEnvelopeKind::CompletedWithoutArtifact
        }
        BackendEnvelopeKind::DegradedLogical => {
            proto::filter::RuntimeFilterEnvelopeKind::DegradedLogical
        }
        BackendEnvelopeKind::FinalArtifact => {
            proto::filter::RuntimeFilterEnvelopeKind::FinalArtifact
        }
    }
}

fn transport_error<E>(source: E) -> RpcFilterIngressError
where
    E: std::error::Error + FailureProjection + Send + Sync + 'static,
{
    RpcFilterIngressError::Domain(SharedFailureCause::new(source))
}

fn invalid_argument(source: RpcFilterEnvelopeError) -> RpcFilterIngressError {
    source.into()
}
