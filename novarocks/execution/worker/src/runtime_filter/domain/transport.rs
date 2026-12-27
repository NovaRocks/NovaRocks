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

//! Worker-owned runtime-filter envelopes, routes and ingress results.
//!
//! These values retain the RPC envelope's route and byte semantics but do
//! not own RPC encoding.  The RPC adapter is responsible for translating a
//! validated [`WorkerRuntimeFilterEnvelope`] to the unchanged wire DTO.

use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;

use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime_filter::RuntimeFilterBindingId;

use super::{
    BackendChannelIdentity, BackendProducerStreamIdentity, BackendRouteEdgeId,
    BackendTransportSequence,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum BackendEnvelopeKind {
    Contribution,
    Artifact,
    ProducerClosed,
    ProducerUnavailable,
    TaskMembership,
    Unavailable,
    CompletedWithoutArtifact,
    DegradedLogical,
    FinalArtifact,
    Ack,
}

impl BackendEnvelopeKind {
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    const fn requires_producer_open(self) -> bool {
        matches!(self, Self::Contribution | Self::ProducerClosed)
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    const fn requires_accept_status(self) -> bool {
        matches!(self, Self::Ack)
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    const fn requires_payload(self) -> bool {
        matches!(
            self,
            Self::Contribution
                | Self::Artifact
                | Self::FinalArtifact
                | Self::ProducerUnavailable
                | Self::TaskMembership
                | Self::Unavailable
                | Self::DegradedLogical
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendAcceptStatus {
    Accepted,
    Duplicate,
    Rejected,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BackendContributionRouteIdentity {
    stream: BackendProducerStreamIdentity,
    sequence: BackendTransportSequence,
}

impl BackendContributionRouteIdentity {
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn new(
        stream: BackendProducerStreamIdentity,
        sequence: BackendTransportSequence,
    ) -> Self {
        Self { stream, sequence }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn stream(self) -> BackendProducerStreamIdentity {
        self.stream
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn sequence(self) -> BackendTransportSequence {
        self.sequence
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BackendDeliveryRouteIdentity {
    channel: BackendChannelIdentity,
    route_edge_id: BackendRouteEdgeId,
    sequence: BackendTransportSequence,
}

impl BackendDeliveryRouteIdentity {
    pub const fn new(
        channel: BackendChannelIdentity,
        route_edge_id: BackendRouteEdgeId,
        sequence: BackendTransportSequence,
    ) -> Self {
        Self {
            channel,
            route_edge_id,
            sequence,
        }
    }

    pub const fn channel(self) -> BackendChannelIdentity {
        self.channel
    }

    pub const fn route_edge_id(self) -> BackendRouteEdgeId {
        self.route_edge_id
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn sequence(self) -> BackendTransportSequence {
        self.sequence
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[allow(
    dead_code,
    reason = "Retained for staged backend runtime-filter domain and materialization integration."
)]
pub struct BackendProducerInstanceRouteIdentity {
    channel: BackendChannelIdentity,
    producer_binding_id: RuntimeFilterBindingId,
    task_key: UniqueId,
}

impl BackendProducerInstanceRouteIdentity {
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn new(
        channel: BackendChannelIdentity,
        producer_binding_id: RuntimeFilterBindingId,
        task_key: UniqueId,
    ) -> Self {
        Self {
            channel,
            producer_binding_id,
            task_key,
        }
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn channel(self) -> BackendChannelIdentity {
        self.channel
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn producer_binding_id(self) -> RuntimeFilterBindingId {
        self.producer_binding_id
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn task_key(self) -> UniqueId {
        self.task_key
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[allow(
    dead_code,
    reason = "Retained for staged backend runtime-filter domain and materialization integration."
)]
pub enum BackendRouteIdentity {
    Contribution(BackendContributionRouteIdentity),
    Delivery(BackendDeliveryRouteIdentity),
    ProducerInstance(BackendProducerInstanceRouteIdentity),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackendProducerOpenMetadata {
    local_partition_count: NonZeroU32,
}

impl BackendProducerOpenMetadata {
    pub fn try_new(local_partition_count: u32) -> Result<Self, BackendTransportError> {
        NonZeroU32::new(local_partition_count)
            .map(|local_partition_count| Self {
                local_partition_count,
            })
            .ok_or(BackendTransportError::ZeroLocalPartitionCount)
    }

    pub const fn local_partition_count(self) -> NonZeroU32 {
        self.local_partition_count
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackendTransportError {
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    IdentityKindMismatch(BackendEnvelopeKind),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    PayloadRequired(BackendEnvelopeKind),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    PayloadForbidden(BackendEnvelopeKind),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    ProducerOpenRequired(BackendEnvelopeKind),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    ProducerOpenForbidden(BackendEnvelopeKind),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    AcceptStatusRequired(BackendEnvelopeKind),
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    AcceptStatusForbidden(BackendEnvelopeKind),
    ZeroLocalPartitionCount,
    EmptyRejectionReason,
}

impl fmt::Display for BackendTransportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "invalid Backend runtime-filter transport: {self:?}"
        )
    }
}

impl std::error::Error for BackendTransportError {}
impl novarocks_execution_types::failure::FailureProjection for BackendTransportError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        let reason = match self {
            Self::IdentityKindMismatch(_) => R::FilterTransportIdentityKindMismatch,
            Self::PayloadRequired(_) => R::FilterTransportPayloadRequired,
            Self::PayloadForbidden(_) => R::FilterTransportPayloadForbidden,
            Self::ProducerOpenRequired(_) => R::FilterTransportProducerOpenRequired,
            Self::ProducerOpenForbidden(_) => R::FilterTransportProducerOpenForbidden,
            Self::AcceptStatusRequired(_) => R::FilterTransportAcceptStatusRequired,
            Self::AcceptStatusForbidden(_) => R::FilterTransportAcceptStatusForbidden,
            Self::ZeroLocalPartitionCount => R::FilterTransportZeroLocalPartitionCount,
            Self::EmptyRejectionReason => R::FilterTransportEmptyRejectionReason,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}

/// Immutable Backend envelope. Payload bytes remain opaque here so the
/// transport cannot interpret canonical contribution or artifact content.
#[derive(Clone, Debug, Eq, PartialEq)]
#[allow(
    dead_code,
    reason = "Retained for staged backend runtime-filter domain and materialization integration."
)]
pub struct WorkerRuntimeFilterEnvelope {
    kind: BackendEnvelopeKind,
    channel: BackendChannelIdentity,
    route_identity: BackendRouteIdentity,
    producer_open: Option<BackendProducerOpenMetadata>,
    accept_status: Option<BackendAcceptStatus>,
    schema_digest: [u8; 32],
    payload: Arc<[u8]>,
}

impl WorkerRuntimeFilterEnvelope {
    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn new(
        kind: BackendEnvelopeKind,
        channel: BackendChannelIdentity,
        route_identity: BackendRouteIdentity,
        producer_open: Option<BackendProducerOpenMetadata>,
        accept_status: Option<BackendAcceptStatus>,
        schema_digest: [u8; 32],
        payload: impl Into<Arc<[u8]>>,
    ) -> Result<Self, BackendTransportError> {
        validate_route(kind, route_identity)?;
        validate_presence(
            kind.requires_producer_open(),
            producer_open.is_some(),
            kind,
            true,
        )?;
        validate_presence(
            kind.requires_accept_status(),
            accept_status.is_some(),
            kind,
            false,
        )?;
        let payload = payload.into();
        if kind.requires_payload() && payload.is_empty() {
            return Err(BackendTransportError::PayloadRequired(kind));
        }
        if !kind.requires_payload() && !payload.is_empty() {
            return Err(BackendTransportError::PayloadForbidden(kind));
        }
        Ok(Self {
            kind,
            channel,
            route_identity,
            producer_open,
            accept_status,
            schema_digest,
            payload,
        })
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn kind(&self) -> BackendEnvelopeKind {
        self.kind
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn channel(&self) -> BackendChannelIdentity {
        self.channel
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn route_identity(&self) -> BackendRouteIdentity {
        self.route_identity
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn producer_open(&self) -> Option<BackendProducerOpenMetadata> {
        self.producer_open
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn accept_status(&self) -> Option<BackendAcceptStatus> {
        self.accept_status
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn schema_digest(&self) -> [u8; 32] {
        self.schema_digest
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub const fn payload(&self) -> &Arc<[u8]> {
        &self.payload
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.payload.len())
    }
}

#[allow(
    dead_code,
    reason = "Retained for staged backend runtime-filter domain and materialization integration."
)]
fn validate_route(
    kind: BackendEnvelopeKind,
    route: BackendRouteIdentity,
) -> Result<(), BackendTransportError> {
    let valid = match kind {
        BackendEnvelopeKind::Contribution | BackendEnvelopeKind::ProducerClosed => {
            matches!(route, BackendRouteIdentity::Contribution(route) if route.sequence().get() != 0)
        }
        BackendEnvelopeKind::ProducerUnavailable | BackendEnvelopeKind::TaskMembership => {
            matches!(route, BackendRouteIdentity::ProducerInstance(_))
        }
        BackendEnvelopeKind::Artifact
        | BackendEnvelopeKind::FinalArtifact
        | BackendEnvelopeKind::Unavailable
        | BackendEnvelopeKind::CompletedWithoutArtifact
        | BackendEnvelopeKind::DegradedLogical => {
            matches!(route, BackendRouteIdentity::Delivery(route) if route.route_edge_id().get() != 0 && route.sequence().get() != 0)
        }
        BackendEnvelopeKind::Ack => true,
    };
    valid
        .then_some(())
        .ok_or(BackendTransportError::IdentityKindMismatch(kind))
}

#[allow(
    dead_code,
    reason = "Retained for staged backend runtime-filter domain and materialization integration."
)]
fn validate_presence(
    required: bool,
    present: bool,
    kind: BackendEnvelopeKind,
    producer_open: bool,
) -> Result<(), BackendTransportError> {
    match (required, present, producer_open) {
        (true, false, true) => Err(BackendTransportError::ProducerOpenRequired(kind)),
        (false, true, true) => Err(BackendTransportError::ProducerOpenForbidden(kind)),
        (true, false, false) => Err(BackendTransportError::AcceptStatusRequired(kind)),
        (false, true, false) => Err(BackendTransportError::AcceptStatusForbidden(kind)),
        _ => Ok(()),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendIngressResult {
    status: BackendAcceptStatus,
    rejection_reason: Option<Arc<str>>,
}

impl BackendIngressResult {
    pub const fn accepted() -> Self {
        Self {
            status: BackendAcceptStatus::Accepted,
            rejection_reason: None,
        }
    }

    pub const fn duplicate() -> Self {
        Self {
            status: BackendAcceptStatus::Duplicate,
            rejection_reason: None,
        }
    }

    pub fn rejected(reason: impl Into<Arc<str>>) -> Result<Self, BackendTransportError> {
        let reason = reason.into();
        if reason.is_empty() {
            return Err(BackendTransportError::EmptyRejectionReason);
        }
        Ok(Self {
            status: BackendAcceptStatus::Rejected,
            rejection_reason: Some(reason),
        })
    }

    pub const fn status(&self) -> BackendAcceptStatus {
        self.status
    }

    pub fn rejection_reason(&self) -> Option<&str> {
        self.rejection_reason.as_deref()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendTransportFailOpenReason {
    Deadline,
    AttemptsExhausted,
    ContractRejected,
}

#[cfg(test)]
mod tests {
    use novarocks_execution::runtime_filter::{
        PartitionId, RuntimeFilterBindingId, RuntimeFilterChannelId,
    };

    use super::*;
    use crate::runtime_filter::domain::BackendParticipantIdentity;

    #[test]
    fn envelope_rejects_route_and_payload_shape_drift() {
        let participant = BackendParticipantIdentity::new(UniqueId::new(1, 2), 3);
        let channel = BackendChannelIdentity::new(
            participant,
            RuntimeFilterBindingId::new(4),
            RuntimeFilterChannelId::new(5),
        );
        let delivery = BackendRouteIdentity::Delivery(BackendDeliveryRouteIdentity::new(
            channel,
            BackendRouteEdgeId::new(6),
            BackendTransportSequence::new(1),
        ));
        let envelope = |kind, payload: &[u8]| {
            WorkerRuntimeFilterEnvelope::new(
                kind,
                channel,
                delivery,
                None,
                None,
                [7; 32],
                Arc::<[u8]>::from(payload),
            )
        };
        assert!(envelope(BackendEnvelopeKind::Artifact, &[8, 9]).is_ok());
        assert_eq!(
            envelope(BackendEnvelopeKind::Contribution, &[1]).unwrap_err(),
            BackendTransportError::IdentityKindMismatch(BackendEnvelopeKind::Contribution)
        );
        assert_eq!(
            envelope(BackendEnvelopeKind::Artifact, &[]).unwrap_err(),
            BackendTransportError::PayloadRequired(BackendEnvelopeKind::Artifact)
        );
    }

    #[test]
    fn contribution_identity_keeps_partition_and_sequence_coordinates() {
        let participant = BackendParticipantIdentity::new(UniqueId::new(1, 2), 3);
        let channel = BackendChannelIdentity::new(
            participant,
            RuntimeFilterBindingId::new(4),
            RuntimeFilterChannelId::new(5),
        );
        let identity = BackendContributionRouteIdentity::new(
            BackendProducerStreamIdentity::new(channel, UniqueId::new(6, 7), PartitionId::new(8)),
            BackendTransportSequence::new(9),
        );
        assert_eq!(identity.stream().partition_id(), PartitionId::new(8));
        assert_eq!(identity.sequence().get(), 9);
    }

    #[test]
    fn a_malformed_envelope_is_an_invariant_failure() {
        use novarocks_execution_types::failure::{FailureClass, FailureProjection};
        assert_eq!(
            BackendProducerOpenMetadata::try_new(0)
                .unwrap_err()
                .failure_fact()
                .class(),
            FailureClass::Invariant
        );
    }
}
