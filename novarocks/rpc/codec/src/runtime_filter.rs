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

//! Runtime filter envelope fields and wire invariants.
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::failure::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_proto as proto;
use novarocks_proto::filter::{RuntimeFilterAcceptStatus, RuntimeFilterEnvelopeKind};
use prost::Message;

/// RPC wire and rpc-route contracts, authored before transport projection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RpcFilterEnvelopeError {
    UnknownKind,
    UnspecifiedKind,
    MissingQuery,
    ZeroQuery,
    ZeroChannel,
    ZeroEpoch,
    MissingRoute,
    MissingRouteValue,
    MissingTaskKey,
    ZeroTaskKey,
    ZeroProducerBinding,
    ZeroRouteEdge,
    ZeroDeliverySequence,
    DigestWidth,
    Route(RuntimeFilterEnvelopeKind),
    PayloadRequired(RuntimeFilterEnvelopeKind),
    PayloadForbidden(RuntimeFilterEnvelopeKind),
    ProducerOpenRequired(RuntimeFilterEnvelopeKind),
    ProducerOpenForbidden(RuntimeFilterEnvelopeKind),
    AcceptStatusRequired(RuntimeFilterEnvelopeKind),
    AcceptStatusForbidden(RuntimeFilterEnvelopeKind),
}
impl std::fmt::Display for RpcFilterEnvelopeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownKind => f.write_str("runtime filter envelope kind is unknown"),
            Self::UnspecifiedKind => f.write_str("runtime filter envelope kind must be specified"),
            Self::MissingQuery => f.write_str("runtime filter query id is missing"),
            Self::ZeroQuery => f.write_str("runtime filter query id must be non-zero"),
            Self::ZeroChannel => f.write_str("runtime filter channel id must be non-zero"),
            Self::ZeroEpoch => f.write_str("runtime filter deployment epoch must be non-zero"),
            Self::MissingRoute => f.write_str("runtime filter route identity is missing"),
            Self::MissingRouteValue => {
                f.write_str("runtime filter route identity value is missing")
            }
            Self::MissingTaskKey => f.write_str("runtime filter task key is missing"),
            Self::ZeroTaskKey => f.write_str("runtime filter task key must be non-zero"),
            Self::ZeroProducerBinding => {
                f.write_str("runtime filter producer binding id must be non-zero")
            }
            Self::ZeroRouteEdge => f.write_str("runtime filter route edge id must be non-zero"),
            Self::ZeroDeliverySequence => {
                f.write_str("runtime filter delivery sequence must be non-zero")
            }
            Self::DigestWidth => {
                f.write_str("runtime filter schema digest must be exactly 32 bytes")
            }
            Self::Route(kind) => write!(
                f,
                "runtime filter envelope kind {kind:?} has an invalid route identity"
            ),
            Self::PayloadRequired(kind) => write!(
                f,
                "runtime filter envelope kind {kind:?} requires a payload"
            ),
            Self::PayloadForbidden(kind) => {
                write!(f, "runtime filter envelope kind {kind:?} forbids a payload")
            }
            Self::ProducerOpenRequired(kind) => write!(
                f,
                "runtime filter envelope kind {kind:?} requires producer-open metadata"
            ),
            Self::ProducerOpenForbidden(kind) => write!(
                f,
                "runtime filter envelope kind {kind:?} forbids producer-open metadata"
            ),
            Self::AcceptStatusRequired(kind) => write!(
                f,
                "runtime filter envelope kind {kind:?} requires an accept status"
            ),
            Self::AcceptStatusForbidden(kind) => write!(
                f,
                "runtime filter envelope kind {kind:?} forbids an accept status"
            ),
        }
    }
}
impl std::error::Error for RpcFilterEnvelopeError {}
impl FailureProjection for RpcFilterEnvelopeError {
    fn failure_fact(&self) -> FailureFact {
        let code = match self {
            Self::UnknownKind => 9500,
            Self::UnspecifiedKind => 9501,
            Self::MissingQuery => 9502,
            Self::ZeroQuery => 9503,
            Self::ZeroChannel => 9504,
            Self::ZeroEpoch => 9505,
            Self::MissingRoute => 9506,
            Self::MissingRouteValue => 9507,
            Self::MissingTaskKey => 9508,
            Self::ZeroTaskKey => 9509,
            Self::ZeroProducerBinding => 9510,
            Self::ZeroRouteEdge => 9511,
            Self::ZeroDeliverySequence => 9512,
            Self::DigestWidth => 9513,
            Self::Route(_) => 9520,
            Self::PayloadRequired(_) => 9521,
            Self::PayloadForbidden(_) => 9522,
            Self::ProducerOpenRequired(_) => 9523,
            Self::ProducerOpenForbidden(_) => 9524,
            Self::AcceptStatusRequired(_) => 9525,
            Self::AcceptStatusForbidden(_) => 9526,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Route {
    Contribution {
        producer_binding_id: u32,
        task_key: UniqueId,
        partition_id: u32,
        sequence: u64,
    },
    Delivery {
        route_edge_id: u64,
        sequence: u64,
    },
    ProducerInstance {
        producer_binding_id: u32,
        task_key: UniqueId,
    },
}

pub struct EnvelopeFields {
    pub kind: RuntimeFilterEnvelopeKind,
    pub query_id: UniqueId,
    pub channel_id: u32,
    pub deployment_epoch: u64,
    pub route: Route,
    pub local_partition_count: Option<u32>,
}

pub struct DecodedEnvelope {
    pub fields: EnvelopeFields,
    pub route_identity: proto::filter::RuntimeFilterRouteIdentity,
    pub schema_digest: Vec<u8>,
    pub payload: Vec<u8>,
}
pub fn decode(
    request: proto::filter::RuntimeFilterEnvelope,
) -> Result<DecodedEnvelope, RpcFilterEnvelopeError> {
    let proto::filter::RuntimeFilterEnvelope {
        kind,
        query_id,
        channel_id,
        deployment_epoch,
        route_identity,
        schema_digest,
        payload,
        producer_open,
    } = request;
    let kind = proto::filter::RuntimeFilterEnvelopeKind::try_from(kind)
        .map_err(|_| RpcFilterEnvelopeError::UnknownKind)?;

    if kind == RuntimeFilterEnvelopeKind::Unspecified {
        return Err(RpcFilterEnvelopeError::UnspecifiedKind);
    }
    let query_id = query_id.ok_or(RpcFilterEnvelopeError::MissingQuery)?;
    let query_id = UniqueId::new(query_id.hi, query_id.lo);
    if query_id == UniqueId::new(0, 0) {
        return Err(RpcFilterEnvelopeError::ZeroQuery);
    }
    if channel_id == 0 {
        return Err(RpcFilterEnvelopeError::ZeroChannel);
    }
    if deployment_epoch == 0 {
        return Err(RpcFilterEnvelopeError::ZeroEpoch);
    }
    let route_identity = route_identity.ok_or(RpcFilterEnvelopeError::MissingRoute)?;
    let route = decode_route_identity(&route_identity)?;
    // Presence is a kind-level wire invariant. Validate it before parsing the
    // metadata body so a forbidden field is never reported as a malformed
    // producer-open value.
    validate_rpc_presence(kind, producer_open.is_some(), false)?;

    Ok(DecodedEnvelope {
        fields: EnvelopeFields {
            kind,
            query_id,
            channel_id,
            deployment_epoch,
            route,
            local_partition_count: producer_open.map(|v| v.local_partition_count),
        },
        route_identity,
        schema_digest,
        payload,
    })
}
pub fn digest(bytes: &[u8]) -> Result<[u8; 32], RpcFilterEnvelopeError> {
    bytes
        .try_into()
        .map_err(|_| RpcFilterEnvelopeError::DigestWidth)
}
pub fn rpc_kind_requires_payload(kind: RuntimeFilterEnvelopeKind) -> bool {
    matches!(
        kind,
        RuntimeFilterEnvelopeKind::Contribution
            | RuntimeFilterEnvelopeKind::Artifact
            | RuntimeFilterEnvelopeKind::FinalArtifact
            | RuntimeFilterEnvelopeKind::ProducerUnavailable
            | RuntimeFilterEnvelopeKind::TaskMembership
            | RuntimeFilterEnvelopeKind::Unavailable
            | RuntimeFilterEnvelopeKind::DegradedLogical
    )
}

pub fn validate_rpc_route(
    kind: RuntimeFilterEnvelopeKind,
    route: Route,
) -> Result<(), RpcFilterEnvelopeError> {
    let valid = match kind {
        RuntimeFilterEnvelopeKind::Unspecified => {
            return Err(RpcFilterEnvelopeError::UnspecifiedKind);
        }
        RuntimeFilterEnvelopeKind::Contribution | RuntimeFilterEnvelopeKind::ProducerClosed => {
            matches!(route, Route::Contribution { .. })
        }
        RuntimeFilterEnvelopeKind::ProducerUnavailable
        | RuntimeFilterEnvelopeKind::TaskMembership => {
            matches!(route, Route::ProducerInstance { .. })
        }
        RuntimeFilterEnvelopeKind::Artifact
        | RuntimeFilterEnvelopeKind::FinalArtifact
        | RuntimeFilterEnvelopeKind::Unavailable
        | RuntimeFilterEnvelopeKind::CompletedWithoutArtifact
        | RuntimeFilterEnvelopeKind::DegradedLogical => {
            matches!(route, Route::Delivery { .. })
        }
        RuntimeFilterEnvelopeKind::Ack => matches!(route, Route::Contribution { .. }),
    };
    valid
        .then_some(())
        .ok_or(RpcFilterEnvelopeError::Route(kind))
}

pub fn validate_rpc_presence(
    kind: RuntimeFilterEnvelopeKind,
    has_producer_open: bool,
    has_accept_status: bool,
) -> Result<(), RpcFilterEnvelopeError> {
    let producer_open_required = matches!(
        kind,
        RuntimeFilterEnvelopeKind::Contribution | RuntimeFilterEnvelopeKind::ProducerClosed
    );
    if producer_open_required && !has_producer_open {
        return Err(RpcFilterEnvelopeError::ProducerOpenRequired(kind));
    }
    if !producer_open_required && has_producer_open {
        return Err(RpcFilterEnvelopeError::ProducerOpenForbidden(kind));
    }
    let accept_status_required = kind == RuntimeFilterEnvelopeKind::Ack;
    if accept_status_required && !has_accept_status {
        return Err(RpcFilterEnvelopeError::AcceptStatusRequired(kind));
    }
    if !accept_status_required && has_accept_status {
        return Err(RpcFilterEnvelopeError::AcceptStatusForbidden(kind));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeFilterEnvelopeLengthOverflow;
impl std::fmt::Display for RuntimeFilterEnvelopeLengthOverflow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("runtime filter envelope encoded length overflows usize")
    }
}
impl std::error::Error for RuntimeFilterEnvelopeLengthOverflow {}

impl EnvelopeFields {
    pub fn encode(
        self,
        schema_digest: Vec<u8>,
        payload: Vec<u8>,
    ) -> proto::filter::RuntimeFilterEnvelope {
        proto::filter::RuntimeFilterEnvelope {
            kind: self.kind as i32,
            query_id: Some(proto::common::UniqueId {
                hi: self.query_id.high(),
                lo: self.query_id.low(),
            }),
            channel_id: self.channel_id,
            deployment_epoch: self.deployment_epoch,
            route_identity: Some(self.route.encode()),
            schema_digest,
            payload,
            producer_open: self.local_partition_count.map(|local_partition_count| {
                proto::filter::RuntimeFilterProducerOpenMetadata {
                    local_partition_count,
                }
            }),
        }
    }
    /// Exact protobuf bytes, not canonical payload stock or a memory grant. The
    /// generated inline metadata and Prost's original length primitives remain
    /// authors. No bytes are scanned/copied and no heap backing is created. Empty
    /// plain bytes are omitted, as in the generated Message implementation.
    pub fn encoded_len(
        self,
        digest_len: usize,
        payload_len: usize,
    ) -> Result<usize, RuntimeFilterEnvelopeLengthOverflow> {
        const DIGEST_FIELD_NUMBER: u32 = 6;
        const PAYLOAD_FIELD_NUMBER: u32 = 7;
        let metadata = self.encode(Vec::new(), Vec::new()).encoded_len();
        let digest = bytes_field_encoded_len(DIGEST_FIELD_NUMBER, digest_len)?;
        let payload = bytes_field_encoded_len(PAYLOAD_FIELD_NUMBER, payload_len)?;
        metadata
            .checked_add(digest)
            .and_then(|n| n.checked_add(payload))
            .ok_or(RuntimeFilterEnvelopeLengthOverflow)
    }
}
fn bytes_field_encoded_len(
    tag: u32,
    len: usize,
) -> Result<usize, RuntimeFilterEnvelopeLengthOverflow> {
    if len == 0 {
        return Ok(0);
    }
    prost::encoding::key_len(tag)
        .checked_add(prost::length_delimiter_len(len))
        .and_then(|n| n.checked_add(len))
        .ok_or(RuntimeFilterEnvelopeLengthOverflow)
}

pub fn decode_response(
    response: proto::filter::RuntimeFilterEnvelopeResponse,
) -> Result<(Route, RuntimeFilterAcceptStatus), String> {
    let identity = response
        .acked_route_identity
        .as_ref()
        .ok_or_else(|| "runtime filter ACK route identity is missing".to_string())
        .and_then(|identity| decode_route_identity(identity).map_err(|error| error.to_string()))?;
    let status = match proto::filter::RuntimeFilterAcceptStatus::try_from(response.accept_status) {
        Ok(proto::filter::RuntimeFilterAcceptStatus::Accepted) => {
            RuntimeFilterAcceptStatus::Accepted
        }
        Ok(proto::filter::RuntimeFilterAcceptStatus::Duplicate) => {
            RuntimeFilterAcceptStatus::Duplicate
        }
        Ok(proto::filter::RuntimeFilterAcceptStatus::Rejected) => {
            RuntimeFilterAcceptStatus::Rejected
        }
        Ok(proto::filter::RuntimeFilterAcceptStatus::Unspecified) => {
            return Err("runtime filter ACK accept status must be specified".to_string());
        }
        Err(_) => return Err("runtime filter ACK accept status is unknown".to_string()),
    };
    match status {
        RuntimeFilterAcceptStatus::Accepted | RuntimeFilterAcceptStatus::Duplicate
            if !response.rejection_reason.is_empty() =>
        {
            return Err("runtime filter successful ACK carried a rejection reason".to_string());
        }
        RuntimeFilterAcceptStatus::Rejected if response.rejection_reason.trim().is_empty() => {
            return Err("runtime filter rejected ACK omitted its rejection reason".to_string());
        }
        _ => {}
    }
    Ok((identity, status))
}

impl Route {
    fn encode(self) -> proto::filter::RuntimeFilterRouteIdentity {
        use proto::filter::runtime_filter_route_identity::Value;

        let value = match self {
            Route::Contribution {
                producer_binding_id,
                task_key,
                partition_id,
                sequence,
            } => Value::Contribution(proto::filter::RuntimeFilterContributionRouteIdentity {
                producer_binding_id,
                task_key: Some(proto::common::UniqueId {
                    hi: task_key.high(),
                    lo: task_key.low(),
                }),
                partition_id,
                sequence,
            }),
            Route::Delivery {
                route_edge_id,
                sequence,
            } => Value::Delivery(proto::filter::RuntimeFilterDeliveryRouteIdentity {
                route_edge_id: route_edge_id
                    .try_into()
                    .expect("RPC wire route-edge id is u32"),
                sequence,
            }),
            Route::ProducerInstance {
                producer_binding_id,
                task_key,
            } => {
                Value::ProducerInstance(proto::filter::RuntimeFilterProducerInstanceRouteIdentity {
                    producer_binding_id,
                    task_key: Some(proto::common::UniqueId {
                        hi: task_key.high(),
                        lo: task_key.low(),
                    }),
                })
            }
        };
        proto::filter::RuntimeFilterRouteIdentity { value: Some(value) }
    }
}
pub fn decode_route_identity(
    route_identity: &proto::filter::RuntimeFilterRouteIdentity,
) -> Result<Route, RpcFilterEnvelopeError> {
    use proto::filter::runtime_filter_route_identity::Value;

    match route_identity.value.as_ref() {
        Some(Value::Contribution(identity)) => {
            let task_key = identity
                .task_key
                .ok_or(RpcFilterEnvelopeError::MissingTaskKey)?;
            let task_key = UniqueId::new(task_key.hi, task_key.lo);
            if identity.producer_binding_id == 0 {
                return Err(RpcFilterEnvelopeError::ZeroProducerBinding);
            }
            if task_key == UniqueId::new(0, 0) {
                return Err(RpcFilterEnvelopeError::ZeroTaskKey);
            }

            Ok(Route::Contribution {
                producer_binding_id: identity.producer_binding_id,
                task_key,
                partition_id: identity.partition_id,
                sequence: identity.sequence,
            })
        }
        Some(Value::Delivery(identity)) => {
            if identity.route_edge_id == 0 {
                return Err(RpcFilterEnvelopeError::ZeroRouteEdge);
            }
            if identity.sequence == 0 {
                return Err(RpcFilterEnvelopeError::ZeroDeliverySequence);
            }

            Ok(Route::Delivery {
                route_edge_id: u64::from(identity.route_edge_id),
                sequence: identity.sequence,
            })
        }
        Some(Value::ProducerInstance(identity)) => {
            let task_key = identity
                .task_key
                .ok_or(RpcFilterEnvelopeError::MissingTaskKey)?;
            let task_key = UniqueId::new(task_key.hi, task_key.lo);
            if identity.producer_binding_id == 0 {
                return Err(RpcFilterEnvelopeError::ZeroProducerBinding);
            }
            if task_key == UniqueId::new(0, 0) {
                return Err(RpcFilterEnvelopeError::ZeroTaskKey);
            }

            Ok(Route::ProducerInstance {
                producer_binding_id: identity.producer_binding_id,
                task_key,
            })
        }
        None => Err(RpcFilterEnvelopeError::MissingRouteValue),
    }
}
