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

//! Task and query-context domain codec.
//!
//! Two domains have no transport-neutral content type: a connector split
//! batch is connector wire data, and a runtime filter envelope is a generated
//! message the filter runtime consumes directly. Both therefore travel as a
//! [`WireContent`] handle, which answers the neutral `CodecOwnedContent`
//! capability while keeping the typed message reachable for the role that
//! actually consumes it.
//!
//! Credential material is different again: it is confidential, so it takes
//! part in no digest at all. [`WireCredential`] implements
//! `ConfidentialContent`, which has neither `Debug` nor a fingerprint, and
//! answers only whether it is byte-identical to what is installed.

use std::fmt;
use std::sync::{Arc, OnceLock};

use novarocks_connector_types::QueryCredentials;
use novarocks_execution_types::task_execution::domain::{
    CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, DomainVersion, ExchangeEdgeId, PlanNodeId, SplitSequence, SplitWatermark,
};
use novarocks_execution_types::task_execution::operation::{
    CredentialUpdate, NodeExecutionDomainUpdate, PlanNodeSplitReceipt, SplitAssignmentIntent,
    TaskDomainUpdate,
};
use novarocks_execution_types::{CatalogManagementMode, TaskIdentity};
use novarocks_proto::{catalog, novarocks};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::catalog::NodeExecutionCatalogAssignment;
use crate::connector_read::SplitAssignment;
use crate::lifecycle::{
    decode_credential_lease_descriptor, validate_initial_credential_lease_descriptors,
};
use crate::{FieldPath, ProtocolError};

use crate::{invalid, missing, out_of_range};
use novarocks_connector_api::connector::CredentialLeaseDescriptor;

/// Maximum shared domain receipts in a NodeExecution acknowledgement.
pub const MAX_NODE_DOMAIN_RECEIPTS: usize = 256;

/// Largest encoded dynamic filter payload one domain may carry.
///
/// This is enforced where the payload *arrives*, not only where it is read
/// back. A task retains what it accepted and a fetch has to be able to return
/// it, so accepting a payload larger than a fetch may carry would build a
/// domain that can be advertised and never delivered.
pub const MAX_DYNAMIC_FILTER_ENCODED_BYTES: usize = 16 * 1024 * 1024;

/// Content whose stored representation is a generated message.
///
/// The domain tag keeps one domain's fingerprint from ever colliding with
/// another's, so a split batch and a filter envelope that happen to encode to
/// the same bytes still compare as different content.
pub struct WireContent<T> {
    wire: T,
    domain_tag: &'static [u8],
    encoded_len: usize,
    /// Computed for the first reader. Most content is never compared.
    fingerprint: OnceLock<ContentFingerprint>,
}

impl<T: Message> WireContent<T> {
    pub fn new(domain_tag: &'static [u8], wire: T) -> Self {
        Self {
            encoded_len: wire.encoded_len(),
            wire,
            domain_tag,
            fingerprint: OnceLock::new(),
        }
    }

    /// The typed message, for the role that consumes this domain.
    pub const fn wire(&self) -> &T {
        &self.wire
    }
}

impl<T> fmt::Debug for WireContent<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WireContent")
            .field("fingerprint", &self.fingerprint.get())
            .field("encoded_len", &self.encoded_len)
            .finish()
    }
}

impl<T: Message + 'static> CodecOwnedContent for WireContent<T> {
    fn fingerprint(&self) -> ContentFingerprint {
        *self.fingerprint.get_or_init(|| {
            let mut hasher = Sha256::new();
            hasher.update(self.domain_tag);
            hasher.update(self.wire.encode_to_vec());
            let digest = hasher.finalize();
            let mut bytes = [0u8; 16];
            bytes.copy_from_slice(&digest[..16]);
            ContentFingerprint::from_bytes(bytes)
        })
    }

    fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    fn stored_representation(&self) -> Option<&(dyn std::any::Any + 'static)> {
        Some(self)
    }
}

/// Recovers the generated message stored behind a neutral content handle.
///
/// The type parameter is the whole contract: a caller states which message it
/// expects for the domain it is handling, and a handle carrying anything else
/// answers `None`. There is no "closest match" and no untyped byte view, so a
/// consumer that names the wrong type fails closed rather than misreading a
/// neighbouring domain's payload.
///
/// A `None` therefore means one of two things, and both are the same verdict
/// for the caller: the handle is not one this codec produced, or it holds a
/// different message than the one asked for.
pub fn stored_message<T: Message + 'static>(content: &dyn CodecOwnedContent) -> Option<&T> {
    content
        .stored_representation()?
        .downcast_ref::<WireContent<T>>()
        .map(WireContent::wire)
}

/// Recovers the credential material stored behind a neutral confidential
/// handle.
///
/// Separate from [`stored_message`] because what it returns is a secret. The
/// only legitimate caller is the owner that installs the material into its
/// slot; see [`ConfidentialContent::stored_representation`].
pub fn stored_credential(content: &dyn ConfidentialContent) -> Option<&WireCredential> {
    content
        .stored_representation()?
        .downcast_ref::<WireCredential>()
}

const SPLIT_DOMAIN_TAG: &[u8] = b"novarocks.task_execution.split_assignment.v1";
const TASK_FILTER_DOMAIN_TAG: &[u8] = b"novarocks.task_execution.task_dynamic_filter.v1";
pub const MANAGED_CATALOG_DOMAIN_TAG: &[u8] = b"novarocks.task_execution.catalog_assignment.v1";

pub(crate) fn decode_catalog_assignment(
    assignment: Option<&catalog::NodeExecutionCatalogAssignment>,
    path: FieldPath,
) -> Result<(Arc<dyn CodecOwnedContent>, CatalogManagementMode), ProtocolError> {
    let path = path.field("catalog_assignment");
    let assignment = assignment.ok_or_else(|| {
        missing(
            path.clone(),
            "a node execution catalog assignment is required",
        )
    })?;
    let mode = NodeExecutionCatalogAssignment::from_proto(assignment, path)?.mode();
    Ok((
        Arc::new(WireContent::new(
            MANAGED_CATALOG_DOMAIN_TAG,
            assignment.clone(),
        )),
        mode,
    ))
}

const SHARED_FILTER_DOMAIN_TAG: &[u8] = b"novarocks.task_execution.shared_dynamic_filter.v1";

/// The initial header carries confidential per-catalog overrides alongside
/// storage announcements. Only storage descriptors can rotate. The complete
/// original binding participates in replay comparison without a public digest.
pub struct WireCredential {
    query_credentials: QueryCredentials,
    query_wire_len: usize,
    leases: Vec<CredentialLeaseDescriptor>,
    /// The received bytes, retained so a rotation re-encodes to exactly what
    /// arrived rather than to whatever a re-encode of the decoded value would
    /// produce.
    descriptors: Vec<novarocks::CredentialLeaseDescriptor>,
    encoded_len: usize,
}

/// Renders how many scopes are announced and how large the announcement is.
impl fmt::Debug for WireCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WireCredential")
            .field("leases", &self.leases.len())
            .field("encoded_len", &self.encoded_len)
            .finish()
    }
}

impl WireCredential {
    /// Decodes and validates one rotation's descriptor list.
    ///
    /// Cardinality, ordering and per-entry bounds are delegated to the
    /// lifecycle validator, which is the single authority over that shape.
    pub fn decode(
        descriptors: &[novarocks::CredentialLeaseDescriptor],
        path: FieldPath,
    ) -> Result<Self, ProtocolError> {
        validate_initial_credential_lease_descriptors(descriptors, path.clone())?;
        let mut leases = Vec::with_capacity(descriptors.len());
        for (index, descriptor) in descriptors.iter().enumerate() {
            leases.push(decode_credential_lease_descriptor(
                descriptor.clone(),
                path.clone().field("descriptors").index(index),
            )?);
        }
        Ok(Self {
            leases,
            query_credentials: QueryCredentials::default(),
            query_wire_len: 0,
            descriptors: descriptors.to_vec(),
            encoded_len: descriptors.iter().map(Message::encoded_len).sum(),
        })
    }

    /// The announced scopes, for the backend's credential slot owner.
    pub fn leases(&self) -> &[CredentialLeaseDescriptor] {
        &self.leases
    }

    pub fn with_query_credentials(mut self, credentials: QueryCredentials) -> Self {
        self.query_credentials = credentials;
        self.query_wire_len = self
            .encode_query_credentials()
            .map(|item| prost::encoding::message::encoded_len(14, &item))
            .sum();
        self
    }

    pub fn query_credentials(&self) -> &QueryCredentials {
        &self.query_credentials
    }

    pub(crate) fn query_wire_len(&self) -> usize {
        self.query_wire_len
    }

    pub(crate) fn encode_query_credentials(
        &self,
    ) -> impl Iterator<Item = novarocks::QueryLoginOverride> {
        self.query_credentials
            .iter()
            .map(|(handle, fields)| novarocks::QueryLoginOverride {
                owner: Some(crate::catalog::encode_catalog_handle(handle)),
                user: fields.user.as_deref().map(str::to_owned),
                password: fields.password.as_deref().map(str::to_owned),
            })
    }

    pub fn is_empty(&self) -> bool {
        self.leases.is_empty() && self.query_credentials.is_empty()
    }

    pub fn descriptors(&self) -> &[novarocks::CredentialLeaseDescriptor] {
        &self.descriptors
    }
}

impl ConfidentialContent for WireCredential {
    fn encoded_len(&self) -> usize {
        self.encoded_len + self.query_wire_len
    }

    fn matches(&self, other: &dyn ConfidentialContent) -> bool {
        // Both sides are produced by this codec in practice, so the byte-exact
        // comparison is the one that runs. A handle that is not one of ours
        // cannot be compared at all: answering by size would call two
        // different secrets of equal length identical, which would turn a
        // same-epoch rotation conflict into a silent acknowledgement.
        match stored_credential(other) {
            Some(other) => self.matches_exact(other),
            None => false,
        }
    }

    fn stored_representation(&self) -> Option<&(dyn std::any::Any + 'static)> {
        Some(self)
    }
}

impl WireCredential {
    /// Byte-exact comparison against another decoded announcement.
    pub fn matches_exact(&self, other: &Self) -> bool {
        self.descriptors == other.descriptors
            && self
                .query_credentials
                .iter()
                .map(|(handle, login)| (handle, &login.user, &login.password))
                .eq(other
                    .query_credentials
                    .iter()
                    .map(|(handle, login)| (handle, &login.user, &login.password)))
    }
}

/// Decode exactly one ordinary update. Withdrawals have a separate RPC.
pub fn decode_task_domain(
    domain: &novarocks::update_task_request::Update,
    path: FieldPath,
) -> Result<TaskDomainUpdate, ProtocolError> {
    match domain {
        novarocks::update_task_request::Update::SplitAssignment(split) => {
            let split_path = path.field("split_assignment");
            let assignment = SplitAssignment::parse(split.clone(), split_path.clone())?;
            let node = PlanNodeId::new(assignment.plan_node_id()).map_err(|error| {
                out_of_range(split_path.field("plan_node_id"), error.to_string())
            })?;
            let content = WireContent::new(SPLIT_DOMAIN_TAG, assignment.as_proto().clone());
            let offer = assignment.offer();
            let intent = SplitAssignmentIntent::new(
                node,
                offer,
                Arc::new(content) as Arc<dyn CodecOwnedContent>,
            );
            Ok(TaskDomainUpdate::SplitAssignment(intent))
        }
        novarocks::update_task_request::Update::DynamicFilter(filter) => {
            let filter_path = path.field("dynamic_filter");
            let version = DomainVersion::new(filter.version).map_err(|error| {
                invalid(filter_path.clone().field("version"), error.to_string())
            })?;
            let envelope = filter.envelope.clone().ok_or_else(|| {
                missing(
                    filter_path.clone().field("envelope"),
                    "task dynamic filter requires an envelope",
                )
            })?;
            let content = WireContent::new(TASK_FILTER_DOMAIN_TAG, envelope);
            if content.encoded_len > MAX_DYNAMIC_FILTER_ENCODED_BYTES {
                return Err(out_of_range(
                    filter_path.field("envelope"),
                    "dynamic filter payload exceeds what a fetch can return",
                ));
            }
            Ok(TaskDomainUpdate::TaskDynamicFilter {
                version,
                payload: Arc::new(content),
            })
        }
        novarocks::update_task_request::Update::OpenExchangeEdges(open) => {
            let open_path = path.field("open_exchange_edges");
            if open.edge_ids.is_empty() {
                return Err(missing(
                    open_path.clone().field("edge_ids"),
                    "an edge-open must name at least one edge",
                ));
            }
            let mut edges = Vec::with_capacity(open.edge_ids.len());
            for (index, edge) in open.edge_ids.iter().enumerate() {
                edges.push(ExchangeEdgeId::new(*edge).map_err(|error| {
                    invalid(
                        open_path.clone().field("edge_ids").index(index),
                        error.to_string(),
                    )
                })?);
            }
            Ok(TaskDomainUpdate::OpenExchangeEdges { edges })
        }
    }
}

pub(crate) fn decode_destinations(
    values: &[novarocks::CloseExchangeDestinationDomain],
    path: FieldPath,
) -> Result<Vec<(ExchangeEdgeId, TaskIdentity)>, ProtocolError> {
    if values.is_empty() {
        return Err(missing(path, "withdrawal names no destinations"));
    }
    values
        .iter()
        .enumerate()
        .map(|(i, value)| {
            let path = path.clone().index(i);
            let edge = ExchangeEdgeId::new(value.edge_id)
                .map_err(|e| invalid(path.clone().field("edge_id"), e.to_string()))?;
            let field = path.field("destination_task");
            let dest = value
                .destination_task
                .as_ref()
                .ok_or_else(|| missing(field.clone(), "withdrawal requires a task identity"))?;
            Ok((edge, crate::identity::decode_task_identity(dest, field)?))
        })
        .collect()
}

pub(crate) fn encode_destinations(
    values: &[(ExchangeEdgeId, TaskIdentity)],
) -> Vec<novarocks::CloseExchangeDestinationDomain> {
    values
        .iter()
        .map(|(edge, task)| novarocks::CloseExchangeDestinationDomain {
            edge_id: edge.get(),
            destination_task: Some(crate::identity::encode_task_identity(*task)),
        })
        .collect()
}

/// Encodes one query-context domain change the owner holds neutrally.
///
/// The credential arm is the reason this cannot be shared with its task-scoped
/// sibling: its payload is a secret, so it is recovered through the
/// confidential projection rather than the ordinary one, and the whole lease
/// table travels with every rotation.
pub fn encode_neutral_node_execution_domain(
    value: &NodeExecutionDomainUpdate,
    path: FieldPath,
) -> Result<novarocks::NodeExecutionDomainUpdate, ProtocolError> {
    let domain = match value {
        NodeExecutionDomainUpdate::CatalogBinding { version, payload } => {
            let assignment =
                stored_message::<catalog::NodeExecutionCatalogAssignment>(payload.as_ref())
                    .ok_or_else(|| {
                        invalid(
                            path.field("catalog_binding"),
                            "catalog binding payload is not codec-produced",
                        )
                    })?;
            novarocks::node_execution_domain_update::Domain::CatalogBinding(
                novarocks::NodeExecutionCatalogDomain {
                    version: version.get(),
                    catalog_assignment: Some(assignment.clone()),
                },
            )
        }
        NodeExecutionDomainUpdate::SharedDynamicFilter { version, payload } => {
            let contribution =
                stored_message::<novarocks::RuntimeFilterContribution>(payload.as_ref())
                    .ok_or_else(|| {
                        invalid(
                            path.field("shared_dynamic_filter"),
                            "shared filter payload is not a codec-produced contribution",
                        )
                    })?;
            novarocks::node_execution_domain_update::Domain::SharedDynamicFilter(
                novarocks::NodeExecutionSharedDynamicFilterDomain {
                    version: version.get(),
                    contribution: Some(contribution.clone()),
                },
            )
        }
        NodeExecutionDomainUpdate::Credential(update) => {
            let material = stored_credential(update.material().as_ref()).ok_or_else(|| {
                invalid(
                    path.clone().field("credential"),
                    "credential payload is not codec-produced material",
                )
            })?;
            if !material.query_credentials().is_empty() {
                return Err(invalid(
                    path.field("credential"),
                    "query credentials can only be installed at node execution creation",
                ));
            }
            novarocks::node_execution_domain_update::Domain::Credential(
                novarocks::NodeExecutionCredentialDomain {
                    credential_domain_id: update.credential_domain_id().get(),
                    epoch: update.epoch().get(),
                    descriptors: material.descriptors().to_vec(),
                },
            )
        }
    };
    Ok(novarocks::NodeExecutionDomainUpdate {
        domain: Some(domain),
    })
}

/// Wraps one split assignment as the codec-owned payload a domain carries.
///
/// The domain separation tag stays private here. A caller that built its own
/// `WireContent` would have to name the tag, and a wrong tag produces a
/// payload that decodes as a different domain's content -- which is exactly
/// the confusion the tag exists to prevent.
pub fn wire_split_assignment(
    assignment: novarocks_proto::connector_read::SplitAssignment,
) -> Arc<dyn CodecOwnedContent> {
    Arc::new(WireContent::new(SPLIT_DOMAIN_TAG, assignment))
}

/// Wraps one runtime filter envelope as the codec-owned payload a task's
/// dynamic filter domain carries.
///
/// The same tag serves both directions of that domain: a coordinator push decodes
/// through [`decode_task_domain`], and a backend that advertised a domain
/// retains this so [`encode_task_dynamic_filter_domain`] can project it back
/// onto a fetch response. Keeping the tag private is what stops a producer from
/// retaining content under a tag that would decode as another domain.
pub fn wire_task_dynamic_filter(
    envelope: novarocks_proto::filter::RuntimeFilterEnvelope,
) -> Arc<dyn CodecOwnedContent> {
    Arc::new(WireContent::new(TASK_FILTER_DOMAIN_TAG, envelope))
}

/// Encodes one task-scoped domain change the owner holds neutrally.
///
/// The neutral update carries its payload behind a fingerprint, so this
/// projects it back to the message it was built from. A payload this codec did
/// not produce, or one holding a different message than its domain implies, is
/// refused: encoding it as an empty or default body would put a request on the
/// wire that says something the owner never decided.
pub fn encode_neutral_task_domain(
    value: &TaskDomainUpdate,
    path: FieldPath,
) -> Result<novarocks::update_task_request::Update, ProtocolError> {
    let domain = match value {
        TaskDomainUpdate::SplitAssignment(intent) => {
            let assignment = stored_message::<novarocks_proto::connector_read::SplitAssignment>(
                intent.payload().as_ref(),
            )
            .ok_or_else(|| {
                invalid(
                    path.field("split_assignment"),
                    "split assignment payload is not a codec-produced assignment",
                )
            })?;
            novarocks::update_task_request::Update::SplitAssignment(assignment.clone())
        }
        TaskDomainUpdate::TaskDynamicFilter { version, payload } => {
            let envelope = stored_message::<novarocks_proto::filter::RuntimeFilterEnvelope>(
                payload.as_ref(),
            )
            .ok_or_else(|| {
                invalid(
                    path.field("dynamic_filter"),
                    "dynamic filter payload is not a codec-produced runtime filter envelope",
                )
            })?;
            novarocks::update_task_request::Update::DynamicFilter(
                novarocks::TaskDynamicFilterDomain {
                    version: version.get(),
                    envelope: Some(envelope.clone()),
                },
            )
        }
        TaskDomainUpdate::OpenExchangeEdges { edges } => {
            novarocks::update_task_request::Update::OpenExchangeEdges(
                novarocks::OpenExchangeEdgesDomain {
                    edge_ids: edges.iter().map(|e| e.get()).collect(),
                },
            )
        }
        TaskDomainUpdate::CloseExchangeDestination { .. } => {
            return Err(invalid(path, "withdrawal requires the control method"));
        }
    };
    Ok(domain)
}

/// One decoded query-context domain change, with its typed content retained.
pub enum DecodedNodeExecutionDomain {
    CatalogBinding {
        version: DomainVersion,
        content: Arc<dyn CodecOwnedContent>,
    },
    SharedDynamicFilter {
        version: DomainVersion,
        content: Arc<WireContent<novarocks::RuntimeFilterContribution>>,
    },
    Credential {
        update: CredentialUpdate,
        descriptors: Vec<novarocks::CredentialLeaseDescriptor>,
        material: Arc<WireCredential>,
    },
}

impl DecodedNodeExecutionDomain {
    /// The neutral view the domain classifier consumes.
    pub fn as_neutral(&self) -> NodeExecutionDomainUpdate {
        match self {
            Self::CatalogBinding { version, content } => {
                NodeExecutionDomainUpdate::CatalogBinding {
                    version: *version,
                    payload: Arc::clone(content),
                }
            }
            Self::SharedDynamicFilter { version, content } => {
                NodeExecutionDomainUpdate::SharedDynamicFilter {
                    version: *version,
                    payload: Arc::clone(content) as Arc<dyn CodecOwnedContent>,
                }
            }
            Self::Credential { update, .. } => {
                NodeExecutionDomainUpdate::Credential(update.clone())
            }
        }
    }
}

/// Decodes a credential rotation.
pub fn decode_credential_domain(
    src: &novarocks::NodeExecutionCredentialDomain,
    path: FieldPath,
) -> Result<DecodedNodeExecutionDomain, ProtocolError> {
    decode_initial_credential_domain(src, QueryCredentials::default(), path)
}

pub(crate) fn decode_initial_credential_domain(
    src: &novarocks::NodeExecutionCredentialDomain,
    query_credentials: QueryCredentials,
    path: FieldPath,
) -> Result<DecodedNodeExecutionDomain, ProtocolError> {
    let epoch = CredentialEpoch::new(src.epoch)
        .map_err(|error| invalid(path.clone().field("epoch"), error.to_string()))?;
    let material = Arc::new(
        WireCredential::decode(&src.descriptors, path)?.with_query_credentials(query_credentials),
    );
    let update = CredentialUpdate::new(
        CredentialDomainId::new(src.credential_domain_id),
        epoch,
        Arc::clone(&material) as Arc<dyn ConfidentialContent>,
    );
    Ok(DecodedNodeExecutionDomain::Credential {
        update,
        descriptors: src.descriptors.clone(),
        material,
    })
}

/// Decodes one query-context domain change.
pub fn decode_node_execution_domain(
    src: &novarocks::NodeExecutionDomainUpdate,
    path: FieldPath,
) -> Result<DecodedNodeExecutionDomain, ProtocolError> {
    let domain = src.domain.as_ref().ok_or_else(|| {
        missing(
            path.clone(),
            "node execution domain update requires a domain",
        )
    })?;
    match domain {
        novarocks::node_execution_domain_update::Domain::CatalogBinding(catalog) => {
            let catalog_path = path.field("catalog_binding");
            let version = DomainVersion::new(catalog.version).map_err(|error| {
                invalid(catalog_path.clone().field("version"), error.to_string())
            })?;
            let (content, _) =
                decode_catalog_assignment(catalog.catalog_assignment.as_ref(), catalog_path)?;
            Ok(DecodedNodeExecutionDomain::CatalogBinding { version, content })
        }
        novarocks::node_execution_domain_update::Domain::SharedDynamicFilter(filter) => {
            let filter_path = path.field("shared_dynamic_filter");
            let version = DomainVersion::new(filter.version).map_err(|error| {
                invalid(filter_path.clone().field("version"), error.to_string())
            })?;
            let contribution = filter.contribution.clone().ok_or_else(|| {
                missing(
                    filter_path.field("contribution"),
                    "shared dynamic filter requires a contribution",
                )
            })?;
            Ok(DecodedNodeExecutionDomain::SharedDynamicFilter {
                version,
                content: Arc::new(WireContent::new(SHARED_FILTER_DOMAIN_TAG, contribution)),
            })
        }
        novarocks::node_execution_domain_update::Domain::Credential(credential) => {
            decode_credential_domain(credential, path.field("credential"))
        }
    }
}

/// Why a retained dynamic filter domain cannot be put on the wire.
///
/// Both variants are invariant violations inside this process rather than
/// something a caller can cause, which is why neither has an in-band form: a
/// payload this codec did not produce, or one it accepted above the fetch
/// bound, means an owner somewhere stored content it could never deliver.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum DynamicFilterProjectionError {
    /// The handle does not carry a filter envelope this codec stored.
    NotAFilterEnvelope,
    /// The retained payload is larger than a fetch may carry.
    PayloadTooLarge { limit: usize, actual: usize },
}

impl fmt::Display for DynamicFilterProjectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAFilterEnvelope => formatter
                .write_str("retained dynamic filter payload is not a runtime filter envelope"),
            Self::PayloadTooLarge { limit, actual } => write!(
                formatter,
                "retained dynamic filter payload is {actual} bytes, above the {limit} byte fetch \
                 bound"
            ),
        }
    }
}

impl std::error::Error for DynamicFilterProjectionError {}

impl novarocks_execution_types::failure::FailureProjection for DynamicFilterProjectionError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        // Both variants violate this codec's retained-content contract. The
        // oversized value is an undeliverable stored payload, not admission.
        let code = match self {
            Self::NotAFilterEnvelope => 820,
            Self::PayloadTooLarge { .. } => 821,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// Account for the repeated message field, including every tag and length prefix.
pub fn check_dynamic_filter_list(
    domains: &[novarocks::TaskDynamicFilterDomain],
) -> Result<(), DynamicFilterProjectionError> {
    let actual = prost::encoding::message::encoded_len_repeated(3, domains);
    if actual > MAX_DYNAMIC_FILTER_ENCODED_BYTES {
        return Err(DynamicFilterProjectionError::PayloadTooLarge {
            limit: MAX_DYNAMIC_FILTER_ENCODED_BYTES,
            actual,
        });
    }
    Ok(())
}

/// Projects one retained dynamic filter domain back onto the wire.
///
/// This is the read side of [`decode_task_domain`]'s filter branch: the owner
/// retains what a task advertised as codec-owned content, and this recovers
/// the envelope that content actually is. The version travels with it because
/// a domain payload without its token would not tell the coordinator what it just
/// acknowledged.
pub fn encode_task_dynamic_filter_domain(
    version: DomainVersion,
    payload: &dyn CodecOwnedContent,
) -> Result<novarocks::TaskDynamicFilterDomain, DynamicFilterProjectionError> {
    let encoded_len = payload.encoded_len();
    if encoded_len > MAX_DYNAMIC_FILTER_ENCODED_BYTES {
        return Err(DynamicFilterProjectionError::PayloadTooLarge {
            limit: MAX_DYNAMIC_FILTER_ENCODED_BYTES,
            actual: encoded_len,
        });
    }
    let envelope = stored_message::<novarocks_proto::filter::RuntimeFilterEnvelope>(payload)
        .ok_or(DynamicFilterProjectionError::NotAFilterEnvelope)?;
    Ok(novarocks::TaskDynamicFilterDomain {
        version: version.get(),
        envelope: Some(envelope.clone()),
    })
}

/// Decodes the split receipt of one plan node.
pub fn decode_plan_node_split_receipt(
    src: &novarocks::TaskSplitPlanNodeReceipt,
    path: FieldPath,
) -> Result<PlanNodeSplitReceipt, ProtocolError> {
    let node = PlanNodeId::new(src.plan_node_id)
        .map_err(|error| out_of_range(path.clone().field("plan_node_id"), error.to_string()))?;
    let mut watermark = SplitWatermark::empty();
    if src.accepted_through_sequence > 0 {
        let accepted = SplitSequence::new(src.accepted_through_sequence)
            .map_err(|error| invalid(path.field("accepted_through_sequence"), error.to_string()))?;
        watermark = watermark.apply_batch(accepted, src.no_more_splits);
    } else if src.no_more_splits {
        watermark = watermark.apply_no_more();
    }
    Ok(PlanNodeSplitReceipt::new(node, watermark, src.no_demand))
}

pub fn encode_plan_node_split_receipt(
    value: PlanNodeSplitReceipt,
) -> novarocks::TaskSplitPlanNodeReceipt {
    novarocks::TaskSplitPlanNodeReceipt {
        plan_node_id: value.node().get(),
        accepted_through_sequence: value
            .watermark()
            .accepted_through()
            .map_or(0, SplitSequence::get),
        no_more_splits: value.watermark().no_more_splits(),
        no_demand: value.no_demand(),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DynamicFilterProjectionError, MAX_DYNAMIC_FILTER_ENCODED_BYTES, WireContent,
        WireCredential, decode_task_domain, encode_task_dynamic_filter_domain, stored_credential,
        stored_message,
    };

    use novarocks_execution_types::TaskIdentity;
    use novarocks_execution_types::task_execution::domain::{
        CodecOwnedContent, ConfidentialContent, DomainVersion, ExchangeEdgeId,
    };
    use novarocks_proto::{catalog, filter, novarocks};

    use crate::FieldPath;
    use crate::lifecycle::encode_credential_lease_descriptor;
    use novarocks_connector_api::connector::{
        CredentialLeaseDescriptor, CredentialLeaseId, CredentialLeaseProvider,
        CredentialRenewalPath, CredentialRoutingContext,
    };
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, StorageAccessDomainId, StorageCredentialScope,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

    #[test]
    fn destination_close_wire_requires_and_preserves_exact_task_identity() {
        let destination = TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(51, 52), AttemptId::new(1).expect("attempt"))
                .expect("query"),
            StageId::new(2).expect("stage"),
            TaskId::new(3).expect("task"),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let members = [(ExchangeEdgeId::new(7).unwrap(), destination)];
        let mut wire = super::encode_destinations(&members);
        assert_eq!(
            super::decode_destinations(&wire, FieldPath::root("destinations")).unwrap(),
            members
        );
        wire[0].destination_task = None;
        assert!(super::decode_destinations(&wire, FieldPath::root("destinations")).is_err());
    }

    fn descriptor_for(epoch: u64, prefix: &str) -> novarocks::CredentialLeaseDescriptor {
        encode_credential_lease_descriptor(
            &CredentialLeaseDescriptor::try_new(
                CredentialLeaseId::try_from_bytes([1; 16]).expect("lease"),
                epoch,
                CatalogHandle::new(
                    CatalogName::parse("warehouse").expect("instance"),
                    CatalogVersion::from_bytes([7; 32]),
                ),
                CredentialLeaseProvider::S3,
                novarocks_connector_api::connector::CredentialSetBinding {
                    set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes(
                        [6; 16],
                    ),
                    ordinal: 0,
                    refresh_enabled: true,
                    source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
                },
                vec![StorageCredentialScope::try_from_prefix(prefix).expect("prefix")],
                Some(99),
                None,
                StorageAccessDomainId::from_bytes([8; 32]),
            )
            .expect("descriptor"),
        )
    }

    /// One announcement whose endpoint path carries `headers` in the order given.
    fn routed_credential(url: &str, headers: &[(&str, &str)]) -> WireCredential {
        let routing = CredentialRoutingContext::try_new(
            url,
            headers
                .iter()
                .map(|(name, value)| (std::sync::Arc::from(*name), std::sync::Arc::from(*value))),
        )
        .expect("routing context");
        let descriptor = encode_credential_lease_descriptor(
            &CredentialLeaseDescriptor::try_new(
                CredentialLeaseId::try_from_bytes([1; 16]).expect("lease"),
                3,
                CatalogHandle::new(
                    CatalogName::parse("warehouse").expect("instance"),
                    CatalogVersion::from_bytes([7; 32]),
                ),
                CredentialLeaseProvider::S3,
                novarocks_connector_api::connector::CredentialSetBinding {
                    set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes(
                        [6; 16],
                    ),
                    ordinal: 0,
                    refresh_enabled: true,
                    source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
                },
                vec![
                    StorageCredentialScope::try_from_prefix("s3://bucket/orders").expect("prefix"),
                ],
                Some(99),
                Some(CredentialRenewalPath::CredentialsEndpoint {
                    routing,
                    table: novarocks_connector_api::connector::CredentialTableIdentity::try_new(
                        vec![std::sync::Arc::from("sales")],
                        std::sync::Arc::from("orders"),
                        std::sync::Arc::from("8f1d0c6e-0000-4000-8000-000000000001"),
                    )
                    .unwrap(),
                }),
                StorageAccessDomainId::from_bytes([8; 32]),
            )
            .expect("descriptor"),
        );
        WireCredential::decode(&[descriptor], FieldPath::root("credential"))
            .expect("legal rotation")
    }

    #[test]
    fn the_routing_context_takes_part_in_the_replay_comparison() {
        // The coordinator may assemble the same headers in any order; the
        // canonical encoding makes that one announcement, so a replay is
        // idempotent rather than a conflict.
        let url = "https://rest/v1/p1/credentials";
        let installed = routed_credential(url, &[("x-project-id", "p1"), ("polaris-realm", "r1")]);
        assert!(installed.matches(&routed_credential(
            url,
            &[("polaris-realm", "r1"), ("x-project-id", "p1")],
        )));

        // A different routing fact at the same epoch is a different
        // acquisition, which the protocol must call a conflict. Each variant
        // keeps the encoded length so size cannot decide.
        for different in [
            routed_credential(url, &[("x-project-id", "p2"), ("polaris-realm", "r1")]),
            routed_credential(url, &[("x-project-ix", "p1"), ("polaris-realm", "r1")]),
            routed_credential(
                "https://rest/v1/p2/credentials",
                &[("x-project-id", "p1"), ("polaris-realm", "r1")],
            ),
        ] {
            assert_eq!(installed.encoded_len(), different.encoded_len());
            assert!(!installed.matches(&different));
        }
        assert!(!installed.matches(&routed_credential(url, &[("x-project-id", "p1")])));
    }

    /// Two announcements differing only in scope, at equal encoded length.
    fn credential(prefix: &str) -> WireCredential {
        WireCredential::decode(&[descriptor_for(3, prefix)], FieldPath::root("credential"))
            .expect("legal rotation")
    }

    #[test]
    fn a_stored_message_is_recoverable_only_as_the_type_it_is() {
        let envelope = filter::RuntimeFilterEnvelope {
            channel_id: 5,
            ..filter::RuntimeFilterEnvelope::default()
        };
        let content = WireContent::new(b"tag", envelope.clone());

        assert_eq!(
            stored_message::<filter::RuntimeFilterEnvelope>(&content),
            Some(&envelope)
        );
        assert_eq!(stored_message::<catalog::CatalogSet>(&content), None);
    }

    #[test]
    fn a_neutral_handle_this_codec_did_not_produce_answers_nothing() {
        // The hook is opt-in, so an implementation from another crate cannot
        // be downcast at all. This is what keeps the projection a codec
        // capability rather than a general escape hatch.
        #[derive(Debug)]
        struct Foreign;

        impl CodecOwnedContent for Foreign {
            fn fingerprint(&self) -> novarocks_execution_types::ContentFingerprint {
                novarocks_execution_types::ContentFingerprint::from_bytes([0; 16])
            }

            fn encoded_len(&self) -> usize {
                0
            }
        }

        assert!(Foreign.stored_representation().is_none());
        assert_eq!(stored_message::<catalog::CatalogSet>(&Foreign), None);
    }

    #[test]
    fn same_epoch_announcements_of_equal_length_are_a_conflict_not_a_replay() {
        // Both scopes encode to the same number of bytes. Comparing by size
        // would call them identical, which would turn a same-epoch rotation
        // announcing a different scope into an idempotent acknowledgement
        // instead of the conflict the protocol requires.
        let installed = credential("s3://bucket/orders");
        // Same byte length as the first, by construction.
        let different = credential("s3://bucket/return");
        assert_eq!(
            installed.encoded_len(),
            different.encoded_len(),
            "the test only means something if the lengths match"
        );

        assert!(installed.matches(&credential("s3://bucket/orders")));
        assert!(!installed.matches(&different));
    }

    #[test]
    fn a_foreign_confidential_handle_never_compares_equal() {
        struct Foreign;

        impl ConfidentialContent for Foreign {
            fn encoded_len(&self) -> usize {
                credential("s3://bucket/orders").encoded_len()
            }

            fn matches(&self, _other: &dyn ConfidentialContent) -> bool {
                true
            }
        }

        assert!(
            !credential("s3://bucket/orders").matches(&Foreign),
            "a handle whose contents cannot be read must not be judged equal"
        );
        assert!(stored_credential(&Foreign).is_none());
    }

    #[test]
    fn a_rotation_whose_scopes_repeat_a_lease_is_refused() {
        // Ordering and uniqueness by lease id are what keep one announcement
        // from silently replacing another inside the same rotation.
        let repeated = descriptor_for(3, "s3://bucket/orders");
        let rejection =
            WireCredential::decode(&[repeated.clone(), repeated], FieldPath::root("credential"))
                .expect_err("a repeated lease id is refused");
        assert!(rejection.to_string().contains("strictly sorted"));
    }

    #[test]
    fn a_changed_task_roster_changes_the_filter_contribution_fingerprint() {
        // The Worker compares two installs of one version by this fingerprint
        // alone, so a different roster must never look like a replay.
        let contribution = |tasks: &[i64]| {
            WireContent::new(
                b"contribution",
                novarocks::RuntimeFilterContribution {
                    participant_id: 1,
                    install: Some(filter::RuntimeFilterParticipantInstall {
                        core_channels: vec![filter::RuntimeFilterChannelDeployment {
                            channel_id: 11,
                            producer: Some(filter::RuntimeFilterProducerDeployment {
                                binding_id: 3,
                                expected_tasks: tasks
                                    .iter()
                                    .map(|&lo| novarocks_proto::common::UniqueId { hi: 4, lo })
                                    .collect(),
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
        };
        let installed = contribution(&[5, 6]);
        assert_eq!(installed.fingerprint(), contribution(&[5, 6]).fingerprint());
        assert_ne!(installed.fingerprint(), contribution(&[5, 7]).fingerprint());
    }

    #[test]
    fn filter_list_accounts_for_each_length_prefix_at_the_protocol_limit() {
        use prost::Message;
        let mut reply = novarocks::FetchTaskDynamicFiltersResponse {
            version: 2,
            domains: (1..=2)
                .map(|version| novarocks::TaskDynamicFilterDomain {
                    version,
                    envelope: Some(filter::RuntimeFilterEnvelope {
                        payload: vec![0; MAX_DYNAMIC_FILTER_ENCODED_BYTES / 2],
                        ..Default::default()
                    }),
                })
                .collect(),
            ..Default::default()
        };
        let header = novarocks::FetchTaskDynamicFiltersResponse {
            version: 2,
            ..Default::default()
        }
        .encoded_len();
        let excess = reply.encoded_len() - header - MAX_DYNAMIC_FILTER_ENCODED_BYTES;
        reply.domains[0]
            .envelope
            .as_mut()
            .unwrap()
            .payload
            .truncate(MAX_DYNAMIC_FILTER_ENCODED_BYTES / 2 - excess);
        assert_eq!(
            reply.encode_to_vec().len() - header,
            MAX_DYNAMIC_FILTER_ENCODED_BYTES
        );
        super::check_dynamic_filter_list(&reply.domains).unwrap();
        reply.domains[1].envelope.as_mut().unwrap().payload.push(1);
        assert!(
            matches!(super::check_dynamic_filter_list(&reply.domains),Err(DynamicFilterProjectionError::PayloadTooLarge {actual,..}) if actual==MAX_DYNAMIC_FILTER_ENCODED_BYTES+1)
        );
    }

    #[test]
    fn an_advertised_filter_domain_projects_back_to_its_envelope() {
        let envelope = filter::RuntimeFilterEnvelope {
            channel_id: 9,
            deployment_epoch: 2,
            ..filter::RuntimeFilterEnvelope::default()
        };
        let content = WireContent::new(b"tag", envelope.clone());
        let version = DomainVersion::new(6).expect("nonzero");

        assert_eq!(
            encode_task_dynamic_filter_domain(version, &content).expect("projectable"),
            novarocks::TaskDynamicFilterDomain {
                version: 6,
                envelope: Some(envelope),
            }
        );
    }

    #[test]
    fn a_payload_of_another_domain_has_no_filter_projection() {
        let content = WireContent::new(b"tag", catalog::CatalogSet::default());
        assert_eq!(
            encode_task_dynamic_filter_domain(DomainVersion::FIRST, &content),
            Err(DynamicFilterProjectionError::NotAFilterEnvelope)
        );
    }

    #[test]
    fn a_filter_payload_above_the_fetch_bound_is_refused_where_it_arrives() {
        // Accepting it would build a domain the task can advertise and no
        // fetch can ever return.
        let oversized = filter::RuntimeFilterEnvelope {
            payload: vec![0_u8; MAX_DYNAMIC_FILTER_ENCODED_BYTES + 1],
            ..filter::RuntimeFilterEnvelope::default()
        };
        let update = novarocks::update_task_request::Update::DynamicFilter(
            novarocks::TaskDynamicFilterDomain {
                version: 1,
                envelope: Some(oversized),
            },
        );
        assert!(decode_task_domain(&update, FieldPath::root("domain")).is_err());
    }
}
