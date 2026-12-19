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

//! Operation, batch, and receipt codec.
//!
//! Every operation carries its own envelope and produces its own receipt. A
//! batch is a transport convenience and nothing more: it gives its items no
//! atomicity, no shared revision, and no batch-global success, and this codec
//! never collapses their outcomes.

pub mod wire_size;

use novarocks_execution_types::operation::{
    DomainFailureOutcome, OperationDomainFailure, OperationResult,
};
use std::fmt;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Instant;

use novarocks_connector_types::{ConnectorIdentity, OperationIdentity};
use novarocks_execution_types::CatalogManagementMode;
use novarocks_execution_types::task_execution::creation::{FrozenBytes, TaskCreationInput};
use novarocks_execution_types::task_execution::descriptor::TaskDescriptor;
use novarocks_execution_types::task_execution::domain::{
    CodecOwnedContent, CredentialDomainId, CredentialEpoch, DomainProgression, DomainVersion,
    EdgeOpenVersion, ExchangeEdgeId,
};
use novarocks_execution_types::task_execution::identity::{
    NodeExecutionRef, TaskIdentity, TaskOperationId,
};
use novarocks_execution_types::task_execution::operation::{
    AbortNodeExecution, AdvanceNodeExecutionDomain, CancelTask, CreateTask, CreateTaskReceipt,
    FetchTaskDynamicFilters, GetFinalTaskInfo, MaxWait, NodeExecutionCreationHeader,
    NodeExecutionDomainReceipt, NodeExecutionReceipt, OperationEnvelope, OperationKind,
    OperationOutcome, ReleaseNodeExecution, ReleaseOutcome, TaskDomainReceipt, UpdateTask,
    UpdateTaskReceipt,
};
use novarocks_execution_types::task_execution::status::TaskStatus;
use novarocks_execution_types::task_execution::task_stop::{
    FinalTaskInfoKey, TaskFinalCounters, TaskStopVersion,
};
use novarocks_execution_types::task_execution::transition::NodeExecutionState;
use novarocks_proto::{catalog, novarocks};
use prost::Message;

use crate::creation::decode_task_assignment;
use crate::descriptor::decode_task_descriptor;
use crate::domain::{
    DecodedNodeExecutionDomain, DecodedTaskDomain, MAX_DOMAIN_UPDATES, WireContent,
    decode_catalog_assignment, decode_credential_domain, decode_node_execution_domain,
    decode_plan_node_split_receipt, decode_task_domain,
};
use crate::resource_preflight::check_creation_metadata;

/// Domain separation tags for the shared facts the creation header installs.
/// They are distinct from the tags an advance uses, because the same content
/// arriving as an install and as a rotation is not the same operation.
pub const CREATION_HEADER_FILTER_DOMAIN_TAG: &[u8] =
    b"novarocks.task_execution.establish.initial_runtime_filter.v1";
pub const CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG: &[u8] =
    b"novarocks.task_execution.establish.query_options.v1";

pub use novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES;

use crate::identity::{
    decode_node_execution_ref, decode_task_identity, decode_task_operation_id,
    encode_node_execution_ref, encode_task_identity, encode_task_operation_id,
};
use std::time::Duration;
/// Durations, never absolute deadlines, cross this boundary: the receiver
/// times every one of them against its own monotonic clock.
pub(crate) fn decode_duration_millis(
    millis: u64,
    path: FieldPath,
    limit: Duration,
) -> Result<Duration, ProtocolError> {
    if millis == 0 {
        return Err(invalid(path, "duration must be greater than zero"));
    }
    let value = Duration::from_millis(millis);
    if value > limit {
        return Err(out_of_range(
            path,
            "duration exceeds the representable range",
        ));
    }
    Ok(value)
}
use crate::lifecycle::terminal::QueryTerminalProfileContributionTelemetry;
use crate::status::{
    decode_abort_cause, decode_cancel_reason, encode_abort_cause, encode_cancel_reason,
};
use crate::{FieldPath, ProtocolError};

use crate::{TransportBudget, invalid, invalid_enum, missing, out_of_range};

/// Decodes an operation envelope.
pub fn decode_envelope(
    src: &novarocks::TaskOperationEnvelope,
    kind: OperationKind,
    path: FieldPath,
) -> Result<OperationEnvelope, ProtocolError> {
    let operation_id = src.operation_id.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("operation_id"),
            "operation envelope requires an operation id",
        )
    })?;
    let operation_id = decode_task_operation_id(operation_id, path.clone().field("operation_id"))?;
    let max_wait = decode_duration_millis(
        src.max_wait_millis,
        path.clone().field("max_wait_millis"),
        MaxWait::MAX_REPRESENTABLE,
    )?;
    let max_wait = MaxWait::new(max_wait)
        .map_err(|error| invalid(path.field("max_wait_millis"), error.to_string()))?;
    Ok(OperationEnvelope::new(operation_id, kind, max_wait))
}

pub fn encode_envelope(value: OperationEnvelope) -> novarocks::TaskOperationEnvelope {
    novarocks::TaskOperationEnvelope {
        operation_id: Some(encode_task_operation_id(value.operation_id())),
        max_wait_millis: value.max_wait().get().as_millis() as u64,
    }
}

/// A decoded create request.
///
/// The neutral request carries everything the lifecycle owner decides on:
/// the exact node execution, the descriptor and the initial domains. The creation
/// input is the short-lived remainder, moved to whichever backend owner wins
/// this identity's creation and otherwise dropped unread.
pub struct DecodedCreateTask {
    request: CreateTask,
    input: TaskCreationInput,
    initial_domains: Vec<DecodedTaskDomain>,
    retained_bytes: usize,
}

impl DecodedCreateTask {
    pub const fn request(&self) -> &CreateTask {
        &self.request
    }

    pub const fn descriptor(&self) -> &TaskDescriptor {
        self.request.descriptor()
    }

    /// The creation input, for the owner that will move it to its winner.
    pub const fn input(&self) -> &TaskCreationInput {
        &self.input
    }

    pub fn initial_domains(&self) -> &[DecodedTaskDomain] {
        &self.initial_domains
    }

    /// The neutral request and the creation input it travels with.
    pub fn into_parts(self) -> (CreateTask, TaskCreationInput) {
        (self.request, self.input)
    }

    /// The exact encoded Create item size, before ownership moves to Worker.
    pub fn into_parts_with_retained_bytes(self) -> (CreateTask, TaskCreationInput, usize) {
        (self.request, self.input, self.retained_bytes)
    }
}

/// A decoded update request, with its typed domain content retained.
pub struct DecodedUpdateTask {
    request: UpdateTask,
    domains: Vec<DecodedTaskDomain>,
}

impl DecodedUpdateTask {
    /// Move the original neutral request and its rich domain handles to the
    /// admitted Worker owner without cloning the domain vector.
    pub fn into_request(self) -> UpdateTask {
        self.request
    }
    pub const fn request(&self) -> &UpdateTask {
        &self.request
    }

    pub fn domains(&self) -> &[DecodedTaskDomain] {
        &self.domains
    }
}

/// Shared facts validated before admission of any Task in this batch.
pub struct DecodedCreationHeader {
    identity: OperationIdentity,
    node_execution: NodeExecutionRef,
    envelope: OperationEnvelope,
    catalog_binding: Arc<dyn CodecOwnedContent>,
    catalog_assignment_mode: CatalogManagementMode,
    initial_runtime_filter: Arc<WireContent<novarocks::RuntimeFilterContribution>>,
    query_options: Arc<WireContent<novarocks::QueryOptions>>,
    initial_credential: DecodedNodeExecutionDomain,
    query_deadline: Option<std::time::Instant>,
}

impl DecodedCreationHeader {
    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn catalog_assignment_mode(&self) -> CatalogManagementMode {
        self.catalog_assignment_mode
    }

    /// The initial runtime filter, for the backend's shared-fact owner.
    pub fn initial_runtime_filter(&self) -> &novarocks::RuntimeFilterContribution {
        self.initial_runtime_filter.wire()
    }

    /// The exact query options frozen for this node execution.
    pub fn query_options(&self) -> &novarocks::QueryOptions {
        self.query_options.wire()
    }

    /// The credential rotation, whose material stays behind its confidential
    /// handle.
    pub const fn credential(&self) -> &DecodedNodeExecutionDomain {
        &self.initial_credential
    }

    pub const fn initial_credential(&self) -> &DecodedNodeExecutionDomain {
        &self.initial_credential
    }

    pub fn as_neutral(&self) -> Option<NodeExecutionCreationHeader> {
        let request = self;
        let DecodedNodeExecutionDomain::Credential { update, .. } = &request.initial_credential
        else {
            // The decoder only ever builds this variant from a
            // credential domain, so anything else is a codec bug
            // rather than a wire condition.
            return None;
        };
        Some(
            NodeExecutionCreationHeader::new(
                request.envelope().operation_id(),
                request.node_execution(),
                Arc::clone(&request.catalog_binding),
                Arc::clone(&request.initial_runtime_filter) as Arc<dyn CodecOwnedContent>,
                Arc::clone(&request.query_options) as Arc<dyn CodecOwnedContent>,
                update.clone(),
                request.identity.clone(),
            )
            .with_max_wait(request.envelope.max_wait())
            .with_required_task_catalogs(true)
            .with_query_deadline(request.query_deadline),
        )
    }
}

pub struct DecodedUpdateNodeExecution {
    pub node_execution: NodeExecutionRef,
    pub envelope: OperationEnvelope,
    pub domain: DecodedNodeExecutionDomain,
}
impl DecodedUpdateNodeExecution {
    pub fn as_neutral(&self) -> AdvanceNodeExecutionDomain {
        AdvanceNodeExecutionDomain::new(
            self.envelope.operation_id(),
            self.node_execution,
            self.domain.as_neutral(),
        )
        .with_max_wait(self.envelope.max_wait())
    }
    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }
    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }
}

/// One decoded operation from a batch.
pub enum DecodedOperation {
    CreateTask(DecodedCreateTask),
    UpdateTask(DecodedUpdateTask),
    UpdateNodeExecution(DecodedUpdateNodeExecution),
    CancelTask(CancelTask),
    AbortNodeExecution(AbortNodeExecution),
    ReleaseNodeExecution(ReleaseNodeExecution),
}

/// Renders only the operation kind and its envelope.
///
/// A decoded operation can transitively hold confidential credential
/// material, so this deliberately renders nothing but the shape.
impl fmt::Debug for DecodedOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DecodedOperation")
            .field("kind", &self.kind())
            .field("operation_id", &self.envelope().operation_id())
            .finish()
    }
}

impl DecodedOperation {
    pub const fn envelope(&self) -> OperationEnvelope {
        match self {
            Self::CreateTask(request) => request.request.envelope(),
            Self::UpdateTask(request) => request.request.envelope(),
            Self::UpdateNodeExecution(request) => request.envelope(),
            Self::CancelTask(request) => request.envelope(),
            Self::AbortNodeExecution(request) => request.envelope(),
            Self::ReleaseNodeExecution(request) => request.envelope(),
        }
    }

    pub const fn kind(&self) -> OperationKind {
        self.envelope().kind()
    }
}

fn decode_task_domains(
    src: &[novarocks::TaskDomainUpdate],
    path: FieldPath,
) -> Result<Vec<DecodedTaskDomain>, ProtocolError> {
    if src.len() > MAX_DOMAIN_UPDATES {
        return Err(out_of_range(
            path,
            "domain update count exceeds the hard limit",
        ));
    }
    let mut domains = Vec::with_capacity(src.len());
    for (index, domain) in src.iter().enumerate() {
        domains.push(decode_task_domain(domain, path.clone().index(index))?);
    }
    Ok(domains)
}

/// Decodes one operation from a batch at the receiver's local time.
pub fn decode_operation(
    src: &novarocks::TaskOperation,
    path: FieldPath,
) -> Result<DecodedOperation, ProtocolError> {
    let envelope_src = src.envelope.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("envelope"),
            "an operation requires an envelope",
        )
    })?;
    let operation = src
        .operation
        .as_ref()
        .ok_or_else(|| missing(path.clone(), "an operation requires a command"))?;

    match operation {
        novarocks::task_operation::Operation::CreateTask(create) => {
            let create_path = path.clone().field("create_task");
            let envelope = decode_envelope(
                envelope_src,
                OperationKind::CreateTask,
                path.field("envelope"),
            )?;
            check_creation_metadata(create.creation_metadata.as_ref()).map_err(|error| {
                out_of_range(
                    create_path.clone().field("creation_metadata"),
                    error.to_string(),
                )
            })?;
            // The static fragment stays opaque here: only the backend
            // that wins this identity's creation interprets it.
            // Each retained item owns only its bounded fields. Prost Bytes can
            // otherwise keep a whole multi-item request allocation alive.
            let metadata = novarocks::CreationMetadata::decode(
                prost::bytes::Bytes::copy_from_slice(create.creation_metadata.as_ref()),
            )
            .map_err(|error| {
                invalid(
                    create_path.clone().field("creation_metadata"),
                    format!("invalid creation metadata: {error}"),
                )
            })?;
            let node_execution = metadata.node_execution.as_ref().ok_or_else(|| {
                missing(
                    create_path
                        .clone()
                        .field("creation_metadata")
                        .field("node_execution"),
                    "create requires a node execution reference",
                )
            })?;
            let node_execution = decode_node_execution_ref(
                node_execution,
                create_path
                    .clone()
                    .field("creation_metadata")
                    .field("node_execution"),
            )?;
            let descriptor = metadata.descriptor.as_ref().ok_or_else(|| {
                missing(
                    create_path
                        .clone()
                        .field("creation_metadata")
                        .field("descriptor"),
                    "create requires a descriptor",
                )
            })?;
            let descriptor = decode_task_descriptor(
                descriptor,
                create_path
                    .clone()
                    .field("creation_metadata")
                    .field("descriptor"),
            )?;
            let assignment = metadata.assignment.ok_or_else(|| {
                missing(
                    create_path
                        .clone()
                        .field("creation_metadata")
                        .field("assignment"),
                    "create requires a task assignment",
                )
            })?;
            let assignment = decode_task_assignment(
                assignment,
                &descriptor,
                create_path
                    .clone()
                    .field("creation_metadata")
                    .field("assignment"),
            )?;
            let initial_domains = decode_task_domains(
                &metadata.initial_domains,
                create_path
                    .clone()
                    .field("creation_metadata")
                    .field("initial_domains"),
            )?;
            let request = CreateTask::try_new(
                envelope.operation_id(),
                node_execution,
                descriptor,
                initial_domains
                    .iter()
                    .map(DecodedTaskDomain::as_neutral)
                    .collect(),
            )
            .map_err(|error| invalid(create_path, error.to_string()))?;
            let input = TaskCreationInput::new(
                FrozenBytes::freeze(prost::bytes::Bytes::copy_from_slice(
                    create.frozen_fragment.as_ref(),
                )),
                Box::new(assignment),
            );
            Ok(DecodedOperation::CreateTask(DecodedCreateTask {
                request: request.with_max_wait(envelope.max_wait()),
                input,
                initial_domains,
                retained_bytes: src.encoded_len(),
            }))
        }
        novarocks::task_operation::Operation::UpdateTask(update) => {
            let update_path = path.clone().field("update_task");
            let envelope = decode_envelope(
                envelope_src,
                OperationKind::UpdateTask,
                path.field("envelope"),
            )?;
            let identity = decode_identity_field(
                update.identity.as_ref(),
                update_path.clone(),
                "update requires a task identity",
            )?;
            let domains =
                decode_task_domains(&update.domains, update_path.clone().field("domains"))?;
            let request = UpdateTask::try_new(
                envelope.operation_id(),
                identity,
                domains.iter().map(DecodedTaskDomain::as_neutral).collect(),
            )
            .map_err(|error| invalid(update_path, error.to_string()))?;
            Ok(DecodedOperation::UpdateTask(DecodedUpdateTask {
                request: request.with_max_wait(envelope.max_wait()),
                domains,
            }))
        }
        novarocks::task_operation::Operation::UpdateNodeExecution(node_execution) => {
            let envelope = decode_envelope(
                envelope_src,
                OperationKind::UpdateNodeExecution,
                path.clone().field("envelope"),
            )?;
            Ok(DecodedOperation::UpdateNodeExecution(
                decode_update_node_execution(
                    node_execution,
                    envelope,
                    path.field("update_node_execution"),
                )?,
            ))
        }
        novarocks::task_operation::Operation::CancelTask(cancel) => {
            let cancel_path = path.clone().field("cancel_task");
            let envelope = decode_envelope(
                envelope_src,
                OperationKind::CancelTask,
                path.field("envelope"),
            )?;
            let identity = decode_identity_field(
                cancel.identity.as_ref(),
                cancel_path.clone(),
                "cancel requires a task identity",
            )?;
            let reason = decode_cancel_reason(cancel.reason, cancel_path.field("reason"))?;
            Ok(DecodedOperation::CancelTask(
                CancelTask::new(envelope.operation_id(), identity, reason)
                    .with_max_wait(envelope.max_wait()),
            ))
        }
        novarocks::task_operation::Operation::AbortNodeExecution(abort) => {
            let abort_path = path.clone().field("abort_node_execution");
            let envelope = decode_envelope(
                envelope_src,
                OperationKind::AbortNodeExecution,
                path.field("envelope"),
            )?;
            let node_execution = abort.node_execution.as_ref().ok_or_else(|| {
                missing(
                    abort_path.clone().field("node_execution"),
                    "abort requires a node execution reference",
                )
            })?;
            let node_execution = decode_node_execution_ref(
                node_execution,
                abort_path.clone().field("node_execution"),
            )?;
            let cause = decode_abort_cause(abort.cause, abort_path.field("cause"))?;
            Ok(DecodedOperation::AbortNodeExecution(
                AbortNodeExecution::new(envelope.operation_id(), node_execution, cause)
                    .with_max_wait(envelope.max_wait()),
            ))
        }
        novarocks::task_operation::Operation::ReleaseNodeExecution(release) => {
            let release_path = path.clone().field("release_node_execution");
            let envelope = decode_envelope(
                envelope_src,
                OperationKind::ReleaseNodeExecution,
                path.field("envelope"),
            )?;
            let node_execution = release.node_execution.as_ref().ok_or_else(|| {
                missing(
                    release_path.field("node_execution"),
                    "release requires a node execution reference",
                )
            })?;
            let node_execution = decode_node_execution_ref(node_execution, release_path)?;
            Ok(DecodedOperation::ReleaseNodeExecution(
                ReleaseNodeExecution::new(envelope.operation_id(), node_execution)
                    .with_max_wait(envelope.max_wait()),
            ))
        }
    }
}

fn decode_identity_field(
    src: Option<&novarocks::TaskIdentity>,
    path: FieldPath,
    detail: &'static str,
) -> Result<TaskIdentity, ProtocolError> {
    let identity = src.ok_or_else(|| missing(path.clone().field("identity"), detail))?;
    crate::identity::decode_task_identity(identity, path.field("identity"))
}

pub fn decode_creation_header(
    header: &novarocks::NodeExecutionCreationHeader,
    header_path: FieldPath,
    now: Instant,
) -> Result<DecodedCreationHeader, ProtocolError> {
    let path = header_path.clone().field("envelope");
    let envelope = decode_envelope(
        header
            .envelope
            .as_ref()
            .ok_or_else(|| missing(path.clone(), "creation header requires an envelope"))?,
        OperationKind::CreationHeader,
        path,
    )?;
    let node_execution = header.node_execution.as_ref().ok_or_else(|| {
        missing(
            header_path.clone().field("node_execution"),
            "creation header requires a node execution reference",
        )
    })?;
    let node_execution =
        decode_node_execution_ref(node_execution, header_path.clone().field("node_execution"))?;
    let (catalog_binding, catalog_assignment_mode) =
        decode_catalog_assignment(header.catalog_assignment.as_ref(), header_path.clone())?;
    let initial_runtime_filter = header.initial_runtime_filter.clone().ok_or_else(|| {
        missing(
            header_path.clone().field("initial_runtime_filter"),
            "creation header requires an initial runtime filter",
        )
    })?;
    let initial_runtime_filter = Arc::new(WireContent::new(
        CREATION_HEADER_FILTER_DOMAIN_TAG,
        initial_runtime_filter,
    ));
    let query_options = header.query_options.ok_or_else(|| {
        missing(
            header_path.clone().field("query_options"),
            "creation header requires query options",
        )
    })?;
    use novarocks::node_execution_creation_header::Identity;
    let identity = match header.identity.as_ref() {
        Some(Identity::Statement(statement)) => OperationIdentity::Statement(
            ConnectorIdentity::new(statement.user.as_str(), statement.groups.clone())
                .map_err(|reason| invalid(header_path.clone().field("statement"), reason))?,
        ),
        Some(Identity::Background(_)) => OperationIdentity::Background,
        None => {
            return Err(missing(
                header_path.clone().field("identity"),
                "creation header requires an explicit operation identity",
            ));
        }
    };
    let query_deadline = match (
        query_options.query_max_run_time_ms,
        header.query_deadline_remaining_ms,
    ) {
        (None, None) => None,
        // An Internal computation can inherit its Root deadline while
        // its synthetic execution options omit session run time.
        (limit, Some(remaining)) if limit.is_none_or(|limit| remaining <= limit) => Some(
            now.checked_add(std::time::Duration::from_millis(remaining))
                .ok_or_else(|| {
                    invalid(
                        header_path.clone().field("query_deadline_remaining_ms"),
                        "query deadline exceeds the local monotonic clock range",
                    )
                })?,
        ),
        _ => {
            return Err(invalid(
                header_path.clone().field("query_deadline_remaining_ms"),
                "a frozen query run time requires a deadline budget within its limit",
            ));
        }
    };
    let query_options = Arc::new(WireContent::new(
        CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
        query_options,
    ));
    let credential = header.initial_credential.as_ref().ok_or_else(|| {
        missing(
            header_path.clone().field("initial_credential"),
            "creation header requires an initial credential",
        )
    })?;
    let initial_credential =
        decode_credential_domain(credential, header_path.clone().field("initial_credential"))?;
    Ok(DecodedCreationHeader {
        identity,
        node_execution,
        envelope,
        catalog_binding,
        catalog_assignment_mode,
        initial_runtime_filter,
        query_options,
        initial_credential,
        query_deadline,
    })
}
fn decode_update_node_execution(
    src: &novarocks::UpdateNodeExecutionRequest,
    envelope: OperationEnvelope,
    path: FieldPath,
) -> Result<DecodedUpdateNodeExecution, ProtocolError> {
    let advance = src.advance_domain.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("advance_domain"),
            "node execution update requires a domain advance",
        )
    })?;
    let advance_path = path.field("advance_domain");
    let node_execution = advance.node_execution.as_ref().ok_or_else(|| {
        missing(
            advance_path.clone().field("node_execution"),
            "advance requires a node execution reference",
        )
    })?;
    let node_execution =
        decode_node_execution_ref(node_execution, advance_path.clone().field("node_execution"))?;
    let domain = advance.domain.as_ref().ok_or_else(|| {
        missing(
            advance_path.clone().field("domain"),
            "advance requires a domain",
        )
    })?;
    let domain = decode_node_execution_domain(domain, advance_path.field("domain"))?;
    Ok(DecodedUpdateNodeExecution {
        node_execution,
        envelope,
        domain,
    })
}

pub struct DecodedApplyBatch {
    pub creation_header: Option<DecodedCreationHeader>,
    pub operations: Vec<DecodedOperation>,
}
pub fn decode_operation_batch(
    src: &novarocks::ApplyTaskOperationsRequest,
    budget: TransportBudget,
    path: FieldPath,
    now: Instant,
) -> Result<DecodedApplyBatch, ProtocolError> {
    decode_apply_response_limit(src.response_max_bytes, path.clone())?;
    if !budget.batch_fits(false, src.encoded_len())
        || (src.operations.is_empty() && src.creation_header.is_none())
    {
        return Err(out_of_range(
            path.clone().field("operations"),
            "ordinary Apply requires work within the method byte limit",
        ));
    }
    let creation_header = src
        .creation_header
        .as_ref()
        .map(|header| decode_creation_header(header, path.clone().field("creation_header"), now))
        .transpose()?;
    let mut operations = Vec::with_capacity(src.operations.len());
    for (index, operation) in src.operations.iter().enumerate() {
        let item_path = path.clone().field("operations").index(index);
        let decoded = decode_operation(operation, item_path.clone())?;
        if let Some(header) = &creation_header
            && !matches!(&decoded,DecodedOperation::CreateTask(task) if task.request().node_execution()==header.node_execution())
        {
            return Err(invalid(
                item_path,
                "a creation header requires only creates for the same node execution",
            ));
        }
        operations.push(decoded);
    }
    Ok(DecodedApplyBatch {
        creation_header,
        operations,
    })
}

/// Decodes the ordinary method and refuses control work sent through its
/// shared executor. The same operation cannot silently lose its control lane.
pub fn decode_ordinary_operation_batch(
    src: &novarocks::ApplyTaskOperationsRequest,
    budget: TransportBudget,
    path: FieldPath,
    now: Instant,
) -> Result<DecodedApplyBatch, ProtocolError> {
    let operations = decode_operation_batch(src, budget, path.clone(), now)?;
    if operations.operations.iter().any(is_small_control) {
        return Err(invalid(
            path.field("operations"),
            "small control operation requires the control method",
        ));
    }
    Ok(operations)
}

fn is_small_control(operation: &DecodedOperation) -> bool {
    use novarocks_execution_types::operation::OperationKind as S;
    let (shape, only_close) = match operation {
        DecodedOperation::CreateTask(_) => (S::CreateTask, false),
        DecodedOperation::UpdateTask(update) => (
            S::UpdateTask,
            !update.domains().is_empty()
                && update.domains().iter().all(|domain| {
                    matches!(domain, DecodedTaskDomain::CloseExchangeDestination { .. })
                }),
        ),
        DecodedOperation::UpdateNodeExecution(_) => (S::UpdateNodeExecution, false),
        DecodedOperation::CancelTask(_) => (S::CancelTask, false),
        DecodedOperation::AbortNodeExecution(_) => (S::AbortNodeExecution, false),
        DecodedOperation::ReleaseNodeExecution(_) => (S::ReleaseNodeExecution, false),
    };
    crate::rpc::operation_method(shape, only_close)
        == crate::rpc::RpcMethod::ApplyTaskControlOperations
}

/// Decodes the closed small-control method via the one authoritative typed
/// operation decoder. Its schema cannot carry creation or a domain advance.
pub fn decode_control_operation_batch(
    src: &novarocks::ApplyTaskControlOperationsRequest,
    budget: TransportBudget,
    path: FieldPath,
) -> Result<Vec<DecodedOperation>, ProtocolError> {
    decode_apply_response_limit(src.response_max_bytes, path.clone())?;
    if src.operations.is_empty() || !budget.batch_fits(true, src.encoded_len()) {
        return Err(out_of_range(
            path.clone().field("operations"),
            "control Apply requires work within the method byte limit",
        ));
    }
    let mut operations = Vec::with_capacity(src.operations.len());
    for (index, control) in src.operations.iter().enumerate() {
        let control_path = path.clone().field("operations").index(index);
        let command = control.control.as_ref().ok_or_else(|| {
            missing(
                control_path.clone().field("control"),
                "control command is required",
            )
        })?;
        let operation = match command {
            novarocks::task_control_operation::Control::CloseExchangeDestinations(request) => {
                if request.destinations.is_empty()
                    || request.destinations.len() > MAX_DOMAIN_UPDATES
                {
                    return Err(invalid(
                        control_path,
                        "close projection requires 1..=256 destinations",
                    ));
                }
                novarocks::task_operation::Operation::UpdateTask(novarocks::UpdateTaskRequest {
                    identity: request.identity.clone(),
                    domains: request
                        .destinations
                        .iter()
                        .cloned()
                        .map(|destination| novarocks::TaskDomainUpdate {
                            domain: Some(
                                novarocks::task_domain_update::Domain::CloseExchangeDestination(
                                    destination,
                                ),
                            ),
                        })
                        .collect(),
                })
            }
            novarocks::task_control_operation::Control::CancelTask(request) => {
                novarocks::task_operation::Operation::CancelTask(request.clone())
            }
            novarocks::task_control_operation::Control::AbortNodeExecution(request) => {
                novarocks::task_operation::Operation::AbortNodeExecution(request.clone())
            }
            novarocks::task_control_operation::Control::ReleaseNodeExecution(request) => {
                novarocks::task_operation::Operation::ReleaseNodeExecution(request.clone())
            }
        };
        operations.push(decode_operation(
            &novarocks::TaskOperation {
                envelope: control.envelope.clone(),
                operation: Some(operation),
            },
            control_path,
        )?);
    }
    Ok(operations)
}

fn decode_outcome(value: i32, path: FieldPath) -> Result<OperationOutcome, ProtocolError> {
    match novarocks::TaskOperationOutcome::try_from(value) {
        Ok(novarocks::TaskOperationOutcome::OwnerFailed) => Ok(OperationOutcome::OwnerFailed),
        Ok(novarocks::TaskOperationOutcome::Accepted) => Ok(OperationOutcome::Accepted),
        Ok(novarocks::TaskOperationOutcome::Idempotent) => Ok(OperationOutcome::Idempotent),
        Ok(novarocks::TaskOperationOutcome::OperationTimedOut) => {
            Ok(OperationOutcome::OperationTimedOut)
        }
        Ok(novarocks::TaskOperationOutcome::IdentityMismatch) => {
            Ok(OperationOutcome::IdentityMismatch)
        }
        Ok(novarocks::TaskOperationOutcome::NodeExecutionNotEstablished) => {
            Ok(OperationOutcome::NodeExecutionNotEstablished)
        }
        Ok(novarocks::TaskOperationOutcome::NodeExecutionConflict) => {
            Ok(OperationOutcome::NodeExecutionConflict)
        }
        Ok(novarocks::TaskOperationOutcome::DomainConflict) => Ok(OperationOutcome::DomainConflict),
        Ok(novarocks::TaskOperationOutcome::NodeExecutionTerminalReceipt) => {
            Ok(OperationOutcome::NodeExecutionTerminalReceipt)
        }
        Ok(novarocks::TaskOperationOutcome::InvalidStateOrRequest) => {
            Ok(OperationOutcome::InvalidStateOrRequest)
        }
        Ok(novarocks::TaskOperationOutcome::TerminalRejected) => {
            Ok(OperationOutcome::TerminalRejected)
        }
        Ok(novarocks::TaskOperationOutcome::Gone) => Ok(OperationOutcome::Gone),
        Ok(novarocks::TaskOperationOutcome::ResourceExhausted) => {
            Ok(OperationOutcome::ResourceExhausted)
        }
        Ok(novarocks::TaskOperationOutcome::ReplyCapacityExceeded) => {
            Ok(OperationOutcome::ReplyCapacityExceeded)
        }
        Ok(novarocks::TaskOperationOutcome::NotReady) => Ok(OperationOutcome::NotReady),
        Ok(novarocks::TaskOperationOutcome::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "operation outcome must be a known non-default value",
        )),
    }
}

/// Encodes a Worker-produced receipt verdict.
///
/// The shared outcome set contains only Worker verdicts, so every value has
/// one exact wire representation.
fn encode_outcome(value: OperationOutcome) -> i32 {
    let encoded = match value {
        OperationOutcome::OwnerFailed => novarocks::TaskOperationOutcome::OwnerFailed,
        OperationOutcome::Accepted => novarocks::TaskOperationOutcome::Accepted,
        OperationOutcome::Idempotent => novarocks::TaskOperationOutcome::Idempotent,
        OperationOutcome::OperationTimedOut => novarocks::TaskOperationOutcome::OperationTimedOut,
        OperationOutcome::IdentityMismatch => novarocks::TaskOperationOutcome::IdentityMismatch,
        OperationOutcome::NodeExecutionNotEstablished => {
            novarocks::TaskOperationOutcome::NodeExecutionNotEstablished
        }
        OperationOutcome::NodeExecutionConflict => {
            novarocks::TaskOperationOutcome::NodeExecutionConflict
        }
        OperationOutcome::DomainConflict => novarocks::TaskOperationOutcome::DomainConflict,
        OperationOutcome::NodeExecutionTerminalReceipt => {
            novarocks::TaskOperationOutcome::NodeExecutionTerminalReceipt
        }
        OperationOutcome::InvalidStateOrRequest => {
            novarocks::TaskOperationOutcome::InvalidStateOrRequest
        }
        OperationOutcome::TerminalRejected => novarocks::TaskOperationOutcome::TerminalRejected,
        OperationOutcome::Gone => novarocks::TaskOperationOutcome::Gone,
        OperationOutcome::ResourceExhausted => novarocks::TaskOperationOutcome::ResourceExhausted,
        OperationOutcome::ReplyCapacityExceeded => {
            novarocks::TaskOperationOutcome::ReplyCapacityExceeded
        }
        OperationOutcome::NotReady => novarocks::TaskOperationOutcome::NotReady,
    };
    encoded as i32
}

fn decode_node_execution_state(
    value: i32,
    path: FieldPath,
) -> Result<NodeExecutionState, ProtocolError> {
    match novarocks::NodeExecutionState::try_from(value) {
        Ok(novarocks::NodeExecutionState::Establishing) => Ok(NodeExecutionState::Establishing),
        Ok(novarocks::NodeExecutionState::Active) => Ok(NodeExecutionState::Active),
        Ok(novarocks::NodeExecutionState::Releasing) => Ok(NodeExecutionState::Releasing),
        Ok(novarocks::NodeExecutionState::Aborting) => Ok(NodeExecutionState::Aborting),
        Ok(novarocks::NodeExecutionState::TerminalRetained) => {
            Ok(NodeExecutionState::TerminalRetained)
        }
        Ok(novarocks::NodeExecutionState::Gone) => Ok(NodeExecutionState::Gone),
        Ok(novarocks::NodeExecutionState::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "node execution state must be a known non-default value",
        )),
    }
}

/// Encodes a node execution state.
///
/// `Absent` deliberately has no wire representation: a backend never reports a
/// node execution it does not have as a state, it reports it as an outcome. Returning
/// `None` keeps that from being silently encoded as `Establishing`.
fn encode_node_execution_state_body(value: NodeExecutionState) -> Option<i32> {
    let encoded = match value {
        NodeExecutionState::Absent => return None,
        NodeExecutionState::Establishing => novarocks::NodeExecutionState::Establishing,
        NodeExecutionState::Active => novarocks::NodeExecutionState::Active,
        NodeExecutionState::Releasing => novarocks::NodeExecutionState::Releasing,
        NodeExecutionState::Aborting => novarocks::NodeExecutionState::Aborting,
        NodeExecutionState::TerminalRetained => novarocks::NodeExecutionState::TerminalRetained,
        NodeExecutionState::Gone => novarocks::NodeExecutionState::Gone,
    };
    Some(encoded as i32)
}

fn decode_release_outcome(value: i32, path: FieldPath) -> Result<ReleaseOutcome, ProtocolError> {
    match novarocks::ReleaseNodeExecutionOutcome::try_from(value) {
        Ok(novarocks::ReleaseNodeExecutionOutcome::Released) => Ok(ReleaseOutcome::Released),
        Ok(novarocks::ReleaseNodeExecutionOutcome::AlreadyTerminal) => {
            Ok(ReleaseOutcome::AlreadyTerminal)
        }
        Ok(novarocks::ReleaseNodeExecutionOutcome::Unspecified) | Err(_) => Err(invalid_enum(
            path,
            "release outcome must be a known non-default value",
        )),
    }
}

fn encode_release_outcome(value: ReleaseOutcome) -> i32 {
    let encoded = match value {
        ReleaseOutcome::Released => novarocks::ReleaseNodeExecutionOutcome::Released,
        ReleaseOutcome::AlreadyTerminal => novarocks::ReleaseNodeExecutionOutcome::AlreadyTerminal,
    };
    encoded as i32
}

/// The original result branch, without decoding an acknowledgement body.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptHeader {
    operation_id: TaskOperationId,
    result: OperationResult<std::convert::Infallible>,
}
impl ReceiptHeader {
    pub const fn new(operation_id: TaskOperationId, outcome: OperationOutcome) -> Self {
        Self {
            operation_id,
            result: OperationResult::Verdict {
                outcome,
                detail: None,
                acknowledgement: None,
            },
        }
    }
    pub const fn operation_id(&self) -> TaskOperationId {
        self.operation_id
    }
    pub const fn outcome(&self) -> OperationOutcome {
        self.result.outcome()
    }
    pub const fn detail(&self) -> Option<&novarocks_execution_types::SafeDetail> {
        self.result.detail()
    }
    pub const fn result(&self) -> &OperationResult<std::convert::Infallible> {
        &self.result
    }
}
fn decode_domain_failure_outcome(
    value: i32,
    path: FieldPath,
) -> Result<DomainFailureOutcome, ProtocolError> {
    match decode_outcome(value, path.clone())? {
        OperationOutcome::InvalidStateOrRequest => Ok(DomainFailureOutcome::InvalidStateOrRequest),
        OperationOutcome::ResourceExhausted => Ok(DomainFailureOutcome::ResourceExhausted),
        OperationOutcome::DomainConflict => Ok(DomainFailureOutcome::DomainConflict),
        _ => Err(invalid(
            path,
            "domain failure requires a closed refusal outcome",
        )),
    }
}
/// Count every readable operation ID before interpreting a damaged batch.
/// A missing result cannot make a duplicate identity unambiguous.
pub fn decode_receipt_id(
    src: &novarocks::TaskOperationReceipt,
    path: FieldPath,
) -> Result<TaskOperationId, ProtocolError> {
    decode_task_operation_id(
        src.operation_id.as_ref().ok_or_else(|| {
            missing(
                path.clone().field("operation_id"),
                "a receipt requires an operation id",
            )
        })?,
        path.clone().field("operation_id"),
    )
}

/// Decodes one operation's mandatory result. No branch is inferred from its outcome.
pub fn decode_receipt_header(
    src: &novarocks::TaskOperationReceipt,
    path: FieldPath,
) -> Result<ReceiptHeader, ProtocolError> {
    let operation_id = decode_receipt_id(src, path.clone())?;
    let result = match src.result.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("result"),
            "a receipt requires its result branch",
        )
    })? {
        novarocks::task_operation_receipt::Result::Verdict(verdict) => {
            let p = path.field("verdict");
            let outcome = decode_outcome(verdict.outcome, p.clone().field("outcome"))?;
            if outcome == OperationOutcome::ReplyCapacityExceeded
                && (verdict.ack.is_some()
                    || !verdict.safe_detail.is_empty()
                    || verdict.safe_field_path.is_some())
            {
                return Err(invalid(
                    p,
                    "reply capacity refusal must carry only the outcome",
                ));
            }
            let detail = crate::status::decode_safe_detail(
                &verdict.safe_detail,
                p.clone().field("safe_detail"),
            )?;
            if let Some(field) = &verdict.safe_field_path
                && field.len() > novarocks_execution_types::status::SAFE_FIELD_PATH_MAX_BYTES
            {
                return Err(out_of_range(
                    p.field("safe_field_path"),
                    "safe field path exceeds the redacted text limit",
                ));
            }
            OperationResult::Verdict {
                outcome,
                detail: (!detail.as_str().is_empty()).then_some(detail),
                acknowledgement: None,
            }
        }
        novarocks::task_operation_receipt::Result::DomainFailure(domain) => {
            let p = path.field("domain_failure");
            let outcome =
                decode_domain_failure_outcome(domain.outcome, p.clone().field("outcome"))?;
            let failure = domain.failure.as_ref().ok_or_else(|| {
                missing(
                    p.clone().field("failure"),
                    "domain failure requires producer facts",
                )
            })?;
            let fact = failure.fact.as_ref().ok_or_else(|| {
                missing(
                    p.clone().field("failure").field("fact"),
                    "domain failure requires producer facts",
                )
            })?;
            let fact =
                crate::status::decode_failure_fact(fact, p.clone().field("failure").field("fact"))?;
            let detail = crate::status::decode_safe_detail(
                &failure.safe_detail,
                p.field("failure").field("safe_detail"),
            )?;
            OperationResult::DomainFailure {
                outcome,
                failure: OperationDomainFailure::new(fact, detail),
            }
        }
    };
    Ok(ReceiptHeader {
        operation_id,
        result,
    })
}

#[derive(Debug)]
pub struct DecodedReceipts {
    pub header_receipt: Option<ReceiptHeader>,
    pub receipts: Vec<ReceiptHeader>,
}

/// Validate header correlation independently of the ordered Task receipts.
pub fn decode_receipt_batch(
    src: &novarocks::ApplyTaskOperationsResponse,
    expected: &[TaskOperationId],
    expected_header: Option<TaskOperationId>,
    path: FieldPath,
) -> Result<DecodedReceipts, ProtocolError> {
    let header_receipt = src
        .header_receipt
        .as_ref()
        .map(|receipt| decode_receipt_header(receipt, path.clone().field("header_receipt")))
        .transpose()?;
    if header_receipt.as_ref().map(ReceiptHeader::operation_id) != expected_header {
        return Err(invalid(
            path.clone().field("header_receipt"),
            "missing, unexpected or mismatched creation header receipt",
        ));
    }
    let mut ids = std::collections::HashSet::with_capacity(expected.len());
    ids.extend(expected_header);
    if src.receipts.len() != expected.len() {
        return Err(invalid(
            path.clone().field("receipts"),
            "a batch response must carry exactly one receipt per request item",
        ));
    }
    let mut receipts = Vec::with_capacity(src.receipts.len());
    for (index, receipt) in src.receipts.iter().enumerate() {
        let receipt_path = path.clone().field("receipts").index(index);
        let header = decode_receipt_header(receipt, receipt_path.clone())?;
        if header.operation_id() != expected[index] || !ids.insert(header.operation_id()) {
            return Err(invalid(
                receipt_path.field("operation_id"),
                "a batch receipt does not correspond to its request item",
            ));
        }
        receipts.push(header);
    }
    Ok(DecodedReceipts {
        header_receipt,
        receipts,
    })
}

/// Decodes a dynamic filter read request.
pub fn decode_fetch_dynamic_filters(
    src: &novarocks::FetchTaskDynamicFiltersRequest,
    operation_id: TaskOperationId,
    path: FieldPath,
) -> Result<FetchTaskDynamicFilters, ProtocolError> {
    let identity = decode_identity_field(
        src.identity.as_ref(),
        path.clone(),
        "a dynamic filter read requires a task identity",
    )?;
    // Version zero means nothing has been acknowledged yet, which is a legal
    // starting state rather than a malformed request.
    let acknowledged = DomainVersion::new(src.acknowledged_version).ok();
    Ok(FetchTaskDynamicFilters::new(
        operation_id,
        identity,
        acknowledged,
    ))
}

/// Decodes a final info read request.
pub fn decode_get_final_task_info(
    src: &novarocks::GetFinalTaskInfoRequest,
    operation_id: TaskOperationId,
    path: FieldPath,
) -> Result<GetFinalTaskInfo, ProtocolError> {
    let key = crate::status::decode_final_task_info_key(
        src.identity.as_ref(),
        src.actual_stop_version,
        path,
    )?;
    Ok(GetFinalTaskInfo::new(operation_id, key))
}

/// Decodes one server-reported operation outcome.
///
/// A read whose response reports why it has nothing to return needs this: the
/// category is the answer, and a caller must not have to read a message string
/// to learn it.
pub fn decode_operation_outcome(
    value: i32,
    path: FieldPath,
) -> Result<OperationOutcome, ProtocolError> {
    decode_outcome(value, path)
}

/// Encodes a dynamic filter read request.
///
/// `acknowledged` is the reader's own cursor, and version zero is its "nothing
/// acknowledged yet" -- a published `DomainVersion` is nonzero, so the two
/// cannot collide.
pub fn encode_fetch_dynamic_filters(
    request: FetchTaskDynamicFilters,
) -> novarocks::FetchTaskDynamicFiltersRequest {
    novarocks::FetchTaskDynamicFiltersRequest {
        identity: Some(crate::identity::encode_task_identity(request.identity())),
        acknowledged_version: request.acknowledged_version().map_or(0, DomainVersion::get),
    }
}

/// Encodes a final info read request.
pub fn encode_get_final_task_info(key: FinalTaskInfoKey) -> novarocks::GetFinalTaskInfoRequest {
    novarocks::GetFinalTaskInfoRequest {
        identity: Some(crate::identity::encode_task_identity(key.identity())),
        actual_stop_version: key.stop_version().get(),
    }
}

/// Encodes the credential receipt of one node execution.
///
/// Only the accepted epoch is reported: no credential material, and no digest
/// of any, ever appears in a receipt.
pub fn encode_credential_receipt(
    domain_id: novarocks_execution_types::task_execution::domain::CredentialDomainId,
    epoch: CredentialEpoch,
) -> novarocks::NodeExecutionCredentialReceipt {
    novarocks::NodeExecutionCredentialReceipt {
        credential_domain_id: domain_id.get(),
        accepted_epoch: epoch.get(),
    }
}

pub fn encode_release_ack(
    node_execution: NodeExecutionRef,
    outcome: ReleaseOutcome,
    state: NodeExecutionState,
) -> Option<novarocks::ReleaseNodeExecutionAck> {
    Some(novarocks::ReleaseNodeExecutionAck {
        node_execution: Some(encode_node_execution_ref(node_execution)),
        outcome: encode_release_outcome(outcome),
        state: encode_node_execution_state_body(state)?,
        termination_cause: None,
    })
}

/// Everything one release acknowledgement states.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedReleaseAck {
    pub node_execution: NodeExecutionRef,
    pub outcome: ReleaseOutcome,
    pub state: NodeExecutionState,
    /// Why the node execution was terminated, when a release answered on one that was
    /// terminated instead of released.
    pub termination_cause: Option<novarocks_execution_types::task_execution::status::AbortCause>,
}

/// Decodes a release acknowledgement, returning the termination cause the
/// backend reported rather than validating and discarding it.
///
/// A release that comes back on a node execution that was terminated instead of
/// released carries the only statement of why.
pub fn decode_release_ack(
    src: &novarocks::ReleaseNodeExecutionAck,
    path: FieldPath,
) -> Result<DecodedReleaseAck, ProtocolError> {
    let node_execution = src.node_execution.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("node_execution"),
            "a release acknowledgement requires a node execution reference",
        )
    })?;
    let node_execution =
        decode_node_execution_ref(node_execution, path.clone().field("node_execution"))?;
    let outcome = decode_release_outcome(src.outcome, path.clone().field("outcome"))?;
    let state = decode_node_execution_state(src.state, path.clone().field("state"))?;
    let cause = src
        .termination_cause
        .map(|cause| decode_abort_cause(cause, path.clone().field("termination_cause")))
        .transpose()?;
    Ok(DecodedReleaseAck {
        node_execution,
        outcome,
        state,
        termination_cause: cause,
    })
}

/// Encodes a cancel reason back onto the wire, for a receipt or a status.
pub fn encode_cancel_reason_field(
    value: novarocks_execution_types::task_execution::status::CancelReason,
) -> i32 {
    encode_cancel_reason(value)
}

/// Encodes an abort cause back onto the wire.
pub fn encode_abort_cause_field(
    value: novarocks_execution_types::task_execution::status::AbortCause,
) -> i32 {
    encode_abort_cause(value)
}

/// Encodes one Worker receipt verdict back onto the wire.
pub fn encode_operation_outcome(value: OperationOutcome) -> i32 {
    encode_outcome(value)
}

/// Encodes a node execution state back onto the wire, or `None` for `Absent`.
pub fn encode_node_execution_state(value: NodeExecutionState) -> Option<i32> {
    encode_node_execution_state_body(value)
}

// The coordinator side of the operation surface: building requests, and reading
// the acknowledgements back.
//
// These are separate from the decoders above because the two roles use
// opposite halves. A backend decodes an operation and encodes a receipt; a
// coordinator encodes an operation and decodes a receipt. Keeping both halves in
// one module is what makes it impossible for them to drift apart.

/// Encodes one create operation from its two frozen carriers.
///
/// Both carriers are reused as they were frozen: this clones two shared byte
/// handles and encodes only the envelope, so a resend never walks or
/// re-encodes the plan or the metadata.
pub fn encode_create_task(
    envelope: OperationEnvelope,
    frozen_fragment: &FrozenBytes,
    creation_metadata: &FrozenBytes,
) -> novarocks::TaskOperation {
    novarocks::TaskOperation {
        envelope: Some(encode_envelope(envelope)),
        operation: Some(novarocks::task_operation::Operation::CreateTask(
            novarocks::CreateTaskRequest {
                frozen_fragment: frozen_fragment.to_bytes(),
                creation_metadata: creation_metadata.to_bytes(),
            },
        )),
    }
}

pub fn encode_update_task(
    request: &UpdateTask,
    domains: Vec<novarocks::TaskDomainUpdate>,
) -> novarocks::TaskOperation {
    novarocks::TaskOperation {
        envelope: Some(encode_envelope(request.envelope())),
        operation: Some(novarocks::task_operation::Operation::UpdateTask(
            novarocks::UpdateTaskRequest {
                identity: Some(crate::identity::encode_task_identity(request.identity())),
                domains,
            },
        )),
    }
}

pub fn encode_cancel_task(request: CancelTask) -> novarocks::TaskOperation {
    novarocks::TaskOperation {
        envelope: Some(encode_envelope(request.envelope())),
        operation: Some(novarocks::task_operation::Operation::CancelTask(
            novarocks::CancelTaskRequest {
                identity: Some(crate::identity::encode_task_identity(request.identity())),
                reason: encode_cancel_reason(request.reason()),
            },
        )),
    }
}

pub fn encode_abort_node_execution(request: AbortNodeExecution) -> novarocks::TaskOperation {
    novarocks::TaskOperation {
        envelope: Some(encode_envelope(request.envelope())),
        operation: Some(novarocks::task_operation::Operation::AbortNodeExecution(
            novarocks::AbortNodeExecutionRequest {
                node_execution: Some(encode_node_execution_ref(request.node_execution())),
                cause: encode_abort_cause(request.cause()),
            },
        )),
    }
}

pub fn encode_release_node_execution(request: ReleaseNodeExecution) -> novarocks::TaskOperation {
    novarocks::TaskOperation {
        envelope: Some(encode_envelope(request.envelope())),
        operation: Some(novarocks::task_operation::Operation::ReleaseNodeExecution(
            novarocks::ReleaseNodeExecutionRequest {
                node_execution: Some(encode_node_execution_ref(request.node_execution())),
            },
        )),
    }
}

/// Encodes one shared-domain advance.
pub fn encode_advance_node_execution_domain(
    request: &AdvanceNodeExecutionDomain,
    domain: novarocks::NodeExecutionDomainUpdate,
) -> novarocks::TaskOperation {
    novarocks::TaskOperation {
        envelope: Some(encode_envelope(request.envelope())),
        operation: Some(novarocks::task_operation::Operation::UpdateNodeExecution(
            novarocks::UpdateNodeExecutionRequest {
                advance_domain: Some(novarocks::AdvanceNodeExecutionDomainRequest {
                    node_execution: Some(encode_node_execution_ref(request.node_execution())),
                    domain: Some(domain),
                }),
            },
        )),
    }
}

/// Encode the remaining query budget separately from the immutable header.
pub fn encode_creation_header(
    request: &NodeExecutionCreationHeader,
    catalog: &catalog::NodeExecutionCatalogAssignment,
    initial_runtime_filter: novarocks::RuntimeFilterContribution,
    initial_credential: novarocks::NodeExecutionCredentialDomain,
    query_options: novarocks::QueryOptions,
    now: Instant,
) -> novarocks::NodeExecutionCreationHeader {
    novarocks::NodeExecutionCreationHeader {
        envelope: Some(encode_envelope(request.envelope())),
        identity: Some(match request.identity() {
            OperationIdentity::Statement(subject) => {
                novarocks::node_execution_creation_header::Identity::Statement(
                    novarocks::NodeExecutionStatementIdentity {
                        user: subject.user().to_string(),
                        groups: subject.groups().to_vec(),
                    },
                )
            }
            OperationIdentity::Background => {
                novarocks::node_execution_creation_header::Identity::Background(
                    novarocks::NodeExecutionBackgroundIdentity {},
                )
            }
        }),
        node_execution: Some(encode_node_execution_ref(request.node_execution())),
        catalog_assignment: Some(catalog.clone()),
        initial_runtime_filter: Some(initial_runtime_filter),
        initial_credential: Some(initial_credential),
        query_options: Some(query_options),
        query_deadline_remaining_ms: request.query_deadline().map(|deadline| {
            deadline
                .saturating_duration_since(now)
                .as_millis()
                .try_into()
                .expect("remaining duration fits the original query run time")
        }),
    }
}

/// Bundles operations into one per-backend batch, refusing anything that
/// exceeds the transport budget before it reaches the wire.
pub fn encode_operation_batch(
    operations: Vec<novarocks::TaskOperation>,
    budget: TransportBudget,
) -> Result<novarocks::ApplyTaskOperationsRequest, ProtocolError> {
    encode_operation_batch_request(
        None,
        operations,
        budget,
        NonZeroU64::new(budget.message_limits().ordinary_response_max_bytes as u64)
            .expect("validated response limit"),
    )
}

/// Encodes an Apply request with the coordinator's decoded response limit.
pub fn encode_operation_batch_with_response_limit(
    operations: Vec<novarocks::TaskOperation>,
    budget: TransportBudget,
    response_max_bytes: NonZeroU64,
) -> Result<novarocks::ApplyTaskOperationsRequest, ProtocolError> {
    encode_operation_batch_request(None, operations, budget, response_max_bytes)
}

pub fn encode_creation_batch(
    header: novarocks::NodeExecutionCreationHeader,
    operations: Vec<novarocks::TaskOperation>,
    budget: TransportBudget,
    response_max_bytes: NonZeroU64,
) -> Result<novarocks::ApplyTaskOperationsRequest, ProtocolError> {
    if operations.iter().any(|operation| {
        !matches!(
            operation.operation,
            Some(novarocks::task_operation::Operation::CreateTask(_))
        )
    }) {
        return Err(invalid(
            FieldPath::root("apply_task_operations"),
            "header may only accompany creates",
        ));
    }
    encode_operation_batch_request(Some(header), operations, budget, response_max_bytes)
}

fn encode_operation_batch_request(
    creation_header: Option<novarocks::NodeExecutionCreationHeader>,
    operations: Vec<novarocks::TaskOperation>,
    budget: TransportBudget,
    response_max_bytes: NonZeroU64,
) -> Result<novarocks::ApplyTaskOperationsRequest, ProtocolError> {
    let path = FieldPath::root("apply_task_operations");
    let response_max_bytes = decode_apply_response_limit(response_max_bytes.get(), path.clone())?;
    let request = novarocks::ApplyTaskOperationsRequest {
        creation_header,
        response_max_bytes: response_max_bytes.get(),
        operations,
    };
    let encoded_len = request.encoded_len();
    if (request.operations.is_empty() && request.creation_header.is_none())
        || !budget.batch_fits(false, encoded_len)
    {
        return Err(out_of_range(
            path.field("operations"),
            "ordinary Apply requires work within the method byte limit",
        ));
    }
    Ok(request)
}

/// Encodes the closed control batch from typed FE operations. Refuses any
/// operation whose schema could carry plan or large domain content.
pub fn encode_control_operation_batch(
    operations: Vec<novarocks::TaskOperation>,
    budget: TransportBudget,
) -> Result<novarocks::ApplyTaskControlOperationsRequest, ProtocolError> {
    encode_control_operation_batch_request(
        operations,
        budget,
        NonZeroU64::new(budget.message_limits().control_response_max_bytes as u64)
            .expect("validated response limit"),
    )
}

/// Encodes a control Apply request with the coordinator's decoded response limit.
pub fn encode_control_operation_batch_with_response_limit(
    operations: Vec<novarocks::TaskOperation>,
    budget: TransportBudget,
    response_max_bytes: NonZeroU64,
) -> Result<novarocks::ApplyTaskControlOperationsRequest, ProtocolError> {
    encode_control_operation_batch_request(operations, budget, response_max_bytes)
}

fn encode_control_operation_batch_request(
    operations: Vec<novarocks::TaskOperation>,
    budget: TransportBudget,
    response_max_bytes: NonZeroU64,
) -> Result<novarocks::ApplyTaskControlOperationsRequest, ProtocolError> {
    let path = FieldPath::root("apply_task_control_operations");
    let response_max_bytes = decode_apply_response_limit(response_max_bytes.get(), path.clone())?;
    let path = path.field("operations");
    if operations.is_empty() {
        return Err(invalid(
            path,
            "control Apply requires at least one operation",
        ));
    }
    let mut controls = Vec::with_capacity(operations.len());
    for (index, operation) in operations.into_iter().enumerate() {
        let control = match operation.operation {
            Some(novarocks::task_operation::Operation::CancelTask(request)) => {
                novarocks::task_control_operation::Control::CancelTask(request)
            }
            Some(novarocks::task_operation::Operation::AbortNodeExecution(request)) => {
                novarocks::task_control_operation::Control::AbortNodeExecution(request)
            }
            Some(novarocks::task_operation::Operation::ReleaseNodeExecution(request)) => {
                novarocks::task_control_operation::Control::ReleaseNodeExecution(request)
            }
            Some(novarocks::task_operation::Operation::UpdateTask(request)) => {
                if request.domains.is_empty() || request.domains.len() > MAX_DOMAIN_UPDATES {
                    return Err(invalid(
                        path.clone().index(index),
                        "close projection requires 1..=256 destinations",
                    ));
                }
                let destinations = request
                    .domains
                    .into_iter()
                    .map(|domain| match domain.domain {
                        Some(novarocks::task_domain_update::Domain::CloseExchangeDestination(
                            destination,
                        )) => Ok(destination),
                        _ => Err(invalid(
                            path.clone().index(index),
                            "control UpdateTask may only close frozen destinations",
                        )),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                novarocks::task_control_operation::Control::CloseExchangeDestinations(
                    novarocks::CloseExchangeDestinationsRequest {
                        identity: request.identity,
                        destinations,
                    },
                )
            }
            Some(novarocks::task_operation::Operation::UpdateNodeExecution(_))
            | Some(novarocks::task_operation::Operation::CreateTask(_))
            | None => {
                return Err(invalid(
                    path.clone().index(index),
                    "operation is not a small control command",
                ));
            }
        };
        controls.push(novarocks::TaskControlOperation {
            envelope: operation.envelope,
            control: Some(control),
        });
    }
    let request = novarocks::ApplyTaskControlOperationsRequest {
        response_max_bytes: response_max_bytes.get(),
        operations: controls,
    };
    if !budget.batch_fits(true, request.encoded_len()) {
        return Err(out_of_range(
            path,
            "control Apply exceeds the method byte limit",
        ));
    }
    Ok(request)
}

/// Validates the advertised decoded-message limit on either Apply method.
pub fn decode_apply_response_limit(raw: u64, path: FieldPath) -> Result<NonZeroU64, ProtocolError> {
    let path = path.field("response_max_bytes");
    let limit = NonZeroU64::new(raw)
        .ok_or_else(|| missing(path.clone(), "Apply requires a nonzero response limit"))?;
    if u32::try_from(raw).is_err() {
        return Err(out_of_range(
            path,
            "response limit exceeds the gRPC frame representation",
        ));
    }
    Ok(limit)
}

/// Encodes the progression of one *accepted* domain.
///
/// Returns `None` for a conflict, which has no value on the wire because a
/// conflicting domain refuses its whole operation and carries no
/// acknowledgement body at all. Folding it into `APPLY` would report a refusal
/// as an application, so this refuses instead.
fn encode_accepted_progression(value: DomainProgression) -> Option<i32> {
    let encoded = match value {
        DomainProgression::Apply => novarocks::AcceptedDomainProgression::Apply,
        DomainProgression::Idempotent => novarocks::AcceptedDomainProgression::Idempotent,
        DomainProgression::Older => novarocks::AcceptedDomainProgression::Older,
        DomainProgression::Conflict(_) => return None,
    };
    Some(encoded as i32)
}

/// Decodes the progression of one accepted domain.
fn decode_accepted_progression(
    value: i32,
    path: FieldPath,
) -> Result<DomainProgression, ProtocolError> {
    match novarocks::AcceptedDomainProgression::try_from(value) {
        Ok(novarocks::AcceptedDomainProgression::Apply) => Ok(DomainProgression::Apply),
        Ok(novarocks::AcceptedDomainProgression::Idempotent) => Ok(DomainProgression::Idempotent),
        Ok(novarocks::AcceptedDomainProgression::Older) => Ok(DomainProgression::Older),
        Ok(novarocks::AcceptedDomainProgression::Unspecified) => Err(invalid_enum(
            path,
            "an accepted domain receipt requires a progression",
        )),
        Err(_) => Err(invalid_enum(
            path,
            "unknown accepted domain progression value",
        )),
    }
}

/// Reads the accepted version of one scalar-versioned domain receipt.
///
/// Version zero means nothing has been accepted yet, which is a legal state
/// rather than a malformed receipt.
fn decode_scalar_receipt(src: &novarocks::ScalarDomainReceipt) -> Option<DomainVersion> {
    DomainVersion::new(src.accepted_version).ok()
}

/// Decodes one task-scoped domain receipt.
pub fn decode_task_domain_receipt(
    src: &novarocks::TaskDomainReceipt,
    path: FieldPath,
) -> Result<TaskDomainReceipt, ProtocolError> {
    let progression =
        decode_accepted_progression(src.progression, path.clone().field("progression"))?;
    let receipt = src.receipt.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("receipt"),
            "a task domain receipt requires a typed body",
        )
    })?;
    match receipt {
        novarocks::task_domain_receipt::Receipt::SplitAssignment(split) => {
            let node_path = path.field("split_assignment").field("nodes");
            let mut nodes = Vec::with_capacity(split.nodes.len());
            for (index, node) in split.nodes.iter().enumerate() {
                nodes.push(decode_plan_node_split_receipt(
                    node,
                    node_path.clone().index(index),
                )?);
            }
            Ok(TaskDomainReceipt::SplitAssignment { nodes, progression })
        }
        novarocks::task_domain_receipt::Receipt::DynamicFilter(scalar) => {
            Ok(TaskDomainReceipt::TaskDynamicFilter {
                accepted_version: decode_scalar_receipt(scalar),
                progression,
            })
        }
        novarocks::task_domain_receipt::Receipt::OpenExchangeEdges(edges) => {
            let receipt_path = path.field("open_exchange_edges");
            let accepted_version =
                EdgeOpenVersion::new(edges.accepted_version).map_err(|error| {
                    invalid(
                        receipt_path.clone().field("accepted_version"),
                        error.to_string(),
                    )
                })?;
            let edge_path = receipt_path.field("opened_edge_ids");
            let mut opened = Vec::with_capacity(edges.opened_edge_ids.len());
            for (index, edge) in edges.opened_edge_ids.iter().enumerate() {
                opened.push(
                    ExchangeEdgeId::new(*edge).map_err(|error| {
                        invalid(edge_path.clone().index(index), error.to_string())
                    })?,
                );
            }
            Ok(TaskDomainReceipt::OpenExchangeEdges {
                accepted_version,
                opened,
                progression,
            })
        }
        novarocks::task_domain_receipt::Receipt::CloseExchangeDestination(scalar) => {
            let accepted_version =
                DomainVersion::new(scalar.accepted_version).map_err(|error| {
                    invalid(
                        path.field("close_exchange_destination")
                            .field("accepted_version"),
                        error.to_string(),
                    )
                })?;
            Ok(TaskDomainReceipt::CloseExchangeDestination {
                accepted_version,
                progression,
            })
        }
    }
}

/// Decodes one node execution domain receipt.
pub fn decode_node_execution_domain_receipt(
    src: &novarocks::NodeExecutionDomainReceipt,
    path: FieldPath,
) -> Result<NodeExecutionDomainReceipt, ProtocolError> {
    let progression =
        decode_accepted_progression(src.progression, path.clone().field("progression"))?;
    let receipt = src.receipt.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("receipt"),
            "a node execution domain receipt requires a typed body",
        )
    })?;
    match receipt {
        novarocks::node_execution_domain_receipt::Receipt::CatalogBinding(scalar) => {
            Ok(NodeExecutionDomainReceipt::CatalogBinding {
                accepted_version: decode_scalar_receipt(scalar),
                progression,
            })
        }
        novarocks::node_execution_domain_receipt::Receipt::SharedDynamicFilter(scalar) => {
            Ok(NodeExecutionDomainReceipt::SharedDynamicFilter {
                accepted_version: decode_scalar_receipt(scalar),
                progression,
            })
        }
        novarocks::node_execution_domain_receipt::Receipt::Credential(credential) => {
            let credential_path = path.field("credential");
            let accepted_epoch =
                CredentialEpoch::new(credential.accepted_epoch).map_err(|error| {
                    invalid(
                        credential_path.clone().field("accepted_epoch"),
                        error.to_string(),
                    )
                })?;
            Ok(NodeExecutionDomainReceipt::Credential {
                credential_domain_id: CredentialDomainId::new(credential.credential_domain_id),
                accepted_epoch,
                progression,
            })
        }
    }
}

/// Returns `None` when the receipt holds a conflict, which no acknowledgement
/// body can carry: a conflicting domain refuses its whole operation instead.
pub fn encode_task_domain_receipt(
    value: &TaskDomainReceipt,
) -> Option<novarocks::TaskDomainReceipt> {
    use novarocks_execution_types::task_execution::operation::TaskDomainReceipt as Receipt;
    let progression = encode_accepted_progression(match value {
        Receipt::SplitAssignment { progression, .. }
        | Receipt::TaskDynamicFilter { progression, .. }
        | Receipt::OpenExchangeEdges { progression, .. }
        | Receipt::CloseExchangeDestination { progression, .. } => *progression,
    })?;
    let receipt = match value {
        Receipt::SplitAssignment { nodes, .. } => {
            novarocks::task_domain_receipt::Receipt::SplitAssignment(
                novarocks::TaskSplitAssignmentReceipt {
                    nodes: nodes
                        .iter()
                        .copied()
                        .map(crate::domain::encode_plan_node_split_receipt)
                        .collect(),
                },
            )
        }
        Receipt::TaskDynamicFilter {
            accepted_version, ..
        } => {
            novarocks::task_domain_receipt::Receipt::DynamicFilter(novarocks::ScalarDomainReceipt {
                accepted_version: accepted_version.map_or(0, DomainVersion::get),
            })
        }
        Receipt::OpenExchangeEdges {
            accepted_version,
            opened,
            ..
        } => novarocks::task_domain_receipt::Receipt::OpenExchangeEdges(
            novarocks::OpenExchangeEdgesReceipt {
                opened_edge_ids: opened.iter().map(|edge| edge.get()).collect(),
                accepted_version: accepted_version.get(),
            },
        ),
        Receipt::CloseExchangeDestination {
            accepted_version, ..
        } => novarocks::task_domain_receipt::Receipt::CloseExchangeDestination(
            novarocks::ScalarDomainReceipt {
                accepted_version: accepted_version.get(),
            },
        ),
    };
    Some(novarocks::TaskDomainReceipt {
        receipt: Some(receipt),
        progression,
    })
}

/// Encodes one node execution domain receipt.
/// Returns `None` when the receipt holds a conflict, for the same reason its
/// task-scoped sibling does.
pub fn encode_node_execution_domain_receipt(
    value: &NodeExecutionDomainReceipt,
) -> Option<novarocks::NodeExecutionDomainReceipt> {
    use novarocks_execution_types::task_execution::operation::NodeExecutionDomainReceipt as Receipt;
    let progression = encode_accepted_progression(match value {
        Receipt::CatalogBinding { progression, .. }
        | Receipt::SharedDynamicFilter { progression, .. }
        | Receipt::Credential { progression, .. } => *progression,
    })?;
    let receipt = match value {
        Receipt::CatalogBinding {
            accepted_version, ..
        } => novarocks::node_execution_domain_receipt::Receipt::CatalogBinding(
            novarocks::ScalarDomainReceipt {
                accepted_version: accepted_version.map_or(0, DomainVersion::get),
            },
        ),
        Receipt::SharedDynamicFilter {
            accepted_version, ..
        } => novarocks::node_execution_domain_receipt::Receipt::SharedDynamicFilter(
            novarocks::ScalarDomainReceipt {
                accepted_version: accepted_version.map_or(0, DomainVersion::get),
            },
        ),
        Receipt::Credential {
            credential_domain_id,
            accepted_epoch,
            ..
        } => novarocks::node_execution_domain_receipt::Receipt::Credential(
            novarocks::NodeExecutionCredentialReceipt {
                credential_domain_id: credential_domain_id.get(),
                accepted_epoch: accepted_epoch.get(),
            },
        ),
    };
    Some(novarocks::NodeExecutionDomainReceipt {
        receipt: Some(receipt),
        progression,
    })
}

/// Encodes a create acknowledgement.
///
/// Returns `None` when any accepted domain holds a progression the wire cannot
/// carry, so a conflict can never be shipped as part of an applied create.
pub fn encode_create_task_ack(value: &CreateTaskReceipt) -> Option<novarocks::CreateTaskAck> {
    Some(novarocks::CreateTaskAck {
        identity: Some(crate::identity::encode_task_identity(value.identity())),
        accepted_domains: encode_task_domain_receipts(value.domains())?,
        current_status: Some(crate::status::encode_task_status(value.current_status())),
    })
}

/// Encodes an update acknowledgement.
///
/// Returns `None` for the same reason a create acknowledgement does.
pub fn encode_update_task_ack(value: &UpdateTaskReceipt) -> Option<novarocks::UpdateTaskAck> {
    Some(novarocks::UpdateTaskAck {
        identity: Some(crate::identity::encode_task_identity(value.identity())),
        accepted_domains: encode_task_domain_receipts(value.domains())?,
    })
}

/// Encodes every task domain receipt, or nothing if one of them cannot be
/// represented. A partially encoded list would silently shorten an
/// acknowledgement, which reads as "that domain was never in the request".
fn encode_task_domain_receipts(
    values: &[TaskDomainReceipt],
) -> Option<Vec<novarocks::TaskDomainReceipt>> {
    values.iter().map(encode_task_domain_receipt).collect()
}

/// Decodes a create acknowledgement against the identity the caller sent.
///
/// The expected identity is the caller's, not the message's: a receipt that
/// agrees with itself proves nothing, and a create acknowledgement addressed
/// to a different task must not be read as this task's proof of installation.
pub fn decode_create_task_ack(
    src: &novarocks::CreateTaskAck,
    expected: TaskIdentity,
    path: FieldPath,
) -> Result<CreateTaskReceipt, ProtocolError> {
    let identity = decode_identity_field(
        src.identity.as_ref(),
        path.clone(),
        "a create acknowledgement requires a task identity",
    )?;
    if identity != expected {
        return Err(invalid(
            path.clone().field("identity"),
            "a create acknowledgement names a different task than the request",
        ));
    }
    let domains = decode_task_domain_receipts(&src.accepted_domains, path.clone())?;
    let status = src.current_status.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("current_status"),
            "a create acknowledgement requires the task's current status",
        )
    })?;
    let status_path = path.field("current_status");
    let status = crate::status::decode_task_status(status, status_path.clone())?;
    if status.identity() != expected {
        return Err(invalid(
            status_path.field("identity"),
            "a create acknowledgement carries the status of a different task",
        ));
    }
    Ok(CreateTaskReceipt::new(identity, domains, status))
}

/// Decodes an update acknowledgement against the identity the caller sent.
pub fn decode_update_task_ack(
    src: &novarocks::UpdateTaskAck,
    expected: TaskIdentity,
    path: FieldPath,
) -> Result<UpdateTaskReceipt, ProtocolError> {
    let identity = decode_identity_field(
        src.identity.as_ref(),
        path.clone(),
        "an update acknowledgement requires a task identity",
    )?;
    if identity != expected {
        return Err(invalid(
            path.clone().field("identity"),
            "an update acknowledgement names a different task than the request",
        ));
    }
    let domains = decode_task_domain_receipts(&src.accepted_domains, path)?;
    Ok(UpdateTaskReceipt::new(identity, domains))
}

fn decode_task_domain_receipts(
    src: &[novarocks::TaskDomainReceipt],
    path: FieldPath,
) -> Result<Vec<TaskDomainReceipt>, ProtocolError> {
    let domain_path = path.field("accepted_domains");
    if src.len() > MAX_DOMAIN_UPDATES {
        return Err(out_of_range(
            domain_path,
            "an acknowledgement reports more domains than one operation may carry",
        ));
    }
    let mut domains = Vec::with_capacity(src.len());
    for (index, domain) in src.iter().enumerate() {
        domains.push(decode_task_domain_receipt(
            domain,
            domain_path.clone().index(index),
        )?);
    }
    Ok(domains)
}

/// Decodes a node execution acknowledgement against the node execution the caller
/// sent, returning the receipt and the termination cause the backend reported.
///
/// The cause is returned rather than validated and dropped: it is the only
/// statement of why a node execution the coordinator still believed in is gone.
pub fn decode_node_execution_ack(
    src: &novarocks::NodeExecutionAck,
    expected: NodeExecutionRef,
    path: FieldPath,
) -> Result<
    (
        NodeExecutionReceipt,
        Option<novarocks_execution_types::task_execution::status::AbortCause>,
    ),
    ProtocolError,
> {
    let node_execution = src.node_execution.as_ref().ok_or_else(|| {
        missing(
            path.clone().field("node_execution"),
            "a node execution acknowledgement requires a node execution reference",
        )
    })?;
    let node_execution =
        decode_node_execution_ref(node_execution, path.clone().field("node_execution"))?;
    if node_execution != expected {
        return Err(invalid(
            path.clone().field("node_execution"),
            "a node execution acknowledgement names a different node execution than the request",
        ));
    }
    let state = decode_node_execution_state(src.state, path.clone().field("state"))?;
    let mut receipt = NodeExecutionReceipt::new(node_execution, state);
    let domain_path = path.clone().field("accepted_domains");
    if src.accepted_domains.len() > MAX_DOMAIN_UPDATES {
        return Err(out_of_range(
            domain_path,
            "an acknowledgement reports more domains than one operation may carry",
        ));
    }
    let mut domains = Vec::with_capacity(src.accepted_domains.len());
    for (index, domain) in src.accepted_domains.iter().enumerate() {
        domains.push(decode_node_execution_domain_receipt(
            domain,
            domain_path.clone().index(index),
        )?);
    }
    receipt = receipt.with_domains(domains);
    let cause = src
        .termination_cause
        .map(|cause| decode_abort_cause(cause, path.field("termination_cause")))
        .transpose()?;
    Ok((receipt, cause))
}

/// Encodes a node execution acknowledgement.
///
/// Returns `None` when the receipt reports the one state that has no wire
/// representation.
pub fn encode_node_execution_ack(
    value: &novarocks_execution_types::task_execution::operation::NodeExecutionReceipt,
    termination_cause: Option<novarocks_execution_types::task_execution::status::AbortCause>,
) -> Option<novarocks::NodeExecutionAck> {
    Some(novarocks::NodeExecutionAck {
        node_execution: Some(encode_node_execution_ref(value.node_execution())),
        state: encode_node_execution_state_body(value.state())?,
        accepted_domains: value
            .domains()
            .iter()
            .map(encode_node_execution_domain_receipt)
            .collect::<Option<Vec<_>>>()?,
        termination_cause: termination_cause.map(encode_abort_cause),
    })
}

/// Encodes exactly the original Worker result branch.
pub fn encode_receipt(
    operation_id: TaskOperationId,
    result: OperationResult<novarocks::task_operation_verdict::Ack>,
) -> novarocks::TaskOperationReceipt {
    let result = match result {
        OperationResult::Verdict {
            outcome,
            detail,
            acknowledgement,
        } => novarocks::task_operation_receipt::Result::Verdict(novarocks::TaskOperationVerdict {
            outcome: encode_outcome(outcome),
            safe_detail: detail.map_or_else(String::new, |d| d.as_str().to_owned()),
            safe_field_path: None,
            ack: acknowledgement,
        }),
        OperationResult::DomainFailure { outcome, failure } => {
            novarocks::task_operation_receipt::Result::DomainFailure(
                novarocks::TaskOperationDomainFailure {
                    outcome: encode_outcome(outcome.outcome()),
                    failure: Some(novarocks::OperationDomainFailure {
                        fact: Some(crate::status::encode_failure_fact(failure.fact())),
                        safe_detail: failure.detail().as_str().to_owned(),
                    }),
                },
            )
        }
    };
    novarocks::TaskOperationReceipt {
        operation_id: Some(encode_task_operation_id(operation_id)),
        result: Some(result),
    }
}

/// Encodes the minimum refusal for an operation left unapplied by the reply budget.
pub fn encode_reply_capacity_refusal(
    operation_id: TaskOperationId,
) -> novarocks::TaskOperationReceipt {
    encode_receipt(
        operation_id,
        OperationResult::Verdict {
            outcome: OperationOutcome::ReplyCapacityExceeded,
            detail: None,
            acknowledgement: None,
        },
    )
}

/// Encodes one status stream event.
pub fn encode_status_event(
    value: &novarocks_execution_types::task_execution::status::TaskStatus,
) -> novarocks::TaskStatusStreamEvent {
    novarocks::TaskStatusStreamEvent {
        event: Some(novarocks::task_status_stream_event::Event::TaskStatus(
            crate::status::encode_task_status(value),
        )),
        source_revision: None,
    }
}

/// Resume a single node execution from the last applied revision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RevisionStatusSubscription {
    pub node_execution: NodeExecutionRef,
    pub generation: NonZeroU64,
    pub resume_revision: u64,
}

pub fn encode_revision_status_subscription(
    request: RevisionStatusSubscription,
) -> novarocks::SubscribeTaskStatusRequest {
    novarocks::SubscribeTaskStatusRequest {
        node_execution: Some(encode_node_execution_ref(request.node_execution)),
        generation: request.generation.get(),
        resume_revision: request.resume_revision,
    }
}

pub fn decode_revision_status_subscription(
    src: &novarocks::SubscribeTaskStatusRequest,
    path: FieldPath,
) -> Result<RevisionStatusSubscription, ProtocolError> {
    let node_execution_path = path.clone().field("node_execution");
    let node_execution = src.node_execution.as_ref().ok_or_else(|| {
        missing(
            node_execution_path.clone(),
            "subscription requires a node execution",
        )
    })?;
    let node_execution = decode_node_execution_ref(node_execution, node_execution_path)?;
    let generation = NonZeroU64::new(src.generation).ok_or_else(|| {
        invalid(
            path.field("generation"),
            "subscription generation must be nonzero",
        )
    })?;
    Ok(RevisionStatusSubscription {
        node_execution,
        generation,
        resume_revision: src.resume_revision,
    })
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct CoveredCatchUpComplete {
    pub generation: u64,
    pub initial_cut: u64,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct CoveredObservationBookmark {
    pub generation: u64,
    pub sequence: u64,
    pub covered_prefix: u64,
    pub source_cut: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "Status events carry frozen TaskStatus snapshots by value; boxing would change the consumer contract and allocate per event."
)]
pub enum CoveredStatusStreamFact {
    Status(TaskStatus),
    FinalCounters(TaskFinalCounters),
    CatchUpComplete(CoveredCatchUpComplete),
    Bookmark(CoveredObservationBookmark),
}

/// `source_revision` is present only for a live fact. A catch-up fact has no
/// revision of its own; CatchUpComplete and Bookmark carry their explicit cut.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoveredStatusStreamEvent {
    pub fact: CoveredStatusStreamFact,
    pub source_revision: Option<u64>,
}

fn decode_covered_identity(
    wire: Option<&novarocks::TaskIdentity>,
    path: FieldPath,
) -> Result<TaskIdentity, ProtocolError> {
    let wire = wire.ok_or_else(|| missing(path.clone(), "observation requires task identity"))?;
    decode_task_identity(wire, path)
}

/// Decodes a source fact or marker of a revision subscription.
pub fn decode_revision_status_event(
    src: &novarocks::TaskStatusStreamEvent,
    path: FieldPath,
) -> Result<CoveredStatusStreamEvent, ProtocolError> {
    let event = src
        .event
        .as_ref()
        .ok_or_else(|| missing(path.clone(), "covered observation requires a body"))?;
    if src.source_revision == Some(0) {
        return Err(invalid(
            path.clone().field("source_revision"),
            "live revision must be nonzero",
        ));
    }
    let fact = match event {
        novarocks::task_status_stream_event::Event::TaskStatus(value) => {
            CoveredStatusStreamFact::Status(crate::status::decode_task_status(
                value,
                path.clone().field("task_status"),
            )?)
        }
        novarocks::task_status_stream_event::Event::FinalCounters(value) => {
            let item_path = path.clone().field("final_counters");
            let identity = decode_covered_identity(
                value.identity.as_ref(),
                item_path.clone().field("identity"),
            )?;
            let version = TaskStopVersion::new(value.version)
                .map_err(|error| invalid(item_path.clone().field("version"), error.to_string()))?;
            let counters = value.final_counters.as_ref().ok_or_else(|| {
                missing(
                    item_path.field("final_counters"),
                    "task stop requires final counters",
                )
            })?;
            CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                identity,
                version,
                crate::status::decode_execution_counters(counters),
            ))
        }
        novarocks::task_status_stream_event::Event::CatchUpComplete(value) => {
            if value.generation == 0 {
                return Err(invalid(
                    path.clone().field("catch_up_complete").field("generation"),
                    "catch-up generation must be nonzero",
                ));
            }
            CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                generation: value.generation,
                initial_cut: value.initial_cut,
            })
        }
        novarocks::task_status_stream_event::Event::Bookmark(value) => {
            if value.generation == 0
                || value.sequence == 0
                || value.covered_prefix > value.source_cut
            {
                return Err(invalid(
                    path.clone().field("bookmark"),
                    "bookmark requires nonzero generation and sequence, with covered prefix at or below cut",
                ));
            }
            CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation: value.generation,
                sequence: value.sequence,
                covered_prefix: value.covered_prefix,
                source_cut: value.source_cut,
            })
        }
    };
    if matches!(
        fact,
        CoveredStatusStreamFact::CatchUpComplete(_) | CoveredStatusStreamFact::Bookmark(_)
    ) && src.source_revision.is_some()
    {
        return Err(invalid(
            path.field("source_revision"),
            "catch-up marker and bookmark frames cannot carry a live revision",
        ));
    }
    Ok(CoveredStatusStreamEvent {
        fact,
        source_revision: src.source_revision,
    })
}

/// Encodes a source fact or marker of a revision subscription.
pub fn encode_revision_status_event(
    value: &CoveredStatusStreamEvent,
) -> Result<novarocks::TaskStatusStreamEvent, ProtocolError> {
    use novarocks::task_status_stream_event::Event;
    let event = match &value.fact {
        CoveredStatusStreamFact::Status(status) => {
            Event::TaskStatus(crate::status::encode_task_status(status))
        }
        CoveredStatusStreamFact::FinalCounters(receipt) => {
            Event::FinalCounters(novarocks::TaskFinalCounters {
                identity: Some(encode_task_identity(receipt.identity())),
                version: receipt.version().get(),
                final_counters: Some(crate::status::encode_execution_counters(
                    receipt.final_counters(),
                )),
            })
        }
        CoveredStatusStreamFact::CatchUpComplete(value) => {
            Event::CatchUpComplete(novarocks::CatchUpComplete {
                generation: value.generation,
                initial_cut: value.initial_cut,
            })
        }
        CoveredStatusStreamFact::Bookmark(value) => {
            Event::Bookmark(novarocks::ObservationBookmark {
                generation: value.generation,
                sequence: value.sequence,
                covered_prefix: value.covered_prefix,
                source_cut: value.source_cut,
            })
        }
    };
    let wire = novarocks::TaskStatusStreamEvent {
        event: Some(event),
        source_revision: value.source_revision,
    };
    decode_revision_status_event(&wire, FieldPath::root("covered_status_event"))?;
    Ok(wire)
}

#[cfg(test)]
fn observation_test_identity() -> (NodeExecutionRef, TaskIdentity) {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

    let execution =
        QueryExecutionId::new(QueryId::new(13, 14), AttemptId::new(1).unwrap()).unwrap();
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let node_execution = NodeExecutionRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        backend,
    );
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(2).unwrap(),
        backend,
    );
    (node_execution, task)
}

/// One diagnostic read shares the original observation deadline and never
/// extends the lifetime of the node execution or its terminal record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FinalNodeExecutionRead {
    pub node_execution: NodeExecutionRef,
    pub max_wait: MaxWait,
    pub response_max_bytes: NonZeroU64,
}

pub fn decode_final_node_execution_read(
    src: &novarocks::GetFinalNodeExecutionInfoRequest,
    path: FieldPath,
) -> Result<FinalNodeExecutionRead, ProtocolError> {
    let target = path.clone().field("node_execution");
    let id = src.node_execution.as_ref().ok_or_else(|| {
        missing(
            target.clone(),
            "a diagnostic read requires an exact node execution",
        )
    })?;
    Ok(FinalNodeExecutionRead {
        node_execution: decode_node_execution_ref(id, target)?,
        max_wait: MaxWait::new(Duration::from_millis(src.max_wait_millis))
            .map_err(|err| invalid(path.clone().field("max_wait_millis"), err.to_string()))?,
        response_max_bytes: decode_apply_response_limit(src.response_max_bytes, path)?,
    })
}

pub fn encode_final_node_execution_read(
    read: FinalNodeExecutionRead,
) -> novarocks::GetFinalNodeExecutionInfoRequest {
    novarocks::GetFinalNodeExecutionInfoRequest {
        node_execution: Some(encode_node_execution_ref(read.node_execution)),
        max_wait_millis: read.max_wait.get().as_millis() as u64,
        response_max_bytes: read.response_max_bytes.get(),
    }
}

pub fn encode_final_node_execution_info(
    node_execution: NodeExecutionRef,
    value: Result<&QueryTerminalProfileContributionTelemetry, OperationOutcome>,
) -> novarocks::GetFinalNodeExecutionInfoResponse {
    use novarocks::get_final_node_execution_info_response::Result as Reply;
    novarocks::GetFinalNodeExecutionInfoResponse {
        node_execution: Some(encode_node_execution_ref(node_execution)),
        result: Some(match value {
            Ok(value) => Reply::RuntimeFilter(value.as_proto().clone()),
            Err(reason) => Reply::Unavailable(encode_operation_outcome(reason)),
        }),
    }
}

pub fn decode_final_node_execution_info(
    src: &novarocks::GetFinalNodeExecutionInfoResponse,
    expected: NodeExecutionRef,
    path: FieldPath,
) -> Result<Result<QueryTerminalProfileContributionTelemetry, OperationOutcome>, ProtocolError> {
    use novarocks::get_final_node_execution_info_response::Result as Reply;
    let target = path.clone().field("node_execution");
    let id = src.node_execution.as_ref().ok_or_else(|| {
        missing(
            target.clone(),
            "a diagnostic reply requires an exact node execution",
        )
    })?;
    if decode_node_execution_ref(id, target.clone())? != expected {
        return Err(invalid(
            target,
            "diagnostic reply names a different node execution",
        ));
    }
    match src
        .result
        .as_ref()
        .ok_or_else(|| missing(path.clone(), "diagnostic reply requires a result"))?
    {
        Reply::RuntimeFilter(value) => {
            QueryTerminalProfileContributionTelemetry::parse(value.clone()).map(Ok)
        }
        Reply::Unavailable(raw) => {
            let reason = decode_outcome(*raw, path.clone().field("unavailable"))?;
            match reason {
                OperationOutcome::NotReady
                | OperationOutcome::Gone
                | OperationOutcome::OperationTimedOut
                | OperationOutcome::ReplyCapacityExceeded
                | OperationOutcome::ResourceExhausted
                | OperationOutcome::OwnerFailed
                | OperationOutcome::IdentityMismatch
                | OperationOutcome::NodeExecutionNotEstablished => Ok(Err(reason)),
                _ => Err(invalid(path, "invalid diagnostic unavailability reason")),
            }
        }
    }
}
impl fmt::Debug for DecodedApplyBatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DecodedApplyBatch")
            .field("has_header", &self.creation_header.is_some())
            .field("operations", &self.operations)
            .finish()
    }
}
