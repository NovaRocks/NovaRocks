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

//! Allocation-free invoice for the original operation codec. Payloads stay
//! borrowed from the same codec-produced facts; no DTO or transport is formed.
use super::*;
use crate::creation::size::{
    CreationSizeOverflow, message as raw_message, node_execution, packed, task, uint,
};
use crate::domain::{stored_credential, stored_message};
use novarocks_execution_types::task_execution::operation::{
    CredentialUpdate, NodeExecutionDomainUpdate, TaskDomainUpdate,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WireSizeError {
    Overflow,
    NotCodecProduced,
}
impl From<CreationSizeOverflow> for WireSizeError {
    fn from(_: CreationSizeOverflow) -> Self {
        Self::Overflow
    }
}
pub type SizeResult = Result<usize, WireSizeError>;
fn message(tag: u32, bytes: usize) -> SizeResult {
    raw_message(tag, bytes).map_err(Into::into)
}
fn add(a: usize, b: usize) -> SizeResult {
    a.checked_add(b).ok_or(WireSizeError::Overflow)
}
fn sum(values: impl IntoIterator<Item = usize>) -> SizeResult {
    values.into_iter().try_fold(0, add)
}
fn bytes(tag: u32, len: usize) -> SizeResult {
    if len == 0 { Ok(0) } else { message(tag, len) }
}
fn envelope(value: OperationEnvelope) -> SizeResult {
    envelope_wait(value.max_wait())
}
fn envelope_wait(wait: MaxWait) -> SizeResult {
    // Every original operation identity is one UUID-v7 byte field. Pricing
    // this fixed representation does not mint or substitute an identity.
    add(
        message(1, message(1, 16)?)?,
        uint(2, wait.get().as_millis() as u64),
    )
}
fn operation(value: OperationEnvelope, tag: u32, body: usize) -> SizeResult {
    add(message(1, envelope(value)?)?, message(tag, body)?)
}
pub fn batch_item(operation_bytes: usize) -> SizeResult {
    message(1, operation_bytes)
}

/// Encoded bytes contributed by the response limit to either Apply request.
pub fn apply_response_limit_size(limit: NonZeroU64) -> usize {
    uint(2, limit.get())
}

fn reply_item(result_tag: u32, result_bytes: usize) -> SizeResult {
    // A receipt always has the original UUID v7 and one result. Both
    // the header and ordered receipts have one-byte outer tags.
    batch_item(add(
        message(1, message(1, 16)?)?,
        message(result_tag, result_bytes)?,
    )?)
}

pub fn minimum_reply_capacity_refusal() -> SizeResult {
    reply_item(
        2,
        uint(
            1,
            novarocks::TaskOperationOutcome::ReplyCapacityExceeded as u64,
        ),
    )
}

/// An explicitly present scalar takes its field bytes even at zero.
fn present(tag: u32, value: u64) -> usize {
    prost::encoding::uint64::encoded_len(tag, &value)
}

fn max_u64(tag: u32) -> usize {
    uint(tag, u64::MAX)
}

fn max_u32(tag: u32) -> usize {
    uint(tag, u32::MAX as u64)
}

fn max_small_enum(tag: u32) -> usize {
    // The closed enum fields priced here have positive, single-varint-byte values.
    uint(tag, 127)
}

fn maximum_query_execution_id() -> SizeResult {
    // Both signed int64 ID halves can take ten varint bytes.
    add(message(1, max_u64(1) + max_u64(2))?, max_u64(2))
}

fn maximum_task_identity() -> SizeResult {
    sum([
        message(1, maximum_query_execution_id()?)?,
        max_u32(2),
        max_u32(3),
        message(4, message(1, 16)?)?,
    ])
}

fn maximum_node_execution() -> SizeResult {
    sum([
        message(1, maximum_query_execution_id()?)?,
        message(2, message(1, 16)?)?,
        message(3, message(1, 16)?)?,
    ])
}

fn failure_fact_bound() -> SizeResult {
    let reason_or_layout = uint(1, u16::MAX as u64) + uint(2, u16::MAX as u64);
    let row = max_u64(1) + max_u64(2);
    let resource = sum((1..=3).map(max_small_enum))? + sum((4..=8).map(max_u64))?;
    let representation =
        max_small_enum(1) + message(2, reason_or_layout)? + sum((3..=5).map(max_u64))?;
    sum([
        max_small_enum(1),
        max_small_enum(2),
        message(3, reason_or_layout)?,
        message(4, row)?,
        message(5, resource)?,
        message(6, representation)?,
    ])
}

fn task_resource_facts_bound() -> usize {
    // Peak reservation and cumulative user memory (fixed64) may coexist.
    max_u64(3) + max_u64(5) + 1 + 8
}

fn task_execution_counters_bound() -> SizeResult {
    sum([
        sum((1..=10).map(max_u64))?,
        uint(11, 1),
        sum((12..=22).map(max_u64))?,
    ])
}

fn task_status_reply_bound() -> SizeResult {
    use novarocks_execution_types::status::SAFE_DETAIL_MAX_BYTES;

    let task_failure = sum([
        message(1, failure_fact_bound()?)?,
        bytes(2, SAFE_DETAIL_MAX_BYTES)?,
        max_small_enum(3),
    ])?;
    let termination = message(3, task_failure)?;
    let output = uint(1, 1) + max_u64(2) + max_u64(3);
    let progress = max_u32(1) + sum((2..=6).map(max_u64))? + uint(7, 1);
    let nodes = message(12, progress)?
        .checked_mul(novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES)
        .ok_or(WireSizeError::Overflow)?;
    let writer = max_u32(3);
    sum([
        message(1, maximum_task_identity()?)?,
        max_u64(2),
        max_small_enum(3),
        message(4, termination)?,
        max_u64(5),
        max_u32(6),
        message(7, output)?,
        message(8, task_resource_facts_bound())?,
        message(9, writer)?,
        uint(10, 1),
        message(11, task_execution_counters_bound()?)?,
        nodes,
        message(13, sum((1..=7).map(max_u64))?)?,
    ])
}

fn exchange_reply_fields(edges: &[ExchangeEdgeId]) -> SizeResult {
    message(4, packed(1, edge_bytes(edges)?)?)
}

fn split_reply_fields() -> SizeResult {
    message(3, max_u32(1) + max_u64(2) + uint(3, 1) + uint(5, 1))
}

fn update_reply(identity: TaskIdentity, fields: usize) -> SizeResult {
    operation_reply_bound(6, add(message(1, task(identity)?)?, fields)?)
}

/// Bound both successful and failed replies before admitting an update.
pub fn update_reply_bound(identity: TaskIdentity, domain: &TaskDomainUpdate) -> SizeResult {
    let fields = match domain {
        TaskDomainUpdate::SplitAssignment(_) => split_reply_fields()?,
        TaskDomainUpdate::TaskDynamicFilter { .. } => filter_reply_fields()?,
        TaskDomainUpdate::OpenExchangeEdges { edges } => exchange_reply_fields(edges)?,
        TaskDomainUpdate::CloseExchangeDestination { destinations } => {
            message(6, withdrawal_fields(destinations, 1)?)?
        }
    };
    update_reply(identity, fields)
}

pub fn cancel_reply_bound() -> SizeResult {
    operation_reply_bound(9, task_status_reply_bound()?)
}
pub fn split_reply_bound(identity: TaskIdentity) -> SizeResult {
    update_reply(identity, split_reply_fields()?)
}

fn create_ack_bound() -> SizeResult {
    add(
        message(1, maximum_task_identity()?)?,
        message(3, task_status_reply_bound()?)?,
    )
}

fn node_execution_ack_bound(domain_receipts: usize) -> SizeResult {
    // A credential receipt has the largest scalar domain payload.
    let domain = message(3, max_u64(1) + max_u64(2))? + max_small_enum(4);
    let domains = domain_receipts
        .checked_mul(message(4, domain)?)
        .ok_or(WireSizeError::Overflow)?;
    sum([
        message(1, maximum_node_execution()?)?,
        max_small_enum(2),
        domains,
        max_small_enum(5),
    ])
}

fn operation_reply_bound(ack_tag: u32, ack_bytes: usize) -> SizeResult {
    use novarocks_execution_types::status::SAFE_DETAIL_MAX_BYTES;

    let verdict = sum([
        max_small_enum(1),
        bytes(2, SAFE_DETAIL_MAX_BYTES)?,
        message(ack_tag, ack_bytes)?,
    ])?;
    // The Worker produces a bounded verdict diagnostic or a domain failure.
    // The canonical encoder leaves safe_field_path absent.
    let failure = add(
        message(1, failure_fact_bound()?)?,
        bytes(2, SAFE_DETAIL_MAX_BYTES)?,
    )?;
    let domain_failure = add(max_small_enum(1), message(2, failure)?)?;
    Ok(reply_item(2, verdict)?.max(reply_item(3, domain_failure)?))
}

/// Bounds one Apply item including its enclosing response tag and length.
/// Only Update uses request-specific counts since Create may replay an old body.
pub fn scalar_operation_reply_bound(operation: &DecodedOperation) -> SizeResult {
    let (tag, body) = match operation {
        DecodedOperation::CreateTask(_) => (5, create_ack_bound()?),
        DecodedOperation::UpdateTask(update) => {
            return update_reply_bound(update.identity(), update.domain());
        }
        DecodedOperation::UpdateNodeExecution(_) => (7, node_execution_ack_bound(1)?),
        DecodedOperation::AbortNodeExecution(_) | DecodedOperation::ReleaseNodeExecution(_) => {
            (7, node_execution_ack_bound(0)?)
        }
        DecodedOperation::CancelTask(_) => return cancel_reply_bound(),
    };
    operation_reply_bound(tag, body)
}

/// The header receipt and an item receipt both have a one-byte tag.
pub fn creation_header_reply_bound() -> SizeResult {
    operation_reply_bound(7, node_execution_ack_bound(3)?)
}
pub fn create_reply_bound() -> SizeResult {
    operation_reply_bound(5, create_ack_bound()?)
}
/// Prices the four retained runtime filter sections from the original install.
pub fn terminal_runtime_filter_reply_bound(
    channels: usize,
    producer_streams: usize,
    routes: usize,
    consumers: usize,
    unavailable_stage_bytes: usize,
    unavailable_code_bytes: usize,
) -> SizeResult {
    use crate::lifecycle::terminal::{
        QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1, QUERY_TERMINAL_PROFILE_SECTION_MAX_ENTRIES,
    };
    let id = message(3, max_u64(1) + max_u64(2))?;
    let channel = max_u32(1)
        + max_u32(2)
        + max_small_enum(3)
        + max_small_enum(4)
        + sum((5..=9).map(max_u64))?;
    let producer = max_u32(1) + max_u32(2) + id + max_u32(4) + sum((5..=10).map(max_u64))?;
    let route = max_u32(1) + max_u32(2) + sum((3..=11).map(max_u64))?;
    let consumer = max_u32(1)
        + max_u32(2)
        + max_u32(3)
        + message(4, max_u64(1) + max_u64(2))?
        + max_small_enum(7)
        + sum([5, 6, 8, 9, 10].into_iter().map(max_u64))?;
    let mut profile = uint(1, QUERY_TERMINAL_PROFILE_CONTRIBUTION_VERSION_V1 as u64);
    for (tag, count, bytes) in [
        (2, channels, channel),
        (3, producer_streams, producer),
        (4, routes, route),
        (5, consumers, consumer),
    ] {
        // The terminal author reports unavailable when any section exceeds
        // the wire section limit. No successful profile can exceed this.
        let contribution = count
            .min(QUERY_TERMINAL_PROFILE_SECTION_MAX_ENTRIES)
            .checked_mul(message(tag, bytes)?)
            .ok_or(WireSizeError::Overflow)?;
        profile = add(profile, contribution)?;
    }
    let unavailable = add(
        bytes(1, unavailable_stage_bytes)?,
        bytes(2, unavailable_code_bytes)?,
    )?;
    Ok(message(1, profile)?.max(message(2, unavailable)?))
}

pub fn credential(value: &CredentialUpdate) -> SizeResult {
    let original =
        stored_credential(value.material().as_ref()).ok_or(WireSizeError::NotCodecProduced)?;
    let mut out = uint(1, value.credential_domain_id().get()) + uint(2, value.epoch().get());
    for descriptor in original.descriptors() {
        out = add(out, message(3, descriptor.encoded_len())?)?;
    }
    Ok(out)
}
pub fn node_execution_domain(value: &NodeExecutionDomainUpdate) -> SizeResult {
    match value {
        NodeExecutionDomainUpdate::CatalogBinding { version, payload } => {
            let assignment =
                stored_message::<catalog::NodeExecutionCatalogAssignment>(payload.as_ref())
                    .ok_or(WireSizeError::NotCodecProduced)?;
            message(
                1,
                add(
                    uint(1, version.get()),
                    message(3, assignment.encoded_len())?,
                )?,
            )
        }
        NodeExecutionDomainUpdate::SharedDynamicFilter { version, payload } => {
            let original = stored_message::<novarocks::RuntimeFilterContribution>(payload.as_ref())
                .ok_or(WireSizeError::NotCodecProduced)?;
            message(
                2,
                add(uint(1, version.get()), message(2, original.encoded_len())?)?,
            )
        }
        NodeExecutionDomainUpdate::Credential(value) => message(3, credential(value)?),
    }
}
pub fn close_exchange_destination(edge: ExchangeEdgeId, destination: TaskIdentity) -> SizeResult {
    add(uint(2, edge.get() as u64), message(3, task(destination)?)?)
}
fn withdrawal_fields(destinations: &[(ExchangeEdgeId, TaskIdentity)], tag: u32) -> SizeResult {
    destinations.iter().try_fold(0, |len, &(edge, dest)| {
        add(len, message(tag, close_exchange_destination(edge, dest)?)?)
    })
}
fn edge_bytes(edges: &[ExchangeEdgeId]) -> SizeResult {
    sum(edges
        .iter()
        .map(|edge| prost::encoding::encoded_len_varint(edge.get() as u64)))
}
pub fn open_exchange_edges(edges: &[ExchangeEdgeId]) -> SizeResult {
    message(4, packed(2, edge_bytes(edges)?)?)
}
pub fn split_assignment(value: &novarocks_execution_types::SplitAssignmentIntent) -> SizeResult {
    let original = stored_message::<novarocks_proto::connector_read::SplitAssignment>(
        value.payload().as_ref(),
    )
    .ok_or(WireSizeError::NotCodecProduced)?;
    split_domain(original.encoded_len())
}

fn split_domain(assignment: usize) -> SizeResult {
    message(3, assignment)
}

/// Cumulative length of one assignment, before the optional terminal flag.
/// Adding a split recomputes only the enclosing protobuf length prefixes.
#[derive(Clone, Copy)]
pub(crate) struct SplitPrefix {
    identity: TaskIdentity,
    node: novarocks_execution_types::PlanNodeId,
    assignment: usize,
}

impl SplitPrefix {
    pub(crate) fn new(identity: TaskIdentity, node: novarocks_execution_types::PlanNodeId) -> Self {
        Self {
            identity,
            node,
            assignment: uint(1, node.get() as u64),
        }
    }

    /// Adds one scheduled split whose connector message has `split` bytes.
    pub(crate) fn append(self, sequence: u64, split: usize) -> Result<Self, WireSizeError> {
        let scheduled = sum([
            uint(1, sequence),
            uint(2, self.node.get() as u64),
            message(3, split)?,
        ])?;
        Ok(Self {
            assignment: add(self.assignment, message(2, scheduled)?)?,
            ..self
        })
    }

    pub(crate) fn price(self, terminal: bool, wait: MaxWait) -> SizeResult {
        let len = self.assignment_len(terminal)?;
        let body = update_fields(self.identity, split_domain(len)?)?;
        pending_update_item(body, false, wait)
    }

    pub(crate) fn assignment_len(self, terminal: bool) -> SizeResult {
        add(self.assignment, uint(3, u64::from(terminal)))
    }
}
/// The field bytes include their oneof or repeated field tag.
pub fn update_parts(
    value: OperationEnvelope,
    identity: TaskIdentity,
    fields: usize,
    control: bool,
) -> SizeResult {
    operation(
        value,
        if control { 8 } else { 3 },
        update_fields(identity, fields)?,
    )
}
fn update_fields(identity: TaskIdentity, fields: usize) -> SizeResult {
    add(message(1, task(identity)?)?, fields)
}

pub fn task_domain(value: &TaskDomainUpdate) -> SizeResult {
    match value {
        TaskDomainUpdate::SplitAssignment(value) => split_assignment(value),
        TaskDomainUpdate::TaskDynamicFilter { version, payload } => {
            let original =
                stored_message::<novarocks_proto::filter::RuntimeFilterEnvelope>(payload.as_ref())
                    .ok_or(WireSizeError::NotCodecProduced)?;
            filter_fields(*version, original.encoded_len())
        }
        TaskDomainUpdate::OpenExchangeEdges { edges } => open_exchange_edges(edges),
        TaskDomainUpdate::CloseExchangeDestination { destinations } => {
            withdrawal_fields(destinations, 2)
        }
    }
}
pub fn create(value: OperationEnvelope, fragment_len: usize, deployment_len: usize) -> SizeResult {
    operation(
        value,
        2,
        add(bytes(6, fragment_len)?, bytes(7, deployment_len)?)?,
    )
}
/// Exact one-item Create request size before assigning its operation identity.
/// Quote the exact wait and fixed UUID-v7 representation before assigning the ID.
pub fn pending_create(wait: MaxWait, fragment_len: usize, deployment_len: usize) -> SizeResult {
    let body = add(bytes(6, fragment_len)?, bytes(7, deployment_len)?)?;
    batch_item(add(message(1, envelope_wait(wait)?)?, message(2, body)?)?)
}
pub fn update(value: &UpdateTask, control: bool) -> SizeResult {
    if control
        != matches!(
            value.domain(),
            TaskDomainUpdate::CloseExchangeDestination { .. }
        )
    {
        return Err(WireSizeError::NotCodecProduced);
    }
    update_parts(
        value.envelope(),
        value.identity(),
        task_domain(value.domain())?,
        control,
    )
}
/// Exact one-item request size before the pending domain enters its queue.
/// Quote an update with its actual wait before assigning the ID.
pub fn pending_update(
    wait: MaxWait,
    identity: TaskIdentity,
    domain: &TaskDomainUpdate,
) -> SizeResult {
    let control = matches!(domain, TaskDomainUpdate::CloseExchangeDestination { .. });
    let body = update_fields(identity, task_domain(domain)?)?;
    pending_update_item(body, control, wait)
}

/// Price the complete operation and every possible answer without building
/// either generated message or opening a split payload.
pub fn task_update_sizes(
    wait: MaxWait,
    identity: TaskIdentity,
    domain: UpdateFields<'_>,
) -> Result<(usize, usize), WireSizeError> {
    let (request, reply, control) = match domain {
        UpdateFields::Split(bytes) => (split_domain(bytes)?, split_reply_fields()?, false),
        UpdateFields::Open(edges) => (
            open_exchange_edges(edges)?,
            exchange_reply_fields(edges)?,
            false,
        ),
        UpdateFields::Withdraw(destinations) => (
            withdrawal_fields(destinations, 2)?,
            message(6, withdrawal_fields(destinations, 1)?)?,
            true,
        ),
        UpdateFields::Filter(version, len) => {
            (filter_fields(version, len)?, filter_reply_fields()?, false)
        }
    };
    Ok((
        pending_update_item(update_fields(identity, request)?, control, wait)?,
        update_reply(identity, reply)?,
    ))
}
pub enum UpdateFields<'a> {
    Split(usize),
    Open(&'a [ExchangeEdgeId]),
    Withdraw(&'a [(ExchangeEdgeId, TaskIdentity)]),
    Filter(novarocks_execution_types::DomainVersion, usize),
}
fn filter_fields(version: novarocks_execution_types::DomainVersion, bytes: usize) -> SizeResult {
    message(5, add(uint(1, version.get()), message(2, bytes)?)?)
}
fn filter_reply_fields() -> SizeResult {
    message(5, max_u64(1) + max_small_enum(2))
}
fn pending_update_item(body: usize, control: bool, wait: MaxWait) -> SizeResult {
    let operation = add(
        message(1, envelope_wait(wait)?)?,
        message(if control { 8 } else { 3 }, body)?,
    )?;
    batch_item(operation)
}
pub fn cancel(value: CancelTask, control: bool) -> SizeResult {
    operation(
        value.envelope(),
        if control { 3 } else { 5 },
        add(
            message(1, task(value.identity())?)?,
            uint(2, encode_cancel_reason(value.reason()) as u64),
        )?,
    )
}
pub fn abort(value: AbortNodeExecution, control: bool) -> SizeResult {
    operation(
        value.envelope(),
        if control { 4 } else { 6 },
        add(
            message(1, node_execution(value.node_execution())?)?,
            uint(2, encode_abort_cause(value.cause()) as u64)
                + present(3, value.protocol_retention().as_millis()),
        )?,
    )
}
pub fn release(value: ReleaseNodeExecution, control: bool) -> SizeResult {
    operation(
        value.envelope(),
        if control { 5 } else { 7 },
        add(
            message(1, node_execution(value.node_execution())?)?,
            present(2, value.protocol_retention().as_millis()),
        )?,
    )
}
pub fn advance(value: &AdvanceNodeExecutionDomain) -> SizeResult {
    operation(
        value.envelope(),
        4,
        message(
            2,
            add(
                message(1, node_execution(value.node_execution())?)?,
                message(2, node_execution_domain(value.domain())?)?,
            )?,
        )?,
    )
}
/// The complete oneof field in the creation header, including its tag and length.
pub fn operation_identity(identity: &OperationIdentity) -> SizeResult {
    match identity {
        OperationIdentity::Background => message(12, 0),
        OperationIdentity::Statement(subject) => {
            let mut len = bytes(1, subject.user().len())?;
            for group in subject.groups() {
                len = add(len, message(2, group.len())?)?;
            }
            message(11, len)
        }
    }
}

pub fn creation_header(value: &NodeExecutionCreationHeader) -> SizeResult {
    pending_creation_header(
        value.envelope().max_wait(),
        PendingCreationHeader {
            node_execution: value.node_execution(),
            identity: value.identity(),
            catalog_binding: value.catalog_binding().as_ref(),
            initial_runtime_filter: value.initial_runtime_filter().as_ref(),
            query_options: value.query_options().as_ref(),
            initial_credential: value.initial_credential(),
            has_query_deadline: value.query_deadline().is_some(),
            timing: value.timing(),
        },
    )
}

/// Borrow the actual installation material before the Core allocates an
/// operation identity. UUID-v7 length is part of the envelope contract.
pub struct PendingCreationHeader<'a> {
    pub node_execution: novarocks_execution_types::NodeExecutionRef,
    pub identity: &'a OperationIdentity,
    pub catalog_binding: &'a dyn novarocks_execution_types::CodecOwnedContent,
    pub initial_runtime_filter: &'a dyn novarocks_execution_types::CodecOwnedContent,
    pub query_options: &'a dyn novarocks_execution_types::CodecOwnedContent,
    pub initial_credential: &'a CredentialUpdate,
    pub has_query_deadline: bool,
    pub timing: NodeExecutionTiming,
}
pub fn pending_creation_header(wait: MaxWait, value: PendingCreationHeader<'_>) -> SizeResult {
    let catalog = stored_message::<catalog::NodeExecutionCatalogAssignment>(value.catalog_binding)
        .ok_or(WireSizeError::NotCodecProduced)?;
    let filter =
        stored_message::<novarocks::RuntimeFilterContribution>(value.initial_runtime_filter)
            .ok_or(WireSizeError::NotCodecProduced)?;
    let options = stored_message::<novarocks::QueryOptions>(value.query_options)
        .ok_or(WireSizeError::NotCodecProduced)?;
    let body = sum([
        operation_identity(value.identity)?,
        message(1, node_execution(value.node_execution)?)?,
        message(9, catalog.encoded_len())?,
        message(3, filter.encoded_len())?,
        message(4, credential(value.initial_credential)?)?,
        stored_credential(value.initial_credential.material().as_ref())
            .ok_or(WireSizeError::NotCodecProduced)?
            .query_wire_len(),
        message(13, envelope_wait(wait)?)?,
        message(6, options.encoded_len())?,
        // Presence is fixed before quoting. fixed64 keeps the same space
        // when a later send projects a smaller remaining budget.
        if value.has_query_deadline { 9 } else { 0 },
        present(15, update_interval_nanos(value.timing)),
        present(16, value.timing.protocol_retention.as_millis()),
    ])?;
    message(3, body)
}

#[cfg(test)]
mod tests;
