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
    CreationSizeOverflow, message as raw_message, packed, participation, task, uint,
};
use crate::domain::{MAX_OPEN_EDGES, stored_credential, stored_message};
use novarocks_execution_types::task_execution::operation::{
    CredentialUpdate, ParticipationDomainUpdate, TaskDomainUpdate,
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
    // A receipt always has the original UUID v7 and one result. Its enclosing
    // response has only the repeated receipts field, so this is additive.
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

fn maximum_participation() -> SizeResult {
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

fn task_status_reply_bound() -> SizeResult {
    use novarocks_execution_types::status::SAFE_DETAIL_MAX_BYTES;

    let task_failure = sum([
        message(1, failure_fact_bound()?)?,
        bytes(2, SAFE_DETAIL_MAX_BYTES)?,
        max_small_enum(3),
    ])?;
    let termination = message(3, task_failure)?;
    let output = uint(1, 1) + max_u64(2) + max_u64(3);
    // Peak reservation and cumulative user memory (fixed64) may coexist.
    let resources = max_u32(2) + max_u64(3) + max_u64(4) + max_u64(5) + 1 + 8;
    let progress = max_u32(1) + sum((2..=6).map(max_u64))? + uint(7, 1);
    let nodes = message(12, progress)?
        .checked_mul(novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES)
        .ok_or(WireSizeError::Overflow)?;
    let writer = max_u64(1) + max_u64(2) + max_u32(3);
    let counters = sum((1..=8).map(max_u64))?;
    sum([
        message(1, maximum_task_identity()?)?,
        max_u64(2),
        max_small_enum(3),
        message(4, termination)?,
        max_u64(5),
        max_u32(6),
        message(7, output)?,
        message(8, resources)?,
        message(9, writer)?,
        uint(10, 1),
        message(11, counters)?,
        nodes,
    ])
}

fn update_domain_reply_item_bound(domain: &DecodedTaskDomain) -> SizeResult {
    let body = match domain {
        DecodedTaskDomain::SplitAssignment { .. } => {
            // Each assignment names one plan node. The Worker projects only
            // that node, including its current watermark and optional depth.
            let node = max_u64(1) + max_u64(2) + uint(3, 1) + max_u64(4);
            message(1, message(1, node)?)?
        }
        DecodedTaskDomain::DynamicFilter { .. } => message(2, max_u64(1))?,
        DecodedTaskDomain::OpenExchangeEdges { edges, .. } => open_domain_reply_bound(edges.len())?,
        DecodedTaskDomain::CloseExchangeDestination { .. } => message(5, max_u64(1))?,
    };
    message(2, add(body, max_small_enum(4))?)
}

fn open_domain_reply_bound(edges: usize) -> SizeResult {
    let bytes_per_edge = prost::encoding::encoded_len_varint(u32::MAX as u64);
    let packed_bytes = edges
        .checked_mul(bytes_per_edge)
        .ok_or(WireSizeError::Overflow)?;
    message(3, add(packed(1, packed_bytes)?, max_u32(2))?)
}

fn create_ack_bound() -> SizeResult {
    // Create replay returns the original accepted domains even if a different
    // body is supplied. The largest Worker-produced domain reports up to
    // MAX_OPEN_EDGES packed edge IDs; split assignments each report one node.
    let largest_domain = message(
        2,
        add(open_domain_reply_bound(MAX_OPEN_EDGES)?, max_small_enum(4))?,
    )?;
    let domains = MAX_DOMAIN_UPDATES
        .checked_mul(largest_domain)
        .ok_or(WireSizeError::Overflow)?;
    sum([
        message(1, maximum_task_identity()?)?,
        domains,
        message(3, task_status_reply_bound()?)?,
    ])
}

fn participation_ack_bound(domain_receipts: usize) -> SizeResult {
    let max_validity_ms = LeaseValidFor::MAX_REPRESENTABLE.as_millis() as u64;
    let lease = max_u64(1) + uint(2, max_validity_ms) + uint(3, max_validity_ms);
    // A credential receipt has the largest scalar domain payload.
    let domain = message(3, max_u64(1) + max_u64(2))? + max_small_enum(4);
    let domains = domain_receipts
        .checked_mul(message(4, domain)?)
        .ok_or(WireSizeError::Overflow)?;
    sum([
        message(1, maximum_participation()?)?,
        max_small_enum(2),
        message(3, lease)?,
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
/// Release needs the owner's pre-application profile evidence and returns None.
/// Only Update uses request-specific counts since Create may replay an old body.
pub fn scalar_operation_reply_bound(
    operation: &DecodedOperation,
) -> Result<Option<usize>, WireSizeError> {
    let (tag, body) = match operation {
        DecodedOperation::AcquireParticipationAdmissionTicket(_) => {
            let valid_ms = LeaseValidFor::MAX_REPRESENTABLE.as_millis() as u64;
            (
                10,
                sum([
                    message(1, message(1, 16)?)?,
                    message(2, maximum_participation()?)?,
                    uint(3, valid_ms),
                ])?,
            )
        }
        DecodedOperation::CreateTask(_) => (5, create_ack_bound()?),
        DecodedOperation::UpdateTask(update) => {
            let bytes = update
                .domains()
                .iter()
                .try_fold(message(1, maximum_task_identity()?)?, |bytes, domain| {
                    add(bytes, update_domain_reply_item_bound(domain)?)
                })?;
            (6, bytes)
        }
        DecodedOperation::UpdateParticipation(command) => {
            let domains = match command {
                DecodedUpdateParticipation::Establish(_) => 3,
                DecodedUpdateParticipation::AdvanceDomain { .. } => 1,
                DecodedUpdateParticipation::RenewLease { .. } => 0,
            };
            (7, participation_ack_bound(domains)?)
        }
        DecodedOperation::AbortParticipation(_) => (7, participation_ack_bound(0)?),
        DecodedOperation::CancelTask(_) => (9, task_status_reply_bound()?),
        DecodedOperation::QuiesceParticipation(_) => (
            11,
            sum([
                message(1, maximum_participation()?)?,
                max_small_enum(4),
                max_u64(5),
                max_u64(6),
            ])?,
        ),
        DecodedOperation::ReleaseParticipation(_) => return Ok(None),
    };
    operation_reply_bound(tag, body).map(Some)
}

/// Quotes a revision Quiesce frame, including the largest live revision.
/// Before the first source commit it also reserves the largest possible fence.
pub fn revision_quiesce_fact_size_bound(value: &QuiesceParticipationReceipt) -> Option<usize> {
    if !closing_quiesce_state(value.state()) {
        return None;
    }
    let body = sum([
        message(1, participation(value.participation()).ok()?).ok()?,
        max_small_enum(4),
        uint(5, value.fence_revision().map_or(u64::MAX, NonZeroU64::get)),
        uint(6, value.accepted_count()),
    ])
    .ok()?;
    add(message(5, body).ok()?, max_u64(11)).ok()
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

pub fn release_ack_body_bound(identity: ParticipationRef, telemetry: Option<usize>) -> SizeResult {
    sum([
        message(1, participation(identity)?)?,
        max_small_enum(2),
        max_small_enum(3),
        max_small_enum(4),
        telemetry.map_or(Ok(0), |bytes| message(5, bytes))?,
    ])
}

/// Wraps the Release acknowledgement bound proved by the Participation owner.
pub fn release_operation_reply_bound(ack_bytes: usize) -> SizeResult {
    operation_reply_bound(8, ack_bytes)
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
pub fn participation_domain(value: &ParticipationDomainUpdate) -> SizeResult {
    match value {
        ParticipationDomainUpdate::CatalogBinding { version, payload } => {
            let assignment =
                stored_message::<catalog::ParticipationCatalogAssignment>(payload.as_ref())
                    .ok_or(WireSizeError::NotCodecProduced)?;
            message(
                1,
                add(
                    uint(1, version.get()),
                    message(3, assignment.encoded_len())?,
                )?,
            )
        }
        ParticipationDomainUpdate::SharedDynamicFilter { version, payload } => {
            let original = stored_message::<novarocks::RuntimeFilterContribution>(payload.as_ref())
                .ok_or(WireSizeError::NotCodecProduced)?;
            message(
                2,
                add(uint(1, version.get()), message(2, original.encoded_len())?)?,
            )
        }
        ParticipationDomainUpdate::Credential(value) => message(3, credential(value)?),
    }
}
fn close_destination(value: &TaskDomainUpdate) -> SizeResult {
    let TaskDomainUpdate::CloseExchangeDestination {
        version,
        edge,
        destination,
    } = value
    else {
        return Err(WireSizeError::NotCodecProduced);
    };
    close_exchange_destination(*version, *edge, *destination)
}
pub fn close_exchange_destination(
    version: novarocks_execution_types::DomainVersion,
    edge: novarocks_execution_types::ExchangeEdgeId,
    destination: TaskIdentity,
) -> SizeResult {
    add(
        uint(1, version.get()) + uint(2, edge.get() as u64),
        message(3, task(destination)?)?,
    )
}
pub fn close_domain(body_bytes: usize) -> SizeResult {
    message(4, body_bytes)
}
pub fn open_exchange_edges(
    version: novarocks_execution_types::EdgeOpenVersion,
    edges: &[novarocks_execution_types::ExchangeEdgeId],
) -> SizeResult {
    let values = sum(edges
        .iter()
        .map(|edge| prost::encoding::encoded_len_varint(edge.get() as u64)))?;
    message(3, add(uint(1, version.get() as u64), packed(2, values)?)?)
}
pub fn split_assignment(value: &novarocks_execution_types::SplitAssignmentIntent) -> SizeResult {
    let original = stored_message::<novarocks_proto::connector_read::SplitAssignment>(
        value.payload().as_ref(),
    )
    .ok_or(WireSizeError::NotCodecProduced)?;
    split_domain(original.encoded_len())
}

fn split_domain(assignment: usize) -> SizeResult {
    message(1, message(1, assignment)?)
}

/// Cumulative length of one assignment, before the optional terminal flag.
/// Adding a split recomputes only the enclosing protobuf length prefixes.
#[derive(Clone, Copy)]
pub(crate) struct SplitPrefix {
    identity: TaskIdentity,
    assignment: usize,
}

impl SplitPrefix {
    pub(crate) fn new(identity: TaskIdentity, node: novarocks_execution_types::PlanNodeId) -> Self {
        Self {
            identity,
            assignment: uint(1, node.get() as u64),
        }
    }

    pub(crate) fn append(self, scheduled: usize) -> Result<Self, WireSizeError> {
        Ok(Self {
            assignment: add(self.assignment, message(2, scheduled)?)?,
            ..self
        })
    }

    pub(crate) fn price(self, terminal: bool) -> SizeResult {
        let len = self.assignment_len(terminal)?;
        let body = update_fields(self.identity, [split_domain(len)])?;
        pending_update_item(body, false)
    }

    pub(crate) fn assignment_len(self, terminal: bool) -> SizeResult {
        add(self.assignment, uint(3, u64::from(terminal)))
    }
}
/// Borrowed domains already quoted by this codec author. The result excludes
/// the outer batch item, just like `update`.
pub fn update_parts(
    value: OperationEnvelope,
    identity: TaskIdentity,
    domains: impl IntoIterator<Item = SizeResult>,
    control: bool,
) -> SizeResult {
    operation(
        value,
        if control { 7 } else { 3 },
        update_fields(identity, domains)?,
    )
}

fn update_fields(
    identity: TaskIdentity,
    domains: impl IntoIterator<Item = SizeResult>,
) -> SizeResult {
    let mut body = message(1, task(identity)?)?;
    for domain in domains {
        body = add(body, message(2, domain?)?)?;
    }
    Ok(body)
}

pub fn task_domain(value: &TaskDomainUpdate) -> SizeResult {
    match value {
        TaskDomainUpdate::SplitAssignment(value) => split_assignment(value),
        TaskDomainUpdate::TaskDynamicFilter { version, payload } => {
            let original =
                stored_message::<novarocks_proto::filter::RuntimeFilterEnvelope>(payload.as_ref())
                    .ok_or(WireSizeError::NotCodecProduced)?;
            message(
                2,
                add(uint(1, version.get()), message(2, original.encoded_len())?)?,
            )
        }
        TaskDomainUpdate::OpenExchangeEdges { version, edges } => {
            open_exchange_edges(*version, edges)
        }
        TaskDomainUpdate::CloseExchangeDestination { .. } => {
            close_domain(close_destination(value)?)
        }
    }
}
pub fn create(value: OperationEnvelope, fragment_len: usize, metadata_len: usize) -> SizeResult {
    operation(
        value,
        2,
        add(bytes(4, fragment_len)?, bytes(5, metadata_len)?)?,
    )
}
/// Exact one-item Create request size before assigning its operation identity.
/// Creation uses the same default wait and fixed UUID-v7 representation.
pub fn pending_create(fragment_len: usize, metadata_len: usize) -> SizeResult {
    let body = add(bytes(4, fragment_len)?, bytes(5, metadata_len)?)?;
    batch_item(add(
        message(
            1,
            envelope_wait(MaxWait::default_for(OperationKind::CreateTask))?,
        )?,
        message(2, body)?,
    )?)
}
fn update_body(identity: TaskIdentity, domains: &[TaskDomainUpdate], control: bool) -> SizeResult {
    let mut body = message(1, task(identity)?)?;
    for value in domains {
        let domain = if control {
            close_destination(value)?
        } else {
            task_domain(value)?
        };
        body = add(body, message(2, domain)?)?;
    }
    Ok(body)
}
pub fn update(value: &UpdateTask, control: bool) -> SizeResult {
    operation(
        value.envelope(),
        if control { 7 } else { 3 },
        update_body(value.identity(), value.domains(), control)?,
    )
}
/// Exact one-item request size before the pending domain enters its queue.
/// UpdateTask::try_new uses this same default wait and UUID representation;
/// no request identity or allocation is created for a preview.
pub fn pending_update(identity: TaskIdentity, domain: &TaskDomainUpdate) -> SizeResult {
    let control = matches!(domain, TaskDomainUpdate::CloseExchangeDestination { .. });
    let body = update_body(identity, std::slice::from_ref(domain), control)?;
    pending_update_item(body, control)
}

fn pending_update_item(body: usize, control: bool) -> SizeResult {
    let operation = add(
        message(
            1,
            envelope_wait(MaxWait::default_for(OperationKind::UpdateTask))?,
        )?,
        message(if control { 7 } else { 3 }, body)?,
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
pub fn abort(value: AbortParticipation, control: bool) -> SizeResult {
    operation(
        value.envelope(),
        if control { 4 } else { 6 },
        add(
            message(1, participation(value.participation())?)?,
            uint(2, encode_abort_cause(value.cause()) as u64),
        )?,
    )
}
pub fn release(value: ReleaseParticipation, control: bool) -> SizeResult {
    operation(
        value.envelope(),
        if control { 5 } else { 7 },
        message(1, participation(value.participation())?)?,
    )
}
pub fn quiesce(value: QuiesceParticipation, control: bool) -> SizeResult {
    operation(
        value.envelope(),
        if control { 6 } else { 9 },
        message(1, participation(value.participation())?)?,
    )
}
pub fn acquire(value: AcquireParticipationAdmissionTicket) -> SizeResult {
    operation(
        value.envelope(),
        8,
        sum([
            message(1, participation(value.participation())?)?,
            uint(2, value.valid_for().get().as_millis() as u64),
            message(4, message(1, 16)?)?,
        ])?,
    )
}
pub fn renew(value: &RenewParticipationLease, control: bool) -> SizeResult {
    let lease =
        uint(1, value.sequence().get()) + uint(2, value.valid_for().get().as_millis() as u64);
    let body = add(
        message(1, participation(value.participation())?)?,
        message(2, lease)?,
    )?;
    if control {
        operation(value.envelope(), 2, body)
    } else {
        operation(value.envelope(), 4, message(3, body)?)
    }
}
pub fn advance(value: &AdvanceParticipationDomain) -> SizeResult {
    operation(
        value.envelope(),
        4,
        message(
            2,
            add(
                message(1, participation(value.participation())?)?,
                message(2, participation_domain(value.domain())?)?,
            )?,
        )?,
    )
}
/// The complete oneof field in Establish, including its tag and length.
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

pub fn establish(value: &EstablishParticipation) -> SizeResult {
    let catalog =
        stored_message::<catalog::ParticipationCatalogAssignment>(value.catalog_binding().as_ref())
            .ok_or(WireSizeError::NotCodecProduced)?;
    let filter = stored_message::<novarocks::RuntimeFilterContribution>(
        value.initial_runtime_filter().as_ref(),
    )
    .ok_or(WireSizeError::NotCodecProduced)?;
    let options = stored_message::<novarocks::QueryOptions>(value.query_options().as_ref())
        .ok_or(WireSizeError::NotCodecProduced)?;
    let lease = uint(1, value.initial_lease_sequence().get())
        + uint(2, value.initial_lease_valid_for().get().as_millis() as u64);
    let body = sum([
        operation_identity(value.identity())?,
        message(1, participation(value.participation())?)?,
        message(9, catalog.encoded_len())?,
        message(3, filter.encoded_len())?,
        message(4, credential(value.initial_credential())?)?,
        message(5, lease)?,
        message(6, options.encoded_len())?,
        message(8, message(1, 16)?)?,
        // Presence is fixed before quoting. fixed64 keeps the same space
        // when a later send projects a smaller remaining budget.
        if value.query_deadline().is_some() {
            9
        } else {
            0
        },
    ])?;
    operation(value.envelope(), 4, message(1, body)?)
}

#[cfg(test)]
mod tests;
