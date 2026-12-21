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

//! Pure projection of ordered Exchange units and their cumulative control facts.
//!
//! These checks establish wire structure and exact identities. They do not grant
//! receiver capacity, authorize a caller, infer consumption or classify a failure.

use std::collections::BTreeSet;
use std::num::{NonZeroU64, NonZeroUsize};

use crate::{FieldPath, ProtocolError};
use bytes::Bytes;
use novarocks_cluster_types::UniqueId;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::exchange_flow::ExchangeStreamIdentity;
use novarocks_execution_types::failure::FailureFact;
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeAdmissionVerdict, ExchangeBacklog, ExchangeBatchRange, ExchangeEnd,
    ExchangeStreamFacts, ExchangeUnitCloseDisposition, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_proto::novarocks as wire;
use prost::Message;

use crate::exchange_flow_codec::{decode_stream, encode_stream};
use crate::lifecycle::identity::{decode_worker_process_id, encode_worker_process_id};
use crate::status::{decode_failure_fact, encode_failure_fact};
use crate::{duplicate, inconsistent, invalid, invalid_enum, missing};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeProcessPair {
    pub sender: WorkerProcessId,
    pub receiver: WorkerProcessId,
}

impl ExchangeProcessPair {
    pub const fn for_stream(stream: ExchangeStreamIdentity) -> Self {
        Self {
            sender: stream.source().task().worker_process_id(),
            receiver: stream.destination().worker_process_id(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedExchangeUnitFrame {
    pub stream: ExchangeStreamIdentity,
    pub sender_count: u32,
    pub sender_id: i32,
    pub backend_number: i32,
    pub units: Vec<DecodedExchangeUnit>,
    pub terminal_end: Option<ExchangeEnd>,
    pub backlog: Option<ExchangeBacklog>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedExchangeUnit {
    pub range: ExchangeUnitRange,
    pub payload: Bytes,
}

impl DecodedExchangeUnitFrame {
    pub fn request_range(&self) -> ExchangeBatchRange {
        ExchangeBatchRange {
            first: self
                .units
                .first()
                .expect("decoded nonempty batch")
                .range
                .sequence,
            last: self
                .units
                .last()
                .expect("decoded nonempty batch")
                .range
                .sequence,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedExchangeStreamState {
    pub stream: ExchangeStreamIdentity,
    pub facts: ExchangeStreamFacts,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodedExchangeDeliveryOutcome {
    Observed {
        verdict: ExchangeAdmissionVerdict,
        facts: ExchangeStreamFacts,
    },
    Refused(FailureFact),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeDemandOperation {
    Backlog(ExchangeBacklog),
    TerminalEnd(ExchangeEnd),
    StopSender,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedExchangeDemandEntry {
    pub stream: ExchangeStreamIdentity,
    pub operation: ExchangeDemandOperation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedExchangeDemandBatch {
    pub pair: ExchangeProcessPair,
    pub entries: Vec<DecodedExchangeDemandEntry>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedExchangeDemandResult {
    pub stream: ExchangeStreamIdentity,
    pub outcome: Result<ExchangeStreamFacts, FailureFact>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedExchangeGrantSubscription {
    pub pair: ExchangeProcessPair,
    pub generation: NonZeroU64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedExchangeGrantBatch {
    pub generation: NonZeroU64,
    pub snapshot: bool,
    pub snapshot_complete: bool,
    pub states: Vec<DecodedExchangeStreamState>,
}

pub fn decode_unit_sequence(
    value: u64,
    path: FieldPath,
) -> Result<ExchangeUnitSequence, ProtocolError> {
    ExchangeUnitSequence::try_new(value).map_err(|error| invalid(path, error.to_string()))
}

fn decode_backlog(
    value: wire::ExchangeBacklog,
    path: FieldPath,
) -> Result<ExchangeBacklog, ProtocolError> {
    let backlog = ExchangeBacklog {
        next_sequence: decode_unit_sequence(value.next_sequence, path.field("next_sequence"))?,
        start_offset: value.start_offset,
        pending_wire_bytes: value.pending_wire_bytes,
        head_wire_bytes: value.head_wire_bytes,
        following_wire_lengths: value.following_wire_lengths,
    };
    drop(
        backlog
            .checked_ranges()
            .map_err(|error| invalid(path, error.to_string()))?,
    );
    Ok(backlog)
}

fn encode_backlog(value: &ExchangeBacklog) -> wire::ExchangeBacklog {
    wire::ExchangeBacklog {
        next_sequence: value.next_sequence.get(),
        start_offset: value.start_offset,
        pending_wire_bytes: value.pending_wire_bytes,
        head_wire_bytes: value.head_wire_bytes,
        following_wire_lengths: value.following_wire_lengths.clone(),
    }
}

fn decode_end(
    value: &wire::ExchangeUnitEnd,
    path: FieldPath,
) -> Result<ExchangeEnd, ProtocolError> {
    let sequence = decode_unit_sequence(value.sequence, path.field("sequence"))?;
    if (sequence == ExchangeUnitSequence::FIRST) != (value.end_offset == 0) {
        return Err(inconsistent(
            path,
            "exchange End sequence and byte offset disagree",
        ));
    }
    Ok(ExchangeEnd {
        sequence,
        end_offset: value.end_offset,
    })
}

fn encode_end(end: ExchangeEnd) -> wire::ExchangeUnitEnd {
    wire::ExchangeUnitEnd {
        sequence: end.sequence.get(),
        end_offset: end.end_offset,
    }
}

fn checked_stream(
    value: Option<&wire::ExchangeStreamIdentity>,
    path: FieldPath,
) -> Result<ExchangeStreamIdentity, ProtocolError> {
    let stream = decode_stream(
        value.ok_or_else(|| missing(path.clone(), "exchange stream identity is required"))?,
        path.clone(),
    )?;
    if stream.source().task_key() == UniqueId::new(0, 0)
        || stream.destination_task_key() == UniqueId::new(0, 0)
    {
        return Err(invalid(
            path,
            "exchange source and destination fragment instance IDs must be nonzero",
        ));
    }
    Ok(stream)
}

fn require_pair(
    stream: ExchangeStreamIdentity,
    pair: ExchangeProcessPair,
    path: FieldPath,
) -> Result<(), ProtocolError> {
    if ExchangeProcessPair::for_stream(stream) != pair {
        return Err(inconsistent(
            path,
            "exchange entry crosses its exact sender/receiver process pair",
        ));
    }
    Ok(())
}

fn require_nonempty_batch(length: usize, path: FieldPath) -> Result<(), ProtocolError> {
    if length == 0 {
        return Err(invalid(path, "exchange control batch cannot be empty"));
    }
    Ok(())
}

pub fn decode_delivery_request(
    value: wire::DeliverExchangeUnitRequest,
    path: FieldPath,
) -> Result<DecodedExchangeUnitFrame, ProtocolError> {
    let stream = checked_stream(value.stream.as_ref(), path.field("stream"))?;
    if stream.destination_task_key() != UniqueId::new(value.task_key_hi, value.task_key_lo)
        || stream.destination_node().get() != value.node_id
        || stream.source().task_key()
            != UniqueId::new(value.source_task_key_hi, value.source_task_key_lo)
        || stream.source().sender_ordinal() != value.sender_ordinal
    {
        return Err(inconsistent(
            path.clone(),
            "exchange unit envelope differs from its exact stream identity",
        ));
    }
    if value.sender_count == 0 || value.sender_ordinal >= value.sender_count {
        return Err(invalid(
            path.field("sender_count"),
            "exchange sender ordinal must be below a nonzero sender count",
        ));
    }
    let units_path = path.field("units");
    if value.units.is_empty() {
        return Err(missing(
            units_path,
            "exchange delivery must contain a data Unit",
        ));
    }
    let mut units = Vec::with_capacity(value.units.len());
    let mut next = None;
    for (index, unit) in value.units.into_iter().enumerate() {
        let unit_path = units_path.index(index);
        let range = ExchangeUnitRange {
            sequence: decode_unit_sequence(unit.sequence, unit_path.field("sequence"))?,
            start_offset: unit.start_offset,
            wire_bytes: unit.wire_bytes,
        };
        if u64::try_from(unit.payload.len()).ok() != Some(range.wire_bytes) {
            return Err(inconsistent(
                unit_path,
                "exchange Unit length differs from its payload",
            ));
        }
        if next.is_some_and(|expected| expected != (range.sequence, range.start_offset))
            || ((range.sequence == ExchangeUnitSequence::FIRST) != (range.start_offset == 0))
        {
            return Err(inconsistent(
                unit_path,
                "exchange delivery Units must be contiguous",
            ));
        }
        let successor = range
            .sequence
            .checked_next()
            .map_err(|error| invalid(unit_path.field("sequence"), error.to_string()))?;
        let end_offset = range
            .end_offset()
            .map_err(|error| invalid(unit_path.field("wire_bytes"), error.to_string()))?;
        next = Some((successor, end_offset));
        units.push(DecodedExchangeUnit {
            range,
            payload: unit.payload,
        });
    }
    let terminal_end = value
        .terminal_end
        .as_ref()
        .map(|end| decode_end(end, path.field("terminal_end")))
        .transpose()?;
    let backlog = value
        .backlog
        .map(|backlog| decode_backlog(backlog, path.field("backlog")))
        .transpose()?;
    if let Some(end) = terminal_end
        && (next != Some((end.sequence, end.end_offset)) || backlog.is_some())
    {
        return Err(inconsistent(
            path.field("terminal_end"),
            "exchange End must terminate the data suffix",
        ));
    }
    if let Some(backlog) = &backlog
        && next != Some((backlog.next_sequence, backlog.start_offset))
    {
        return Err(inconsistent(
            path.field("backlog"),
            "exchange backlog must follow the data suffix",
        ));
    }

    Ok(DecodedExchangeUnitFrame {
        stream,
        sender_count: value.sender_count,
        sender_id: value.sender_id,
        backend_number: value.be_number,
        units,
        terminal_end,
        backlog,
    })
}

fn delivery_envelope(
    stream: ExchangeStreamIdentity,
    sender_count: u32,
    sender_id: i32,
    backend_number: i32,
    terminal_end: Option<ExchangeEnd>,
    backlog: Option<&ExchangeBacklog>,
) -> wire::DeliverExchangeUnitRequest {
    wire::DeliverExchangeUnitRequest {
        task_key_hi: stream.destination_task_key().high(),
        task_key_lo: stream.destination_task_key().low(),
        node_id: stream.destination_node().get(),
        sender_id,
        be_number: backend_number,
        source_task_key_hi: stream.source().task_key().high(),
        source_task_key_lo: stream.source().task_key().low(),
        sender_ordinal: stream.source().sender_ordinal(),
        sender_count,
        stream: Some(encode_stream(stream)),
        units: Vec::new(),
        terminal_end: terminal_end.map(encode_end),
        backlog: backlog.map(encode_backlog),
    }
}

pub fn encode_delivery_request(
    value: DecodedExchangeUnitFrame,
) -> wire::DeliverExchangeUnitRequest {
    let mut envelope = delivery_envelope(
        value.stream,
        value.sender_count,
        value.sender_id,
        value.backend_number,
        value.terminal_end,
        value.backlog.as_ref(),
    );
    envelope.units = value
        .units
        .into_iter()
        .map(|unit| encode_unit(unit.range, unit.payload))
        .collect();
    envelope
}

fn encode_unit(range: ExchangeUnitRange, payload: Bytes) -> wire::ExchangeUnitData {
    wire::ExchangeUnitData {
        sequence: range.sequence.get(),
        start_offset: range.start_offset,
        wire_bytes: range.wire_bytes,
        payload,
    }
}

/// Measure a Deliver without materializing payload-sized buffers.
pub fn delivery_encoded_len(
    stream: ExchangeStreamIdentity,
    sender_count: u32,
    sender_id: i32,
    backend_number: i32,
    ranges: &[ExchangeUnitRange],
    terminal_end: Option<ExchangeEnd>,
    backlog: Option<&ExchangeBacklog>,
) -> Option<usize> {
    let base = delivery_envelope(
        stream,
        sender_count,
        sender_id,
        backend_number,
        terminal_end,
        backlog,
    )
    .encoded_len();
    ranges.iter().try_fold(base, |len, range| {
        len.checked_add(encoded_unit_len(*range)?)
    })
}

fn encoded_unit_len(range: ExchangeUnitRange) -> Option<usize> {
    use prost::encoding::{encoded_len_varint, key_len};
    let payload = usize::try_from(range.wire_bytes).ok()?;
    let fields = encode_unit(range, Bytes::new()).encoded_len();
    let body = if payload == 0 {
        fields
    } else {
        fields
            .checked_add(key_len(4) + encoded_len_varint(range.wire_bytes))?
            .checked_add(payload)?
    };
    key_len(23)
        .checked_add(encoded_len_varint(u64::try_from(body).ok()?))?
        .checked_add(body)
}

/// `WorkerProcessId.value` is exactly 16 bytes. The size bound uses that
/// fixed width; semantic UUID checks do not change the encoding.
const BACKEND_PROCESS_ID_LEN: usize = 16;

fn worst_case_worker_process_id() -> wire::WorkerProcessId {
    wire::WorkerProcessId {
        value: vec![0xff; BACKEND_PROCESS_ID_LEN],
    }
}

fn worst_case_task_identity() -> wire::TaskIdentity {
    wire::TaskIdentity {
        query_execution_id: Some(wire::QueryExecutionId {
            query_id: Some(wire::common::UniqueId { hi: -1, lo: -1 }),
            attempt_id: u64::MAX,
        }),
        stage_id: u32::MAX,
        task_id: u32::MAX,
        worker_process_id: Some(worst_case_worker_process_id()),
    }
}

fn worst_case_stream_identity() -> wire::ExchangeStreamIdentity {
    wire::ExchangeStreamIdentity {
        source_task: Some(worst_case_task_identity()),
        source_task_key_hi: -1,
        source_task_key_lo: -1,
        sender_ordinal: u32::MAX,
        destination_task: Some(worst_case_task_identity()),
        destination_task_key_hi: -1,
        destination_task_key_lo: -1,
        destination_node_id: -1,
    }
}

/// Safe single-Unit payload bound for any installed route. Selection uses
/// the exact size check and can omit optional attachments.
pub fn max_delivery_non_payload_bytes() -> usize {
    let envelope = wire::DeliverExchangeUnitRequest {
        task_key_hi: -1,
        task_key_lo: -1,
        node_id: -1,
        sender_id: -1,
        be_number: -1,
        source_task_key_hi: -1,
        source_task_key_lo: -1,
        sender_ordinal: u32::MAX,
        sender_count: u32::MAX,
        stream: Some(worst_case_stream_identity()),
        ..Default::default()
    };
    let range = ExchangeUnitRange {
        sequence: ExchangeUnitSequence::try_new(u64::MAX).unwrap(),
        start_offset: u64::MAX,
        wire_bytes: u32::MAX.into(),
    };
    envelope.encoded_len() + encoded_unit_len(range).expect("transport limit fits usize")
        - u32::MAX as usize
}

pub fn grantable_delivery_payload_bytes(request_max_bytes: usize) -> Option<NonZeroUsize> {
    NonZeroUsize::new(request_max_bytes.checked_sub(max_delivery_non_payload_bytes())?)
}

pub fn decode_receiver_close(
    value: &wire::ExchangeUnitReceiverClosed,
    path: FieldPath,
) -> Result<ExchangeUnitCloseDisposition, ProtocolError> {
    match value.disposition.as_ref().ok_or_else(|| {
        missing(
            path.field("disposition"),
            "exchange receiver close requires a disposition",
        )
    })? {
        wire::exchange_unit_receiver_closed::Disposition::Consumed(consumed) => {
            Ok(ExchangeUnitCloseDisposition::Consumed {
                final_sequence: decode_unit_sequence(
                    consumed.final_sequence,
                    path.field("consumed").field("final_sequence"),
                )?,
            })
        }
        wire::exchange_unit_receiver_closed::Disposition::Withdrawn(_) => {
            Ok(ExchangeUnitCloseDisposition::Withdrawn)
        }
    }
}

pub fn encode_receiver_close(
    value: ExchangeUnitCloseDisposition,
) -> wire::ExchangeUnitReceiverClosed {
    wire::ExchangeUnitReceiverClosed {
        disposition: Some(match value {
            ExchangeUnitCloseDisposition::Consumed { final_sequence } => {
                wire::exchange_unit_receiver_closed::Disposition::Consumed(
                    wire::ExchangeUnitConsumed {
                        final_sequence: final_sequence.get(),
                    },
                )
            }
            ExchangeUnitCloseDisposition::Withdrawn => {
                wire::exchange_unit_receiver_closed::Disposition::Withdrawn(
                    wire::ExchangeWithdrawn {},
                )
            }
        }),
    }
}

pub fn decode_stream_state(
    value: &wire::ExchangeStreamState,
    path: FieldPath,
) -> Result<DecodedExchangeStreamState, ProtocolError> {
    let stream = checked_stream(value.stream.as_ref(), path.field("stream"))?;
    let receiver_closed = value
        .receiver_closed
        .as_ref()
        .map(|closed| decode_receiver_close(closed, path.field("receiver_closed")))
        .transpose()?;
    let observed_end_sequence = value
        .observed_end_sequence
        .map(|sequence| decode_unit_sequence(sequence, path.field("observed_end_sequence")))
        .transpose()?;
    if observed_end_sequence.is_some_and(|end| value.custody_through > end.get()) {
        return Err(inconsistent(
            path.field("custody_through"),
            "exchange custody exceeds End",
        ));
    }
    if let Some(ExchangeUnitCloseDisposition::Consumed { final_sequence }) = receiver_closed
        && (observed_end_sequence != Some(final_sequence)
            || final_sequence.get() != value.custody_through)
    {
        return Err(inconsistent(
            path.field("receiver_closed"),
            "exchange consumed End differs from observed End or custody",
        ));
    }
    Ok(DecodedExchangeStreamState {
        stream,
        facts: ExchangeStreamFacts {
            custody_through: value.custody_through,
            credit_end_offset: value.credit_end_offset,
            observed_end_sequence,
            sender_stopped: value.sender_stopped,
            receiver_closed,
        },
    })
}

pub fn encode_stream_state(value: DecodedExchangeStreamState) -> wire::ExchangeStreamState {
    wire::ExchangeStreamState {
        stream: Some(encode_stream(value.stream)),
        custody_through: value.facts.custody_through,
        credit_end_offset: value.facts.credit_end_offset,
        observed_end_sequence: value
            .facts
            .observed_end_sequence
            .map(ExchangeUnitSequence::get),
        sender_stopped: value.facts.sender_stopped,
        receiver_closed: value.facts.receiver_closed.map(encode_receiver_close),
    }
}

pub fn decode_delivery_response(
    value: &wire::DeliverExchangeUnitResponse,
    expected_stream: ExchangeStreamIdentity,
    expected_range: ExchangeBatchRange,
    path: FieldPath,
) -> Result<DecodedExchangeDeliveryOutcome, ProtocolError> {
    if value.first_sequence != expected_range.first.get()
        || value.last_sequence != expected_range.last.get()
    {
        return Err(inconsistent(
            path.clone(),
            "exchange response differs from the requested sequence range",
        ));
    }
    match value.outcome.as_ref().ok_or_else(|| {
        missing(
            path.field("outcome"),
            "exchange delivery outcome is required",
        )
    })? {
        wire::deliver_exchange_unit_response::Outcome::Observed(observation) => {
            let verdict = match wire::ExchangeUnitVerdict::try_from(observation.verdict) {
                Ok(wire::ExchangeUnitVerdict::Applied) => ExchangeAdmissionVerdict::Applied,
                Ok(wire::ExchangeUnitVerdict::Idempotent) => ExchangeAdmissionVerdict::Idempotent,
                Ok(wire::ExchangeUnitVerdict::Unspecified) | Err(_) => {
                    return Err(invalid_enum(
                        path.field("observed").field("verdict"),
                        "exchange unit verdict must be specified and known",
                    ));
                }
            };
            let state = decode_stream_state(
                observation.state.as_ref().ok_or_else(|| {
                    missing(
                        path.field("observed").field("state"),
                        "exchange observation requires cumulative stream facts",
                    )
                })?,
                path.field("observed").field("state"),
            )?;
            if state.stream != expected_stream {
                return Err(inconsistent(
                    path.field("observed").field("state").field("stream"),
                    "exchange response differs from its requested exact stream",
                ));
            }
            Ok(DecodedExchangeDeliveryOutcome::Observed {
                verdict,
                facts: state.facts,
            })
        }
        wire::deliver_exchange_unit_response::Outcome::Refused(failure) => {
            Ok(DecodedExchangeDeliveryOutcome::Refused(
                decode_failure_fact(failure, path.field("refused"))?,
            ))
        }
    }
}

pub fn encode_delivery_response(
    stream: ExchangeStreamIdentity,
    range: ExchangeBatchRange,
    outcome: DecodedExchangeDeliveryOutcome,
) -> wire::DeliverExchangeUnitResponse {
    wire::DeliverExchangeUnitResponse {
        first_sequence: range.first.get(),
        last_sequence: range.last.get(),
        outcome: Some(match outcome {
            DecodedExchangeDeliveryOutcome::Observed { verdict, facts } => {
                wire::deliver_exchange_unit_response::Outcome::Observed(
                    wire::ExchangeUnitObservation {
                        verdict: match verdict {
                            ExchangeAdmissionVerdict::Applied => {
                                wire::ExchangeUnitVerdict::Applied as i32
                            }
                            ExchangeAdmissionVerdict::Idempotent => {
                                wire::ExchangeUnitVerdict::Idempotent as i32
                            }
                        },
                        state: Some(encode_stream_state(DecodedExchangeStreamState {
                            stream,
                            facts,
                        })),
                    },
                )
            }
            DecodedExchangeDeliveryOutcome::Refused(fact) => {
                wire::deliver_exchange_unit_response::Outcome::Refused(encode_failure_fact(fact))
            }
        }),
    }
}

pub fn decode_demand_request(
    value: &wire::RegisterExchangeDemandRequest,
    path: FieldPath,
) -> Result<DecodedExchangeDemandBatch, ProtocolError> {
    require_nonempty_batch(value.entries.len(), path.field("entries"))?;
    let mut pair = None;
    let mut seen = BTreeSet::new();
    let mut entries = Vec::with_capacity(value.entries.len());
    for (index, entry) in value.entries.iter().enumerate() {
        let entry_path = path.field("entries").index(index);
        let stream = checked_stream(entry.stream.as_ref(), entry_path.field("stream"))?;
        require_pair(
            stream,
            *pair.get_or_insert_with(|| ExchangeProcessPair::for_stream(stream)),
            entry_path.field("stream"),
        )?;
        if !seen.insert(stream) {
            return Err(duplicate(
                entry_path.field("stream"),
                "exchange stream repeats in demand batch",
            ));
        }
        let operation = match entry.operation.as_ref().ok_or_else(|| {
            missing(
                entry_path.field("operation"),
                "exchange demand operation is required",
            )
        })? {
            wire::exchange_demand_entry::Operation::Backlog(backlog) => {
                ExchangeDemandOperation::Backlog(decode_backlog(
                    backlog.clone(),
                    entry_path.field("backlog"),
                )?)
            }
            wire::exchange_demand_entry::Operation::TerminalEnd(end) => {
                ExchangeDemandOperation::TerminalEnd(decode_end(
                    end,
                    entry_path.field("terminal_end"),
                )?)
            }
            wire::exchange_demand_entry::Operation::StopSender(_) => {
                ExchangeDemandOperation::StopSender
            }
        };
        entries.push(DecodedExchangeDemandEntry { stream, operation });
    }
    Ok(DecodedExchangeDemandBatch {
        pair: pair.ok_or_else(|| invalid(path, "exchange demand batch cannot be empty"))?,
        entries,
    })
}

pub fn encode_demand_request(
    entries: &[DecodedExchangeDemandEntry],
    path: FieldPath,
) -> Result<wire::RegisterExchangeDemandRequest, ProtocolError> {
    let value = wire::RegisterExchangeDemandRequest {
        entries: entries
            .iter()
            .map(|entry| wire::ExchangeDemandEntry {
                stream: Some(encode_stream(entry.stream)),
                operation: Some(match &entry.operation {
                    ExchangeDemandOperation::Backlog(backlog) => {
                        wire::exchange_demand_entry::Operation::Backlog(encode_backlog(backlog))
                    }
                    ExchangeDemandOperation::TerminalEnd(end) => {
                        wire::exchange_demand_entry::Operation::TerminalEnd(encode_end(*end))
                    }
                    ExchangeDemandOperation::StopSender => {
                        wire::exchange_demand_entry::Operation::StopSender(
                            wire::StopExchangeSender {},
                        )
                    }
                }),
            })
            .collect(),
    };
    decode_demand_request(&value, path)?;
    Ok(value)
}

pub fn backlog_registration_encoded_len(
    stream: ExchangeStreamIdentity,
    backlog: &ExchangeBacklog,
) -> usize {
    wire::RegisterExchangeDemandRequest {
        entries: vec![wire::ExchangeDemandEntry {
            stream: Some(encode_stream(stream)),
            operation: Some(wire::exchange_demand_entry::Operation::Backlog(
                encode_backlog(backlog),
            )),
        }],
    }
    .encoded_len()
}

#[derive(Debug)]
pub struct DecodedExchangeDemandResponse {
    pub target_bytes: NonZeroUsize,
    pub results: Vec<DecodedExchangeDemandResult>,
}

pub fn decode_demand_response(
    value: &wire::RegisterExchangeDemandResponse,
    expected_streams: &[ExchangeStreamIdentity],
    path: FieldPath,
) -> Result<DecodedExchangeDemandResponse, ProtocolError> {
    let target_bytes = usize::try_from(value.target_bytes)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| {
            inconsistent(
                path.field("target_bytes"),
                "exchange target must be positive and representable",
            )
        })?;
    require_nonempty_batch(value.results.len(), path.field("results"))?;
    if value.results.len() != expected_streams.len() {
        return Err(inconsistent(
            path.field("results"),
            "exchange demand response does not cover its request",
        ));
    }
    let expected = expected_streams.iter().copied().collect::<BTreeSet<_>>();
    if expected.len() != expected_streams.len() {
        return Err(duplicate(
            path.clone(),
            "expected demand streams must be unique",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut decoded = Vec::with_capacity(value.results.len());
    for (index, result) in value.results.iter().enumerate() {
        let result_path = path.field("results").index(index);
        let stream = checked_stream(result.stream.as_ref(), result_path.field("stream"))?;
        if !expected.contains(&stream) {
            return Err(inconsistent(
                result_path.field("stream"),
                "exchange demand response names an unrequested stream",
            ));
        }
        if !seen.insert(stream) {
            return Err(duplicate(
                result_path.field("stream"),
                "exchange stream repeats in demand response",
            ));
        }
        let outcome = match result.outcome.as_ref().ok_or_else(|| {
            missing(
                result_path.field("outcome"),
                "exchange demand result is required",
            )
        })? {
            wire::exchange_demand_result::Outcome::State(state) => {
                let state = decode_stream_state(state, result_path.field("state"))?;
                if state.stream != stream {
                    return Err(inconsistent(
                        result_path.field("state").field("stream"),
                        "exchange demand state differs from its result identity",
                    ));
                }
                Ok(state.facts)
            }
            wire::exchange_demand_result::Outcome::Refused(failure) => {
                Err(decode_failure_fact(failure, result_path.field("refused"))?)
            }
        };
        decoded.push(DecodedExchangeDemandResult { stream, outcome });
    }
    Ok(DecodedExchangeDemandResponse {
        target_bytes,
        results: decoded,
    })
}

pub fn encode_demand_response(
    target_bytes: std::num::NonZeroU32,
    values: &[DecodedExchangeDemandResult],
) -> wire::RegisterExchangeDemandResponse {
    wire::RegisterExchangeDemandResponse {
        target_bytes: target_bytes.get(),
        results: values
            .iter()
            .map(|value| wire::ExchangeDemandResult {
                stream: Some(encode_stream(value.stream)),
                outcome: Some(match value.outcome {
                    Ok(facts) => wire::exchange_demand_result::Outcome::State(encode_stream_state(
                        DecodedExchangeStreamState {
                            stream: value.stream,
                            facts,
                        },
                    )),
                    Err(failure) => {
                        wire::exchange_demand_result::Outcome::Refused(encode_failure_fact(failure))
                    }
                }),
            })
            .collect(),
    }
}

fn decode_backend(
    value: Option<&wire::WorkerProcessId>,
    path: FieldPath,
) -> Result<WorkerProcessId, ProtocolError> {
    let value =
        value.ok_or_else(|| missing(path.clone(), "exchange process identity is required"))?;
    decode_worker_process_id(
        value,
        path,
        "process identity must contain exactly 16 bytes",
    )
}

pub fn decode_grant_subscription(
    value: &wire::SubscribeExchangeGrantsRequest,
    path: FieldPath,
) -> Result<DecodedExchangeGrantSubscription, ProtocolError> {
    Ok(DecodedExchangeGrantSubscription {
        pair: ExchangeProcessPair {
            sender: decode_backend(value.sender.as_ref(), path.field("sender"))?,
            receiver: decode_backend(value.receiver.as_ref(), path.field("receiver"))?,
        },
        generation: NonZeroU64::new(value.generation).ok_or_else(|| {
            invalid(
                path.field("generation"),
                "exchange subscription generation must be nonzero",
            )
        })?,
    })
}

pub fn encode_grant_subscription(
    value: DecodedExchangeGrantSubscription,
) -> wire::SubscribeExchangeGrantsRequest {
    wire::SubscribeExchangeGrantsRequest {
        sender: Some(encode_worker_process_id(value.pair.sender)),
        receiver: Some(encode_worker_process_id(value.pair.receiver)),
        generation: value.generation.get(),
    }
}

pub fn decode_grant_batch(
    value: &wire::ExchangeGrantBatch,
    expected: DecodedExchangeGrantSubscription,
    path: FieldPath,
) -> Result<DecodedExchangeGrantBatch, ProtocolError> {
    if value.generation != expected.generation.get() {
        return Err(inconsistent(
            path.field("generation"),
            "exchange grant batch differs from its subscription generation",
        ));
    }
    if value.snapshot_complete && !value.snapshot {
        return Err(inconsistent(
            path.field("snapshot_complete"),
            "snapshot completion requires a snapshot batch",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut states = Vec::with_capacity(value.states.len());
    for (index, state) in value.states.iter().enumerate() {
        let state_path = path.field("states").index(index);
        let state = decode_stream_state(state, state_path.clone())?;
        require_pair(state.stream, expected.pair, state_path.field("stream"))?;
        if !seen.insert(state.stream) {
            return Err(duplicate(
                state_path.field("stream"),
                "exchange stream repeats in grant batch",
            ));
        }
        states.push(state);
    }
    Ok(DecodedExchangeGrantBatch {
        generation: expected.generation,
        snapshot: value.snapshot,
        snapshot_complete: value.snapshot_complete,
        states,
    })
}

pub fn encode_grant_batch(
    value: &DecodedExchangeGrantBatch,
    pair: ExchangeProcessPair,
    path: FieldPath,
) -> Result<wire::ExchangeGrantBatch, ProtocolError> {
    let encoded = wire::ExchangeGrantBatch {
        generation: value.generation.get(),
        snapshot: value.snapshot,
        snapshot_complete: value.snapshot_complete,
        states: value
            .states
            .iter()
            .copied()
            .map(encode_stream_state)
            .collect(),
    };
    decode_grant_batch(
        &encoded,
        DecodedExchangeGrantSubscription {
            pair,
            generation: value.generation,
        },
        path,
    )?;
    Ok(encoded)
}

#[cfg(test)]
#[path = "exchange_unit_codec_tests.rs"]
mod tests;
