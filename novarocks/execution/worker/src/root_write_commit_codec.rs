// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Incremental production of prepared write records.
//!
//! Each step examines at most 64KiB and performs at most 1024 work operations.
//! The cursor allocates nothing; the caller prepays its storage and the
//! RecordBatch columns Vec clone, and retains the original input owner.

use arrow::array::{
    Array, BinaryArray, FixedSizeBinaryArray, Int8Array, Int32Array, Int64Array, ListArray,
    MapArray, RecordBatch, StringArray,
};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_api::connector::write_stack::{
    ROOT_WRITE_RESULT_BLOB_TYPE_COLUMN, ROOT_WRITE_RESULT_BODY_COLUMN,
    ROOT_WRITE_RESULT_COLUMN_COUNT, ROOT_WRITE_RESULT_FRAGMENT_COLUMN,
    ROOT_WRITE_RESULT_INPUT_FIELDS_COLUMN, ROOT_WRITE_RESULT_INSUFFICIENT_FINGERPRINT_COLUMN,
    ROOT_WRITE_RESULT_INSUFFICIENT_KEYS_COLUMN, ROOT_WRITE_RESULT_KIND_COLUMN,
    ROOT_WRITE_RESULT_MATCHED_COLUMN, ROOT_WRITE_RESULT_PROPERTIES_COLUMN,
    ROOT_WRITE_RESULT_REQUESTED_COLUMN, ROOT_WRITE_RESULT_ROW_COUNT_COLUMN,
    ROOT_WRITE_RESULT_TARGET_COLUMN, RootRowKind,
};
use novarocks_connector_types::MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES;
use novarocks_result_render::{RenderTurn, RenderTurnStatus};
use novarocks_result_types::DeleteVerificationCounts;
use novarocks_rpc_codec::root_write_commit_codec::{
    DELETE_VERIFICATION_PAYLOAD_BYTES, WRITE_COMMIT_HEADER_BYTES, WriteCommitCodecError,
    WriteCommitRecordHeader, WriteCommitTotals, kind_from_wire,
};
pub const WRITE_COMMIT_TURN_BYTES: usize = 64 * 1024;
pub const WRITE_COMMIT_TURN_WORK: usize = 1024;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Part {
    Header,
    Fragment,
    DeleteVerification,
    Field(usize),
    Blob,
    Body,
    KeyLength(usize),
    Key(usize),
    ValueLength(usize),
    Value(usize),
    Done,
}
#[derive(Clone, Copy)]
enum Phase {
    Start,
    /// Artifact nested values: next field index, then next property entry.
    Validate {
        field: usize,
        property: usize,
        property_bytes: usize,
    },
    Emit {
        part: Part,
        offset: usize,
    },
    Complete,
    Failed,
}
struct CursorState {
    row: usize,
    phase: Phase,
    header: Option<WriteCommitRecordHeader>,
    header_bytes: [u8; WRITE_COMMIT_HEADER_BYTES],
    verification_bytes: [u8; DELETE_VERIFICATION_PAYLOAD_BYTES],
    pending: WriteCommitTotals,
    totals: WriteCommitTotals,
}

struct Columns<'a> {
    kinds: &'a Int8Array,
    targets: &'a Int32Array,
    counts: &'a Int64Array,
    fragments: &'a BinaryArray,
    fields: &'a ListArray,
    ids: &'a Int32Array,
    blobs: &'a StringArray,
    bodies: &'a BinaryArray,
    properties: &'a MapArray,
    keys: &'a StringArray,
    values: &'a StringArray,
    requested: &'a Int64Array,
    matched: &'a Int64Array,
    insufficient_keys: &'a Int64Array,
    fingerprint: &'a FixedSizeBinaryArray,
}

pub struct WriteCommitEncoder {
    batch: RecordBatch,
    state: CursorState,
}
impl WriteCommitEncoder {
    /// No extra heap backing. A boxed cursor requires this inline layout
    /// prepaid before allocating that box.
    pub const fn inline_capacity_bytes() -> usize {
        std::mem::size_of::<Self>()
    }
    pub fn try_new(
        batch: RecordBatch,
        totals: WriteCommitTotals,
    ) -> Result<Self, WriteCommitCodecError> {
        validate_schema(&batch)?;
        Ok(Self {
            state: CursorState {
                row: 0,
                phase: if batch.num_rows() == 0 {
                    Phase::Complete
                } else {
                    Phase::Start
                },
                header: None,
                header_bytes: [0; WRITE_COMMIT_HEADER_BYTES],
                verification_bytes: [0; DELETE_VERIFICATION_PAYLOAD_BYTES],
                pending: totals,
                totals,
            },
            batch,
        })
    }
    /// Totals of records whose entire encoding has been emitted.
    pub const fn totals(&self) -> WriteCommitTotals {
        self.state.totals
    }
    pub fn step(&mut self, output: &mut [u8]) -> Result<RenderTurn, WriteCommitCodecError> {
        if matches!(self.state.phase, Phase::Failed) {
            return Err(WriteCommitCodecError::Failed);
        }
        let columns = columns(&self.batch);
        let result = advance(&columns, self.batch.num_rows(), &mut self.state, output);
        if result.is_err() {
            self.state.phase = Phase::Failed;
        }
        result
    }
}

fn plain(field: &Field, name: &str, nullable: bool, data_type: &DataType) -> bool {
    field.name() == name
        && field.is_nullable() == nullable
        && field.metadata().is_empty()
        && field.data_type() == data_type
}
/// The fixed twelve-column contract, compared without building a schema.
fn validate_schema(batch: &RecordBatch) -> Result<(), WriteCommitCodecError> {
    let schema = batch.schema_ref();
    let fields = schema.fields();
    if fields.len() != ROOT_WRITE_RESULT_COLUMN_COUNT
        || !schema.metadata().is_empty()
        || !plain(
            &fields[0],
            ROOT_WRITE_RESULT_KIND_COLUMN,
            false,
            &DataType::Int8,
        )
        || !plain(
            &fields[1],
            ROOT_WRITE_RESULT_TARGET_COLUMN,
            true,
            &DataType::Int32,
        )
        || !plain(
            &fields[2],
            ROOT_WRITE_RESULT_ROW_COUNT_COLUMN,
            true,
            &DataType::Int64,
        )
        || !plain(
            &fields[3],
            ROOT_WRITE_RESULT_FRAGMENT_COLUMN,
            true,
            &DataType::Binary,
        )
        || !plain(
            &fields[5],
            ROOT_WRITE_RESULT_BLOB_TYPE_COLUMN,
            true,
            &DataType::Utf8,
        )
        || !plain(
            &fields[6],
            ROOT_WRITE_RESULT_BODY_COLUMN,
            true,
            &DataType::Binary,
        )
        || !plain(
            &fields[8],
            ROOT_WRITE_RESULT_REQUESTED_COLUMN,
            true,
            &DataType::Int64,
        )
        || !plain(
            &fields[9],
            ROOT_WRITE_RESULT_MATCHED_COLUMN,
            true,
            &DataType::Int64,
        )
        || !plain(
            &fields[10],
            ROOT_WRITE_RESULT_INSUFFICIENT_KEYS_COLUMN,
            true,
            &DataType::Int64,
        )
        || !plain(
            &fields[11],
            ROOT_WRITE_RESULT_INSUFFICIENT_FINGERPRINT_COLUMN,
            true,
            &DataType::FixedSizeBinary(16),
        )
        || fields[4].name() != ROOT_WRITE_RESULT_INPUT_FIELDS_COLUMN
        || !fields[4].is_nullable()
        || !fields[4].metadata().is_empty()
        || fields[7].name() != ROOT_WRITE_RESULT_PROPERTIES_COLUMN
        || !fields[7].is_nullable()
        || !fields[7].metadata().is_empty()
    {
        return Err(WriteCommitCodecError::Schema);
    }
    let DataType::List(item) = fields[4].data_type() else {
        return Err(WriteCommitCodecError::Schema);
    };
    let DataType::Map(entries, false) = fields[7].data_type() else {
        return Err(WriteCommitCodecError::Schema);
    };
    let DataType::Struct(children) = entries.data_type() else {
        return Err(WriteCommitCodecError::Schema);
    };
    if !plain(item, "item", false, &DataType::Int32)
        || entries.name() != "entries"
        || entries.is_nullable()
        || !entries.metadata().is_empty()
        || children.len() != 2
        || !plain(&children[0], "key", false, &DataType::Utf8)
        || !plain(&children[1], "value", false, &DataType::Utf8)
    {
        return Err(WriteCommitCodecError::Schema);
    }
    let concrete = |index: usize| batch.column(index).as_any();
    let list_values = concrete(4)
        .downcast_ref::<ListArray>()
        .map(|list| list.values().as_any().is::<Int32Array>());
    let map_values = concrete(7).downcast_ref::<MapArray>().map(|map| {
        map.keys().as_any().is::<StringArray>() && map.values().as_any().is::<StringArray>()
    });
    if !concrete(0).is::<Int8Array>()
        || !concrete(1).is::<Int32Array>()
        || !concrete(2).is::<Int64Array>()
        || !concrete(3).is::<BinaryArray>()
        || list_values != Some(true)
        || !concrete(5).is::<StringArray>()
        || !concrete(6).is::<BinaryArray>()
        || map_values != Some(true)
        || !concrete(8).is::<Int64Array>()
        || !concrete(9).is::<Int64Array>()
        || !concrete(10).is::<Int64Array>()
        || !concrete(11).is::<FixedSizeBinaryArray>()
    {
        return Err(WriteCommitCodecError::Schema);
    }
    Ok(())
}
fn columns(batch: &RecordBatch) -> Columns<'_> {
    fn exact<T: 'static>(array: &dyn Array) -> &T {
        array
            .as_any()
            .downcast_ref::<T>()
            .expect("write commit carriers are checked at construction")
    }
    let fields = exact::<ListArray>(batch.column(4).as_ref());
    let properties = exact::<MapArray>(batch.column(7).as_ref());
    Columns {
        kinds: exact(batch.column(0).as_ref()),
        targets: exact(batch.column(1).as_ref()),
        counts: exact(batch.column(2).as_ref()),
        fragments: exact(batch.column(3).as_ref()),
        fields,
        ids: exact(fields.values().as_ref()),
        blobs: exact(batch.column(5).as_ref()),
        bodies: exact(batch.column(6).as_ref()),
        properties,
        keys: exact(properties.keys().as_ref()),
        values: exact(properties.values().as_ref()),
        requested: exact(batch.column(8).as_ref()),
        matched: exact(batch.column(9).as_ref()),
        insufficient_keys: exact(batch.column(10).as_ref()),
        fingerprint: exact(batch.column(11).as_ref()),
    }
}

/// Row shape from null flags and lengths only; no value is read.
fn start_row(columns: &Columns<'_>, row: usize) -> Result<Phase, WriteCommitCodecError> {
    let c = columns;
    if c.kinds.is_null(row) {
        return Err(WriteCommitCodecError::Shape);
    }
    let kind = kind_from_wire(c.kinds.value(row))?;
    let present = [
        !c.targets.is_null(row),
        !c.counts.is_null(row),
        !c.fragments.is_null(row),
        !c.fields.is_null(row),
        !c.blobs.is_null(row),
        !c.bodies.is_null(row),
        !c.properties.is_null(row),
        !c.requested.is_null(row),
        !c.matched.is_null(row),
        !c.insufficient_keys.is_null(row),
        !c.fingerprint.is_null(row),
    ];
    let expected = match kind {
        RootRowKind::DeleteVerification => [
            false, false, false, false, false, false, false, true, true, true, true,
        ],
        RootRowKind::RowCount => [
            false, true, false, false, false, false, false, false, false, false, false,
        ],
        RootRowKind::PreparedFragment => [
            true, false, true, false, false, false, false, false, false, false, false,
        ],
        RootRowKind::ArtifactDraft => [
            true, false, false, true, true, true, true, false, false, false, false,
        ],
    };
    if present != expected {
        return Err(WriteCommitCodecError::Shape);
    }
    Ok(match kind {
        RootRowKind::ArtifactDraft => Phase::Validate {
            field: 0,
            property: 0,
            property_bytes: 0,
        },
        RootRowKind::RowCount | RootRowKind::PreparedFragment | RootRowKind::DeleteVerification => {
            Phase::Emit {
                part: Part::Header,
                offset: 0,
            }
        }
    })
}
fn span(offsets: &[i32], row: usize) -> (usize, usize) {
    (offsets[row] as usize, offsets[row + 1] as usize)
}
fn header_for(
    columns: &Columns<'_>,
    row: usize,
    property_bytes: usize,
) -> Result<WriteCommitRecordHeader, WriteCommitCodecError> {
    let c = columns;
    match kind_from_wire(c.kinds.value(row))? {
        RootRowKind::DeleteVerification => {
            verification_from_columns(c, row)?;
            WriteCommitRecordHeader::delete_verification()
        }
        RootRowKind::RowCount => WriteCommitRecordHeader::row_count_record(c.counts.value(row)),
        RootRowKind::PreparedFragment => WriteCommitRecordHeader::fragment(
            c.targets.value(row),
            c.fragments.value_length(row) as usize,
        ),
        RootRowKind::ArtifactDraft => {
            let (field_start, field_end) = span(c.fields.value_offsets(), row);
            let (entry_start, entry_end) = span(c.properties.value_offsets(), row);
            WriteCommitRecordHeader::artifact(
                c.targets.value(row),
                field_end - field_start,
                c.blobs.value_length(row) as usize,
                c.bodies.value_length(row) as usize,
                entry_end - entry_start,
                property_bytes,
            )
        }
    }
}

fn verification_from_columns(
    c: &Columns<'_>,
    row: usize,
) -> Result<DeleteVerificationCounts, WriteCommitCodecError> {
    DeleteVerificationCounts::try_from_wire(
        c.requested.value(row),
        c.matched.value(row),
        c.insufficient_keys.value(row),
        c.fingerprint
            .value(row)
            .try_into()
            .expect("validated fixed width"),
    )
    .map_err(|_| WriteCommitCodecError::DeleteVerificationCount)
}
fn verification_payload(
    c: &Columns<'_>,
    row: usize,
) -> Result<[u8; DELETE_VERIFICATION_PAYLOAD_BYTES], WriteCommitCodecError> {
    let (counts, fingerprint) = verification_from_columns(c, row)?.into_wire();
    let mut bytes = [0; DELETE_VERIFICATION_PAYLOAD_BYTES];
    for (index, count) in counts.into_iter().enumerate() {
        bytes[index * 8..index * 8 + 8].copy_from_slice(&count.to_le_bytes());
    }
    bytes[24..].copy_from_slice(&fingerprint);
    Ok(bytes)
}

enum Bytes<'a> {
    Borrowed(&'a [u8]),
    Word([u8; 4]),
}
fn part_bytes<'a>(columns: &Columns<'a>, state: &'a CursorState, part: Part) -> Bytes<'a> {
    let c = columns;
    let row = state.row;
    let entry = |index: usize| c.properties.value_offsets()[row] as usize + index;
    let length = |value: &str| Bytes::Word((value.len() as u32).to_le_bytes());
    match part {
        Part::Header => Bytes::Borrowed(&state.header_bytes),
        Part::Fragment => Bytes::Borrowed(c.fragments.value(row)),
        Part::DeleteVerification => Bytes::Borrowed(&state.verification_bytes),
        Part::Field(index) => Bytes::Word(
            c.ids
                .value(c.fields.value_offsets()[row] as usize + index)
                .to_le_bytes(),
        ),
        Part::Blob => Bytes::Borrowed(c.blobs.value(row).as_bytes()),
        Part::Body => Bytes::Borrowed(c.bodies.value(row)),
        Part::KeyLength(index) => length(c.keys.value(entry(index))),
        Part::Key(index) => Bytes::Borrowed(c.keys.value(entry(index)).as_bytes()),
        Part::ValueLength(index) => length(c.values.value(entry(index))),
        Part::Value(index) => Bytes::Borrowed(c.values.value(entry(index)).as_bytes()),
        Part::Done => Bytes::Borrowed(&[]),
    }
}
fn next_part(header: WriteCommitRecordHeader, part: Part) -> Part {
    let fields = header.field_count();
    let properties = header.property_count();
    let first_property = || {
        if properties == 0 {
            Part::Done
        } else {
            Part::KeyLength(0)
        }
    };
    match (header.kind(), part) {
        (RootRowKind::RowCount, _) => Part::Done,
        (RootRowKind::DeleteVerification, Part::Header) => Part::DeleteVerification,
        (RootRowKind::DeleteVerification, _) => Part::Done,
        (RootRowKind::PreparedFragment, Part::Header) => Part::Fragment,
        (RootRowKind::PreparedFragment, _) => Part::Done,
        (RootRowKind::ArtifactDraft, Part::Header) => Part::Field(0),
        (RootRowKind::ArtifactDraft, Part::Field(index)) if index + 1 < fields => {
            Part::Field(index + 1)
        }
        (RootRowKind::ArtifactDraft, Part::Field(_)) => Part::Blob,
        (RootRowKind::ArtifactDraft, Part::Blob) => Part::Body,
        (RootRowKind::ArtifactDraft, Part::Body) => first_property(),
        (RootRowKind::ArtifactDraft, Part::KeyLength(index)) => Part::Key(index),
        (RootRowKind::ArtifactDraft, Part::Key(index)) => Part::ValueLength(index),
        (RootRowKind::ArtifactDraft, Part::ValueLength(index)) => Part::Value(index),
        (RootRowKind::ArtifactDraft, Part::Value(index)) if index + 1 < properties => {
            Part::KeyLength(index + 1)
        }
        (RootRowKind::ArtifactDraft, _) => Part::Done,
    }
}

fn advance(
    columns: &Columns<'_>,
    rows: usize,
    state: &mut CursorState,
    output: &mut [u8],
) -> Result<RenderTurn, WriteCommitCodecError> {
    let mut turn = RenderTurn {
        emitted_bytes: 0,
        examined_bytes: 0,
        visited_cells: 0,
        completed_rows: 0,
        status: RenderTurnStatus::Yielded,
    };
    let c = columns;
    loop {
        if matches!(state.phase, Phase::Complete) {
            turn.status = RenderTurnStatus::InputComplete;
            break;
        }
        if turn.visited_cells == WRITE_COMMIT_TURN_WORK
            || turn.examined_bytes == WRITE_COMMIT_TURN_BYTES
        {
            break;
        }
        match state.phase {
            Phase::Start => {
                // Twelve null flags, a kind, offsets and fixed verification values.
                if WRITE_COMMIT_TURN_WORK - turn.visited_cells < 20 {
                    break;
                }
                turn.visited_cells += 20;
                let next = start_row(c, state.row)?;
                if matches!(next, Phase::Emit { .. }) {
                    let header = header_for(c, state.row, 0)?;
                    state.pending = state.totals.checked_add(header)?;
                    state.header = Some(header);
                    state.header_bytes = header.bytes();
                    if header.kind() == RootRowKind::DeleteVerification {
                        state.verification_bytes = verification_payload(c, state.row)?;
                    }
                }
                state.phase = next;
            }
            Phase::Validate {
                field,
                property,
                property_bytes,
            } => {
                turn.visited_cells += 1;
                let (field_start, field_end) = span(c.fields.value_offsets(), state.row);
                let (entry_start, entry_end) = span(c.properties.value_offsets(), state.row);
                if field_start + field < field_end {
                    let index = field_start + field;
                    if c.ids.is_null(index) {
                        return Err(WriteCommitCodecError::NullValue);
                    }
                    if c.ids.value(index) <= 0 {
                        return Err(WriteCommitCodecError::FieldIds);
                    }
                    state.phase = Phase::Validate {
                        field: field + 1,
                        property,
                        property_bytes,
                    };
                } else if entry_start + property < entry_end {
                    let index = entry_start + property;
                    if c.keys.is_null(index) || c.values.is_null(index) {
                        return Err(WriteCommitCodecError::NullValue);
                    }
                    let key = c.keys.value_length(index) as usize;
                    if key == 0 {
                        return Err(WriteCommitCodecError::PropertyKey);
                    }
                    let property_bytes = property_bytes
                        .checked_add(key)
                        .and_then(|bytes| bytes.checked_add(c.values.value_length(index) as usize))
                        .filter(|bytes| *bytes <= MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES)
                        .ok_or(WriteCommitCodecError::PropertyLimit)?;
                    state.phase = Phase::Validate {
                        field,
                        property: property + 1,
                        property_bytes,
                    };
                } else {
                    let header = header_for(c, state.row, property_bytes)?;
                    state.pending = state.totals.checked_add(header)?;
                    state.header = Some(header);
                    state.header_bytes = header.bytes();
                    state.phase = Phase::Emit {
                        part: Part::Header,
                        offset: 0,
                    };
                }
            }
            Phase::Emit { part, offset } => {
                turn.visited_cells += 1;
                let header = state.header.expect("emission follows its header");
                if part == Part::Done {
                    state.totals = state.pending;
                    state.row += 1;
                    turn.completed_rows += 1;
                    state.header = None;
                    state.phase = if state.row == rows {
                        Phase::Complete
                    } else {
                        Phase::Start
                    };
                    continue;
                }
                let bytes = part_bytes(c, state, part);
                let source = match &bytes {
                    Bytes::Borrowed(slice) => *slice,
                    Bytes::Word(word) => word.as_slice(),
                };
                let remaining = &source[offset..];
                if remaining.is_empty() {
                    state.phase = Phase::Emit {
                        part: next_part(header, part),
                        offset: 0,
                    };
                    continue;
                }
                if turn.emitted_bytes == output.len() {
                    turn.status = RenderTurnStatus::NeedsOutput;
                    break;
                }
                let count = remaining
                    .len()
                    .min(output.len() - turn.emitted_bytes)
                    .min(WRITE_COMMIT_TURN_BYTES - turn.examined_bytes);
                output[turn.emitted_bytes..turn.emitted_bytes + count]
                    .copy_from_slice(&remaining[..count]);
                turn.emitted_bytes += count;
                turn.examined_bytes += count;
                state.phase = Phase::Emit {
                    part,
                    offset: offset + count,
                };
            }
            Phase::Complete | Phase::Failed => unreachable!("terminal phases are checked first"),
        }
    }
    Ok(turn)
}
