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

//! Incremental production of statistics records.
//!
//! Construction inspects only four schema/array shapes, never row data. Each
//! step examines at most 64KiB and performs at most 1024 work operations,
//! including every duplicate-table probe. There is no cursor heap allocation:
//! its hash scratch is inline. The caller prepays the owned RecordBatch clone,
//! cursor storage, original source backing and all output/assembly ownership.
//! This module proves neither source growth admission nor connector membership,
//! execution success, FE collector admission, publication or commit authority.

use arrow::array::{Array, BinaryArray, Int32Array, ListArray, MapArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_types::MAX_CONNECTOR_STATISTICS_COLUMNS;
use novarocks_rpc_codec::root_statistics_codec::{
    STATISTICS_HEADER_BYTES, StatisticsArtifactHeader, StatisticsCodecError, StatisticsCodecTotals,
};
pub const STATISTICS_TURN_BYTES: usize = 64 * 1024;
pub const STATISTICS_TURN_WORK: usize = 1024;
const BUCKETS: usize = 2 * MAX_CONNECTOR_STATISTICS_COLUMNS;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsCodecStatus {
    Yielded,
    NeedsOutput,
    InputComplete,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatisticsCodecTurn {
    pub emitted_bytes: usize,
    /// Reads/probes and emitted bytes together obey the 64KiB CPU-byte bound.
    pub examined_bytes: usize,
    /// Every field load, duplicate-table probe and output copy consumes work.
    pub work: usize,
    pub completed_rows: u64,
    pub status: StatisticsCodecStatus,
}
#[derive(Clone, Copy, Default)]
struct Entry {
    value: i32,
    generation: u32,
}
#[derive(Clone, Copy)]
enum Phase {
    Start,
    Fields,
    Emit,
    Complete,
    Failed,
    Cancelled,
}
struct CursorState {
    row: usize,
    phase: Phase,
    header: Option<StatisticsArtifactHeader>,
    header_bytes: [u8; STATISTICS_HEADER_BYTES],
    field_index: usize,
    candidate: Option<i32>,
    probe: usize,
    emit_offset: usize,
    totals: StatisticsCodecTotals,
    seen: [Entry; BUCKETS],
}
pub struct StatisticsArtifactEncoder {
    batch: Option<RecordBatch>,
    state: CursorState,
}
impl StatisticsArtifactEncoder {
    /// Extra heap backing is zero. A boxed cursor requires this inline layout
    /// (and its allocator alignment) prepaid before allocating that box.
    pub const fn inline_capacity_bytes() -> usize {
        std::mem::size_of::<Self>()
    }
    pub fn try_new(
        batch: RecordBatch,
        totals: StatisticsCodecTotals,
    ) -> Result<Self, StatisticsCodecError> {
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
                header_bytes: [0; STATISTICS_HEADER_BYTES],
                field_index: 0,
                candidate: None,
                probe: 0,
                emit_offset: 0,
                totals,
                seen: [Entry::default(); BUCKETS],
            },
            batch: Some(batch),
        })
    }
    /// Counts only records whose entire encoding has been emitted. Callers
    /// carry these totals into the next batch; they are not commit evidence.
    pub const fn totals(&self) -> StatisticsCodecTotals {
        self.state.totals
    }
    pub fn cancel(&mut self) {
        drop(self.batch.take());
        self.state.phase = Phase::Cancelled;
    }
    pub fn step(&mut self, output: &mut [u8]) -> Result<StatisticsCodecTurn, StatisticsCodecError> {
        match self.state.phase {
            Phase::Failed => return Err(StatisticsCodecError::Failed),
            Phase::Cancelled => return Err(StatisticsCodecError::Cancelled),
            _ => {}
        }
        let result = advance(self.batch.as_ref().unwrap(), &mut self.state, output);
        if result.is_err() {
            self.state.phase = Phase::Failed;
        }
        result
    }
}

fn field_matches(field: &Field, name: &str, nullable: bool) -> bool {
    field.name() == name && field.is_nullable() == nullable && field.metadata().is_empty()
}
fn validate_schema(batch: &RecordBatch) -> Result<(), StatisticsCodecError> {
    let schema = batch.schema_ref();
    let fields = schema.fields();
    if fields.len() != 4
        || !schema.metadata().is_empty()
        || !field_matches(&fields[0], "input_fields", false)
        || !field_matches(&fields[1], "blob_type", false)
        || fields[2].name() != "body"
        || !fields[2].metadata().is_empty()
        || !field_matches(&fields[3], "properties", false)
        || !matches!(fields[1].data_type(), DataType::Utf8)
        || !matches!(fields[2].data_type(), DataType::Binary)
    {
        return Err(StatisticsCodecError::Schema);
    }
    let DataType::List(item) = fields[0].data_type() else {
        return Err(StatisticsCodecError::Schema);
    };
    if !field_matches(item, "item", false) || !matches!(item.data_type(), DataType::Int32) {
        return Err(StatisticsCodecError::Schema);
    }
    let DataType::Map(entries, false) = fields[3].data_type() else {
        return Err(StatisticsCodecError::Schema);
    };
    let DataType::Struct(children) = entries.data_type() else {
        return Err(StatisticsCodecError::Schema);
    };
    if !field_matches(entries, "entries", false)
        || children.len() != 2
        || !field_matches(&children[0], "key", false)
        || !field_matches(&children[1], "value", false)
        || !children
            .iter()
            .all(|child| matches!(child.data_type(), DataType::Utf8))
        || batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .is_none_or(|list| !list.values().as_any().is::<Int32Array>())
        || !batch.column(1).as_any().is::<StringArray>()
        || !batch.column(2).as_any().is::<BinaryArray>()
        || !batch.column(3).as_any().is::<MapArray>()
    {
        return Err(StatisticsCodecError::Schema);
    }
    Ok(())
}

fn advance(
    batch: &RecordBatch,
    state: &mut CursorState,
    output: &mut [u8],
) -> Result<StatisticsCodecTurn, StatisticsCodecError> {
    let mut turn = StatisticsCodecTurn {
        emitted_bytes: 0,
        examined_bytes: 0,
        work: 0,
        completed_rows: 0,
        status: StatisticsCodecStatus::Yielded,
    };
    let fields = batch
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let ids = fields
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let blobs = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let bodies = batch
        .column(2)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let properties = batch.column(3).as_any().downcast_ref::<MapArray>().unwrap();
    loop {
        if matches!(state.phase, Phase::Complete) {
            turn.status = StatisticsCodecStatus::InputComplete;
            break;
        }
        // Account completion even when the last copy filled the caller's
        // output exactly. No additional segment is needed to discover End.
        if matches!(state.phase, Phase::Emit)
            && state.emit_offset == state.header.unwrap().record_bytes()
        {
            if turn.work == STATISTICS_TURN_WORK {
                break;
            }
            turn.work += 1;
            state.totals = state.totals.checked_add(state.header.unwrap())?;
            state.row += 1;
            turn.completed_rows += 1;
            state.phase = if state.row == batch.num_rows() {
                Phase::Complete
            } else {
                Phase::Start
            };
            continue;
        }
        if turn.emitted_bytes == output.len() {
            turn.status = StatisticsCodecStatus::NeedsOutput;
            break;
        }
        if turn.work == STATISTICS_TURN_WORK || turn.examined_bytes == STATISTICS_TURN_BYTES {
            break;
        }
        match state.phase {
            Phase::Start => {
                // Four null checks and four pairs of i32 offsets are fixed
                // work, even for zero-length bodies. No values are copied.
                if STATISTICS_TURN_WORK - turn.work < 12
                    || STATISTICS_TURN_BYTES - turn.examined_bytes < 36
                {
                    break;
                }
                turn.work += 12;
                turn.examined_bytes += 36;
                let row = state.row;
                if fields.is_null(row)
                    || blobs.is_null(row)
                    || bodies.is_null(row)
                    || properties.is_null(row)
                {
                    return Err(StatisticsCodecError::NullValue);
                }
                if properties.value_offsets()[row + 1] != properties.value_offsets()[row] {
                    return Err(StatisticsCodecError::Properties);
                }
                let count =
                    (fields.value_offsets()[row + 1] - fields.value_offsets()[row]) as usize;
                let header = StatisticsArtifactHeader::try_new(
                    count,
                    blobs.value(row).len(),
                    bodies.value(row).len(),
                )?;
                state.totals.checked_add(header)?;
                state.header_bytes = header.bytes();
                state.header = Some(header);
                state.field_index = 0;
                state.candidate = None;
                state.emit_offset = 0;
                state.phase = Phase::Fields;
            }
            Phase::Fields => {
                let count = state.header.unwrap().field_count();
                if state.field_index == count {
                    state.phase = Phase::Emit;
                    continue;
                }
                if state.candidate.is_none() {
                    if STATISTICS_TURN_BYTES - turn.examined_bytes < 5 {
                        break;
                    }
                    turn.work += 1;
                    turn.examined_bytes += 5;
                    let index = fields.value_offsets()[state.row] as usize + state.field_index;
                    if ids.is_null(index) {
                        return Err(StatisticsCodecError::NullValue);
                    }
                    let id = ids.value(index);
                    if id <= 0 {
                        return Err(StatisticsCodecError::FieldIds);
                    }
                    state.candidate = Some(id);
                    state.probe = (id as u32).wrapping_mul(0x9e3779b1) as usize & (BUCKETS - 1);
                    continue;
                }
                if STATISTICS_TURN_BYTES - turn.examined_bytes < std::mem::size_of::<Entry>() {
                    break;
                }
                turn.work += 1;
                turn.examined_bytes += std::mem::size_of::<Entry>();
                let generation = u32::try_from(state.row)
                    .ok()
                    .and_then(|row| row.checked_add(1))
                    .ok_or(StatisticsCodecError::RowCountOverflow)?;
                let candidate = state.candidate.unwrap();
                let entry = &mut state.seen[state.probe];
                if entry.generation != generation {
                    *entry = Entry {
                        value: candidate,
                        generation,
                    };
                    state.field_index += 1;
                    state.candidate = None;
                } else if entry.value == candidate {
                    return Err(StatisticsCodecError::FieldIds);
                } else {
                    state.probe = (state.probe + 1) & (BUCKETS - 1);
                }
            }
            Phase::Emit => {
                let header = state.header.unwrap();
                let field_end = STATISTICS_HEADER_BYTES + header.field_count() * 4;
                let blob_end = field_end + header.blob_type_bytes();
                let at = state.emit_offset;
                let overhead = if at < STATISTICS_HEADER_BYTES {
                    0
                } else if at < field_end {
                    4
                } else {
                    8
                };
                if STATISTICS_TURN_BYTES - turn.examined_bytes <= overhead {
                    break;
                }
                turn.examined_bytes += overhead;
                let id_bytes;
                let remaining = if at < STATISTICS_HEADER_BYTES {
                    &state.header_bytes[at..]
                } else if at < field_end {
                    let field_at = at - STATISTICS_HEADER_BYTES;
                    id_bytes = ids
                        .value(fields.value_offsets()[state.row] as usize + field_at / 4)
                        .to_le_bytes();
                    &id_bytes[field_at % 4..]
                } else if at < blob_end {
                    &blobs.value(state.row).as_bytes()[at - field_end..]
                } else {
                    &bodies.value(state.row)[at - blob_end..]
                };
                let count = remaining
                    .len()
                    .min(output.len() - turn.emitted_bytes)
                    .min(STATISTICS_TURN_BYTES - turn.examined_bytes);
                output[turn.emitted_bytes..turn.emitted_bytes + count]
                    .copy_from_slice(&remaining[..count]);
                state.emit_offset += count;
                turn.emitted_bytes += count;
                turn.examined_bytes += count;
                turn.work += 1;
            }
            Phase::Complete | Phase::Failed | Phase::Cancelled => unreachable!(),
        }
    }
    Ok(turn)
}
