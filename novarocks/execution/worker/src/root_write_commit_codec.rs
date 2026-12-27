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
    Array, BinaryArray, FixedSizeBinaryArray, Int8Array, Int32Array, Int64Array, RecordBatch,
};
use novarocks_connector_api::connector::write_stack::{
    ROOT_WRITE_RESULT_PREFIX_COLUMNS, RootRowKind, RootWriteResultSchema,
};
use novarocks_result_render::{RenderTurn, RenderTurnStatus};
use novarocks_result_types::DeleteVerificationCounts;
use novarocks_rpc_codec::root_write_commit_codec::{
    DELETE_VERIFICATION_PAYLOAD_BYTES, WRITE_COMMIT_HEADER_BYTES, WriteCommitCodecError,
    WriteCommitRecordHeader, WriteCommitTotals, kind_from_wire,
};
pub const WRITE_COMMIT_TURN_BYTES: usize = 64 * 1024;
pub const WRITE_COMMIT_TURN_WORK: usize = 1024;

pub struct WriteCommitEncoder {
    batch: RecordBatch,
    row: usize,
    ordinal: usize,
    offset: usize,
    totals: WriteCommitTotals,
    failed: bool,
}

impl WriteCommitEncoder {
    pub fn try_new(
        batch: RecordBatch,
        totals: WriteCommitTotals,
    ) -> Result<Self, WriteCommitCodecError> {
        let width = batch
            .num_columns()
            .checked_sub(ROOT_WRITE_RESULT_PREFIX_COLUMNS)
            .ok_or(WriteCommitCodecError::Schema)?;
        let concrete = |index| batch.column(index).as_any();
        if !RootWriteResultSchema::new(width).matches_arrow_schema(batch.schema_ref())
            || !concrete(0).is::<Int8Array>()
            || !concrete(1).is::<Int32Array>()
            || !concrete(2).is::<Int64Array>()
            || !concrete(3).is::<BinaryArray>()
            || !(4..7).all(|i| concrete(i).is::<Int64Array>())
            || !concrete(7).is::<FixedSizeBinaryArray>()
            || !(ROOT_WRITE_RESULT_PREFIX_COLUMNS..batch.num_columns())
                .all(|i| concrete(i).is::<BinaryArray>())
        {
            return Err(WriteCommitCodecError::Schema);
        }
        Ok(Self {
            batch,
            row: 0,
            ordinal: 0,
            offset: 0,
            totals,
            failed: false,
        })
    }
    pub const fn totals(&self) -> WriteCommitTotals {
        self.totals
    }

    pub fn step(&mut self, output: &mut [u8]) -> Result<RenderTurn, WriteCommitCodecError> {
        if self.failed {
            return Err(WriteCommitCodecError::Failed);
        }
        let result = self.advance(output);
        self.failed = result.is_err();
        result
    }

    fn advance(&mut self, output: &mut [u8]) -> Result<RenderTurn, WriteCommitCodecError> {
        let mut turn = RenderTurn {
            emitted_bytes: 0,
            examined_bytes: 0,
            visited_cells: 0,
            completed_rows: 0,
            status: RenderTurnStatus::Yielded,
        };
        let c = columns(&self.batch);
        while self.row < self.batch.num_rows() {
            // The prefix is checked once on entry to a row. Charge each
            // continuation for its offsets or fixed payload and one copy.
            let start = self.ordinal == 0 && self.offset == 0;
            let work = if start {
                ROOT_WRITE_RESULT_PREFIX_COLUMNS + 1
            } else {
                1
            };
            const ACCESS: usize = DELETE_VERIFICATION_PAYLOAD_BYTES + size_of::<i32>() + 1;
            if WRITE_COMMIT_TURN_WORK - turn.visited_cells < work
                || WRITE_COMMIT_TURN_BYTES - turn.examined_bytes <= ACCESS
            {
                break;
            }
            turn.visited_cells += work;
            turn.examined_bytes += ACCESS;
            let row = self.row;
            let kind = kind_from_wire(c.kinds.value(row))?;
            if start {
                validate_shape(&c, row, kind)?;
            }
            let verification;
            let (header, payload) = match kind {
                RootRowKind::RowCount => (
                    WriteCommitRecordHeader::row_count_record(c.counts.value(row))?,
                    &[][..],
                ),
                RootRowKind::PreparedFragment => {
                    let bytes = c.fragments.value(row);
                    (
                        WriteCommitRecordHeader::fragment(c.targets.value(row), bytes.len())?,
                        bytes,
                    )
                }
                RootRowKind::DeleteVerification => {
                    verification = verification_payload(&c, row)?;
                    (
                        WriteCommitRecordHeader::delete_verification()?,
                        verification.as_slice(),
                    )
                }
                RootRowKind::ArtifactDraft => {
                    let Some(column) = c.statistics.get(self.ordinal) else {
                        return Err(WriteCommitCodecError::Shape);
                    };
                    if column.is_null(row) {
                        advance_column(&mut self.row, &mut self.ordinal, c.statistics.len());
                        continue;
                    }
                    let bytes = column
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .unwrap()
                        .value(row);
                    (
                        WriteCommitRecordHeader::artifact(
                            c.targets.value(row),
                            self.ordinal,
                            bytes.len(),
                        )?,
                        bytes,
                    )
                }
            };
            let next = self.totals.checked_add(header)?;
            if turn.emitted_bytes == output.len() {
                turn.status = RenderTurnStatus::NeedsOutput;
                break;
            }
            let bytes;
            let source = if self.offset < WRITE_COMMIT_HEADER_BYTES {
                bytes = header.bytes();
                &bytes[self.offset..]
            } else {
                &payload[self.offset - WRITE_COMMIT_HEADER_BYTES..]
            };
            let count = source
                .len()
                .min(output.len() - turn.emitted_bytes)
                .min(WRITE_COMMIT_TURN_BYTES - turn.examined_bytes);
            output[turn.emitted_bytes..turn.emitted_bytes + count]
                .copy_from_slice(&source[..count]);
            turn.emitted_bytes += count;
            turn.examined_bytes += count;
            self.offset += count;
            if self.offset == header.record_bytes() {
                turn.completed_rows += 1;
                self.totals = next;
                self.offset = 0;
                advance_column(
                    &mut self.row,
                    &mut self.ordinal,
                    if kind == RootRowKind::ArtifactDraft {
                        c.statistics.len()
                    } else {
                        1
                    },
                );
            }
        }
        if self.row == self.batch.num_rows() {
            turn.status = RenderTurnStatus::InputComplete;
        }
        Ok(turn)
    }
}
fn advance_column(row: &mut usize, ordinal: &mut usize, width: usize) {
    *ordinal += 1;
    if *ordinal == width {
        *row += 1;
        *ordinal = 0;
    }
}

struct Columns<'a> {
    kinds: &'a Int8Array,
    targets: &'a Int32Array,
    counts: &'a Int64Array,
    fragments: &'a BinaryArray,
    requested: &'a Int64Array,
    matched: &'a Int64Array,
    insufficient_keys: &'a Int64Array,
    fingerprint: &'a FixedSizeBinaryArray,
    statistics: &'a [arrow::array::ArrayRef],
}
fn columns(batch: &RecordBatch) -> Columns<'_> {
    fn exact<T: 'static>(array: &dyn Array) -> &T {
        array
            .as_any()
            .downcast_ref::<T>()
            .expect("write commit carriers are checked at construction")
    }

    Columns {
        kinds: exact(batch.column(0).as_ref()),
        targets: exact(batch.column(1).as_ref()),
        counts: exact(batch.column(2).as_ref()),
        fragments: exact(batch.column(3).as_ref()),
        requested: exact(batch.column(4).as_ref()),
        matched: exact(batch.column(5).as_ref()),
        insufficient_keys: exact(batch.column(6).as_ref()),
        fingerprint: exact(batch.column(7).as_ref()),
        statistics: &batch.columns()[ROOT_WRITE_RESULT_PREFIX_COLUMNS..],
    }
}

fn validate_shape(
    c: &Columns<'_>,
    row: usize,
    kind: RootRowKind,
) -> Result<(), WriteCommitCodecError> {
    let present = [
        !c.targets.is_null(row),
        !c.counts.is_null(row),
        !c.fragments.is_null(row),
        !c.requested.is_null(row),
        !c.matched.is_null(row),
        !c.insufficient_keys.is_null(row),
        !c.fingerprint.is_null(row),
    ];
    let expected = match kind {
        RootRowKind::DeleteVerification => [false, false, false, true, true, true, true],
        RootRowKind::RowCount => [false, true, false, false, false, false, false],
        RootRowKind::PreparedFragment => [true, false, true, false, false, false, false],
        RootRowKind::ArtifactDraft => [true, false, false, false, false, false, false],
    };
    if c.kinds.is_null(row) || present != expected {
        return Err(WriteCommitCodecError::Shape);
    }
    Ok(())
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
