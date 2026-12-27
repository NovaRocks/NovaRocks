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
//! Each aggregate row has one Binary column per manifest entry. The
//! encoder borrows each body in place and resumes at a byte offset within
//! its record. Only fully emitted records contribute to the End frame.

use arrow::array::{Array, BinaryArray, RecordBatch};
use arrow::datatypes::DataType;
use novarocks_rpc_codec::root_statistics_codec::{
    STATISTICS_HEADER_BYTES, StatisticsArtifactHeader, StatisticsCodecError, StatisticsCodecTotals,
};
pub const STATISTICS_TURN_BYTES: usize = 64 * 1024;
pub const STATISTICS_TURN_WORK: usize = 1024;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsCodecStatus {
    Yielded,
    NeedsOutput,
    InputComplete,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatisticsCodecTurn {
    pub emitted_bytes: usize,
    /// Offset reads and emitted bytes together obey the 64KiB CPU-byte bound.
    pub examined_bytes: usize,
    /// Each copy consumes one work unit, including a header-only record.
    pub work: usize,
    pub completed_rows: u64,
    pub status: StatisticsCodecStatus,
}

pub struct StatisticsArtifactEncoder {
    batch: Option<RecordBatch>,
    row: usize,
    column: usize,
    offset: usize,
    totals: StatisticsCodecTotals,
    failed: bool,
}
impl StatisticsArtifactEncoder {
    pub fn try_new(
        batch: RecordBatch,
        totals: StatisticsCodecTotals,
    ) -> Result<Self, StatisticsCodecError> {
        if batch.num_columns() == 0
            || batch.columns().iter().any(|column| {
                column.data_type() != &DataType::Binary || !column.as_any().is::<BinaryArray>()
            })
        {
            return Err(StatisticsCodecError::Schema);
        }
        Ok(Self {
            batch: Some(batch),
            row: 0,
            column: 0,
            offset: 0,
            totals,
            failed: false,
        })
    }

    pub const fn totals(&self) -> StatisticsCodecTotals {
        self.totals
    }
    pub fn cancel(&mut self) {
        drop(self.batch.take());
    }

    pub fn step(&mut self, output: &mut [u8]) -> Result<StatisticsCodecTurn, StatisticsCodecError> {
        if self.batch.is_none() {
            return Err(StatisticsCodecError::Cancelled);
        }
        if self.failed {
            return Err(StatisticsCodecError::Failed);
        }
        let result = self.advance(output);
        self.failed = result.is_err();
        result
    }

    fn advance(&mut self, output: &mut [u8]) -> Result<StatisticsCodecTurn, StatisticsCodecError> {
        let batch = self.batch.as_ref().unwrap();
        let mut turn = StatisticsCodecTurn {
            emitted_bytes: 0,
            examined_bytes: 0,
            work: 0,
            completed_rows: 0,
            status: StatisticsCodecStatus::Yielded,
        };
        while self.row < batch.num_rows() {
            if turn.emitted_bytes == output.len() {
                turn.status = StatisticsCodecStatus::NeedsOutput;
                break;
            }
            // Two Binary offsets and a possible validity byte.
            const ACCESS: usize = 2 * size_of::<i32>() + 1;
            if turn.work == STATISTICS_TURN_WORK
                || STATISTICS_TURN_BYTES - turn.examined_bytes <= ACCESS
            {
                break;
            }
            turn.work += 1;
            turn.examined_bytes += ACCESS;
            let array = batch
                .column(self.column)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            if array.is_null(self.row) {
                return Err(StatisticsCodecError::NullValue);
            }
            let body = array.value(self.row);
            let header = StatisticsArtifactHeader::try_new(self.column, body.len())?;
            let next = self.totals.checked_add(header)?;
            let bytes;
            let source = if self.offset < STATISTICS_HEADER_BYTES {
                bytes = header.bytes();
                &bytes[self.offset..]
            } else {
                &body[self.offset - STATISTICS_HEADER_BYTES..]
            };
            let count = source
                .len()
                .min(output.len() - turn.emitted_bytes)
                .min(STATISTICS_TURN_BYTES - turn.examined_bytes);
            output[turn.emitted_bytes..turn.emitted_bytes + count]
                .copy_from_slice(&source[..count]);
            turn.emitted_bytes += count;
            turn.examined_bytes += count;
            self.offset += count;
            if self.offset == header.record_bytes() {
                self.totals = next;
                turn.completed_rows += 1;
                self.offset = 0;
                self.column += 1;
                if self.column == batch.num_columns() {
                    self.row += 1;
                    self.column = 0;
                }
            }
        }
        if self.row == batch.num_rows() {
            turn.status = StatisticsCodecStatus::InputComplete;
        }
        Ok(turn)
    }
}
