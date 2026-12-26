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

//! UTF-8 result columns backed by the original Local or Internal producer.

use super::{
    LocalResultBuffer, LocalResultProducer,
    local_owned::{local_error, local_work_error},
};
use crate::session_error::QueryServiceError;
use crate::statement_error::StatementError;
use arrow::{
    array::StringArray,
    buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer},
};
use novarocks_query_results::ResultPayloadBytes;
use std::alloc::Layout;

/// Collects the declared UTF-8 values directly into paid Arrow backing.
pub struct LocalUtf8Column {
    values: LocalByteBlocks,
    offsets: LocalResultBuffer<i32>,
    validity: Option<LocalResultBuffer<u8>>,
    rows: usize,
    has_null: bool,
}

impl LocalUtf8Column {
    pub fn new(
        producer: &LocalResultProducer,
        rows: usize,
        nullable: bool,
    ) -> Result<Self, QueryServiceError> {
        let offset_count = rows
            .checked_add(1)
            .ok_or_else(|| local_work_error(StatementError::ArithmeticOverflow))?;
        let mut offsets = LocalResultBuffer::new();
        offsets.reserve_exact(producer, offset_count)?;
        offsets.extend(producer, &[0])?;
        let validity = if nullable {
            let mut validity = LocalResultBuffer::new();
            validity.reserve_exact(producer, rows.div_ceil(8))?;
            Some(validity)
        } else {
            None
        };
        Ok(Self {
            values: LocalByteBlocks::default(),
            offsets,
            validity,
            rows: 0,
            has_null: false,
        })
    }

    pub fn reserve_values(
        &mut self,
        producer: &LocalResultProducer,
        bytes: usize,
    ) -> Result<(), QueryServiceError> {
        self.values.reserve(producer, bytes, bytes)
    }

    pub fn push(
        &mut self,
        producer: &LocalResultProducer,
        value: Option<&str>,
    ) -> Result<(), QueryServiceError> {
        producer.check()?;
        if self.validity.is_none() && value.is_none() {
            return Err(local_error(
                "Local result contains NULL in a required column",
            ));
        }
        let bytes = value.map_or(&[][..], str::as_bytes);
        let offset = self
            .values
            .len()
            .checked_add(bytes.len())
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(|| local_error("Local UTF-8 offset overflows"))?;
        // Preflight every replacement before publishing any cell.
        self.offsets.reserve_for_growth(producer, 1)?;
        let new_byte = self.rows.is_multiple_of(8);
        if let Some(validity) = &mut self.validity
            && new_byte
        {
            validity.reserve_for_growth(producer, 1)?;
        }
        self.values.push(producer, bytes)?;
        self.offsets.append_prepared(&[offset]);
        if let Some(validity) = &mut self.validity {
            if new_byte {
                validity.append_prepared(&[0]);
            }
            if value.is_some() {
                *validity.last_mut().expect("current Local validity byte") |= 1 << (self.rows % 8);
            } else {
                self.has_null = true;
            }
        }
        self.rows += 1;
        Ok(())
    }

    pub fn finish(self, producer: &LocalResultProducer) -> Result<StringArray, QueryServiceError> {
        let nulls = if self.has_null {
            Some(NullBuffer::new(BooleanBuffer::new(
                self.validity
                    .expect("nullable Local column")
                    .into_arrow(producer)?,
                0,
                self.rows,
            )))
        } else {
            drop(self.validity);
            None
        };
        StringArray::try_new(
            OffsetBuffer::new(ScalarBuffer::from(self.offsets.into_arrow(producer)?)),
            self.values.into_arrow(producer)?,
            nulls,
        )
        .map_err(|error| local_error(error.to_string()))
    }
}

// The collector grows in blocks. A new block and a consolidated Arrow backing
// are both paid while the original blocks remain live.
const VALUE_BLOCK_BYTES: usize = 64 * 1024;

#[derive(Default)]
struct LocalByteBlocks {
    blocks: Vec<LocalResultBuffer<u8>>,
    directory: Option<ResultPayloadBytes>,
    len: usize,
}

impl LocalByteBlocks {
    fn len(&self) -> usize {
        self.len
    }

    fn reserve(
        &mut self,
        producer: &LocalResultProducer,
        needed: usize,
        preferred: usize,
    ) -> Result<(), QueryServiceError> {
        if needed == 0 {
            return Ok(());
        }
        if self
            .directory
            .as_ref()
            .is_some_and(|receipt| !producer.owns_backing(receipt))
        {
            return Err(local_error("Local byte blocks belong to another budget"));
        }
        if self
            .blocks
            .last()
            .is_some_and(|block| block.remaining_capacity() >= needed)
        {
            return Ok(());
        }
        if self.blocks.len() == self.blocks.capacity() {
            let capacity = self
                .blocks
                .capacity()
                .checked_mul(2)
                .ok_or_else(|| local_work_error(StatementError::ArithmeticOverflow))?
                .max(1);
            let layout = Layout::array::<LocalResultBuffer<u8>>(capacity)
                .map_err(|_| local_work_error(StatementError::ArithmeticOverflow))?;
            let next_receipt = producer.reserve(layout.size())?;
            let mut next = Vec::new();
            next.try_reserve_exact(capacity).map_err(|_| {
                local_work_error(StatementError::Capacity("Local block directory allocation"))
            })?;
            next.append(&mut self.blocks);
            self.blocks = next;
            self.directory = Some(next_receipt);
        }
        let mut block = LocalResultBuffer::new();
        if let Err(error) = block.reserve_exact(producer, preferred) {
            if preferred == needed
                || !matches!(
                    error
                        .failure_cause()
                        .and_then(|cause| cause.downcast_ref::<StatementError>()),
                    Some(StatementError::Capacity(_))
                )
            {
                return Err(error);
            }
            block.reserve_exact(producer, needed)?;
        }
        self.blocks.push(block);
        Ok(())
    }

    fn push(
        &mut self,
        producer: &LocalResultProducer,
        bytes: &[u8],
    ) -> Result<(), QueryServiceError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let len = self
            .len
            .checked_add(bytes.len())
            .ok_or_else(|| local_work_error(StatementError::ArithmeticOverflow))?;
        let preference = if self.blocks.is_empty() {
            8
        } else {
            VALUE_BLOCK_BYTES
        };
        self.reserve(producer, bytes.len(), preference.max(bytes.len()))?;
        self.blocks
            .last_mut()
            .expect("reserved Local value block")
            .append_prepared(bytes);
        self.len = len;
        Ok(())
    }

    fn into_arrow(
        self,
        producer: &LocalResultProducer,
    ) -> Result<arrow::buffer::Buffer, QueryServiceError> {
        let Self {
            mut blocks,
            directory,
            len,
        } = self;
        if blocks.len() == 1 {
            let block = blocks.pop().expect("one Local value block");
            drop((blocks, directory));
            return block.into_arrow(producer);
        }
        let mut consolidated = LocalResultBuffer::new();
        consolidated.reserve_exact(producer, len)?;
        for block in blocks {
            consolidated.append_prepared(block.as_slice());
        }
        drop(directory);
        consolidated.into_arrow(producer)
    }
}
