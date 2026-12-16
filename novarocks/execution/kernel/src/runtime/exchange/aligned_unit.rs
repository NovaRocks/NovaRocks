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

//! Independent IPC-aligned storage for one received Exchange Unit.
use super::{ExchangeFailure, failure};
use arrow::buffer::{Buffer, MutableBuffer};
use novarocks_arrow_batch_codec::{BatchRecipe, UNIT_IPC_ALIGNMENT, unit_alignment_prefix};
use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};

fn aligned_layout(
    wire_bytes: usize,
    recipe: &BatchRecipe,
) -> Result<(usize, usize), ExchangeFailure> {
    let prefix = unit_alignment_prefix(recipe);
    let capacity = wire_bytes
        .checked_add(prefix)
        .and_then(|len| {
            len.max(ATTRIBUTION_THRESHOLD_BYTES)
                .checked_next_multiple_of(UNIT_IPC_ALIGNMENT)
        })
        .filter(|bytes| *bytes <= isize::MAX as usize - ATTRIBUTION_TOKEN_BYTES)
        .ok_or_else(|| failure::contract("exchange wire allocation size is not representable"))?;
    Ok((prefix, capacity))
}

/// Each IPC slice keeps the allocation alive independently of receive credit.
pub(crate) struct AlignedExchangeUnit(Buffer);

impl AlignedExchangeUnit {
    pub(crate) fn copy_from(
        bytes: &[u8],
        recipe: &super::ExchangeRecipe,
    ) -> Result<Self, ExchangeFailure> {
        let (prefix, capacity) = aligned_layout(bytes.len(), &recipe.value)?;
        let mut allocation = MutableBuffer::try_with_capacity(capacity).map_err(|cause| {
            failure::arrow(
                failure::ArrowOperation::Decode,
                arrow::error::ArrowError::MemoryError(cause.to_string()),
            )
        })?;
        if !allocation
            .as_ptr()
            .addr()
            .is_multiple_of(UNIT_IPC_ALIGNMENT)
        {
            return Err(failure::contract(
                "exchange wire allocation is not IPC aligned",
            ));
        }
        allocation.resize(prefix, 0);
        allocation.extend_from_slice(bytes);
        Ok(Self(Buffer::from(allocation).slice(prefix)))
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }

    pub(super) fn buffer(&self) -> Buffer {
        self.0.clone()
    }
}
