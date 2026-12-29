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

//! Deliver one EXPLAIN document with its exact SQL character declaration.

use super::local_owned::{local_error, local_work_error};
use super::{LocalResultBuffer, LocalResultProducer, OwnedLocalResult};
use crate::session_error::QueryServiceError;
use crate::statement_error::StatementError;
use arrow::array::StringArray;
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::DataType;
use novarocks_coordination::delivery::ResultField;
use novarocks_scalar_types::{
    CharacterKind, CharacterType, FunctionValueType, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use std::{alloc::Layout, sync::Arc};

const NAME: &str = "Query Plan";

impl LocalResultProducer {
    pub(crate) fn plan_cell(self, body: String) -> Result<OwnedLocalResult, QueryServiceError> {
        let mut backing = self.reserve_result_layout(&[(NAME, Layout::new::<StringArray>())])?;
        // Arrow adopts the complete UTF-8 allocation, including its spare capacity.
        backing
            .try_grow(
                u64::try_from(body.capacity())
                    .map_err(|_| local_work_error(StatementError::ArithmeticOverflow))?,
            )
            .map_err(|error| local_work_error(error.into()))?;
        let field = plan_field(body.chars().count())?;
        let end = i32::try_from(body.len())
            .map_err(|_| local_error("Query plan exceeds the local UTF-8 offset range"))?;
        let mut offsets = LocalResultBuffer::<i32>::new();
        offsets.reserve_exact(&self, 2)?;
        offsets.extend(&self, &[0, end])?;
        let array = StringArray::try_new(
            OffsetBuffer::new(ScalarBuffer::from(offsets.into_arrow(&self)?)),
            Buffer::from_vec(body.into_bytes()),
            None,
        )
        .map_err(|error| local_error(error.to_string()))?;
        self.finish_arrays(vec![field], vec![Arc::new(array)], backing)
    }
}

fn plan_field(width: usize) -> Result<ResultField, QueryServiceError> {
    let character = u32::try_from(width)
        .ok()
        .and_then(|length| CharacterType::new(CharacterKind::Varchar, length))
        .ok_or_else(|| local_error("Query plan exceeds VARCHAR width"))?;
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(
        ValueKind::BoundedCharacter(character),
        false,
        storage.clone(),
    )
    .map_err(|error| local_error(error.to_string()))?;
    let layout = ValueLayout::try_from_normalized_arrow(DataType::Utf8, storage)
        .map_err(|error| local_error(error.to_string()))?;
    let ty = FunctionValueType::try_from_value(value, layout)
        .map_err(|error| local_error(error.to_string()))?;
    Ok(ResultField::new(NAME, ty))
}

#[cfg(test)]
mod tests;
