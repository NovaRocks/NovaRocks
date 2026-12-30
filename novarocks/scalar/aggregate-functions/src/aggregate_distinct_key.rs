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
//! Canonical, self-delimiting keys for aggregate DISTINCT inputs.
//! Only the key owns bytes. The contributing value stays in its original row.

use allocator_api2::vec::Vec as HostVec;
use arrow_array::ArrayRef;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarStateAllocator;
use novarocks_functions::json_canonical::normalize_json_key_in;
use novarocks_functions::kernel_control::{compile_failure, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use novarocks_scalar_types::{CompileCheckpoints, KeyRelation};
use novarocks_value_arrays::{
    ValueError, ValueFailure,
    hash_eq::{BoundKeyArray, KeyPreparationFailure, KeyRows, PreparedKeyOperations},
};
use std::hash::{DefaultHasher, Hasher};

mod set;
pub(super) use set::DistinctKeys;

pub(super) type Bytes = HostVec<u8, HostAggregateAllocator>;
const BLOCK: usize = 4096;

pub(super) fn hash(
    bytes: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<u64, KernelFailure> {
    let mut hasher = DefaultHasher::new();
    for block in bytes.chunks(BLOCK) {
        work.advance(block.len())?;
        hasher.write(block);
    }
    Ok(hasher.finish())
}

pub(super) fn equal(
    left: &[u8],
    right: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<bool, KernelFailure> {
    if left.len() != right.len() {
        return Ok(false);
    }
    for (a, b) in left.chunks(BLOCK).zip(right.chunks(BLOCK)) {
        work.advance(a.len())?;
        if a != b {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn prepare(
    input: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PreparedKeyOperations, KernelFailure> {
    PreparedKeyOperations::prepare_collection_key_observed(
        input,
        KeyRelation::Identical,
        &mut |_| work.step(),
    )
    .map_err(|error| match error {
        KeyPreparationFailure::Caller(cause) => compile_failure(cause),
        KeyPreparationFailure::Unsupported(_) => {
            invalid("DISTINCT aggregate requires a comparable argument")
        }
    })
}

fn extend(key: &mut Bytes, bytes: &[u8]) -> Result<(), KernelFailure> {
    let allocator = key.allocator().clone();
    allocator.try_reserve_operation("reserve aggregate DISTINCT key", || {
        key.try_reserve(bytes.len())
    })?;
    key.extend_from_slice(bytes);
    Ok(())
}

pub(super) struct Bound<'a> {
    operations: &'a PreparedKeyOperations,
    values: BoundKeyArray<'a>,
}

impl<'a> Bound<'a> {
    pub(super) fn bind(
        operations: &'a PreparedKeyOperations,
        array: &'a ArrayRef,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        // Bind the carrier once. Only rows reached by the selected update
        // or current frame are ever read, including for constant pools.
        let values = operations
            .bind_observed(array, KeyRows::All, &mut |units| work.advance(units))
            .map_err(|error| match error {
                ValueFailure::Caller(cause) => cause,
                ValueFailure::Value(value) => KernelFailure::from_domain(value),
            })?;
        Ok(Self { operations, values })
    }

    pub(super) fn append(
        &self,
        key: &mut Bytes,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        let allocator = key.allocator().clone();
        self.write(&allocator, row, work, control, &mut |bytes| {
            extend(key, bytes)
        })
    }

    /// Emit one key in pieces. False means the value never matches another.
    fn write(
        &self,
        allocator: &HostAggregateAllocator,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
        emit: &mut dyn FnMut(&[u8]) -> Result<(), KernelFailure>,
    ) -> Result<bool, KernelFailure> {
        let key_error = |failure| match failure {
            ValueFailure::Caller(cause) => cause,
            ValueFailure::Value(value @ ValueError::Allocator { .. }) => allocator
                .take_recorded_failure()
                .unwrap_or_else(|| KernelFailure::from_domain(value)),
            ValueFailure::Value(value) => KernelFailure::from_domain(value),
        };
        let mut observe = |units| work.advance(units);
        let matchable = self
            .operations
            .write_key_with_json_and_variant(
                (&self.values, row),
                allocator,
                &mut observe,
                &mut |input, emit| {
                    let normalized =
                        normalize_json_key_in(input.bytes(), allocator.clone(), control)
                            .map_err(ValueFailure::Caller)?;
                    emit(normalized.as_bytes())
                },
                &mut |value, work, emit| {
                    novarocks_functions::variant_value::relation::write_key_parts_in(
                        value, allocator, work, emit,
                    )
                },
                &mut |bytes| emit(bytes).map_err(ValueFailure::Caller),
            )
            .map_err(key_error)?;
        Ok(matchable)
    }
}
