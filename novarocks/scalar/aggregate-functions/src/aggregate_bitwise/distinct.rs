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
//! One complete grouping key per actual argument, independent of the checksum.
//! The same equality set is used for a group and for a live window frame.

use super::*;
use allocator_api2::{boxed::Box as HostBox, vec::Vec as HostVec};
use hashbrown::raw::RawTable;
use novarocks_functions::aggregate_scalar::ScalarStateAllocator;
use novarocks_functions::json_canonical::normalize_json_key_in;
use novarocks_scalar_types::KeyRelation;
use novarocks_value_arrays::{
    ValueError, ValueFailure,
    hash_eq::{BoundKeyArray, KeyPreparationFailure, KeyRows},
};
use std::hash::{DefaultHasher, Hasher};

struct Entry {
    hash: u64,
    bytes: HostVec<u8, HostAggregateAllocator>,
}

// Keep the table entirely out of ordinary groups. Its backing allocation
// and owned key capacities must remain observable even after an error.
pub(super) struct KeySet {
    table: RawTable<Entry, HostAggregateAllocator>,
    key_bytes: usize,
}

pub(super) type Keys = HostBox<KeySet, HostAggregateAllocator>;

pub(super) fn new(allocator: &HostAggregateAllocator) -> Result<Keys, KernelFailure> {
    HostBox::try_new_in(
        KeySet {
            table: RawTable::new_in(allocator.clone()),
            key_bytes: 0,
        },
        allocator.clone(),
    )
    .map_err(|_| allocator.take_failure())
}

impl KeySet {
    pub(super) fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.table.allocation_info().1.size() + self.key_bytes
    }

    pub(super) fn clear(
        &mut self,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.key_bytes = 0;
        for _ in self.table.drain() {
            work.step()?;
        }
        Ok(())
    }

    fn insert(
        &mut self,
        bytes: HostVec<u8, HostAggregateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        const BLOCK: usize = 4096;
        let mut hasher = DefaultHasher::new();
        for block in bytes.chunks(BLOCK) {
            work.advance(block.len())?;
            hasher.write(block);
        }
        let hash = hasher.finish();
        let mut refusal = None;
        let duplicate = self
            .table
            .get(hash, |entry| {
                if refusal.is_some() || entry.hash != hash || entry.bytes.len() != bytes.len() {
                    return false;
                }
                for (actual, expected) in entry.bytes.chunks(BLOCK).zip(bytes.chunks(BLOCK)) {
                    if let Err(error) = work.advance(actual.len()) {
                        refusal = Some(error);
                        return false;
                    }
                    if actual != expected {
                        return false;
                    }
                }
                true
            })
            .is_some();
        if let Some(error) = refusal {
            return Err(error);
        }
        if duplicate {
            return Ok(false);
        }
        work.flush()?;
        self.table
            .allocator()
            .clone()
            .try_reserve_operation("reserve aggregate DISTINCT table", || {
                self.table.try_reserve(1, |entry| entry.hash)
            })?;
        work.flush()?;
        self.key_bytes += bytes.capacity();
        self.table
            .insert(hash, Entry { hash, bytes }, |entry| entry.hash);
        Ok(true)
    }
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

    pub(super) fn insert(
        &self,
        keys: &mut Keys,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        let allocator = keys.table.allocator();
        let key_error = |failure| match failure {
            ValueFailure::Caller(cause) => cause,
            ValueFailure::Value(value @ ValueError::Allocator { .. }) => allocator
                .take_recorded_failure()
                .unwrap_or_else(|| KernelFailure::from_domain(value)),
            ValueFailure::Value(value) => KernelFailure::from_domain(value),
        };
        let mut key = HostVec::new_in(allocator.clone());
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
                &mut |bytes| {
                    allocator
                        .try_reserve_operation("reserve aggregate DISTINCT key", || {
                            key.try_reserve(bytes.len())
                        })
                        .map_err(ValueFailure::Caller)?;
                    key.extend_from_slice(bytes);
                    Ok(())
                },
            )
            .map_err(key_error)?;
        if !matchable {
            // Every occurrence of a non-matchable key contributes independently.
            return Ok(true);
        }
        keys.insert(key, work)
    }
}
