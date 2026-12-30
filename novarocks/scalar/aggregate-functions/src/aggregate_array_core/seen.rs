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

//! First occurrences of one ordinary ARRAY_AGG DISTINCT group. An input value
//! is hashed and compared where it lies, so a repeated value is never copied.

use super::{PreparedAggregateJsonKey, Rows, Scalar, failure};
use arrow_array::{Array, ArrayRef, LargeBinaryArray};
use hashbrown::raw::RawTable;
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarStateAllocator;
use novarocks_functions::kernel_input::{EvaluationCheckpoints, logical_is_null};
use novarocks_scalar_types::KeyComparison;
use novarocks_value_arrays::{
    ValueError, ValueFailure,
    hash_eq::{BoundKeyArray, KeyRows, PreparedKeyOperations},
};

/// How one DISTINCT call decides that two arguments are the same value.
#[derive(Debug)]
pub(crate) enum DistinctValues {
    Typed(PreparedKeyOperations),
    /// JSON is matched by canonical bytes but emits its first actual value.
    Json,
}

pub(crate) struct BoundValues<'a> {
    array: &'a ArrayRef,
    reader: Reader<'a>,
}

enum Reader<'a> {
    Typed(&'a PreparedKeyOperations, BoundKeyArray<'a>),
    Json(&'a LargeBinaryArray),
}

impl DistinctValues {
    pub(crate) fn bind<'a>(
        &'a self,
        array: &'a ArrayRef,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<BoundValues<'a>, KernelFailure> {
        let reader = match self {
            Self::Typed(operations) => Reader::Typed(
                operations,
                operations
                    .bind_observed(array, KeyRows::All, &mut |units| work.advance(units))
                    .map_err(value_failure)?,
            ),
            Self::Json => Reader::Json(array.as_any().downcast_ref().ok_or_else(|| {
                failure::contract("ARRAY_AGG DISTINCT JSON carrier is not LargeBinary")
            })?),
        };
        Ok(BoundValues { array, reader })
    }
}

fn value_failure(cause: ValueFailure<KernelFailure>) -> KernelFailure {
    match cause {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(cause) => KernelFailure::from_domain(cause),
    }
}

/// A value the group has not seen. Its index slot is already reserved.
pub(super) enum Occurrence {
    Null,
    Value(u64),
    Json(PreparedAggregateJsonKey),
}

/// Positions into the state's own rows. They stay valid while the rows grow.
pub(super) struct SeenValues {
    null: bool,
    values: RawTable<(u64, usize), HostAggregateAllocator>,
    json: RawTable<PreparedAggregateJsonKey, HostAggregateAllocator>,
    json_bytes: usize,
}

impl std::fmt::Debug for SeenValues {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeenValues")
            .field("null", &self.null)
            .field("values", &self.values.len())
            .field("json", &self.json.len())
            .finish_non_exhaustive()
    }
}

impl SeenValues {
    pub(super) fn new(allocator: HostAggregateAllocator) -> Self {
        Self {
            null: false,
            values: RawTable::new_in(allocator.clone()),
            json: RawTable::new_in(allocator),
            json_bytes: 0,
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.values.len() + self.json.len() + usize::from(self.null)
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.values.allocation_info().1.size()
            + self.json.allocation_info().1.size()
            + self.json_bytes
    }

    /// `None` means an equal value is already held by `rows`.
    pub(super) fn admit(
        &mut self,
        input: &BoundValues<'_>,
        row: usize,
        rows: &Rows,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Occurrence>, KernelFailure> {
        if logical_is_null(input.array.as_ref(), row, 1, work)? {
            return Ok((!self.null).then_some(Occurrence::Null));
        }
        match &input.reader {
            Reader::Typed(operations, values) => {
                let hash = operations
                    .hash_observed(values, row, &mut |units| work.advance(units))
                    .map_err(value_failure)?;
                self.admit_hashed(hash, (operations, values, row), rows, work)
            }
            Reader::Json(values) => self.admit_json(values.value(row), work),
        }
    }

    // The hash only narrows the search. Values sharing one are still compared
    // in full, and an interrupted comparison is not a miss.
    pub(super) fn admit_hashed(
        &mut self,
        hash: u64,
        (operations, values, row): (&PreparedKeyOperations, &BoundKeyArray<'_>, usize),
        rows: &Rows,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Occurrence>, KernelFailure> {
        let allocator = self.values.allocator().clone();
        let mut same = |saved: &Scalar| {
            let result = operations
                .compare_input_with_retained(values, row, saved, &allocator, &mut |units| {
                    work.advance(units)
                })
                .map_err(|cause| match cause {
                    ValueFailure::Value(ValueError::Allocator { source, .. }) => allocator
                        .scalar_allocation_error("reserve ARRAY_AGG DISTINCT comparison", source),
                    cause => value_failure(cause),
                })?;
            match result {
                KeyComparison::True => Ok(true),
                KeyComparison::False => Ok(false),
                _ => Err(failure::contract(
                    "ARRAY_AGG DISTINCT value identity was not total",
                )),
            }
        };
        let mut refusal = None;
        let seen = self
            .values
            .get(hash, |&(saved_hash, index)| {
                if refusal.is_some() || saved_hash != hash {
                    return false;
                }
                rows.row(index)[0]
                    .as_ref()
                    .ok_or_else(|| failure::contract("ARRAY_AGG DISTINCT index names a NULL row"))
                    .and_then(&mut same)
                    .unwrap_or_else(|cause| {
                        refusal = Some(cause);
                        false
                    })
            })
            .is_some();
        if let Some(cause) = refusal {
            return Err(cause);
        }
        if seen {
            return Ok(None);
        }
        allocator.try_reserve_operation("reserve ARRAY_AGG DISTINCT index", || {
            self.values.try_reserve(1, |entry| entry.0)
        })?;
        Ok(Some(Occurrence::Value(hash)))
    }

    fn admit_json(
        &mut self,
        value: &[u8],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Occurrence>, KernelFailure> {
        work.flush()?;
        let allocator = self.json.allocator().clone();
        let control = work.control();
        let key = PreparedAggregateJsonKey::prepare(value, &allocator, control)?;
        let mut refusal = None;
        let seen = self
            .json
            .get(key.hash, |entry| {
                refusal.is_none()
                    && key.equals(entry, control).unwrap_or_else(|cause| {
                        refusal = Some(cause);
                        false
                    })
            })
            .is_some();
        if let Some(cause) = refusal {
            return Err(cause);
        }
        if seen {
            return Ok(None);
        }
        allocator.try_reserve_operation("reserve ARRAY_AGG DISTINCT JSON key", || {
            self.json.try_reserve(1, |entry| entry.hash)
        })?;
        Ok(Some(Occurrence::Json(key)))
    }

    /// Record a value whose row now exists. Its slot was reserved on admission.
    pub(super) fn record(&mut self, occurrence: Occurrence, row: usize) {
        match occurrence {
            Occurrence::Null => self.null = true,
            Occurrence::Value(hash) => {
                self.values.insert(hash, (hash, row), |entry| entry.0);
            }
            Occurrence::Json(key) => {
                self.json_bytes += key.retained_bytes();
                self.json.insert(key.hash, key, |entry| entry.hash);
            }
        }
    }
}
