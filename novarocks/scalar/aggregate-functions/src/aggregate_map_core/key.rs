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

use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_scalar::{
    ScalarStateAllocator, ScalarWork, TrackedAggScalarValue,
};
use novarocks_scalar_types::{FunctionValueType, KeyComparison, KeyRelation, UnsupportedKeyType};
use novarocks_value_arrays::{
    ValueError, ValueFailure,
    hash_eq::{KeyPreparationFailure, PreparedKeyOperations},
};

/// Complete original K. An unsupported reader is reported at the first
/// admitted key, so root-NULL/empty groups keep the ordinary aggregate policy.
#[derive(Clone, Debug)]
pub(crate) struct KeyIdentity(Result<PreparedKeyOperations, UnsupportedKeyType>);

impl KeyIdentity {
    pub(crate) fn prepare<E>(
        declaration: &FunctionValueType,
        work: &mut novarocks_value_arrays::control::Work<'_, E>,
    ) -> Result<Self, E> {
        Ok(Self(
            match PreparedKeyOperations::prepare_observed(declaration, KeyRelation::Identical, work)
            {
                Ok(key) => Ok(key),
                Err(KeyPreparationFailure::Unsupported(cause)) => Err(cause),
                Err(KeyPreparationFailure::Caller(cause)) => return Err(cause),
            },
        ))
    }

    pub(super) fn hash<A: ScalarStateAllocator>(
        &self,
        key: &TrackedAggScalarValue<A>,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<u64, KernelFailure> {
        let operation = self
            .0
            .as_ref()
            .map_err(|cause| super::failure::key_type(*cause))?;
        operation
            .hash_retained_observed(key, &mut |count| observe(work, count))
            .map_err(|cause| match cause {
                ValueFailure::Caller(cause) => cause,
                ValueFailure::Value(cause) => KernelFailure::from_domain(cause),
            })
    }

    pub(super) fn matches<A: ScalarStateAllocator>(
        &self,
        left: &TrackedAggScalarValue<A>,
        right: &TrackedAggScalarValue<A>,
        allocator: &A,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<bool, KernelFailure> {
        let operation = self
            .0
            .as_ref()
            .map_err(|cause| super::failure::key_type(*cause))?;
        let result = operation
            .compare_retained_in_observed(left, right, allocator, &mut |count| observe(work, count))
            .map_err(|cause| match cause {
                ValueFailure::Caller(cause) => cause,
                ValueFailure::Value(ValueError::Allocator { source, .. }) => {
                    allocator.scalar_allocation_error("reserve map_agg key comparison", source)
                }
                ValueFailure::Value(cause) => KernelFailure::from_domain(cause),
            })?;
        match result {
            KeyComparison::True => Ok(true),
            KeyComparison::False => Ok(false),
            _ => Err(super::failure::contract(
                "map_agg key identity was not total",
            )),
        }
    }
}

fn observe(work: &mut ScalarWork<'_, '_>, count: usize) -> Result<(), KernelFailure> {
    for _ in 0..count {
        work.step()?;
    }
    Ok(())
}
