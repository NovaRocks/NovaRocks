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

#[path = "approx_distinct_hash.rs"]
mod hash;
#[path = "approx_distinct_sketch.rs"]
mod sketch;

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{BinaryResultBuilder, ScalarWork};
use crate::kernel_control::invalid;
use crate::{
    AggregateKernelPhase, AggregateStateAllocator, FunctionArgument, FunctionBindingRequest,
    FunctionValueType, KernelFailure,
};
use arrow_array::{Array, BooleanArray};
use arrow_schema::DataType;
use hash::HashProfile;
use novarocks_constant_types::ConstantError;
use novarocks_scalar_types::{CompileCheckpoints, CompileControlError};
use sketch::Sketch;
use std::sync::Arc;
pub const UNKNOWN_STATE_FORMAT: &str = "unknown-v2";
pub const BOOLEAN_STATE_FORMAT: &str = "boolean-set-v2";
pub const HASH_STATE_FORMAT: &str = "hll-xxhash64-parameterized-v2";

pub const DEFAULT_ACCURACY: f64 = 0.023;
pub const DEFAULT_PRECISION: u8 = 11;
pub const MIN_ACCURACY: f64 = 0.004_062_5;
pub const MAX_ACCURACY: f64 = 0.26;

pub fn precision_for_accuracy(accuracy: f64) -> Option<u8> {
    if !(MIN_ACCURACY..=MAX_ACCURACY).contains(&accuracy) {
        return None;
    }
    let buckets = (1.0816 / (accuracy * accuracy)).ceil() as u32;
    Some(buckets.next_power_of_two().trailing_zeros() as u8)
}

/// SQL/physical phase eligibility consumes the exact original static input.
/// Invalid or NULL accuracy leaves the row-domain decision to Single.
// Design: ADR-0275 (docs/adr/ADR-0275-approximate-distinct-freezes-precision-for-split.md)
pub fn fixed_distinct_precision(
    logical_arity: usize,
    accuracy: Option<&FunctionArgument>,
) -> Result<Option<u8>, ConstantError> {
    match (logical_arity, accuracy) {
        (1, None) => Ok(Some(DEFAULT_PRECISION)),
        (
            2,
            Some(FunctionArgument::Value {
                value_type,
                constant: Some(value),
            }),
        ) if value_type.data_type() == &DataType::Float64 => Ok(value
            .try_f64_bits()?
            .and_then(|bits| precision_for_accuracy(f64::from_bits(bits)))),
        _ => Ok(None),
    }
}

pub fn precision_for_phase(
    request: FunctionBindingRequest<'_>,
    phase: AggregateKernelPhase,
) -> Result<Option<u8>, &'static str> {
    let precision =
        fixed_distinct_precision(request.logical_argument_count, request.arguments.get(1))
            .map_err(|_| "approx_distinct accuracy differs from its exact constant carrier")?;
    if phase != AggregateKernelPhase::Single && precision.is_none() {
        return Err("approx_distinct stages require fixed legal accuracy");
    }
    Ok(precision)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApproxProfile {
    Unknown,
    Boolean,
    Hash(HashProfile),
}

enum ApproxInput<'a> {
    Unknown,
    Boolean,
    Hash(&'a FunctionValueType),
}

impl<'a> ApproxInput<'a> {
    fn for_value(value: &'a FunctionValueType) -> Self {
        match value.data_type() {
            DataType::Null => Self::Unknown,
            DataType::Boolean => Self::Boolean,
            _ => Self::Hash(value),
        }
    }
}

impl ApproxProfile {
    pub fn admits(
        value: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, CompileControlError> {
        match ApproxInput::for_value(value) {
            ApproxInput::Unknown | ApproxInput::Boolean => {
                work.step()?;
                Ok(true)
            }
            ApproxInput::Hash(value) => HashProfile::admits(value, work),
        }
    }

    pub fn prepare(
        value: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<Self>, CompileControlError> {
        match ApproxInput::for_value(value) {
            ApproxInput::Unknown => {
                work.step()?;
                Ok(Some(Self::Unknown))
            }
            ApproxInput::Boolean => {
                work.step()?;
                Ok(Some(Self::Boolean))
            }
            ApproxInput::Hash(value) => {
                HashProfile::prepare_observed(value, work).map(|profile| profile.map(Self::Hash))
            }
        }
    }

    pub fn state_format(&self) -> &'static str {
        match self {
            Self::Unknown => UNKNOWN_STATE_FORMAT,
            Self::Boolean => BOOLEAN_STATE_FORMAT,
            Self::Hash(_) => HASH_STATE_FORMAT,
        }
    }

    fn new_state(&self) -> State {
        match self {
            Self::Unknown => State::Unknown,
            Self::Boolean => State::Boolean(0),
            Self::Hash(_) => State::Hash(None),
        }
    }
}

enum State {
    Unknown,
    Boolean(u8),
    Hash(Option<Sketch<HostAggregateAllocator>>),
    Failed,
}

pub struct ApproxDistinctState {
    allocator: HostAggregateAllocator,
    value: State,
}

impl ApproxDistinctState {
    pub fn is_failed(&self) -> bool {
        matches!(self.value, State::Failed)
    }
    pub fn is_unknown(&self) -> bool {
        matches!(self.value, State::Unknown)
    }
    pub fn mark_failed(&mut self) {
        self.value = State::Failed;
    }

    pub fn retained_bytes(&self) -> usize {
        self.allocator.metadata_bytes()
            + match &self.value {
                State::Hash(Some(sketch)) => sketch.retained_bytes(),
                _ => 0,
            }
    }
}

impl ApproxProfile {
    pub fn create_state(
        &self,
        allocator: Arc<dyn AggregateStateAllocator>,
    ) -> Result<ApproxDistinctState, KernelFailure> {
        Ok(ApproxDistinctState {
            allocator: HostAggregateAllocator::try_new(allocator)?,
            value: self.new_state(),
        })
    }

    pub fn add_non_null(
        &self,
        state: &mut ApproxDistinctState,
        array: &dyn Array,
        index: usize,
        work: &mut ScalarWork<'_, '_>,
        precision: impl FnOnce() -> Result<u8, KernelFailure>,
    ) -> Result<(), KernelFailure> {
        match (&mut state.value, self) {
            (State::Boolean(bits), ApproxProfile::Boolean) => {
                let array = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| invalid("approx_distinct BOOLEAN carrier mismatch"))?;
                *bits |= 1 << u8::from(array.value(index));
            }
            (State::Hash(current), ApproxProfile::Hash(profile)) => {
                if current.is_none() {
                    let precision = precision()?;
                    *current = Some(Sketch::new(precision, state.allocator.clone()));
                }
                let sketch = current
                    .as_mut()
                    .expect("first contribution establishes precision");
                let hash = profile.hash(array, index, work)?.ok_or_else(|| {
                    invalid("approx_distinct contribution contains an unexpected NULL")
                })?;
                sketch.add_hash(hash, work)?;
            }
            _ => {
                return Err(invalid(
                    "approx_distinct cannot update a foreign state profile",
                ));
            }
        }
        Ok(())
    }

    pub fn merge_state(
        &self,
        state: &mut ApproxDistinctState,
        payload: &[u8],
        arity: u8,
        precision: u8,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        match (&mut state.value, self) {
            (State::Unknown, ApproxProfile::Unknown) => {
                if payload == [b'N', b'U', 2, arity, precision] {
                    Ok(())
                } else {
                    Err(invalid("approx_distinct UNKNOWN state format mismatch"))
                }
            }
            (State::Boolean(bits), ApproxProfile::Boolean) => {
                *bits |= decode_boolean_state(payload, arity, precision)?;
                Ok(())
            }
            (State::Hash(current), ApproxProfile::Hash(profile)) => current
                .get_or_insert_with(|| Sketch::new(precision, state.allocator.clone()))
                .merge(payload, arity, profile.transport_profile(), work),
            (State::Failed, _) => Err(KernelFailure::InstanceFailed),
            _ => Err(invalid("approx_distinct has a foreign merge profile")),
        }
    }

    pub fn encode_state(
        &self,
        state: &ApproxDistinctState,
        arity: u8,
        precision: u8,
        output: &mut BinaryResultBuilder,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        match (&state.value, self) {
            (State::Unknown, ApproxProfile::Unknown) => {
                output.append_value([b'N', b'U', 2, arity, precision])?;
            }
            (State::Boolean(bits), ApproxProfile::Boolean) => {
                output.append_value([b'N', b'B', 2, arity, precision, *bits])?;
            }
            (State::Hash(current), ApproxProfile::Hash(profile)) => {
                let bytes = if let Some(sketch) = current {
                    sketch.encode(arity, profile.transport_profile(), work)?
                } else {
                    Sketch::new(precision, state.allocator.clone()).encode(
                        arity,
                        profile.transport_profile(),
                        work,
                    )?
                };
                work.flush()?;
                output.append_value(&bytes)?;
            }
            (State::Failed, _) => return Err(KernelFailure::InstanceFailed),
            _ => {
                return Err(invalid(
                    "approx_distinct has a foreign output state profile",
                ));
            }
        }
        Ok(())
    }

    pub fn maximum_encoded_bytes(&self, precision: u8) -> Option<usize> {
        match self {
            Self::Unknown => Some(5),
            Self::Boolean => Some(6),
            Self::Hash(profile) => {
                sketch::maximum_encoded_bytes(precision, profile.transport_profile().len())
            }
        }
    }

    pub fn estimate_encoded(
        &self,
        payload: &[u8],
        arity: u8,
        precision: u8,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<i64, KernelFailure> {
        match self {
            Self::Unknown if payload == [b'N', b'U', 2, arity, precision] => Ok(0),
            Self::Unknown => Err(invalid("approx_distinct UNKNOWN state format mismatch")),
            Self::Boolean => Ok(i64::from(
                decode_boolean_state(payload, arity, precision)?.count_ones(),
            )),
            Self::Hash(profile) => sketch::estimate_encoded(
                payload,
                arity,
                precision,
                profile.transport_profile(),
                work,
            ),
        }
    }

    pub fn estimate_state(
        &self,
        state: &ApproxDistinctState,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<i64, KernelFailure> {
        Ok(match (&state.value, self) {
            (State::Unknown, ApproxProfile::Unknown) => 0,
            (State::Boolean(bits), ApproxProfile::Boolean) => i64::from(bits.count_ones()),
            (State::Hash(Some(sketch)), ApproxProfile::Hash(_)) => sketch.estimate(work)?,
            (State::Hash(None), ApproxProfile::Hash(_)) => 0,
            (State::Failed, _) => return Err(KernelFailure::InstanceFailed),
            _ => {
                return Err(invalid(
                    "approx_distinct has a foreign output state profile",
                ));
            }
        })
    }
}

fn decode_boolean_state(payload: &[u8], arity: u8, precision: u8) -> Result<u8, KernelFailure> {
    let [b'N', b'B', 2, actual_arity, actual_precision, value] = payload else {
        return Err(invalid("approx_distinct BOOLEAN state format mismatch"));
    };
    if *actual_arity != arity || *actual_precision != precision || *value > 3 {
        return Err(invalid(
            "approx_distinct BOOLEAN state is invalid for this call",
        ));
    }
    Ok(*value)
}

#[cfg(test)]
#[path = "distinct_tests.rs"]
mod tests;
