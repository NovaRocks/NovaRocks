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

use super::{KeyInput, PreparedKeyBatch, invariant, original};
use crate::{
    exec::hash_table::{
        allocation::AggregateVec,
        key_builder::{append_temporal_nullable_tracked_observed, group_key_component_len},
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use novarocks_functions::{
    allocation_failure::{AllocationOperationOwner, with_allocation_receipt},
    variant_value::relation,
};
use novarocks_scalar_types::KeyRelation;
use novarocks_value_arrays::{
    ValueFailure, ValueViolation,
    hash_eq::{ByteHashAlgorithm, KeyHash, KeyPreparationFailure, KeyRows, PreparedKeyOperations},
};

fn prepare(
    input: &PreparedKeyBatch<'_>,
    column: usize,
    relation: KeyRelation,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<PreparedKeyOperations> {
    let binding = input
        .input
        .bindings()
        .get(column)
        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
    PreparedKeyOperations::prepare_with_variant_leaves_observed(
        binding,
        relation,
        true,
        &mut |_| checkpoint(),
    )
    .map_err(|error| match error {
        KeyPreparationFailure::Caller(error) => error,
        KeyPreparationFailure::Unsupported(_) => invariant(ValueViolation::Carrier),
    })
}

/// The readable rows of one captured page, chosen once per binding.
fn key_rows(input: &KeyInput) -> KeyRows<'_> {
    let selected = input.selected();
    if selected.is_whole() {
        KeyRows::All
    } else {
        KeyRows::Selected(selected)
    }
}

pub(super) fn hashes(
    input: &PreparedKeyBatch<'_>,
    column: usize,
    rows: impl Iterator<Item = usize>,
    seed: u64,
    mut consume: impl FnMut(usize, usize, KeyHash) -> ExecutionResult<()>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    let operation = prepare(input, column, KeyRelation::Identical, checkpoint)?;
    let array = input
        .input
        .arrays()
        .get(column)
        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
    let mut work = |_| checkpoint();
    let bound = operation
        .bind_observed(array, key_rows(input.input), &mut work)
        .map_err(original)?;
    let algorithm = ByteHashAlgorithm::Fnv1a64 { seed };
    for (ordinal, row) in rows.enumerate() {
        let facts = with_key_work(input, || {
            operation.hash_with_variant(&bound, row, &mut work, &mut |value, work| {
                relation::hash_in(value, algorithm, &input.allocator, work)
            })
        })?;
        consume(ordinal, row, facts)?;
    }
    Ok(())
}

fn with_key_work<T>(
    input: &PreparedKeyBatch<'_>,
    run: impl FnOnce() -> Result<T, ValueFailure<ExecutionFailure>>,
) -> ExecutionResult<T> {
    let (result, refusal) = with_allocation_receipt(
        AllocationOperationOwner::of(input.allocator.0.as_ref()),
        run,
    );
    result.map_err(|error| match error {
        ValueFailure::Value(novarocks_value_arrays::ValueError::Allocator { source, .. }) => {
            refusal
                .unwrap_or_else(|| {
                    input
                        .allocator
                        .allocation_error("reserve Variant key scratch", source)
                })
                .into()
        }
        other => original(other),
    })
}

/// Stored canonical components retain the original value beside the comparison
/// key. Per-row comparison only consumes the key bytes from this frame.
pub(super) fn encode_component<const CONTENT: bool, const REPRESENTATIVE: bool>(
    input: &PreparedKeyBatch<'_>,
    column: usize,
    row: usize,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<AggregateVec<u8>> {
    if CONTENT {
        return Err(invariant(ValueViolation::Layout));
    }
    let array = input
        .input
        .arrays()
        .get(column)
        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
    let binding = input
        .input
        .bindings()
        .get(column)
        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
    let mut result = AggregateVec::new_in(input.allocator.clone());
    if !input.input.selected().contains(row) {
        return Err(invariant(ValueViolation::UndefinedRow));
    }
    if array.is_null(row) {
        append_temporal_nullable_tracked_observed::<false, REPRESENTATIVE>(
            array,
            row,
            binding.value_type(),
            &mut result,
            checkpoint,
        )?;
        return Ok(result);
    }

    if REPRESENTATIVE {
        reserve(&mut result, 5, input)?;
        result.extend_from_slice(&[2, 0, 0, 0, 0]);
    }
    let operation = prepare(input, column, KeyRelation::Identical, checkpoint)?;
    let mut work = |_| checkpoint();
    let bound = operation
        .bind_observed(array, KeyRows::Range(row..row + 1), &mut work)
        .map_err(original)?;
    with_key_work(input, || {
        operation.write_key_with_variant(
            &bound,
            row,
            &input.allocator,
            &mut work,
            &mut |value, work, emit| {
                relation::write_key_parts_in(value, &input.allocator, work, emit)
            },
            &mut |bytes| {
                reserve(&mut result, bytes.len(), input).map_err(ValueFailure::Caller)?;
                result.extend_from_slice(bytes);
                Ok(())
            },
        )
    })?;
    if REPRESENTATIVE {
        let size = group_key_component_len(result.len() - 5, "Variant comparison key")?;
        result[1..5].copy_from_slice(&size.to_le_bytes());
        append_temporal_nullable_tracked_observed::<false, true>(
            array,
            row,
            binding.value_type(),
            &mut result,
            checkpoint,
        )?;
    }
    Ok(result)
}

fn reserve(
    output: &mut AggregateVec<u8>,
    additional: usize,
    input: &PreparedKeyBatch<'_>,
) -> ExecutionResult<()> {
    input
        .allocator
        .reserve_operation("reserve Variant key bytes", || {
            output.try_reserve(additional)
        })
        .map_err(Into::into)
}

pub(super) fn compare_join_rows(
    left: &PreparedKeyBatch<'_>,
    left_row: usize,
    right: &PreparedKeyBatch<'_>,
    right_row: usize,
    column: usize,
    nulls: super::NullPolicy,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<Option<bool>> {
    let a = join_value(left, left_row, column)?;
    let b = join_value(right, right_row, column)?;
    let (Some(a), Some(b)) = (a, b) else {
        return Ok(if nulls == super::NullPolicy::Equal {
            Some(a.is_none() && b.is_none())
        } else {
            None
        });
    };
    with_key_work(left, || {
        relation::equal_in(a, b, &left.allocator, &mut |_| checkpoint())
    })
    .map(Some)
}

fn join_value<'a>(
    input: &'a PreparedKeyBatch<'_>,
    row: usize,
    column: usize,
) -> ExecutionResult<Option<novarocks_value_arrays::variant::VariantRef<'a>>> {
    use arrow::array::{Array, LargeBinaryArray};
    use novarocks_value_arrays::variant::VariantRef;

    let array = input
        .input
        .arrays()
        .get(column)
        .and_then(|array| array.as_any().downcast_ref::<LargeBinaryArray>())
        .ok_or_else(|| invariant(ValueViolation::Carrier))?;
    if row >= array.len() {
        return Err(invariant(ValueViolation::Bounds));
    }
    if array.is_null(row) {
        return Ok(None);
    }
    VariantRef::from_serialized(array.value(row))
        .map(Some)
        .map_err(ExecutionFailure::from_domain)
}
