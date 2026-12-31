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

//! Exact collision comparisons. Coordinates are selected logical rows, not
//! occurrence ordinals or dictionary codes. The caller discards every output
//! slot if an operation fails; no comparison runs inside a table bool closure.

use super::{
    KeyEquality, NullPolicy, PreparedKeyBatch, checkpoint_at, invariant, original, vector,
};
use crate::{
    exec::{
        hash_table::hash::{
            canonical_f32_bits, canonical_f64_bits, content_f32_bits, content_f64_bits,
        },
        pipeline::operator::InputConstructionOwner,
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use arrow::{
    array::*,
    datatypes::{DataType, TimeUnit},
};
use novarocks_value_arrays::{
    ValueViolation, batch::compare::compare_pairs_into, hash_eq::NullEquality,
};

pub(super) fn compare_prepared_pairs(
    left: &PreparedKeyBatch<'_>,
    left_rows: &[usize],
    right: &PreparedKeyBatch<'_>,
    right_rows: &[usize],
    output: &mut [u8],
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    checkpoint()?;
    if !left.spec.same_instance(&right.spec)
        || left_rows.len() != right_rows.len()
        || output.len() != left_rows.len()
    {
        return Err(invariant(ValueViolation::Layout));
    }
    for (i, ((&a, &b), result)) in left_rows
        .iter()
        .zip(right_rows)
        .zip(output.iter_mut())
        .enumerate()
    {
        checkpoint_at(i, checkpoint)?;
        if !left.input.selected().contains(a) || !right.input.selected().contains(b) {
            return Err(invariant(ValueViolation::UndefinedRow));
        }
        *result = 1;
    }
    let mut bytes_output = vector(owner, output.len())?;
    for i in 0..output.len() {
        checkpoint_at(i, checkpoint)?;
        bytes_output.push(None);
    }
    for column in 0..left.spec.types().len() {
        checkpoint()?;
        let nulls = left.spec.nulls()[column];
        match (left.bytes(column)?, right.bytes(column)?) {
            (Some(a), Some(b)) => {
                compare_pairs_into(
                    &a,
                    left_rows,
                    &b,
                    right_rows,
                    match nulls {
                        NullPolicy::Equal => NullEquality::Equal,
                        NullPolicy::Unmatchable => NullEquality::Unequal,
                    },
                    &mut bytes_output,
                    &mut |_| checkpoint(),
                )
                .map_err(original)?;
                for (i, (result, equal)) in output.iter_mut().zip(&bytes_output).enumerate() {
                    checkpoint_at(i, checkpoint)?;
                    *result &= u8::from(*equal == Some(true));
                }
            }
            (None, None) => {
                let (a, am) = left.tuples().physical_component(column)?;
                let (b, bm) = right.tuples().physical_component(column)?;
                if super::prepared::is_fixed(left.spec.types()[column].data_type()) {
                    compare_fixed_pairs(
                        a,
                        am,
                        left_rows,
                        b,
                        bm,
                        right_rows,
                        nulls,
                        left.spec.equalities()[column],
                        &left.spec.types()[column],
                        output,
                        checkpoint,
                    )?;
                } else {
                    macro_rules! complex {
                        ($content:literal) => {{
                            for (i, ((&ar, &br), result)) in left_rows
                                .iter()
                                .zip(right_rows)
                                .zip(output.iter_mut())
                                .enumerate()
                            {
                                checkpoint_at(i, checkpoint)?;
                                if *result == 0 {
                                    continue;
                                }
                                let ap = physical_row(am, ar)?;
                                let bp = physical_row(bm, br)?;
                                if let Some(equal) = null_equal(a.is_null(ap), b.is_null(bp), nulls)
                                {
                                    *result = u8::from(equal);
                                } else {
                                    let expected = left.encode_component_row::<$content, false>(
                                        column, ar, checkpoint,
                                    )?;
                                    *result = u8::from(right.component_equals::<$content>(
                                        column, br, &expected, checkpoint,
                                    )?);
                                }
                            }
                        }};
                    }
                    match left.spec.equalities()[column] {
                        KeyEquality::IeeeFloat => return Err(invariant(ValueViolation::Carrier)),
                        KeyEquality::SqlGrouping(_) | KeyEquality::Variant(_) => complex!(false),
                        KeyEquality::ResultContent => complex!(true),
                    }
                }
            }
            _ => return Err(invariant(ValueViolation::Carrier)),
        }
    }
    checkpoint()
}

/// Compare an explicit value-component range through the original K/V
/// authors. This does not add a third index NULL policy: ordinary value NULL
/// is UNKNOWN here, while the index still excludes it. The consumer interprets
/// the conjunction; FALSE dominates UNKNOWN. Outputs are discarded on error.
#[allow(clippy::too_many_arguments)]
pub(super) fn compare_value_pairs(
    left: &PreparedKeyBatch<'_>,
    components: std::ops::Range<usize>,
    left_rows: &[usize],
    right: &PreparedKeyBatch<'_>,
    right_rows: &[usize],
    output: &mut [Option<bool>],
    owner: &dyn InputConstructionOwner,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    checkpoint()?;
    if !left.spec.same_instance(&right.spec)
        || components.start > components.end
        || components.end > left.spec.types().len()
        || left_rows.len() != right_rows.len()
        || output.len() != left_rows.len()
    {
        return Err(invariant(ValueViolation::Layout));
    }
    for (i, ((&a, &b), result)) in left_rows
        .iter()
        .zip(right_rows)
        .zip(output.iter_mut())
        .enumerate()
    {
        checkpoint_at(i, checkpoint)?;
        if !left.input.selected().contains(a) || !right.input.selected().contains(b) {
            return Err(invariant(ValueViolation::UndefinedRow));
        }
        *result = Some(true);
    }
    if components.is_empty() {
        return checkpoint();
    }
    if let Some(column) = left.spec.confirm_member()
        && components == (column..column + 1)
    {
        return compare_ordinary_member(
            left, left_rows, right, right_rows, column, output, checkpoint,
        );
    }
    let mut values = vector(owner, output.len())?;
    let mut fixed = vector(owner, output.len())?;
    for i in 0..output.len() {
        checkpoint_at(i, checkpoint)?;
        values.push(Some(true));
        fixed.push(1);
    }
    for column in components {
        checkpoint()?;
        let nulls = left.spec.nulls()[column];
        if left.spec.uses_variant(column) {
            for (i, ((&ar, &br), value)) in left_rows
                .iter()
                .zip(right_rows)
                .zip(&mut values)
                .enumerate()
            {
                checkpoint_at(i, checkpoint)?;
                *value = if output[i] == Some(false) {
                    Some(false)
                } else {
                    super::variant::compare_join_rows(
                        left, ar, right, br, column, nulls, checkpoint,
                    )?
                };
            }
        } else {
            match (left.bytes(column)?, right.bytes(column)?) {
                (Some(a), Some(b)) => {
                    compare_pairs_into(
                        &a,
                        left_rows,
                        &b,
                        right_rows,
                        if nulls == NullPolicy::Equal {
                            NullEquality::Equal
                        } else {
                            NullEquality::Unknown
                        },
                        &mut values,
                        &mut |_| checkpoint(),
                    )
                    .map_err(original)?;
                }
                (None, None) => {
                    let (a, am) = left.tuples().physical_component(column)?;
                    let (b, bm) = right.tuples().physical_component(column)?;
                    if super::prepared::is_fixed(left.spec.types()[column].data_type()) {
                        for (i, (slot, previous)) in fixed.iter_mut().zip(output.iter()).enumerate()
                        {
                            checkpoint_at(i, checkpoint)?;
                            *slot = u8::from(*previous != Some(false));
                        }
                        // Keep the same canonical comparison, including
                        // signed zero/NaN and exact FixedSizeBinary width.
                        compare_fixed_pairs(
                            a,
                            am,
                            left_rows,
                            b,
                            bm,
                            right_rows,
                            NullPolicy::Equal,
                            left.spec.equalities()[column],
                            &left.spec.types()[column],
                            &mut fixed,
                            checkpoint,
                        )?;
                        for (i, ((&ar, &br), result)) in left_rows
                            .iter()
                            .zip(right_rows)
                            .zip(values.iter_mut())
                            .enumerate()
                        {
                            checkpoint_at(i, checkpoint)?;
                            let ap = physical_row(am, ar)?;
                            let bp = physical_row(bm, br)?;
                            *result = if nulls == NullPolicy::Unmatchable
                                && (a.data_type() == &DataType::Null
                                    || a.is_null(ap)
                                    || b.is_null(bp))
                            {
                                None
                            } else {
                                Some(fixed[i] != 0)
                            };
                        }
                    } else {
                        macro_rules! complex {
                            ($content:literal) => {{
                                for (i, ((&ar, &br), result)) in left_rows
                                    .iter()
                                    .zip(right_rows)
                                    .zip(values.iter_mut())
                                    .enumerate()
                                {
                                    checkpoint_at(i, checkpoint)?;
                                    if output[i] == Some(false) {
                                        *result = Some(false);
                                        continue;
                                    }
                                    let ap = physical_row(am, ar)?;
                                    let bp = physical_row(bm, br)?;
                                    *result = if a.is_null(ap) || b.is_null(bp) {
                                        if nulls == NullPolicy::Equal {
                                            Some(a.is_null(ap) && b.is_null(bp))
                                        } else {
                                            None
                                        }
                                    } else {
                                        let expected = left
                                            .encode_component_row::<$content, false>(
                                                column, ar, checkpoint,
                                            )?;
                                        Some(right.component_equals::<$content>(
                                            column, br, &expected, checkpoint,
                                        )?)
                                    };
                                }
                            }};
                        }
                        match left.spec.equalities()[column] {
                            KeyEquality::IeeeFloat => {
                                return Err(invariant(ValueViolation::Carrier));
                            }
                            KeyEquality::SqlGrouping(_) | KeyEquality::Variant(_) => {
                                complex!(false)
                            }
                            KeyEquality::ResultContent => complex!(true),
                        }
                    }
                }
                _ => return Err(invariant(ValueViolation::Carrier)),
            }
        }
        for (i, (result, value)) in output.iter_mut().zip(&values).enumerate() {
            checkpoint_at(i, checkpoint)?;
            *result = match (*result, *value) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (None, _) | (_, None) => None,
                _ => Some(true),
            };
        }
    }
    checkpoint()
}

pub(super) fn physical_row(mapping: Option<&[usize]>, row: usize) -> ExecutionResult<usize> {
    match mapping {
        Some(mapping) => mapping
            .get(row)
            .copied()
            .filter(|&row| row != usize::MAX)
            .ok_or_else(|| invariant(ValueViolation::UndefinedRow)),
        None => Ok(row),
    }
}
fn null_equal(a: bool, b: bool, policy: NullPolicy) -> Option<bool> {
    (a || b).then_some(a && b && policy == NullPolicy::Equal)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn compare_fixed_pairs(
    a: &ArrayRef,
    am: Option<&[usize]>,
    left_rows: &[usize],
    b: &ArrayRef,
    bm: Option<&[usize]>,
    right_rows: &[usize],
    nulls: NullPolicy,
    equality: KeyEquality,
    binding: &novarocks_scalar_types::FunctionValueType,
    output: &mut [u8],
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    if a.data_type() != b.data_type() {
        return Err(invariant(ValueViolation::Layout));
    }
    if let (Some(declaration), KeyEquality::SqlGrouping(_)) =
        (binding.value_type().temporal(), equality)
    {
        use novarocks_value_arrays::decode::PreparedTemporalArray;
        let a = PreparedTemporalArray::bind(declaration, a.as_ref(), binding.nullable())
            .map_err(ExecutionFailure::from_domain)?;
        let b = PreparedTemporalArray::bind(declaration, b.as_ref(), binding.nullable())
            .map_err(ExecutionFailure::from_domain)?;
        for (i, ((&ar, &br), result)) in left_rows
            .iter()
            .zip(right_rows)
            .zip(output.iter_mut())
            .enumerate()
        {
            checkpoint_at(i, checkpoint)?;
            if *result == 0 {
                continue;
            }
            let left = a
                .relation_key(physical_row(am, ar)?)
                .map_err(ExecutionFailure::from_domain)?;
            let right = b
                .relation_key(physical_row(bm, br)?)
                .map_err(ExecutionFailure::from_domain)?;
            *result = u8::from(match (left, right) {
                (Some(left), Some(right)) => left == right,
                (None, None) => nulls == NullPolicy::Equal,
                _ => false,
            });
        }
        return Ok(());
    }
    macro_rules! primitive {
        ($ty:ty, $canonical:expr) => {
            primitive!($ty, |a, b| ($canonical)(a) == ($canonical)(b), compare)
        };
        ($ty:ty, $compare:expr, compare) => {{
            let a = a
                .as_any()
                .downcast_ref::<$ty>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?;
            let b = b
                .as_any()
                .downcast_ref::<$ty>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?;
            for (i, ((&ar, &br), result)) in left_rows
                .iter()
                .zip(right_rows)
                .zip(output.iter_mut())
                .enumerate()
            {
                checkpoint_at(i, checkpoint)?;
                if *result == 0 {
                    continue;
                }
                let ar = physical_row(am, ar)?;
                let br = physical_row(bm, br)?;
                *result = u8::from(
                    null_equal(a.is_null(ar), b.is_null(br), nulls)
                        .unwrap_or_else(|| ($compare)(a.value(ar), b.value(br))),
                );
            }
            Ok(())
        }};
    }
    match a.data_type() {
        DataType::Null => {
            for (i, result) in output.iter_mut().enumerate() {
                checkpoint_at(i, checkpoint)?;
                *result &= u8::from(nulls == NullPolicy::Equal);
            }
            Ok(())
        }
        DataType::Boolean => primitive!(BooleanArray, |v: bool| v),
        DataType::Int8 => primitive!(Int8Array, |v: i8| v),
        DataType::Int16 => primitive!(Int16Array, |v: i16| v),
        DataType::Int32 => primitive!(Int32Array, |v: i32| v),
        DataType::Int64 => primitive!(Int64Array, |v: i64| v),
        DataType::UInt8 => primitive!(UInt8Array, |v: u8| v),
        DataType::UInt16 => primitive!(UInt16Array, |v: u16| v),
        DataType::UInt32 => primitive!(UInt32Array, |v: u32| v),
        DataType::UInt64 => primitive!(UInt64Array, |v: u64| v),
        DataType::Float32 => match equality {
            KeyEquality::SqlGrouping(_) | KeyEquality::Variant(_) => {
                primitive!(Float32Array, canonical_f32_bits)
            }
            KeyEquality::IeeeFloat => primitive!(Float32Array, |a, b| a == b, compare),
            KeyEquality::ResultContent => primitive!(Float32Array, content_f32_bits),
        },
        DataType::Float64 => match equality {
            KeyEquality::SqlGrouping(_) | KeyEquality::Variant(_) => {
                primitive!(Float64Array, canonical_f64_bits)
            }
            KeyEquality::IeeeFloat => primitive!(Float64Array, |a, b| a == b, compare),
            KeyEquality::ResultContent => primitive!(Float64Array, content_f64_bits),
        },
        DataType::Decimal128(..) => primitive!(Decimal128Array, |v: i128| v),
        DataType::Decimal256(..) => primitive!(Decimal256Array, |v: arrow_buffer::i256| v),
        DataType::Date32 => primitive!(Date32Array, |v: i32| v),
        DataType::Date64 => primitive!(Date64Array, |v: i64| v),
        DataType::Time32(TimeUnit::Second) => primitive!(Time32SecondArray, |v: i32| v),
        DataType::Time32(TimeUnit::Millisecond) => primitive!(Time32MillisecondArray, |v: i32| v),
        DataType::Time64(TimeUnit::Microsecond) => primitive!(Time64MicrosecondArray, |v: i64| v),
        DataType::Time64(TimeUnit::Nanosecond) => primitive!(Time64NanosecondArray, |v: i64| v),
        DataType::Timestamp(TimeUnit::Second, _) => primitive!(TimestampSecondArray, |v: i64| v),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            primitive!(TimestampMillisecondArray, |v: i64| v)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            primitive!(TimestampMicrosecondArray, |v: i64| v)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            primitive!(TimestampNanosecondArray, |v: i64| v)
        }
        DataType::Duration(TimeUnit::Second) => primitive!(DurationSecondArray, |v: i64| v),
        DataType::Duration(TimeUnit::Millisecond) => {
            primitive!(DurationMillisecondArray, |v: i64| v)
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            primitive!(DurationMicrosecondArray, |v: i64| v)
        }
        DataType::Duration(TimeUnit::Nanosecond) => primitive!(DurationNanosecondArray, |v: i64| v),
        DataType::FixedSizeBinary(_) => {
            let a = a
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?;
            let b = b
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| invariant(ValueViolation::Carrier))?;
            for (i, ((&ar, &br), result)) in left_rows
                .iter()
                .zip(right_rows)
                .zip(output.iter_mut())
                .enumerate()
            {
                checkpoint_at(i, checkpoint)?;
                if *result == 0 {
                    continue;
                }
                let ar = physical_row(am, ar)?;
                let br = physical_row(bm, br)?;
                if let Some(equal) = null_equal(a.is_null(ar), b.is_null(br), nulls) {
                    *result = u8::from(equal);
                } else {
                    // FixedSizeBinary is an exact-width scalar, outside V's
                    // ordinary variable-length STRING/BINARY vocabulary.
                    for (a, b) in a
                        .value(ar)
                        .chunks(64 * 1024)
                        .zip(b.value(br).chunks(64 * 1024))
                    {
                        checkpoint()?;
                        if a != b {
                            *result = 0;
                            break;
                        }
                    }
                }
            }
            Ok(())
        }
        _ => Err(invariant(ValueViolation::Carrier)),
    }
}

/// Equal never treats an unknown nested field as a top-level NULL.
/// Preserve the value author's MAP key error and allocator attribution.
fn compare_ordinary_member(
    left: &PreparedKeyBatch<'_>,
    left_rows: &[usize],
    right: &PreparedKeyBatch<'_>,
    right_rows: &[usize],
    column: usize,
    output: &mut [Option<bool>],
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    use novarocks_scalar_types::{KeyComparison, KeyRelation};
    use novarocks_value_arrays::hash_eq::{KeyPreparationFailure, KeyRows, PreparedKeyOperations};
    let mut work = |_| checkpoint();
    let prepare = |ty: &novarocks_scalar_types::FunctionValueType| {
        PreparedKeyOperations::prepare_observed(ty, KeyRelation::Equal, &mut |_| checkpoint())
            .map_err(|failure| match failure {
                KeyPreparationFailure::Caller(error) => error,
                KeyPreparationFailure::Unsupported(_) => invariant(ValueViolation::Carrier),
            })
    };
    let ops = prepare(&left.input.bindings()[column])?;
    let other = prepare(&right.input.bindings()[column])?;
    let a = &left.input.arrays()[column];
    let b = &right.input.arrays()[column];
    let lhs = ops
        .bind_observed(a, KeyRows::Selected(left.input.selected()), &mut work)
        .map_err(original)?;
    let rhs = other
        .bind_observed(b, KeyRows::Selected(right.input.selected()), &mut work)
        .map_err(original)?;
    for ((&l, &r), slot) in left_rows.iter().zip(right_rows).zip(output) {
        checkpoint()?;
        if a.is_null(l) || b.is_null(r) {
            *slot = None;
            continue;
        }
        *slot = match super::with_key_work(left, || {
            ops.compare_in_observed(&lhs, &rhs, (l, r), &left.allocator, &mut work)
        })? {
            KeyComparison::True => Some(true),
            KeyComparison::Unknown | KeyComparison::False => Some(false),
            KeyComparison::Indeterminate => {
                return Err(ExecutionFailure::from_domain(
                    novarocks_functions::map_lookup_core::LookupRowFailure::Indeterminate,
                ));
            }
        };
    }
    Ok(())
}
