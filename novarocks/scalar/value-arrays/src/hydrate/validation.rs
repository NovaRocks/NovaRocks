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

use super::{
    HydrateEvent, HydrateObserver, HydrateOptions, HydrateProjection, child, invalid,
    tree::child_rows,
};
use crate::{
    ByteLayout, ValueError, ValueFailure, ValueViolation,
    access::ByteSource,
    arrow_raw::{self, StructuralRef},
    control::Work,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    ArrowTypeDepth, ArrowTypeProfile, BorrowedTypedValueBinding, CarrierNullabilityPolicy,
    TypedValueBinding,
};

/// Remaining value checks after layout and selection bounds have been established.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequiredValueCheck {
    None,
    TopLevel,
    Complete,
}

/// Ordinary flat carriers have no reachable children or encoded addresses.
/// A semantic leaf alone does not establish that its actual array is flat.
pub fn required_value_check(source: &ArrayRef, binding: &TypedValueBinding) -> RequiredValueCheck {
    use novarocks_scalar_types::ValueKind;
    let ty = source.data_type();
    let value = binding.value_type();
    let flat = ty.is_primitive() || ty.is_string() || ty.is_binary() || *ty == DataType::Boolean;
    if !flat
        || !matches!(
            value.kind(),
            ValueKind::Scalar(_)
                | ValueKind::Temporal(_)
                | ValueKind::String
                | ValueKind::BoundedCharacter(_)
                | ValueKind::Binary
        )
    {
        RequiredValueCheck::Complete
    } else if value.nullable() {
        RequiredValueCheck::None
    } else {
        RequiredValueCheck::TopLevel
    }
}

/// Validate original encoded keys independently of materialization, then enforce
/// required values only under active ancestors. No metadata authors semantics,
/// no decoded wrapper is needed, and inactive NULL keys are never dereferenced.
pub fn validate_required_observed<E>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
) -> Result<(), ValueFailure<E>> {
    validate_with_options(source, binding, HydrateOptions::default(), work, observe)
}
/// Check the original value promise using the caller's exact frozen projection.
pub fn validate_required_with_options_observed<E>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    options: HydrateOptions,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
) -> Result<(), ValueFailure<E>> {
    validate_with_options(source, binding, options, work, observe)
}

/// Observe a target requirement without treating it as an input value promise.
/// The same logical-NULL traversal keeps dictionary and active-parent rules.
/// Invalid structure/keys and caller failures remain their original errors.
pub fn required_values_satisfied_observed<E>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    options: HydrateOptions,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
) -> Result<bool, ValueFailure<E>> {
    validate_structure(source, binding, options, work, observe)?;
    let mut satisfied = true;
    let mut missing = || {
        satisfied = false;
        Ok(())
    };
    for row in 0..source.len() {
        validate_row(
            source,
            binding.borrowed(),
            options,
            row,
            work,
            &mut missing,
            ArrowTypeDepth::ROOT,
        )?;
    }
    Ok(satisfied)
}

/// The proof authorizes normalized type changes, never an encoded carrier.
/// Validate the actual V carrier through the original explicit encoding policy
/// before inspecting a licensed plain Fixed leaf or enforcing W requiredness.
pub(super) fn validate_assignment<E>(
    source: &ArrayRef,
    proof: novarocks_scalar_types::CheckedWriteInputProjection<'_>,
    options: HydrateOptions,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
) -> Result<(), ValueFailure<E>> {
    crate::carrier::visit_carrier_shape(source.data_type(), |_| {
        work(1).map_err(ValueFailure::Caller)
    })?;
    if !parameterized_shape(source, proof.source(), options, work)? {
        return Err(ValueError::Invariant(ValueViolation::Layout).into());
    }
    inspect(source, work, observe, ArrowTypeDepth::ROOT)?;
    let mut missing = || Err(ValueError::Invariant(ValueViolation::RequiredNull).into());
    for row in 0..source.len() {
        validate_row(
            source,
            proof.source(),
            options,
            row,
            work,
            &mut missing,
            ArrowTypeDepth::ROOT,
        )?;
        validate_row(
            source,
            proof.input(),
            options,
            row,
            work,
            &mut missing,
            ArrowTypeDepth::ROOT,
        )?;
    }
    Ok(())
}

pub(super) fn validate_with_options<E>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    options: HydrateOptions,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
) -> Result<(), ValueFailure<E>> {
    validate_structure(source, binding, options, work, observe)?;
    let mut missing = || Err(ValueError::Invariant(ValueViolation::RequiredNull).into());
    for row in 0..source.len() {
        validate_row(
            source,
            binding.borrowed(),
            options,
            row,
            work,
            &mut missing,
            ArrowTypeDepth::ROOT,
        )?;
    }
    Ok(())
}

/// Validate selected physical rows against the original complete value promise.
/// Only the explicitly selected physical NULL flags may widen; all names,
/// metadata, scalar parameters and encoding tags remain exact. The original
/// active-ancestor/offset row author checks logical requiredness without a mask,
/// wrapper, type projection or value conversion.
pub fn validate_required_rows_observed<E>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    nullability: novarocks_scalar_types::CarrierNullabilityPolicy,
    rows: impl IntoIterator<Item = usize>,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
) -> Result<(), ValueFailure<E>> {
    enum MatchError<E> {
        Caller(E),
        Contract,
    }
    impl<E> From<novarocks_scalar_types::ValueTypeError> for MatchError<E> {
        fn from(_: novarocks_scalar_types::ValueTypeError) -> Self {
            Self::Contract
        }
    }
    let matches =
        novarocks_scalar_types::arrow_data_types_exact_with_profile_and_nullability_observed(
            binding.layout().data_type(),
            source.data_type(),
            novarocks_scalar_types::ArrowTypeProfile::Value,
            nullability,
            || work(1).map_err(MatchError::Caller),
        )
        .map_err(|error| match error {
            MatchError::Caller(error) => ValueFailure::Caller(error),
            MatchError::Contract => ValueError::Invariant(ValueViolation::Layout).into(),
        })?;
    if !matches {
        return Err(ValueError::Invariant(ValueViolation::Layout).into());
    }
    inspect(source, work, observe, ArrowTypeDepth::ROOT)?;
    validate_required_rows_in_proven_carrier_observed(source, binding, rows, work)
}

/// Visit required values after the caller checked the exact physical layout,
/// including any permitted string dictionary, for this same Arrow column.
pub fn validate_required_rows_in_proven_carrier_observed<E>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    rows: impl IntoIterator<Item = usize>,
    work: &mut Work<'_, E>,
) -> Result<(), ValueFailure<E>> {
    let options = HydrateOptions::default();
    let mut missing = || Err(ValueError::Invariant(ValueViolation::RequiredNull).into());
    for row in rows {
        work(1).map_err(ValueFailure::Caller)?;
        if row >= source.len() {
            return Err(ValueError::Invariant(ValueViolation::Bounds).into());
        }
        validate_row(
            source,
            binding.borrowed(),
            options,
            row,
            work,
            &mut missing,
            ArrowTypeDepth::ROOT,
        )?;
    }
    Ok(())
}

fn validate_structure<E>(
    source: &ArrayRef,
    binding: &TypedValueBinding,
    options: HydrateOptions,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
) -> Result<(), ValueFailure<E>> {
    enum MatchError<E> {
        Caller(E),
        Contract,
    }
    impl<E> From<novarocks_scalar_types::ValueTypeError> for MatchError<E> {
        fn from(_: novarocks_scalar_types::ValueTypeError) -> Self {
            Self::Contract
        }
    }
    crate::carrier::visit_carrier_shape(source.data_type(), |_| {
        work(1).map_err(ValueFailure::Caller)
    })?;
    let matches = if options.dictionary_value_layout.is_some()
        || options.projection.projects_byte_layouts()
        || options.projection == HydrateProjection::FrozenNamesAndNullability
    {
        parameterized_shape(source, binding.borrowed(), options, work)?
    } else {
        let nullability = if options.projection.permits_physical_nullability() {
            CarrierNullabilityPolicy::Permissive
        } else {
            CarrierNullabilityPolicy::Exact
        };
        novarocks_scalar_types::value_layout_matches_carrier_with_nullability_observed(
            binding.layout(),
            source.data_type(),
            nullability,
            |units| work(units).map_err(MatchError::Caller),
        )
        .map_err(|error| match error {
            MatchError::Caller(error) => ValueFailure::Caller(error),
            MatchError::Contract => ValueError::Invariant(ValueViolation::Layout).into(),
        })?
    };
    if !matches {
        return Err(ValueError::Invariant(ValueViolation::Layout).into());
    }
    inspect(source, work, observe, ArrowTypeDepth::ROOT)?;
    Ok(())
}

fn inspect<E>(
    source: &ArrayRef,
    work: &mut Work<'_, E>,
    observe: &mut HydrateObserver<'_, E>,
    depth: ArrowTypeDepth,
) -> Result<(), ValueFailure<E>> {
    depth
        .check(ArrowTypeProfile::Value)
        .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?;
    work(1).map_err(ValueFailure::Caller)?;
    observe(HydrateEvent::InspectType(source.data_type())).map_err(ValueFailure::Caller)?;
    if matches!(source.data_type(), DataType::Dictionary(..)) {
        let (keys, values) = arrow_raw::source_dictionary(source)?;
        depth
            .encoding_child()
            .and_then(|depth| depth.check(ArrowTypeProfile::Value))
            .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?;
        for row_start in (0..keys.len()).step_by(1024) {
            let row_count = (keys.len() - row_start).min(1024);
            observe(HydrateEvent::InspectDictionaryRows {
                source,
                row_start,
                row_count,
            })
            .map_err(ValueFailure::Caller)?;
            for row in row_start..row_start + row_count {
                work(1).map_err(ValueFailure::Caller)?;
                if keys.is_null(row) {
                    continue;
                }
                let index = usize::try_from(keys.value(row))
                    .map_err(|_| ValueError::Invariant(ValueViolation::Bounds))?;
                if index >= values.len() {
                    return Err(ValueError::Invariant(ValueViolation::Bounds).into());
                }
            }
        }
    }
    match arrow_raw::structural_view(source)? {
        StructuralRef::Leaf => {}
        StructuralRef::Struct { fields, children } => {
            for (field, input) in fields.iter().zip(children) {
                observe(HydrateEvent::InspectField(field)).map_err(ValueFailure::Caller)?;
                inspect(
                    input,
                    work,
                    observe,
                    depth
                        .value_child()
                        .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                )?;
            }
        }
        StructuralRef::Union { fields, array } => {
            for (id, field) in fields.iter() {
                observe(HydrateEvent::InspectField(field)).map_err(ValueFailure::Caller)?;
                inspect(
                    array.child(id),
                    work,
                    observe,
                    depth
                        .value_child()
                        .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                )?;
            }
        }
        StructuralRef::List32 { field, values, .. }
        | StructuralRef::List64 { field, values, .. }
        | StructuralRef::FixedSizeList { field, values, .. } => {
            observe(HydrateEvent::InspectField(field)).map_err(ValueFailure::Caller)?;
            inspect(
                values,
                work,
                observe,
                depth
                    .value_child()
                    .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
            )?;
        }
        StructuralRef::Map {
            entries_field,
            keys,
            values,
            ..
        } => {
            observe(HydrateEvent::InspectField(entries_field)).map_err(ValueFailure::Caller)?;
            if let DataType::Struct(fields) = entries_field.data_type() {
                for field in fields {
                    observe(HydrateEvent::InspectField(field)).map_err(ValueFailure::Caller)?;
                }
            }
            let depth = depth
                .map_entries()
                .and_then(ArrowTypeDepth::value_child)
                .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?;
            inspect(keys, work, observe, depth)?;
            inspect(values, work, observe, depth)?;
        }
    }
    Ok(())
}
fn validate_row<E>(
    source: &ArrayRef,
    binding: BorrowedTypedValueBinding<'_>,
    options: HydrateOptions,
    row: usize,
    work: &mut Work<'_, E>,
    missing: &mut dyn FnMut() -> Result<(), ValueFailure<E>>,
    depth: ArrowTypeDepth,
) -> Result<(), ValueFailure<E>> {
    depth
        .check(ArrowTypeProfile::Value)
        .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?;
    work(1).map_err(ValueFailure::Caller)?;
    let is_null = if matches!(source.data_type(), DataType::Dictionary(..)) {
        let layout = ByteLayout::from_data_type(binding.data_type()).ok_or_else(invalid)?;
        let bytes = ByteSource::parse(source, layout, options.dictionary_value_layout)?;
        match bytes.mapped_row(row)? {
            None => true,
            Some(index) => bytes.values().is_null(index),
        }
    } else {
        source.is_null(row)
    };
    if is_null {
        if !binding.value_type().nullable() {
            return missing();
        }
        return Ok(());
    }
    child_rows(source, row, &mut |index, start, end| {
        let input = match arrow_raw::structural_view(source)? {
            StructuralRef::Struct { children, .. } => children.get(index).ok_or_else(invalid)?,
            StructuralRef::Union { fields, array } => {
                array.child(fields.iter().nth(index).ok_or_else(invalid)?.0)
            }
            StructuralRef::List32 { values, .. }
            | StructuralRef::List64 { values, .. }
            | StructuralRef::FixedSizeList { values, .. } => values,
            StructuralRef::Map { keys, values, .. } => {
                if index == 0 {
                    keys
                } else {
                    values
                }
            }
            StructuralRef::Leaf => return Err(invalid().into()),
        };
        let binding = child(binding, index)?;
        let depth = if matches!(source.data_type(), DataType::Map(..)) {
            depth.map_entries().and_then(ArrowTypeDepth::value_child)
        } else {
            depth.value_child()
        }
        .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?;
        for row in start..end {
            validate_row(input, binding, options, row, work, missing, depth)?;
        }
        Ok(())
    })
}

// Primitive override changes only dictionary-value storage. Byte projection
// is an explicit plain-leaf operation; only the signed names/NULL mode relaxes
// those declarations. All other scalar and container parameters stay exact.
fn parameterized_shape<E>(
    source: &ArrayRef,
    binding: BorrowedTypedValueBinding<'_>,
    options: HydrateOptions,
    work: &mut Work<'_, E>,
) -> Result<bool, ValueFailure<E>> {
    fn field<E>(
        expected: &arrow_schema::Field,
        actual: &arrow_schema::Field,
        named: bool,
        options: HydrateOptions,
        depth: ArrowTypeDepth,
        work: &mut Work<'_, E>,
    ) -> Result<bool, ValueFailure<E>> {
        work(1).map_err(ValueFailure::Caller)?;
        if options.projection != HydrateProjection::FrozenNamesAndNullability
            && expected.is_nullable() != actual.is_nullable()
            && !(options.projection.permits_physical_nullability() && actual.is_nullable())
        {
            return Ok(false);
        }
        if named && options.projection != HydrateProjection::FrozenNamesAndNullability {
            if expected.name().len() != actual.name().len() {
                return Ok(false);
            }
            for (a, b) in expected
                .name()
                .as_bytes()
                .chunks(1024)
                .zip(actual.name().as_bytes().chunks(1024))
            {
                work(a.len()).map_err(ValueFailure::Caller)?;
                if a != b {
                    return Ok(false);
                }
            }
        }
        ty(
            expected.data_type(),
            actual.data_type(),
            options,
            depth,
            work,
        )
    }
    fn ty<E>(
        expected: &DataType,
        actual: &DataType,
        options: HydrateOptions,
        depth: ArrowTypeDepth,
        work: &mut Work<'_, E>,
    ) -> Result<bool, ValueFailure<E>> {
        work(1).map_err(ValueFailure::Caller)?;
        depth
            .check(ArrowTypeProfile::Value)
            .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?;
        if let DataType::Dictionary(keys, values) = actual {
            depth
                .encoding_child()
                .and_then(|depth| depth.check(ArrowTypeProfile::Value))
                .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?;
            let dictionary_layout = options.dictionary_value_layout.or_else(|| {
                novarocks_scalar_types::dictionary_value_layout(expected)
                    .as_ref()
                    .and_then(ByteLayout::from_data_type)
            });
            return Ok(keys.as_ref() == &DataType::Int32
                && ByteLayout::from_data_type(expected).is_some_and(ByteLayout::is_utf8)
                && dictionary_layout.is_some_and(|layout| {
                    layout.is_utf8() && &layout.data_type() == values.as_ref()
                }));
        }
        if options.projection.projects_byte_layouts()
            && let (Some(target), Some(source)) = (
                ByteLayout::from_data_type(expected),
                ByteLayout::from_data_type(actual),
            )
        {
            // This is representation projection, never a text/binary cast.
            return Ok(target.is_utf8() == source.is_utf8());
        }
        match (expected, actual) {
            (DataType::Struct(a), DataType::Struct(b)) if a.len() == b.len() => {
                for (a, b) in a.iter().zip(b) {
                    if !field(
                        a,
                        b,
                        true,
                        options,
                        depth
                            .value_child()
                            .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                        work,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (DataType::Union(a, am), DataType::Union(b, bm)) if am == bm && a.len() == b.len() => {
                for ((ai, a), (bi, b)) in a.iter().zip(b.iter()) {
                    if ai != bi
                        || !field(
                            a,
                            b,
                            true,
                            options,
                            depth
                                .value_child()
                                .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                            work,
                        )?
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (DataType::List(a), DataType::List(b))
            | (DataType::LargeList(a), DataType::LargeList(b)) => field(
                a,
                b,
                false,
                options,
                depth
                    .value_child()
                    .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                work,
            ),
            (DataType::FixedSizeList(a, aw), DataType::FixedSizeList(b, bw)) if aw == bw => field(
                a,
                b,
                false,
                options,
                depth
                    .value_child()
                    .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                work,
            ),
            (DataType::Map(a, asort), DataType::Map(b, bsort))
                if asort == bsort
                    && (options.projection == HydrateProjection::FrozenNamesAndNullability
                        || a.is_nullable() == b.is_nullable()) =>
            {
                let (DataType::Struct(af), DataType::Struct(bf)) = (a.data_type(), b.data_type())
                else {
                    return Ok(false);
                };
                if af.len() != 2 || bf.len() != 2 {
                    return Ok(false);
                }
                if options.projection.permits_physical_nullability()
                    && af[0].is_nullable() != bf[0].is_nullable()
                {
                    return Ok(false);
                }
                Ok(field(
                    &af[0],
                    &bf[0],
                    false,
                    options,
                    depth
                        .map_entries()
                        .and_then(ArrowTypeDepth::value_child)
                        .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                    work,
                )? && field(
                    &af[1],
                    &bf[1],
                    false,
                    options,
                    depth
                        .map_entries()
                        .and_then(ArrowTypeDepth::value_child)
                        .map_err(|_| ValueError::Invariant(ValueViolation::Depth))?,
                    work,
                )?)
            }
            _ => {
                enum ShapeError<E> {
                    Caller(E),
                    Contract,
                }
                impl<E> From<novarocks_scalar_types::ValueTypeError> for ShapeError<E> {
                    fn from(_: novarocks_scalar_types::ValueTypeError) -> Self {
                        Self::Contract
                    }
                }
                novarocks_scalar_types::data_type_layout_matches_carrier_with_profile_observed(
                    expected,
                    actual,
                    ArrowTypeProfile::Value,
                    |n| work(n).map_err(ShapeError::Caller),
                )
                .map_err(|error| match error {
                    ShapeError::Caller(error) => ValueFailure::Caller(error),
                    ShapeError::Contract => ValueError::Invariant(ValueViolation::Layout).into(),
                })
            }
        }
    }
    ty(
        binding.data_type(),
        source.data_type(),
        options,
        ArrowTypeDepth::ROOT,
        work,
    )
}
