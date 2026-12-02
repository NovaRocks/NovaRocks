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

//! Structural Variant CAST on the existing selected nested CAST builder.

use super::*;
use crate::{
    cast::array_json::structure::{self, RowStaging, builder_as},
    opaque_memory::OpaqueRetainedCharge,
};
use arrow_array::{
    ArrayRef, OffsetSizeTrait,
    builder::{
        ArrayBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, FixedSizeBinaryBuilder,
        Float32Builder, Float64Builder, GenericBinaryBuilder, GenericStringBuilder, Int8Builder,
        Int16Builder, Int32Builder, Int64Builder, ListBuilder, MapBuilder, StructBuilder,
        TimestampMicrosecondBuilder,
    },
};
use novarocks_value_arrays::variant::{Collection, ValueKind as VariantKind};
use std::io::Write;

pub(super) fn admit(
    ty: &ValueTypeRef,
    carrier: &DataType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CastPrepareError> {
    work.step()?;
    match (ty.kind(), carrier) {
        (ValueKind::List(item), DataType::List(field)) => admit(item, field.data_type(), work),
        (ValueKind::Map { key, value }, DataType::Map(entries, sorted)) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(CastPrepareError::TypeMismatch);
            };
            if *sorted || !entries.metadata().is_empty() {
                return Err(CastPrepareError::Unsupported);
            }
            if !matches!(fixed_or_text_target(key.kind()), Some(Target::VarChar(_))) {
                return Err(CastPrepareError::Illegal);
            }
            admit(value, fields[1].data_type(), work)
        }
        (ValueKind::Struct(fields), DataType::Struct(carriers)) => {
            for (field, carrier) in fields.iter().zip(carriers) {
                if field.name().is_empty() {
                    return Err(CastPrepareError::Illegal);
                }
                admit(field.value_type(), carrier.data_type(), work)?;
            }
            Ok(())
        }
        (
            ValueKind::Nominal(ValueLogicalType::Variant | ValueLogicalType::Json),
            DataType::LargeBinary,
        ) => Ok(()),
        (kind, _) if fixed_or_text_target(kind).is_some() => Ok(()),
        _ => Err(CastPrepareError::Illegal),
    }
}

pub(in crate::cast) fn evaluate_structure_row(
    recipe: &PreparedCastRecipe,
    input: &ArrayRef,
    row: usize,
    ordinal: usize,
    staging: &mut OpaqueRetainedCharge,
    host: &Arc<dyn AggregateStateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Result<ArrayRef, RowDataError>, KernelFailure> {
    let root = root(input.as_ref(), row)?;
    let previous_bytes = staging.bytes();
    let result = structure::build_row(
        &recipe.result,
        staging,
        host,
        work,
        |builder, staging, work| {
            append(
                Some(root),
                recipe.result.value_type(),
                recipe.result.data_type(),
                builder,
                staging,
                work,
            )
        },
    );
    let error = match result {
        Ok(value) => {
            if !structure::has_duplicate_map_key(&recipe.result, &value, work)? {
                return Ok(Ok(value));
            }
            conversion::bad_cast()
        }
        Err(error) => error,
    };
    if staging.bytes() != previous_bytes {
        let mut grant = staging.reserve_operation(0)?;
        staging.reconcile_under_reservation(previous_bytes, &mut grant)?;
    }
    match error {
        RowFailure::Outer(error) => Err(error),
        RowFailure::Data { reason, message } => Ok(Err(RowDataError::with_reason(
            ordinal,
            DataFailureReason::Domain(reason),
            message,
        ))),
        RowFailure::VariantSubscript(_) => Err(internal(
            "Variant structure CAST returned a subscript error",
        )),
    }
}

fn append(
    value: Option<VariantRef<'_>>,
    ty: &ValueTypeRef,
    carrier: &DataType,
    builder: &mut dyn ArrayBuilder,
    staging: &mut RowStaging<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), RowFailure> {
    work.step()?;
    let Some(value) = value else {
        if !ty.nullable() {
            return Err(conversion::bad_cast());
        }
        return append_null(carrier, builder, staging, work);
    };
    match ty.kind() {
        ValueKind::Nominal(ValueLogicalType::Variant) => {
            let envelope = value.envelope()?;
            let parts = envelope.segments();
            return append_flat::<i64>(Some(&parts), builder, staging, work, true);
        }
        ValueKind::Nominal(ValueLogicalType::Json) => {
            let charge = OpaqueRetainedCharge::try_new(Arc::clone(staging.host))?;
            let mut row_work = RowWork::new(work, &charge);
            let bytes =
                conversion::to_json::encode_variant(value, &mut row_work).map_err(|error| {
                    if matches!(error, json_value::JsonError::Depth) {
                        conversion::bad_cast()
                    } else {
                        error.into()
                    }
                })?;
            return append_flat::<i64>(Some(&[&bytes]), builder, staging, row_work.work, true);
        }
        _ => {}
    }
    if matches!(
        value.value().kind(),
        VariantKind::Primitive(Primitive::Null)
    ) {
        if !ty.nullable() {
            return Err(conversion::bad_cast());
        }
        return append_null(carrier, builder, staging, work);
    }

    match (ty.kind(), carrier, value.value().kind()) {
        (ValueKind::List(item), DataType::List(field), VariantKind::Array(collection)) => {
            let out = builder_as::<ListBuilder<Box<dyn ArrayBuilder>>>(builder)?;
            for ordinal in 0..collection.len() {
                work.step()?;
                let child = child(value, collection, ordinal)?;
                append(
                    Some(child),
                    item,
                    field.data_type(),
                    out.values().as_mut(),
                    staging,
                    work,
                )?;
            }
            check_child_offset(out.values().len())?;
            work.flush()?;
            out.append(true);
            Ok(())
        }
        (
            ValueKind::Map { key, value: item },
            DataType::Map(entries, _),
            VariantKind::Object(collection),
        ) => {
            let out =
                builder_as::<MapBuilder<Box<dyn ArrayBuilder>, Box<dyn ArrayBuilder>>>(builder)?;
            let DataType::Struct(fields) = entries.data_type() else {
                return Err(internal("Variant MAP lost entries carrier").into());
            };
            for ordinal in 0..collection.len() {
                work.step()?;
                let name = member_name(value, collection, ordinal, work)?;
                if let Some(Target::VarChar(Some(limit))) = fixed_or_text_target(key.kind()) {
                    check_text_width(name, limit, work)?;
                }
                append_text(
                    Some(name),
                    fields[0].data_type(),
                    out.keys().as_mut(),
                    staging,
                    work,
                )?;
                append(
                    Some(child(value, collection, ordinal)?),
                    item,
                    fields[1].data_type(),
                    out.values().as_mut(),
                    staging,
                    work,
                )?;
            }
            check_child_offset(out.keys().len())?;
            work.flush()?;
            out.append(true).map_err(array_error)?;
            Ok(())
        }
        (
            ValueKind::Struct(fields),
            DataType::Struct(carriers),
            VariantKind::Object(collection),
        ) => {
            let out = builder_as::<StructBuilder>(builder)?;
            let scratch_bytes = fields
                .len()
                .checked_mul(size_of::<Option<VariantRef<'_>>>())
                .ok_or(KernelFailure::ResourceExhausted)?;
            let _selection_charge = staging.json.reserve_operation(scratch_bytes)?;
            let mut selected =
                crate::cast::array_mode::reserve::<Option<VariantRef<'_>>>(fields.len(), work)?;
            selected.resize(fields.len(), None);
            for ordinal in 0..collection.len() {
                let name = member_name(value, collection, ordinal, work)?;
                let lowercase_bound = name
                    .len()
                    .checked_mul(3)
                    .ok_or(KernelFailure::ResourceExhausted)?;
                let _name_charge = staging.json.reserve_operation(lowercase_bound)?;
                work.flush()?;
                let name = name.to_lowercase();
                work.flush()?;
                for (index, field) in fields.iter().enumerate() {
                    work.step()?;
                    if field.name() == name {
                        if selected[index].is_some() {
                            return Err(conversion::bad_cast());
                        }
                        selected[index] = Some(child(value, collection, ordinal)?);
                        break;
                    }
                }
            }
            for (((field, field_carrier), child_builder), source) in fields
                .iter()
                .zip(carriers)
                .zip(out.field_builders_mut())
                .zip(selected)
            {
                append(
                    source,
                    field.value_type(),
                    field_carrier.data_type(),
                    child_builder.as_mut(),
                    staging,
                    work,
                )?;
            }
            work.flush()?;
            out.append(true);
            Ok(())
        }
        (kind, _, VariantKind::Primitive(_)) => {
            let target = fixed_or_text_target(kind).ok_or_else(conversion::bad_cast)?;
            let primitive = conversion::primitive(value)?;
            match target {
                Target::VarChar(limit) => {
                    let mut text = FixedText::new();
                    let text = varchar(primitive, &mut text, work)?;
                    if let Some(limit) = limit {
                        check_text_width(text, limit, work)?;
                    }
                    append_text(Some(text), carrier, builder, staging, work)
                }
                Target::VarBinary => match primitive {
                    Primitive::Binary(bytes) => {
                        append_binary(Some(bytes), carrier, builder, staging, work)
                    }
                    _ => Err(conversion::bad_cast()),
                },
                target => {
                    let value = fixed_value(primitive, target, work)?;
                    append_fixed(value, carrier, builder, work)
                }
            }
        }
        _ => Err(conversion::bad_cast()),
    }
}

fn member_name<'a>(
    root: VariantRef<'a>,
    collection: Collection<'a>,
    ordinal: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<&'a str, RowFailure> {
    checked_text(
        root.dictionary().key_bytes(collection.field_id(ordinal)?)?,
        work,
    )
}

fn child<'a>(
    root: VariantRef<'a>,
    collection: Collection<'a>,
    ordinal: usize,
) -> Result<VariantRef<'a>, RowFailure> {
    let child = collection
        .child(ordinal)?
        .ok_or_else(|| internal("Variant collection lost a selected member"))?;
    Ok(VariantRef::from_dictionary(
        root.dictionary(),
        child.bytes(),
    )?)
}

fn append_null(
    carrier: &DataType,
    builder: &mut dyn ArrayBuilder,
    staging: &mut RowStaging<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), RowFailure> {
    work.flush()?;
    match carrier {
        DataType::List(_) => {
            builder_as::<ListBuilder<Box<dyn ArrayBuilder>>>(builder)?.append_null()
        }
        DataType::Map(_, _) => {
            builder_as::<MapBuilder<Box<dyn ArrayBuilder>, Box<dyn ArrayBuilder>>>(builder)?
                .append(false)
                .map_err(array_error)?
        }
        DataType::Struct(fields) => {
            let out = builder_as::<StructBuilder>(builder)?;
            for (field, child) in fields.iter().zip(out.field_builders_mut()) {
                work.step()?;
                append_null(field.data_type(), child.as_mut(), staging, work)?;
            }
            out.append_null();
        }
        DataType::Utf8 | DataType::Utf8View => {
            return append_text(None, carrier, builder, staging, work);
        }
        DataType::Binary | DataType::BinaryView => {
            return append_binary(None, carrier, builder, staging, work);
        }
        DataType::LargeBinary => return append_flat::<i64>(None, builder, staging, work, true),
        _ => return append_fixed(CastRowResult::Null, carrier, builder, work),
    }
    Ok(())
}

fn append_fixed(
    value: CastRowResult,
    carrier: &DataType,
    builder: &mut dyn ArrayBuilder,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), RowFailure> {
    use CastRowResult as R;
    work.flush()?;
    macro_rules! append {
        ($builder:ty, $value:path, $convert:expr) => {{
            let out = builder_as::<$builder>(builder)?;
            match value {
                $value(value) => out.append_value(($convert)(value)),
                R::Null => out.append_null(),
                _ => return Err(internal("Variant CAST has foreign fixed result").into()),
            }
        }};
    }
    match carrier {
        DataType::Boolean => append!(BooleanBuilder, R::Boolean, |value| value),
        DataType::Date32 => append!(Date32Builder, R::Signed, |value| value as i32),
        DataType::Int8 => append!(Int8Builder, R::Signed, |value| value as i8),
        DataType::Int16 => append!(Int16Builder, R::Signed, |value| value as i16),
        DataType::Int32 => append!(Int32Builder, R::Signed, |value| value as i32),
        DataType::Int64 => append!(Int64Builder, R::Signed, |value| value),
        DataType::Float32 => append!(Float32Builder, R::Float32, |value| value),
        DataType::Float64 => append!(Float64Builder, R::Float64, |value| value),
        DataType::Decimal128(..) => append!(Decimal128Builder, R::Decimal128, |value| value),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            append!(TimestampMicrosecondBuilder, R::Timestamp, |value| value)
        }
        DataType::FixedSizeBinary(_) => {
            let out = builder_as::<FixedSizeBinaryBuilder>(builder)?;
            match value {
                R::Null => out.append_null(),
                R::UuidBytes(bytes) => out.append_value(bytes).map_err(array_error)?,
                R::VariantFixed(bytes, width) => out
                    .append_value(&bytes[..usize::from(width)])
                    .map_err(array_error)?,
                _ => return Err(internal("Variant CAST has foreign fixed bytes").into()),
            }
        }
        _ => return Err(internal("Variant CAST lost its frozen fixed result carrier").into()),
    }
    Ok(())
}

fn append_text(
    value: Option<&str>,
    carrier: &DataType,
    builder: &mut dyn ArrayBuilder,
    staging: &mut RowStaging<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), RowFailure> {
    if carrier == &DataType::Utf8View {
        structure::append_view(builder, value.map(str::as_bytes), staging, work)?;
        return Ok(());
    }
    let out = builder_as::<GenericStringBuilder<i32>>(builder)?;
    if let Some(text) = value {
        let extent = out
            .values_slice()
            .len()
            .checked_add(text.len())
            .ok_or(KernelFailure::ResourceExhausted)?;
        crate::selected_copy::checked_utf8_output_offset(extent)?;
        work.flush()?;
        let (old, peak) = capacity(out.values_capacity(), extent)?;
        let mut reservation = staging.json.reserve_operation(peak)?;
        out.append_value(text);
        reconcile_payload(staging, old, out.values_capacity(), &mut reservation)?;
    } else {
        out.append_null();
    }
    Ok(())
}

fn append_binary(
    value: Option<&[u8]>,
    carrier: &DataType,
    builder: &mut dyn ArrayBuilder,
    staging: &mut RowStaging<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), RowFailure> {
    if carrier == &DataType::BinaryView {
        structure::append_view(builder, value, staging, work)?;
        return Ok(());
    }
    let parts = value.map(|bytes| [bytes]);
    append_flat::<i32>(
        parts.as_ref().map(|parts| &parts[..]),
        builder,
        staging,
        work,
        false,
    )
}

fn append_flat<O: OffsetSizeTrait>(
    value: Option<&[&[u8]]>,
    builder: &mut dyn ArrayBuilder,
    staging: &mut RowStaging<'_>,
    work: &mut EvaluationCheckpoints<'_>,
    wide: bool,
) -> Result<(), RowFailure> {
    let out = builder_as::<GenericBinaryBuilder<O>>(builder)?;
    if let Some(parts) = value {
        let extent = parts
            .iter()
            .try_fold(out.values_slice().len(), |length, part| {
                length
                    .checked_add(part.len())
                    .ok_or(KernelFailure::ResourceExhausted)
            })?;
        if wide {
            i64::try_from(extent).map_err(|_| KernelFailure::ResourceExhausted)?;
        } else {
            crate::selected_copy::checked_utf8_output_offset(extent)?;
        }
        for part in parts {
            for chunk in part.chunks(1024) {
                work.step()?;
                let (old, peak) = capacity(
                    out.values_capacity(),
                    out.values_slice().len() + chunk.len(),
                )?;
                let mut reservation = staging.json.reserve_operation(peak)?;
                out.write_all(chunk)
                    .map_err(|_| internal("Variant CAST has incomplete byte output"))?;
                reconcile_payload(staging, old, out.values_capacity(), &mut reservation)?;
            }
        }
        out.append_value([]);
    } else {
        out.append_null();
    }
    Ok(())
}

fn capacity(old: usize, extent: usize) -> Result<(usize, usize), KernelFailure> {
    let peak = if extent > old {
        old.checked_mul(2)
            .ok_or(KernelFailure::ResourceExhausted)?
            .max(extent)
            .max(8)
    } else {
        0
    };
    Ok((old, peak))
}

fn reconcile_payload(
    staging: &mut RowStaging<'_>,
    old: usize,
    new: usize,
    reservation: &mut crate::opaque_memory::OpaqueReservation,
) -> Result<(), KernelFailure> {
    let live = staging
        .json
        .bytes()
        .checked_add(new - old)
        .ok_or(KernelFailure::ResourceExhausted)?;
    staging.json.reconcile_under_reservation(live, reservation)
}

fn check_text_width(
    text: &str,
    limit: u32,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), RowFailure> {
    for (ordinal, _) in text.chars().enumerate() {
        work.step()?;
        if ordinal >= limit as usize {
            return Err(conversion::bad_cast());
        }
    }
    Ok(())
}

fn check_child_offset(length: usize) -> Result<(), KernelFailure> {
    i32::try_from(length).map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(())
}

fn array_error(error: arrow_schema::ArrowError) -> KernelFailure {
    crate::control_values::AssemblyFailure::arrow("Variant CAST nested assembly", error)
        .into_kernel()
}
