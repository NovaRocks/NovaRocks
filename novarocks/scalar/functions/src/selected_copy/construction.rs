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

//! Construction facts and the original nested Values constructor.
//! Arrow 60.1.0 uses primitive/bytes interleave or MutableArrayData. The nested
//! constructor below borrows the existing multi-source operation's sole invoice.
//! The fixed-byte branch has its own paired, controlled flat writer.
use super::{
    CopyConstructionError, CopyError, CopyMode, CopyObservation, CopyOperationFacts,
    ScratchCoverage, add, mul, mutable_constructor_geometry, take_host, validate_interleave_plan,
};
use crate::kernel_input::EvaluationCheckpoints;
use crate::{KernelControlObservation, KernelEvaluationControl};
use arrow_array::{Array, ArrayRef};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use novarocks_scalar_types::{
    ArrowTypeProfile, ValueLayout, ValueSchemaCreation, ValueTypeError,
    visit_arrow_layout_nodes_observed,
};

pub fn preflight_interleave_construction<H>(
    ty: &DataType,
    sources: &[ArrayRef],
    choices: &[(usize, usize)],
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    preflight_interleave_with_profile(
        ty,
        ArrowTypeProfile::Physical,
        sources,
        choices,
        creation,
        control,
    )
}

/// Observe the original interleave for an already checked typed carrier.
/// The caller retains the complete binding proof. `ty` is the original actual
/// target representation; the layout never substitutes its physical attributes.
pub fn preflight_interleave_for_layout_construction<H>(
    _layout: &ValueLayout,
    ty: &DataType,
    sources: &[ArrayRef],
    choices: &[(usize, usize)],
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    preflight_interleave_with_profile(
        ty,
        ArrowTypeProfile::Value,
        sources,
        choices,
        creation,
        control,
    )
}

fn preflight_interleave_with_profile<H>(
    ty: &DataType,
    profile: ArrowTypeProfile,
    sources: &[ArrayRef],
    choices: &[(usize, usize)],
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    let observed = KernelControlObservation::new(control);
    let mut checkpoints = EvaluationCheckpoints::new(&observed);
    let mut invoice = take_host::CopyInvoiceTotals::default();
    let mut source_metadata = 0;
    // Borrowed metadata geometry covers original to_data/freeze/make_array,
    // source table/header coexistence and private Buffer owners, not source
    // payload. Existing source custody remains the caller's independent hold.
    for source in sources {
        checkpoints.step().map_err(CopyError::Control)?;
        source_metadata = add(
            source_metadata,
            crate::array_backing_geometry::copy_metadata_bytes(source.as_ref(), &mut checkpoints)
                .map_err(CopyError::Control)?,
        )?;
    }
    // The specialized original Interleave::new collects a concrete reference
    // table. Its type is thin, so an exact pointer-width table bounds it.
    let reference_table = mul(sources.len(), size_of::<&dyn Array>())?;
    source_metadata = add(source_metadata, reference_table)?;
    checkpoints.flush().map_err(CopyError::Control)?;
    creation
        .observe_opaque_upper_bound(source_metadata)
        .map_err(CopyConstructionError::Creator)?;
    creation.with_request_ports(|exact, _| {
        let mut request = |layout| exact(layout).map_err(CopyConstructionError::Creator);
        let mut observe = |boundary| {
            if boundary {
                checkpoints.flush()
            } else {
                checkpoints.step()
            }
        };
        let mut work = CopyObservation(
            if profile == ArrowTypeProfile::Value {
                super::WorkObservation::Value(&mut observe)
            } else {
                super::WorkObservation::Legacy(&mut observe)
            },
            None,
            ScratchCoverage::RecursiveSelections,
            Some(&mut invoice),
            Some(&mut request),
        );
        super::guarded_interleave_extent(ty, choices.len())?;
        validate_interleave_plan(ty, sources, choices, &mut work)?;
        if choices.is_empty() {
            // The caller uses the separate empty-constructor invoice. This
            // entry describes only nonempty original interleave selections.
            return Err(
                CopyError::Invalid("empty interleave needs its empty constructor facts").into(),
            );
        }
        if ty.primitive_width().is_some() {
            let width = ty.primitive_width().expect("checked primitive");
            work.3
                .as_deref_mut()
                .expect("same invoice")
                .interleave_exact_payload(mul(choices.len(), width)?)?;
            interleave_validity(sources, choices.len(), &mut work)?;
        } else if matches!(
            ty,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        ) {
            let width = if matches!(ty, DataType::Utf8 | DataType::Binary) {
                4
            } else {
                8
            };
            work.3
                .as_deref_mut()
                .expect("same invoice")
                .interleave_exact_payload(mul(add(choices.len(), 1)?, width)?)?;
            // SAME selected offset span author also validates NULL row spans.
            match ty {
                DataType::Utf8 => {
                    super::interleave_byte_payload::<arrow_array::types::Utf8Type, _>(
                        sources, choices, false, &mut work,
                    )?
                }
                DataType::LargeUtf8 => super::interleave_byte_payload::<
                    arrow_array::types::LargeUtf8Type,
                    _,
                >(sources, choices, true, &mut work)?,
                DataType::Binary => super::interleave_byte_payload::<
                    arrow_array::types::BinaryType,
                    _,
                >(sources, choices, false, &mut work)?,
                DataType::LargeBinary => super::interleave_byte_payload::<
                    arrow_array::types::LargeBinaryType,
                    _,
                >(sources, choices, true, &mut work)?,
                _ => unreachable!("checked byte carrier"),
            }
            interleave_validity(sources, choices.len(), &mut work)?;
        } else {
            // Only Boolean/FixedSizeBinary remain in the existing Values gate.
            // The pinned original uses MutableArrayData with all real sources.
            let mut data = work.scratch::<ArrayData>(sources.len(), None)?;
            for source in sources {
                work.boundary()?;
                work.push(&mut data, source.to_data())?;
                work.boundary()?;
            }
            let mut refs = work.scratch::<&ArrayData>(data.len(), None)?;
            for source in &data {
                work.push(&mut refs, source)?;
                work.step()?;
            }
            mutable_constructor_geometry(&refs, choices.len(), CopyMode::Extend, &mut work)?;
            work.3.as_deref_mut().expect("same invoice").selected_node(
                sources[0].as_ref(),
                choices.len(),
                CopyMode::Extend,
            )?;
        }
        Ok::<_, CopyConstructionError<H>>(())
    })?;
    let facts = invoice.finish(source_metadata)?;
    checkpoints.flush().map_err(CopyError::Control)?;
    creation
        .observe_opaque_upper_bound(facts.operation_peak_bytes())
        .map_err(CopyConstructionError::Creator)?;
    Ok(facts)
}

fn interleave_validity<E: From<CopyError>>(
    sources: &[ArrayRef],
    rows: usize,
    work: &mut CopyObservation<'_, E>,
) -> Result<(), E> {
    // Interleave::new examines all source null_count values even if some
    // sources are not selected; its output bitmap is installed on that fact.
    let mut has_nulls = false;
    for source in sources {
        has_nulls |= source.null_count() != 0;
        work.step()?;
    }
    if has_nulls {
        work.3
            .as_deref_mut()
            .expect("same invoice")
            .interleave_validity(rows)?;
    }
    Ok(())
}

/// Borrow a validated normalized layout before Arrow's sole empty author.
/// No ArrayData or temporary empty array is created by this projection.
pub fn preflight_empty_construction<H>(
    layout: &novarocks_scalar_types::ValueLayout,
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    preflight_null_construction(layout, 0, creation, control)
}

/// The SAME locked Arrow ArrayData::new_null/make_array construction author.
/// This is a construction envelope, not a payload funding or custody receipt.
/// The caller must checkpoint before/after the actual opaque Arrow operation.
pub fn preflight_null_construction<H>(
    layout: &novarocks_scalar_types::ValueLayout,
    rows: usize,
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    let observed = KernelControlObservation::new(control);
    let mut work = EvaluationCheckpoints::new(&observed);
    preflight_null_construction_with_observation(layout, rows, creation, &mut |boundary| {
        if boundary {
            work.flush().map_err(CopyError::Control)
        } else {
            work.step().map_err(CopyError::Control)
        }
        .map_err(CopyConstructionError::Copy)
    })
}

/// The same complete empty-constructor invoice with the caller's original
/// construction/control cause. Unlike structure-only preflight, this includes
/// the zero-row offset buffers of bytes and nested arrays.
pub fn preflight_empty_construction_observed<H>(
    layout: &novarocks_scalar_types::ValueLayout,
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    preflight_null_construction_with_observation(layout, 0, creation, &mut |boundary| {
        observe(boundary).map_err(CopyConstructionError::Creator)
    })
}

fn preflight_null_construction_with_observation<H>(
    layout: &novarocks_scalar_types::ValueLayout,
    rows: usize,
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), CopyConstructionError<H>>,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    let mut invoice = take_host::CopyInvoiceTotals::default();
    let metadata = null_node(layout.data_type(), rows, &mut invoice, false, observe)?;
    let facts = invoice.finish(metadata)?;
    observe(true)?;
    creation
        .observe_opaque_upper_bound(facts.operation_peak_bytes())
        .map_err(CopyConstructionError::Creator)?;
    Ok(facts)
}

/// Only the Arrow constructor's wrapper/header geometry is newly observed.
/// The original caller's null payload allocation/accounting policy is unchanged.
pub fn preflight_null_structure_construction<H>(
    layout: &novarocks_scalar_types::ValueLayout,
    rows: usize,
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    let observed = KernelControlObservation::new(control);
    let mut work = EvaluationCheckpoints::new(&observed);
    let mut invoice = take_host::CopyInvoiceTotals::default();
    let metadata = null_node(
        layout.data_type(),
        rows,
        &mut invoice,
        false,
        &mut |boundary| {
            if boundary {
                work.flush().map_err(CopyError::Control)
            } else {
                work.step().map_err(CopyError::Control)
            }
        },
    )?;
    let facts = invoice.finish(metadata)?;
    work.flush().map_err(CopyError::Control)?;
    creation
        .observe_opaque_upper_bound(facts.metadata_upper_bytes())
        .map_err(CopyConstructionError::Creator)?;
    Ok(facts)
}

/// Size the buffers of Arrow's null-array constructor without building the array.
/// The byte count follows the pinned constructor's buffer geometry and does not
/// authorize any allocation.
pub fn null_array_buffer_capacity(ty: &DataType, rows: usize) -> Result<usize, CopyError> {
    let mut invoice = take_host::CopyInvoiceTotals::default();
    null_node(
        ty,
        rows,
        &mut invoice,
        true,
        &mut |_| Ok::<_, CopyError>(()),
    )?;
    Ok(invoice.zeroed_buffer_capacity())
}

/// Validate the exact null constructor within an already admitted scalar kernel.
pub(crate) fn preflight_null_extent(
    ty: &DataType,
    rows: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), CopyError> {
    let mut invoice = take_host::CopyInvoiceTotals::default();
    let metadata = null_node(ty, rows, &mut invoice, false, &mut |boundary| {
        if boundary { work.flush() } else { work.step() }.map_err(CopyError::Control)
    })?;
    invoice.finish(metadata)?;
    work.flush().map_err(CopyError::Control)
}

pub(super) fn null_node<E: From<CopyError>>(
    ty: &DataType,
    rows: usize,
    invoice: &mut take_host::CopyInvoiceTotals,
    raw_arrow: bool,
    work: &mut impl FnMut(bool) -> Result<(), E>,
) -> Result<usize, E> {
    // Arrow 60.1.0 ArrayData::new_empty is exactly new_null(type, 0).
    // One zeroed Buffer constructor rounds its actual requested extent once;
    // no append/growth or guessed average value width enters this model.
    work(false)?;
    let bits = add(rows / 8, usize::from(!rows.is_multiple_of(8)))?;
    let (buffers, children, nulls) = if let Some(width) = ty.primitive_width() {
        invoice.empty_offsets(mul(width, rows)?)?;
        (1, 0, true)
    } else {
        match ty {
            DataType::Null => (0, 0, false),
            DataType::Boolean => {
                invoice.empty_offsets(bits)?;
                (1, 0, true)
            }
            DataType::FixedSizeBinary(width) => {
                let width = usize::try_from(*width)
                    .map_err(|_| CopyError::Invalid("copy frozen carrier has a negative width"))?;
                invoice.empty_offsets(mul(width, rows)?)?;
                (1, 0, true)
            }
            DataType::Utf8View | DataType::BinaryView => {
                invoice.empty_offsets(mul(rows, 16)?)?;
                (1, 0, true)
            }
            DataType::Utf8 | DataType::Binary => {
                invoice.empty_offsets(mul(add(rows, 1)?, 4)?)?;
                (2, 0, true)
            }
            DataType::LargeUtf8 | DataType::LargeBinary => {
                invoice.empty_offsets(mul(add(rows, 1)?, 8)?)?;
                (2, 0, true)
            }
            DataType::List(_) | DataType::Map(_, _) => {
                invoice.empty_offsets(mul(add(rows, 1)?, 4)?)?;
                (1, 1, true)
            }
            DataType::LargeList(_) => {
                invoice.empty_offsets(mul(add(rows, 1)?, 8)?)?;
                (1, 1, true)
            }
            DataType::ListView(_) | DataType::LargeListView(_) => {
                let width = if matches!(ty, DataType::ListView(_)) {
                    4
                } else {
                    8
                };
                invoice.empty_offsets(mul(rows, width)?)?;
                invoice.empty_offsets(mul(rows, width)?)?;
                (2, 1, true)
            }
            DataType::FixedSizeList(_, _) => (0, 1, true),
            DataType::Struct(fields) => (0, fields.len(), true),
            DataType::Union(fields, mode) => {
                if fields.is_empty() && !(raw_arrow && rows == 0) {
                    return Err(
                        CopyError::Invalid("empty Union lacks Arrow constructor child").into(),
                    );
                }
                invoice.empty_offsets(rows)?;
                if *mode == arrow_schema::UnionMode::Dense {
                    super::limit(rows, i32::MAX as usize, super::CopyLayout::DenseUnion)?;
                    invoice.empty_offsets(mul(rows, 4)?)?;
                }
                (
                    if *mode == arrow_schema::UnionMode::Dense {
                        2
                    } else {
                        1
                    },
                    fields.len(),
                    false,
                )
            }
            DataType::Dictionary(key, _) if raw_arrow => {
                let width = key
                    .primitive_width()
                    .ok_or(CopyError::Invalid("copy frozen primitive width is absent"))?;
                invoice.empty_offsets(mul(width, rows)?)?;
                (1, 1, true)
            }
            DataType::RunEndEncoded(ends, _) if raw_arrow => {
                let maximum = match ends.data_type() {
                    DataType::Int16 => i16::MAX as usize,
                    DataType::Int32 => i32::MAX as usize,
                    DataType::Int64 => super::offset_max(true),
                    _ => {
                        return Err(CopyError::Invalid(
                            "null run-end has no original index carrier",
                        )
                        .into());
                    }
                };
                super::limit(rows, maximum, super::CopyLayout::RunEnd)?;
                (0, 2, false)
            }
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) => {
                return Err(CopyError::Invalid(
                    "null construction requires normalized value layout",
                )
                .into());
            }
            other => return Err(CopyError::unsupported(other).into()),
        }
    };
    if nulls {
        invoice.empty_offsets(bits)?;
    }
    let mut metadata = crate::arrow_result_custody::custody_typed_node_metadata_upper_bound(
        ty, buffers, nulls, children,
    )
    .map_err(CopyError::Control)?;
    match ty {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => {
            metadata = add(
                metadata,
                null_node(field.data_type(), 0, invoice, raw_arrow, work)?,
            )?;
        }
        DataType::FixedSizeList(field, width) => {
            let width = usize::try_from(*width)
                .map_err(|_| CopyError::Invalid("copy frozen carrier has a negative width"))?;
            metadata = add(
                metadata,
                null_node(
                    field.data_type(),
                    mul(rows, width)?,
                    invoice,
                    raw_arrow,
                    work,
                )?,
            )?;
        }
        DataType::Struct(fields) => {
            for field in fields {
                metadata = add(
                    metadata,
                    null_node(field.data_type(), rows, invoice, raw_arrow, work)?,
                )?;
            }
        }
        DataType::Union(fields, mode) => {
            for (index, (_, field)) in fields.iter().enumerate() {
                let child_rows = if index == 0 || *mode == arrow_schema::UnionMode::Sparse {
                    rows
                } else {
                    0
                };
                metadata = add(
                    metadata,
                    null_node(field.data_type(), child_rows, invoice, raw_arrow, work)?,
                )?;
            }
        }
        DataType::Dictionary(_, value) if raw_arrow => {
            metadata = add(metadata, null_node(value, 0, invoice, raw_arrow, work)?)?;
        }
        DataType::RunEndEncoded(ends, values) if raw_arrow => {
            if rows == 0 {
                metadata = add(
                    metadata,
                    null_node(ends.data_type(), 0, invoice, raw_arrow, work)?,
                )?;
                metadata = add(
                    metadata,
                    null_node(values.data_type(), 0, invoice, raw_arrow, work)?,
                )?;
            } else {
                work(false)?;
                invoice.empty_offsets(
                    ends.data_type()
                        .primitive_width()
                        .ok_or(CopyError::Invalid("copy frozen primitive width is absent"))?,
                )?;
                metadata = add(
                    metadata,
                    take_host::result_node_metadata_upper(ends.data_type(), 1, false, 0)?,
                )?;
                metadata = add(
                    metadata,
                    null_node(values.data_type(), 1, invoice, raw_arrow, work)?,
                )?;
            }
        }
        _ => {}
    }
    Ok(metadata)
}

/// The caller has already requested the actual primitive Vec backing. Its
/// move into ScalarBuffer constructs only the locked private Buffer ownership
/// metadata. An independently allocated array wrapper is a separate request.
pub fn preflight_primitive_vec_adoption_construction<H>(
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<(), CopyConstructionError<H>> {
    control.checkpoint(0).map_err(CopyError::Control)?;
    let metadata = crate::arrow_result_custody::custody_node_metadata_upper_bound(1, false, 0)
        .map_err(CopyError::Control)?;
    creation
        .observe_opaque_upper_bound(metadata)
        .map_err(CopyConstructionError::Creator)
}

/// Borrowed Arrow representation for the original constructor. This entry
/// supplies structure geometry only; it never declares a semantic value type.
pub fn preflight_null_arrow_structure_observed<H>(
    ty: &DataType,
    rows: usize,
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    let mut invoice = take_host::CopyInvoiceTotals::default();
    let metadata = null_node(ty, rows, &mut invoice, true, &mut |boundary| {
        observe(boundary).map_err(CopyConstructionError::Creator)
    })?;
    let facts = invoice.finish(metadata)?;
    observe(true).map_err(CopyConstructionError::Creator)?;
    creation
        .observe_opaque_upper_bound(metadata)
        .map_err(CopyConstructionError::Creator)?;
    Ok(facts)
}
pub fn preflight_null_structure_construction_observed<H>(
    layout: &novarocks_scalar_types::ValueLayout,
    rows: usize,
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<CopyOperationFacts, CopyConstructionError<H>> {
    preflight_null_arrow_structure_observed(layout.data_type(), rows, creation, observe)
}
pub fn preflight_primitive_vec_adoption_construction_observed<H>(
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<(), CopyConstructionError<H>> {
    crate::arrow_result_custody::preflight_buffer_adoption_structure(creation, observe)
}
/// Metadata for one actual Arrow node, without payload allocation or semantic
/// inference. Child nodes and their payloads must be constructed and observed
/// separately. The envelope includes private Buffer owners, the concrete
/// Array Arc and this node's retained child-reference table. Preflight before
/// allocating that table; do not invoice those same headers/table twice.
pub fn preflight_arrow_node_structure_construction<H>(
    ty: &DataType,
    has_nulls: bool,
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<(), CopyConstructionError<H>> {
    observe(false).map_err(CopyConstructionError::Creator)?;
    let (buffers, children) = if ty.primitive_width().is_some() {
        (1, 0)
    } else {
        match ty {
            DataType::Null => (0, 0),
            DataType::Boolean | DataType::FixedSizeBinary(_) => (1, 0),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
                (2, 0)
            }
            DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => (1, 1),
            DataType::Struct(fields) => (0, fields.len()),
            _ => return Err(CopyError::unsupported(ty).into()),
        }
    };
    let metadata = take_host::result_node_metadata_upper(
        ty,
        buffers,
        has_nulls && *ty != DataType::Null,
        children,
    )?;
    observe(true).map_err(CopyConstructionError::Creator)?;
    creation
        .observe_opaque_upper_bound(metadata)
        .map_err(CopyConstructionError::Creator)
}

/// The flat constructor retains its existing admissible carrier set while
/// sharing the original one-node metadata arithmetic with nested construction.
pub fn preflight_flat_arrow_structure_construction<H>(
    ty: &DataType,
    has_nulls: bool,
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<(), CopyConstructionError<H>> {
    if ty.primitive_width().is_some()
        || matches!(
            ty,
            DataType::Boolean
                | DataType::FixedSizeBinary(_)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
        )
    {
        preflight_arrow_node_structure_construction(ty, has_nulls, creation, observe)
    } else {
        observe(false).map_err(CopyConstructionError::Creator)?;
        Err(CopyError::unsupported(ty).into())
    }
}
pub fn preflight_flat_array_structure_construction<H>(
    layout: &novarocks_scalar_types::ValueLayout,
    has_nulls: bool,
    creation: &mut ValueSchemaCreation<'_, H>,
    observe: &mut impl FnMut(bool) -> Result<(), H>,
) -> Result<(), CopyConstructionError<H>> {
    preflight_flat_arrow_structure_construction(layout.data_type(), has_nulls, creation, observe)
}

/// The original VALUES gather-index entry uses the same primitive adoption
/// body. Its caller separately observes the actual UInt64 Vec payload.
pub fn preflight_uint64_indices_construction<H>(
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<(), CopyConstructionError<H>> {
    preflight_primitive_vec_adoption_construction(creation, control)
}

/// Select the original flat Interleave or multi-source Mutable constructor.
/// Exact source attributes and actual range/dictionary/offset extents remain
/// the construction author's responsibility, separate from this type gate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ValuesCopyKind {
    Interleave,
    Extend,
}

pub fn values_copy_kind_observed(
    ty: &DataType,
    observe: impl FnMut() -> Result<(), crate::KernelFailure>,
) -> Result<ValuesCopyKind, CopyError> {
    values_copy_kind_with_profile(ty, ArrowTypeProfile::Physical, observe)
}

/// Select the existing constructor for an already checked typed carrier.
/// The caller owns its complete binding proof; the original actual type keeps
/// its encoding and physical attributes. The layout selects value depth only.
pub fn values_copy_kind_for_layout_observed(
    _layout: &ValueLayout,
    ty: &DataType,
    observe: impl FnMut() -> Result<(), crate::KernelFailure>,
) -> Result<ValuesCopyKind, CopyError> {
    values_copy_kind_with_profile(ty, ArrowTypeProfile::Value, observe)
}

fn values_copy_kind_with_profile(
    ty: &DataType,
    profile: ArrowTypeProfile,
    mut observe: impl FnMut() -> Result<(), crate::KernelFailure>,
) -> Result<ValuesCopyKind, CopyError> {
    enum VisitError {
        Type,
        Caller(CopyError),
    }
    impl From<ValueTypeError> for VisitError {
        fn from(_: ValueTypeError) -> Self {
            Self::Type
        }
    }
    visit_arrow_layout_nodes_observed(ty, profile, |ty, _| {
        observe().map_err(|cause| VisitError::Caller(CopyError::Control(cause)))?;
        if ty.primitive_width().is_some()
            || matches!(
                ty,
                DataType::Null
                    | DataType::Boolean
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::Utf8View
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
                    | DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::ListView(_)
                    | DataType::LargeListView(_)
                    | DataType::FixedSizeList(..)
                    | DataType::Map(..)
                    | DataType::Struct(_)
                    | DataType::Dictionary(..)
                    | DataType::RunEndEncoded(..)
            )
            || matches!(ty, DataType::Union(fields, _) if !fields.is_empty())
        {
            Ok(())
        } else {
            Err(VisitError::Caller(CopyError::unsupported(ty)))
        }
    })
    .map_err(|error| match error {
        VisitError::Type => {
            CopyError::Invalid("Values copy type violates the Arrow layout contract")
        }
        VisitError::Caller(error) => error,
    })?;
    Ok(
        if ty.primitive_width().is_some()
            || matches!(
                ty,
                DataType::Boolean
                    | DataType::FixedSizeBinary(_)
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Binary
                    | DataType::LargeBinary
            )
        {
            ValuesCopyKind::Interleave
        } else {
            ValuesCopyKind::Extend
        },
    )
}

/// Execute selected Values through the original nested author or its fixed-byte
/// writer. The compiler's constant backing and runtime's mixed
/// cells share this actual constructor. Source payload custody stays with the
/// caller's original retained holds; this port creates no memory authority.
pub fn copy_nested_values_construction<H>(
    sources: &[ArrayRef],
    choices: &[(usize, usize)],
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, CopyConstructionError<H>> {
    copy_nested_values_with_layout(None, sources, choices, creation, control)
}

/// Execute the same nested author after the caller has verified complete
/// value bindings. Actual sources retain their original exact comparison;
/// the layout selects semantic depth without becoming a carrier byte author.
pub fn copy_nested_values_for_layout_construction<H>(
    layout: &ValueLayout,
    sources: &[ArrayRef],
    choices: &[(usize, usize)],
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, CopyConstructionError<H>> {
    copy_nested_values_with_layout(Some(layout), sources, choices, creation, control)
}

fn copy_nested_values_with_layout<H>(
    expected: Option<&ValueLayout>,
    sources: &[ArrayRef],
    choices: &[(usize, usize)],
    creation: &mut ValueSchemaCreation<'_, H>,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, CopyConstructionError<H>> {
    if sources
        .first()
        .is_some_and(|source| matches!(source.data_type(), DataType::FixedSizeBinary(_)))
    {
        return super::fixed_binary::copy_selected(sources, choices, creation, control);
    }
    fn reserve<T, H>(
        count: usize,
        creation: &mut ValueSchemaCreation<'_, H>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Vec<T>, CopyConstructionError<H>> {
        let layout = std::alloc::Layout::array::<T>(count)
            .map_err(|source| CopyError::layout::<T>(count, source))?;
        work.flush().map_err(CopyError::Control)?;
        creation
            .request_layout(layout)
            .map_err(CopyConstructionError::Creator)?;
        let mut values = Vec::new();
        values.try_reserve_exact(count).map_err(|source| {
            CopyError::Control(crate::KernelFailure::from_domain(
                crate::allocation_failure::AllocationRefusal::new("nested Values scratch", source),
            ))
        })?;
        work.flush().map_err(CopyError::Control)?;
        Ok(values)
    }
    let observed = KernelControlObservation::new(control);
    let mut work = EvaluationCheckpoints::new(&observed);
    work.flush().map_err(CopyError::Control)?;
    let mut borrowed = reserve::<&dyn Array, H>(sources.len(), creation, &mut work)?;
    for source in sources {
        borrowed.push(source.as_ref());
        work.step().map_err(CopyError::Control)?;
    }
    let mut segments = reserve::<super::ExtendSegment, H>(choices.len(), creation, &mut work)?;
    for &(source, row) in choices {
        segments.push(super::ExtendSegment {
            source,
            start: row,
            len: 1,
            repeats: 1,
            nulls: 0,
        });
        work.step().map_err(CopyError::Control)?;
    }
    work.flush().map_err(CopyError::Control)?;
    super::preflight_extend_multi_construction_with_layout(
        &borrowed,
        &segments,
        choices.len(),
        expected,
        creation,
        &observed,
    )?;
    let mut data = reserve::<ArrayData, H>(sources.len(), creation, &mut work)?;
    for source in sources {
        work.flush().map_err(CopyError::Control)?;
        data.push(source.to_data());
        work.flush().map_err(CopyError::Control)?;
    }
    let mut refs = reserve::<&ArrayData, H>(data.len(), creation, &mut work)?;
    for source in &data {
        refs.push(source);
        work.step().map_err(CopyError::Control)?;
    }
    work.flush().map_err(CopyError::Control)?;
    let mut output = arrow_data::transform::MutableArrayData::new(refs, true, choices.len());
    work.flush().map_err(CopyError::Control)?;
    for &(source, row) in choices {
        work.flush().map_err(CopyError::Control)?;
        output
            .try_extend(
                source,
                row,
                row.checked_add(1)
                    .ok_or_else(|| CopyError::arithmetic(Some(row as u128 + 1)))?,
            )
            .map_err(|source| {
                CopyError::Control(
                    crate::control_values::AssemblyFailure::arrow("nested Values copy", source)
                        .into_kernel(),
                )
            })?;
        // Only successful extension reaches the following checkpoint. The
        // existing assembly source channel owns the unchanged SDK ArrowError.

        work.flush().map_err(CopyError::Control)?;
    }
    let output = arrow_array::make_array(output.freeze());
    work.finish().map_err(CopyError::Control)?;
    Ok(output)
}

#[cfg(test)]
mod tests;
