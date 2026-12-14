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

//! Pure cumulative request facts for one original ScalarV1 wrapper call.
//! These facts authorize no allocation. The exact prepared implementation
//! selects a closed source; the runtime must separately prove its controller
//! and actual Arrow carriers and acquire its own account's grant.
//! Estimates of private Arrow allocations use the reviewed dependency configuration
//! for admission (ADR-0190). The memory subsystem owns actual allocation accounting.

use std::alloc::Layout;
use std::any::TypeId;
use std::fmt;
use std::mem::size_of;

use arrow_array::{Int8Array, Int16Array, Int32Array, Int64Array};
use arrow_buffer::Buffer;
use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};

#[cfg(test)]
mod profile;

/// Arithmetic refusal and source/model defects remain distinct from a
/// kernel's original SQL result and from a runtime funding refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScalarResourceError {
    Arithmetic,
    SourceModel(&'static str),
    Invariant(&'static str),
}
impl fmt::Display for ScalarResourceError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Arithmetic => out.write_str("scalar invocation request extent overflow"),
            Self::SourceModel(detail) | Self::Invariant(detail) => out.write_str(detail),
        }
    }
}
impl std::error::Error for ScalarResourceError {}

/// Cumulative payload Layout bytes and nonzero physical request count. The
/// host composes its attribution extension once, outside this pure author.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScalarInvocationRequestFacts {
    bytes: usize,
    requests: usize,
}
impl ScalarInvocationRequestFacts {
    pub const fn bytes(self) -> usize {
        self.bytes
    }
    pub const fn requests(self) -> usize {
        self.requests
    }
}

/// A positive source is constructible only by this library's audited owner.
/// It encloses ScalarEvaluationInstance::evaluate, including its empty
/// constructor, validation, failure latch and bounded static diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScalarInvocationResourceProfile {
    source: Source,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Source {
    Int64Shift,
    NarrowShift(NarrowShiftWidth),
    Bitwise {
        operation: crate::bit_numeric::BitwiseOp,
        width: BitwiseWidth,
    },
    MvNumericTransition(PrimitiveBuilderOutput),
    MvExtremumTransition {
        value: PrimitiveBuilderOutput,
        repair_bit: bool,
    },
    PrimitiveBuilder {
        output: PrimitiveBuilderOutput,
        row_errors: bool,
        inputs: Option<&'static RowInput>,
    },
}
/// Fixed readers carry their actual Arrow type in a static tuple description.
/// The scalar wrapper still owns exact declaration, shape and NULL checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowInput {
    Empty,
    Exact(TypeId),
    Pair(&'static Self, &'static Self),
    /// One input with a declaration-dependent layout (for example Temporal).
    Declared,
    /// Variable payloads can require a host-owned diagnostic.
    Variable,
    Variadic,
}

impl RowInput {
    pub(crate) const fn fixed_diagnostics(self) -> bool {
        match self {
            Self::Pair(left, right) => left.fixed_diagnostics() && right.fixed_diagnostics(),
            Self::Variable | Self::Variadic => false,
            _ => true,
        }
    }

    fn arity(self) -> Option<usize> {
        match self {
            Self::Empty => Some(0),
            Self::Pair(left, right) => left.arity()?.checked_add(right.arity()?),
            Self::Variadic => None,
            _ => Some(1),
        }
    }

    fn matches(self, args: &mut std::slice::Iter<'_, crate::EvaluatedArgument<'_>>) -> bool {
        match self {
            Self::Empty | Self::Variadic => true,
            Self::Pair(left, right) => left.matches(args) && right.matches(args),
            Self::Exact(id) => args
                .next()
                .is_some_and(|arg| arg.array().as_any().type_id() == id),
            Self::Declared | Self::Variable => args.next().is_some(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrimitiveBuilderOutput {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Real,
    Double,
    Decimal128,
    Decimal256,
    Date32,
    TimestampMicros,
    FixedSizeBinary(usize),
    FixedSizeBinary16,
    FixedSizeBinary32,
}

impl PrimitiveBuilderOutput {
    pub(crate) fn layout(self) -> Result<(Option<usize>, usize), ScalarResourceError> {
        use arrow_array::{
            BooleanArray, Decimal128Array, Decimal256Array, FixedSizeBinaryArray, Float32Array,
            Float64Array, Int8Array, Int16Array, Int32Array,
        };

        Ok(match self {
            Self::Boolean => (None, array_arc_bytes_for::<BooleanArray>()?),
            Self::Int8 => (Some(1), array_arc_bytes_for::<Int8Array>()?),
            Self::Int16 => (Some(2), array_arc_bytes_for::<Int16Array>()?),
            Self::Int32 => (Some(4), array_arc_bytes_for::<Int32Array>()?),
            Self::Int64 => (Some(8), array_arc_bytes_for::<Int64Array>()?),
            Self::Real => (Some(4), array_arc_bytes_for::<Float32Array>()?),
            Self::Double => (Some(8), array_arc_bytes_for::<Float64Array>()?),
            Self::Decimal128 => (Some(16), array_arc_bytes_for::<Decimal128Array>()?),
            Self::Decimal256 => (Some(32), array_arc_bytes_for::<Decimal256Array>()?),
            Self::Date32 => (Some(4), array_arc_bytes_for::<arrow_array::Date32Array>()?),
            Self::TimestampMicros => (
                Some(8),
                array_arc_bytes_for::<arrow_array::TimestampMicrosecondArray>()?,
            ),
            Self::FixedSizeBinary(width) => {
                (Some(width), array_arc_bytes_for::<FixedSizeBinaryArray>()?)
            }
            Self::FixedSizeBinary16 => (Some(16), array_arc_bytes_for::<FixedSizeBinaryArray>()?),
            Self::FixedSizeBinary32 => (Some(32), array_arc_bytes_for::<FixedSizeBinaryArray>()?),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BitwiseWidth {
    Int8,
    Int16,
    Int32,
    Int64,
}
impl BitwiseWidth {
    fn narrow(self) -> Option<NarrowShiftWidth> {
        match self {
            Self::Int8 => Some(NarrowShiftWidth::Int8),
            Self::Int16 => Some(NarrowShiftWidth::Int16),
            Self::Int32 => Some(NarrowShiftWidth::Int32),
            Self::Int64 => None,
        }
    }
    fn matches(self, array: &dyn arrow_array::Array) -> bool {
        match self.narrow() {
            Some(width) => width.matches(array),
            None => array.as_any().is::<Int64Array>(),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NarrowShiftWidth {
    Int8,
    Int16,
    Int32,
}
impl NarrowShiftWidth {
    const fn bytes(self) -> usize {
        match self {
            Self::Int8 => 1,
            Self::Int16 => 2,
            Self::Int32 => 4,
        }
    }
    fn array_arc_bytes(self) -> Result<usize, ScalarResourceError> {
        match self {
            Self::Int8 => array_arc_bytes_for::<Int8Array>(),
            Self::Int16 => array_arc_bytes_for::<Int16Array>(),
            Self::Int32 => array_arc_bytes_for::<Int32Array>(),
        }
    }
    fn matches(self, array: &dyn arrow_array::Array) -> bool {
        match self {
            Self::Int8 => array.as_any().is::<Int8Array>(),
            Self::Int16 => array.as_any().is::<Int16Array>(),
            Self::Int32 => array.as_any().is::<Int32Array>(),
        }
    }
}
impl ScalarInvocationResourceProfile {
    pub(crate) const fn int64_shift() -> Self {
        Self {
            source: Source::Int64Shift,
        }
    }

    pub(crate) const fn narrow_shift(width: NarrowShiftWidth) -> Self {
        Self {
            source: Source::NarrowShift(width),
        }
    }

    pub(crate) const fn bitwise(
        operation: crate::bit_numeric::BitwiseOp,
        width: BitwiseWidth,
    ) -> Self {
        Self {
            source: Source::Bitwise { operation, width },
        }
    }

    pub(crate) const fn primitive_builder(
        output: PrimitiveBuilderOutput,
        row_errors: bool,
    ) -> Self {
        Self {
            source: Source::PrimitiveBuilder {
                output,
                row_errors,
                inputs: None,
            },
        }
    }

    pub(crate) const fn row_builder(
        output: PrimitiveBuilderOutput,
        row_errors: bool,
        inputs: &'static RowInput,
    ) -> Self {
        Self {
            source: Source::PrimitiveBuilder {
                output,
                row_errors,
                inputs: Some(inputs),
            },
        }
    }

    pub(crate) const fn mv_sum_transition(wide: bool) -> Self {
        Self {
            source: Source::MvNumericTransition(if wide {
                PrimitiveBuilderOutput::FixedSizeBinary32
            } else {
                PrimitiveBuilderOutput::FixedSizeBinary16
            }),
        }
    }

    pub(crate) const fn mv_boolean_transition() -> Self {
        Self {
            source: Source::MvNumericTransition(PrimitiveBuilderOutput::Int64),
        }
    }

    pub(crate) const fn mv_extremum_transition(
        value: PrimitiveBuilderOutput,
        repair_bit: bool,
    ) -> Self {
        Self {
            source: Source::MvExtremumTransition { value, repair_bit },
        }
    }

    /// No arrays, diagnostics, formatting or other heap objects are created.
    /// All valid constant/column mappings, sparse selections, NULLs and count
    /// values have this same envelope. Preexisting input storage is excluded.
    pub fn requests(
        self,
        selected_rows: usize,
    ) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
        match self.source {
            Source::MvNumericTransition(output) => {
                mv_numeric_transition_requests(selected_rows, output)
            }
            Source::MvExtremumTransition { value, repair_bit } => {
                let fields = [
                    PrimitiveBuilderOutput::Boolean,
                    value,
                    PrimitiveBuilderOutput::Int64,
                    PrimitiveBuilderOutput::Int64,
                ];
                primitive_struct_requests(selected_rows, &fields[usize::from(!repair_bit)..])
            }
            Source::PrimitiveBuilder {
                output, row_errors, ..
            } => primitive_builder_requests(selected_rows, output, row_errors),
            Source::Int64Shift => int64_shift_requests(selected_rows),
            Source::NarrowShift(width) => narrow_shift_requests(selected_rows, width),
            // The original shared integer finish has the same requests.
            // Its caller's arity and carriers are independently recognized.
            Source::Bitwise { width, .. } => match width.narrow() {
                Some(width) => narrow_shift_requests(selected_rows, width),
                None => int64_shift_requests(selected_rows),
            },
        }
    }

    /// Tie the source premise to the SAME borrowed arguments the original
    /// continuation will receive. Lawful Arrow as_any exposes its actual
    /// carrier; no input Arc, row, bitmap or decoded value is constructed.
    /// Shape, NULL, row errors and count values stay with the original wrapper.
    pub fn requests_for(
        self,
        selection: crate::Selection<'_>,
        arguments: &[crate::EvaluatedArgument<'_>],
    ) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
        match self.source {
            Source::PrimitiveBuilder {
                inputs: Some(inputs),
                ..
            } => {
                // A wrong arity exits at the wrapper before any carrier access.
                // Still check the output arithmetic for every invocation.
                if inputs.arity() == Some(arguments.len()) && !inputs.matches(&mut arguments.iter())
                {
                    return Err(ScalarResourceError::Invariant(
                        "prepared row reader has a different actual Arrow carrier",
                    ));
                }
            }
            // The wrapper checks requiredness and each fixed input layout
            // before invoking the prepared primitive or fixed-row kernel.
            Source::PrimitiveBuilder { .. }
            | Source::MvNumericTransition(_)
            | Source::MvExtremumTransition { .. } => {}
            Source::Int64Shift => {
                // Original wrong arity exits before reading any argument.
                // Do not inspect unrelated carriers or reorder that failure.
                if arguments.len() == 2
                    && (!arguments[0].array().as_any().is::<Int64Array>()
                        || !arguments[1].array().as_any().is::<Int32Array>())
                {
                    return Err(ScalarResourceError::Invariant(
                        "prepared Int64 shift source has a different actual Arrow carrier",
                    ));
                }
            }
            Source::NarrowShift(width) => {
                if arguments.len() == 2
                    && (!width.matches(arguments[0].array().as_ref())
                        || !arguments[1].array().as_any().is::<Int32Array>())
                {
                    return Err(ScalarResourceError::Invariant(
                        "prepared narrow shift source has a different actual Arrow carrier",
                    ));
                }
            }
            Source::Bitwise { operation, width } => {
                // NOT borrows one carrier; binary operations borrow two of
                // the SAME width. Wrong arity stays with the original wrapper.
                if arguments.len() == operation.arity()
                    && arguments
                        .iter()
                        .any(|argument| !width.matches(argument.array().as_ref()))
                {
                    return Err(ScalarResourceError::Invariant(
                        "prepared bitwise source has a different actual Arrow carrier",
                    ));
                }
            }
        }
        self.requests(selection.len())
    }
}

fn checked_add(left: usize, right: usize) -> Result<usize, ScalarResourceError> {
    left.checked_add(right)
        .ok_or(ScalarResourceError::Arithmetic)
}

fn array_arc_bytes() -> Result<usize, ScalarResourceError> {
    array_arc_bytes_for::<Int64Array>()
}

fn array_arc_bytes_for<T>() -> Result<usize, ScalarResourceError> {
    arc_layout(Layout::new::<T>())
        .map(|layout| layout.size())
        .map_err(|error| match error {
            LayoutResourceError::SourceModel => {
                ScalarResourceError::SourceModel("scalar Arc compiler source model drift")
            }
            _ => ScalarResourceError::Arithmetic,
        })
}

fn rounded_buffer_bytes(bytes: usize) -> Result<usize, ScalarResourceError> {
    let rounded = (checked_add(bytes, 63)? / 64)
        .checked_mul(64)
        .ok_or(ScalarResourceError::Arithmetic)?;
    Layout::from_size_align(rounded, 64).map_err(|_| ScalarResourceError::Arithmetic)?;
    Ok(rounded)
}

fn empty_shift_requests(
    array_arc: usize,
) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
    // The original empty wrapper skips the owner and its cast. Its literal
    // Buffer Vec, two zero-payload Bytes Arcs, actual array Arc, optional
    // force_validate BufferSpec Vec and first diagnostic remain distinct.
    let metadata = checked_add(
        checked_add(128, array_arc)?,
        crate::MAX_ROW_ERROR_MESSAGE_BYTES,
    )?;
    Ok(ScalarInvocationRequestFacts {
        bytes: checked_add(
            checked_add(metadata, size_of::<Buffer>())?,
            size_of::<arrow_data::BufferSpec>(),
        )?,
        requests: 6,
    })
}

fn primitive_builder_requests(
    rows: usize,
    output: PrimitiveBuilderOutput,
    row_errors: bool,
) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
    let (width, array_arc) = output.layout()?;
    if rows == 0 {
        return empty_shift_requests(array_arc);
    }
    let bitmap = rounded_buffer_bytes(checked_add(rows, 7)? / 8)?;
    let values = match width {
        Some(width) => rounded_buffer_bytes(
            rows.checked_mul(width)
                .ok_or(ScalarResourceError::Arithmetic)?,
        )?,
        None => bitmap,
    };
    // The builders adopt a fixed values buffer and at most one validity
    // buffer. Finishing adds their Bytes Arcs, a Buffer Vec and the array Arc.
    let buffer_vec = Layout::array::<Buffer>(4)
        .map_err(|_| ScalarResourceError::Arithmetic)?
        .size();
    let metadata = checked_add(
        checked_add(128, array_arc)?,
        checked_add(buffer_vec, size_of::<arrow_data::BufferSpec>())?,
    )?;
    let diagnostics = if row_errors {
        // At most one original row journal entry per selected row. A partial
        // journal can be shrunk to its final size when published as a Box.
        let entry = checked_add(
            checked_add(
                size_of::<crate::RowDataError>(),
                size_of::<crate::RowDataError>(),
            )?,
            crate::MAX_ROW_ERROR_MESSAGE_BYTES,
        )?;
        rows.checked_mul(entry)
            .ok_or(ScalarResourceError::Arithmetic)?
    } else {
        0
    };
    Ok(ScalarInvocationRequestFacts {
        bytes: checked_add(
            checked_add(
                checked_add(values, bitmap)?,
                checked_add(metadata, diagnostics)?,
            )?,
            crate::MAX_ROW_ERROR_MESSAGE_BYTES,
        )?,
        requests: if row_errors {
            checked_add(10, rows)?
        } else {
            8
        },
    })
}

fn mv_numeric_transition_requests(
    rows: usize,
    first: PrimitiveBuilderOutput,
) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
    primitive_struct_requests(rows, &[first, PrimitiveBuilderOutput::Int64])
}

fn primitive_struct_requests(
    rows: usize,
    fields: &[PrimitiveBuilderOutput],
) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
    let (mut bytes, mut requests) = (0, 0);
    for field in fields {
        let current = primitive_builder_requests(rows, *field, false)?;
        bytes = checked_add(bytes, current.bytes)?;
        requests = checked_add(requests, current.requests)?;
    }
    let struct_arc = array_arc_bytes_for::<arrow_array::StructArray>()?;
    let child_refs = Layout::array::<arrow_array::ArrayRef>(fields.len())
        .map_err(|_| ScalarResourceError::Arithmetic)?
        .size();
    // The output adopts these Arrow child arrays. The zero-row wrapper
    // also constructs their ArrayData-backed empty carriers before adoption.
    let empty_children = if rows == 0 {
        Layout::array::<arrow_data::ArrayData>(fields.len())
            .map_err(|_| ScalarResourceError::Arithmetic)?
            .size()
    } else {
        0
    };
    Ok(ScalarInvocationRequestFacts {
        bytes: checked_add(
            bytes,
            checked_add(checked_add(struct_arc, child_refs)?, empty_children)?,
        )?,
        requests: checked_add(requests, if rows == 0 { 3 } else { 2 })?,
    })
}

fn narrow_shift_requests(
    rows: usize,
    width: NarrowShiftWidth,
) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
    let array_arc = width.array_arc_bytes()?;
    if rows == 0 {
        return empty_shift_requests(array_arc);
    }
    let intermediate = int64_shift_requests(rows)?;
    // Arrow 60 unary_opt adopts an exact Vec rather than a rounded BufferBuilder.
    let values = rows
        .checked_mul(width.bytes())
        .ok_or(ScalarResourceError::Arithmetic)?;
    let bitmap = rounded_buffer_bytes(checked_add(rows, 7)? / 8)?;
    // Original safe unary_opt builds an exact values Vec and rounded validity,
    // including validity for all-valid input. Neither reuses the intermediate values
    // or lazy bitmap. Finishing transfers each backing to a new Bytes Arc;
    // the original cast then allocates the actual narrow array Arc.
    let additional = checked_add(checked_add(checked_add(values, bitmap)?, 128)?, array_arc)?;
    Ok(ScalarInvocationRequestFacts {
        bytes: checked_add(intermediate.bytes, additional)?,
        requests: checked_add(intermediate.requests, 5)?,
    })
}

fn int64_shift_requests(rows: usize) -> Result<ScalarInvocationRequestFacts, ScalarResourceError> {
    let array_arc = array_arc_bytes()?;
    // The reviewed Arrow layout allows 32 bytes for Deallocation, 16 for
    // the Bytes pointer and length, and 16 for its Arc header per buffer.
    let two_buffer_arcs = 128;
    // Actual runtime checkpoints return only success/inline Cancelled after
    // the non-cloning predicate. The first static diagnostic exits; a local
    // Cancelled latch/footer allocates nothing. Arbitrary dyn controls are
    // not covered by this source premise.
    let diagnostic = crate::MAX_ROW_ERROR_MESSAGE_BYTES;
    let metadata = checked_add(checked_add(two_buffer_arcs, array_arc)?, diagnostic)?;
    if rows == 0 {
        // Original new_empty_array: vec![one Buffer], two zero-payload Bytes
        // Arcs, actual Int64Array Arc, and at most one static diagnostic.
        // force_validate additionally creates vec![one public BufferSpec].
        // Include that request even when validation is disabled; no feature
        // assumption or private BufferSpec mirror is needed.
        return empty_shift_requests(array_arc);
    }
    let options = Layout::array::<Option<i64>>(rows)
        .map_err(|_| ScalarResourceError::Arithmetic)?
        .size();
    let values = Layout::array::<i64>(rows)
        .map_err(|_| ScalarResourceError::Arithmetic)?
        .size();
    let bitmap_bytes = checked_add(rows, 7)? / 8;
    let bitmap = (checked_add(bitmap_bytes, 63)? / 64)
        .checked_mul(64)
        .ok_or(ScalarResourceError::Arithmetic)?;
    Layout::from_size_align(bitmap, 64).map_err(|_| ScalarResourceError::Arithmetic)?;
    // Separate Option Vec and TrustedLen native Vec coexist. Lazy validity
    // has at most one rounded allocation and one Arc, with no growth on the
    // exact n appends. Same-target output never enters Arrow Cast.
    Ok(ScalarInvocationRequestFacts {
        bytes: checked_add(
            checked_add(checked_add(options, values)?, bitmap)?,
            metadata,
        )?,
        requests: 7,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_resources_bitwise_recognizes_unary_and_same_width_binary_carriers() {
        use crate::{EvaluatedArgument, Selection, bit_numeric::BitwiseOp};
        use arrow_array::ArrayRef;
        use std::sync::Arc;
        let arrays: [(BitwiseWidth, ArrayRef); 4] = [
            (BitwiseWidth::Int8, Arc::new(Int8Array::from(vec![None]))),
            (BitwiseWidth::Int16, Arc::new(Int16Array::from(vec![None]))),
            (BitwiseWidth::Int32, Arc::new(Int32Array::from(vec![None]))),
            (BitwiseWidth::Int64, Arc::new(Int64Array::from(vec![None]))),
        ];
        let selection = Selection::try_sparse(30, &[1, 9]).unwrap();
        for (width, array) in &arrays {
            for operation in [
                BitwiseOp::And,
                BitwiseOp::Or,
                BitwiseOp::Xor,
                BitwiseOp::Not,
            ] {
                let source = ScalarInvocationResourceProfile::bitwise(operation, *width);
                let args = [
                    EvaluatedArgument::Column(array),
                    EvaluatedArgument::Scalar(array),
                ];
                // Deliberately malformed column shape and selected NULLs
                // remain the original wrapper's job. Recognition reads no row.
                assert_eq!(
                    source.requests_for(selection, &args[..operation.arity()]),
                    source.requests(2)
                );
                for (other_width, other) in &arrays {
                    if width == other_width {
                        continue;
                    }
                    let wrong = EvaluatedArgument::Column(other);
                    assert_eq!(
                        source.requests_for(selection, &[wrong; 2][..operation.arity()]),
                        Err(ScalarResourceError::Invariant(
                            "prepared bitwise source has a different actual Arrow carrier"
                        ))
                    );
                    if operation.arity() == 2 {
                        assert_eq!(
                            source.requests_for(selection, &[args[0], wrong]),
                            Err(ScalarResourceError::Invariant(
                                "prepared bitwise source has a different actual Arrow carrier"
                            ))
                        );
                    }
                    // Wrong arity must leave unrelated carriers unread.
                    let wrong_arity = if operation.arity() == 1 { 2 } else { 1 };
                    assert_eq!(
                        source.requests_for(selection, &[wrong; 2][..wrong_arity]),
                        source.requests(2)
                    );
                }
                assert_eq!(source.requests_for(selection, &[]), source.requests(2));
            }
            assert_eq!(Arc::strong_count(array), 1);
        }
    }

    #[test]
    fn scalar_resources_bitwise_covers_intermediate_and_final_backings_and_empty_wrapper() {
        use crate::bit_numeric::BitwiseOp;
        for width in [
            BitwiseWidth::Int8,
            BitwiseWidth::Int16,
            BitwiseWidth::Int32,
            BitwiseWidth::Int64,
        ] {
            for operation in [
                BitwiseOp::And,
                BitwiseOp::Or,
                BitwiseOp::Xor,
                BitwiseOp::Not,
            ] {
                let source = ScalarInvocationResourceProfile::bitwise(operation, width);
                let array_arc = match width.narrow() {
                    Some(width) => width.array_arc_bytes().unwrap(),
                    None => array_arc_bytes().unwrap(),
                };
                let empty = source.requests(0).unwrap();
                assert_eq!(empty.requests(), 6);
                assert_eq!(
                    empty.bytes(),
                    size_of::<Buffer>()
                        + size_of::<arrow_data::BufferSpec>()
                        + 128
                        + array_arc
                        + crate::MAX_ROW_ERROR_MESSAGE_BYTES
                );
                for rows in [1usize, 7, 8, 31, 32, 63, 64, 65, 511, 512, 513, 4096] {
                    let facts = source.requests(rows).unwrap();
                    let bitmap = rows.div_ceil(8).div_ceil(64) * 64;
                    let mut expected = rows * (size_of::<Option<i64>>() + size_of::<i64>())
                        + bitmap
                        + 128
                        + array_arc_bytes().unwrap()
                        + crate::MAX_ROW_ERROR_MESSAGE_BYTES;
                    if let Some(narrow) = width.narrow() {
                        // Original safe cast creates validity even when ALL
                        // selected values are valid and mathematically in range.
                        expected += rows * narrow.bytes() + bitmap + 128 + array_arc;
                    }
                    assert_eq!(facts.bytes(), expected);
                    assert_eq!(
                        facts.requests(),
                        if width.narrow().is_some() { 12 } else { 7 }
                    );
                }
            }
        }
    }

    #[test]
    fn scalar_resources_bitwise_checked_domain_covers_real_alignment_and_attribution_tail() {
        use crate::bit_numeric::BitwiseOp;
        let maximum = isize::MAX as usize / size_of::<Option<i64>>();
        for width in [
            BitwiseWidth::Int8,
            BitwiseWidth::Int16,
            BitwiseWidth::Int32,
            BitwiseWidth::Int64,
        ] {
            let source = ScalarInvocationResourceProfile::bitwise(BitwiseOp::Not, width);
            for rows in [1usize, 513, 1_000_000_000, maximum] {
                let facts = source.requests(rows).unwrap();
                assert!(
                    facts
                        .requests()
                        .checked_mul(8)
                        .and_then(|tail| facts.bytes().checked_add(tail))
                        .is_some()
                );
                let option = Layout::array::<Option<i64>>(rows).unwrap();
                Layout::from_size_align(option.size().checked_add(8).unwrap(), option.align())
                    .unwrap();
                let value_layout = Layout::array::<i64>(rows).unwrap();
                Layout::from_size_align(
                    value_layout.size().checked_add(8).unwrap(),
                    value_layout.align(),
                )
                .unwrap();
                let bitmap = rows.div_ceil(8).div_ceil(64) * 64;
                // Round64 is capacity, not the actual x86_64 alignment128.
                for alignment in [64, 128] {
                    Layout::from_size_align(bitmap.checked_add(8).unwrap(), alignment).unwrap();
                }
                if let Some(narrow) = width.narrow() {
                    // Arrow 60 unary_opt's values come from an exact native Vec.
                    let values = rows * narrow.bytes();
                    Layout::from_size_align(values.checked_add(8).unwrap(), narrow.bytes())
                        .unwrap();
                }
            }
            for rows in [maximum + 1, usize::MAX] {
                assert_eq!(source.requests(rows), Err(ScalarResourceError::Arithmetic));
            }
        }
    }

    #[test]
    fn scalar_resources_narrow_cast_counts_exact_values_and_always_rounded_bitmap() {
        for width in [
            NarrowShiftWidth::Int8,
            NarrowShiftWidth::Int16,
            NarrowShiftWidth::Int32,
        ] {
            let source = ScalarInvocationResourceProfile::narrow_shift(width);
            let array_arc = width.array_arc_bytes().unwrap();
            let empty = source.requests(0).unwrap();
            assert_eq!(empty.requests(), 6);
            assert_eq!(
                empty.bytes(),
                size_of::<Buffer>()
                    + size_of::<arrow_data::BufferSpec>()
                    + 128
                    + array_arc
                    + crate::MAX_ROW_ERROR_MESSAGE_BYTES
            );
            for rows in [
                1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 511, 512, 513, 4096,
            ] {
                let facts = source.requests(rows).unwrap();
                let intermediate = ScalarInvocationResourceProfile::int64_shift()
                    .requests(rows)
                    .unwrap();
                let values = rows * width.bytes();
                let bitmap = rows.div_ceil(8).div_ceil(64) * 64;
                assert_eq!(facts.requests(), 12);
                assert_eq!(
                    facts.bytes(),
                    intermediate.bytes() + values + bitmap + 128 + array_arc
                );
            }
            assert!(source.requests(1_000_000_000).is_ok());
            for rows in [
                usize::MAX,
                isize::MAX as usize / size_of::<Option<i64>>() + 1,
            ] {
                assert_eq!(source.requests(rows), Err(ScalarResourceError::Arithmetic));
            }
        }
    }

    #[test]
    fn scalar_resources_narrow_sources_borrow_exact_carriers_without_row_prevalidation() {
        use crate::{EvaluatedArgument, Selection};
        use arrow_array::ArrayRef;
        use std::sync::Arc;
        let count: ArrayRef = Arc::new(Int32Array::from(vec![Some(i32::MIN)]));
        let narrow: [(NarrowShiftWidth, ArrayRef); 3] = [
            (
                NarrowShiftWidth::Int8,
                Arc::new(Int8Array::from(vec![None])),
            ),
            (
                NarrowShiftWidth::Int16,
                Arc::new(Int16Array::from(vec![None])),
            ),
            (
                NarrowShiftWidth::Int32,
                Arc::new(Int32Array::from(vec![None])),
            ),
        ];
        let selection = Selection::try_sparse(30, &[1, 9]).unwrap();
        let wrong_count: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        for (width, array) in &narrow {
            let source = ScalarInvocationResourceProfile::narrow_shift(*width);
            let args = [
                EvaluatedArgument::Column(array),
                EvaluatedArgument::Scalar(&count),
            ];
            // Actual validation must still reject this shape/selected NULL;
            // source observation only borrows carriers and the original n.
            assert_eq!(source.requests_for(selection, &args), source.requests(2));
            assert_eq!(Arc::strong_count(array), 1);
            for (other_width, other) in &narrow {
                if width != other_width {
                    assert_eq!(
                        source
                            .requests_for(selection, &[EvaluatedArgument::Column(other), args[1]]),
                        Err(ScalarResourceError::Invariant(
                            "prepared narrow shift source has a different actual Arrow carrier"
                        ))
                    );
                }
            }
            assert_eq!(
                source.requests_for(
                    selection,
                    &[args[0], EvaluatedArgument::Scalar(&wrong_count)]
                ),
                Err(ScalarResourceError::Invariant(
                    "prepared narrow shift source has a different actual Arrow carrier"
                ))
            );
            // Original arity error remains ahead of unrelated-carrier reads.
            assert_eq!(
                source.requests_for(selection, &[args[0]]),
                source.requests(2)
            );
        }
        assert_eq!(Arc::strong_count(&count), 1);
    }

    #[test]
    fn scalar_resources_borrow_actual_carriers_without_prevalidating_original_shape_or_nulls() {
        use crate::{EvaluatedArgument, Selection};
        use arrow_array::{ArrayRef, Int32Array};
        use std::sync::Arc;
        let malformed_length: ArrayRef = Arc::new(Int64Array::from(vec![None]));
        let count: ArrayRef = Arc::new(Int32Array::from(vec![Some(i32::MIN)]));
        let source = ScalarInvocationResourceProfile::int64_shift();
        let arguments = [
            EvaluatedArgument::Column(&malformed_length),
            EvaluatedArgument::Scalar(&count),
        ];
        let selection = Selection::try_sparse(30, &[1, 9]).unwrap();
        assert_eq!(
            source.requests_for(selection, &arguments),
            source.requests(2)
        );
        let different: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        assert_eq!(
            source.requests_for(
                selection,
                &[EvaluatedArgument::Column(&different), arguments[1]]
            ),
            Err(ScalarResourceError::Invariant(
                "prepared Int64 shift source has a different actual Arrow carrier"
            )),
        );
        assert_eq!(
            source.requests_for(
                selection,
                &[arguments[0], EvaluatedArgument::Scalar(&malformed_length)]
            ),
            Err(ScalarResourceError::Invariant(
                "prepared Int64 shift source has a different actual Arrow carrier"
            )),
        );
        assert_eq!(
            source.requests_for(selection, &[EvaluatedArgument::Column(&different)]),
            source.requests(2),
        );
        assert_eq!(Arc::strong_count(&malformed_length), 1);
        assert_eq!(Arc::strong_count(&count), 1);
    }

    #[test]
    fn scalar_resources_cover_empty_and_bitmap_boundaries_without_materializing_rows() {
        let source = ScalarInvocationResourceProfile::int64_shift();
        let metadata = 128 + array_arc_bytes().unwrap() + crate::MAX_ROW_ERROR_MESSAGE_BYTES;
        let empty = source.requests(0).unwrap();
        assert_eq!(empty.requests(), 6);
        assert_eq!(
            empty.bytes(),
            metadata + size_of::<Buffer>() + size_of::<arrow_data::BufferSpec>()
        );
        for (rows, bitmap) in [(1, 64), (8, 64), (512, 64), (513, 128), (4096, 512)] {
            let facts = source.requests(rows).unwrap();
            assert_eq!(facts.requests(), 7);
            assert_eq!(
                facts.bytes(),
                rows * (size_of::<Option<i64>>() + 8) + bitmap + metadata
            );
        }
        // This legitimate mathematical extent is never materialized here.
        assert!(source.requests(1_000_000_000).is_ok());
    }

    #[test]
    fn scalar_resources_reject_unrepresentable_payload_before_any_constructor() {
        let source = ScalarInvocationResourceProfile::int64_shift();
        for rows in [
            usize::MAX,
            isize::MAX as usize / size_of::<Option<i64>>() + 1,
        ] {
            assert_eq!(source.requests(rows), Err(ScalarResourceError::Arithmetic));
        }
    }
}
