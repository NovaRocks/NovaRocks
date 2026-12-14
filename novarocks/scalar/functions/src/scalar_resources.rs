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

use arrow_array::Int64Array;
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

impl ScalarInvocationResourceProfile {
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
        }
        self.requests(selection.len())
    }
}

fn checked_add(left: usize, right: usize) -> Result<usize, ScalarResourceError> {
    left.checked_add(right)
        .ok_or(ScalarResourceError::Arithmetic)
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

fn empty_builder_requests(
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
        return empty_builder_requests(array_arc);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_resources_reject_unrepresentable_payload_before_any_constructor() {
        for output in [
            PrimitiveBuilderOutput::Int8,
            PrimitiveBuilderOutput::Int16,
            PrimitiveBuilderOutput::Int32,
            PrimitiveBuilderOutput::Int64,
        ] {
            let source = ScalarInvocationResourceProfile::primitive_builder(output, false);
            let width = output.layout().unwrap().0.unwrap();
            for rows in [usize::MAX, isize::MAX as usize / width + 1] {
                assert_eq!(source.requests(rows), Err(ScalarResourceError::Arithmetic));
            }
            for rows in [0, 1, 7, 8, 9, 63, 64, 65, 1_000_000_000] {
                let facts = source.requests(rows).unwrap();
                assert!(facts.bytes >= width * rows);
                assert!(facts.requests > 0);
            }
        }
    }
}
