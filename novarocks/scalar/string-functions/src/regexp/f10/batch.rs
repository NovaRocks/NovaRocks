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

//! Actual-use memo and selected Arrow result construction for the ordered call.

use super::*;
use arrow_array::{ArrayRef, BooleanArray, Int32Array, Int64Array, ListArray, StringArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, FieldRef};
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, OuterFailureProjection,
};
use novarocks_function_types::kernel_failure::{
    INVALID_FUNCTION_ARGUMENT, UNSUPPORTED_REGEXP_PATTERN,
};
use novarocks_functions::selected_copy::ByteViewOutputCharge;
use novarocks_functions::selected_copy::{
    byte_view_write_failure as view_write_failure, observe_byte_view_work as observe_view_work,
};
use novarocks_functions::{
    DataFailureReason, KernelEvaluationControl, RegexpArgument, RegexpText, RowDataError,
    arrow_result_custody::custody_type_metadata_upper_bound, authoring::row::NestedTextBuffer,
    kernel_control::invalid, opaque_memory::OpaqueRetainedCharge,
};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};
use std::{panic::AssertUnwindSafe, ptr::NonNull};

use super::rows::{RegexpValueFailure, SpanSearch};
use super::search::joni::JoniRegexpSearch;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RegexpOperation {
    Like,
    Split,
    Count,
    Position,
    Extract,
    ExtractAll,
    Replace,
}

impl RegexpOperation {
    fn domain(self) -> PatternDomain {
        match self {
            Self::Like | Self::Split => PatternDomain::Joni484,
            Self::Count | Self::Position | Self::Extract | Self::ExtractAll | Self::Replace => {
                PatternDomain::F10
            }
        }
    }

    pub(crate) const fn accepts_arity(self, arity: usize) -> bool {
        match self {
            Self::Like | Self::Split | Self::Count => arity == 2,
            Self::Position => matches!(arity, 2..=4),
            Self::Extract | Self::ExtractAll | Self::Replace => matches!(arity, 2..=3),
        }
    }
}

impl<'p> RegexpBatch<'p> {
    pub(crate) fn start(
        operation: RegexpOperation,
        result: &DataType,
        pattern_width: Option<usize>,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<RegexpBatch<'p>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let output = Output::try_new(result, Arc::clone(&allocator), &mut work)?;
        work.finish()?;
        Ok(RegexpBatch {
            operation,
            programs: None,
            pattern_width,
            output,
            allocator,
        })
    }
}

/// The pattern text is borrowed from the already evaluated pattern argument.
pub struct RegexpBatch<'p> {
    operation: RegexpOperation,
    programs: Option<PatternPrograms<'p>>,
    pattern_width: Option<usize>,
    output: Output,
    allocator: Arc<dyn AggregateStateAllocator>,
}

use novarocks_functions::{
    FunctionArgumentType, FunctionCallContract, FunctionResultType, RegexpBatchImplementation,
    RegexpImplementation,
};
// The original resolver checks nominal types, widths and nullability. Verify
// the concrete carriers consumed by the selected operation before opening a batch.
fn accepts_call(operation: RegexpOperation, call: &FunctionCallContract) -> bool {
    use FunctionArgumentType::Value;
    use RegexpOperation::*;
    let arguments = call.selected().argument_types.as_ref();
    if arguments.len() != call.logical_argument_count() || !operation.accepts_arity(arguments.len())
    {
        return false;
    }
    let [Value(source), Value(pattern), late @ ..] = arguments else {
        return false;
    };
    let FunctionResultType::Scalar(result) = &call.selected().result_type else {
        return false;
    };
    let text = |ty: &DataType| matches!(ty, DataType::Utf8 | DataType::Utf8View);
    if !text(source.data_type()) || !text(pattern.data_type()) {
        return false;
    }
    let valid_late = late.iter().all(|argument| {
        let Value(value) = argument else { return false };
        match operation {
            Like | Split | Count => false,
            Position => value.data_type() == &DataType::Int32,
            Extract | ExtractAll => value.data_type() == &DataType::Int64,
            Replace => text(value.data_type()),
        }
    });
    valid_late
        && match operation {
            Like => result.data_type() == &DataType::Boolean,
            Count => result.data_type() == &DataType::Int64,
            Position => result.data_type() == &DataType::Int32,
            Extract | Replace => text(result.data_type()),
            Split | ExtractAll => matches!(result.data_type(), DataType::List(field)
            if field.is_nullable() && text(field.data_type())),
        }
}

impl RegexpImplementation for RegexpOperation {
    fn accepts_call(&self, call: &FunctionCallContract) -> bool {
        accepts_call(*self, call)
    }
    fn accepts_arity(&self, arity: usize) -> bool {
        (*self).accepts_arity(arity)
    }
    fn start<'p>(
        &self,
        result: &DataType,
        pattern_width: Option<usize>,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn RegexpBatchImplementation<'p> + 'p>, KernelFailure> {
        Ok(Box::new(RegexpBatch::start(
            *self,
            result,
            pattern_width,
            allocator,
            control,
        )?))
    }
}
impl<'p> RegexpBatchImplementation<'p> for RegexpBatch<'p> {
    fn pattern(
        &mut self,
        text: &'p str,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Result<(), RowDataError>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let programs = match &mut self.programs {
            Some(programs) => programs,
            slot @ None => slot.insert(PatternPrograms::new(
                Arc::clone(&self.allocator),
                self.pattern_width,
                self.operation.domain(),
            )?),
        };
        match programs.get(text, &mut work)? {
            Ok(_) => {
                work.finish()?;
                Ok(Ok(()))
            }
            Err(PatternRejection::Data(message)) => {
                work.finish()?;
                Ok(Err(row_error(ordinal, message)))
            }
            Err(PatternRejection::Capability(message)) => {
                Err(KernelFailure::from_domain(UnsupportedPattern(message)))
            }
        }
    }

    fn null(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let result = self.output.null(&mut work);
        work.finish_result(result)
    }

    fn finish(
        self: Box<Self>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        if let Output::Text(Strings::View { builder, charge }) = self.output {
            return charge.finish(builder, &mut work);
        }
        let nodes = if matches!(self.output, Output::List { .. }) {
            2
        } else {
            1
        };
        let bytes = custody_type_metadata_upper_bound(nodes)?;
        let mut stock = OpaqueRetainedCharge::try_new(Arc::clone(&self.allocator))?;
        let mut reservation = stock.reserve_operation(bytes)?;
        stock.reconcile_under_reservation(bytes, &mut reservation)?;
        let stock = Arc::new(stock);
        control.checkpoint(0)?;
        self.output.finish(&stock, &mut work)
    }

    fn evaluate(
        &mut self,
        ordinal: usize,
        source: RegexpText<'_>,
        late: &[RegexpArgument<'_>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let program = self
                .programs
                .as_ref()
                .and_then(|p| p.memo.current())
                .ok_or_else(|| invalid("no selected regexp program"))?;
            let host = Arc::clone(&self.allocator);
            let result = match program {
                CompiledPattern::Linear(program) => {
                    let mut search = RegexpSearch::try_new(program, host, &mut work)?;
                    self.output
                        .append(self.operation, source, late, &mut search, &mut work)
                }
                CompiledPattern::Joni(program) => {
                    let mut search = JoniRegexpSearch::try_new(program, host, &mut work)?;
                    self.output
                        .append_spans(self.operation, source, late, &mut search, &mut work)
                }
            };
            match result {
                Ok(()) => Ok(None),
                Err(RegexpValueFailure::Data(message)) => {
                    self.output.null(&mut work)?;
                    Ok(Some(row_error(ordinal, message)))
                }
                Err(RegexpValueFailure::Kernel(failure)) => Err(failure),
            }
        })();
        work.finish_result(result)
    }
}

fn row_error(ordinal: usize, message: &'static str) -> RowDataError {
    RowDataError::with_reason(
        ordinal,
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    )
}

#[derive(Debug)]
struct UnsupportedPattern(&'static str);

impl std::fmt::Display for UnsupportedPattern {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        output.write_str(self.0)
    }
}

impl std::error::Error for UnsupportedPattern {}
impl OuterFailureProjection for UnsupportedPattern {}
impl FailureProjection for UnsupportedPattern {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Unsupported, UNSUPPORTED_REGEXP_PATTERN)
    }
}

type BufferValues<T> = HostVec<T, HostAggregateAllocator>;

fn into_buffer<T: arrow_buffer::ArrowNativeType>(
    values: BufferValues<T>,
    stock: &Arc<OpaqueRetainedCharge>,
) -> Buffer {
    let pointer =
        NonNull::new(values.as_ptr().cast_mut().cast()).expect("Vec has a non-null pointer");
    let bytes = std::mem::size_of_val(values.as_slice());
    // SAFETY: the initialized bytes remain at their original, aligned address
    // for the lifetime of the Buffer and all slices. The immutable owner drops
    // the original allocation through the same host.
    unsafe {
        Buffer::from_custom_allocation(
            pointer,
            bytes,
            Arc::new(AssertUnwindSafe((values, Arc::clone(stock)))),
        )
    }
}

fn scalar_buffer<T: arrow_buffer::ArrowNativeType>(
    values: BufferValues<T>,
    stock: &Arc<OpaqueRetainedCharge>,
) -> ScalarBuffer<T> {
    into_buffer(values, stock).into()
}

fn offsets(values: BufferValues<i32>, stock: &Arc<OpaqueRetainedCharge>) -> OffsetBuffer<i32> {
    // SAFETY: each caller starts at zero and extends with a checked,
    // nondecreasing offset taken from its current value length.
    unsafe { OffsetBuffer::new_unchecked(scalar_buffer(values, stock)) }
}

struct Bitmap {
    bytes: BufferValues<u8>,
    len: usize,
    unset: usize,
}

impl Bitmap {
    fn new(allocator: &HostAggregateAllocator) -> Self {
        Self {
            bytes: HostVec::new_in(allocator.clone()),
            len: 0,
            unset: 0,
        }
    }

    fn append(
        &mut self,
        valid: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let bit = self.len % 8;
        if bit == 0 {
            push_observed(&mut self.bytes, 0, work)?;
        }
        if valid {
            self.bytes[self.len / 8] |= 1 << bit;
        } else {
            self.unset += 1;
        }
        self.len += 1;
        Ok(())
    }

    fn bits(self, stock: &Arc<OpaqueRetainedCharge>) -> BooleanBuffer {
        BooleanBuffer::new(into_buffer(self.bytes, stock), 0, self.len)
    }

    fn finish(self, stock: &Arc<OpaqueRetainedCharge>) -> Option<NullBuffer> {
        if self.unset == 0 {
            return None;
        }
        let unset = self.unset;
        let bits = self.bits(stock);
        // SAFETY: each appended bit updates unset in the same step.
        Some(unsafe { NullBuffer::new_unchecked(bits, unset) })
    }
}

struct OffsetStrings {
    values: BufferValues<u8>,
    offsets: BufferValues<i32>,
    validity: Bitmap,
}

impl OffsetStrings {
    fn new(
        allocator: &HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        let mut offsets = HostVec::new_in(allocator.clone());
        push_observed(&mut offsets, 0, work)?;
        Ok(Self {
            values: HostVec::new_in(allocator.clone()),
            offsets,
            validity: Bitmap::new(allocator),
        })
    }

    fn bytes(
        &mut self,
        bytes: &[u8],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if bytes.len() > i32::MAX as usize - self.values.len() {
            return Err(KernelFailure::ResourceExhausted);
        }
        for &byte in bytes {
            push_observed(&mut self.values, byte, work)?;
        }
        Ok(())
    }

    fn close(
        &mut self,
        valid: bool,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        push_observed(&mut self.offsets, self.values.len() as i32, work)?;
        self.validity.append(valid, work)
    }

    fn append(
        &mut self,
        value: Option<&str>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if let Some(value) = value {
            self.bytes(value.as_bytes(), work)?;
        }
        self.close(value.is_some(), work)
    }

    fn finish(self, stock: &Arc<OpaqueRetainedCharge>) -> StringArray {
        // SAFETY: captures are slices at scalar boundaries. Replacement
        // copies literal scalar bytes or whole captures and closes the offset
        // only after the entire row; a failed replacement rolls back first.
        unsafe {
            StringArray::new_unchecked(
                offsets(self.offsets, stock),
                into_buffer(self.values, stock),
                self.validity.finish(stock),
            )
        }
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "One builder per batch stays on the stack to avoid another host-funded allocation."
)]
enum Strings {
    Offset(OffsetStrings),
    View {
        builder: ValueBuilder,
        charge: ByteViewOutputCharge,
    },
}

impl Strings {
    fn new_view(host: &Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        Ok(Self::View {
            builder: ValueBuilder::new(ByteLayout::Utf8View),
            charge: ByteViewOutputCharge::new(Some(host))?,
        })
    }

    fn append(
        &mut self,
        value: Option<&str>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        match self {
            Self::Offset(strings) => strings.append(value, work),
            Self::View { builder, charge } => {
                let mut grow = |layout| charge.grow(layout);
                let mut observe = |units| observe_view_work(work, units);
                match value {
                    Some(value) => builder.append_str(value, &mut grow, &mut observe),
                    None => builder.append_null(&mut grow, &mut observe),
                }
                .map_err(view_write_failure)
            }
        }
    }

    fn replace(
        &mut self,
        source: &str,
        replacement: &str,
        search: &mut RegexpSearch<'_, '_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), RegexpValueFailure> {
        match self {
            Self::Offset(strings) => {
                let begin = strings.values.len();
                let replaced = search.replace(source, replacement, work, |value, work| {
                    strings.bytes(value.as_bytes(), work)
                });
                if matches!(replaced, Err(RegexpValueFailure::Data(_))) {
                    strings.values.truncate(begin);
                }
                replaced?;
                strings.close(true, work)?;
            }
            Self::View { builder, charge } => {
                let mut grow = |layout| charge.grow(layout);
                let mut row = builder.begin_row();
                search.replace(source, replacement, work, |value, work| {
                    row.write_str(value, &mut grow, &mut |units| {
                        observe_view_work(work, units)
                    })
                    .map_err(view_write_failure)
                })?;
                row.commit(&mut grow, &mut |units| observe_view_work(work, units))
                    .map_err(view_write_failure)?;
            }
        }
        Ok(())
    }

    fn finish(
        self,
        stock: &Arc<OpaqueRetainedCharge>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        match self {
            Self::Offset(strings) => Ok(Arc::new(strings.finish(stock))),
            Self::View { builder, charge } => charge.finish(builder, work),
        }
    }
}

enum Output {
    Boolean(Bitmap, Bitmap),
    Integer(BufferValues<i32>, Bitmap),
    Bigint(BufferValues<i64>, Bitmap),
    Text(Strings),
    List {
        field: FieldRef,
        strings: NestedTextBuffer,
        offsets: BufferValues<i32>,
        validity: Bitmap,
    },
}

impl Output {
    fn try_new(
        ty: &DataType,
        host: Arc<dyn AggregateStateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        if ty == &DataType::Utf8View {
            return Ok(Self::Text(Strings::new_view(&host)?));
        }
        let allocator = HostAggregateAllocator::try_new_with_journal(Arc::clone(&host))?;
        let validity = Bitmap::new(&allocator);
        Ok(match ty {
            DataType::Boolean => Self::Boolean(Bitmap::new(&allocator), validity),
            DataType::Int32 => Self::Integer(HostVec::new_in(allocator), validity),
            DataType::Int64 => Self::Bigint(HostVec::new_in(allocator), validity),
            DataType::Utf8 => Self::Text(Strings::Offset(OffsetStrings::new(&allocator, work)?)),
            DataType::List(field)
                if matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View)
                    && field.is_nullable() =>
            {
                let mut offsets = HostVec::new_in(allocator.clone());
                push_observed(&mut offsets, 0, work)?;
                Self::List {
                    field: Arc::clone(field),
                    strings: NestedTextBuffer::new(
                        ByteLayout::from_data_type(field.data_type())
                            .ok_or_else(|| invalid("invalid regexp list layout"))?,
                        &host,
                        work.control(),
                    )?,
                    offsets,
                    validity,
                }
            }
            _ => {
                return Err(invalid(
                    "ordered regexp result differs from its exact carrier",
                ));
            }
        })
    }

    fn append_spans(
        &mut self,
        operation: RegexpOperation,
        cell: RegexpText<'_>,
        late: &[RegexpArgument<'_>],
        search: &mut impl SpanSearch,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), RegexpValueFailure> {
        let source = cell.text();
        match (operation, self, late) {
            (RegexpOperation::Like, Self::Boolean(values, validity), []) => {
                values.append(search.find_span(source, 0, work)?.is_some(), work)?;
                validity.append(true, work)?;
            }
            (
                RegexpOperation::Split,
                Self::List {
                    strings,
                    offsets,
                    validity,
                    ..
                },
                [],
            ) => {
                strings.begin()?;
                let result = search.split(source, work, |range, work| {
                    strings.borrow(cell, range, work)
                });
                if matches!(result, Err(RegexpValueFailure::Data(_))) {
                    strings.rollback(work)?;
                }
                result?;
                let end = strings.end_offset()?;
                strings.commit()?;
                push_observed(offsets, end, work)?;
                validity.append(true, work)?;
            }
            _ => return Err(invalid("invalid arguments for regexp span output").into()),
        }
        Ok(())
    }

    fn append(
        &mut self,
        operation: RegexpOperation,
        cell: RegexpText<'_>,
        late: &[RegexpArgument<'_>],
        search: &mut RegexpSearch<'_, '_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), RegexpValueFailure> {
        use RegexpArgument::{Bigint, Integer, Text};
        let source = cell.text();
        match (operation, self, late) {
            (RegexpOperation::Like | RegexpOperation::Split, output, late) => {
                return output.append_spans(operation, cell, late, search, work);
            }
            (RegexpOperation::Count, Self::Bigint(values, validity), []) => {
                let count = search.count(source, work)?;
                push_observed(values, count, work)?;
                validity.append(true, work)?;
            }
            (RegexpOperation::Position, Self::Integer(values, validity), late) => {
                let (start, occurrence) = match late {
                    [] => (1, 1),
                    [Integer(start)] => (*start, 1),
                    [Integer(start), Integer(occurrence)] => (*start, *occurrence),
                    _ => return Err(invalid("regexp_position requires integer operands").into()),
                };
                let position = search.position(source, start, occurrence, work)?;
                push_observed(values, position, work)?;
                validity.append(true, work)?;
            }
            (RegexpOperation::Extract, Self::Text(strings), [] | [Bigint(_)]) => {
                let group = match late {
                    [Bigint(group)] => *group,
                    _ => 0,
                };
                let found = search.extract(source, group, work)?;
                strings.append(found, work)?;
            }
            (
                RegexpOperation::ExtractAll,
                Self::List {
                    strings,
                    offsets,
                    validity,
                    ..
                },
                [] | [Bigint(_)],
            ) => {
                strings.begin()?;
                let group = match late {
                    [Bigint(group)] => *group,
                    _ => 0,
                };
                let result = search.extract_all(source, group, work, |found, work| {
                    strings.append(found, work)
                });
                // Kernel failures discard the entire unpublished batch. A
                // recoverable row failure must leave the next row writable.
                if matches!(result, Err(RegexpValueFailure::Data(_))) {
                    strings.rollback(work)?;
                }
                result?;
                let end = strings.end_offset()?;
                strings.commit()?;
                push_observed(offsets, end, work)?;
                validity.append(true, work)?;
            }
            (RegexpOperation::Replace, Self::Text(strings), [] | [Text(_)]) => {
                let replacement = match late {
                    [Text(replacement)] => replacement,
                    _ => "",
                };
                strings.replace(source, replacement, search, work)?;
            }
            _ => {
                return Err(invalid(
                    "ordered regexp arguments differ from their selected carriers",
                )
                .into());
            }
        }
        Ok(())
    }

    fn null(&mut self, work: &mut EvaluationCheckpoints<'_>) -> Result<(), KernelFailure> {
        match self {
            Self::Boolean(values, validity) => {
                values.append(false, work)?;
                validity.append(false, work)
            }
            Self::Integer(values, validity) => {
                push_observed(values, 0, work)?;
                validity.append(false, work)
            }
            Self::Bigint(values, validity) => {
                push_observed(values, 0, work)?;
                validity.append(false, work)
            }
            Self::Text(strings) => strings.append(None, work),
            Self::List {
                offsets, validity, ..
            } => {
                let end = *offsets.last().expect("list offsets always start at zero");
                push_observed(offsets, end, work)?;
                validity.append(false, work)
            }
        }
    }

    fn finish(
        self,
        stock: &Arc<OpaqueRetainedCharge>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        Ok(match self {
            Self::Boolean(values, validity) => Arc::new(BooleanArray::new(
                values.bits(stock),
                validity.finish(stock),
            )),
            Self::Integer(values, validity) => Arc::new(Int32Array::new(
                scalar_buffer(values, stock),
                validity.finish(stock),
            )),
            Self::Bigint(values, validity) => Arc::new(Int64Array::new(
                scalar_buffer(values, stock),
                validity.finish(stock),
            )),
            Self::Text(strings) => strings.finish(stock, work)?,
            Self::List {
                field,
                strings,
                offsets: list_offsets,
                validity,
            } => {
                // SAFETY: the child is the exact declared string field, offsets only
                // reference completed child values, and there is one validity
                // bit for each finalized row.
                Arc::new(unsafe {
                    ListArray::new_unchecked(
                        field,
                        offsets(list_offsets, stock),
                        strings.finish(work)?,
                        validity.finish(stock),
                    )
                })
            }
        })
    }
}

#[cfg(test)]
mod view_tests {
    use super::*;
    use arrow_array::{Array, StringViewArray};
    use arrow_schema::Field;
    use novarocks_functions::testkit::invocation::Host;

    #[test]
    fn regexp_selected_view_results_rollback_failed_replacement_and_preserve_list_children() {
        let host = Host::with_limit(1 << 20);
        let allocation: Arc<dyn AggregateStateAllocator> = host.clone();
        let control = super::super::tests::Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        let mut programs = PatternPrograms::try_new(allocation.clone()).unwrap();
        let CompiledPattern::Linear(program) = programs.get("(a)?b", &mut work).unwrap().unwrap()
        else {
            panic!("expected F10 program")
        };
        let mut search = RegexpSearch::try_new(program, allocation.clone(), &mut work).unwrap();
        let stock = Arc::new(OpaqueRetainedCharge::try_new(allocation.clone()).unwrap());

        let mut text = Output::try_new(&DataType::Utf8View, allocation.clone(), &mut work).unwrap();
        let sources: ArrayRef = Arc::new(StringArray::from(vec!["long retained prefix ab", "abb"]));
        let error = text
            .append(
                RegexpOperation::Replace,
                RegexpText::try_new(&sources, 0).unwrap(),
                &[RegexpArgument::Text("$2")],
                &mut search,
                &mut work,
            )
            .unwrap_err();
        assert!(matches!(
            error,
            RegexpValueFailure::Data("unknown group in regexp replacement")
        ));
        text.null(&mut work).unwrap();
        text.append(
            RegexpOperation::Replace,
            RegexpText::try_new(&sources, 0).unwrap(),
            &[RegexpArgument::Text(r"\界$1")],
            &mut search,
            &mut work,
        )
        .unwrap();
        let text_array = text.finish(&stock, &mut work).unwrap();
        let text = text_array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(
            text.iter().collect::<Vec<_>>(),
            vec![None, Some("long retained prefix 界a")]
        );

        let field = Arc::new(Field::new("item", DataType::Utf8View, true));
        let list_ty = DataType::List(field);
        let mut list = Output::try_new(&list_ty, allocation, &mut work).unwrap();
        list.append(
            RegexpOperation::ExtractAll,
            RegexpText::try_new(&sources, 1).unwrap(),
            &[RegexpArgument::Bigint(1)],
            &mut search,
            &mut work,
        )
        .unwrap();
        list.null(&mut work).unwrap();
        let list_array = list.finish(&stock, &mut work).unwrap();
        assert_eq!(list_array.data_type(), &list_ty);
        let list = list_array.as_any().downcast_ref::<ListArray>().unwrap();
        assert!(list.is_null(1));
        assert_eq!(list.value_offsets(), &[0, 2, 2]);
        let child = list
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(child.iter().collect::<Vec<_>>(), vec![Some("a"), None]);

        drop(text_array);
        drop(list_array);
        drop(search);
        drop(programs);
        drop(stock);
        work.finish().unwrap();
        host.released();
    }

    #[test]
    fn regexp_like_packs_values_and_validity_across_bytes() {
        let host = Host::with_limit(1 << 20);
        let control = super::super::tests::Control::default();
        let input: ArrayRef = Arc::new(StringArray::from(vec!["xyz", "abc"]));
        for size in [0, 1, 8, 9, 19] {
            let mut batch = Box::new(
                RegexpBatch::start(
                    RegexpOperation::Like,
                    &DataType::Boolean,
                    None,
                    host.clone(),
                    &control,
                )
                .unwrap(),
            );
            for i in 0..size {
                if i % 3 == 1 {
                    batch.null(&control).unwrap();
                    continue;
                }
                batch.pattern("b", i, &control).unwrap().unwrap();
                assert!(
                    batch
                        .evaluate(
                            i,
                            RegexpText::try_new(&input, i % 2).unwrap(),
                            &[],
                            &control
                        )
                        .unwrap()
                        .is_none()
                );
            }
            let output = batch.finish(&control).unwrap();
            let values = output.as_any().downcast_ref::<BooleanArray>().unwrap();
            assert!(
                values
                    .iter()
                    .eq((0..size).map(|i| (i % 3 != 1).then_some(i % 2 == 1)))
            );
            drop(output);
            host.released();
        }
    }

    #[test]
    fn regexp_split_borrows_sliced_view_and_rolls_back_partial_group() {
        let host = Host::with_limit(1 << 20);
        let control = super::super::tests::Control::default();
        let ty = DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true)));
        let mut batch = Box::new(
            RegexpBatch::start(RegexpOperation::Split, &ty, None, host.clone(), &control).unwrap(),
        );
        let (child, pointer) = {
            let input: ArrayRef = Arc::new(
                StringViewArray::from(vec![
                    "discarded prefix bytes",
                    "unused",
                    "0123456789abcdef,第二段足够长",
                    "discarded suffix bytes",
                ])
                .slice(1, 2),
            );
            let cell = RegexpText::try_new(&input, 1).unwrap();
            let mut work = EvaluationCheckpoints::new(&control);
            for i in 0..2 {
                batch
                    .pattern(if i == 0 { "," } else { ",(?=第)" }, i, &control)
                    .unwrap()
                    .unwrap();
                assert!(batch.evaluate(i, cell, &[], &control).unwrap().is_none());
                if i == 0 {
                    let Output::List { strings, .. } = &mut batch.output else {
                        unreachable!()
                    };
                    strings.begin().unwrap();
                    strings.borrow(cell, 0..16, &mut work).unwrap();
                    assert_eq!(strings.end_offset().unwrap(), 3);
                    strings.rollback(&mut work).unwrap();
                    assert_eq!(strings.end_offset().unwrap(), 2);
                    batch.null(&control).unwrap();
                }
            }
            work.finish().unwrap();
            let result = batch.finish(&control).unwrap();
            let list = result.as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(list.value_offsets(), &[0, 2, 2, 4]);
            assert!(list.is_null(1));
            (list.values().clone(), cell.text().as_ptr())
        };
        let views = child.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(views.value(0).as_ptr(), pointer);
        assert_eq!(views.value(3).as_ptr(), pointer.wrapping_add(17));
        assert_eq!(views.value(2), "0123456789abcdef");
        assert_eq!(views.value(1), "第二段足够长");
        assert!(host.live_blocks() > 0);
        drop(child);
        host.released();
    }

    #[test]
    fn regexp_split_discards_a_partial_row_if_a_byte_escape_splits_a_code_point() {
        let host = Host::with_limit(1 << 20);
        let control = super::super::tests::Control::default();
        let ty = DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true)));
        let mut batch = Box::new(
            RegexpBatch::start(RegexpOperation::Split, &ty, None, host.clone(), &control).unwrap(),
        );
        let source: ArrayRef = Arc::new(StringArray::from(vec!["first-long-field,éx"]));
        let cell = RegexpText::try_new(&source, 0).unwrap();
        batch.pattern(r",|\xC3", 0, &control).unwrap().unwrap();
        assert!(batch.evaluate(0, cell, &[], &control).unwrap().is_some());
        batch.pattern(r"\xC3.", 1, &control).unwrap().unwrap();
        assert!(batch.evaluate(1, cell, &[], &control).unwrap().is_none());
        let result = batch.finish(&control).unwrap();
        let list = result.as_any().downcast_ref::<ListArray>().unwrap();
        assert!(list.is_null(0));
        assert_eq!(list.value_offsets(), &[0, 0, 2]);
        let fields = list
            .values()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(fields.value(0), "first-long-field,");
        assert_eq!(fields.value(1), "x");
        drop(result);
        host.released();
    }
}
