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
use crate::builtin::string_case::{observe_view_work, view_write_failure};
use crate::selected_copy::ByteViewOutputCharge;
use crate::{
    DataFailureReason, FunctionCallContract, FunctionResultType, FunctionSpecializationFailure,
    KernelEvaluationControl, RowDataError, arrow_result_custody::custody_type_metadata_upper_bound,
    kernel_control::invalid, opaque_memory::OpaqueRetainedCharge,
};
use arrow_array::{ArrayRef, Int32Array, Int64Array, ListArray, StringArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, FieldRef};
use novarocks_failure_contract::{
    FailureClass, FailureFact, FailureProjection, OuterFailureProjection,
};
use novarocks_function_contract::kernel_failure::{
    INVALID_FUNCTION_ARGUMENT, UNSUPPORTED_REGEXP_PATTERN,
};
use novarocks_type_contract::ORDERED_REGEXP_PATTERN_ORDINAL;
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};
use std::{panic::AssertUnwindSafe, ptr::NonNull};

use super::rows::RegexpValueFailure;

const FIRST_LATE_ARGUMENT: usize = ORDERED_REGEXP_PATTERN_ORDINAL + 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RegexpOperation {
    Count,
    Position,
    Extract,
    ExtractAll,
    Replace,
}

impl RegexpOperation {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "regexp_count" => Self::Count,
            "regexp_position" => Self::Position,
            "regexp_extract" => Self::Extract,
            "regexp_extract_all" => Self::ExtractAll,
            "regexp_replace" => Self::Replace,
            _ => return None,
        })
    }

    pub(crate) const fn accepts_arity(self, arity: usize) -> bool {
        match self {
            Self::Count => arity == 2,
            Self::Position => matches!(arity, 2..=4),
            Self::Extract | Self::ExtractAll | Self::Replace => matches!(arity, 2..=3),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PreparedRegexp {
    call: Arc<FunctionCallContract>,
    operation: RegexpOperation,
}

impl PreparedRegexp {
    pub(crate) fn from_call(
        call: Arc<FunctionCallContract>,
    ) -> Result<Self, FunctionSpecializationFailure> {
        let operation = call
            .function_id()
            .as_str()
            .strip_prefix("builtin.scalar/")
            .and_then(|key| key.strip_suffix("/v1"))
            .and_then(RegexpOperation::from_name)
            .filter(|operation| operation.accepts_arity(call.logical_argument_count()))
            .ok_or(FunctionSpecializationFailure::InvalidInput(
                "invalid selected ordered regexp owner",
            ))?;
        Ok(Self { call, operation })
    }

    pub(crate) fn call(&self) -> &FunctionCallContract {
        &self.call
    }

    pub fn result_type(&self) -> &DataType {
        let FunctionResultType::Scalar(result) = &self.call.selected().result_type else {
            unreachable!("the selected regexp owner is scalar");
        };
        result.data_type()
    }

    pub fn start<'p>(
        &self,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<RegexpBatch<'p>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let output = Output::try_new(self.result_type(), Arc::clone(&allocator), &mut work)?;
        work.finish()?;
        Ok(RegexpBatch {
            operation: self.operation,
            argument_count: self.call.logical_argument_count(),
            pending: None,
            programs: None,
            output,
            allocator,
        })
    }
}

/// The batch keeps its row output and admitted pattern backing across a late
/// argument. No borrowed row, allocator scope or control is suspended.
pub struct RegexpBatch<'p> {
    operation: RegexpOperation,
    argument_count: usize,
    pending: Option<PendingRow>,
    programs: Option<PatternPrograms<'p>>,
    output: Output,
    allocator: Arc<dyn AggregateStateAllocator>,
}

struct PendingRow {
    selected_ordinal: usize,
    next_argument: usize,
}

pub struct RegexpRow<'g, 'p> {
    operation: RegexpOperation,
    pattern: &'g PatternSource<'p>,
    program: &'g Program,
    output: &'g mut Output,
    allocator: &'g Arc<dyn AggregateStateAllocator>,
}

impl<'p> RegexpBatch<'p> {
    pub fn pattern(
        &mut self,
        text: &'p str,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Result<RegexpRow<'_, 'p>, RowDataError>, KernelFailure> {
        self.require_no_pending_row()?;
        self.pattern_row(PatternSource::Borrowed(text), ordinal, control)
    }

    /// Start a row only after the source and pattern cells both have values.
    /// Keep the original Arrow owner and complete pattern compilation before
    /// publishing the first late argument request.
    pub fn admit_row_pattern(
        &mut self,
        array: &ArrayRef,
        index: usize,
        selected_ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Result<(), RowDataError>, KernelFailure> {
        self.require_no_pending_row()?;
        let source = PatternSource::checked_cell(array, index)?;
        if let Err(error) = self.pattern_row(source, selected_ordinal, control)? {
            return Ok(Err(error));
        }
        self.pending = Some(PendingRow {
            selected_ordinal,
            next_argument: FIRST_LATE_ARGUMENT,
        });
        Ok(Ok(()))
    }

    /// The next original argument ordinal for this row, if still required.
    pub fn next_late_argument(&self) -> Option<usize> {
        let next = self.pending.as_ref()?.next_argument;
        (next < self.argument_count).then_some(next)
    }

    /// Record a successful late value. The caller keeps its original value
    /// carrier alive until finish_row reads it with the other row operands.
    pub fn accept_late_argument(&mut self, ordinal: usize) -> Result<(), KernelFailure> {
        if self.next_late_argument() != Some(ordinal) {
            return Err(invalid("ordered regexp late argument arrived out of order"));
        }
        self.pending
            .as_mut()
            .expect("requested regexp row")
            .next_argument += 1;
        Ok(())
    }

    /// A late NULL or row error ends this row and suppresses later arguments.
    pub fn skip_row(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        if self.pending.take().is_none() {
            return Err(invalid("ordered regexp has no admitted row to skip"));
        }
        self.null(control)
    }

    /// Finish the exact admitted row. The pattern program is reused directly
    /// without compiling or re-observing the memo on return from a child.
    pub fn finish_row(
        &mut self,
        source: &str,
        late: &[RegexpArgument<'_>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let pending = self
            .pending
            .take()
            .ok_or_else(|| invalid("ordered regexp has no admitted row to finish"))?;
        if pending.next_argument != self.argument_count
            || late.len() != self.argument_count - FIRST_LATE_ARGUMENT
        {
            return Err(invalid("ordered regexp row is missing late arguments"));
        }
        let (pattern, program) = self
            .programs
            .as_ref()
            .and_then(PatternPrograms::last)
            .ok_or_else(|| invalid("ordered regexp lost its admitted pattern"))?;
        RegexpRow {
            operation: self.operation,
            pattern,
            program,
            output: &mut self.output,
            allocator: &self.allocator,
        }
        .evaluate(pending.selected_ordinal, source, late, control)
    }

    fn require_no_pending_row(&self) -> Result<(), KernelFailure> {
        if self.pending.is_some() {
            return Err(invalid("ordered regexp still has an admitted row"));
        }
        Ok(())
    }

    fn pattern_row(
        &mut self,
        source: PatternSource<'p>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Result<RegexpRow<'_, 'p>, RowDataError>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let programs = match &mut self.programs {
            Some(programs) => programs,
            slot @ None => slot.insert(PatternPrograms::try_new(Arc::clone(&self.allocator))?),
        };
        match programs.get(source, &mut work)? {
            Ok((pattern, program)) => {
                work.finish()?;
                Ok(Ok(RegexpRow {
                    operation: self.operation,
                    pattern,
                    program,
                    output: &mut self.output,
                    allocator: &self.allocator,
                }))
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

    pub fn null(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        self.require_no_pending_row()?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = self.output.null(&mut work);
        work.finish_result(result)
    }

    pub fn finish(self, control: &dyn KernelEvaluationControl) -> Result<ArrayRef, KernelFailure> {
        self.require_no_pending_row()?;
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
}

#[derive(Clone, Copy)]
pub enum RegexpArgument<'a> {
    Integer(i32),
    Bigint(i64),
    Text(&'a str),
}

impl RegexpRow<'_, '_> {
    pub fn evaluate(
        self,
        ordinal: usize,
        source: &str,
        late: &[RegexpArgument<'_>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let mut search = RegexpSearch::try_new(
                self.program,
                self.pattern.as_ref(),
                Arc::clone(self.allocator),
                &mut work,
            )?;
            match self
                .output
                .append(self.operation, source, late, &mut search, &mut work)
            {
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

struct Validity {
    bytes: BufferValues<u8>,
    len: usize,
    null_count: usize,
}

impl Validity {
    fn new(allocator: &HostAggregateAllocator) -> Self {
        Self {
            bytes: HostVec::new_in(allocator.clone()),
            len: 0,
            null_count: 0,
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
            self.null_count += 1;
        }
        self.len += 1;
        Ok(())
    }

    fn finish(self, stock: &Arc<OpaqueRetainedCharge>) -> Option<NullBuffer> {
        if self.null_count == 0 {
            return None;
        }
        let bits = BooleanBuffer::new(into_buffer(self.bytes, stock), 0, self.len);
        // SAFETY: each appended bit updates null_count in the same step.
        Some(unsafe { NullBuffer::new_unchecked(bits, self.null_count) })
    }
}

struct OffsetStrings {
    values: BufferValues<u8>,
    offsets: BufferValues<i32>,
    validity: Validity,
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
            validity: Validity::new(allocator),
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

    fn len(&self) -> usize {
        match self {
            Self::Offset(strings) => strings.validity.len,
            Self::View { builder, .. } => builder.len(),
        }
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
    Integer(BufferValues<i32>, Validity),
    Bigint(BufferValues<i64>, Validity),
    Text(Strings),
    List {
        field: FieldRef,
        strings: Strings,
        offsets: BufferValues<i32>,
        validity: Validity,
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
        let validity = Validity::new(&allocator);
        Ok(match ty {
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
                    strings: if field.data_type() == &DataType::Utf8View {
                        Strings::new_view(&host)?
                    } else {
                        Strings::Offset(OffsetStrings::new(&allocator, work)?)
                    },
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

    fn append(
        &mut self,
        operation: RegexpOperation,
        source: &str,
        late: &[RegexpArgument<'_>],
        search: &mut RegexpSearch<'_, '_>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), RegexpValueFailure> {
        use RegexpArgument::{Bigint, Integer, Text};
        match (operation, self, late) {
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
                let group = match late {
                    [Bigint(group)] => *group,
                    _ => 0,
                };
                search.extract_all(source, group, work, |found, work| {
                    strings.append(found, work)
                })?;
                let end =
                    i32::try_from(strings.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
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
                        strings.finish(stock, work)?,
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
    use crate::builtin::array_invocation_test_support::Host;
    use arrow_array::{Array, StringViewArray};
    use arrow_schema::Field;

    fn resumable_batch(
        operation: RegexpOperation,
        argument_count: usize,
        result: &DataType,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> RegexpBatch<'static> {
        let mut work = EvaluationCheckpoints::new(control);
        let output = Output::try_new(result, Arc::clone(&allocator), &mut work).unwrap();
        work.finish().unwrap();
        RegexpBatch {
            operation,
            argument_count,
            pending: None,
            programs: None,
            output,
            allocator,
        }
    }

    #[test]
    fn regexp_resumed_named_capture_retains_the_original_pattern_owner() {
        let control = super::super::tests::Control::default();
        for view in [false, true] {
            let host = Host::with_limit(1 << 20);
            let pattern = "^界(?<letter>a+)(b)?";
            let array: ArrayRef = if view {
                Arc::new(StringViewArray::from(vec!["prefix", "unused", pattern]))
            } else {
                Arc::new(StringArray::from(vec!["prefix", "unused", pattern]))
            };
            let array = array.slice(1, 2);
            let original = Arc::downgrade(&array);
            let mut batch = resumable_batch(
                RegexpOperation::Replace,
                3,
                &DataType::Utf8,
                host.clone(),
                &control,
            );
            batch
                .admit_row_pattern(&array, 1, 0, &control)
                .unwrap()
                .unwrap();
            drop(array);
            assert!(original.upgrade().is_some());
            assert_eq!(batch.next_late_argument(), Some(2));

            // A nested late argument can fill and turn over its own memo on
            // the same original Work while this row remains suspended.
            let nested_patterns: ArrayRef = Arc::new(StringArray::from(
                (0..70).map(|row| format!("p{row}")).collect::<Vec<_>>(),
            ));
            let mut nested = resumable_batch(
                RegexpOperation::Count,
                2,
                &DataType::Int64,
                host.clone(),
                &control,
            );
            for row in 0..nested_patterns.len() {
                nested
                    .admit_row_pattern(&nested_patterns, row, row, &control)
                    .unwrap()
                    .unwrap();
                assert_eq!(nested.next_late_argument(), None);
                assert!(nested.finish_row("", &[], &control).unwrap().is_none());
            }
            drop(nested.finish(&control).unwrap());
            assert!(original.upgrade().is_some());
            batch.accept_late_argument(2).unwrap();
            assert_eq!(batch.next_late_argument(), None);
            assert!(
                batch
                    .finish_row("界aabc", &[RegexpArgument::Text("${letter}!$2")], &control)
                    .unwrap()
                    .is_none()
            );
            let output = batch.finish(&control).unwrap();
            assert_eq!(
                output
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0),
                "aa!bc"
            );
            assert!(original.upgrade().is_none());
            drop(output);
            host.released();
        }
    }

    #[test]
    fn regexp_refused_pattern_admission_exposes_no_late_argument_or_retained_source() {
        let host = Host::with_limit(1 << 20);
        let control = super::super::tests::Control::default();
        let array: ArrayRef = Arc::new(StringArray::from(vec!["(?<valid>a)"]));
        let original = Arc::downgrade(&array);
        let mut batch = resumable_batch(
            RegexpOperation::Replace,
            3,
            &DataType::Utf8,
            host.clone(),
            &control,
        );
        host.arm_allocation(0, KernelFailure::DeadlineExceeded);
        assert!(matches!(
            batch.admit_row_pattern(&array, 0, 0, &control),
            Err(KernelFailure::DeadlineExceeded)
        ));
        assert_eq!(batch.next_late_argument(), None);
        drop(array);
        assert!(original.upgrade().is_none());
        drop(batch);
        host.released();
    }

    #[test]
    fn regexp_resumption_requests_late_arguments_in_order_and_skips_failed_rows() {
        let host = Host::with_limit(1 << 20);
        let control = super::super::tests::Control::default();
        let patterns: ArrayRef = Arc::new(StringArray::from(vec!["a", "(", "(?i)a"]));
        let make = || {
            resumable_batch(
                RegexpOperation::Position,
                4,
                &DataType::Int32,
                host.clone(),
                &control,
            )
        };
        let mut batch = make();
        batch
            .admit_row_pattern(&patterns, 0, 0, &control)
            .unwrap()
            .unwrap();
        assert!(batch.accept_late_argument(3).is_err());
        assert_eq!(batch.next_late_argument(), Some(2));
        batch.skip_row(&control).unwrap();
        assert_eq!(batch.next_late_argument(), None);

        let error = batch
            .admit_row_pattern(&patterns, 1, 1, &control)
            .unwrap()
            .unwrap_err();
        assert_eq!(error.selected_ordinal(), 1);
        assert_eq!(batch.next_late_argument(), None);
        batch.null(&control).unwrap();

        batch
            .admit_row_pattern(&patterns, 0, 2, &control)
            .unwrap()
            .unwrap();
        assert_eq!(batch.next_late_argument(), Some(2));
        batch.accept_late_argument(2).unwrap();
        assert_eq!(batch.next_late_argument(), Some(3));
        batch.accept_late_argument(3).unwrap();
        assert!(
            batch
                .finish_row(
                    "aaa",
                    &[RegexpArgument::Integer(2), RegexpArgument::Integer(2)],
                    &control
                )
                .unwrap()
                .is_none()
        );
        let output = batch.finish(&control).unwrap();
        let values = output.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [None, None, Some(3)]);
        drop(output);
        host.released();

        let mut refused = make();
        let unsupported = refused
            .admit_row_pattern(&patterns, 2, 0, &control)
            .unwrap_err();
        assert_eq!(
            unsupported.failure_fact().reason(),
            UNSUPPORTED_REGEXP_PATTERN
        );
        assert_eq!(refused.next_late_argument(), None);
        drop(refused);
        host.released();
    }

    #[test]
    fn regexp_selected_view_results_rollback_failed_replacement_and_preserve_list_children() {
        let host = Host::with_limit(1 << 20);
        let allocation: Arc<dyn AggregateStateAllocator> = host.clone();
        let control = super::super::tests::Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        let mut programs = PatternPrograms::try_new(allocation.clone()).unwrap();
        let (pattern, program) = programs
            .get(PatternSource::Borrowed("(a)?b"), &mut work)
            .unwrap()
            .unwrap();
        let mut search =
            RegexpSearch::try_new(program, pattern.as_ref(), allocation.clone(), &mut work)
                .unwrap();
        let stock = Arc::new(OpaqueRetainedCharge::try_new(allocation.clone()).unwrap());

        let mut text = Output::try_new(&DataType::Utf8View, allocation.clone(), &mut work).unwrap();
        let error = text
            .append(
                RegexpOperation::Replace,
                "long retained prefix ab",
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
            "long retained prefix ab",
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
            "abb",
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
}
