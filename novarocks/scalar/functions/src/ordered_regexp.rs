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

//! Registration, preparation and the row-borrow protocol for ordered regexps.

use crate::{
    AggregateStateAllocator, FunctionArgumentType, FunctionCallContract, FunctionId,
    FunctionResultType, FunctionSpecializationFailure, KernelEvaluationControl, KernelFailure,
    RowDataError, builtin::regexp_count::f10, kernel_control::invalid,
    selected_strings::SelectedStrings,
};
use arrow_array::{ArrayRef, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_scalar_types::ArgumentControl;
use std::sync::Arc;

/// The author selects the pattern domain together with the original operation.
/// A program memo belongs to one batch in that domain.
pub(crate) enum RegexpProfile {
    F10 {
        function: FunctionId,
        operation: f10::RegexpOperation,
    },
}

#[derive(Clone, Debug)]
pub struct PreparedRegexp {
    call: Arc<FunctionCallContract>,
    operation: f10::RegexpOperation,
}

impl PreparedRegexp {
    pub(crate) fn from_call(
        profile: &RegexpProfile,
        call: Arc<FunctionCallContract>,
    ) -> Result<Self, FunctionSpecializationFailure> {
        let RegexpProfile::F10 {
            function,
            operation,
        } = profile;
        if function != call.function_id()
            || call.effects().argument_control != ArgumentControl::OrderedRegexp
            || !accepts_call(*operation, &call)
        {
            return Err(FunctionSpecializationFailure::InvalidInput(
                "ordered regexp call differs from its registered operation",
            ));
        }
        Ok(Self {
            call,
            operation: *operation,
        })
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
        f10::RegexpBatch::start(self.operation, self.result_type(), allocator, control)
            .map(RegexpBatch)
    }
}

// The original resolver checks nominal types, widths and nullability. Verify
// the concrete carriers consumed by the selected operation before opening a batch.
fn accepts_call(operation: f10::RegexpOperation, call: &FunctionCallContract) -> bool {
    use FunctionArgumentType::Value;
    use f10::RegexpOperation::*;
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
            Count => false,
            Position => value.data_type() == &DataType::Int32,
            Extract | ExtractAll => value.data_type() == &DataType::Int64,
            Replace => text(value.data_type()),
        }
    });
    valid_late
        && match operation {
            Count => result.data_type() == &DataType::Int64,
            Position => result.data_type() == &DataType::Int32,
            Extract | Replace => text(result.data_type()),
            ExtractAll => matches!(result.data_type(), DataType::List(field)
            if field.is_nullable() && text(field.data_type())),
        }
}

/// An actual cell of the selected input, including its original slice and row.
/// Only the visible text of this cell is exposed to the matching engine.
#[derive(Clone, Copy)]
pub struct RegexpText<'a> {
    values: SelectedStrings<'a>,
    row: usize,
}

impl<'a> RegexpText<'a> {
    pub fn try_new(array: &'a ArrayRef, row: usize) -> Result<Self, KernelFailure> {
        let values = SelectedStrings::bind(array)?;
        if row >= values.len() || values.is_null(row) {
            return Err(invalid(
                "ordered regexp requires a visible non-null text cell",
            ));
        }
        Ok(Self { values, row })
    }

    fn text(self) -> &'a str {
        self.values.value(self.row)
    }
}

#[derive(Clone, Copy)]
pub enum RegexpArgument<'a> {
    Integer(i32),
    Bigint(i64),
    Text(&'a str),
}

impl<'a> RegexpArgument<'a> {
    pub fn try_new(array: &'a ArrayRef, row: usize) -> Result<Self, KernelFailure> {
        if row >= array.len() || array.is_null(row) {
            return Err(invalid(
                "ordered regexp requires a visible non-null late argument",
            ));
        }
        match array.data_type() {
            DataType::Int32 => array
                .as_any()
                .downcast_ref::<Int32Array>()
                .map(|values| Self::Integer(values.value(row))),
            DataType::Int64 => array
                .as_any()
                .downcast_ref::<Int64Array>()
                .map(|values| Self::Bigint(values.value(row))),
            DataType::Utf8 | DataType::Utf8View => {
                Some(Self::Text(RegexpText::try_new(array, row)?.text()))
            }
            _ => None,
        }
        .ok_or_else(|| invalid("ordered regexp late argument differs from its checked carrier"))
    }
}

pub struct RegexpBatch<'p>(f10::RegexpBatch<'p>);

impl<'p> RegexpBatch<'p> {
    pub fn pattern(
        &mut self,
        pattern: RegexpText<'p>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Result<RegexpRow<'_, 'p>, RowDataError>, KernelFailure> {
        Ok(self
            .0
            .pattern(pattern.text(), ordinal, control)?
            .map(|row| RegexpRow { row, ordinal }))
    }

    pub fn null(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        self.0.null(control)
    }

    pub fn finish(self, control: &dyn KernelEvaluationControl) -> Result<ArrayRef, KernelFailure> {
        self.0.finish(control)
    }
}

/// Holds the current program and output borrow while later operands are demanded.
#[must_use = "evaluate or skip the compiled row"]
pub struct RegexpRow<'g, 'p> {
    row: f10::RegexpRow<'g, 'p>,
    ordinal: usize,
}

impl RegexpRow<'_, '_> {
    pub fn skip(self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        self.row.skip(control)
    }

    pub fn evaluate(
        self,
        source: RegexpText<'_>,
        late: &[RegexpArgument<'_>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        self.row
            .evaluate(self.ordinal, source.text(), late, control)
    }
}
