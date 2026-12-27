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
    AggregateStateAllocator, FunctionCallContract, FunctionId, FunctionResultType,
    FunctionSpecializationFailure, KernelEvaluationControl, KernelFailure, RowDataError,
    kernel_control::invalid,
};
use arrow_array::{ArrayRef, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_scalar_types::ArgumentControl;
use novarocks_value_arrays::{ByteLayout, access::BoundByteSource};
use std::sync::Arc;

/// A family binds its algorithm once, before the first demand for a pattern.
pub trait RegexpImplementation: std::fmt::Debug + Send + Sync {
    fn accepts_arity(&self, arity: usize) -> bool;
    fn accepts_call(&self, call: &FunctionCallContract) -> bool;
    fn start<'p>(
        &self,
        result: &DataType,
        pattern_width: Option<usize>,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn RegexpBatchImplementation<'p> + 'p>, KernelFailure>;
}

pub trait RegexpBatchImplementation<'p> {
    fn pattern(
        &mut self,
        text: &'p str,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Result<(), RowDataError>, KernelFailure>;
    fn null(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure>;
    fn evaluate(
        &mut self,
        ordinal: usize,
        source: RegexpText<'_>,
        late: &[RegexpArgument<'_>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RowDataError>, KernelFailure>;
    fn finish(
        self: Box<Self>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>;
}

pub(crate) struct RegexpProfile {
    pub(crate) function: FunctionId,
    pub(crate) operation: Arc<dyn RegexpImplementation>,
}

#[derive(Clone, Debug)]
pub struct PreparedRegexp {
    call: Arc<FunctionCallContract>,
    operation: Arc<dyn RegexpImplementation>,
}

impl PreparedRegexp {
    pub(crate) fn from_call(
        profile: &RegexpProfile,
        call: Arc<FunctionCallContract>,
    ) -> Result<Self, FunctionSpecializationFailure> {
        let RegexpProfile {
            function,
            operation,
        } = profile;
        if function != call.function_id()
            || call.effects().argument_control != ArgumentControl::OrderedRegexp
            || !operation.accepts_call(&call)
        {
            return Err(FunctionSpecializationFailure::InvalidInput(
                "ordered regexp call differs from its registered operation",
            ));
        }
        Ok(Self {
            call,
            operation: Arc::clone(operation),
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
        let Some(crate::FunctionArgumentType::Value(pattern)) =
            self.call.selected().argument_types.get(1)
        else {
            return Err(invalid("missing selected regexp pattern type"));
        };
        self.operation
            .start(
                self.result_type(),
                crate::character_value::fixed_char_width(pattern),
                allocator,
                control,
            )
            .map(RegexpBatch)
    }
}

/// An actual cell of the selected input, including its original slice and row.
/// Only the visible text of this cell is exposed to the matching engine.
#[derive(Clone, Copy)]
pub struct RegexpText<'a> {
    pub(crate) values: BoundByteSource<'a>,
    pub(crate) row: usize,
    text: &'a str,
}

impl<'a> RegexpText<'a> {
    pub fn try_new(array: &'a ArrayRef, row: usize) -> Result<Self, KernelFailure> {
        if row >= array.len() || !matches!(array.data_type(), DataType::Utf8 | DataType::Utf8View) {
            return Err(invalid(
                "ordered regexp requires a visible non-null text cell",
            ));
        }
        let layout = ByteLayout::from_data_type(array.data_type())
            .ok_or_else(|| invalid("invalid regexp text layout"))?;
        let values = BoundByteSource::bind(array, layout).map_err(KernelFailure::from_domain)?;
        let text = values
            .text(row)
            .map_err(KernelFailure::from_domain)?
            .ok_or_else(|| invalid("ordered regexp requires non-null text"))?;
        Ok(Self { values, row, text })
    }

    pub fn text(self) -> &'a str {
        self.text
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

pub struct RegexpBatch<'p>(Box<dyn RegexpBatchImplementation<'p> + 'p>);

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
            .map(|()| RegexpRow {
                row: self.0.as_mut(),
                ordinal,
            }))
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
    row: &'g mut (dyn RegexpBatchImplementation<'p> + 'p),
    ordinal: usize,
}

impl RegexpRow<'_, '_> {
    pub fn skip(self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        self.row.null(control)
    }

    pub fn evaluate(
        self,
        source: RegexpText<'_>,
        late: &[RegexpArgument<'_>],
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RowDataError>, KernelFailure> {
        self.row.evaluate(self.ordinal, source, late, control)
    }
}
