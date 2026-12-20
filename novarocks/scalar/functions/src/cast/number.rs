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

use super::{CastPrepareError, CastRowResult, PreparedCastRecipe, TrinoCastMode, trino};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::json_sql_selected::{RowFailure, RowWork, assemble_bytes, assemble_view};
use crate::json_value::{FixedText, JsonWork};
use crate::kernel_control::{internal, invalid};
use crate::kernel_input::{EvaluationCheckpoints, logical_is_null};
use crate::{
    AggregateStateAllocator, EvaluatedArgument, KernelEvaluationControl, KernelFailure,
    RowDataError, SelectedValues, Selection,
};
use arrow_array::{Array, LargeBinaryArray};
use arrow_schema::DataType;
use novarocks_failure_types::kernel_reason;
use novarocks_scalar_types::{
    CharacterKind, FunctionValueType, Number, NumberError, NumberRef, ValueKind, ValueLogicalType,
};
use std::fmt::Write as _;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Operation {
    ParseText,
    FromJson,
    FromNumeric(trino::Numeric),
    ToVarchar(Option<u32>),
}

impl Operation {
    pub(super) const fn may_raise(self) -> bool {
        matches!(
            self,
            Self::ParseText | Self::FromJson | Self::ToVarchar(Some(_))
        )
    }
}

pub(super) fn prepare(
    source: &FunctionValueType,
    result: &FunctionValueType,
) -> Result<Option<Operation>, CastPrepareError> {
    let varchar = |value: &FunctionValueType| match value.value_type().kind() {
        ValueKind::String => Some(None),
        ValueKind::BoundedCharacter(ty) if ty.kind() == CharacterKind::Varchar => {
            Some(Some(ty.length()))
        }
        _ => None,
    };
    if source.logical_type() == ValueLogicalType::Number {
        let width = varchar(result).ok_or(CastPrepareError::Illegal)?;
        return match result.data_type() {
            DataType::Utf8 | DataType::Utf8View => Ok(Some(Operation::ToVarchar(width))),
            _ => Err(CastPrepareError::Unsupported),
        };
    }
    if result.logical_type() != ValueLogicalType::Number {
        return Ok(None);
    }
    if source.logical_type() == ValueLogicalType::Json {
        return if source.data_type() == &DataType::LargeBinary {
            Ok(Some(Operation::FromJson))
        } else {
            Err(CastPrepareError::Unsupported)
        };
    }
    if varchar(source).is_some() {
        return if trino::text_carrier(source.data_type()) {
            Ok(Some(Operation::ParseText))
        } else {
            Err(CastPrepareError::Unsupported)
        };
    }
    let numeric =
        trino::Numeric::from_kind(source.value_type().kind()).ok_or(CastPrepareError::Illegal)?;
    Ok(Some(Operation::FromNumeric(numeric)))
}

pub(super) fn evaluate<'a>(
    recipe: &PreparedCastRecipe,
    operation: Operation,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'a>,
    inherited: &[RowDataError],
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        if let EvaluatedArgument::SelectedColumn(values) = argument {
            if !values
                .selection()
                .same_rows_observed(selection, || work.step())?
                || values.values().len() != selection.len()
                || !std::ptr::eq(inherited, values.errors())
            {
                return Err(invalid(
                    "NUMBER CAST requires its original selection and row journal",
                ));
            }
        } else {
            if !inherited.is_empty() {
                return Err(invalid("NUMBER CAST has a foreign inherited row journal"));
            }
            argument.validate_shape_observed::<KernelFailure>(selection, || work.step())?;
        }
        let host = host.ok_or_else(|| {
            invalid("NUMBER CAST requires its original expression allocation scope")
        })?;
        work.flush()?;
        let ty = recipe.result_type().data_type();
        let suppress = recipe.cast_mode() == Some(TrinoCastMode::Try);
        let row = |ordinal, logical_row, work: &mut RowWork<'_, '_>| {
            evaluate_row(recipe, operation, argument, ordinal, logical_row, work)
        };
        if ty == &DataType::Utf8View {
            return assemble_view(ty, selection, inherited, suppress, host, &mut work, row);
        }
        let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
        match operation {
            Operation::ParseText | Operation::FromJson | Operation::FromNumeric(_) => {
                assemble_bytes::<i64, Vec<u8>>(
                    ty, selection, inherited, suppress, &allocator, host, &mut work, row,
                )
            }
            Operation::ToVarchar(_) => assemble_bytes::<i32, Vec<u8>>(
                ty, selection, inherited, suppress, &allocator, host, &mut work, row,
            ),
        }
    })();
    work.finish_result(result)
}

enum ParseFailure {
    Invalid,
    Outer(KernelFailure),
}

impl From<NumberError> for ParseFailure {
    fn from(_: NumberError) -> Self {
        Self::Invalid
    }
}

pub(super) fn evaluate_row(
    recipe: &PreparedCastRecipe,
    operation: Operation,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    logical_row: usize,
    work: &mut RowWork<'_, '_>,
) -> Result<Option<Vec<u8>>, RowFailure> {
    let Some(row) = nonnull_row(recipe, argument, ordinal, logical_row, work.work)? else {
        return Ok(None);
    };
    let values = argument.array().as_ref();
    // The canonical NUMBER constructor limits its coefficient to 200 decimal
    // digits, bounding the temporary magnitude and exposed output extent.
    let _scratch = work.reserve(1024)?;
    let output = match operation {
        Operation::ParseText | Operation::FromJson => {
            use super::json_mode::{checked_json, encode_failure, failed_cast};
            use crate::json_value::{Kind, Scalar, write_scalar_cast};

            let mut canonical = FixedText::<216>::new();
            let floating;
            let text = if operation == Operation::ParseText {
                trino::read_text(values, row)?
            } else {
                match checked_json(values, row, work.work)? {
                    Kind::Null => return Ok(None),
                    Kind::Scalar(Scalar::String(text)) => text,
                    Kind::Scalar(Scalar::Boolean(value)) => {
                        if value {
                            "1"
                        } else {
                            "0"
                        }
                    }
                    Kind::Scalar(value @ (Scalar::Real(_) | Scalar::Double(_))) => {
                        floating = trino::json_float_number_text(value)?;
                        floating.as_str()
                    }
                    Kind::Scalar(Scalar::Date(_) | Scalar::Temporal { .. }) => {
                        return Err(failed_cast());
                    }
                    Kind::Scalar(value) => {
                        // Cast the stored numeric value, independent of its optional JSON spelling.
                        write_scalar_cast(&mut canonical, value, work.work)
                            .map_err(encode_failure)?;
                        canonical.as_str()
                    }
                    _ => return Err(failed_cast()),
                }
            };
            let number = parse(text, work).map_err(|cause| match cause {
                ParseFailure::Invalid => RowFailure::Data {
                    reason: kernel_reason::INVALID_CAST_ARGUMENT,
                    message: "Cannot cast the value to NUMBER",
                },
                ParseFailure::Outer(cause) => cause.into(),
            })?;
            let bytes = number.into_bytes();
            work.reserve_output(bytes.capacity())?;
            bytes
        }
        Operation::FromNumeric(source) => {
            let text = trino::number_input_text(values, row, source)?;
            let number = parse(text.as_str(), work).map_err(|cause| match cause {
                ParseFailure::Invalid => internal("Numeric CAST produced invalid NUMBER text"),
                ParseFailure::Outer(cause) => cause,
            })?;
            let bytes = number.into_bytes();
            work.reserve_output(bytes.capacity())?;
            bytes
        }
        Operation::ToVarchar(width) => {
            let rendered = render_varchar(values, row, width).map_err(|cause| match cause {
                trino::ConversionFailure::Outer(cause) => cause.into(),
                _ => RowFailure::Data {
                    reason: kernel_reason::INVALID_CAST_ARGUMENT,
                    message: "NUMBER cannot be represented as the requested VARCHAR width",
                },
            })?;
            let text = rendered.as_str();
            work.reserve_output(text.len())?;
            let mut bytes = Vec::new();
            bytes
                .try_reserve_exact(text.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            bytes.extend_from_slice(text.as_bytes());
            bytes
        }
    };
    Ok(Some(output))
}

/// Read the same bounded VARCHAR conversion when a composing kernel owns the
/// original scratch reservation and consumes one selected row.
pub(super) fn evaluate_varchar_scalar(
    recipe: &PreparedCastRecipe,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    logical_row: usize,
    width: Option<u32>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<CastRowResult, KernelFailure> {
    let Some(row) = nonnull_row(recipe, argument, ordinal, logical_row, work)? else {
        return Ok(CastRowResult::Null);
    };
    match render_varchar(argument.array().as_ref(), row, width) {
        Ok(text) => {
            let mut output = String::new();
            output
                .try_reserve_exact(text.as_str().len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            output.push_str(text.as_str());
            Ok(CastRowResult::Text(output))
        }
        Err(trino::ConversionFailure::Outer(cause)) => Err(cause),
        Err(cause) => {
            work.flush()?;
            Ok(CastRowResult::RowError(RowDataError::from_domain(
                ordinal, cause,
            )?))
        }
    }
}

fn nonnull_row(
    recipe: &PreparedCastRecipe,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    logical_row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<usize>, KernelFailure> {
    let row = recipe.checked_row_with_shape(argument, ordinal, logical_row, work, |_| true)?;
    if !logical_is_null(argument.array().as_ref(), row, 1, work)? {
        Ok(Some(row))
    } else if recipe.source_type().nullable() {
        Ok(None)
    } else {
        Err(invalid("Non-null NUMBER CAST input contains an SQL NULL"))
    }
}

fn render_varchar(
    values: &dyn Array,
    row: usize,
    width: Option<u32>,
) -> Result<FixedText<216>, trino::ConversionFailure> {
    let values = values
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| internal("NUMBER CAST lost its selected carrier"))?;
    let number =
        NumberRef::decode(values.value(row)).map_err(|cause| internal(&cause.to_string()))?;
    // The sign, decimal point and exponent fit beside 200 significant digits.
    let mut text = FixedText::new();
    write!(text, "{number}").map_err(|_| internal("NUMBER text exceeded its bound"))?;
    if width.is_some_and(|width| text.as_str().len() > width as usize) {
        return Err(trino::ConversionFailure::Invalid);
    }
    Ok(text)
}

fn parse(text: &str, work: &mut RowWork<'_, '_>) -> Result<Number, ParseFailure> {
    Number::parse_observed(text, || work.step().map_err(ParseFailure::Outer))
}
