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

//! Prepared scalar SQL/JSON paths and the ordered value sequence they consume.

use novarocks_function_types::json_path::{
    JsonPathBinary, JsonPathComparison, JsonPathDispatch, JsonPathUnary,
};
use novarocks_type_contract::{CompileControlError, FunctionValueType};

pub mod regex;

#[derive(Clone, Copy, Debug)]
pub enum PathOperation<'a> {
    Unary(JsonPathUnary),
    Binary(JsonPathBinary),
    Compare(JsonPathComparison),
    Double,
    Ceiling,
    Floor,
    Abs,
    Datetime(Option<&'a str>),
    ValueConversion,
}

#[derive(Clone, Debug)]
pub struct PathResolution {
    pub dispatch: JsonPathDispatch,
    pub value_type: Option<FunctionValueType>,
}

#[derive(Debug)]
pub enum PathAuthorError {
    Invalid(String),
    Control(CompileControlError),
    Host(KernelFailure),
}

impl From<novarocks_type_contract::ValueTypeError> for PathAuthorError {
    fn from(error: novarocks_type_contract::ValueTypeError) -> Self {
        Self::Host(error.into())
    }
}

use crate::KernelFailure;
use crate::json_value::{JsonWork, Node, Scalar};
use novarocks_function_types::json_path::{JsonPathMethod, JsonPathNodeId};

/// The common scalar domain of unformatted PASSING and JSON_VALUE results.
pub fn supports_path_scalar_type(ty: &novarocks_type_contract::FunctionValueType) -> bool {
    use arrow_schema::DataType;
    use novarocks_type_contract::{TemporalType, ValueKind};

    match ty.value_type().kind() {
        ValueKind::String
        | ValueKind::BoundedCharacter(_)
        | ValueKind::Temporal(
            TemporalType::Time(_)
            | TemporalType::TimeWithTimeZone(_)
            | TemporalType::Timestamp(_)
            | TemporalType::TimestampWithTimeZone(_),
        )
        | ValueKind::Scalar(
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32,
        ) => true,
        ValueKind::Scalar(DataType::Decimal128(precision, scale)) => {
            *precision <= 38 && *scale >= 0
        }
        _ => false,
    }
}

pub fn path_static_effects(
    policy: &novarocks_function_types::json_path::JsonPathPolicy,
    has_environment: bool,
) -> crate::StaticScalarCallEffects {
    use novarocks_type_contract::{ArgumentControl, ExpressionEffects, FunctionVolatility};
    let own_effects = ExpressionEffects {
        value_stability: if has_environment {
            FunctionVolatility::Stable
        } else {
            FunctionVolatility::Immutable
        },
        may_raise_row_error: policy.may_raise_own_row_error(),
        ..ExpressionEffects::PURE_VALUE
    };
    crate::StaticScalarCallEffects {
        own_effects,
        argument_control: ArgumentControl::JsonPath,
        permits_filter_row_elimination: !own_effects.may_raise_row_error,
    }
}

mod buffers;
mod datetime;
mod materialize;
mod number;
mod operations;
mod output;
mod output_host;
mod preparation;
mod scalar_result;
mod sequence;
pub use buffers::{
    PathBuffer, PathInput, prepare_path_binary, prepare_path_input, prepare_path_text,
};
pub use materialize::materialize_path_results;
pub use number::PathNumber;
pub use operations::{PreparedPathOperations, resolve_path_operation};
pub use output::{PathOutputError, serialize_path_empty, serialize_path_query};
pub use output_host::JsonPathOutputHost;
pub use preparation::{PreparedJsonPath, validate_dispatch, validate_path_regex};
pub use scalar_result::PathScalarResult;
pub use sequence::{PathRow, evaluate_path};

#[cfg(test)]
mod tests;

/// Existing JSON input is borrowed. The only generated object is keyvalue's
/// three-field row, addressed in the same path evaluation's owned backing.
#[derive(Clone, Copy, Debug)]
pub enum PathItem<'a> {
    JsonValue(Node<'a>),
    Scalar(Scalar<'a>),
    Char { text: &'a str, padding: usize },
    Number(PathNumber),
    Null,
    GeneratedObject(usize),
}

#[derive(Clone, Copy, Debug)]
pub enum PathScalar<'a> {
    JsonValue(Scalar<'a>),
    Number(PathNumber),
}

impl PathScalar<'_> {
    pub fn as_native(&self) -> Scalar<'_> {
        match self {
            Self::JsonValue(value) => *value,
            Self::Number(value) => Scalar::Number(value.as_number()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathDataError<'a> {
    MissingCurrent,
    MissingLast,
    MissingMember(&'a str),
    Type(&'static str),
    ArithmeticCardinality,
    ArrayBounds { begin: i64, end: i64 },
    Subscript,
    Arithmetic,
    Datetime,
}

impl std::fmt::Display for PathDataError<'_> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingCurrent => {
                out.write_str("accessing current filter item with no enclosing filter")
            }
            Self::MissingLast => {
                out.write_str("accessing the last array index with no enclosing array")
            }
            Self::MissingMember(key) => write!(out, "missing member '{key}' in JSON object"),
            Self::Type(domain) => write!(out, "{domain} expected"),
            Self::ArithmeticCardinality => {
                out.write_str("arithmetic binary expression requires singleton operands")
            }
            Self::ArrayBounds { begin, end } => {
                write!(out, "invalid JSON array subscript: [{begin}, {end}]")
            }
            Self::Subscript => out.write_str("JSON array subscript is not a singleton integer"),
            Self::Arithmetic => out.write_str("invalid numeric operation in JSON path"),
            Self::Datetime => out.write_str("invalid datetime value for JSON path"),
        }
    }
}

#[derive(Debug)]
pub enum PathEvaluationError<'a> {
    Data(PathDataError<'a>),
    Host(KernelFailure),
}

impl<'a> From<PathDataError<'a>> for PathEvaluationError<'a> {
    fn from(error: PathDataError<'a>) -> Self {
        Self::Data(error)
    }
}

impl From<KernelFailure> for PathEvaluationError<'_> {
    fn from(error: KernelFailure) -> Self {
        Self::Host(error)
    }
}

/// Only the prepared Functions operation owner implements this contract in
/// production. Runtime failures remain separate from catchable path errors.
pub trait PathOperations<'a, C, W: JsonWork> {
    fn literal(
        &self,
        node: JsonPathNodeId,
        literal: &'a C,
        value_type: &FunctionValueType,
        work: &mut W,
    ) -> Result<PathItem<'a>, KernelFailure>;

    fn unary(
        &self,
        node: JsonPathNodeId,
        operand: PathScalar<'a>,
        work: &mut W,
    ) -> Result<Result<PathItem<'a>, PathDataError<'a>>, KernelFailure>;

    fn binary(
        &self,
        node: JsonPathNodeId,
        left: PathScalar<'a>,
        right: PathScalar<'a>,
        work: &mut W,
    ) -> Result<Result<PathItem<'a>, PathDataError<'a>>, KernelFailure>;

    fn compare(
        &self,
        node: JsonPathNodeId,
        left: PathScalar<'a>,
        right: PathScalar<'a>,
        work: &mut W,
    ) -> Result<Option<bool>, KernelFailure>;

    fn method(
        &self,
        node: JsonPathNodeId,
        operand: PathScalar<'a>,
        work: &mut W,
    ) -> Result<Result<PathItem<'a>, PathDataError<'a>>, KernelFailure>;

    fn subscript(
        &self,
        operand: PathScalar<'a>,
        work: &mut W,
    ) -> Result<Result<i32, PathDataError<'a>>, KernelFailure>;

    fn regex(&self, node: JsonPathNodeId, text: &str, work: &mut W) -> Result<bool, KernelFailure>;
}

fn method_domain(method: &JsonPathMethod) -> &'static str {
    match method {
        JsonPathMethod::Datetime { .. } => "character string",
        JsonPathMethod::KeyValue => "OBJECT",
        JsonPathMethod::Size => "ARRAY",
        JsonPathMethod::Double(_) => "NUMBER or character string",
        _ => "NUMBER",
    }
}
