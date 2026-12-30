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

use std::collections::HashMap;

use arrow::datatypes::DataType;
use novarocks_function_types::json_path::{
    JsonPathCall, JsonPathContractError, JsonPathEncoding, JsonPathExistsError, JsonPathInput,
    JsonPathInputFormat, JsonPathItemsError, JsonPathNesting, JsonPathOutput, JsonPathPolicy,
    JsonPathQueryBehavior, JsonPathValueBehavior, JsonPathWrapper,
};
use novarocks_functions::json_path::{path_items_type, supports_path_scalar_type};
use novarocks_scalar_types::{
    CompileCheckpoints, FunctionValueType, TemporalType, ValueKind, ValueLogicalType,
    ValueTypeError,
};
use novarocks_sql_parser::{Span, ast};

use super::{PathAnalysisError, PathDiagnosticKind, diagnostic};

#[derive(Clone, Copy)]
pub(in super::super) enum ScalarPath<'a> {
    Exists(ast::JsonExistsErrorBehavior),
    Value {
        returning: Option<&'a FunctionValueType>,
        on_empty: ast::JsonValueBehavior,
        on_error: ast::JsonValueBehavior,
    },
    Query {
        returning: Option<&'a FunctionValueType>,
        format: Option<ast::JsonFormat>,
        wrapper: ast::JsonQueryWrapperBehavior,
        quotes: Option<ast::JsonQueryQuotesBehavior>,
        on_empty: ast::JsonQueryBehavior,
        on_error: ast::JsonQueryBehavior,
    },
    /// The rows of JSON_TABLE's root path and of the paths nested in it.
    Items {
        on_error: ast::JsonTableErrorBehavior,
        nested: Option<&'a NestedPaths>,
    },
}

/// A path read over each item of the enclosing path.
#[derive(Debug)]
pub(in super::super) struct NestedPath {
    /// The path's place among the declared paths of its JSON_TABLE.
    pub position: usize,
    pub invocation: ast::JsonPathInvocation,
    pub nested: Option<NestedPaths>,
}

/// The paths nested in one item, in the order their combination names them.
#[derive(Debug)]
pub(in super::super) struct NestedPaths {
    pub nesting: JsonPathNesting,
    pub paths: Vec<NestedPath>,
}

impl ScalarPath<'_> {
    pub(in super::super) const fn name(self) -> &'static str {
        match self {
            Self::Exists(_) => "JSON_EXISTS",
            Self::Value { .. } => "JSON_VALUE",
            Self::Query { .. } => "JSON_QUERY",
            Self::Items { .. } => "JSON_TABLE",
        }
    }
}

pub(in super::super) fn validate_path_name(
    invocation: &ast::JsonPathInvocation,
    scalar: ScalarPath<'_>,
) -> Result<(), PathAnalysisError> {
    if let Some(path_name) = &invocation.path_name
        && !matches!(scalar, ScalarPath::Items { .. })
    {
        let name = scalar.name();
        return Err(diagnostic(
            PathDiagnosticKind::InvalidPath,
            path_name.span,
            None,
            format!("JSON path name is not allowed in {name} function"),
        ));
    }
    Ok(())
}

/// The name a path or JSON_TABLE declaration is known by.
pub(in super::super) fn canonical_name(name: &ast::Ident) -> String {
    if name.quoted {
        name.value.clone()
    } else {
        name.value.to_uppercase()
    }
}

pub(super) struct InvocationFacts {
    pub inputs: Box<[JsonPathInput]>,
    pub passing_coercions: Box<[Option<FunctionValueType>]>,
    pub parameters: HashMap<String, u32>,
}

pub(super) fn prepare_invocation(
    invocation: &ast::JsonPathInvocation,
    scalar: ScalarPath<'_>,
    scalar_span: Span,
    typed_inputs: &[FunctionValueType],
    work: &mut CompileCheckpoints<'_>,
) -> Result<InvocationFacts, PathAnalysisError> {
    validate_path_name(invocation, scalar)?;
    let Some((context, passing)) = typed_inputs.split_first() else {
        return Err(JsonPathContractError::ArgumentCount.into());
    };
    if passing.len() != invocation.path_parameters.len() {
        return Err(JsonPathContractError::ArgumentCount.into());
    }

    let input_format = formatted_input(
        context,
        invocation.input_format,
        invocation.input_expression.span(),
    )?;
    let mut inputs = vec![JsonPathInput {
        value_type: context.clone(),
        format: input_format,
    }];
    let mut passing_coercions = Vec::new();
    let mut parameters = HashMap::new();
    for (index, (parameter, value_type)) in
        invocation.path_parameters.iter().zip(passing).enumerate()
    {
        work.step()?;
        let slot = u32::try_from(index + 1).map_err(|_| JsonPathContractError::ArgumentCount)?;
        let name = canonical_name(&parameter.name);
        if parameters.insert(name.clone(), slot).is_some() {
            return Err(diagnostic(
                PathDiagnosticKind::DuplicateParameterName,
                parameter.name.span,
                None,
                format!("{name} JSON path parameter is specified more than once"),
            ));
        }
        let parameter_format = parameter.format.or_else(|| {
            (is_json(value_type)
                || matches!(
                    &parameter.parameter,
                    ast::Expr::JsonQuery(_) | ast::Expr::JsonArray(_) | ast::Expr::JsonObject(_)
                ))
            .then_some(ast::JsonFormat::Json)
        });
        let (format, coercion) = match parameter_format {
            Some(format) => (
                formatted_input(value_type, format, parameter.parameter.span())?,
                None,
            ),
            None => (
                JsonPathInputFormat::SqlValue,
                plain_parameter_coercion(value_type, scalar_span, parameter.parameter.span())?,
            ),
        };
        inputs.push(JsonPathInput {
            value_type: coercion.as_ref().unwrap_or(value_type).clone(),
            format,
        });
        passing_coercions.push(coercion);
    }

    Ok(InvocationFacts {
        inputs: inputs.into_boxed_slice(),
        passing_coercions: passing_coercions.into_boxed_slice(),
        parameters,
    })
}

fn formatted_input(
    source: &FunctionValueType,
    format: ast::JsonFormat,
    span: Span,
) -> Result<JsonPathInputFormat, PathAnalysisError> {
    if format == ast::JsonFormat::Json && is_json(source) {
        Ok(JsonPathInputFormat::JsonValue)
    } else if format == ast::JsonFormat::Json && (is_character(source) || is_unknown(source)) {
        Ok(JsonPathInputFormat::Text)
    } else if is_binary(source) || is_unknown(source) {
        Ok(JsonPathInputFormat::Binary(encoding(format)))
    } else {
        Err(diagnostic(
            PathDiagnosticKind::TypeMismatch,
            span,
            None,
            format!(
                "Cannot read input of type {:?} as JSON using formatting {}",
                source.value_type().kind(),
                format_text(format),
            ),
        ))
    }
}

fn plain_parameter_coercion(
    source: &FunctionValueType,
    scalar_span: Span,
    parameter_span: Span,
) -> Result<Option<FunctionValueType>, PathAnalysisError> {
    if supports_path_scalar_type(source) || is_unknown(source) {
        Ok(None)
    } else if matches!(
        source.value_type().kind(),
        ValueKind::Nominal(ValueLogicalType::Uuid | ValueLogicalType::IpAddress)
            | ValueKind::Temporal(TemporalType::Interval(_))
            | ValueKind::Scalar(DataType::Interval(_))
    ) {
        // The SQL cast remains in this parameter's original demand position.
        Ok(Some(FunctionValueType::new(
            DataType::Utf8View,
            source.nullable(),
        )))
    } else {
        let error_span = if is_binary(source) {
            parameter_span
        } else {
            scalar_span
        };
        Err(diagnostic(
            PathDiagnosticKind::UnsupportedParameter,
            error_span,
            None,
            format!(
                "Unsupported type of JSON path parameter: {:?}",
                source.value_type().kind(),
            ),
        ))
    }
}

/// The type of one item selected by a JSON_TABLE path.
pub(super) fn path_item_type(span: Span) -> Result<FunctionValueType, PathAnalysisError> {
    FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, ValueLogicalType::Json)
        .map_err(|error| type_mismatch(error, span))
}

/// The type of the rows a JSON_TABLE path returns for its nested `children`.
pub(super) fn path_rows_type(
    policy: &JsonPathPolicy,
    children: &[JsonPathCall],
    span: Span,
) -> Result<FunctionValueType, PathAnalysisError> {
    path_items_type(policy, children).map_err(|error| type_mismatch(error, span))
}

fn type_mismatch(error: ValueTypeError, span: Span) -> PathAnalysisError {
    diagnostic(
        PathDiagnosticKind::TypeMismatch,
        span,
        None,
        error.to_string(),
    )
}

pub(super) fn items_policy(
    on_error: ast::JsonTableErrorBehavior,
    nested: Option<JsonPathNesting>,
) -> JsonPathPolicy {
    JsonPathPolicy::Items {
        on_error: match on_error {
            ast::JsonTableErrorBehavior::Empty => JsonPathItemsError::Empty,
            ast::JsonTableErrorBehavior::Error => JsonPathItemsError::Error,
        },
        nested,
    }
}

pub(super) struct ResultFacts {
    pub value_type: FunctionValueType,
    pub policy: Option<JsonPathPolicy>,
    pub output_coercion: Option<FunctionValueType>,
}

pub(super) fn prepare_result(
    scalar: ScalarPath<'_>,
    span: Span,
    context: &FunctionValueType,
) -> Result<ResultFacts, PathAnalysisError> {
    let varchar = || FunctionValueType::new(DataType::Utf8View, true);
    let facts = match scalar {
        ScalarPath::Exists(on_error) => ResultFacts {
            value_type: FunctionValueType::new(DataType::Boolean, true),
            policy: Some(JsonPathPolicy::Exists {
                on_error: match on_error {
                    ast::JsonExistsErrorBehavior::False => JsonPathExistsError::False,
                    ast::JsonExistsErrorBehavior::True => JsonPathExistsError::True,
                    ast::JsonExistsErrorBehavior::Unknown => JsonPathExistsError::Unknown,
                    ast::JsonExistsErrorBehavior::Error => JsonPathExistsError::Error,
                },
            }),
            output_coercion: None,
        },
        ScalarPath::Items { on_error, .. } => {
            let policy = items_policy(on_error, None);
            ResultFacts {
                value_type: path_rows_type(&policy, &[], span)?,
                policy: Some(policy),
                output_coercion: None,
            }
        }
        ScalarPath::Value { returning, .. } => {
            let result = returning
                .map(|result| nullable_result(result, span))
                .transpose()?
                .unwrap_or_else(varchar);
            if !supports_path_scalar_type(&result) {
                return Err(diagnostic(
                    PathDiagnosticKind::TypeMismatch,
                    span,
                    None,
                    format!(
                        "Invalid return type of function JSON_VALUE: {:?}",
                        result.value_type().kind()
                    ),
                ));
            }
            ResultFacts {
                value_type: result,
                policy: None,
                output_coercion: None,
            }
        }
        ScalarPath::Query {
            returning,
            format,
            wrapper,
            quotes,
            on_empty,
            on_error,
        } => {
            let result = if let Some(returning) = returning {
                nullable_result(returning, span)?
            } else if is_json(context) {
                nullable_result(context, span)?
            } else {
                varchar()
            };
            let encoding_format = format.unwrap_or(ast::JsonFormat::Json);
            let omit_quotes = quotes == Some(ast::JsonQueryQuotesBehavior::Omit);
            if let Some(quotes) = quotes
                && wrapper != ast::JsonQueryWrapperBehavior::Without
            {
                let quotes = match quotes {
                    ast::JsonQueryQuotesBehavior::Keep => "KEEP",
                    ast::JsonQueryQuotesBehavior::Omit => "OMIT",
                };
                let wrapper = match wrapper {
                    ast::JsonQueryWrapperBehavior::Conditional => "CONDITIONAL",
                    ast::JsonQueryWrapperBehavior::Unconditional => "UNCONDITIONAL",
                    ast::JsonQueryWrapperBehavior::Without => unreachable!("wrapper specified"),
                };
                return Err(diagnostic(
                    PathDiagnosticKind::InvalidFunctionArgument,
                    span,
                    None,
                    format!(
                        "{quotes} QUOTES behavior specified with WITH {wrapper} ARRAY WRAPPER behavior"
                    ),
                ));
            }
            if is_json(&result) && omit_quotes {
                return Err(diagnostic(
                    PathDiagnosticKind::InvalidFunctionArgument,
                    span,
                    None,
                    "OMIT QUOTES behavior is not allowed when JSON_QUERY returns JSON",
                ));
            }
            let output = if is_json(&result) && encoding_format == ast::JsonFormat::Json {
                JsonPathOutput::JsonValue
            } else if is_character(&result) && encoding_format == ast::JsonFormat::Json {
                JsonPathOutput::Text { omit_quotes }
            } else if is_binary(&result) {
                JsonPathOutput::Binary {
                    encoding: encoding(encoding_format),
                    omit_quotes,
                }
            } else {
                return Err(diagnostic(
                    PathDiagnosticKind::TypeMismatch,
                    span,
                    None,
                    format!(
                        "Cannot output JSON value as {:?} using formatting {}",
                        result.value_type().kind(),
                        format_text(encoding_format),
                    ),
                ));
            };
            let (value_type, output_coercion) = if let JsonPathOutput::Text { .. } = output {
                let intermediate = varchar();
                let output_coercion = (result != intermediate).then_some(result);
                (intermediate, output_coercion)
            } else {
                (result, None)
            };
            ResultFacts {
                value_type,
                policy: Some(JsonPathPolicy::Query {
                    on_empty: query_behavior(on_empty),
                    on_error: query_behavior(on_error),
                    wrapper: match wrapper {
                        ast::JsonQueryWrapperBehavior::Conditional => JsonPathWrapper::Conditional,
                        ast::JsonQueryWrapperBehavior::Unconditional => {
                            JsonPathWrapper::Unconditional
                        }
                        ast::JsonQueryWrapperBehavior::Without => JsonPathWrapper::None,
                    },
                    output,
                }),
                output_coercion,
            }
        }
    };
    Ok(facts)
}

pub(super) fn value_behavior(behavior: ast::JsonValueBehavior) -> JsonPathValueBehavior {
    match behavior {
        ast::JsonValueBehavior::Null => JsonPathValueBehavior::Null,
        ast::JsonValueBehavior::Error => JsonPathValueBehavior::Error,
        ast::JsonValueBehavior::Default => JsonPathValueBehavior::Default,
    }
}

fn query_behavior(behavior: ast::JsonQueryBehavior) -> JsonPathQueryBehavior {
    match behavior {
        ast::JsonQueryBehavior::Null => JsonPathQueryBehavior::Null,
        ast::JsonQueryBehavior::Error => JsonPathQueryBehavior::Error,
        ast::JsonQueryBehavior::EmptyArray => JsonPathQueryBehavior::EmptyArray,
        ast::JsonQueryBehavior::EmptyObject => JsonPathQueryBehavior::EmptyObject,
    }
}

fn nullable_result(
    value: &FunctionValueType,
    span: Span,
) -> Result<FunctionValueType, PathAnalysisError> {
    value.with_nullable(true).map_err(|error| {
        diagnostic(
            PathDiagnosticKind::TypeMismatch,
            span,
            None,
            error.to_string(),
        )
    })
}

fn is_json(value: &FunctionValueType) -> bool {
    value.logical_type() == ValueLogicalType::Json
}

fn is_character(value: &FunctionValueType) -> bool {
    matches!(
        value.value_type().kind(),
        ValueKind::String | ValueKind::BoundedCharacter(_)
    )
}

fn is_binary(value: &FunctionValueType) -> bool {
    value.value_type().kind() == &ValueKind::Binary
}

fn is_unknown(value: &FunctionValueType) -> bool {
    value.value_type().kind() == &ValueKind::Scalar(DataType::Null)
}

fn encoding(format: ast::JsonFormat) -> JsonPathEncoding {
    match format {
        ast::JsonFormat::Json | ast::JsonFormat::Utf8 => JsonPathEncoding::Utf8,
        ast::JsonFormat::Utf16 => JsonPathEncoding::Utf16,
        ast::JsonFormat::Utf32 => JsonPathEncoding::Utf32,
    }
}

fn format_text(format: ast::JsonFormat) -> &'static str {
    match format {
        ast::JsonFormat::Json => "JSON",
        ast::JsonFormat::Utf8 => "JSON ENCODING UTF8",
        ast::JsonFormat::Utf16 => "JSON ENCODING UTF16",
        ast::JsonFormat::Utf32 => "JSON ENCODING UTF32",
    }
}
