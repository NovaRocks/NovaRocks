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

use arrow::datatypes::DataType;
use novarocks_expression::typing::NodeShape;
use novarocks_functions::json_sql::{JsonEncoding, JsonFunction, is_json, is_text};
use novarocks_scalar_types::{FunctionValueType, TrinoCastMode, ValueKind};
use novarocks_sql_parser::ast;

use crate::analysis::{ExprKind, TypedExpr};
use crate::analyze_error::AnalyzeError;

use super::AnalyzerContext;
use super::scope::AnalyzerScope;

impl AnalyzerContext<'_> {
    pub(super) fn analyze_json_constructor_syntax(
        &self,
        node: &ast::JsonConstructor,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let source = self.analyze_expr(&node.expression, scope)?;
        self.read_json_input(source, node.format, false, node.expression.span())
    }

    pub(super) fn analyze_json_serialize_syntax(
        &self,
        node: &ast::JsonSerialize,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let source = self.analyze_expr(&node.expression, scope)?;
        let source = self.read_json_input(
            source,
            node.input_format,
            node.error_behavior == ast::JsonSerializeErrorBehavior::Null,
            node.expression.span(),
        )?;
        self.write_json_output(
            source,
            node.returned_type.as_ref(),
            node.output_format,
            false,
            node.span,
        )
    }

    pub(super) fn analyze_json_object_syntax(
        &self,
        node: &ast::JsonObject,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let mut keys = Vec::new();
        let mut values = Vec::new();
        for member in &node.members {
            self.check_control()?;
            let key = self.analyze_expr(&member.key, scope)?;
            if !is_text(&key.value_type) {
                return Err(AnalyzeError::invalid_function_argument(
                    "JSON_OBJECT key must be a character string",
                    member.key.span(),
                ));
            }
            keys.push(key);
            values.push(self.analyze_json_member(&member.value, member.format, scope)?);
        }
        // Trino evaluates the key row before the value row. Preserve
        // each group's original order when lowering to selected arguments.
        keys.extend(values);
        let source = self.bind_json_call(
            JsonFunction::Object {
                null_on_null: node.null_on_null,
                unique: node.unique_keys,
            },
            keys,
            node.span,
        )?;
        self.write_json_output(
            source,
            node.returned_type.as_ref(),
            node.output_format,
            true,
            node.span,
        )
    }

    pub(super) fn analyze_json_array_syntax(
        &self,
        node: &ast::JsonArray,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let mut args = Vec::new();
        for element in &node.elements {
            self.check_control()?;
            args.push(self.analyze_json_member(&element.value, element.format, scope)?);
        }
        let source = self.bind_json_call(
            JsonFunction::Array {
                null_on_null: node.null_on_null,
            },
            args,
            node.span,
        )?;
        self.write_json_output(
            source,
            node.returned_type.as_ref(),
            node.output_format,
            true,
            node.span,
        )
    }

    fn analyze_json_member(
        &self,
        expr: &ast::Expr,
        format: Option<ast::JsonFormat>,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let mut source = self.analyze_expr(expr, scope)?;
        if let Some(format) = format.or_else(|| {
            (is_json(&source.value_type)
                || matches!(
                    expr,
                    ast::Expr::JsonObject(_) | ast::Expr::JsonArray(_) | ast::Expr::JsonQuery(_)
                ))
            .then_some(ast::JsonFormat::Json)
        }) {
            return self.read_json_input(source, format, false, expr.span());
        }
        if !is_text(&source.value_type)
            && !matches!(
                source.value_type.value_type().kind(),
                ValueKind::Scalar(
                    DataType::Null
                        | DataType::Boolean
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Float32
                        | DataType::Float64
                        | DataType::Decimal128(..)
                ) | ValueKind::Nominal(novarocks_scalar_types::ValueLogicalType::Number)
            )
        {
            // The constructor has its own implicit text conversion for
            // nonnumeric scalars, including UUID, IPADDRESS and datetime.
            if matches!(source.value_type.value_type().kind(), ValueKind::Binary)
                || !matches!(
                    source.value_type.value_type().kind(),
                    ValueKind::Nominal(
                        novarocks_scalar_types::ValueLogicalType::Uuid
                            | novarocks_scalar_types::ValueLogicalType::IpAddress
                    ) | ValueKind::Temporal(_)
                        | ValueKind::Scalar(DataType::Date32)
                )
            {
                return Err(AnalyzeError::unsupported_expression(
                    "Unsupported type of SQL/JSON constructor member",
                    expr.span(),
                ));
            }
            source = self.cast_with_trino_mode(
                source,
                FunctionValueType::new(DataType::Utf8View, true),
                TrinoCastMode::Explicit,
                expr.span(),
            )?;
        }
        self.bind_json_call(JsonFunction::Scalar, vec![source], expr.span())
    }

    fn read_json_input(
        &self,
        source: TypedExpr,
        format: ast::JsonFormat,
        null_on_error: bool,
        span: novarocks_sql_parser::Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let ty = &source.value_type;
        let operation = if format == ast::JsonFormat::Json && is_json(ty) {
            return Ok(source);
        } else if format == ast::JsonFormat::Json
            && (is_text(ty) || ty.data_type() == &DataType::Null)
        {
            JsonFunction::ReadText { null_on_error }
        } else if (ty.value_type().kind() == &ValueKind::Binary
            && matches!(ty.data_type(), DataType::Binary | DataType::BinaryView))
            || ty.data_type() == &DataType::Null
        {
            JsonFunction::ReadBinary {
                encoding: json_encoding(format),
                null_on_error,
            }
        } else {
            return Err(AnalyzeError::type_mismatch(
                format!(
                    "Cannot read input of type {:?} with JSON format {format:?}",
                    ty.value_type().kind()
                ),
                span,
            ));
        };
        self.bind_json_call(operation, vec![source], span)
    }

    fn write_json_output(
        &self,
        source: TypedExpr,
        declaration: Option<&ast::TypeName>,
        format: Option<ast::JsonFormat>,
        allows_json: bool,
        span: novarocks_sql_parser::Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let target = declaration
            .map(|decl| {
                super::helpers::sql_type_to_value_type(
                    decl,
                    source.value_type.nullable(),
                    self.control,
                )
            })
            .transpose()?
            .unwrap_or_else(|| {
                FunctionValueType::new(DataType::Utf8View, source.value_type.nullable())
            });
        let format = format.unwrap_or(ast::JsonFormat::Json);
        if allows_json && format == ast::JsonFormat::Json && is_json(&target) {
            return Ok(source);
        }
        if target.value_type().kind() == &ValueKind::Binary
            && matches!(target.data_type(), DataType::Binary | DataType::BinaryView)
        {
            return self.bind_json_call(
                JsonFunction::SerializeBinary(json_encoding(format)),
                vec![source],
                span,
            );
        }
        if format != ast::JsonFormat::Json || !is_text(&target) {
            return Err(AnalyzeError::type_mismatch(
                format!(
                    "Cannot output JSON as {:?} with format {format:?}",
                    target.value_type().kind()
                ),
                span,
            ));
        }
        let text = self.bind_json_call(JsonFunction::Format, vec![source], span)?;
        if text.value_type == target {
            return Ok(text);
        }
        self.cast_with_trino_mode(text, target, TrinoCastMode::Explicit, span)
    }

    fn bind_json_call(
        &self,
        operation: JsonFunction,
        arguments: Vec<TypedExpr>,
        span: novarocks_sql_parser::Span,
    ) -> Result<TypedExpr, AnalyzeError> {
        let call = self.type_scalar_call(
            NodeShape::TrustedCall {
                function: &operation.function_id(),
            },
            arguments,
            span,
        )?;
        Ok(TypedExpr {
            value_type: call.value_type().clone(),
            kind: ExprKind::FunctionCall {
                name: operation.name().to_string(),
                args: call.args.into(),
                volatility: call.binding.semantics.volatility,
                binding: call.binding,
                distinct: false,
            },
        })
    }

    pub(super) fn analyze_json_query_syntax(
        &self,
        node: &ast::JsonQuery,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        use super::json_path::ScalarPath;
        let returning = self.json_path_return_type(node.returned_type.as_ref())?;
        self.analyze_scalar_path(
            &node.path_invocation,
            ScalarPath::Query {
                returning: returning.as_ref(),
                format: node.output_format,
                wrapper: node.wrapper_behavior,
                quotes: node.quotes_behavior,
                on_empty: node.empty_behavior,
                on_error: node.error_behavior,
            },
            [None, None],
            node.span,
            scope,
        )
    }

    pub(super) fn analyze_json_exists_syntax(
        &self,
        node: &ast::JsonExists,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        self.analyze_scalar_path(
            &node.path_invocation,
            super::json_path::ScalarPath::Exists(node.error_behavior),
            [None, None],
            node.span,
            scope,
        )
    }

    pub(super) fn analyze_json_value_syntax(
        &self,
        node: &ast::JsonValue,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        let returning = self.json_path_return_type(node.returned_type.as_ref())?;
        self.analyze_scalar_path(
            &node.path_invocation,
            super::json_path::ScalarPath::Value {
                returning: returning.as_ref(),
                on_empty: node.empty_behavior,
                on_error: node.error_behavior,
            },
            [node.empty_default.as_ref(), node.error_default.as_ref()],
            node.span,
            scope,
        )
    }

    pub(super) fn json_path_return_type(
        &self,
        declaration: Option<&ast::TypeName>,
    ) -> Result<Option<FunctionValueType>, AnalyzeError> {
        declaration
            .map(|decl| super::helpers::sql_type_to_value_type(decl, true, self.control))
            .transpose()
    }

    fn analyze_scalar_path(
        &self,
        invocation: &ast::JsonPathInvocation,
        shape: super::json_path::ScalarPath<'_>,
        defaults: [Option<&ast::Expr>; 2],
        span: novarocks_sql_parser::Span,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        super::json_path::validate_path_name(invocation, shape)
            .map_err(|error| json_path_error(error, span))?;

        let mut inputs = Vec::with_capacity(invocation.path_parameters.len() + 1);
        inputs.push(self.analyze_expr(&invocation.input_expression, scope)?);
        for parameter in &invocation.path_parameters {
            inputs.push(self.analyze_expr(&parameter.parameter, scope)?);
        }
        self.bind_json_path(
            invocation,
            shape,
            inputs,
            defaults,
            shape.name(),
            span,
            scope,
        )
    }

    /// Bind a path over its analyzed document and PASSING values. `scope` is
    /// read only by the default expressions. `owner` names the construct that
    /// declared them.
    pub(super) fn bind_json_path(
        &self,
        invocation: &ast::JsonPathInvocation,
        shape: super::json_path::ScalarPath<'_>,
        inputs: Vec<TypedExpr>,
        defaults: [Option<&ast::Expr>; 2],
        owner: &str,
        span: novarocks_sql_parser::Span,
        scope: &AnalyzerScope,
    ) -> Result<TypedExpr, AnalyzeError> {
        use super::json_path::{PathAuthors, analyze_json_path};
        use novarocks_functions::json_path::{resolve_path_operation, validate_path_regex};
        use std::sync::Arc;

        let name = shape.name();
        let types: Vec<_> = inputs
            .iter()
            .map(|input| input.value_type.clone())
            .collect();

        let (analyzed, environment) = self.with_typing(span, |typing, work| {
            // SQL analysis uses the existing planning heap and the original
            // statement's compile checkpoints. No result-window budget is borrowed.
            let allocator: Arc<dyn novarocks_functions::AggregateStateAllocator> =
                Arc::new(novarocks_functions::UnaccountedAggregateStateAllocator);
            let authors = PathAuthors {
                recipe: &mut resolve_path_operation,
                regex: &mut |pattern, flags, work| {
                    validate_path_regex(pattern, flags, Arc::clone(&allocator), work)
                },
            };
            let analyzed = analyze_json_path(
                invocation,
                shape,
                span,
                &types,
                typing,
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                authors,
                work,
            )
            .map_err(|error| json_path_error(error, span))?;
            let environment = analyzed
                .request
                .environment_observed(work)
                .map_err(|cause| json_path_error(cause.into(), span))?;
            Ok((analyzed, environment))
        })?;
        let mut arguments = Vec::with_capacity(analyzed.request.control().argument_count());
        let mut inputs = inputs.into_iter();
        arguments.push(inputs.next().expect("SQL/JSON invocation has its context"));
        for (arg, coercion) in inputs.zip(analyzed.passing_coercions.into_vec()) {
            arguments.push(match coercion {
                Some(target) => {
                    self.cast_with_trino_mode(arg, target, TrinoCastMode::Explicit, span)?
                }
                None => arg,
            });
        }

        let result = &analyzed.request.parts().result_type;
        for default in defaults.into_iter().flatten() {
            verify_path_default(default, owner, self)?;
            let default_value = self.analyze_expr(default, scope)?;
            let value = if &default_value.value_type == result {
                default_value
            } else {
                self.cast_with_trino_mode(
                    default_value,
                    result.clone(),
                    TrinoCastMode::Explicit,
                    default.span(),
                )?
            };
            arguments.push(value);
        }

        let id = novarocks_scalar_types::FunctionId::try_new(
            analyzed.request.parts().policy.function_id_text(),
        )
        .map_err(|error| AnalyzeError::internal(error.to_string()))?;
        let call = self.type_scalar_call(
            NodeShape::TrustedCallReturning {
                function: &id,
                result,
            },
            arguments,
            span,
        )?;
        let value_type = call.value_type().clone();
        let has_environment = environment.iter().any(Option::is_some);
        let nested = match shape {
            super::json_path::ScalarPath::Items { nested, .. } => nested,
            _ => None,
        };
        let identity = path_identity(invocation, nested, &analyzed.request);
        let binding = self
            .binding_finalizer()
            .bind_path_environment(call.binding, name, span, environment)?
            .with_json_path(identity, analyzed.request, has_environment);
        let volatility = binding.semantics.volatility;
        let expression = TypedExpr {
            value_type,
            kind: ExprKind::FunctionCall {
                name: name.to_ascii_lowercase(),
                args: call.args.into(),
                volatility,
                binding,
                distinct: false,
            },
        };
        match analyzed.output_coercion {
            Some(target) => {
                self.cast_with_trino_mode(expression, target, TrinoCastMode::Explicit, span)
            }
            None => Ok(expression),
        }
    }
}

#[recursive::recursive]
fn path_identity(
    invocation: &ast::JsonPathInvocation,
    nested: Option<&super::json_path::NestedPaths>,
    path: &novarocks_function_types::json_path::JsonPathCall,
) -> crate::binding::JsonPathIdentity {
    let children = nested
        .into_iter()
        .flat_map(|nested| &nested.paths)
        .zip(&path.parts().children)
        .map(|(nested, path)| path_identity(&nested.invocation, nested.nested.as_ref(), path))
        .collect();
    crate::binding::JsonPathIdentity::new(&invocation.json_path.value, path, children)
}

fn verify_path_default(
    default: &ast::Expr,
    owner: &str,
    context: &AnalyzerContext<'_>,
) -> Result<(), AnalyzeError> {
    use ast::Visit;
    struct Check<'a, 'b> {
        owner: &'a str,
        context: &'a AnalyzerContext<'b>,
        result: Result<(), AnalyzeError>,
    }
    impl Visit for Check<'_, '_> {
        fn visit_expr(&mut self, expression: &ast::Expr) {
            if self.result.is_err() {
                return;
            }
            self.result = self.context.check_control();
            if self.result.is_err() {
                return;
            }
            if matches!(expression, ast::Expr::Subquery(_)) {
                self.result = Err(AnalyzeError::at(
                    crate::analyze_error::AnalyzeErrorKind::UnsupportedSubquery,
                    format!(
                        "Subqueries are not supported in {} default expressions",
                        self.owner
                    ),
                    expression.span(),
                ));
            } else {
                ast::walk_expr(self, expression);
            }
        }
    }
    let mut check = Check {
        owner,
        context,
        result: Ok(()),
    };
    check.visit_expr(default);
    check.result
}

fn json_path_error(
    error: super::json_path::PathAnalysisError,
    _span: novarocks_sql_parser::Span,
) -> AnalyzeError {
    use super::json_path::{PathAnalysisError, PathDiagnosticKind};
    use crate::analyze_error::AnalyzeErrorKind;
    match error {
        PathAnalysisError::Diagnostic(error) => {
            let _decoded_path_span = error.path_span;
            let kind = match error.kind {
                PathDiagnosticKind::Syntax => AnalyzeErrorKind::JsonPathSyntax,
                PathDiagnosticKind::InvalidPath => AnalyzeErrorKind::InvalidJsonPath,
                PathDiagnosticKind::DuplicateParameterName => {
                    AnalyzeErrorKind::DuplicateParameterName
                }
                PathDiagnosticKind::TypeMismatch => AnalyzeErrorKind::TypeMismatch,
                PathDiagnosticKind::InvalidFunctionArgument => {
                    AnalyzeErrorKind::InvalidFunctionArgument
                }
                PathDiagnosticKind::UnsupportedParameter => AnalyzeErrorKind::UnsupportedExpression,
                PathDiagnosticKind::InvalidLiteral => AnalyzeErrorKind::InvalidLiteral,
            };
            AnalyzeError::at(kind, error.message, error.span)
        }
        PathAnalysisError::Control(error) => AnalyzeError::control(error),
        PathAnalysisError::Host(error) => AnalyzeError::internal(error.to_string()),
        PathAnalysisError::LiteralTyping(error, span) => {
            super::expression_typing::analyze_typing_error(error, span)
        }
        PathAnalysisError::Contract(error) => AnalyzeError::internal(error.to_string()),
    }
}

fn json_encoding(format: ast::JsonFormat) -> JsonEncoding {
    match format {
        ast::JsonFormat::Json | ast::JsonFormat::Utf8 => JsonEncoding::Utf8,
        ast::JsonFormat::Utf16 => JsonEncoding::Utf16,
        ast::JsonFormat::Utf32 => JsonEncoding::Utf32,
    }
}

#[cfg(test)]
mod tests;
