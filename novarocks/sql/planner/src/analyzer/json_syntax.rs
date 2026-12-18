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
                )
            )
        {
            // The constructor has its own implicit text conversion for
            // nonnumeric scalars, including UUID and datetime.
            if matches!(source.value_type.value_type().kind(), ValueKind::Binary)
                || !matches!(
                    source.value_type.value_type().kind(),
                    ValueKind::Nominal(novarocks_scalar_types::ValueLogicalType::Uuid)
                        | ValueKind::Temporal(_)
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

    fn json_path_return_type(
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
        use super::json_path::{PathAuthors, analyze_json_path};
        use novarocks_functions::json_path::{resolve_path_operation, validate_path_regex};
        use std::sync::Arc;

        let name = match shape {
            super::json_path::ScalarPath::Exists(_) => "JSON_EXISTS",
            super::json_path::ScalarPath::Value { .. } => "JSON_VALUE",
            super::json_path::ScalarPath::Query { .. } => "JSON_QUERY",
        };
        super::json_path::validate_path_name(invocation, name)
            .map_err(|error| json_path_error(error, span))?;

        let mut inputs = Vec::with_capacity(invocation.path_parameters.len() + 1);
        inputs.push(self.analyze_expr(&invocation.input_expression, scope)?);
        for parameter in &invocation.path_parameters {
            inputs.push(self.analyze_expr(&parameter.parameter, scope)?);
        }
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
            verify_path_default(default, self)?;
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
        let binding = self
            .binding_finalizer()
            .bind_path_environment(call.binding, name, span, environment)?
            .with_json_path(
                &invocation.json_path.value,
                analyzed.request,
                has_environment,
            );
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

fn verify_path_default(
    default: &ast::Expr,
    context: &AnalyzerContext<'_>,
) -> Result<(), AnalyzeError> {
    use ast::Visit;
    struct Check<'a, 'b> {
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
                    "Subqueries are not supported in JSON_VALUE default expressions",
                    expression.span(),
                ));
            } else {
                ast::walk_expr(self, expression);
            }
        }
    }
    let mut check = Check {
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
mod tests {
    use arrow::datatypes::DataType;
    use novarocks_functions::{FunctionArgumentType, FunctionResultType};
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    use novarocks_sql_parser::{Span, build};

    use super::*;
    use crate::analysis::{ExprKind, LiteralValue};
    use crate::analyze_error::AnalyzeErrorKind;
    use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
    use crate::compiler::SqlCompileControl;

    struct NoTables;
    impl PlannerTableProvider for NoTables {
        fn resolve_table_for_analysis(
            &self,
            _: Option<&str>,
            _: &str,
            _: &str,
        ) -> Result<ResolvedAnalyzerTable, String> {
            panic!("expression fixture must not discover a table")
        }
    }
    static NO_TABLES: NoTables = NoTables;

    // These original component fixtures intentionally use unscoped metadata.
    // They prove binding/type behavior, not full compiler or admission.
    // Presence-scoped refusals and the declaration shortcut are guarded below.
    fn context<'a>(
        authors: &'static dyn crate::compiler::SqlFunctionCatalog,
        control: &'a SqlCompileControl,
    ) -> AnalyzerContext<'a> {
        AnalyzerContext {
            purpose: crate::analyzer::QueryAnalysisPurpose::Ordinary,
            effects: Default::default(),
            grouping_scope: Default::default(),
            view_stack: Default::default(),
            control,
            constant_policy: crate::constant::test_constant_policy(),
            materialized_values: None,
            statement_relation: None,
            prepared_parameters: None,
            table_sequence: None,
            catalog: &NO_TABLES,
            current_database: "default",
            function_catalog: authors,
            sql_semantics: Default::default(),
            factory: std::rc::Rc::new(std::cell::RefCell::new(
                crate::column_id::ColumnRefFactory::new(),
            )),
            ctes: Default::default(),
            pending_ctes: Default::default(),
            next_subquery_id: Default::default(),
            collected_subqueries: Default::default(),
            cte_registry: std::cell::RefCell::new(crate::analysis::cte::CTERegistry::new()),
        }
    }

    fn plain(input: ast::Expr, path: &str) -> ast::JsonQuery {
        ast::JsonQuery::plain(
            ast::JsonPathInvocation::plain(
                input,
                ast::JsonPathString::new(path.to_owned(), Span::new(41, 80)),
                Span::new(11, 80),
            ),
            Span::new(0, 81),
        )
    }

    #[test]
    fn json_path_query_retains_its_original_source_and_a_distinct_result_type() {
        use novarocks_function_types::json_path::{
            JsonPathInputFormat, JsonPathOutput, JsonPathPolicy,
        };
        let control = SqlCompileControl::unbounded();
        let ctx = context(sql_catalog![Json], &control);
        for (input_type, format) in [
            (
                FunctionValueType::new(DataType::Utf8, true),
                JsonPathInputFormat::Text,
            ),
            (
                FunctionValueType::try_with_logical_type(
                    DataType::LargeBinary,
                    true,
                    ValueLogicalType::Json,
                )
                .unwrap(),
                JsonPathInputFormat::JsonValue,
            ),
        ] {
            let (result_type, expected_output) = if format == JsonPathInputFormat::JsonValue {
                (input_type.clone(), JsonPathOutput::JsonValue)
            } else {
                (
                    FunctionValueType::new(DataType::Utf8View, true),
                    JsonPathOutput::Text { omit_quotes: false },
                )
            };
            let mut scope = ctx.new_scope();
            let id = scope.add_column(None, "document", input_type.clone());
            let node = plain(
                ast::Expr::Identifier(build::ident("document", false)),
                "lax $.a.b",
            );
            let actual = ctx.analyze_json_query_syntax(&node, &scope).unwrap();
            let ExprKind::FunctionCall { binding, args, .. } = &actual.kind else {
                panic!("SQL/JSON query has its selected binding");
            };
            assert_eq!(
                binding.function_id.as_str(),
                "builtin.scalar/__json_path_query/v1"
            );
            assert_eq!(args.len(), 1);
            assert_eq!(args[0].value_type, input_type);
            assert!(
                matches!(args[0].kind, ExprKind::ColumnRef { column_id, .. } if column_id == id)
            );
            assert_eq!(
                binding.selected.argument_types[0],
                FunctionArgumentType::Value(input_type)
            );
            assert_eq!(
                binding.selected.result_type,
                FunctionResultType::Scalar(actual.value_type.clone())
            );
            assert_eq!(actual.value_type, result_type);
            let path = binding.json_path().unwrap();
            assert_eq!(path.parts().inputs[0].format, format);
            assert_eq!(path.parts().nodes.len(), 3);
            let JsonPathPolicy::Query { output, .. } = path.parts().policy else {
                panic!("bound JSON_QUERY lost its output policy");
            };
            assert_eq!(output, expected_output);
        }
    }

    #[test]
    fn json_path_retains_child_error_and_path_syntax_locations() {
        let control = SqlCompileControl::unbounded();
        let ctx = context(sql_catalog![Identity], &control);
        let scope = ctx.new_scope();
        let node = plain(
            ast::Expr::Identifier(build::ident_at("missing", false, Span::new(11, 18))),
            "lax $[",
        );
        let error = ctx.analyze_json_query_syntax(&node, &scope).unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::UnknownColumn);
        assert_eq!(error.span(), Some(Span::new(11, 18)));
        let node = plain(build::string("{}"), "lax $[");
        let error = ctx.analyze_json_query_syntax(&node, &scope).unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::JsonPathSyntax);
        let span = error.span().unwrap();
        assert!(span.start() >= node.path_invocation.json_path.span.start());
        assert!(span.end() <= node.path_invocation.json_path.span.end());
    }

    fn projection_query(expression: ast::Expr, from: Vec<ast::Relation>) -> ast::Query {
        build::query(ast::SetExpr::Select(ast::AstBox::new(
            build::select(
                vec![novarocks_sql_parser::build::item(expression, None)],
                from.into_iter()
                    .reduce(|left, right| build::join(left, ast::JoinType::Implicit, right, None)),
                None,
                None,
            )
            .unwrap(),
        )))
    }

    fn missing_table(name: &str) -> ast::Relation {
        build::table(
            build::object_name(vec![build::ident(name, false)]).unwrap(),
            None,
            None,
        )
    }

    #[test]
    fn whole_query_rejects_json_table_in_unused_cte_before_outer_or_inner_lookup() {
        let factor_span = Span::new(200, 290);
        let table = ast::JsonTable::new(
            ast::JsonPathInvocation::plain(
                ast::Expr::Identifier(build::ident("unknown_json_input", false)),
                ast::JsonPathString::new("$[".into(), Span::new(220, 225)),
                Span::new(210, 225),
            ),
            vec![ast::JsonTableColumn::Ordinality(
                ast::JsonTableOrdinalityColumn {
                    name: build::ident("ordinal", false),
                    span: Span::new(230, 240),
                },
            )],
            None,
            None,
            Span::new(205, 285),
        )
        .unwrap();
        let cte_query = projection_query(
            build::integer(1),
            vec![
                missing_table("missing_inner_table"),
                ast::Relation::JsonTable(ast::AstBox::new({
                    let mut table = table;
                    table.span = factor_span;
                    table
                })),
            ],
        );
        let mut query = projection_query(
            build::integer(1),
            vec![missing_table("missing_outer_table")],
        );
        query.with = Some(ast::With {
            recursive: false,
            ctes: vec![ast::Cte {
                name: build::ident("unused_json", false),
                columns: None,
                query: ast::AstBox::new(cte_query),
                span: Span::new(150, 295),
            }]
            .into(),
            span: Span::new(130, 295),
        });
        let error = crate::analyzer::analyze(sql_catalog![Identity], &query, &NO_TABLES, "default")
            .unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
        assert_eq!(error.span(), Some(factor_span));
        assert!(error.message().contains("JSON_TABLE"));
    }

    fn ordinary_constructor(name: &str, arguments: Vec<ast::Expr>, span: Span) -> ast::Expr {
        let mut expression = build::function(
            build::object_name(vec![build::ident(name, false)]).unwrap(),
            arguments,
        );
        let ast::Expr::FunctionCall(call) = &mut expression else {
            panic!("function fixture")
        };
        call.span = span;
        expression
    }

    #[test]
    fn constructor_clauses_bind_each_original_source_and_exact_output() {
        let control = SqlCompileControl::unbounded();
        let ctx = context(sql_catalog![Json], &control);
        let scope = ctx.new_scope();
        let span = novarocks_sql_parser::SYNTHETIC;
        let object = ast::JsonObject {
            members: vec![ast::JsonObjectMember {
                key: build::string("k"),
                value: build::string("[1]"),
                format: Some(ast::JsonFormat::Json),
                span,
            }],
            null_on_null: false,
            unique_keys: true,
            returned_type: Some(build::simple_type("JSON")),
            output_format: None,
            span,
        };
        let value = ctx.analyze_json_object_syntax(&object, &scope).unwrap();
        assert!(is_json(&value.value_type));
        let ExprKind::FunctionCall { binding, args, .. } = &value.kind else {
            panic!("Expected bound SQL/JSON object call");
        };
        assert_eq!(
            binding.function_id,
            JsonFunction::Object {
                null_on_null: false,
                unique: true
            }
            .function_id()
        );
        let ExprKind::FunctionCall {
            binding,
            args: input_args,
            ..
        } = &args[1].kind
        else {
            panic!("Expected selected FORMAT JSON input call");
        };
        assert_eq!(
            binding.function_id,
            JsonFunction::ReadText {
                null_on_error: false
            }
            .function_id()
        );
        assert!(
            matches!(&input_args[0].kind, ExprKind::Literal(LiteralValue::String(value)) if value == "[1]")
        );

        let array = ast::JsonArray {
            elements: vec![ast::JsonArrayElement {
                value: build::null(),
                format: None,
                span,
            }],
            null_on_null: false,
            returned_type: None,
            output_format: None,
            span,
        };
        let result = ctx.analyze_json_array_syntax(&array, &scope).unwrap();
        assert_eq!(result.value_type.data_type(), &DataType::Utf8View);
        let ExprKind::FunctionCall { binding, args, .. } = &result.kind else {
            panic!("Expected text output wrapper");
        };
        assert_eq!(binding.function_id, JsonFunction::Format.function_id());
        assert!(is_json(&args[0].value_type));
    }

    #[test]
    fn constructor_dispatch_keeps_the_original_request_cancellation() {
        struct Cancelled;
        impl crate::compiler::SqlCancellationObservation for Cancelled {
            fn is_cancelled(&self) -> bool {
                true
            }
        }
        let control = SqlCompileControl::new(None, std::sync::Arc::new(Cancelled));
        let ctx = context(sql_catalog![Identity], &control);
        let scope = ctx.new_scope();
        let array = ast::Expr::JsonArray(ast::AstBox::new(ast::JsonArray {
            elements: Vec::new(),
            null_on_null: false,
            returned_type: None,
            output_format: None,
            span: novarocks_sql_parser::SYNTHETIC,
        }));
        let actual = ctx.analyze_expr(&array, &scope).unwrap_err();
        assert_eq!(
            actual.control_error(),
            Some(novarocks_scalar_types::CompileControlError::Cancelled)
        );
    }

    fn opaque_dynamic_json_call(quoted: bool) -> ast::Expr {
        let input = ast::Expr::Literal(ast::Literal {
            kind: ast::LiteralKind::Generic(ast::GenericLiteral {
                type_name: "JSON".to_string(),
                value: "{\"a\":1}".to_string(),
            }),
            span: novarocks_sql_parser::SYNTHETIC,
        });
        let path = ordinary_constructor(
            "concat",
            vec![build::string("$."), build::string("a")],
            novarocks_sql_parser::SYNTHETIC,
        );
        let mut call = ordinary_constructor(
            "json_query",
            vec![input, path],
            novarocks_sql_parser::SYNTHETIC,
        );
        let ast::Expr::FunctionCall(function) = &mut call else {
            panic!("ordinary call");
        };
        function.name.parts[0].quoted = quoted;
        call
    }

    #[derive(Clone, Debug)]
    struct ObservedPresenceCatalog {
        original: std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog>,
        scalar_resolutions: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }
    impl crate::compiler::SqlFunctionCatalog for ObservedPresenceCatalog {
        fn snapshot(&self) -> std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog> {
            std::sync::Arc::new(self.clone())
        }
        fn resolve_scalar_signature(
            &self,
            name: &str,
            args: &[DataType],
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_functions::ResolvedFunctionSignature,
            novarocks_functions::FunctionResolutionError,
        > {
            self.scalar_resolutions
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.original.resolve_scalar_signature(name, args, control)
        }
        fn resolve_scalar_binding(
            &self,
            name: &str,
            args: &[novarocks_functions::FunctionArgument],
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_functions::ResolvedFunctionBinding,
            novarocks_functions::FunctionBindingError,
        > {
            self.scalar_resolutions
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.original.resolve_scalar_binding(name, args, control)
        }
        fn finish_scalar_binding(
            &self,
            function: &novarocks_functions::FunctionId,
            overload: &novarocks_functions::FunctionOverloadId,
            request: novarocks_functions::FunctionBindingRequest<'_>,
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_functions::ResolvedFunctionBinding,
            novarocks_functions::FunctionBindingError,
        > {
            self.scalar_resolutions
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.original
                .finish_scalar_binding(function, overload, request, control)
        }
        fn pure_overload_declaration_observed<'a>(
            &'a self,
            function: &novarocks_functions::FunctionId,
            kind: novarocks_functions::FunctionKind,
            overload: &novarocks_functions::FunctionOverloadId,
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_functions::PureOverloadDeclaration<'a>,
            novarocks_functions::FunctionSpecializationFailure,
        > {
            self.original
                .pure_overload_declaration_observed(function, kind, overload, control)
        }
        fn contains_aggregate(&self, name: &str) -> bool {
            self.original.contains_aggregate(name)
        }
        fn resolve_aggregate_signature(
            &self,
            name: &str,
            args: &[DataType],
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_functions::ResolvedAggregateSignature,
            novarocks_functions::FunctionResolutionError,
        > {
            self.original
                .resolve_aggregate_signature(name, args, control)
        }
        fn resolve_aggregate_trusted(
            &self,
            name: &str,
            args: &[DataType],
            control: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_functions::ResolvedAggregateSignature,
            novarocks_functions::FunctionResolutionError,
        > {
            self.original.resolve_aggregate_trusted(name, args, control)
        }
        fn volatility(&self, name: &str) -> novarocks_functions::FunctionVolatility {
            self.original.volatility(name)
        }
    }

    #[test]
    fn typeof_cast_preserves_ordinary_and_quoted_child_resolution() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let control = SqlCompileControl::unbounded();
        let resolutions = Arc::new(AtomicUsize::new(0));
        let functions = ObservedPresenceCatalog {
            original: sql_catalog![Text, Value, Json].snapshot_for_scalar_presence(),
            scalar_resolutions: resolutions.clone(),
        };
        let mut ctx = context(sql_catalog![Text, Value, Json], &control);
        ctx.function_catalog = &functions;
        let scope = ctx.new_scope();
        for quoted in [false, true] {
            let child = opaque_dynamic_json_call(quoted);
            let query =
                &novarocks_sql_parser::parser::parse_query("SELECT typeof(CAST(NULL AS INTEGER))")
                    .unwrap();
            let ast::SetExpr::Select(select) = query.body.as_ref() else {
                panic!("select");
            };
            let ast::SelectItem::SingleColumn(projection_column) = select.projection[0].clone()
            else {
                panic!("typeof");
            };
            assert!(projection_column.alias.is_none(), "anonymous projection");
            let mut expression = projection_column.into_inner().expression;
            let ast::Expr::FunctionCall(call) = &mut expression else {
                panic!("typeof call");
            };
            let ast::Expr::Cast(cast) = &mut call.arguments[0].value else {
                panic!("declared cast");
            };
            cast.expression = child.clone();
            resolutions.store(0, Ordering::SeqCst);
            let actual = ctx.analyze_expr(&expression, &scope).unwrap_err();
            assert!(
                resolutions.load(Ordering::SeqCst) > 0,
                "typeof must resolve its child"
            );
            let direct = ctx.analyze_expr(&child, &scope).unwrap_err();
            assert_eq!(actual.kind(), direct.kind());
            assert_eq!(actual.message(), direct.message());
            if !quoted {
                assert_eq!(
                    direct.kind(),
                    AnalyzeErrorKind::UnavailableImplementation,
                    "{direct}"
                );
            }
        }
    }

    #[test]
    fn full_compiler_typeof_json_keeps_original_scalar_presence_refusal() {
        let functions = test_metadata![Text, Json, Value];
        let installation = std::sync::Arc::new(
            novarocks_functions::testkit::install_pure_definitions(functions),
        );

        use crate::compiler::{
            SessionOptimizerSettings, SqlAnalyzeRequest, SqlCompileError, SqlCompileIntent,
            SqlCompiler, SqlPlannerTableSnapshot, SqlPlanningEnvironment, SqlSessionContext,
            SqlStatementInput,
        };
        let span = novarocks_sql_parser::SYNTHETIC;
        let mut ordinary_literal_query = opaque_dynamic_json_call(false);
        let ast::Expr::FunctionCall(call) = &mut ordinary_literal_query else {
            panic!("ordinary call");
        };
        call.arguments[1].value = build::string("$.a");
        for child in [opaque_dynamic_json_call(false), ordinary_literal_query] {
            let query = projection_query(ordinary_constructor("typeof", vec![child], span), vec![]);
            let catalog = SqlPlannerTableSnapshot::new(&NO_TABLES);
            let result = SqlCompiler::analyze(SqlAnalyzeRequest::new(
                SqlStatementInput::parsed_query(Box::new(query)),
                SqlCompileIntent::AnalyzeOnly,
                SqlSessionContext {
                    current_catalog: None,
                    current_database: "default".to_string(),
                    optimizer_settings: SessionOptimizerSettings::default(),
                    sql_semantics: Default::default(),
                },
                SqlPlanningEnvironment::Distributed,
                &catalog,
                functions,
                installation.clone(),
                None,
                crate::constant::test_constant_policy(),
                SqlCompileControl::unbounded(),
            ));
            let error = match result {
                Err(SqlCompileError::Analyze(error)) => error,
                _ => panic!("full scalar presence must refuse the unavailable JSON query owner"),
            };
            assert_eq!(error.kind(), AnalyzeErrorKind::UnavailableImplementation);
            assert_eq!(
                error.code().as_str(),
                "sql.analyze.unavailable_implementation"
            );
            assert!(error.message().contains("json_query"), "{error}");
        }
    }
}
