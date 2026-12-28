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

//! Inspect the resolved nodes and source spans for JSON syntax.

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
        assert!(matches!(args[0].kind, ExprKind::ColumnRef { column_id, .. } if column_id == id));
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
fn whole_query_rejects_nested_json_table_in_unused_cte_before_outer_or_inner_lookup() {
    let factor_span = Span::new(200, 290);
    let nested_span = Span::new(225, 260);
    let table = ast::JsonTable::new(
        ast::JsonPathInvocation::plain(
            ast::Expr::Identifier(build::ident("unknown_json_input", false)),
            ast::JsonPathString::new("$[".into(), Span::new(220, 225)),
            Span::new(210, 225),
        ),
        vec![ast::JsonTableColumn::Nested(ast::JsonTableNestedColumns {
            json_path: ast::JsonPathString::new("lax $".into(), Span::new(230, 237)),
            path_name: None,
            columns: vec![ast::JsonTableColumn::Ordinality(
                ast::JsonTableOrdinalityColumn {
                    name: build::ident("ordinal", false),
                    span: Span::new(245, 255),
                },
            )]
            .into(),
            span: nested_span,
        })],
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
    assert_eq!(error.span(), Some(nested_span));
    assert_eq!(
        error.message(),
        "NESTED PATH in JSON_TABLE is not supported"
    );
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
        let ast::SelectItem::SingleColumn(projection_column) = select.projection[0].clone() else {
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
    let installation = std::sync::Arc::new(novarocks_functions::testkit::install_pure_definitions(
        functions,
    ));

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
