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

//! Exact collection conversion boundaries before syntax normalization.
use super::super::AnalyzerContext;
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
use crate::compiler::SqlCompileControl;
use arrow::datatypes::DataType;
use novarocks_sql_parser::ast;

struct NoTables;
impl PlannerTableProvider for NoTables {
    fn resolve_table_for_analysis(
        &self,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        panic!("collection conversion must not discover a table")
    }
}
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
        relation_arguments: None,
        catalog: &NoTables,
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
        enclosing: None,
    }
}

fn query(sql: &str) -> ast::Query {
    let query = &novarocks_sql_parser::parser::parse_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    query.clone()
}
fn projection(query: &ast::Query) -> &ast::Expr {
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("SELECT fixture");
    };
    let [ast::SelectItem::SingleColumn(projection_column)] = select.projection.as_slice() else {
        panic!("one expression fixture");
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    &projection_column.expression
}

#[test]
fn reduce_binds_both_lambdas_and_reports_the_original_body_location() {
    use crate::analyze_error::AnalyzeErrorKind;
    let control = SqlCompileControl::unbounded();
    let ctx = context(
        sql_catalog![Collection, Numeric, Value, Conversion],
        &control,
    );
    let sql = "SELECT reduce(ARRAY[123456789012345],0,(s,x)->s+x,s->s)";
    let result = ctx
        .analyze_expr(projection(&query(sql)), &ctx.new_scope())
        .unwrap();
    assert_eq!(result.value_type.data_type(), &DataType::Int64);
    let crate::analysis::ExprKind::FunctionCall { args, .. } = result.kind else {
        panic!("expected reduce")
    };
    assert_eq!(args[1].value_type.data_type(), &DataType::Int64);
    for callback in &args[2..] {
        let crate::analysis::ExprKind::LambdaFunction { params, .. } = &callback.kind else {
            panic!("expected lambda")
        };
        assert_eq!(params[0].value_type.data_type(), &DataType::Int64);
    }
    for sql in [
        "SELECT reduce(ARRAY[1],0,(s,x)->missing,s->s)",
        "SELECT reduce(ARRAY[1],0,(s,x)->s,s->missing)",
    ] {
        let err = ctx
            .analyze_expr(projection(&query(sql)), &ctx.new_scope())
            .unwrap_err();
        assert_eq!(err.kind(), AnalyzeErrorKind::UnknownColumn);
        let span = err.span().unwrap();
        assert_eq!(&sql[span.start()..span.end()], "missing");
    }
    for sql in [
        "SELECT reduce(ARRAY[1],0,(s,x)->s)",
        "SELECT reduce(ARRAY[1],0,(s,x)->s,(s,x)->s)",
        "SELECT reduce(ARRAY[1],0,(s,x)->CAST(s+x AS TINYINT),s->s)",
    ] {
        let err = ctx
            .analyze_expr(projection(&query(sql)), &ctx.new_scope())
            .unwrap_err();
        assert_eq!(
            err.kind(),
            AnalyzeErrorKind::UnknownFunction,
            "{sql}: {err}"
        );
    }
}

fn json_list_target() -> novarocks_scalar_types::FunctionValueType {
    use arrow::datatypes::{DataType, Field};
    use novarocks_scalar_types::{
        FunctionValueType, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    let item = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let value = ValueTypeRef::try_new(
        ValueKind::List(item.value_type().clone()),
        true,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let layout = ValueLayout::try_from_normalized_arrow(
        DataType::List(std::sync::Arc::new(Field::new(
            "item",
            item.data_type().clone(),
            item.nullable(),
        ))),
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}
fn same_typed(
    actual: &crate::analysis::TypedExpr,
    expected: &crate::analysis::TypedExpr,
    control: &SqlCompileControl,
) {
    assert_eq!(actual.value_type, expected.value_type);
    assert!(
        crate::analysis::expr_identity::typed_expr_semantically_eq(actual, expected, control)
            .unwrap(),
        "original typed source, binding, values and order must remain unchanged"
    );
}

#[test]
fn null_child_arrays_cast_to_the_complete_json_list_declaration() {
    use crate::analysis::{ExprKind, LiteralValue};
    use arrow::datatypes::DataType;
    use novarocks_scalar_types::ValueLogicalType;
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    let expected = json_list_target().with_nullable(false).unwrap();
    for (sql, len) in [
        ("SELECT CAST([] AS ARRAY<JSON>)", 0),
        ("SELECT CAST([NULL,NULL] AS ARRAY<JSON>)", 2),
    ] {
        let query = query(sql);
        let ast::Expr::Cast(cast) = projection(&query) else {
            panic!("ordinary CAST");
        };
        let original = ctx.analyze_expr(&cast.expression, &scope).unwrap();
        let source_item = original.value_type.child_at(0).unwrap();
        assert_eq!(source_item.data_type(), &DataType::Null);
        assert_eq!(source_item.logical_type(), ValueLogicalType::Physical);
        let ExprKind::FunctionCall { name, args, .. } = &original.kind else {
            panic!("original array constructor");
        };
        assert_eq!(name, "__array_literal");
        assert_eq!(args.len(), len);
        assert!(
            args.iter()
                .all(|value| matches!(value.kind, ExprKind::Literal(LiteralValue::Null)))
        );
        let actual = ctx.analyze_expr(projection(&query), &scope).unwrap();
        assert_eq!(actual.value_type, expected);
        assert_eq!(
            actual.value_type.try_to_field("result").unwrap(),
            expected.try_to_field("result").unwrap()
        );
        let item = actual.value_type.child_at(0).unwrap();
        assert_eq!(item.logical_type(), ValueLogicalType::Json);
        assert_eq!(item.data_type(), &DataType::LargeBinary);
        assert!(item.nullable());
        assert!(!actual.value_type.nullable());
        let ExprKind::Cast { expr, target, .. } = &actual.kind else {
            panic!("original intrinsic CAST");
        };
        assert_eq!(target, expected.data_type());
        same_typed(expr, &original, &control);
    }
}

#[test]
fn full_json_list_conversion_does_not_admit_nonempty_utf8_lists() {
    use crate::analyze_error::AnalyzeErrorKind;
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    let source = ctx
        .analyze_expr(projection(&query("SELECT ['not json']")), &scope)
        .unwrap();
    let error = super::super::value_conversion::cast_to_value_type(
        source,
        json_list_target(),
        novarocks_sql_parser::Span::new(7, 27),
        &ctx.binding_finalizer(),
        ctx.constant_policy,
    )
    .unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::TypeMismatch);
    assert_eq!(error.message(), "no matching declared overload");
}

#[test]
fn root_null_keeps_the_explicit_array_boundary_and_original_null_source() {
    use crate::analysis::{ExprKind, LiteralValue};
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Value], &control);
    let scope = ctx.new_scope();
    let actual = ctx
        .analyze_expr(
            projection(&query("SELECT CAST(NULL AS ARRAY<JSON>)")),
            &scope,
        )
        .unwrap();
    assert_eq!(actual.value_type, json_list_target());
    let ExprKind::Cast {
        expr,
        cast_mode,
        target,
        ..
    } = actual.kind
    else {
        panic!("explicit array conversion retains its source before optional folding")
    };
    assert_eq!(
        cast_mode,
        Some(novarocks_scalar_types::TrinoCastMode::Explicit)
    );
    assert_eq!(target, json_list_target().data_type().clone());
    assert!(matches!(expr.kind, ExprKind::Literal(LiteralValue::Null)));
    assert_eq!(expr.value_type.data_type(), &DataType::Null);
}

#[test]
fn map_constructor_keeps_its_exact_overload_and_ordered_array_sources() {
    use crate::analysis::ExprKind;
    use novarocks_functions::{FunctionArgumentType, FunctionResultType};

    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    for (sql, overload, sources, child_types) in [
        (
            "SELECT map()",
            "builtin.scalar/map/()->map<unknown,unknown>",
            &[][..],
            [DataType::Null, DataType::Null],
        ),
        (
            "SELECT map(ARRAY[1, 2], ARRAY['one', 'two'])",
            "builtin.scalar/map/(list<any<K>>,list<any<V>>)->map<any<K>,any<V>>",
            &["SELECT ARRAY[1, 2]", "SELECT ARRAY['one', 'two']"][..],
            [DataType::Int32, DataType::Utf8View],
        ),
    ] {
        let actual = ctx.analyze_expr(projection(&query(sql)), &scope).unwrap();
        let ExprKind::FunctionCall {
            name,
            args,
            binding,
            ..
        } = &actual.kind
        else {
            panic!("selected MAP constructor");
        };
        assert_eq!(name, "map");
        assert_eq!(binding.function_id.as_str(), "builtin.scalar/map/v1");
        assert_eq!(binding.selected.overload.as_str(), overload);
        assert_eq!(args.len(), sources.len());
        assert_eq!(binding.selected.argument_types.len(), sources.len());
        for ((argument, selected), source) in args
            .iter()
            .zip(binding.selected.argument_types.iter())
            .zip(sources)
        {
            let original = ctx
                .analyze_expr(projection(&query(source)), &scope)
                .unwrap();
            same_typed(argument, &original, &control);
            assert_eq!(
                selected,
                &FunctionArgumentType::Value(argument.value_type.clone())
            );
        }
        assert_eq!(
            binding.selected.result_type,
            FunctionResultType::Scalar(actual.value_type.clone())
        );
        assert!(matches!(actual.value_type.data_type(), DataType::Map(..)));
        for (index, data_type) in child_types.iter().enumerate() {
            assert_eq!(
                actual.value_type.child_at(index).unwrap().data_type(),
                data_type
            );
        }
    }
}

#[test]
fn null_list_conversion_preserves_each_original_control_refusal() {
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::Mutex;
    struct Control {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        stop: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut trace = self.trace.lock().unwrap();
            if let Some((at, _)) = &self.stop {
                assert!(trace.len() < *at, "no callback after the original refusal");
            }
            trace.push((phase, units));
            match &self.stop {
                Some((at, error)) if trace.len() == *at => Err(error.clone()),
                _ => Ok(()),
            }
        }
    }
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    let source = ctx
        .analyze_expr(projection(&query("SELECT [NULL,NULL]")), &scope)
        .unwrap();
    let run = |control: &Control| {
        super::super::value_conversion::cast_to_value_type(
            source.clone(),
            json_list_target(),
            novarocks_sql_parser::Span::new(7, 18),
            &super::super::BindingFinalizer::ordinary(
                ctx.function_catalog,
                ctx.sql_semantics.sql_mode().decimal_overflow_policy(),
                control,
            ),
            ctx.constant_policy,
        )
    };
    let successful = Control {
        trace: Default::default(),
        stop: None,
    };
    run(&successful).unwrap();
    let trace = successful.trace.into_inner().unwrap();
    assert!(!trace.is_empty());
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 1..=trace.len() {
            let control = Control {
                trace: Default::default(),
                stop: Some((at, error.clone())),
            };
            let actual = run(&control).unwrap_err();
            assert_eq!(actual.control_error(), Some(error.clone()));
            assert_eq!(*control.trace.lock().unwrap(), trace[..at]);
        }
    }
}

#[test]
fn null_json_list_conversion_plan_retains_the_explicit_carrier_step() {
    use crate::compiler::selected_scalar_call::{PlannedConversion, plan_conversion};
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let source = ctx
        .analyze_expr(projection(&query("SELECT []")), &ctx.new_scope())
        .unwrap();
    let target = json_list_target();
    let conversion = plan_conversion(
        Some(ctx.function_catalog),
        &source.value_type,
        &target,
        None,
        &control,
    )
    .unwrap();
    let PlannedConversion::Carrier(step) = conversion else {
        panic!("the declared NULL lifting must remain an original carrier CAST")
    };
    assert_eq!(step.target(), &target);
    assert_eq!(
        step.cast_mode(),
        novarocks_scalar_types::TrinoCastMode::Implicit
    );
    let text = ctx
        .analyze_expr(projection(&query("SELECT ['not json']")), &ctx.new_scope())
        .unwrap();
    assert!(
        plan_conversion(
            Some(ctx.function_catalog),
            &text.value_type,
            &target,
            None,
            &control
        )
        .is_err()
    );
}

#[test]
fn explicit_array_cast_modes_preserve_independent_source_and_full_declared_target() {
    use crate::analysis::ExprKind;
    use novarocks_scalar_types::TrinoCastMode;
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    for (sql, mode, nullable) in [
        (
            "SELECT CAST([] AS ARRAY<JSON>)",
            TrinoCastMode::Explicit,
            false,
        ),
        (
            "SELECT TRY_CAST([NULL,NULL] AS ARRAY<JSON>)",
            TrinoCastMode::Try,
            false,
        ),
        (
            "SELECT TRY_CAST(['invalid'] AS ARRAY<INT>)",
            TrinoCastMode::Try,
            true,
        ),
        (
            "SELECT CAST([1,2] AS ARRAY<INT>)",
            TrinoCastMode::Explicit,
            false,
        ),
    ] {
        let query = query(sql);
        let ast::Expr::Cast(cast) = projection(&query) else {
            panic!("explicit CAST")
        };
        let original = ctx.analyze_expr(&cast.expression, &scope).unwrap();
        let declared =
            super::super::helpers::sql_type_to_value_type(&cast.data_type, nullable, &control)
                .unwrap();
        let actual = ctx.analyze_expr(projection(&query), &scope).unwrap();
        assert_eq!(actual.value_type, declared);
        assert_eq!(
            actual.value_type.try_to_field("result").unwrap(),
            declared.try_to_field("result").unwrap()
        );
        let ExprKind::Cast {
            expr,
            target,
            cast_mode,
            ..
        } = &actual.kind
        else {
            panic!("explicit boundary survives analysis")
        };
        assert_eq!(*cast_mode, Some(mode));
        assert_eq!(target, declared.data_type());
        same_typed(expr, &original, &control);
        if sql.contains("[1,2]") {
            assert_eq!(
                expr.value_type.child_at(0).unwrap().data_type(),
                &DataType::Int32,
                "the independent integer ARRAY keeps its original common type, even when the target happens to be the same type"
            );
        }
    }
}

#[test]
fn array_cast_modes_have_distinct_semantic_and_scalar_identity_and_survive_rebuild() {
    use crate::analysis::{ExprKind, TypedExpr};
    use crate::optimizer::scalar::ScalarArena;
    use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
    use novarocks_scalar_types::{DecimalOverflowPolicy, TrinoCastMode};
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    let source = ctx
        .analyze_expr(projection(&query("SELECT ['bad']")), &scope)
        .unwrap();
    let target = novarocks_scalar_types::FunctionValueType::new(
        DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
            "item",
            DataType::Int64,
            true,
        ))),
        true,
    );
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Collection, Conversion]);
    let mut ids = Vec::new();
    let mut typed = Vec::new();
    for mode in [
        None,
        Some(TrinoCastMode::Explicit),
        Some(TrinoCastMode::Try),
    ] {
        let actual = TypedExpr {
            kind: ExprKind::Cast {
                expr: novarocks_sql_parser::ast::AstBox::new(source.clone()),
                target: target.data_type().clone(),
                decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                cast_mode: mode,
            },
            value_type: target.clone(),
        };
        let id = intern_typed(&mut arena, &actual, &control).unwrap();
        let rebuilt = materialize(&arena, id, crate::optimizer::test_optimizer_control()).unwrap();
        same_typed(&actual, &rebuilt, &control);
        assert_eq!(id, intern_typed(&mut arena, &rebuilt, &control).unwrap());
        let display =
            crate::analysis::expr_display::typed_expr_display_name(&actual, &control).unwrap();
        if mode == Some(TrinoCastMode::Try) {
            assert!(display.starts_with("try_cast("));
        } else if mode.is_some() {
            assert!(display.starts_with("cast("));
        }
        ids.push(id);
        typed.push(actual);
    }
    let nested_try = TypedExpr {
        kind: ExprKind::Cast {
            expr: novarocks_sql_parser::ast::AstBox::new(typed[1].clone()),
            target: target.data_type().clone(),
            decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
            cast_mode: Some(TrinoCastMode::Try),
        },
        value_type: target.clone(),
    };
    let nested_id = intern_typed(&mut arena, &nested_try, &control).unwrap();
    assert!(
        arena.effects(ids[1]).may_raise_data(),
        "strict conversion retains its own Data failure possibility"
    );
    assert!(!arena.effects(ids[2]).may_raise_data());
    assert!(
        arena.effects(nested_id).may_raise_data(),
        "outer TRY cannot suppress a source expression's failure"
    );
    for left in 0..ids.len() {
        for right in left + 1..ids.len() {
            assert_ne!(ids[left], ids[right]);
            assert!(
                !crate::analysis::expr_identity::typed_expr_semantically_eq(
                    &typed[left],
                    &typed[right],
                    &control
                )
                .unwrap()
            );
        }
    }
}

#[test]
fn ordinary_array_common_targets_preserve_original_operands_and_use_trino_rules() {
    use crate::analysis::ExprKind;
    use novarocks_scalar_types::TrinoCastMode;
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    for (sql, expected) in [
        (
            "SELECT [CAST(1 AS INT),CAST(2 AS SMALLINT)]",
            DataType::Int32,
        ),
        ("SELECT [CAST(1 AS REAL),CAST(2 AS INT)]", DataType::Float32),
        ("SELECT [9007199254740993,1e0]", DataType::Float64),
        (
            "SELECT [CAST(0 AS DECIMAL(38,0)),CAST(0 AS DECIMAL(38,38))]",
            DataType::Decimal128(38, 38),
        ),
        ("SELECT []", DataType::Null),
        ("SELECT [NULL,NULL]", DataType::Null),
    ] {
        let parsed = query(sql);
        let ast::Expr::Array(source_array) = projection(&parsed) else {
            panic!("original array")
        };
        let originals = source_array
            .values
            .iter()
            .map(|item| ctx.analyze_expr(item, &scope).unwrap())
            .collect::<Vec<_>>();
        let actual = ctx
            .analyze_expr(projection(&parsed), &scope)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert!(!actual.value_type.nullable());
        let item = actual.value_type.child_at(0).unwrap();
        assert_eq!(item.data_type(), &expected, "{sql}");
        assert!(item.nullable());
        let ExprKind::FunctionCall { binding, args, .. } = &actual.kind else {
            panic!("original constructor")
        };
        assert_eq!(
            binding.function_id.as_str(),
            "builtin.scalar/__array_literal/v1"
        );
        assert_eq!(args.len(), originals.len());
        assert_eq!(binding.selected.argument_types.len(), originals.len());
        for (argument, original) in args.iter().zip(&originals) {
            // An existing explicit CAST is part of the original source.
            if original.value_type.data_type() == item.data_type()
                || original.value_type.data_type() == &DataType::Null
            {
                same_typed(argument, original, &control);
                continue;
            }
            let ExprKind::Cast {
                cast_mode: Some(TrinoCastMode::Implicit),
                expr,
                target,
                ..
            } = &argument.kind
            else {
                panic!("the original array item requires a common-type conversion: {sql}");
            };
            same_typed(expr, original, &control);
            assert_eq!(target, item.data_type());
            assert_eq!(
                argument.value_type.nullable(),
                original.value_type.nullable()
            );
        }
    }
}

#[test]
fn ordinary_array_common_does_not_coerce_numeric_or_json_values_to_text() {
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection, Conversion], &control);
    let scope = ctx.new_scope();
    for sql in [
        "SELECT [1,'2']",
        "SELECT [JSON '1','2']",
        "SELECT [[1],['2']]",
    ] {
        let parsed = query(sql);
        let error = ctx.analyze_expr(projection(&parsed), &scope).unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::TypeMismatch,
            "{sql}: {error}"
        );
    }
    for sql in ["SELECT [[NULL],NULL]", "SELECT [JSON '1',NULL]"] {
        let parsed = query(sql);
        let actual = ctx
            .analyze_expr(projection(&parsed), &scope)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert!(!actual.value_type.nullable());
    }
}

#[test]
fn multi_column_in_matches_anonymous_and_named_fields_by_position() {
    use novarocks_sql_parser::build;

    let control = SqlCompileControl::unbounded();
    let positional = query("SELECT 1 WHERE (1, 2) IN (SELECT 1, 2)");
    context(sql_catalog![Collection, Value], &control)
        .analyze_query(&positional)
        .expect("anonymous fields retain positional IN analysis");

    let mut named = positional;
    let ast::SetExpr::Select(select) = named.body.as_mut() else {
        panic!("SELECT fixture");
    };
    let Some(ast::Expr::Predicated(predicate)) = select.selection.as_mut() else {
        panic!("WHERE IN fixture");
    };
    let ast::Expr::Row(row) = &mut predicate.value else {
        panic!("positional row fixture");
    };
    row.fields[0].name = Some(build::ident("First", true));
    context(sql_catalog![Collection, Value], &control)
        .analyze_query(&named)
        .expect("field names do not change the degree of an IN operand");
}

#[test]
fn unsupported_access_profiles_refuse_before_base_or_table_resolution() {
    use crate::analyze_error::AnalyzeErrorKind;
    use novarocks_sql_parser::{Span, build};
    let span = Span::new(7, 31);
    for expression in [
        ast::Expr::Dereference(ast::AstBox::new(ast::DereferenceExpr {
            base: build::identifier(build::ident("unknown_base", false)),
            field: None,
            span,
        })),
        ast::Expr::ArrayWildcardSubscript(ast::AstBox::new(ast::ArrayWildcardSubscriptExpr {
            base: build::identifier(build::ident("unknown_base", false)),
            span,
        })),
    ] {
        let mut parsed = query("SELECT 1 FROM unknown_table");
        let ast::SetExpr::Select(select) = parsed.body.as_mut() else {
            panic!("SELECT fixture");
        };
        select.projection[0] = novarocks_sql_parser::build::item(expression, None);
        // NoTables panics on lookup, so this also protects public prepass order.
        let error = crate::analyzer::analyze(sql_catalog![Identity], &parsed, &NoTables, "default")
            .unwrap_err();
        assert_eq!(error.kind(), AnalyzeErrorKind::UnsupportedExpression);
        assert_eq!(error.span(), Some(span));
    }
}

#[test]
fn row_syntax_preserves_original_arguments_and_declared_field_names() {
    use crate::analysis::ExprKind;
    use novarocks_sql_parser::{ast, build};
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection, Value, Conversion], &control);
    let scope = ctx.new_scope();
    for sql in [
        "SELECT ROW(7)",
        r#"SELECT ROW(CAST(1.25 AS DECIMAL(5,2)) AS id, [1, NULL] AS "Values", 9)"#,
    ] {
        let parsed = query(sql);
        let ast::Expr::Row(row) = projection(&parsed) else {
            panic!("row source");
        };
        let ordinary = build::function(
            ast::ObjectName {
                parts: vec![build::ident_at(
                    "row",
                    false,
                    novarocks_sql_parser::SYNTHETIC,
                )],
                span: novarocks_sql_parser::SYNTHETIC,
            },
            row.fields
                .iter()
                .map(|field| field.expression.clone())
                .collect(),
        );
        let actual = ctx.analyze_expr(projection(&parsed), &scope).unwrap();
        let error = ctx.analyze_expr(&ordinary, &scope).unwrap_err();
        assert_eq!(
            error.kind(),
            crate::analyze_error::AnalyzeErrorKind::UnknownFunction
        );
        let ExprKind::FunctionCall {
            name,
            binding,
            args,
            ..
        } = &actual.kind
        else {
            panic!("row binding");
        };
        assert_eq!(name, "row");
        assert_eq!(binding.function_id.as_str(), "builtin.scalar/row/v1");
        let definition = test_metadata![Collection, Value, Conversion]
            .definition_by_id(&binding.function_id)
            .unwrap();
        let [registered] = definition.binding_declaration().unwrap().overloads() else {
            panic!("one ROW constructor overload");
        };
        assert_eq!(binding.selected.overload, registered.identity);
        assert_eq!(args.len(), row.fields.len());
        assert_eq!(binding.selected.argument_types.len(), row.fields.len());
        for ((argument, field), selected) in args
            .iter()
            .zip(&row.fields)
            .zip(binding.selected.argument_types.iter())
        {
            let original = ctx.analyze_expr(&field.expression, &scope).unwrap();
            same_typed(argument, &original, &control);
            assert_eq!(
                selected,
                &novarocks_functions::FunctionArgumentType::Value(argument.value_type.clone())
            );
        }
        let novarocks_functions::FunctionResultType::Scalar(result) = &binding.selected.result_type
        else {
            panic!("scalar");
        };
        assert_eq!(result, &actual.value_type);
        let typeof_call = |value| {
            build::function(
                ast::ObjectName {
                    parts: vec![build::ident_at(
                        "typeof",
                        false,
                        novarocks_sql_parser::SYNTHETIC,
                    )],
                    span: novarocks_sql_parser::SYNTHETIC,
                },
                vec![value],
            )
        };
        let inspected = ctx
            .analyze_expr(&typeof_call(projection(&parsed).clone()), &scope)
            .unwrap();
        assert_eq!(
            inspected.value_type,
            novarocks_functions::FunctionValueType::new(DataType::Utf8View, false)
        );
        let ExprKind::FunctionCall { args, .. } = inspected.kind else {
            panic!("typeof retains its row argument");
        };
        same_typed(&args[0], &actual, &control);
    }
    let names = ctx
        .analyze_query(&query("SELECT ROW(7), map(), ROW(7) AS Kept"))
        .unwrap();
    assert_eq!(
        names
            .output_columns
            .iter()
            .map(|field| field.field_name.as_deref())
            .collect::<Vec<_>>(),
        vec![None, None, Some("Kept")]
    );
    let derived = ctx
        .analyze_query(&query("SELECT q.Kept FROM (SELECT ROW(7) AS Kept) q"))
        .unwrap();
    assert_eq!(
        derived.output_columns[0].field_name.as_deref(),
        Some("Kept")
    );
    let mut parsed = query("SELECT ROW(1)");
    let ast::SetExpr::Select(select) = parsed.body.as_mut() else {
        panic!("select");
    };
    let ast::SelectItem::SingleColumn(projection_column) = &mut select.projection[0] else {
        panic!("row");
    };
    assert!(projection_column.alias.is_none(), "anonymous projection");
    let ast::Expr::Row(row) = &mut projection_column.expression else {
        panic!("row");
    };
    row.fields[0].name = Some(build::ident("Named", true));
    row.fields[0].expression = build::identifier(build::ident("missing_value", false));
    let error = ctx.analyze_expr(projection(&parsed), &scope).unwrap_err();
    assert_eq!(
        error.kind(),
        crate::analyze_error::AnalyzeErrorKind::UnknownColumn
    );
}

#[test]
fn values_unknown_array_elements_use_the_exact_temporal_array_target() {
    use crate::analysis::ExprKind;

    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection, Conversion], &control);
    let query =
        query("VALUES (ARRAY[TIMESTAMP '1970-01-01 00:00:00.000000']), (ARRAY[]), (ARRAY[NULL])");
    let ast::SetExpr::Values(values) = query.body.as_ref() else {
        panic!("VALUES fixture");
    };
    let (resolved, columns) = ctx.analyze_values(values).unwrap();
    let target = &columns[0].value_type;
    assert!(
        target
            .child_at(0)
            .unwrap()
            .value_type()
            .temporal()
            .is_some()
    );

    for row in &resolved.rows[1..] {
        let cell = &row[0];
        assert_eq!(&cell.value_type, target);
        let ExprKind::FunctionCall { binding, args, .. } = &cell.kind else {
            panic!("VALUES freezes its original array common conversion");
        };
        assert_eq!(
            binding.selected.overload,
            novarocks_functions::authoring::ExactPattern::Conversion(
                novarocks_functions::value_conversion::Conversion::ArrayCommon
            )
            .identity()
            .unwrap()
        );
        assert_eq!(
            args[0].value_type.child_at(0).unwrap().data_type(),
            &DataType::Null
        );
    }
}

#[test]
fn row_access_uses_named_ordinals_and_typed_index_errors() {
    use crate::analysis::{ExprKind, LiteralValue};
    use crate::analyze_error::AnalyzeErrorKind;
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    for (sql, ordinal, nullable) in [
        ("SELECT (ROW(7 AS id, 9)).id", 0, false),
        ("SELECT (ROW(7 AS x, 9 AS x))[2]", 1, false),
        ("SELECT (CAST(NULL AS ROW(id INTEGER))).id", 0, true),
    ] {
        let actual = ctx.analyze_expr(projection(&query(sql)), &scope).unwrap();
        let ExprKind::FunctionCall { args, binding, .. } = &actual.kind else {
            panic!("expected ROW field call for {sql}");
        };
        assert_eq!(
            binding.function_id.as_str(),
            "builtin.scalar/__row_field/v1"
        );
        assert!(
            matches!(args[1].kind, ExprKind::Literal(LiteralValue::Int(value)) if value == ordinal)
        );
        assert_eq!(actual.value_type.data_type(), &DataType::Int32);
        assert_eq!(actual.value_type.nullable(), nullable);
    }
    for (sql, expected) in [
        (
            r#"SELECT (ROW(7 AS id, 9 AS "ID")).id"#,
            AnalyzeErrorKind::AmbiguousName,
        ),
        (
            "SELECT (ROW(7, 9)).missing",
            AnalyzeErrorKind::UnknownColumn,
        ),
        (
            "SELECT (CAST(NULL AS ROW(INTEGER))).f1",
            AnalyzeErrorKind::UnknownColumn,
        ),
        (
            "SELECT (ROW(7, 9))['1']",
            AnalyzeErrorKind::ExpressionNotConstant,
        ),
        (
            "SELECT (ROW(7, 9))[1+1]",
            AnalyzeErrorKind::ExpressionNotConstant,
        ),
        (
            "SELECT (ROW(7, 9))[2147483648]",
            AnalyzeErrorKind::TypeMismatch,
        ),
        (
            "SELECT (ROW(7, 9))[3]",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
        (
            "SELECT (ROW(7, 9))[0]",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
    ] {
        let error = ctx
            .analyze_expr(projection(&query(sql)), &scope)
            .unwrap_err();
        assert_eq!(error.kind(), expected, "{sql}");
        assert!(error.span().is_some(), "{sql}");
    }
}

#[test]
fn map_concat_selects_full_common_map_type_before_ordered_control() {
    use crate::analysis::ExprKind;
    use crate::analyze_error::AnalyzeErrorKind;
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection], &control);
    let scope = ctx.new_scope();
    let analyzed = ctx
        .analyze_expr(
            projection(&query(
                "SELECT map_concat(map(ARRAY[1], ARRAY[10]), map(ARRAY[BIGINT '2'], ARRAY[20]))",
            )),
            &scope,
        )
        .unwrap();
    assert_eq!(
        analyzed.value_type.child_at(0).unwrap().data_type(),
        &DataType::Int64
    );
    assert_eq!(
        analyzed.value_type.child_at(1).unwrap().data_type(),
        &DataType::Int32
    );
    let ExprKind::FunctionCall { args, binding, .. } = &analyzed.kind else {
        panic!("frozen map_concat call");
    };
    assert_eq!(binding.function_id.as_str(), "builtin.scalar/map_concat/v1");
    assert!(matches!(
        args[0].kind,
        ExprKind::Cast {
            cast_mode: Some(novarocks_scalar_types::TrinoCastMode::Implicit),
            ..
        }
    ));
    assert_eq!(args[0].value_type, args[1].value_type);
    let error = ctx
        .analyze_expr(
            projection(&query("SELECT map_concat(map(ARRAY[1], ARRAY[10]))")),
            &scope,
        )
        .unwrap_err();
    assert_eq!(error.kind(), AnalyzeErrorKind::InvalidFunctionArgument);
}

#[test]
fn result_types_admit_depth_d_and_reject_an_extra_logical_level() {
    use crate::analyze_error::AnalyzeErrorKind;
    use novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH;

    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection, Aggregate], &control);
    let scope = ctx.new_scope();
    let nested_type = |depth| {
        let mut name = "BIGINT".to_owned();
        for _ in 1..depth {
            name = format!("ARRAY({name})");
        }
        name
    };
    let supported = nested_type(MAX_VALUE_TYPE_DEPTH - 1);
    let at_limit = nested_type(MAX_VALUE_TYPE_DEPTH);
    let too_deep = nested_type(MAX_VALUE_TYPE_DEPTH + 1);
    for (at_depth_d, at_depth_d_plus_one) in [
        (
            format!("CAST(NULL AS {at_limit})"),
            format!("CAST(NULL AS {too_deep})"),
        ),
        (
            format!("ARRAY[CAST(NULL AS {supported})]"),
            format!("ARRAY[CAST(NULL AS {at_limit})]"),
        ),
        (
            format!("ROW(CAST(NULL AS {supported}))"),
            format!("ROW(CAST(NULL AS {at_limit}))"),
        ),
        (
            format!("array_agg(CAST(NULL AS {supported}))"),
            format!("array_agg(CAST(NULL AS {at_limit}))"),
        ),
        (
            format!("map_agg('k', CAST(NULL AS {supported}))"),
            format!("map_agg('k', CAST(NULL AS {at_limit}))"),
        ),
    ] {
        let valid = query(&format!("SELECT {at_depth_d}"));
        let plan = ctx
            .analyze_expr(projection(&valid), &scope)
            .unwrap_or_else(|error| panic!("{at_depth_d}: {error}"));
        assert_eq!(plan.value_type.value_type().depth(), MAX_VALUE_TYPE_DEPTH);
        let sql = format!("SELECT {at_depth_d_plus_one}");
        let invalid = query(&sql);
        let error = ctx
            .analyze_expr(projection(&invalid), &scope)
            .expect_err("the result type would add a logical level");
        assert_eq!(
            error.kind(),
            AnalyzeErrorKind::UnsupportedExpression,
            "{sql}: {error:?}"
        );
        assert_eq!(
            error.to_user_error(Some(&sql)).code().as_str(),
            "sql.analyze.unsupported_expression"
        );
        assert!(
            error
                .to_string()
                .contains(&MAX_VALUE_TYPE_DEPTH.to_string())
        );
    }
}

#[test]
fn row_declaration_counts_depth_independently_of_width() {
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Identity], &control);
    let leaf_count = 64;
    let leaves = (0..leaf_count)
        .map(|i| format!("v{i} BIGINT"))
        .collect::<Vec<_>>()
        .join(", ");
    let nested = (0..leaf_count)
        .map(|i| format!("r{i} ROW({leaves})"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT CAST(NULL AS ROW({nested}))");
    let parsed = query(&sql);
    let result = ctx
        .analyze_expr(projection(&parsed), &ctx.new_scope())
        .unwrap();
    assert_eq!(result.value_type.value_type().depth(), 3);
    assert_eq!(
        result.value_type.value_type().expanded_nodes(),
        1 + leaf_count * (1 + leaf_count)
    );
}

#[test]
fn collection_expression_two_collections_bind_before_the_lexical_body() {
    use crate::analysis::ExprKind;
    let control = SqlCompileControl::unbounded();
    let ctx = context(sql_catalog![Collection, Numeric, Conversion], &control);
    let scope = ctx.new_scope();
    let analyze = |sql| ctx.analyze_expr(projection(&query(sql)), &scope);
    let call = analyze("SELECT zip_with(ARRAY[1], ARRAY[BIGINT '2'], (x,y) -> y)").unwrap();
    let ExprKind::FunctionCall { args, .. } = call.kind else {
        panic!("zip call")
    };
    let ExprKind::LambdaFunction { params, .. } = &args[2].kind else {
        panic!("body at ordinal 2")
    };
    assert_eq!(params[0].value_type.data_type(), &DataType::Int32);
    assert_eq!(params[1].value_type.data_type(), &DataType::Int64);
    assert!(params.iter().all(|p| p.value_type.nullable()));
    for sql in [
        "SELECT zip_with(ARRAY[1], (x,y) -> x)",
        "SELECT zip_with(ARRAY[1],ARRAY[2], x -> x)",
        "SELECT none_match(ARRAY[1], x -> x)",
        "SELECT array_first(ARRAY[1], x -> missing_body)",
        "SELECT map_zip_with(MAP(ARRAY[1],ARRAY[2]), MAP(ARRAY[true],ARRAY[1]), (k,l,r) -> l)",
    ] {
        assert!(analyze(sql).is_err(), "{sql}");
    }
    let error = analyze("SELECT map_zip_with(missing_map, missing_map, (k,l,r)->unknown_body)")
        .unwrap_err();
    assert!(error.to_string().contains("missing_map"), "{error}");
}

#[test]
fn standalone_unnest_binds_subqueries_on_its_own_input() {
    use crate::analysis::{QueryBody, Relation};
    use crate::analyze_error::AnalyzeErrorKind;
    assert!(novarocks_sql_parser::parser::parse_query("SELECT * FROM UNNEST()").is_err());
    let control = SqlCompileControl::unbounded();
    let authors = sql_catalog![
        Collection, Numeric, Value, Conversion, Aggregate, Window, System
    ];
    let ctx = context(authors, &control);
    let result = ctx.analyze_query(&query(
        "SELECT * FROM UNNEST((SELECT ARRAY[7,8]), (SELECT ARRAY[1])) WITH ORDINALITY AS u(x,y,p)",
    )).unwrap();
    assert_eq!(result.output_columns.len(), 3);
    let QueryBody::Select(select) = result.body else {
        panic!("select")
    };
    assert!(select.subqueries.is_empty());
    let Some(Relation::Unnest(unnest)) = select.from else {
        panic!("unnest")
    };
    assert_eq!(unnest.input_subqueries.len(), 2);
    for (arg, spec) in unnest.args.iter().zip(unnest.input_subqueries.iter()) {
        assert!(
            matches!(
                spec.operation,
                crate::analysis::SubqueryOperation::Scalar { .. }
            ) && spec.output_column.is_internal
        );
        assert!(spec.outer_columns.is_empty());
        assert!(
            matches!(&arg.kind, crate::analysis::ExprKind::ColumnRef {column_id,..}
            if *column_id == spec.output_column.column_id)
        );
        assert_eq!(arg.value_type, spec.output_column.value_type);
    }
    for (sql, kind) in [
        (
            "SELECT * FROM UNNEST(missing_array)",
            AnalyzeErrorKind::UnknownColumn,
        ),
        (
            "SELECT * FROM UNNEST(NULL)",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
        (
            "SELECT u.x FROM UNNEST(ARRAY[1]) WITH ORDINALITY AS u(x,x)",
            AnalyzeErrorKind::AmbiguousName,
        ),
        (
            "SELECT * FROM UNNEST(42)",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
        (
            "SELECT * FROM UNNEST(ARRAY[1]) u(a,b)",
            AnalyzeErrorKind::MismatchedColumnAliases,
        ),
        (
            "SELECT * FROM UNNEST((SELECT ARRAY[1], ARRAY[2]))",
            AnalyzeErrorKind::InvalidFunctionArgument,
        ),
    ] {
        let error = context(authors, &control)
            .analyze_query(&query(sql))
            .unwrap_err();
        assert_eq!(error.kind(), kind, "{sql}: {error:?}");
    }
    let correlated = context(authors, &control)
        .analyze_query(&query(
            "SELECT (SELECT x FROM UNNEST(t.a) u(x)) FROM (VALUES (ARRAY[1])) t(a)",
        ))
        .unwrap();
    let QueryBody::Select(select) = correlated.body else {
        panic!("select")
    };
    assert_eq!(select.subqueries[0].outer_columns.len(), 1);
}

#[test]
fn row_unnest_names_and_ambiguity_survive_scope_reconstruction() {
    use crate::analysis::QueryBody;
    use crate::analyze_error::AnalyzeErrorKind;
    let control = SqlCompileControl::unbounded();
    let authors = sql_catalog![Collection, Numeric, Value, Conversion];
    let rows = "CAST(ARRAY[ROW(1),ROW(2)] AS ARRAY(ROW(x INTEGER)))";
    let span = novarocks_sql_parser::Span::new(0, 1);
    for name in ["x", "u.x"] {
        let sql = format!("SELECT {name} FROM UNNEST({rows}) u");
        let sql = format!("SELECT ({sql}) FROM UNNEST({rows},{rows}) u");
        context(authors, &control)
            .analyze_query(&query(&sql))
            .unwrap();
    }
    for (from, qualifier, name, expected) in [
        (format!("UNNEST({rows})"), None, "x", None),
        (
            format!("UNNEST({rows})"),
            Some("unnest"),
            "x",
            Some(AnalyzeErrorKind::UnknownColumn),
        ),
        (
            format!("UNNEST({rows}) u(y)"),
            Some("u"),
            "x",
            Some(AnalyzeErrorKind::UnknownColumn),
        ),
        (format!("UNNEST({rows}) u(y)"), Some("u"), "y", None),
        (
            format!("(VALUES 3) t(x) CROSS JOIN UNNEST({rows}) u"),
            None,
            "x",
            Some(AnalyzeErrorKind::AmbiguousName),
        ),
        (
            format!("(VALUES 3) t(x) CROSS JOIN UNNEST({rows}) u"),
            Some("u"),
            "x",
            None,
        ),
        (
            format!("UNNEST({rows},{rows}) u"),
            Some("u"),
            "x",
            Some(AnalyzeErrorKind::AmbiguousName),
        ),
        (
            format!("UNNEST({rows},{rows}) u(x,y)"),
            Some("u"),
            "y",
            None,
        ),
    ] {
        let ctx = context(authors, &control);
        let reference = qualifier.map_or_else(|| name.to_owned(), |q| format!("\"{q}\".{name}"));
        let sql = format!("SELECT {reference} FROM {from}");
        let actual = ctx
            .analyze_query(&query(&sql))
            .err()
            .map(|error| error.kind());
        assert_eq!(actual, expected, "{sql}");
        let ctx = context(authors, &control);
        let resolved = ctx
            .analyze_query(&query(&format!("SELECT * FROM {from}")))
            .unwrap();
        let QueryBody::Select(select) = resolved.body else {
            panic!("select")
        };
        let mut scope = ctx.new_scope();
        ctx.collect_relation_scope(select.from.as_ref().unwrap(), &mut scope)
            .unwrap();
        let rebuilt = scope
            .resolve_at(qualifier, name, span)
            .err()
            .map(|error| error.kind());
        assert_eq!(rebuilt, expected, "{sql}");
    }
}
