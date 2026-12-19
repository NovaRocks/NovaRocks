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

//! Inspect the rewritten subquery and correlation bindings before optimization.

use super::*;

#[test]
fn shadowing_qualification_preserves_explicit_array_cast_modes_and_complete_sources() {
    use crate::column_id::ColumnId;
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, TrinoCastMode};
    use std::{cell::RefCell, collections::HashMap, rc::Rc, sync::Arc};
    let factory = Rc::new(RefCell::new(crate::column_id::ColumnRefFactory::new()));
    let mut inner = AnalyzerScope::new(Rc::clone(&factory));
    let mut outer = AnalyzerScope::new(factory);
    let source = FunctionValueType::new(
        DataType::List(Arc::new(
            arrow::datatypes::Field::new("source_child", DataType::Int32, true)
                .with_metadata(HashMap::from([("owner".into(), "original-source".into())])),
        )),
        true,
    );
    let target = FunctionValueType::new(
        DataType::List(Arc::new(
            arrow::datatypes::Field::new("target_child", DataType::Int64, true)
                .with_metadata(HashMap::from([("owner".into(), "declared-target".into())])),
        )),
        true,
    );
    let inner_id = ColumnId(801);
    let outer_id = ColumnId(802);
    inner.add_column_with_id(Some("inner_source"), "values", inner_id, source.clone());
    outer.add_column_with_id(Some("outer_source"), "values", outer_id, source.clone());
    assert_eq!(inner.resolve(None, "values").unwrap().0, inner_id);
    assert_eq!(outer.resolve(None, "values").unwrap().0, outer_id);
    for mode in [TrinoCastMode::Explicit, TrinoCastMode::Try] {
        let original = TypedExpr {
            kind: ExprKind::Cast {
                expr: novarocks_sql_parser::ast::AstBox::new(TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id: inner_id,
                        qualifier: None,
                        column: "values".into(),
                    },
                    value_type: source.clone(),
                }),
                target: target.data_type().clone(),
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                cast_mode: Some(mode),
            },
            value_type: target.clone(),
        };
        let actual = qualify_inner_shadowing_column_refs(original, &inner, &outer);
        assert_eq!(actual.value_type, target);
        assert_eq!(
            actual.value_type.try_to_field("result").unwrap(),
            target.try_to_field("result").unwrap()
        );
        let ExprKind::Cast {
            expr,
            target: actual_target,
            decimal_overflow_policy,
            cast_mode,
        } = actual.kind
        else {
            panic!("original CAST boundary")
        };
        assert_eq!(cast_mode, Some(mode));
        assert_eq!(decimal_overflow_policy, DecimalOverflowPolicy::ReportError);
        assert_eq!(&actual_target, target.data_type());
        assert_eq!(expr.value_type, source);
        assert_eq!(
            expr.value_type.try_to_field("source").unwrap(),
            source.try_to_field("source").unwrap()
        );
        let ExprKind::ColumnRef {
            column_id,
            qualifier,
            column,
        } = expr.into_inner().kind
        else {
            panic!("original bound child")
        };
        assert_eq!(column_id, inner_id);
        assert_ne!(column_id, outer_id);
        assert_eq!(qualifier.as_deref(), Some("inner_source"));
        assert_eq!(column, "values");
    }
}

#[test]
fn composite_in_materializes_volatile_probe_once() {
    let query = &novarocks_sql_parser::parser::parse_query(
        "SELECT ARRAY[CAST(floor(random()) AS BIGINT)] IN (SELECT ARRAY[CAST(0 AS BIGINT)])",
    )
    .unwrap();
    let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
    let (resolved, _, _) = super::super::analyze_with_function_catalog(
        query,
        &catalog,
        "default",
        sql_catalog![Numeric, Collection, Value],
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let QueryBody::Select(select) = resolved.body else {
        panic!("select");
    };
    let [spec] = select.apply_specs.as_slice() else {
        panic!("one mark occurrence");
    };
    let mark = spec.relation_mark.as_ref().expect("ordinary mark");
    assert!(matches!(
        select.projection[0].expr.kind,
        ExprKind::ColumnRef { .. }
    ));
    assert!(format!("{:?}", spec.mark_probe).contains("Volatile"));
    assert!(!format!("{:?}", mark.predicate).contains("Volatile"));
    let [build] = spec.inner.output_columns.as_slice() else {
        panic!("original right relation yields one value");
    };
    let mut columns = Vec::new();
    collect_column_ids_in_expr(&mark.predicate, &mut columns);
    assert!(columns.contains(&mark.probe_column.column_id));
    assert!(columns.contains(&build.column_id));
}

#[test]
fn scalar_variant_in_mark_keeps_the_original_build_projection() {
    let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
    for (sql, hash_membership) in [
        (
            concat!(
                "SELECT CAST(a AS VARIANT) NOT IN (SELECT CAST(1 AS VARIANT)) ",
                "FROM (VALUES (1), (2)) t(a)"
            ),
            true,
        ),
        (
            concat!(
                "SELECT CASE WHEN a > 0 THEN ",
                "CAST(a AS VARIANT) IN (SELECT CAST(1 AS VARIANT)) ELSE false END ",
                "FROM (VALUES (1), (2)) t(a)"
            ),
            false,
        ),
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let (resolved, _, _) = super::super::analyze_with_function_catalog(
            &query,
            &catalog,
            "default",
            sql_catalog![Text, Value],
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let QueryBody::Select(select) = resolved.body else {
            panic!("expected SELECT");
        };
        let [spec] = select.apply_specs.as_slice() else {
            panic!("expected one clause-owned Variant mark");
        };
        let mark = spec.relation_mark.as_ref().expect("Variant relation mark");
        assert_eq!(mark.naa_author.is_some(), hash_membership);
        let [build] = spec.inner.output_columns.as_slice() else {
            panic!("the unmodified build must have one output");
        };
        let comparison = if hash_membership {
            &mark.predicate
        } else {
            let ExprKind::Case { when_then, .. } = &mark.predicate.kind else {
                panic!("the Variant comparison must remain guarded");
            };
            assert_eq!(when_then.len(), 1);
            &when_then[0].1
        };
        let mut columns = Vec::new();
        collect_column_ids_in_expr(comparison, &mut columns);
        assert!(columns.contains(&build.column_id));
        assert!(columns.contains(&mark.probe_column.column_id));
    }
}

#[test]
fn composite_in_routes_single_row_and_positional_tuple_by_right_projection() {
    let analyze_sql = |sql| {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
        let (resolved, _, _) = super::super::analyze_with_function_catalog(
            &query,
            &catalog,
            "default",
            sql_catalog![Text, Collection, Value],
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let QueryBody::Select(select) = resolved.body else {
            panic!("expected SELECT");
        };
        select
    };

    for (sql, clause) in [
        (
            "SELECT ROW(1, CAST(NULL AS INTEGER)) IN (SELECT ROW(1,2))",
            ApplyClause::Projection,
        ),
        (
            "SELECT a FROM (VALUES (1,2)) t(a,b) WHERE (a, b) NOT IN (SELECT ROW(1,2))",
            ApplyClause::Where,
        ),
    ] {
        let select = analyze_sql(sql);
        let [spec] = select.apply_specs.as_slice() else {
            panic!("expected one clause-owned relation mark");
        };
        assert_eq!(spec.clause, clause);
        assert!(spec.relation_mark.is_some());
        assert!(spec.output_column.value_type.nullable());
        assert!(has_single_row_output(&spec.inner));
        assert!(spec.correlation_column_ids.is_empty());
    }

    let tuple = analyze_sql("SELECT a FROM (VALUES (1,2)) t(a,b) WHERE (a,b) IN (SELECT 1,2)");
    assert!(tuple.apply_specs.is_empty());
    let Some(Relation::Join(join)) = tuple.from.as_ref() else {
        panic!("expected the existing positional tuple join");
    };
    assert_eq!(join.join_type, JoinKind::LeftSemi);
}

#[test]
fn composite_in_mark_uses_owning_clause_apply_boundary() {
    for (sql, clause) in [
        (
            "SELECT x, count(*) FROM (VALUES (1),(2)) t(x) GROUP BY x HAVING [x] IN (SELECT [1]) OR count(*) = 0",
            ApplyClause::Having,
        ),
        (
            "SELECT [count(*)] IN (SELECT [2]) FROM (VALUES (1),(2)) t(x)",
            ApplyClause::Projection,
        ),
        (
            "SELECT sum(CASE WHEN [x] IN (SELECT [1]) THEN 1 ELSE 0 END) FROM (VALUES (1),(2)) t(x)",
            ApplyClause::AggregateInput,
        ),
    ] {
        let query = &novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
        let (resolved, _, _) = super::super::analyze_with_function_catalog(
            query,
            &catalog,
            "default",
            sql_catalog![Collection, Value, Aggregate],
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let QueryBody::Select(select) = resolved.body else {
            panic!("select");
        };
        let [spec] = select.apply_specs.as_slice() else {
            panic!("one clause-owned collection");
        };
        assert_eq!(spec.clause, clause);
        assert!(!spec.need_check_max_rows);
        assert!(spec.correlation_column_ids.is_empty());
        assert_ne!(
            spec.output_column.column_id,
            spec.inner.output_columns[0].column_id
        );
        assert!(select.has_aggregation);
    }
}

#[test]
fn value_form_marker_query_uses_scalar_aggregate_not_limit() {
    let source = ResolvedQuery {
        body: QueryBody::Select(ResolvedSelect {
            from: None,
            filter: None,
            group_by: Vec::new(),
            having: None,
            projection: vec![ProjectItem {
                field_name: Some("x".to_string()),
                expr: TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::Int(1)),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int32,
                        false,
                    ),
                },
                output_name: "x".to_string(),
                output_column_id: crate::column_id::ColumnId(1),
            }],
            has_aggregation: false,
            distinct: false,
            repeat: None,
            apply_specs: (Vec::new()).into(),
            predicate_apply_specs: (Vec::new()).into(),
        }),
        order_by: Vec::new(),
        limit: None,
        offset: None,
        output_columns: vec![OutputColumn {
            aliased: false,
            field_name: Some("x".to_string()),
            column_id: crate::column_id::ColumnId(1),
            name: "x".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

            is_internal: false,
        }],
        local_cte_ids: Vec::new(),
    };

    let marker = value_form_nonempty_marker_query(
        source,
        "__src".to_string(),
        crate::column_id::ColumnId(2),
        "__has_row".to_string(),
        crate::functions::test_resolved_aggregate("max", &[DataType::Int32], false),
    );

    assert!(marker.limit.is_none());
    assert!(marker.output_columns[0].value_type.nullable());
    let QueryBody::Select(select) = marker.body else {
        panic!("expected marker SELECT");
    };
    assert!(select.has_aggregation);
    assert_eq!(select.group_by.len(), 0);
    assert!(select.projection[0].expr.value_type.nullable());
    let ExprKind::AggregateCall { name, args, .. } = &select.projection[0].expr.kind else {
        panic!("expected aggregate marker expression");
    };
    assert_eq!(name, "max");
    assert_eq!(args.len(), 1);
}
