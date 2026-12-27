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

//! Compare the private views before either consumer serializes its result.
//! This observes exactness, totality and the retained local operand together.

use super::*;
use crate::analysis::{ExprKind, LocalBindingId};
use crate::column_id::ColumnId;
use crate::optimizer::test_optimizer_control;
use crate::planner::optimizer_bridge::scalar::intern_typed;
use novarocks_scalar_types::{CompileControlError, PureCompileControl};

fn functions() -> &'static dyn SqlFunctionCatalog {
    sql_catalog![Numeric, Text, Value, Temporal, Conversion]
}

fn expression(predicate: &str) -> TypedExpr {
    let catalog = crate::catalog::memory::PlannerMemoryCatalog::default();
    let sql = format!(
        "SELECT {predicate} FROM (VALUES (DATE '1995-01-01', '1995-01-01', \
         TIMESTAMP '1995-01-01 00:00:00.000000')) AS t(d, s, ts)"
    );
    let query = novarocks_sql_parser::parser::parse_query(&sql).unwrap();
    let (resolved, _, _) = crate::analyzer::analyze(functions(), &query, &catalog, "default")
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let crate::analysis::QueryBody::Select(select) = resolved.body else {
        panic!("expected a projection");
    };
    select.projection[0].expr.clone()
}

fn column(expr: &TypedExpr) -> Option<ColumnId> {
    match &expr.kind {
        ExprKind::ColumnRef { column_id, .. } => Some(*column_id),
        _ => None,
    }
}

fn views(
    predicate: &TypedExpr,
    initializer: Option<&TypedExpr>,
) -> (Option<Analysis<ColumnId>>, Option<Analysis<ScalarId>>) {
    let control = test_optimizer_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let read = typed(
        predicate,
        initializer,
        |expr, env| match expr.kind {
            ExprKind::LocalValue(LocalBindingId(17)) => Some((env?, None)),
            _ => Some((expr, env)),
        },
        column,
        functions(),
        &mut work,
    )
    .unwrap();
    let mut arena = ScalarArena::with_test_catalog(functions());
    let id = intern_typed(&mut arena, predicate, control).unwrap();
    let rewrite = scalar(&arena, id, functions(), &mut work).unwrap();
    if let Some(rewrite) = &rewrite {
        let read = read.as_ref().unwrap();
        if let Some(source) = initializer {
            assert!(matches!(
                arena.node(rewrite.leaf),
                ScalarNode::LocalValue(LocalBindingId(17))
            ));
            assert_eq!(Some(read.leaf), column(source));
        } else {
            assert!(
                matches!(arena.node(rewrite.leaf), ScalarNode::ColumnRef(id) if *id == read.leaf)
            );
        }
        assert_eq!(rewrite.predicate, read.predicate);
        assert_eq!((rewrite.exact, rewrite.total), (read.exact, read.total));
    }
    work.finish().unwrap();
    (read, rewrite)
}

#[test]
fn both_views_follow_selected_calls_and_flip_comparisons() {
    for (predicate, total, high) in [
        (
            "year(date_trunc('day', d)) = 1995",
            true,
            Excluded(Value::Date(9496)),
        ),
        ("1995 <= year(date_trunc('day', d))", true, Unbounded),
        ("year(date_trunc('month', d)) >= 1995", false, Unbounded),
    ] {
        let expr = expression(predicate);
        let (_, rewrite) = views(&expr, None);
        let analysis = rewrite.unwrap_or_else(|| panic!("{predicate}"));
        assert!(analysis.exact);
        assert_eq!(analysis.total, total);
        let Predicate::Values(values) = analysis.predicate else {
            panic!("expected a date range");
        };
        assert_eq!(values.value_type().data_type(), &DataType::Date32);
        assert_eq!(
            values.ranges(),
            &[Range {
                low: Included(Value::Date(9131)),
                high
            }]
        );
    }
}

#[test]
fn the_scan_resolves_a_local_while_the_rewrite_keeps_its_identity() {
    let mut expr = expression("1995 < year(d)");
    let ExprKind::FunctionCall { args, .. } = &mut expr.kind else {
        unreachable!()
    };
    let ExprKind::FunctionCall { args, .. } = &mut args[1].kind else {
        unreachable!()
    };
    let source = args[0].clone();
    args[0].kind = ExprKind::LocalValue(LocalBindingId(17));
    let (read, rewrite) = views(&expr, Some(&source));
    assert!(rewrite.is_some());
    let Predicate::Values(values) = read.unwrap().predicate else {
        panic!("expected a flipped lower bound");
    };
    assert_eq!(values.value_type(), &source.value_type);
    assert_eq!(
        values.ranges(),
        &[Range {
            low: Included(Value::Date(9496)),
            high: Unbounded
        }]
    );
}

#[test]
fn an_empty_outer_range_still_requires_supported_calls_and_the_current_scan() {
    let expr = expression("date_trunc('month', d) = DATE '1995-01-15'");
    let (read, rewrite) = views(&expr, None);
    assert!(matches!(read.unwrap().predicate, Predicate::Values(values) if values.is_empty()));
    assert!(!rewrite.unwrap().total);
    let mut work =
        CompileCheckpoints::try_new(test_optimizer_control(), CompilePhase::Validate).unwrap();
    let other_scan = typed(
        &expr,
        (),
        |expr, env| Some((expr, env)),
        |_| None::<ColumnId>,
        functions(),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    assert!(other_scan.is_none());

    for predicate in [
        "date_trunc('month', date_trunc('hour', d)) = DATE '1995-01-15'",
        "date_trunc('month', CAST(s AS DATE)) = DATE '1995-01-15'",
        "date_trunc(s, d) = DATE '1995-01-15'",
        "month(d) = 1",
        "d = DATE '1995-01-15'",
    ] {
        assert_eq!(
            views(&expression(predicate), None),
            (None, None),
            "{predicate}"
        );
    }
}

#[test]
fn null_checks_bind_the_whole_chain_without_projecting_values() {
    let (read, rewrite) = views(&expression("year(d) IS NOT NULL"), None);
    let read = read.unwrap();
    assert_eq!(read.predicate, Predicate::Null { negated: true });
    assert!(read.exact && read.total);
    assert!(rewrite.is_none());
    for predicate in [
        "date_trunc('hour', d) IS NULL",
        "date_trunc(s, d) IS NULL",
        "CAST(ts AS TIMESTAMP(3)) IS NULL",
        "TRY_CAST(ts AS TIMESTAMP(9)) IS NULL",
    ] {
        assert_eq!(
            views(&expression(predicate), None),
            (None, None),
            "{predicate}"
        );
    }
}

#[test]
fn adjacent_in_points_are_independent_and_nulls_decline_the_whole_list() {
    let expr = expression("date_trunc('day', d) IN (DATE '1995-01-01', DATE '1995-01-02')");
    let (_, rewrite) = views(&expr, None);
    assert_eq!(
        rewrite.unwrap().predicate,
        Predicate::Points(vec![Value::Date(9131), Value::Date(9132)])
    );

    let (read, rewrite) = views(&expression("year(d) IN (1995, 1997)"), None);
    assert!(
        matches!(read.unwrap().predicate, Predicate::Values(values) if values.ranges().len() == 2)
    );
    assert!(rewrite.is_none());

    let expr = expression("year(d) NOT IN (1995, NULL)");
    let inner = crate::common::negation::typed_boolean_operand(&expr).unwrap();
    assert_eq!(views(inner, None), (None, None));
}

#[test]
fn interrupted_work_is_never_reported_as_an_unsupported_chain() {
    struct Refuse(CompileControlError);
    impl PureCompileControl for Refuse {
        fn checkpoint(
            &self,
            _: CompilePhase,
            units: u32,
        ) -> std::result::Result<(), CompileControlError> {
            if units == 0 {
                Ok(())
            } else {
                Err(self.0.clone())
            }
        }
    }
    let expr = expression("year(d) = 1995");
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Refuse(error.clone());
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let result = typed(
            &expr,
            (),
            |expr, env| Some((expr, env)),
            column,
            functions(),
            &mut work,
        );
        assert_eq!(result, Err(SqlCompileError::from(error.clone())));
        assert_eq!(work.finish(), Err(error));
    }
}
