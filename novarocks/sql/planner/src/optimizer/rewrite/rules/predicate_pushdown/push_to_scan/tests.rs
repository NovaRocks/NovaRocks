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

// Inspect rule-local scalar identities and residual locations before further rewrites.

use std::cell::RefCell;
use std::rc::Rc;

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{FilterOp, Operator, ScanOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

fn test_col_id(name: &str) -> ColumnId {
    match name {
        "a" => ColumnId::new_for_test(1),
        "b" => ColumnId::new_for_test(2),
        "zz" => ColumnId::new_for_test(99),
        _ => ColumnId::new_for_test(100),
    }
}

fn col_with_id(name: &str, column_id: ColumnId) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        kind: ExprKind::ColumnRef {
            column_id,
            qualifier: None,
            column: name.into(),
        },
    }
}

fn col(name: &str) -> TypedExpr {
    col_with_id(name, test_col_id(name))
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        kind: ExprKind::Literal(LiteralValue::Int(v)),
    }
}

fn eq(a: TypedExpr, b: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        a,
        b,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn and(a: TypedExpr, b: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(a),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(b),
        },
    }
}

fn is_not_null(e: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(e),
            negated: true,
        },
    }
}

fn make_table_def(cols: &[&str]) -> TableDef {
    TableDef {
        name: "t".into(),
        columns: cols
            .iter()
            .map(|n| ColumnDef {
                name: (*n).into(),
                data_type: DataType::Int64,
                nullable: true,
                write_default: None,
                logical_type: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    }
}

fn scan_opt(_arena: &mut ScalarArena, cols: &[&str]) -> OptExpr {
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table: make_table_def(cols),
        alias: None,
        stats_ref: None,
        columns: cols
            .iter()
            .map(|n| OutputColumn {
                column_id: test_col_id(n),
                name: (*n).into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn filter_opt(arena: &mut ScalarArena, predicate: TypedExpr, child: OptExpr) -> OptExpr {
    let pred_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &predicate,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: pred_id }),
        vec![child],
    )
}

fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

#[test]
fn pushes_single_scan_column_predicate() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a", "b"]);
    let filter = filter_opt(&mut arena, eq(col("a"), int_lit(1)), scan);
    let rule = PushDownPredicateScan;
    let mut ctx = make_ctx(arena);
    assert!(
        bind_tree(
            &rule.pattern(),
            &filter,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    let result = rule.apply(filter, &mut ctx).unwrap();
    match result {
        RewriteResult::Changed(out) => match &out.op {
            Operator::LogicalScan(s) => {
                assert_eq!(s.predicates.len(), 1);
            }
            other => panic!("expected bare Scan after full pushdown, got {:?}", other),
        },
        other => panic!("expected Changed, got {:?}", other),
    }
}

#[test]
fn leaves_unmatched_shape_alone() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let rule = PushDownPredicateScan;
    assert!(
        bind_tree(
            &rule.pattern(),
            &scan,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn pattern_rejects_filter_over_project() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let project = OptExpr::new(
        Operator::LogicalProject(crate::optimizer::operator::ProjectOp {
            items: vec![],
            output_qualifier: None,
        }),
        vec![scan],
    );
    let filter = filter_opt(&mut arena, eq(col("a"), int_lit(1)), project);
    let rule = PushDownPredicateScan;
    assert!(
        bind_tree(
            &rule.pattern(),
            &filter,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn returns_unchanged_when_nothing_pushed() {
    // Filter references a column the scan does not expose.
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let filter = filter_opt(&mut arena, eq(col("zz"), int_lit(1)), scan);
    let rule = PushDownPredicateScan;
    let mut ctx = make_ctx(arena);
    let result = rule.apply(filter, &mut ctx).unwrap();
    assert!(
        matches!(result, RewriteResult::Unchanged),
        "expected Unchanged when no conjunct can push"
    );
}

#[test]
fn p4_scan_does_not_push_same_name_with_different_column_id() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let filter = filter_opt(
        &mut arena,
        eq(col_with_id("a", ColumnId::new_for_test(77)), int_lit(1)),
        scan,
    );
    let rule = PushDownPredicateScan;
    let mut ctx = make_ctx(arena);
    let result = rule.apply(filter, &mut ctx).unwrap();
    assert!(
        matches!(result, RewriteResult::Unchanged),
        "same name must not push when ColumnId is not produced by the scan"
    );
}

#[test]
fn partial_pushdown_leaves_residual_filter() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let pred = and(eq(col("a"), int_lit(1)), eq(col("zz"), int_lit(2)));
    let filter = filter_opt(&mut arena, pred, scan);
    let mut ctx = make_ctx(arena);
    let result = PushDownPredicateScan.apply(filter, &mut ctx).unwrap();
    match result {
        RewriteResult::Changed(out) => match &out.op {
            Operator::LogicalFilter(_) => match &out.children[0].op {
                Operator::LogicalScan(s) => assert_eq!(s.predicates.len(), 1),
                other => panic!("expected Scan under residual Filter, got {:?}", other),
            },
            other => panic!(
                "expected Filter(Scan) for partial pushdown, got {:?}",
                other
            ),
        },
        other => panic!("expected Changed, got {:?}", other),
    }
}

#[test]
fn repeated_identical_predicate_dedups_to_one() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a", "b"]);
    let filter = filter_opt(&mut arena, is_not_null(col("a")), scan);
    let mut ctx = make_ctx(arena);
    let after_round1 = PushDownPredicateScan.apply(filter, &mut ctx).unwrap();
    let scan_after_round1 = match after_round1 {
        RewriteResult::Changed(out) => match out.op.clone() {
            Operator::LogicalScan(s) => {
                assert_eq!(s.predicates.len(), 1, "first push lands one predicate");
                (out, s)
            }
            other => panic!("expected bare Scan after full pushdown, got {:?}", other),
        },
        other => panic!("expected Changed, got {:?}", other),
    };
    let (scan_out, _scan_op) = scan_after_round1;
    // Round 2: same predicate above scan that already carries it.
    let pred_id = {
        let arena_rc = ctx.scalar_arena();
        let mut arena = arena_rc.borrow_mut();
        crate::planner::optimizer_bridge::scalar::intern_typed(
            &mut arena,
            &is_not_null(col("a")),
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap()
    };
    let filter2 = OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: pred_id }),
        vec![scan_out],
    );
    let after_round2 = PushDownPredicateScan.apply(filter2, &mut ctx).unwrap();
    match after_round2 {
        RewriteResult::Changed(out) => match &out.op {
            Operator::LogicalScan(s) => assert_eq!(
                s.predicates.len(),
                1,
                "re-pushing an identical predicate must not accumulate"
            ),
            other => panic!("expected bare Scan after dedup, got {:?}", other),
        },
        other => panic!("expected Changed, got {:?}", other),
    }
}

#[test]
fn duplicate_conjuncts_in_one_filter_dedup() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let pred = and(is_not_null(col("a")), is_not_null(col("a")));
    let filter = filter_opt(&mut arena, pred, scan);
    let mut ctx = make_ctx(arena);
    let result = PushDownPredicateScan.apply(filter, &mut ctx).unwrap();
    match result {
        RewriteResult::Changed(out) => match &out.op {
            Operator::LogicalScan(s) => assert_eq!(s.predicates.len(), 1),
            other => panic!("expected bare Scan, got {:?}", other),
        },
        other => panic!("expected Changed, got {:?}", other),
    }
}

#[test]
fn distinct_predicates_are_not_collapsed() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let pred = and(is_not_null(col("a")), eq(col("a"), int_lit(1)));
    let filter = filter_opt(&mut arena, pred, scan);
    let mut ctx = make_ctx(arena);
    let result = PushDownPredicateScan.apply(filter, &mut ctx).unwrap();
    match result {
        RewriteResult::Changed(out) => match &out.op {
            Operator::LogicalScan(s) => assert_eq!(
                s.predicates.len(),
                2,
                "distinct predicates on the same column must be preserved"
            ),
            other => panic!("expected bare Scan, got {:?}", other),
        },
        other => panic!("expected Changed, got {:?}", other),
    }
}
fn bound_call(name: &str, arg: TypedExpr) -> TypedExpr {
    use novarocks_functions::{
        FunctionArgument, FunctionBindingRequest, FunctionKind, FunctionResultType,
    };
    let arguments = [FunctionArgument::Value {
        value_type: arg.value_type.clone(),
        constant: None,
    }];
    let binding = test_metadata![Numeric, Temporal, Json, System]
        .resolve_bound_trusted(
            name,
            FunctionKind::Scalar,
            FunctionBindingRequest {
                expected_result_type: None,
                arguments: &arguments,
                logical_argument_count: 1,
            },
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    let FunctionResultType::Scalar(value_type) = binding.selected.result_type.clone() else {
        unreachable!()
    };
    let volatility = binding.semantics.volatility;
    TypedExpr {
        value_type,
        kind: ExprKind::FunctionCall {
            name: name.into(),
            args: vec![arg].into(),
            distinct: false,
            binding: crate::binding::SqlFunctionBinding::from_test(
                binding,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
            volatility,
        },
    }
}

fn ordered_parts(arena: &ScalarArena, filter: &OptExpr) -> Vec<crate::optimizer::scalar::ScalarId> {
    let Operator::LogicalFilter(filter) = &filter.op else {
        panic!("expected distinct Filter");
    };
    let mut parts = Vec::new();
    scalar_expr::split_conjuncts(arena, filter.predicate, &mut parts);
    parts
}

#[test]
fn scan_preserves_fallible_prefix_and_moves_independent_guards() {
    let checked = eq(
        crate::common::binary_operator::test_operator(
            BinOp::Div,
            int_lit(12),
            col("a"),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        ),
        int_lit(4),
    );
    let wait = bound_call("sleep", col("b"));
    let guard = eq(col("a"), int_lit(3));
    for (wait_first, predicate) in [
        (
            false,
            and(guard.clone(), and(checked.clone(), wait.clone())),
        ),
        (
            false,
            and(checked.clone(), and(guard.clone(), wait.clone())),
        ),
        (true, and(wait, and(guard, checked))),
    ] {
        let mut arena = ScalarArena::with_test_catalog(sql_catalog![Numeric, Value, System]);
        let scan = scan_opt(&mut arena, &["a", "b"]);
        let filter = filter_opt(&mut arena, predicate, scan);
        let parts = ordered_parts(&arena, &filter);
        let mut ctx = make_ctx(arena);
        let RewriteResult::Changed(out) = PushDownPredicateScan.apply(filter, &mut ctx).unwrap()
        else {
            panic!("guard must move")
        };
        let Operator::LogicalScan(scan) = &out.unary_input().op else {
            unreachable!()
        };
        let residual = ordered_parts(&ctx.scalar_arena().borrow(), &out);
        if wait_first {
            assert_eq!(scan.predicates, [parts[1]]);
            assert_eq!(residual, [parts[0], parts[2]]);
        } else {
            assert_eq!(scan.predicates, parts[..2]);
            assert_eq!(residual, parts[2..]);
        }
    }
}

#[test]
fn existing_wait_keeps_its_position_when_a_pure_duplicate_is_removed() {
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Value, System]);
    let mut scan = scan_opt(&mut arena, &["a", "b"]);
    let [total, wait, guard] = [
        is_not_null(col("b")),
        bound_call("sleep", col("b")),
        eq(col("a"), int_lit(3)),
    ]
    .map(|predicate| {
        crate::planner::optimizer_bridge::scalar::intern_typed(
            &mut arena,
            &predicate,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
    });
    let Operator::LogicalScan(scan_op) = &mut scan.op else {
        unreachable!()
    };
    scan_op.predicates = vec![total, wait, guard];
    let filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: guard }),
        vec![scan],
    );
    let mut ctx = make_ctx(arena);
    let RewriteResult::Changed(out) = PushDownPredicateScan.apply(filter, &mut ctx).unwrap() else {
        unreachable!()
    };
    let Operator::LogicalScan(scan) = out.op else {
        unreachable!()
    };
    assert_eq!(scan.predicates, [total, wait, guard]);
}

#[test]
fn keeps_existing_total_scan_predicates_before_new_terms() {
    let mut arena = ScalarArena::new();
    let mut scan = scan_opt(&mut arena, &["a", "b"]);
    let [original, added] = [eq(col("a"), int_lit(3)), is_not_null(col("b"))].map(|predicate| {
        crate::planner::optimizer_bridge::scalar::intern_typed(
            &mut arena,
            &predicate,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap()
    });
    let Operator::LogicalScan(scan_op) = &mut scan.op else {
        unreachable!()
    };
    scan_op.predicates = vec![original];
    let filter = OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: added }),
        vec![scan],
    );

    let RewriteResult::Changed(out) = PushDownPredicateScan
        .apply(filter, &mut make_ctx(arena))
        .unwrap()
    else {
        panic!("the additional term belongs on the Scan");
    };
    let Operator::LogicalScan(scan) = &out.op else {
        panic!("no residual Filter");
    };
    assert_eq!(scan.predicates, [original, added]);
}

#[test]
fn whole_invocation_data_and_guard_move_in_order() {
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Value, Json]);
    let mut scan = scan_opt(&mut arena, &["a", "doc"]);
    let doc_type = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let Operator::LogicalScan(scan_op) = &mut scan.op else {
        unreachable!()
    };
    scan_op.columns[1].value_type = doc_type.clone();
    let mut doc = col("doc");
    doc.value_type = doc_type;
    let atomic = is_not_null(bound_call("__json_canonical_key", doc));
    let filter = filter_opt(&mut arena, and(atomic, eq(col("a"), int_lit(3))), scan);
    let parts = ordered_parts(&arena, &filter);
    assert!(arena.effects(parts[0]).expression.may_raise_invocation_data);
    assert!(arena.effects(parts[0]).may_fail());
    let mut ctx = make_ctx(arena);
    let RewriteResult::Changed(out) = PushDownPredicateScan.apply(filter, &mut ctx).unwrap() else {
        unreachable!()
    };
    let Operator::LogicalScan(scan) = out.op else {
        unreachable!()
    };
    assert_eq!(scan.predicates, parts);
}

#[test]
fn scan_rejects_same_column_id_with_different_null_promise() {
    let mut arena = ScalarArena::new();
    let scan = scan_opt(&mut arena, &["a"]);
    let mut wrong = col("a");
    wrong.value_type = wrong.value_type.with_nullable(false).unwrap();
    let filter = filter_opt(&mut arena, eq(wrong, int_lit(1)), scan);
    assert!(matches!(
        PushDownPredicateScan
            .apply(filter, &mut make_ctx(arena))
            .unwrap(),
        RewriteResult::Unchanged
    ));
}
