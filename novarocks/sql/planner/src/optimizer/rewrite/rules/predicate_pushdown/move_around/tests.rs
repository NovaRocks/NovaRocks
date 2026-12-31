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

//! Inspect filters inferred for the opposite input of a join.

use super::*;
use crate::analysis::{ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{LogicalJoinOp, ScanOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::table::TableDef;
use novarocks_catalog_types::schema::ColumnDef;

use crate::planner::optimizer_bridge::scalar::intern_typed;
use arrow::datatypes::DataType;
use std::cell::RefCell;
use std::rc::Rc;

fn col_id(id: u32) -> ColumnId {
    ColumnId::new_for_test(id)
}

fn col_expr(alias: &str, name: &str, id: u32) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),

        kind: ExprKind::ColumnRef {
            column_id: col_id(id),
            qualifier: Some(alias.to_string()),
            column: name.to_string(),
        },
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

        kind: ExprKind::Literal(LiteralValue::Int(v)),
    }
}

fn eq(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::Equal,
        vec![left, right],
    )
}

fn and(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),

        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
    }
}

fn output_col(name: &str, id: u32) -> OutputColumn {
    OutputColumn {
        column_id: col_id(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),

        is_internal: false,
    }
}

fn make_scan(alias: &str, cols: &[(&str, u32)]) -> OptExpr {
    let table = TableDef {
        name: alias.to_string(),
        columns: cols
            .iter()
            .map(|(name, _)| ColumnDef {
                name: name.to_string(),
                data_type: DataType::Int32,
                nullable: true,
                write_default: None,
                logical_type: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    };
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".to_string(),
        table,
        alias: Some(alias.to_string()),
        stats_ref: None,
        columns: cols
            .iter()
            .map(|(name, id)| output_col(name, *id))
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn make_filter(arena: &mut ScalarArena, predicate: TypedExpr, child: OptExpr) -> OptExpr {
    let pred_id = intern_typed(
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

fn make_inner_join(
    arena: &mut ScalarArena,
    condition: TypedExpr,
    left: OptExpr,
    right: OptExpr,
) -> OptExpr {
    let cond_id = intern_typed(
        arena,
        &condition,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(cond_id),
        }),
        vec![left, right],
    )
}

fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    ctx.set_function_catalog(sql_catalog![Value].snapshot());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

fn assert_right_is_filter(expr: &OptExpr) {
    assert!(
        matches!(expr.right().op, Operator::LogicalFilter(_)),
        "expected right child to be Filter, got {:?}",
        expr.right().op
    );
}

fn assert_left_is_filter(expr: &OptExpr) {
    assert!(
        matches!(expr.left().op, Operator::LogicalFilter(_)),
        "expected left child to be Filter, got {:?}",
        expr.left().op
    );
}

#[test]
fn derives_opposite_side_filter_from_child_filter_and_join_equality() {
    let mut arena = ScalarArena::new();
    let left_scan = make_scan("l", &[("a", 1)]);
    let left_filter = make_filter(&mut arena, eq(col_expr("l", "a", 1), int_lit(5)), left_scan);
    let right_scan = make_scan("r", &[("b", 2)]);
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("l", "a", 1), col_expr("r", "b", 2)),
        left_filter,
        right_scan,
    );

    let mut ctx = make_ctx(arena);
    let result = JoinPredicateMoveAround.apply(join, &mut ctx).unwrap();
    let RewriteResult::Changed(out) = result else {
        panic!("expected Changed result");
    };
    assert_right_is_filter(&out);
}

#[test]
fn signed_bound_equality_is_not_rederived_from_its_opposite_side() {
    use novarocks_functions::{FunctionArgument, FunctionBindingRequest, FunctionKind};
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, OperatorFunction};

    let mut arena = ScalarArena::new();
    let column = col_expr("l", "a", 1);
    let mut literal = int_lit(10);
    literal.value_type = FunctionValueType::new(DataType::Int32, false);
    let arguments = [&column, &literal].map(|expr| FunctionArgument::Value {
        value_type: expr.value_type.clone(),
        constant: None,
    });
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let control = crate::optimizer::rewrite::context::unbounded_rewrite_test_control();
    let operator = OperatorFunction::Equal;
    let catalog = test_metadata![Value];
    let bound = catalog
        .resolve_bound_trusted_by_id(
            &operator.function_id(),
            FunctionKind::Scalar,
            request,
            control,
        )
        .unwrap();
    catalog.validate_bound(&bound, request, control).unwrap();
    let binding = crate::binding::SqlFunctionBinding::from_plan(
        crate::optimizer::BINDING_AUTHORITY,
        bound,
        DecimalOverflowPolicy::OutputNull,
    );
    let predicate = crate::common::binary_operator::typed_call(binding, vec![column, literal]);
    let left = make_filter(&mut arena, predicate, make_scan("l", &[("a", 1)]));
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("l", "a", 1), col_expr("r", "b", 2)),
        left,
        make_scan("r", &[("b", 2)]),
    );

    let mut ctx = make_ctx(arena);
    let result = JoinPredicateMoveAround.apply(join, &mut ctx).unwrap();
    let RewriteResult::Changed(propagated) = result else {
        panic!("the signed equality must reach the right child");
    };
    let Operator::LogicalFilter(derived) = &propagated.right().op else {
        panic!("the right child must have the propagated filter");
    };
    assert!(matches!(
        crate::common::binary_operator::scalar_operands(
            &ctx.scalar_arena().borrow(),
            derived.predicate,
        ),
        Some((novarocks_scalar_types::OperatorFunction::Equal, _)),
    ));
    assert!(matches!(
        JoinPredicateMoveAround.apply(propagated, &mut ctx).unwrap(),
        RewriteResult::Unchanged
    ));
}

#[test]
fn only_filters_the_non_preserved_input_of_an_outer_join() {
    let mut arena = ScalarArena::new();
    let left_scan = make_scan("l", &[("a", 1)]);
    let left_filter = make_filter(&mut arena, eq(col_expr("l", "a", 1), int_lit(5)), left_scan);
    let right_scan = make_scan("r", &[("b", 2)]);
    let cond_id = intern_typed(
        &mut arena,
        &eq(col_expr("l", "a", 1), col_expr("r", "b", 2)),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let join = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::LeftOuter,
            condition: Some(cond_id),
        }),
        vec![left_filter, right_scan],
    );

    let mut ctx = make_ctx(arena);
    let mut opposite = join.clone();
    let Operator::LogicalJoin(op) = &mut opposite.op else {
        unreachable!()
    };
    op.join_type = JoinKind::RightOuter;
    let RewriteResult::Changed(out) = JoinPredicateMoveAround.apply(join, &mut ctx).unwrap() else {
        panic!("left filter must restrict right matches");
    };
    assert_right_is_filter(&out);
    assert!(matches!(
        JoinPredicateMoveAround.apply(opposite, &mut ctx).unwrap(),
        RewriteResult::Unchanged
    ));
}

#[test]
fn skips_when_derived_filter_already_exists_on_child() {
    let mut arena = ScalarArena::new();
    let left_scan = make_scan("l", &[("a", 1)]);
    let left_filter = make_filter(&mut arena, eq(col_expr("l", "a", 1), int_lit(5)), left_scan);
    let right_scan = make_scan("r", &[("b", 2)]);
    let right_filter = make_filter(
        &mut arena,
        eq(col_expr("r", "b", 2), int_lit(5)),
        right_scan,
    );
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("l", "a", 1), col_expr("r", "b", 2)),
        left_filter,
        right_filter,
    );

    let mut ctx = make_ctx(arena);
    let result = JoinPredicateMoveAround.apply(join, &mut ctx).unwrap();
    assert!(matches!(result, RewriteResult::Unchanged));
}

#[test]
fn skips_when_derived_filter_exists_as_top_level_and_conjunct() {
    let mut arena = ScalarArena::new();
    let left_scan = make_scan("l", &[("a", 1)]);
    let left_filter = make_filter(&mut arena, eq(col_expr("l", "a", 1), int_lit(5)), left_scan);
    let right_scan = make_scan("r", &[("b", 2), ("c", 3)]);
    let right_filter = make_filter(
        &mut arena,
        and(
            eq(col_expr("r", "b", 2), int_lit(5)),
            eq(col_expr("r", "c", 3), int_lit(9)),
        ),
        right_scan,
    );
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("l", "a", 1), col_expr("r", "b", 2)),
        left_filter,
        right_filter,
    );

    let mut ctx = make_ctx(arena);
    let result = JoinPredicateMoveAround.apply(join, &mut ctx).unwrap();
    assert!(matches!(result, RewriteResult::Unchanged));
}

#[test]
fn derives_from_nested_inner_join_child_filter() {
    let mut arena = ScalarArena::new();
    let b_scan = make_scan("b", &[("k", 2)]);
    let b_filter = make_filter(&mut arena, eq(col_expr("b", "k", 2), int_lit(7)), b_scan);
    let a_scan = make_scan("a", &[("k", 1)]);
    let left_child = make_inner_join(
        &mut arena,
        eq(col_expr("a", "k", 1), col_expr("b", "k", 2)),
        a_scan,
        b_filter,
    );
    let c_scan = make_scan("c", &[("k", 3)]);
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("b", "k", 2), col_expr("c", "k", 3)),
        left_child,
        c_scan,
    );

    let mut ctx = make_ctx(arena);
    let result = JoinPredicateMoveAround.apply(join, &mut ctx).unwrap();
    let RewriteResult::Changed(out) = result else {
        panic!("expected Changed result");
    };
    assert_right_is_filter(&out);
}

#[test]
fn outer_child_join_condition_does_not_hide_fresh_parent_filter() {
    let mut arena = ScalarArena::new();
    let a_scan = make_scan("a", &[("k", 1)]);
    let b_scan = make_scan("b", &[("k", 2)]);
    let left_cond_id = intern_typed(
        &mut arena,
        &and(
            eq(col_expr("a", "k", 1), col_expr("b", "k", 2)),
            eq(col_expr("b", "k", 2), int_lit(7)),
        ),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let left_child = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::LeftOuter,
            condition: Some(left_cond_id),
        }),
        vec![a_scan, b_scan],
    );
    let c_scan = make_scan("c", &[("k", 3)]);
    let join = make_inner_join(
        &mut arena,
        and(
            eq(col_expr("b", "k", 2), col_expr("c", "k", 3)),
            eq(col_expr("c", "k", 3), int_lit(7)),
        ),
        left_child,
        c_scan,
    );

    let mut ctx = make_ctx(arena);
    let result = JoinPredicateMoveAround.apply(join, &mut ctx).unwrap();
    let RewriteResult::Changed(out) = result else {
        panic!("expected Changed result");
    };
    assert_left_is_filter(&out);
}

#[test]
fn pattern_rejects_non_join_structure() {
    let scan = make_scan("l", &[("a", 1)]);
    let rule = JoinPredicateMoveAround;

    assert!(
        bind_tree(
            &rule.pattern(),
            &scan,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none(),
        "JoinPredicateMoveAround pattern must only match Join roots"
    );
}

fn scan_predicates<'a>(expr: &'a OptExpr, out: &mut Vec<&'a ScanOp>) {
    if let Operator::LogicalScan(scan) = &expr.op {
        out.push(scan);
    }
    for child in &expr.children {
        scan_predicates(child, out);
    }
}

/// Run the production stages from the first pushdown to the one that follows
/// this rule.
fn propagate(plan: OptExpr, ctx: &mut RewriteContext<'static>) -> OptExpr {
    use crate::optimizer::rewrite::pipeline::{RewritePipeline, RewriteStage};
    use crate::optimizer::rewrite::rules::predicate_pushdown::{
        predicate_move_around_rules, predicate_pushdown_rules,
    };
    RewritePipeline::from_stages(vec![
        RewriteStage::new(
            "Push",
            RewritePhase::StructuralRewrite,
            predicate_pushdown_rules(),
        ),
        RewriteStage::new(
            "MoveAround",
            RewritePhase::StructuralRewrite,
            predicate_move_around_rules(),
        ),
        RewriteStage::new(
            "PushAgain",
            RewritePhase::StructuralRewrite,
            predicate_pushdown_rules(),
        ),
    ])
    .rewrite(plan, ctx)
    .unwrap()
}

/// No predicate rule has anything left to do.
fn assert_settled(plan: &OptExpr, ctx: &mut RewriteContext<'static>) {
    use crate::optimizer::rewrite::rules::predicate_pushdown::{
        predicate_move_around_rules, predicate_pushdown_rules,
    };
    use crate::optimizer::rewrite::tree::rewrite_with_rule;
    for rule in predicate_pushdown_rules()
        .into_iter()
        .chain(predicate_move_around_rules())
    {
        let (_, changed) = rewrite_with_rule(plan.clone(), rule.as_ref(), ctx).unwrap();
        assert!(!changed, "{} still rewrites the plan", rule.name());
    }
}

#[test]
fn constant_reaches_every_input_of_a_transitive_join_chain() {
    let mut arena = ScalarArena::new();
    let pair = make_inner_join(
        &mut arena,
        eq(col_expr("a", "k", 1), col_expr("b", "k", 2)),
        make_scan("a", &[("k", 1)]),
        make_scan("b", &[("k", 2)]),
    );
    let c = make_filter(
        &mut arena,
        eq(col_expr("c", "k", 3), int_lit(5)),
        make_scan("c", &[("k", 3)]),
    );
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("b", "k", 2), col_expr("c", "k", 3)),
        pair,
        c,
    );
    let expected: Vec<_> = [("a", 1), ("b", 2), ("c", 3)]
        .into_iter()
        .map(|(alias, id)| {
            intern_typed(
                &mut arena,
                &eq(col_expr(alias, "k", id), int_lit(5)),
                crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
            )
            .unwrap()
        })
        .collect();

    let mut ctx = make_ctx(arena);
    let RewriteResult::Changed(first) = JoinPredicateMoveAround
        .apply(join.clone(), &mut ctx)
        .unwrap()
    else {
        panic!("the constant must reach the opposite join");
    };
    let mut derived = Vec::new();
    let Operator::LogicalFilter(filter) = &first.left().op else {
        panic!("both columns of the pair are filtered at once");
    };
    scalar_expr::split_conjuncts(&ctx.scalar_arena().borrow(), filter.predicate, &mut derived);
    assert_eq!(derived, expected[..2]);

    let out = propagate(join, &mut ctx);
    let mut scans = Vec::new();
    scan_predicates(&out, &mut scans);
    for (scan, expected) in scans.iter().zip(&expected) {
        assert_eq!(scan.predicates, vec![*expected]);
    }
    assert_settled(&out, &mut ctx);
}

#[test]
fn equality_through_the_opposite_input_settles_in_one_scan() {
    let mut arena = ScalarArena::new();
    let join = make_inner_join(
        &mut arena,
        and(
            eq(col_expr("a", "x", 1), col_expr("b", "k", 3)),
            eq(col_expr("a", "y", 2), col_expr("b", "k", 3)),
        ),
        make_scan("a", &[("x", 1), ("y", 2)]),
        make_scan("b", &[("k", 3)]),
    );
    let mut ctx = make_ctx(arena);
    let out = propagate(join, &mut ctx);
    let mut scans = Vec::new();
    scan_predicates(&out, &mut scans);
    let arena = ctx.scalar_arena();
    assert_eq!(
        scans[0]
            .predicates
            .iter()
            .flat_map(|&id| {
                crate::optimizer::logical_props::collect_strict_column_equalities(
                    &arena.borrow(),
                    id,
                )
            })
            .collect::<Vec<_>>(),
        vec![(col_id(1), col_id(2))]
    );
    assert!(scans[1].predicates.is_empty());
    assert_settled(&out, &mut ctx);
}

#[test]
fn derived_filter_is_recognized_after_a_projection_renamed_its_column() {
    use crate::optimizer::operator::{ProjectOp, ScalarProjectItem};
    let mut arena = ScalarArena::new();
    let source = intern_typed(
        &mut arena,
        &col_expr("t", "a", 1),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let renamed = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![ScalarProjectItem {
                expr: source,
                output_name: "x".into(),
                output_column_id: col_id(2),
                expr_display: None,
            }],
            output_qualifier: None,
        }),
        vec![make_scan("t", &[("a", 1)])],
    );
    let right = make_filter(
        &mut arena,
        eq(col_expr("r", "b", 3), int_lit(5)),
        make_scan("r", &[("b", 3)]),
    );
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("s", "x", 2), col_expr("r", "b", 3)),
        renamed,
        right,
    );
    let mut ctx = make_ctx(arena);
    let out = propagate(join, &mut ctx);
    let mut scans = Vec::new();
    scan_predicates(&out, &mut scans);
    assert_eq!(scans[0].predicates.len(), 1);
    assert!(matches!(out.left().op, Operator::LogicalProject(_)));
    assert_settled(&out, &mut ctx);
}

#[test]
fn null_safe_key_neither_carries_a_constant_nor_links_columns() {
    use novarocks_scalar_types::OperatorFunction::Identical;
    let mut arena = ScalarArena::new();
    let same =
        |left, right| crate::common::binary_operator::test_predicate(Identical, vec![left, right]);
    let a = make_filter(
        &mut arena,
        eq(col_expr("a", "x", 1), int_lit(5)),
        make_scan("a", &[("x", 1), ("y", 2)]),
    );
    let join = make_inner_join(
        &mut arena,
        and(
            same(col_expr("a", "x", 1), col_expr("b", "k", 3)),
            same(col_expr("a", "y", 2), col_expr("b", "k", 3)),
        ),
        a,
        make_scan("b", &[("k", 3)]),
    );
    assert!(matches!(
        JoinPredicateMoveAround
            .apply(join, &mut make_ctx(arena))
            .unwrap(),
        RewriteResult::Unchanged
    ));
}

#[test]
fn constant_already_below_every_side_of_a_nested_join_is_not_derived_again() {
    let mut arena = ScalarArena::new();
    let mut filtered = |alias: &str, id| {
        make_filter(
            &mut arena,
            eq(col_expr(alias, "k", id), int_lit(7)),
            make_scan(alias, &[("k", id)]),
        )
    };
    let (a, b, c) = (filtered("a", 1), filtered("b", 2), filtered("c", 3));
    let pair = make_inner_join(
        &mut arena,
        eq(col_expr("a", "k", 1), col_expr("b", "k", 2)),
        a,
        b,
    );
    let join = make_inner_join(
        &mut arena,
        eq(col_expr("b", "k", 2), col_expr("c", "k", 3)),
        pair,
        c,
    );
    let mut ctx = make_ctx(arena);
    assert!(matches!(
        JoinPredicateMoveAround.apply(join, &mut ctx).unwrap(),
        RewriteResult::Unchanged
    ));
}
