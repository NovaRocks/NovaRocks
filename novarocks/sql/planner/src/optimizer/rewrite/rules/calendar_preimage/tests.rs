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

use std::cell::RefCell;
use std::rc::Rc;

use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use novarocks_scalar_types::FunctionValueType;

use super::*;
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
use crate::column_value_type::ColumnValueType;
use crate::common::{
    BooleanOp,
    binary_operator::{scalar_in_list, scalar_operands},
};
use crate::compiler::{SqlCompileControl, SqlFunctionCatalog, test_query};
use crate::optimizer::operator::{FilterOp, Operator};
use crate::optimizer::rewrite::{pipeline::RewritePipeline, registry::query_constant_fold_stage};
use crate::planner::table::{SqlScanKind, TableDef};

struct Dates;
impl PlannerTableProvider for Dates {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        db: &str,
        table: &str,
    ) -> std::result::Result<ResolvedAnalyzerTable, String> {
        let columns = [("d", true), ("e", false)]
            .into_iter()
            .map(|(name, nullable)| {
                ColumnDef::from_value_type(
                    name.into(),
                    FunctionValueType::new(DataType::Date32, nullable),
                    None,
                )
                .unwrap()
            })
            .collect();
        Ok(ResolvedAnalyzerTable::from_planner(
            catalog,
            db,
            TableDef {
                name: table.into(),
                columns,
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: crate::compiler::mv_rewrite::test_scan_source_for(
                    "ice",
                    db,
                    table,
                    SqlScanKind::ConnectorRead,
                ),
            },
        ))
    }
}

fn plan(sql: &str, disabled: bool) -> (RewriteContext<'static>, OptExpr) {
    let control = SqlCompileControl::unbounded();
    let installation = installation![Temporal, Conversion, Text, Numeric, Value, Aggregate];
    let catalog = SqlFunctionCatalog::snapshot(installation.metadata());
    let policy = crate::constant::test_constant_policy();
    let (query, ctes, mut factory) = crate::analyzer::analyze_with_function_catalog(
        &test_query(sql),
        &Dates,
        "db",
        catalog.as_ref(),
        policy,
        &control,
    )
    .unwrap();
    let logical =
        crate::planner::plan_query(query, ctes, &Default::default(), &mut factory, &control)
            .unwrap();
    let mut arena = ScalarArena::with_constant_policy(policy);
    arena
        .bind_effect_environment(Arc::clone(&catalog), &control)
        .unwrap();
    let plan = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &logical, &mut arena, &control,
    )
    .unwrap();
    let mut ctx = RewriteContext::for_query(disabled.then(|| "RewriteCalendarPreimage".into()));
    ctx.set_function_catalog(catalog);
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx.set_column_ref_factory(Rc::new(RefCell::new(factory)));
    ctx.set_sealed_functions(installation.clone());
    (ctx, plan)
}

fn normalize(ctx: &mut RewriteContext<'_>, plan: OptExpr) -> OptExpr {
    RewritePipeline::from_stages(vec![query_constant_fold_stage()])
        .rewrite(plan, ctx)
        .unwrap()
}

fn projection(plan: &OptExpr) -> Vec<ScalarId> {
    let Operator::LogicalProject(project) = &plan.op else {
        panic!("expected a project")
    };
    project.items.iter().map(|item| item.expr).collect()
}

fn walk(arena: &ScalarArena, id: ScalarId, visit: &mut impl FnMut(ScalarId)) {
    visit(id);
    rewrite_children(&mut arena.node(id).clone(), |child| {
        walk(arena, child, visit);
        Ok(child)
    })
    .unwrap();
}

fn nodes(arena: &ScalarArena, id: ScalarId, select: impl Fn(&ScalarNode) -> bool) -> Vec<ScalarId> {
    let mut found = Vec::new();
    walk(arena, id, &mut |id| {
        if select(arena.node(id)) {
            found.push(id)
        }
    });
    found
}

fn calls(arena: &ScalarArena, id: ScalarId, name: &str) -> Vec<ScalarId> {
    nodes(
        arena,
        id,
        |n| matches!(n,ScalarNode::FunctionCall{name:func,..} if func.eq_ignore_ascii_case(name)),
    )
}

#[test]
fn try_scopes_are_local_to_the_protected_argument_in_either_order() {
    let partial = "date_trunc('year', d) = DATE '1995-01-01'";
    for reversed in [false, true] {
        let pair = if reversed {
            format!("TRY({partial}), {partial}")
        } else {
            format!("{partial}, TRY({partial})")
        };
        let (mut ctx, expr) = plan(
            &format!("SELECT {pair}, TRY(year(d) = 1995), TRY_CAST({partial} AS VARCHAR) FROM t"),
            false,
        );
        let mut before = projection(&expr);
        if reversed {
            before.swap(0, 1);
        }
        let arena = ctx.scalar_arena();
        assert_eq!(
            nodes(
                &arena.borrow(),
                before[1],
                |node| matches!(node,ScalarNode::FunctionCall{binding,..} if binding.selected_comparison()==Some(Op::Equal))
            ),
            vec![before[0]]
        );
        let mut after = projection(&normalize(&mut ctx, expr));
        if reversed {
            after.swap(0, 1);
        }
        let arena = arena.borrow();
        assert!(calls(&arena, after[0], "date_trunc").is_empty());
        assert_eq!(calls(&arena, after[1], "date_trunc").len(), 1);
        assert!(calls(&arena, after[2], "year").is_empty());
        assert!(calls(&arena, after[3], "date_trunc").is_empty());
        for i in [0, 2, 3] {
            assert_eq!(
                nodes(&arena, after[i], |n| matches!(
                    n,
                    ScalarNode::BooleanConnective {
                        op: BooleanOp::And,
                        ..
                    }
                ))
                .len(),
                1
            );
        }
    }
}

#[test]
fn try_preserves_the_fallible_date_to_timestamp_conversion() {
    let predicate = "CAST(d AS TIMESTAMP(3)) = TIMESTAMP '1995-01-01 00:00:00.000'";
    for first in [true, false] {
        let sql = if first {
            format!("SELECT TRY({predicate}), {predicate} FROM t")
        } else {
            format!("SELECT {predicate}, TRY({predicate}) FROM t")
        };
        let (mut ctx, expr) = plan(&sql, false);
        let roots = projection(&normalize(&mut ctx, expr));
        let arena = ctx.scalar_arena();
        let arena = arena.borrow();
        for (index, root) in roots.into_iter().enumerate() {
            let eq = nodes(
                &arena,
                root,
                |n| matches!(n,ScalarNode::FunctionCall{binding,..} if binding.selected_comparison()==Some(Op::Equal)),
            );
            let [comparison] = eq.as_slice() else {
                panic!("expected one equality")
            };
            let (_, [input, constant]) = scalar_operands(&arena, *comparison).unwrap();
            let protected = (index == 0) == first;
            for id in [input, constant] {
                if protected {
                    assert!(arena.value_type(id).value_type().temporal().is_some());
                } else {
                    assert_eq!(arena.data_type(id), &DataType::Date32);
                }
            }
        }
    }
}

#[test]
fn lexical_bindings_do_not_collide_with_between_or_expand_on_repeat() {
    let mut condition = "year(d) = 1995".to_owned();
    for _ in 0..6 {
        condition = format!("year(CASE WHEN {condition} THEN d ELSE e END) = 1995");
    }
    let (mut ctx, expr) = plan(
        &format!(
            "SELECT year(d) BETWEEN 1990 AND 2000, {condition}, year(CASE WHEN d IS NULL THEN e ELSE d END) < 1995 FROM t"
        ),
        false,
    );
    let arena = ctx.scalar_arena();
    let before = projection(&expr);
    let between = nodes(&arena.borrow(), before[0], |n| {
        matches!(n, ScalarNode::Let { .. })
    });
    assert_eq!(between.len(), 1);
    let first = normalize(&mut ctx, expr);
    let roots = projection(&first);
    let count = arena.borrow().node_count();
    assert_eq!(roots, projection(&normalize(&mut ctx, first)));
    let arena = arena.borrow();
    assert_eq!(count, arena.node_count());
    let ScalarNode::Let { binding, .. } = arena.node(between[0]) else {
        unreachable!()
    };
    let mut bindings = vec![*binding];
    let lets = nodes(&arena, roots[1], |n| matches!(n, ScalarNode::Let { .. }));
    assert_eq!(lets.len(), 6);
    assert_eq!(
        nodes(&arena, roots[1], |n| matches!(n, ScalarNode::Case { .. })).len(),
        6
    );
    for local in lets {
        let ScalarNode::Let {
            binding,
            initializer,
            body,
        } = arena.node(local)
        else {
            unreachable!()
        };
        assert!(!bindings.contains(binding));
        bindings.push(*binding);
        let uses = nodes(
            &arena,
            *body,
            |n| matches!(n,ScalarNode::LocalValue(id) if id==binding),
        );
        assert_eq!(uses.len(), 2);
        for id in uses {
            assert_eq!(arena.value_type(id), arena.value_type(*initializer));
        }
    }
    assert!(calls(&arena, roots[2], "year").is_empty());
    assert!(nodes(&arena, roots[2], |n| matches!(n, ScalarNode::Let { .. })).is_empty());
}

#[test]
fn rebinds_point_lists_and_range_cuts_on_the_input_declaration() {
    let sql = "SELECT date_trunc('day', d) IN (DATE '1995-01-01', DATE '1995-01-02'), year(d) IN (1995,1996), 1995 = year(e), year(d) <> 1995, date_trunc('day',d) <= DATE '1995-01-01' FROM t";
    let (mut ctx, expr) = plan(sql, false);
    let roots = projection(&normalize(&mut ctx, expr));
    let arena = ctx.scalar_arena();
    let arena = arena.borrow();
    let (probe, items) = scalar_in_list(&arena, roots[0]).unwrap();
    assert!(matches!(arena.node(probe), ScalarNode::ColumnRef(_)));
    assert_eq!(items.len(), 2);
    assert!(arena.nullable(roots[0]));
    assert!(
        items
            .iter()
            .all(|&item| arena.data_type(item) == &DataType::Date32 && !arena.nullable(item))
    );
    assert_eq!(calls(&arena, roots[1], "year").len(), 1);
    for (i, connective, cuts) in [
        (2, BooleanOp::And, [Op::GreaterThanOrEqual, Op::LessThan]),
        (3, BooleanOp::Or, [Op::LessThan, Op::GreaterThanOrEqual]),
    ] {
        let ScalarNode::BooleanConnective { op, left, right } = arena.node(roots[i]) else {
            panic!("expected a range")
        };
        assert_eq!(*op, connective);
        assert_eq!(arena.nullable(roots[i]), i == 3);
        for (&id, op) in [left, right].into_iter().zip(cuts) {
            let (actual, [a, b]) = scalar_operands(&arena, id).unwrap();
            // The analyzer selects the reversed <= overload for >=.
            let (source, bound) = if op == Op::GreaterThanOrEqual {
                assert_eq!(actual, Op::LessThanOrEqual);
                (b, a)
            } else {
                assert_eq!(actual, op);
                (a, b)
            };
            assert_eq!(arena.data_type(source), &DataType::Date32);
            assert_eq!(arena.data_type(bound), &DataType::Date32);
            assert!(!arena.nullable(bound));
            assert_eq!(arena.nullable(source), arena.nullable(id));
        }
    }
    let (op, [source, end]) = scalar_operands(&arena, roots[4]).unwrap();
    assert_eq!(op, Op::LessThan);
    assert!(matches!(arena.node(source), ScalarNode::ColumnRef(_)));
    assert!(matches!(
        arena.node(end),
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(9132))) // 1995-01-02
    ));
    assert_eq!(arena.data_type(end), &DataType::Date32);
    let (mut ctx, expr) = plan(sql, true);
    let disabled = projection(&normalize(&mut ctx, expr));
    assert_eq!(
        calls(&ctx.scalar_arena().borrow(), disabled[2], "year").len(),
        1
    );
}

// Run the original selected functions and rewritten comparisons on the same
// nullable dates. Retain the column declaration when substituting a constant.
fn evaluate(ctx: &mut RewriteContext<'_>, predicate: ScalarId, day: Option<i32>) -> Option<bool> {
    fn substitute(arena: &mut ScalarArena, id: ScalarId, day: Option<i32>) -> ScalarId {
        let mut node = arena.node(id).clone();
        let ty = arena.value_type(id).clone();
        if matches!(node, ScalarNode::ColumnRef(_)) {
            assert_eq!(ty.data_type(), &DataType::Date32);
            node = match day {
                None => ScalarNode::Literal(HashableLiteral(LiteralValue::Null)),
                Some(day) => ScalarNode::Constant(
                    ConstantValue::from_date32(
                        Arc::new(Field::new("d", DataType::Date32, ty.nullable())),
                        ty.clone(),
                        day,
                        arena.constant_policy(),
                        CompilePhase::Validate,
                        crate::optimizer::test_optimizer_control(),
                    )
                    .unwrap(),
                ),
            };
        } else {
            rewrite_children(&mut node, |child| Ok(substitute(arena, child, day))).unwrap();
        }
        arena.intern(node, ty)
    }
    let arena = ctx.scalar_arena();
    let predicate = substitute(&mut arena.borrow_mut(), predicate, day);
    let filter = OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![]);
    let RewriteResult::Changed(folded) = super::super::fold_constant::FoldConstant
        .apply(filter, ctx)
        .unwrap()
    else {
        panic!("constant input did not fold")
    };
    let Operator::LogicalFilter(filter) = folded.op else {
        unreachable!()
    };
    match arena.borrow().node(filter.predicate) {
        ScalarNode::Constant(value) => value.try_boolean().unwrap(),
        ScalarNode::Literal(HashableLiteral(LiteralValue::Null)) => None,
        other => panic!("expected a folded Boolean, got {other:?}"),
    }
}

fn collect_roots(ctx: &RewriteContext<'_>, expr: &OptExpr, roots: &mut Vec<ScalarId>) {
    rewrite_operator_scalars(expr.clone(), ctx, |_, id, _| {
        roots.push(id);
        Ok(id)
    })
    .unwrap();
    for child in &expr.children {
        collect_roots(ctx, child, roots);
    }
}

#[test]
fn all_operator_positions_preserve_the_year_predicate_on_true_false_and_null() {
    for sql in [
        "SELECT d FROM t WHERE year(d) = 1995",
        "SELECT year(d) = 1995 FROM t",
        "SELECT CASE WHEN year(d) = 1995 THEN d ELSE e END FROM t",
        "SELECT t.d FROM t JOIN u ON year(t.d) = 1995",
        "SELECT count(year(d) = 1995) FROM t",
        "SELECT d FROM t ORDER BY year(d) = 1995",
    ] {
        let (mut ctx, expr) = plan(sql, false);
        let mut before = Vec::new();
        let mut after = Vec::new();
        collect_roots(&ctx, &expr, &mut before);
        let normalized = normalize(&mut ctx, expr);
        collect_roots(&ctx, &normalized, &mut after);
        assert_eq!(before.len(), after.len());
        let arena = ctx.scalar_arena();
        let mut checked = false;
        for (original, result) in before.into_iter().zip(after) {
            if calls(&arena.borrow(), original, "year").is_empty() {
                continue;
            }
            assert!(calls(&arena.borrow(), result, "year").is_empty(), "{sql}");
            let old = nodes(
                &arena.borrow(),
                original,
                |n| matches!(n,ScalarNode::FunctionCall{binding,..} if binding.selected_comparison()==Some(Op::Equal)),
            );
            let new = nodes(&arena.borrow(), result, |n| {
                matches!(
                    n,
                    ScalarNode::BooleanConnective {
                        op: BooleanOp::And,
                        ..
                    }
                )
            });
            assert_eq!((old.len(), new.len()), (1, 1), "{sql}");
            for (day, expected) in [
                (None, None),
                (Some(9130), Some(false)),
                (Some(9131), Some(true)),
                (Some(9495), Some(true)),
                (Some(9496), Some(false)),
            ] {
                assert_eq!(evaluate(&mut ctx, old[0], day), expected, "original {sql}");
                assert_eq!(evaluate(&mut ctx, new[0], day), expected, "rewritten {sql}");
            }
            checked = true;
        }
        assert!(checked, "{sql}");
    }
}

#[test]
fn empty_and_all_non_null_preserve_unknown_for_a_null_input() {
    let (mut ctx, expr) = plan(
        "SELECT date_trunc('year', d) = DATE '1995-02-01', date_trunc('year', d) <> DATE '1995-02-01' FROM t",
        false,
    );
    let before = projection(&expr);
    let after = projection(&normalize(&mut ctx, expr));
    for (i, op) in [BooleanOp::And, BooleanOp::Or].into_iter().enumerate() {
        assert!(
            matches!(ctx.scalar_arena().borrow().node(after[i]),ScalarNode::BooleanConnective{op:actual,..} if *actual==op)
        );
        for day in [None, Some(-1), Some(9131)] {
            let expected = day.map(|_| i == 1);
            assert_eq!(evaluate(&mut ctx, before[i], day), expected);
            assert_eq!(evaluate(&mut ctx, after[i], day), expected);
        }
    }
}

#[test]
fn a_nullable_constant_keeps_the_predicate_declaration_inside_a_parent_call() {
    let (mut ctx, expr) = plan(
        "SELECT TRY(year(e) = TRY_CAST('1995' AS BIGINT)) FROM t",
        false,
    );
    let before = projection(&expr)[0];
    let after = projection(&normalize(&mut ctx, expr))[0];
    let arena = ctx.scalar_arena();
    let arena = arena.borrow();
    let child = |id| {
        let ScalarNode::FunctionCall { args, .. } = arena.node(id) else {
            panic!("expected TRY")
        };
        args[0]
    };
    assert!(arena.nullable(child(before)));
    assert!(matches!(
        arena.node(child(after)),
        ScalarNode::BooleanConnective { .. }
    ));
    assert_eq!(
        arena.value_type(child(before)),
        arena.value_type(child(after))
    );
}
