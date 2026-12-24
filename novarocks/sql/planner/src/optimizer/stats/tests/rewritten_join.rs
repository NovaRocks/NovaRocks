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
//! Estimates of a join tree after the production rewrites have run on it.

use super::*;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::registry::query_rewrite_pipeline;
use std::cell::RefCell;
use std::rc::Rc;

fn joined(
    kind: JoinKind,
    condition: Option<TypedExpr>,
    left: LogicalPlanNode,
    right: LogicalPlanNode,
) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: kind,
            condition,
        }),
        vec![left, right],
        None,
    )
}

/// `SELECT ... FROM <input>, b WHERE x = b.k AND y = b.k`, rewritten with every
/// rule except `disabled` and then estimated. Also returns the rewritten tree.
fn estimate_two_keys_on_one_column(
    input: LogicalPlanNode,
    disabled: &[&str],
) -> (Statistics, OptExpr) {
    let tables = HashMap::from(
        [
            make_table_stats("a", 10_000, &[("x", 100.), ("y", 100.), ("z", 100.)]),
            make_table_stats("b", 200, &[("k", 100.)]),
            make_table_stats("c", 10, &[("w", 10.)]),
            make_table_stats("d", 5, &[("v", 5.)]),
        ]
        .map(|(name, mut table)| {
            for stat in table.column_stats.values_mut() {
                stat.nulls_fraction = 0.;
            }
            (name, table)
        }),
    );
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: and_expr(
                eq_expr(col_ref("x"), col_ref("k")),
                eq_expr(col_ref("y"), col_ref("k")),
            ),
        }),
        vec![joined(JoinKind::Cross, None, input, scan_plan("b", &["k"]))],
        None,
    );

    let control = crate::optimizer::test_optimizer_control();
    let mut memo = Memo::new();
    let mut tree = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &plan,
        &mut memo.scalars,
        control,
    )
    .unwrap();
    bind_test_scan_refs(&mut tree);

    let arena = Rc::new(RefCell::new(memo.scalars.clone()));
    let mut context = RewriteContext::for_query(disabled.iter().map(|name| name.to_string()));
    context.set_function_catalog(sql_catalog![Value].snapshot());
    context.set_scalar_arena(arena.clone());
    let tree = query_rewrite_pipeline()
        .rewrite(tree, &mut context)
        .unwrap();
    memo.scalars = arena.borrow().clone();

    let root = crate::optimizer::memo_copy::opt_expr_to_memo(&tree, &mut memo, control).unwrap();
    derive_group_statistics(&mut memo, &query_stats_input_for_test(&tables), control).unwrap();
    (child_statistics(&memo, &[root], 0), tree)
}

/// Predicates held by the scan of `a` and by filters anywhere in the tree.
fn placed_predicates(tree: &OptExpr) -> (usize, usize) {
    let mut placed = match &tree.op {
        Operator::LogicalScan(scan) if scan.table.name == "a" => (scan.predicates.len(), 0),
        Operator::LogicalFilter(_) => (0, 1),
        _ => (0, 0),
    };
    for child in &tree.children {
        let (scans, filters) = placed_predicates(child);
        placed.0 += scans;
        placed.1 += filters;
    }
    placed
}

#[test]
fn an_equality_derived_from_two_keys_reduces_its_input_once() {
    let a = || scan_plan("a", &["x", "y", "z"]);
    let preserved = joined(
        JoinKind::LeftOuter,
        Some(eq_expr(col_ref("z"), col_ref("w"))),
        a(),
        scan_plan("c", &["w"]),
    );
    let multiplied = joined(JoinKind::Cross, None, a(), scan_plan("d", &["v"]));

    // 10,000 rows with 100 values keep 100 where x = y, and each meets 2 of b.
    for (shape, input, disabled, placed, rows) in [
        ("scan", a(), &[][..], (1, 0), 200.),
        ("filter", a(), &["PushDownPredicateScan"][..], (0, 1), 200.),
        ("outer join", preserved, &[][..], (1, 0), 200.),
        ("product", multiplied, &[][..], (1, 0), 1_000.),
    ] {
        let (stats, tree) = estimate_two_keys_on_one_column(input, disabled);
        assert_eq!(placed_predicates(&tree), placed, "{shape}: {tree:?}");
        assert!(
            (stats.output_row_count - rows).abs() < 1e-6 * rows,
            "{shape}: {}",
            stats.output_row_count
        );
        let grounded = stats.grounded_rows.value().expect(shape);
        assert!((grounded - rows).abs() < 1e-6 * rows, "{shape}: {grounded}");
    }
}
