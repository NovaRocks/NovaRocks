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

//! Inspect the selected physical plans, including the ordinary scalar rewrites.

use std::sync::Arc;

use super::*;
use crate::optimizer::{
    OptimizerEnvironment, optimize,
    optimized_tree::OptimizedOperatorNode as Plan,
    options::{OptimizerWorkerCount, SessionOptimizerSettings},
    scalar::walk::walk_scalar,
    stats_input::QueryStatsSnapshot,
    test_optimizer_control,
};
use crate::planner::optimizer_bridge::logical::try_to_optimizer_expr;

fn optimized(sql: &str) -> Plan {
    optimized_with_settings(sql, &SessionOptimizerSettings::default())
}

fn optimized_with_settings(sql: &str, settings: &SessionOptimizerSettings) -> Plan {
    let control = test_optimizer_control();
    let installation = installation![Window, Aggregate, Value, Numeric, Conversion];
    let catalog = installation.metadata();
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let (resolved, registry, mut factory) =
        crate::analyzer::analyze(catalog, &query, &crate::testkit::EmptyCatalog, "default")
            .unwrap();
    let logical = crate::planner::plan_query(resolved, registry, &mut factory, control).unwrap();
    let mut arena = ScalarArena::with_test_catalog(catalog);
    let plan = try_to_optimizer_expr(&logical, &mut arena, control).unwrap();
    optimize(
        plan,
        arena,
        &QueryStatsSnapshot::empty(),
        factory,
        vec![],
        OptimizerEnvironment::new(
            settings,
            OptimizerWorkerCount::UNKNOWN,
            Arc::new(catalog.clone()),
            Arc::clone(installation),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            control,
        ),
    )
    .unwrap()
}

fn arena(plan: &Plan) -> &ScalarArena {
    plan.execution_props.scalar_arena.as_deref().unwrap()
}

fn nodes(plan: &Plan) -> impl Iterator<Item = &Plan> {
    let mut pending = vec![plan];
    std::iter::from_fn(move || {
        let node = pending.pop()?;
        pending.extend(node.children.iter().rev());
        Some(node)
    })
}

fn windows(plan: &Plan) -> Vec<&WindowOp> {
    nodes(plan)
        .filter_map(|node| match &node.op {
            Operator::PhysicalWindow(window) => Some(window),
            _ => None,
        })
        .collect()
}

fn projected_calls(plan: &Plan, name: &str) -> usize {
    let mut count = 0;
    for node in nodes(plan) {
        if let Operator::PhysicalProject(project) = &node.op {
            for item in &project.items {
                walk_scalar(arena(plan), item.expr, &mut |_, scalar| {
                    if matches!(scalar, ScalarNode::FunctionCall { name: function, .. } if function == name)
                    {
                        count += 1;
                    }
                    Visit::Continue
                });
            }
        }
    }
    count
}

fn column(plan: &Plan, root: ScalarId) -> ColumnId {
    let ScalarNode::ColumnRef(column) = arena(plan).node(root) else {
        panic!(
            "expected projected column, got {:?}",
            arena(plan).node(root)
        );
    };
    *column
}

#[test]
fn named_frame_shares_each_volatile_endpoint_only_with_its_references() {
    let frame = "ORDER BY i ROWS BETWEEN CAST(floor(random()*2) AS BIGINT) PRECEDING
        AND CAST(floor(random()*2) AS BIGINT) FOLLOWING";
    for (over, definition, endpoints) in [
        ("w".to_owned(), format!("WINDOW w AS ({frame})"), 2),
        (format!("({frame})"), String::new(), 4),
    ] {
        let plan = optimized(&format!(
            "SELECT count(*) OVER {over}, sum(1) OVER {over} FROM (VALUES (1),(2)) t(i) {definition}"
        ));
        let calls = &windows(&plan)[0].window_exprs;
        assert_eq!(calls.len(), 2);
        let roots = calls
            .iter()
            .flat_map(|call| {
                call.window_frame
                    .as_ref()
                    .unwrap()
                    .inputs()
                    .map(|&expr| column(&plan, expr))
            })
            .collect::<HashSet<_>>();
        assert_eq!(roots.len(), endpoints);
        assert_eq!(projected_calls(&plan, "random"), endpoints);
        assert_eq!(projected_calls(&plan, "window_frame_distance"), endpoints);
    }
}

#[test]
fn eliminated_calls_drop_private_inputs_and_only_their_own_sort() {
    for (output, groups, checks, random) in [
        ("rn", 1, 0, 0),
        ("i", 0, 0, 0),
        ("bad", 1, 1, 0),
        ("v", 1, 0, 1),
    ] {
        let plan = optimized(&format!(
            "SELECT {output} FROM (
                SELECT i, row_number() OVER (ORDER BY i) rn,
                    count(*) OVER (ORDER BY i RANGE BETWEEN d PRECEDING AND CURRENT ROW) bad,
                    first_value(random()) OVER (ORDER BY i) v
                FROM (VALUES (1,-1)) t(i,d)) s"
        ));
        assert_eq!(windows(&plan).len(), groups);
        assert_eq!(projected_calls(&plan, "window_frame_offset"), checks);
        assert_eq!(projected_calls(&plan, "random"), random);
        if groups == 0 {
            assert!(!nodes(&plan).any(|node| matches!(node.op, Operator::PhysicalSort(_))));
        }
    }
    let ordered = optimized(
        "SELECT i FROM (SELECT i, row_number() OVER (ORDER BY i) rn
        FROM (SELECT i FROM (VALUES (2),(1)) t(i) ORDER BY i LIMIT 1) src) s",
    );
    assert!(windows(&ordered).is_empty());
    assert!(nodes(&ordered).any(|node| matches!(
        node.op,
        Operator::PhysicalTopN(_) | Operator::PhysicalSort(_)
    )));
}

#[test]
fn discarded_window_sort_does_not_keep_a_shared_cte_frame_check_alive() {
    for (selected, groups, checks) in [("i", 0, 0), ("rn", 2, 1)] {
        let plan = optimized(&format!(
            "WITH q AS (
                 SELECT i, count(*) OVER (ORDER BY i RANGE d PRECEDING) bad
                 FROM (VALUES (1,-1)) t(i,d))
             SELECT {selected} FROM (SELECT i, row_number() OVER (ORDER BY bad) rn FROM q) s
             UNION ALL SELECT i FROM q"
        ));
        assert!(nodes(&plan).any(|node| matches!(node.op, Operator::PhysicalCTEAnchor(_))));
        assert_eq!(windows(&plan).len(), groups);
        assert_eq!(projected_calls(&plan, "window_frame_offset"), checks);
    }
}

#[test]
fn discarded_window_sort_preserves_union_row_count_column_types() {
    let plan = optimized(
        "SELECT 1 FROM (SELECT row_number() OVER (ORDER BY b) rn
         FROM (SELECT 1 a, 'x' b UNION ALL SELECT 2, 'y') u) s",
    );
    assert!(windows(&plan).is_empty());
    let union = nodes(&plan)
        .find(|node| matches!(node.op, Operator::PhysicalUnion(_)))
        .unwrap();
    assert_eq!(union.children.len(), 2);
    assert_eq!(union.output_columns.len(), 1);
    let expected = plan.output_columns[0].value_type.data_type();
    assert_eq!(union.output_columns[0].value_type.data_type(), expected);
    for branch in &union.children {
        assert_eq!(branch.output_columns.len(), 1);
        assert_eq!(branch.output_columns[0].value_type.data_type(), expected);
    }
}

#[test]
fn disabled_union_pruning_keeps_both_branch_columns_below_a_window() {
    let mut settings = SessionOptimizerSettings::default();
    settings.set_disabled_rules(vec!["PruneUnionColumns".to_owned()]);
    let plan = optimized_with_settings(
        "SELECT row_number() OVER (ORDER BY a)
         FROM (SELECT 1 a, 'x' b UNION ALL SELECT 2, 'y') u",
        &settings,
    );
    let union = nodes(&plan)
        .find(|node| matches!(node.op, Operator::PhysicalUnion(_)))
        .unwrap();
    assert_eq!(union.output_columns.len(), 2);
    assert_eq!(union.children.len(), 2);
    for branch in &union.children {
        assert_eq!(branch.output_columns.len(), 2);
        for (input, output) in branch.output_columns.iter().zip(&union.output_columns) {
            assert_eq!(input.value_type.data_type(), output.value_type.data_type());
        }
    }
}

#[test]
fn disabled_aggregate_pruning_keeps_the_sum_input_below_a_window() {
    let mut settings = SessionOptimizerSettings::default();
    settings.set_disabled_rules(vec!["PruneAggregateColumns".to_owned()]);
    let plan = optimized_with_settings(
        "SELECT row_number() OVER (ORDER BY i)
         FROM (SELECT i, sum(j) AS s FROM (VALUES (1,2),(2,3)) t(i,j) GROUP BY i) q",
        &settings,
    );
    assert!(nodes(&plan).any(|node| matches!(
        &node.op,
        Operator::PhysicalHashAggregate(agg) if !agg.aggregates.is_empty()
    )));
    let values = nodes(&plan)
        .find(|node| matches!(node.op, Operator::PhysicalValues(_)))
        .unwrap();
    assert_eq!(values.output_columns.len(), 2);
}

#[test]
fn disabled_pruning_keeps_the_inputs_used_by_retained_window_or_project_items() {
    for rule in ["PruneWindowColumns", "PruneProjectColumns"] {
        let mut settings = SessionOptimizerSettings::default();
        settings.set_disabled_rules(vec![rule.to_string()]);
        let plan = optimized_with_settings(
            "SELECT rn FROM (SELECT row_number() OVER (ORDER BY i) rn,
               first_value(d + 1) OVER (ORDER BY i) v
               FROM (VALUES (1,2),(2,3)) t(i,d) ORDER BY i LIMIT 1) s",
            &settings,
        );
        let group = windows(&plan)[0];
        assert_eq!(group.window_exprs.len(), 2);
        let input = column(&plan, group.window_exprs[1].args[0]);
        let window = nodes(&plan)
            .find(|node| matches!(node.op, Operator::PhysicalWindow(_)))
            .unwrap();
        assert!(
            window.children[0]
                .output_columns
                .iter()
                .any(|col| col.column_id == input)
        );
    }
}

#[test]
fn later_group_prepares_its_default_above_the_first_window_below_its_sort() {
    let plan = optimized(
        "SELECT row_number() OVER (PARTITION BY i ORDER BY d),
            lag(d, 1, i + d) OVER (ORDER BY i)
        FROM (VALUES (1,2),(1,4),(2,3)) t(i,d)",
    );
    let groups = windows(&plan);
    assert_eq!(groups.len(), 2);
    let lag = &groups[0].window_exprs[0];
    assert_eq!(lag.name, "lag");
    let default = column(&plan, lag.args[2]);
    assert!(
        !groups[1]
            .output_columns
            .iter()
            .any(|output| output.column_id == default)
    );
    let mut chain = nodes(&plan)
        .skip_while(|node| !matches!(node.op, Operator::PhysicalWindow(_)))
        .skip(1);
    let mut sorted = false;
    assert!(chain.any(|node| {
        match &node.op {
            Operator::PhysicalSort(_) => {
                sorted = true;
                false
            }
            Operator::PhysicalProject(project) => {
                sorted
                    && project
                        .items
                        .iter()
                        .any(|item| item.output_column_id == default)
            }
            Operator::PhysicalWindow(_) => panic!("the default crossed the earlier window"),
            _ => false,
        }
    }));
}

#[test]
fn fixed_distances_keep_their_typed_constant_roots() {
    let plan = optimized(
        "SELECT lag(i,2) OVER (ORDER BY i), lag(i,1+1) OVER (ORDER BY i),
          lag(i,d) OVER (ORDER BY i), count(*) OVER (ORDER BY i ROWS 2 PRECEDING)
          FROM (VALUES (1,2),(2,2)) t(i,d)",
    );
    let calls = &windows(&plan)[0].window_exprs;
    let fixed_two = |root| {
        let ScalarNode::Constant(value) = arena(&plan).node(root) else {
            panic!(
                "expected a folded BIGINT, got {:?}",
                arena(&plan).node(root)
            );
        };
        assert_eq!(value.try_i64().unwrap(), Some(2));
    };
    fixed_two(calls[0].args[1]);
    fixed_two(calls[1].args[1]);
    column(&plan, calls[2].args[1]);
    fixed_two(
        *calls[3]
            .window_frame
            .as_ref()
            .unwrap()
            .inputs()
            .next()
            .unwrap(),
    );
}

#[test]
fn range_checks_are_separate_even_when_the_arithmetic_key_is_null() {
    for key in [
        "CAST(NULL AS BIGINT)",
        "CAST(9223372036854775807 AS BIGINT)",
    ] {
        let plan = optimized(&format!(
            "SELECT count(*) OVER (ORDER BY {key} RANGE BETWEEN a FOLLOWING AND b FOLLOWING)
             FROM (VALUES (1,-1)) t(a,b)"
        ));
        let frame = windows(&plan)[0].window_exprs[0]
            .window_frame
            .as_ref()
            .unwrap();
        let boundary = |bound: &WindowBound<ScalarId>| {
            let WindowBound::Following(WindowFrameOffset::Range { boundary, .. }) = bound else {
                panic!("expected RANGE FOLLOWING")
            };
            column(&plan, *boundary)
        };
        let start = boundary(&frame.start);
        let end = boundary(&frame.end);
        let mut stages = Vec::new();
        for node in nodes(&plan) {
            let Operator::PhysicalProject(project) = &node.op else {
                continue;
            };
            for item in &project.items {
                match arena(&plan).node(item.expr) {
                    ScalarNode::FunctionCall { name, .. } if name == "window_frame_offset" => {
                        stages.push("check")
                    }
                    ScalarNode::FunctionCall { .. } if item.output_column_id == start => {
                        stages.push("start")
                    }
                    ScalarNode::FunctionCall { .. } if item.output_column_id == end => {
                        stages.push("end")
                    }
                    _ => {}
                }
            }
        }
        stages.reverse();
        assert_eq!(stages, ["check", "start", "check", "end"]);
    }
}

#[test]
fn range_preserves_the_bound_decimal_float_conversion_on_either_operand() {
    for (key, distance) in [("1e0", "DECIMAL '0.25'"), ("DECIMAL '1.25'", "1e0")] {
        let plan = optimized(&format!(
            "SELECT count(*) OVER (ORDER BY k RANGE d PRECEDING)
             FROM (VALUES ({key}, {distance})) t(k,d)"
        ));
        let frame = windows(&plan)[0].window_exprs[0]
            .window_frame
            .as_ref()
            .unwrap();
        let WindowBound::Preceding(WindowFrameOffset::Range {
            boundary,
            comparison_key,
        }) = frame.start
        else {
            panic!("expected a RANGE offset")
        };
        assert_eq!(projected_calls(&plan, "window_frame_offset"), 1);
        for root in [boundary, comparison_key] {
            column(&plan, root);
            assert_eq!(
                arena(&plan).data_type(root),
                &arrow::datatypes::DataType::Float64
            );
        }
    }
}
