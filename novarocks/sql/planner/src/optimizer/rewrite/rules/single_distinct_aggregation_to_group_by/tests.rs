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

//! Exercise the bound query through pruning and the ordinary rewrite pipeline.

use std::cell::RefCell;
use std::rc::Rc;

use arrow::datatypes::{DataType, Field};
use novarocks_catalog_types::schema::ColumnDef;

mod inputs;

use super::*;
use crate::catalog::{PlannerTableProvider, ResolvedAnalyzerTable};
use crate::compiler::SqlFunctionCatalog;
use crate::optimizer::rewrite::registry::query_rewrite_pipeline;
use crate::optimizer::scalar::ScalarNode;
use crate::optimizer::test_optimizer_control;
use crate::planner::table::{SqlScanKind, TableDef};

struct Input;
impl PlannerTableProvider for Input {
    fn resolve_table_for_analysis(
        &self,
        catalog: Option<&str>,
        database: &str,
        table: &str,
    ) -> Result<ResolvedAnalyzerTable, String> {
        let columns = if table == "metadata_depth" {
            let deep = (0..63).fold(DataType::Int32, |ty, _| {
                DataType::List(Field::new("item", ty, true).into())
            });
            vec![("id", DataType::Int64), ("deep", deep)]
        } else {
            vec![
                ("x", DataType::Int64),
                ("y", DataType::Int64),
                ("a", DataType::Float64),
                ("b", DataType::Float64),
                ("price", DataType::Decimal128(12, 2)),
                ("region", DataType::Utf8),
                ("name", DataType::Utf8),
            ]
        };
        Ok(ResolvedAnalyzerTable::from_planner(
            catalog,
            database,
            TableDef {
                name: table.into(),
                columns: columns
                    .into_iter()
                    .map(|(name, data_type)| ColumnDef {
                        name: name.into(),
                        data_type,
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    })
                    .collect(),
                iceberg_row_lineage_metadata_columns: Vec::new(),
                source: crate::compiler::mv_rewrite::test_scan_source(SqlScanKind::ConnectorRead),
            },
        ))
    }
}

fn rewrite(sql: &str, enabled: bool) -> (OptExpr, RewriteContext<'static>) {
    let functions = installation![
        Aggregate, Value, Conversion, Numeric, Text, Json, Collection
    ];
    let control = test_optimizer_control();
    let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
    let (resolved, registry, mut factory) =
        crate::analyzer::analyze(functions.metadata(), &query, &Input, "default").unwrap();
    let logical = crate::planner::plan_query(
        resolved,
        registry,
        &Default::default(),
        &mut factory,
        control,
    )
    .unwrap();
    let mut arena = ScalarArena::with_test_catalog(functions.metadata());
    let expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &logical, &mut arena, control,
    )
    .unwrap();
    let mut ctx = RewriteContext::for_query(
        (!enabled).then(|| SingleDistinctAggregationToGroupBy.name().to_owned()),
    );
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx.set_column_ref_factory(Rc::new(RefCell::new(factory)));
    ctx.set_function_catalog(functions.metadata().snapshot());
    ctx.set_sealed_functions(functions.clone());
    ctx.set_query_stats_input(
        crate::optimizer::stats_input::OptimizerStatsInput::from_test_table_statistics(
            &Default::default(),
        ),
    );
    let result = query_rewrite_pipeline().rewrite(expr, &mut ctx).unwrap();
    (result, ctx)
}

fn aggregate(plan: &OptExpr) -> (&LogicalAggregateOp, &OptExpr) {
    let node = aggregate_node(plan);
    let Operator::LogicalAggregate(agg) = &node.op else {
        unreachable!()
    };
    (agg, node.unary_input())
}

fn grouped(plan: &OptExpr) -> (&LogicalAggregateOp, &LogicalAggregateOp, &OptExpr) {
    let (upper, child) = aggregate(plan);
    let Operator::LogicalAggregate(lower) = &child.op else {
        panic!("expected a second aggregate, got {:?}", child.op);
    };
    assert!(lower.aggregates.is_empty());
    assert!(lower.output_layout.empty_groups.is_empty());
    assert!(lower.output_layout.determined_keys.is_empty());
    assert_eq!(lower.group_by.len(), lower.output_columns.len());
    assert_eq!(lower.output_columns, lower.output_layout.group_key_columns);
    for call in &upper.aggregates {
        assert!(!call.distinct);
        assert!(call.source.logical_parts().is_some());
        assert!(
            !call
                .source
                .binding()
                .aggregate_state_source()
                .unwrap()
                .distinct
        );
    }
    (upper, lower, child.unary_input())
}

#[test]
fn ordinary_updates_keep_output_layout_and_decimal_policy() {
    for group in ["", " GROUP BY region", " GROUP BY price"] {
        let sql = format!(
            "SELECT count(DISTINCT price), sum(DISTINCT price), avg(DISTINCT price) FROM t{group}"
        );
        let (original, _) = rewrite(&sql, false);
        let (before, _) = aggregate(&original);
        let (plan, ctx) = rewrite(&sql, true);
        let (upper, lower, _) = grouped(&plan);
        assert_eq!(upper.output_columns, before.output_columns);
        assert_eq!(upper.output_layout, before.output_layout);
        assert_eq!(upper.group_by.len(), usize::from(!group.is_empty()));
        assert_eq!(
            lower.group_by.len(),
            if group.ends_with("region") { 2 } else { 1 }
        );
        assert_eq!(upper.aggregates.len(), 3);
        for (old, call) in before.aggregates.iter().zip(&upper.aggregates) {
            assert!(old.distinct);
            assert_eq!(old.output_column_id, call.output_column_id);
            assert_eq!(
                call.source.arguments(),
                &lower.group_by[lower.group_by.len() - 1..]
            );
            assert_eq!(
                call.source.binding().decimal_overflow_policy(),
                old.source.binding().decimal_overflow_policy()
            );
            assert!(matches!(
                ctx.scalar_arena().borrow().node(call.source.arguments()[0]),
                ScalarNode::ColumnRef(_)
            ));
        }
        assert!(!SingleDistinctAggregationToGroupBy.matches(aggregate_node(&plan), &ctx));
        assert!(
            !SingleDistinctAggregationToGroupBy.matches(aggregate_node(&plan).unary_input(), &ctx)
        );
    }
}

fn aggregate_node(plan: &OptExpr) -> &OptExpr {
    if matches!(plan.op, Operator::LogicalAggregate(_)) {
        plan
    } else {
        aggregate_node(plan.unary_input())
    }
}

#[test]
fn argument_set_does_not_reorder_or_drop_positions() {
    let (plan, _) = rewrite(
        "SELECT regr_slope(DISTINCT a,b), regr_slope(DISTINCT b,a) FROM t",
        true,
    );
    let (upper, lower, _) = grouped(&plan);
    let [a, b] = lower.group_by[..] else {
        panic!("expected two distinct keys")
    };
    assert_eq!(upper.aggregates[0].source.arguments(), &[a, b]);
    assert_eq!(upper.aggregates[1].source.arguments(), &[b, a]);
    let (plan, _) = rewrite("SELECT regr_slope(DISTINCT a,a) FROM t", true);
    let (upper, lower, _) = grouped(&plan);
    assert_eq!(lower.group_by.len(), 1);
    assert_eq!(
        upper.aggregates[0].source.arguments(),
        &[lower.group_by[0]; 2]
    );
}

#[test]
fn reject_state_inputs_and_individually_selected_channels() {
    let (plan, ctx) = rewrite("SELECT count(DISTINCT x) FROM t", false);
    let (agg, child) = aggregate(&plan);
    let arena = ctx.scalar_arena();
    let arena = arena.borrow();
    assert!(eligible(agg, child, &arena));
    let ScalarNode::ColumnRef(key) = arena.node(agg.aggregates[0].source.arguments()[0]) else {
        panic!("expected an input column");
    };
    let mut staged = agg.clone();
    staged.state_inputs[0] = Some(*key);
    assert!(!eligible(&staged, child, &arena));
    let mut projected = agg.clone();
    projected.aggregates[0]
        .source
        .set_projected_inputs(vec![Some(*key)], vec![], None);
    assert!(!eligible(&projected, child, &arena));
    projected.aggregates[0]
        .source
        .set_projected_inputs(vec![None], vec![], Some(*key));
    assert!(!eligible(&projected, child, &arena));
}

#[test]
fn keep_incompatible_inputs_in_the_original_aggregate() {
    for sql in [
        "SELECT count(DISTINCT x),sum(y) FROM t",
        "SELECT count(DISTINCT x),count(DISTINCT y) FROM t",
        "SELECT count(DISTINCT x) FILTER (WHERE y > 0) FROM t",
        "SELECT array_agg(DISTINCT x ORDER BY x) FROM t",
        "SELECT count(DISTINCT x) FROM t GROUP BY GROUPING SETS ((y),())",
        "SELECT count(DISTINCT x) FROM t GROUP BY json_parse(name)",
        "SELECT count(DISTINCT json_parse(name)) FROM t",
        "SELECT count(DISTINCT deep) FROM metadata_depth GROUP BY json_parse(CAST(id AS VARCHAR))",
    ] {
        let (plan, _) = rewrite(sql, true);
        let (agg, _) = aggregate(&plan);
        assert!(agg.aggregates.iter().any(|call| call.distinct), "{sql}");
    }
}

#[test]
fn nested_json_keys_keep_their_analysis_errors() {
    use crate::analyze_error::AnalyzeErrorKind;
    for (sql, expected) in [
        (
            "SELECT count(DISTINCT x) FROM t GROUP BY ROW(json_parse(name),y)",
            AnalyzeErrorKind::UnsupportedQueryShape,
        ),
        (
            "SELECT count(DISTINCT ROW(x,json_parse(name))) FROM t",
            AnalyzeErrorKind::UnavailableImplementation,
        ),
    ] {
        let query = novarocks_sql_parser::parser::parse_query(sql).unwrap();
        let Err(error) = crate::analyzer::analyze(
            sql_catalog![
                Aggregate, Collection, Json, Numeric, Value, Text, Conversion
            ],
            &query,
            &Input,
            "default",
        ) else {
            panic!("expected an analysis error for {sql}")
        };
        assert_eq!(error.kind(), expected, "{sql}");
    }
}

#[test]
fn pruning_decides_which_calls_contribute_keys() {
    let (plan, _) = rewrite(
        "SELECT n FROM (SELECT count(DISTINCT x) AS n, sum(DISTINCT 10/y) AS unused FROM t) s",
        true,
    );
    let (upper, lower, _) = grouped(&plan);
    assert_eq!(upper.aggregates.len(), 1);
    assert_eq!(lower.group_by.len(), 1);
}
