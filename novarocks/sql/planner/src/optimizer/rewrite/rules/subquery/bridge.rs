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

//! Local bridges between `OptExpr` and `LogicalPlanNode` for subquery rules.
//!
//! The subquery rewrite rules were originally written against `LogicalPlanNode`.
//! This module keeps the test-only reverse bridge used by legacy subquery
//! assertions to materialise `ScalarId` handles back to `TypedExpr`.

use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{
    LogicalAggregateNode, LogicalApplyNode, LogicalExceptNode, LogicalImvDeltaNode,
    LogicalImvVersionNode, LogicalIntersectNode, LogicalJoinNode, LogicalPlanKind, LogicalPlanNode,
    LogicalUnionNode,
};
use crate::planner::optimizer_bridge::scalar::materialize;
use crate::planner::optimizer_bridge::scalar::{
    materialize_aggregate_call, materialize_exprs, materialize_project_items,
    materialize_sort_keys, materialize_window_exprs,
};
use crate::planner::payload::{
    PlanCTEAnchorNode, PlanCTEConsumeNode, PlanCTEProduceNode, PlanFilterNode,
    PlanGenerateSeriesNode, PlanLimitNode, PlanProjectNode, PlanRepeatNode, PlanScanNode,
    PlanSortNode, PlanTableFunctionNode, PlanValuesNode, PlanWindowNode,
};

/// Materialise an `OptExpr` subtree into a `LogicalPlanNode`, converting all
/// `ScalarId` handles back to `TypedExpr` using the arena.
///
/// This covers the operator variants that can appear inside Apply subtrees
/// during the SubqueryRewrite stage.
pub(super) fn opt_expr_to_plan(expr: &OptExpr, arena: &ScalarArena) -> LogicalPlanNode {
    let children: Vec<LogicalPlanNode> = expr
        .children
        .iter()
        .map(|c| opt_expr_to_plan(c, arena))
        .collect();

    let kind = match &expr.op {
        Operator::LogicalSystemTable(op) => LogicalPlanKind::SystemTable(op.clone()),
        Operator::LogicalScan(op) => LogicalPlanKind::scan(PlanScanNode {
            database: op.database.clone(),
            table: op.table.clone(),
            alias: op.alias.clone(),
            columns: op.columns.clone(),
            predicates: materialize_exprs(
                arena,
                &op.predicates,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            required_columns: op.required_columns.clone(),
            mv_rewritten_from: None,
        }),

        Operator::LogicalFilter(op) => LogicalPlanKind::Filter(PlanFilterNode {
            predicate: materialize(
                arena,
                op.predicate,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
        }),

        Operator::LogicalProject(op) => LogicalPlanKind::Project(PlanProjectNode {
            items: materialize_project_items(
                arena,
                &op.items,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            output_qualifier: op.output_qualifier.clone(),
        }),

        Operator::LogicalAggregate(op) => {
            let group_by = materialize_exprs(
                arena,
                &op.group_by,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            let aggregates = op
                .aggregates
                .iter()
                .map(|a| {
                    materialize_aggregate_call(
                        arena,
                        a,
                        &op.output_layout,
                        crate::optimizer::test_optimizer_control(),
                    )
                    .unwrap()
                })
                .collect();
            LogicalPlanKind::Aggregate(LogicalAggregateNode {
                group_by,
                aggregates,
                output_columns: op.output_layout.full_output_columns(),
                already_pushed: false,
                empty_groups: op.output_layout.empty_groups.clone(),
                determined_keys: op.output_layout.determined_keys.clone(),
            })
        }

        Operator::LogicalJoin(op) => LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: op.naa_author.clone().map(|facts| {
                Box::new(facts.map(|id| {
                    materialize(arena, id, crate::optimizer::test_optimizer_control()).unwrap()
                }))
            }),
            join_type: op.join_type,
            condition: op.condition.map(|id| {
                materialize(arena, id, crate::optimizer::test_optimizer_control()).unwrap()
            }),
        }),

        Operator::LogicalSort(op) => {
            let items =
                materialize_sort_keys(arena, &op.items, crate::optimizer::test_optimizer_control())
                    .unwrap();
            let analytic_partition_by = materialize_exprs(
                arena,
                &op.analytic_partition_exprs,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            LogicalPlanKind::Sort(PlanSortNode {
                for_window: !op.analytic_partition_exprs.is_empty(),
                items,
                analytic_partition_by,
                output_columns: vec![],
                offset: None,
                partition_limit: op.partition_limit,
                topn_type: op.topn_type,
                distributed: false,
            })
        }

        Operator::LogicalLimit(op) => LogicalPlanKind::Limit(PlanLimitNode {
            requires_order: op.requires_order,
            limit: op.limit,
            with_ties: op.with_ties,
            offset: op.offset,
        }),

        Operator::LogicalValues(op) => {
            let rows = op
                .rows
                .iter()
                .map(|row| {
                    materialize_exprs(arena, row, crate::optimizer::test_optimizer_control())
                        .unwrap()
                })
                .collect();
            LogicalPlanKind::Values(PlanValuesNode {
                rows,
                columns: op.columns.clone(),
            })
        }

        Operator::LogicalWindow(op) => {
            let window_exprs = materialize_window_exprs(
                arena,
                &op.window_exprs,
                &op.output_columns,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            LogicalPlanKind::Window(PlanWindowNode {
                planning: op.planning.clone(),
                local: None,
                owns_sort: op.owns_sort,
                window_exprs,
                output_columns: op.output_columns.clone(),
            })
        }

        Operator::LogicalAssertOneRow(op) => LogicalPlanKind::AssertOneRow(op.0.clone()),

        Operator::LogicalApply(op) => LogicalPlanKind::apply(LogicalApplyNode {
            kind: op.kind,
            subquery_expr: materialize(
                arena,
                op.subquery_expr,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            output_column: op.output_column.clone(),
            inner_output_column_id: op.inner_output_column_id,
            correlation_column_ids: op.correlation_column_ids.clone(),
            correlation_conjuncts: materialize_exprs(
                arena,
                &op.correlation_conjuncts,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap(),
            residual_predicate: op.residual_predicate.map(|id| {
                materialize(arena, id, crate::optimizer::test_optimizer_control()).unwrap()
            }),
            need_check_max_rows: op.need_check_max_rows,
            use_semi_anti: op.use_semi_anti,
            uncorrelated_outer_predicate_columns: op.uncorrelated_outer_predicate_columns.clone(),
        }),

        Operator::LogicalTableFunction(op) => {
            let args =
                materialize_exprs(arena, &op.args, crate::optimizer::test_optimizer_control())
                    .unwrap();
            LogicalPlanKind::TableFunction(PlanTableFunctionNode {
                function_name: op.function_name.clone(),
                args,
                binding: op.binding.clone(),
                output_columns: op.output_columns.clone(),
                alias: op.alias.clone(),
                ordinality: op.ordinality,
                is_left_join: op.is_left_join,
            })
        }

        Operator::LogicalCTEConsume(op) => LogicalPlanKind::CTEConsume(PlanCTEConsumeNode {
            cte_id: op.cte_id,
            alias: op.alias.clone(),
            output_columns: op.output_columns.clone(),
            producer_column_ids: op.producer_column_ids.clone(),
        }),

        Operator::LogicalCTEAnchor(op) => {
            LogicalPlanKind::CTEAnchor(PlanCTEAnchorNode { cte_id: op.cte_id })
        }

        Operator::LogicalCTEProduce(op) => LogicalPlanKind::CTEProduce(PlanCTEProduceNode {
            cte_id: op.cte_id,
            output_columns: op.output_columns.clone(),
        }),

        Operator::LogicalUnion(op) => LogicalPlanKind::Union(LogicalUnionNode {
            all: op.all,
            output_columns: op.output_columns.clone(),
        }),

        Operator::LogicalIntersect(op) => LogicalPlanKind::Intersect(LogicalIntersectNode {
            all: op.all,
            output_columns: op.output_columns.clone(),
        }),

        Operator::LogicalExcept(op) => LogicalPlanKind::Except(LogicalExceptNode {
            all: op.all,
            output_columns: op.output_columns.clone(),
        }),

        Operator::LogicalGenerateSeries(op) => {
            LogicalPlanKind::GenerateSeries(PlanGenerateSeriesNode {
                start: op.start,
                end: op.end,
                step: op.step,
                column_name: op.column_name.clone(),
                alias: op.alias.clone(),
                output_column_id: op.output_column_id,
            })
        }

        Operator::LogicalRepeat(op) => LogicalPlanKind::Repeat(PlanRepeatNode {
            repeat_column_ref_list: op.repeat_column_ref_list.clone(),
            repeat_column_ref_ids: op.repeat_column_ref_ids.clone(),
            all_rollup_columns: op.all_rollup_columns.clone(),
            all_rollup_column_ids: op.all_rollup_column_ids.clone(),
            grouping_key_aliases: op.grouping_key_aliases.clone(),
            grouping_fn_args: op.grouping_fn_args.clone(),
            grouping_fn_arg_ids: op.grouping_fn_arg_ids.clone(),
            grouping_fn_ids: op.grouping_fn_ids.clone(),
            virtual_tuple_id: None,
        }),

        Operator::LogicalImvDelta(op) => LogicalPlanKind::ImvDelta(LogicalImvDeltaNode {
            is_root: op.is_root,
            action_column: op.action_column,
            branch_scope: op.branch_scope.clone(),
        }),

        Operator::LogicalImvVersion(op) => LogicalPlanKind::ImvVersion(LogicalImvVersionNode {
            version_ref: op.version_ref.clone(),
        }),

        op => panic!(
            "opt_expr_to_plan: unexpected operator variant in Apply subtree: {:?}",
            std::mem::discriminant(op)
        ),
    };

    let mut plan = LogicalPlanNode::new(kind, children, None);
    plan.required_output_columns = expr.required_output_columns.clone();
    plan
}

#[cfg(test)]
mod tests;
