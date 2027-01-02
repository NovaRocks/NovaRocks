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

use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::pipeline::{RewritePipeline, RewriteStage};
use crate::optimizer::rewrite::rules;

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn default_rewrite_phases() -> Vec<RewritePhase> {
    vec![
        RewritePhase::LogicalNormalize,
        RewritePhase::StructuralRewrite,
        RewritePhase::SemanticRewrite,
        RewritePhase::Validation,
    ]
}

pub(crate) fn query_constant_fold_stage() -> RewriteStage {
    RewriteStage::new(
        "ConstantFold",
        RewritePhase::LogicalNormalize,
        rules::fold_constant_rules(),
    )
}

pub(crate) fn inlined_project_pipeline() -> RewritePipeline {
    use rules::predicate_pushdown::push_through_project::PushDownPredicateProject;
    RewritePipeline::from_stages(vec![RewriteStage::new(
        "PredicateThroughInlinedProject",
        RewritePhase::StructuralRewrite,
        vec![Box::new(PushDownPredicateProject)],
    )])
}

pub(crate) fn query_rewrite_pipeline() -> RewritePipeline {
    RewritePipeline::from_stages(vec![
        RewriteStage::new(
            "UnionDistinctNormalize",
            RewritePhase::LogicalNormalize,
            rules::union_distinct_normalize_rules(),
        ),
        // Constant folding must precede every structural rewrite: predicate
        // pushdown's static-predicate extraction only sees a bare literal if
        // `Cast(Literal)` has already collapsed by then.
        query_constant_fold_stage(),
        RewriteStage::new(
            "SubqueryRewrite",
            RewritePhase::StructuralRewrite,
            rules::subquery::subquery_rewrite_rules(),
        ),
        RewriteStage::new(
            "PredicatePushdownPreJoin",
            RewritePhase::StructuralRewrite,
            rules::predicate_pushdown_rules(),
        ),
        // The second pushdown places the conditions of the new join order.
        RewriteStage::new(
            "EliminateCrossJoins",
            RewritePhase::StructuralRewrite,
            vec![Box::new(rules::eliminate_cross_joins::EliminateCrossJoins)],
        ),
        RewriteStage::new(
            "PredicatePushdownPostJoin",
            RewritePhase::StructuralRewrite,
            {
                let mut rules = rules::predicate_pushdown_rules();
                rules.push(Box::new(
                    rules::derive_join_not_null::DeriveJoinNotNullPredicate,
                ));
                rules
            },
        ),
        RewriteStage::new(
            "PredicateMoveAround",
            RewritePhase::StructuralRewrite,
            rules::predicate_move_around_rules(),
        ),
        RewriteStage::new(
            "PredicatePushdownAfterMoveAround",
            RewritePhase::StructuralRewrite,
            rules::predicate_pushdown_rules(),
        ),
        RewriteStage::new(
            "AggregatePushdown",
            RewritePhase::StructuralRewrite,
            rules::aggregate_pushdown::aggregate_pushdown_rules(),
        ),
        RewriteStage::new(
            "TagRequiredColumns",
            RewritePhase::StructuralRewrite,
            vec![Box::new(
                crate::optimizer::rewrite::required_columns::TagRequiredColumns,
            )],
        ),
        RewriteStage::new(
            "ColumnPruning",
            RewritePhase::StructuralRewrite,
            rules::column_pruning_rules(),
        ),
        // Only retained calls may introduce grouping expressions.
        RewriteStage::new(
            "SingleDistinctAggregationToGroupBy",
            RewritePhase::StructuralRewrite,
            vec![Box::new(
                rules::single_distinct_aggregation_to_group_by::SingleDistinctAggregationToGroupBy,
            )],
        ),
        // Only the surviving calls decide the ranking path and its bound.
        RewriteStage::new(
            "RankingWindowPredicatePushdown",
            RewritePhase::StructuralRewrite,
            rules::ranking_window_predicate_pushdown::ranking_window_predicate_pushdown_rules(),
        ),
    ])
    .with_mark_consumers()
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn mv_rewrite_pipeline() -> RewritePipeline {
    RewritePipeline::new(default_rewrite_phases(), Vec::new())
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn is_known_rewrite_rule_name(name: &str) -> bool {
    let query_pipeline = query_rewrite_pipeline();
    let mv_pipeline = mv_rewrite_pipeline();

    query_pipeline
        .rule_names()
        .into_iter()
        .chain(mv_pipeline.rule_names())
        .any(|rule_name| rule_name == name)
}

#[cfg(test)]
mod tests;
