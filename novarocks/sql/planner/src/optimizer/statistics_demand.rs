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

//! Necessary conditions for cost and placement choices before scalar lowering.
//! A possible choice survives until its owner can evaluate the actual keys,
//! effects and costs. A single implementation's cost is not a consumer.

use std::collections::{BTreeSet, HashMap};

use crate::common::{CteId, JoinKind};
use crate::planner::logical::{LogicalAggregateNode, LogicalPlanKind as Kind, LogicalPlanNode};
use crate::planner::payload::AggregateCall;
use crate::planner::physical::runtime_filter_placement::RuntimeFilterPlacementConfig;

use super::cascades_rules::{
    implement, join_commutativity, mv_rewrite, push_topn_through_join, push_topn_to_preagg,
    split_aggregate, split_distinct_agg, split_top_n, topn_compactness,
};
use super::cte_rewrite::shared_producer;
use super::options::{
    JoinReorderingStrategy, OptimizerOptions, OptimizerWorkerCount, SessionOptimizerSettings,
};
use super::rewrite::required_columns::TagRequiredColumns;
use super::rewrite::rule::LogicalRewriteRule;
use super::rewrite::rules::aggregate_pushdown;
use super::rewrite::rules::column_pruning::prune_aggregate::PruneAggregateColumns;
use super::rewrite::rules::single_distinct_aggregation_to_group_by::{
    SingleDistinctAggregationToGroupBy, accepts_source,
};
use super::rule::Rule;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Reason {
    Statement,
    ConnectorJoin,
    JoinOrder,
    Distribution,
    BuildSide,
    RuntimeFilter,
    AggregatePushdown,
    AggregateStages,
    Distinct,
    TopN,
    SharedProducer,
    MaterializedView,
}

pub(crate) struct Choices {
    options: OptimizerOptions,
    filters: RuntimeFilterPlacementConfig,
    pub(crate) mv_rewrite: bool,
}

impl Choices {
    pub(crate) fn new(settings: &SessionOptimizerSettings, workers: OptimizerWorkerCount) -> Self {
        let options = OptimizerOptions::from_session(settings, workers);
        Self {
            mv_rewrite: settings.mv_rewrite_enabled() && options.is_enabled(mv_rewrite::RULE_NAME),
            options,
            filters: RuntimeFilterPlacementConfig::from_session(settings),
        }
    }

    pub(crate) fn inputs(&self, node: &LogicalPlanNode, child_join: bool) -> BTreeSet<Reason> {
        let mut reasons = BTreeSet::new();
        let enabled = |name| self.options.is_enabled(name);
        match &node.kind {
            Kind::Join(join) => {
                let kind = join.join_type;
                if (enabled(join_commutativity::JoinCommutativity.name())
                    && join_commutativity::can_commute(kind))
                    || (self.options.join_reordering_strategy == JoinReorderingStrategy::Automatic
                        && matches!(kind, JoinKind::Inner | JoinKind::Cross)
                        && child_join)
                {
                    reasons.insert(Reason::JoinOrder);
                }
                if enabled(implement::JoinToHashJoin.name()) {
                    if super::search::may_choose_distribution(
                        kind,
                        self.options.cost_options.join_distribution_type,
                    ) {
                        reasons.insert(Reason::Distribution);
                    }
                    // A filter that consumes the mark of a subquery join turns
                    // it into a semi or anti join before the Memo search.
                    let consumed: &[JoinKind] = match kind {
                        JoinKind::LeftMark { .. } => &[JoinKind::LeftSemi, JoinKind::LeftAnti],
                        _ => &[],
                    };
                    for &kind in std::iter::once(&kind).chain(consumed) {
                        let preserved = super::operator::preserved_hash_join_build_side(kind)
                            .filter(|_| {
                                enabled(implement::CHOOSE_BUILD_SIDE)
                                    && super::search::may_choose_build_side(
                                        self.options.cost_options.join_distribution_type,
                                    )
                            });
                        if preserved.is_some() {
                            reasons.insert(Reason::BuildSide);
                        }
                        if super::operator::default_hash_join_build_side(kind)
                            .into_iter()
                            .chain(preserved)
                            .any(|side| self.filters.may_place_for_join(kind, side.planned()))
                        {
                            reasons.insert(Reason::RuntimeFilter);
                        }
                    }
                }
            }
            Kind::Aggregate(agg) => {
                if enabled(aggregate_pushdown::AggregatePushdownRule.name())
                    && aggregate_pushdown::collector::may_push(agg)
                    && child_join
                {
                    reasons.insert(Reason::AggregatePushdown);
                }
                // The Memo suppresses the single implementation of pure
                // deduplication whenever a staged implementation is present.
                if !super::pure_group_dedup(agg.group_by.len(), agg.aggregates.len())
                    && enabled(implement::AggToHashAgg.name())
                {
                    // Column pruning runs after pushdown but before Memo splits.
                    // A split can become eligible with just one retained
                    // call, even if an unused ordered call forbids staging now.
                    let prune =
                        enabled(TagRequiredColumns.name()) && enabled(PruneAggregateColumns.name());
                    let may_stage = |accept: fn(&[AggregateCall]) -> bool| {
                        let calls = &agg.aggregates;
                        if prune {
                            calls.iter().any(|call| accept(std::slice::from_ref(call)))
                        } else {
                            !calls.is_empty() && accept(calls)
                        }
                    };
                    if enabled(split_aggregate::SplitAggregateRule.name())
                        && (may_stage(|calls| calls.iter().all(crate::agg_mergeability::may_merge))
                            || (enabled(SingleDistinctAggregationToGroupBy.name())
                                && may_group_distinct(agg, &node.children)
                                && may_stage(|calls| calls.iter().all(may_stage_after_grouping))))
                    {
                        reasons.insert(Reason::AggregateStages);
                    }
                    if agg.empty_groups.is_empty()
                        && enabled(split_distinct_agg::SplitDistinctAgg.name())
                        && may_stage(split_distinct_agg::may_split)
                    {
                        reasons.insert(Reason::Distinct);
                    }
                }
            }
            Kind::Limit(limit) => {
                if let [child] = node.children.as_slice()
                    && let Kind::Sort(sort) = &child.kind
                    && self
                        .options
                        .order_policy()
                        .can_convert(limit.limit, sort.partition_limit)
                    && let [input] = child.children.as_slice()
                    && self.topn_alternative(input, limit.limit, limit.offset)
                {
                    reasons.insert(Reason::TopN);
                }
            }
            Kind::ContentApply(_) => {
                reasons.insert(Reason::Statement);
            }
            _ => {}
        }
        reasons
    }

    fn topn_alternative(
        &self,
        input: &LogicalPlanNode,
        limit: Option<i64>,
        offset: Option<i64>,
    ) -> bool {
        let enabled = |name| self.options.is_enabled(name);
        // Ordinary split and unsplit requests on the same input do the
        // same work. Neither warrants an additional statistics read.
        let prefix = split_top_n::split_window(limit, offset).is_some();
        match &input.kind {
            Kind::Project(_) => enabled(topn_compactness::PushTopNThroughProject.name()),
            Kind::Union(union) => {
                prefix && union.all && enabled(topn_compactness::PushTopNThroughSetOp.name())
            }
            Kind::Aggregate(agg) => {
                !agg.aggregates.is_empty()
                    && offset.unwrap_or(0) == 0
                    && enabled(push_topn_to_preagg::PushDownTopNToPreAgg.name())
                    && enabled(split_aggregate::SplitAggregateRule.name())
            }
            Kind::Join(join) => {
                prefix
                    && offset.unwrap_or(0) == 0
                    && join.join_type == JoinKind::LeftOuter
                    && enabled(push_topn_through_join::PushTopNThroughJoin.name())
            }
            Kind::Limit(_) => enabled(topn_compactness::MergeConsecutiveTopN.name()),
            Kind::Sort(_) => enabled(topn_compactness::RemoveRedundantSortUnderTopN.name()),
            Kind::CTEConsume(_) => enabled(topn_compactness::PushTopNThroughProject.name()),
            _ => false,
        }
    }
}

// Only the upper aggregate can have a choice. Matching the actual
// argument sets belongs to scalar rewriting, after pruning.
fn may_group_distinct(agg: &LogicalAggregateNode, children: &[LogicalPlanNode]) -> bool {
    agg.empty_groups.is_empty()
        && !matches!(children, [child] if matches!(child.kind, Kind::Repeat(_)))
        && !agg
            .group_by
            .iter()
            .any(|key| key.value_type.value_type().contains_json_leaf())
}

fn may_stage_after_grouping(call: &AggregateCall) -> bool {
    call.distinct
        && accepts_source(&call.source)
        && !call
            .source
            .arguments()
            .iter()
            .any(|arg| arg.value_type.value_type().contains_json_leaf())
        && crate::agg_mergeability::may_merge_after_grouping(call)
}

// Predicates, aliases and inlined CTEs can disappear before structural rewrites.
pub(crate) fn may_expose_join(
    kind: &Kind,
    child_join: bool,
    counts: &HashMap<CteId, usize>,
) -> bool {
    match kind {
        Kind::Filter(_) | Kind::Project(_) | Kind::CTEProduce(_) => child_join,
        Kind::CTEAnchor(anchor) => {
            child_join && !shared_producer(counts.get(&anchor.cte_id).copied().unwrap_or_default())
        }
        Kind::CTEConsume(consume) => child_join && !shared_producer(counts[&consume.cte_id]),
        Kind::Join(_) => true,
        _ => false,
    }
}
