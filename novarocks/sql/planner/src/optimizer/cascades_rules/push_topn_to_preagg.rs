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

use std::collections::{BTreeMap, HashSet};

use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::optimizer::binder::Binding;
use crate::optimizer::cascades_rules::split_aggregate::find_existing_logical_group;
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::{AggStage, LogicalAggregateOp, Operator, TopNOp, TopNPhase};
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::scalar::{ColumnDisplay, ScalarArena, ScalarNode, SortKey};

pub(crate) struct PushDownTopNToPreAgg;

impl Rule for PushDownTopNToPreAgg {
    fn name(&self) -> &str {
        "PushDownTopNToPreAgg"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Transformation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTopN(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalTopN(topn) = &expr.op else {
            return Ok(Vec::new());
        };
        if expr.children.len() != 1 {
            return Ok(Vec::new());
        }

        let Some(global_group) = memo.groups.get(expr.children[0]) else {
            return Ok(Vec::new());
        };
        let mut candidates = Vec::new();
        for global_expr in &global_group.logical_exprs {
            let Operator::LogicalAggregate(global) = &global_expr.op else {
                continue;
            };
            if global_expr.children.len() != 1 {
                continue;
            }
            let local_group_id = global_expr.children[0];
            let Some(local_group) = memo.groups.get(local_group_id) else {
                continue;
            };
            for local_expr in &local_group.logical_exprs {
                let Operator::LogicalAggregate(local) = &local_expr.op else {
                    continue;
                };
                candidates.push((global.clone(), local.clone(), local_group_id));
            }
        }

        let mut results = Vec::new();
        for (global, local, local_group_id) in candidates {
            results.extend(rewrite_topn_preagg(
                topn,
                &global,
                &local,
                local_group_id,
                memo,
                control,
            )?);
        }
        Ok(results)
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::TopN,
            children: vec![Pattern::Op {
                kind: OpKind::Aggregate,
                children: vec![Pattern::Op {
                    kind: OpKind::Aggregate,
                    children: vec![Pattern::Leaf],
                }],
            }],
        }
    }

    fn apply_bound(
        &self,
        binding: &Binding,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        // interior 0 = TopN, 1 = global Aggregate, 2 = local Aggregate.
        let Operator::LogicalTopN(topn) = binding.op(memo, 0).clone() else {
            return Ok(Vec::new());
        };
        let Operator::LogicalAggregate(global) = binding.op(memo, 1).clone() else {
            return Ok(Vec::new());
        };
        let Operator::LogicalAggregate(local) = binding.op(memo, 2).clone() else {
            return Ok(Vec::new());
        };
        let local_group_id = binding.children(1)[0];
        rewrite_topn_preagg(&topn, &global, &local, local_group_id, memo, control)
    }
}

fn rewrite_topn_preagg(
    topn: &TopNOp,
    global: &LogicalAggregateOp,
    local: &LogicalAggregateOp,
    local_group_id: GroupId,
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    // The pruned unit is a group key, which has no peers to keep.
    if topn.phase != TopNPhase::Final || topn.is_split || topn.with_ties {
        return Ok(Vec::new());
    }
    let Some(limit) = topn.limit else {
        return Ok(Vec::new());
    };
    if limit < 0 || topn.offset.unwrap_or(0) != 0 {
        return Ok(Vec::new());
    }
    if global.stage != AggStage::Global || local.stage != AggStage::Local {
        return Ok(Vec::new());
    }
    if !global.is_split || !local.is_split {
        return Ok(Vec::new());
    }
    // Zero-call grouping is deduplication even without a DISTINCT call.
    // Local dedup does not promise task-wide unique rows, so its row budget
    // must remain above the complete grouping.
    if global.aggregates.is_empty() || local.aggregates.is_empty() {
        return Ok(Vec::new());
    }
    // Pruning groups before Final could suppress an error in their combine body.
    if global.aggregates.iter().any(|agg| {
        agg.distinct
            || agg.source.binding().aggregate_semantics()
                == Some(novarocks_functions::AggregateSemantics::Reduce)
    }) || local.aggregates.iter().any(|agg| agg.distinct)
    {
        return Ok(Vec::new());
    }
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::Validate,
    )?;
    let partial_items =
        partial_order_by_for_local_group_by(&topn.items, global, local, &memo.scalars, &mut work)?;
    work.finish()?;
    let Some(partial_items) = partial_items else {
        return Ok(Vec::new());
    };

    let partial_op = Operator::LogicalTopN(TopNOp {
        items: partial_items,
        limit: topn.limit,
        with_ties: false,
        offset: Some(0),
        phase: TopNPhase::Partial,
        // This partial TopN is introduced as one half of this pre-aggregate
        // pruning shape. Current property derivation ignores `is_split` for
        // Partial nodes, but keeping the marker explicit makes the intent
        // visible to later TopN rules.
        is_split: true,
    });
    let partial_children = vec![local_group_id];
    let partial_group_id = find_existing_logical_group(memo, &partial_op, &partial_children)
        .unwrap_or_else(|| {
            let partial_id = memo.next_expr_id();
            memo.new_group(MExpr {
                id: partial_id,
                op: partial_op,
                children: partial_children,
            })
        });

    let new_global_op = Operator::LogicalAggregate(global.clone());
    let new_global_children = vec![partial_group_id];
    let new_global_group_id =
        find_existing_logical_group(memo, &new_global_op, &new_global_children).unwrap_or_else(
            || {
                let global_id = memo.next_expr_id();
                memo.new_group(MExpr {
                    id: global_id,
                    op: new_global_op,
                    children: new_global_children,
                })
            },
        );

    Ok(vec![NewExpr {
        op: Operator::LogicalTopN(topn.clone()),
        children: vec![new_global_group_id],
    }])
}

fn partial_order_by_for_local_group_by(
    items: &[SortKey],
    global: &LogicalAggregateOp,
    local: &LogicalAggregateOp,
    arena: &ScalarArena,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<Option<Vec<SortKey>>, crate::compiler::SqlCompileError> {
    if items.is_empty()
        || items.len() != global.group_by.len()
        || items.len() != local.group_by.len()
    {
        return Ok(None);
    }

    let Some(local_outputs) = group_key_outputs(local) else {
        return Ok(None);
    };
    let Some(global_outputs) = group_key_outputs(global) else {
        return Ok(None);
    };

    // A global key may reference any local key. Consume each identity once
    // so two different aliases of one key cannot hide a missing key.
    let mut local_keys = BTreeMap::new();
    let mut original_keys = HashSet::new();
    for (output, &expr) in local_outputs.iter().zip(&local.group_by) {
        work.step()?;
        if !original_keys.insert(expr)
            || local_keys.insert(output.column_id, output).is_some()
            || !novarocks_physical_plan::grouped_state_topn_key_supported(
                novarocks_scalar_types::OrderedComparisonAlgorithm::ScalarOrderV1,
                &output.value_type,
            )
            || !arena
                .value_type(expr)
                .exactly_equals_observed::<novarocks_functions::ConstantError>(
                    &output.value_type,
                    || work.step().map_err(Into::into),
                )?
        {
            return Ok(None);
        }
    }
    let mut global_keys = BTreeMap::new();
    for (output, &expr) in global_outputs.iter().zip(&global.group_by) {
        work.step()?;
        let ScalarNode::ColumnRef(id) = arena.node(expr) else {
            return Ok(None);
        };
        let Some(input) = local_keys.remove(id) else {
            return Ok(None);
        };
        if !arena
            .value_type(expr)
            .exactly_equals_observed::<novarocks_functions::ConstantError>(
                &input.value_type,
                || work.step().map_err(Into::into),
            )?
            || !output
                .value_type
                .exactly_equals_observed::<novarocks_functions::ConstantError>(
                    &input.value_type,
                    || work.step().map_err(Into::into),
                )?
            || global_keys
                .insert(output.column_id, (expr, input))
                .is_some()
        {
            return Ok(None);
        }
    }

    let mut remapped = Vec::with_capacity(items.len());
    for item in items {
        work.step()?;
        let ScalarNode::ColumnRef(id) = arena.node(item.expr) else {
            return Ok(None);
        };
        let Some((expr, input)) = global_keys.remove(id) else {
            return Ok(None);
        };
        if !arena
            .value_type(item.expr)
            .exactly_equals_observed::<novarocks_functions::ConstantError>(
                &input.value_type,
                || work.step().map_err(Into::into),
            )?
        {
            return Ok(None);
        }
        remapped.push(SortKey {
            expr,
            asc: item.asc,
            nulls_first: item.nulls_first,
            display: Some(ColumnDisplay::new(None, input.name.clone())),
        });
    }
    Ok(Some(remapped))
}

fn group_key_outputs(agg: &LogicalAggregateOp) -> Option<&[OutputColumn]> {
    if agg.output_layout.group_key_columns.len() != agg.group_by.len() {
        return None;
    }
    if agg
        .output_layout
        .group_key_columns
        .iter()
        .any(|column| column.column_id == ColumnId::UNSET)
    {
        return None;
    }
    Some(&agg.output_layout.group_key_columns)
}

#[cfg(test)]
mod tests;
