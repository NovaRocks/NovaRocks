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

//! Extract the best optimizer physical operator tree from the Memo after top-down search.
//!
//! Walks the winner map starting from the root group with the required
//! physical properties, recursively building an `OptimizedOperatorNode` tree.

use std::collections::HashMap;

use super::memo::{GroupId, Memo};
use super::operator::{
    JoinDistribution, Operator, PhysicalDistributionOp, PhysicalHashJoinEqCondition, ProjectOp,
    SortOp,
};
use super::optimized_tree::{
    JoinExecutionDistribution, OptimizedOperatorNode, OptimizerExplainStats, PlanExecutionProps,
};
use super::property::{OrderingSpec, PhysicalPropertySet};
use super::search::{EnforcerKind, Winner};
use crate::common::OutputColumn;
use crate::compiler::SqlCompileError;
use crate::optimizer::scalar::{ScalarArena, ScalarNode, SortKey};
use crate::optimizer::statistics::{CostEstimate, KnownCosts, SelectedEstimate};
use novarocks_scalar_types::{CompilePhase, PureCompileControl};

/// Extract the best optimizer physical operator tree from the Memo.
///
/// Walks the winner map starting from `root_group` with `required` properties.
/// Extract the physical expression with its recorded children, then apply
/// each enforcement step in the order priced by search.
pub(crate) fn extract_best(
    memo: &mut Memo,
    root_group: GroupId,
    required: &PhysicalPropertySet,
    winners: &HashMap<(GroupId, PhysicalPropertySet), Winner>,
    control: &dyn PureCompileControl,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    extract_group(memo, root_group, required, winners, true, control)
}

// Follow the selected partial child, including the exact property request.
// Only the single-stage expression with the same input and calls is eligible.
fn split_origin(
    memo: &Memo,
    group: GroupId,
    expr: &super::memo::MExpr,
    winner: &Winner,
    winners: &HashMap<(GroupId, PhysicalPropertySet), Winner>,
) -> Option<Box<Operator>> {
    use super::operator::{AggMode, AggStage, TopNPhase};
    if !matches!(&expr.op,Operator::PhysicalHashAggregate(a) if a.mode==AggMode::Global)
        && !matches!(&expr.op,Operator::PhysicalTopN(t) if t.is_split)
    {
        return None;
    }
    let [partial_group] = expr.children.as_slice() else {
        return None;
    };
    let [required] = winner.child_props.as_slice() else {
        return None;
    };
    let selected = winners.get(&(*partial_group, required.clone()))?;
    let part = memo.groups[*partial_group]
        .physical_exprs
        .get(selected.expr_index)?;
    let mut matches = memo.groups[group].logical_exprs.iter().filter(|whole| {
        if whole.children != part.children {
            return false;
        }
        match (&expr.op, &part.op, &whole.op) {
            (
                Operator::PhysicalHashAggregate(final_op),
                Operator::PhysicalHashAggregate(local),
                Operator::LogicalAggregate(full),
            ) => {
                local.mode == AggMode::Local
                    && full.stage == AggStage::Single
                    && local.group_by == full.group_by
                    && local.aggregates == full.aggregates
                    && final_op.aggregates == full.aggregates
                    && final_op.output_columns == full.output_columns
                    && local.output_layout.empty_groups == full.output_layout.empty_groups
            }
            (
                Operator::PhysicalTopN(final_op),
                Operator::PhysicalTopN(local),
                Operator::LogicalTopN(full),
            ) => {
                local.phase == TopNPhase::Partial
                    && !full.is_split
                    && full.phase == TopNPhase::Final
                    && local.items == full.items
                    && full.items == final_op.items
                    && full.limit == final_op.limit
                    && full.offset == final_op.offset
                    && full.with_ties == final_op.with_ties
            }
            _ => false,
        }
    });
    let matched = matches.next()?;
    matches
        .next()
        .is_none()
        .then(|| Box::new(matched.op.clone()))
}

fn extract_group(
    memo: &mut Memo,
    root_group: GroupId,
    required: &PhysicalPropertySet,
    winners: &HashMap<(GroupId, PhysicalPropertySet), Winner>,
    is_root: bool,
    control: &dyn PureCompileControl,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    let cache_key = (root_group, required.clone());
    let winner = winners.get(&cache_key).ok_or_else(|| {
        format!(
            "no winner for group {} with props {:?}",
            root_group, required
        )
    })?;

    if winner.total_cost.is_infinite() {
        return Err(format!(
            "no feasible plan for group {} with props {:?}",
            root_group, required
        )
        .into());
    }

    let (group_stats, output_columns, expr) = {
        let group = &memo.groups[root_group];
        let logical_props = group.logical_props.as_ref().ok_or_else(|| {
            format!(
                "optimizer extraction invariant violated: group {} has no logical properties",
                root_group
            )
        })?;
        let group_stats = logical_props.statistics();
        let output_columns = logical_props.output_columns.clone();

        // Extract the underlying physical expression (the winner's expr_index).
        // After G3, the new search loop optimises children with `child_reqs` derived
        // from (op, required) directly — i.e. there is no separate cached winner
        // for (group, provided). The enforcer, if present, simply wraps this node.
        let expr = group
            .physical_exprs
            .get(winner.expr_index)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "winner expr_index {} out of bounds for group {} (has {} physical exprs)",
                    winner.expr_index,
                    root_group,
                    group.physical_exprs.len()
                )
            })?;
        (group_stats, output_columns, expr)
    };

    let child_reqs = winner.child_props.clone();
    if child_reqs.len() != expr.children.len() {
        return Err(format!(
            "winner child_props arity mismatch for group {} expr_index {}: expected {}, got {}",
            root_group,
            winner.expr_index,
            expr.children.len(),
            child_reqs.len()
        )
        .into());
    }

    // Recursively extract children.
    let mut children = Vec::with_capacity(expr.children.len());
    for (i, &child_group_id) in expr.children.iter().enumerate() {
        let child_req = child_reqs[i].clone();
        let child_node = extract_group(memo, child_group_id, &child_req, winners, false, control)?;
        children.push(child_node);
    }

    let mut op = match &expr.op {
        Operator::PhysicalCTEAnchor(op) => Operator::PhysicalCTEAnchor(op.clone()),
        other => other.clone(),
    };
    let join_distribution = if matches!(op, Operator::PhysicalHashJoin(_)) {
        crate::optimizer::derive::hash_join::join_execution_distribution_for_alternative(
            &winner.alt_kind,
        )
    } else {
        None
    };
    if let (Operator::PhysicalHashJoin(join), Some(distribution)) = (&mut op, join_distribution) {
        join.distribution = match distribution {
            JoinExecutionDistribution::Broadcast => JoinDistribution::Broadcast,
            JoinExecutionDistribution::Partitioned => {
                bind_partitioned_keys(
                    &mut memo.scalars,
                    join.condition.partition_keys_mut(),
                    winner,
                    &children,
                    control,
                )?;
                JoinDistribution::Shuffle
            }
            JoinExecutionDistribution::Colocate => JoinDistribution::Colocate,
            JoinExecutionDistribution::Singleton => JoinDistribution::Singleton,
        };
    }
    let output_columns =
        output_columns_for_physical_expr(&op, &memo.scalars, output_columns, &children)?;
    let inner_output_property = winner
        .enforcers
        .first()
        .map(|enforcer| enforcer.child_props.clone())
        .unwrap_or_else(|| winner.output.clone());

    let is_inner_join = match &op {
        Operator::PhysicalHashJoin(join) => join.join_type == crate::analysis::JoinKind::Inner,
        Operator::PhysicalNestLoopJoin(join) => join.join_type == crate::analysis::JoinKind::Inner,
        _ => false,
    };
    // The root of a region can also hold a projection or a filter.
    let reorder_cost = (is_inner_join
        && memo.reordered_joins.contains(&root_group)
        && group_stats.rows_known()
        && winner.operator_cumulative_cost.known == KnownCosts::ALL)
        .then(|| winner.operator_cumulative_cost.clone());

    let split_origin = split_origin(memo, root_group, &expr, winner, winners);
    let mut inner_node = OptimizedOperatorNode {
        op,
        children,
        stats: group_stats.clone(),
        explain_stats: OptimizerExplainStats {
            cost_estimate: Some(winner.operator_cost_estimate.clone()),
            reorder_cost,
            ..Default::default()
        },
        output_columns: output_columns.clone(),
        execution_props: PlanExecutionProps {
            order_policy: memo.order_policy,
            output_property: inner_output_property.clone(),
            required_property: required.clone(),
            child_output_properties: winner.child_outputs.clone(),
            join_distribution,
            enforcer: false,
            split_origin,
            scalar_arena: None,
        },
    };

    if matches!(
        inner_node.op,
        Operator::PhysicalScan(_) | Operator::PhysicalSystemTable(_)
    ) {
        inner_node.explain_stats.estimate_facts.scan =
            Some(std::sync::Arc::new(SelectedEstimate::freeze(
                &group_stats,
                &winner.operator_cumulative_cost,
                inner_node.children.is_empty(),
            )));
    }

    for (index, step) in winner.enforcers.iter().enumerate() {
        let output = winner
            .enforcers
            .get(index + 1)
            .map_or_else(|| winner.output.clone(), |next| next.child_props.clone());
        inner_node = enforce(
            inner_node,
            &step.kind,
            output,
            step.cost_estimate.clone(),
            &mut memo.scalars,
            control,
        )?;
    }

    if is_root {
        // The winning cost already includes each chosen enforcement step.
        inner_node.explain_stats.estimate_facts.root =
            Some(std::sync::Arc::new(SelectedEstimate::freeze(
                &group_stats,
                &winner.cost_estimate,
                inner_node.children.is_empty(),
            )));
    }
    Ok(inner_node)
}

/// Puts one selected enforcement step on top of `child`.
pub(crate) fn enforce(
    child: OptimizedOperatorNode,
    step: &EnforcerKind,
    output_property: PhysicalPropertySet,
    cost: CostEstimate,
    scalars: &mut ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    let op = match step {
        EnforcerKind::Distribution(spec) => {
            Operator::PhysicalDistribution(PhysicalDistributionOp { spec: spec.clone() })
        }
        EnforcerKind::Sort(ordering) => Operator::PhysicalSort(SortOp {
            items: ordering_spec_to_sort_keys(scalars, ordering, &child.output_columns, control)?,
            analytic_partition_exprs: Vec::new(),
            partition_limit: None,
            topn_type: None,
        }),
    };
    let input = &child.execution_props;
    Ok(OptimizedOperatorNode {
        op,
        stats: child.stats.clone(),
        explain_stats: OptimizerExplainStats {
            cost_estimate: Some(cost),
            ..Default::default()
        },
        output_columns: child.output_columns.clone(),
        execution_props: PlanExecutionProps {
            order_policy: input.order_policy,
            enforcer: true,
            child_output_properties: vec![input.output_property.clone()],
            output_property,
            required_property: input.required_property.clone(),
            ..Default::default()
        },
        children: vec![child],
    })
}

fn output_columns_for_physical_expr(
    op: &Operator,
    scalars: &ScalarArena,
    group_output_columns: Vec<OutputColumn>,
    children: &[OptimizedOperatorNode],
) -> Result<Vec<OutputColumn>, String> {
    match op {
        Operator::PhysicalScan(scan) => scan.output_columns(),
        Operator::PhysicalProject(project) => {
            project_output_columns(project, scalars, &group_output_columns, children)
        }
        Operator::PhysicalHashJoin(join) => {
            join_output_columns(join.join_type, children, &group_output_columns)
        }
        Operator::PhysicalNestLoopJoin(join) => {
            join_output_columns(join.join_type, children, &group_output_columns)
        }
        // An operator that emits its input unchanged emits exactly what its
        // child produces, which is not the same list as the logical group's:
        // the group describes the columns the group has, while a scan under
        // it may be pruned to the ones something actually reads. Reading the
        // group here let a pushed-down TopN claim its scan's pruned-away
        // columns, and the join above it then demanded producers that no
        // longer existed.
        Operator::PhysicalFilter(_)
        | Operator::PhysicalSort(_)
        | Operator::PhysicalLimit(_)
        | Operator::PhysicalTopN(_)
        | Operator::PhysicalAssertOneRow(_) => passthrough_output_columns(op, children),
        _ => Ok(group_output_columns),
    }
}

fn passthrough_output_columns(
    op: &Operator,
    children: &[OptimizedOperatorNode],
) -> Result<Vec<OutputColumn>, String> {
    let [child] = children else {
        return Err(format!(
            "optimizer extraction requires one exact input occurrence map for {op:?}, got {}",
            children.len()
        ));
    };
    Ok(child.output_columns.clone())
}

fn join_output_columns(
    join_type: crate::analysis::JoinKind,
    children: &[OptimizedOperatorNode],
    requested: &[OutputColumn],
) -> Result<Vec<OutputColumn>, String> {
    let [left, right] = children else {
        return Err(format!(
            "optimizer extraction requires two exact join input occurrence maps, got {}",
            children.len()
        ));
    };
    if matches!(join_type, crate::analysis::JoinKind::LeftMark { .. }) {
        return Ok(super::stats::widen_for_join_kind(
            join_type,
            left.output_columns.clone(),
            vec![],
        ));
    }
    if requested.is_empty() {
        return Ok(Vec::new());
    }
    // The group owns the order. Bind each occurrence to its actual producer
    // after null extension, even when search has commuted the inputs.
    let available = super::stats::widen_for_join_kind(
        join_type,
        left.output_columns.clone(),
        right.output_columns.clone(),
    );
    let mut by_id = HashMap::new();
    for column in available.into_iter().rev() {
        by_id
            .entry(column.column_id)
            .or_insert_with(Vec::new)
            .push(column);
    }
    requested.iter().enumerate().map(|(ordinal, column)| {
        by_id.get_mut(&column.column_id).and_then(Vec::pop).ok_or_else(|| format!(
            "optimizer join output occurrence {ordinal} for ColumnId({}) has no producer", column.column_id.0
        ))
    }).collect()
}

fn project_output_columns(
    project: &ProjectOp,
    scalars: &ScalarArena,
    group_output_columns: &[OutputColumn],
    children: &[OptimizedOperatorNode],
) -> Result<Vec<OutputColumn>, String> {
    project
        .items
        .iter()
        .enumerate()
        .map(|(ordinal, item)| {
            let mut matches = group_output_columns
                .iter()
                .filter(|column| column.column_id == item.output_column_id);
            let inherited = matches.next();
            // Pass-through projections retain their value id, so `name,
            // name AS path` legitimately has two occurrences of one id.
            // Their display names may differ; their value metadata must not.
            if let Some(inherited) = inherited
                && matches.any(|column| !same_value_metadata(column, inherited))
            {
                return Err(format!(
                    "optimizer extraction project output occurrence {ordinal} for ColumnId({}) is ambiguous in logical output metadata",
                    item.output_column_id.0
                ));
            }
            let source_internal = match scalars.node(item.expr) {
                ScalarNode::ColumnRef(source_id) => {
                    let mut sources = children
                        .iter()
                        .flat_map(|child| child.output_columns.iter())
                        .filter(|column| column.column_id == *source_id);
                    let source = sources.next();
                    if let Some(source) = source
                        && sources.any(|column| !same_value_metadata(column, source))
                    {
                        return Err(format!(
                            "optimizer extraction project output occurrence {ordinal} has ambiguous source ColumnId({})",
                            source_id.0
                        ));
                    }
                    source.map(|column| column.is_internal)
                }
                _ => None,
            };
            Ok(OutputColumn {
                column_id: item.output_column_id,
                name: item.output_name.clone(),
                value_type: scalars.value_type(item.expr).clone(),

                is_internal: inherited
                    .map(|column| column.is_internal)
                    .or(source_internal)
                    .unwrap_or(false),
            })
        })
        .collect()
}

fn same_value_metadata(left: &OutputColumn, right: &OutputColumn) -> bool {
    left.value_type.data_type() == right.value_type.data_type()
        && left.value_type.nullable() == right.value_type.nullable()
        && left.is_internal == right.is_internal
}

/// Apply the exact comparison order and actual operands priced in search.
/// Only the extracted copy is mutated.
fn bind_partitioned_keys(
    arena: &mut ScalarArena,
    keys: &mut [PhysicalHashJoinEqCondition],
    winner: &Winner,
    children: &[OptimizedOperatorNode],
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    use super::derive::scalar_expr_to_column_id;

    let original = keys.to_vec();
    for (i, key) in keys.iter_mut().enumerate() {
        control.checkpoint(CompilePhase::Validate, 1)?;
        let binding = &winner.partition_keys[i];
        *key = original[binding.comparison].clone();
        for (side, operand) in [&mut key.left, &mut key.right].into_iter().enumerate() {
            let id = binding.columns[side];
            if scalar_expr_to_column_id(arena, *operand) == Some(id) {
                continue;
            }
            let column = children[side]
                .output_columns
                .iter()
                .find(|col| col.column_id == id)
                .ok_or_else(|| {
                    format!("Partition key {i} column {id:?} is missing from join input {side}")
                })?;
            *operand = arena.intern_observed(
                ScalarNode::ColumnRef(id),
                column.value_type.clone(),
                control,
            )?;
        }
    }
    Ok(())
}

/// Convert an `OrderingSpec` to scalar sort keys for the enforcer PhysicalSort node.
pub(crate) fn ordering_spec_to_sort_keys(
    arena: &mut ScalarArena,
    ordering: &OrderingSpec,
    child_outputs: &[OutputColumn],
    control: &dyn PureCompileControl,
) -> Result<Vec<SortKey>, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    match ordering {
        OrderingSpec::Any => Ok(Vec::new()),
        OrderingSpec::Required(sort_keys) => sort_keys
            .iter()
            .enumerate()
            .map(|(ordinal, sk)| -> Result<SortKey, SqlCompileError> {
                let mut matches = child_outputs
                    .iter()
                    .filter(|column| column.column_id == sk.column);
                let column = matches.next().ok_or_else(|| {
                    format!(
                        "sort enforcer key occurrence {ordinal} ColumnId({}) is absent from the exact child output map",
                        sk.column.0
                    )
                })?;
                if matches.next().is_some() {
                    return Err(format!(
                        "sort enforcer key occurrence {ordinal} ColumnId({}) is ambiguous in the exact child output map",
                        sk.column.0
                    ).into());
                }
                Ok(SortKey {
                    expr: arena.intern_observed(
                        ScalarNode::ColumnRef(sk.column),
                        column.value_type.clone(),
                        control,
                    )?,
                    asc: sk.asc,
                    nulls_first: sk.nulls_first,
                    display: None,
                })
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests;
