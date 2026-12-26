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
use crate::optimizer::statistics::KnownCosts;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};

/// Extract the best optimizer physical operator tree from the Memo.
///
/// Walks the winner map starting from `root_group` with `required` properties.
/// For each winner, if it has an enforcer, an enforcer OptimizedOperatorNode is
/// created wrapping the recursive extraction with the enforcer's child props.
/// Otherwise, the winner's physical expression is used directly with children
/// extracted according to the child properties recorded by search.
pub(crate) fn extract_best(
    memo: &mut Memo,
    root_group: GroupId,
    required: &PhysicalPropertySet,
    winners: &HashMap<(GroupId, PhysicalPropertySet), Winner>,
    control: &dyn PureCompileControl,
) -> Result<OptimizedOperatorNode, SqlCompileError> {
    extract_group(memo, root_group, required, winners, control, false, 0)
}

fn extract_group(
    memo: &mut Memo,
    root_group: GroupId,
    required: &PhysicalPropertySet,
    winners: &HashMap<(GroupId, PhysicalPropertySet), Winner>,
    control: &dyn PureCompileControl,
    join_key_project: bool,
    window_partition_len: usize,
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
        let projects_keys = matches!(&expr.op, Operator::PhysicalHashJoin(join)
        if join.condition.keys().iter().any(|key| match i {
            0 => key.facts.private_left.is_some(),
            1 => key.facts.private_right.is_some(),
            _ => false,
        }));
        let child_node = extract_group(
            memo,
            child_group_id,
            &child_req,
            winners,
            control,
            projects_keys,
            match &expr.op {
                Operator::PhysicalWindow(window) => window
                    .window_exprs
                    .first()
                    .map_or(0, |call| call.partition_by.len()),
                _ => 0,
            },
        )?;
        children.push(child_node);
    }

    let mut op = match &expr.op {
        Operator::PhysicalCTEAnchor(op) => Operator::PhysicalCTEAnchor(op.clone()),
        other => other.clone(),
    };
    if join_key_project {
        // Join implementation appends private keys to a pass-through of the
        // logical input. Only the winner knows which input columns survived
        // pruning. Never discard a key expression or repair a user projection.
        let (Operator::PhysicalProject(project), [input]) = (&mut op, children.as_slice()) else {
            return Err(
                "Private hash keys require a projection on the original join input"
                    .to_owned()
                    .into(),
            );
        };
        let produced = input
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect::<std::collections::HashSet<_>>();
        project.items.retain(|item| {
            !matches!(memo.scalars.node(item.expr), ScalarNode::ColumnRef(id)
                if *id == item.output_column_id && !produced.contains(id))
        });
    }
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
                    join.condition.keys_mut(),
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

    let mut inner_node = OptimizedOperatorNode {
        op,
        children,
        stats: group_stats.clone(),
        explain_stats: OptimizerExplainStats {
            cost_estimate: Some(winner.operator_cost_estimate.clone()),
            reorder_cost,
        },
        output_columns: output_columns.clone(),
        execution_props: PlanExecutionProps {
            output_property: inner_output_property.clone(),
            child_output_properties: winner.child_outputs.clone(),
            join_distribution,
            scalar_arena: None,
        },
    };

    for (index, enforcer_info) in winner.enforcers.iter().enumerate() {
        let enforcer_op = match &enforcer_info.kind {
            EnforcerKind::Distribution(spec) => {
                Operator::PhysicalDistribution(PhysicalDistributionOp { spec: spec.clone() })
            }
            EnforcerKind::Sort(ordering) => {
                let items = ordering_spec_to_sort_keys(
                    &mut memo.scalars,
                    ordering,
                    &inner_node.output_columns,
                    control,
                )?;
                // A partitioned window can request a fresh ordering after
                // pruning its first call. The sort enforcer preserves the
                // child's distribution, so keep the partition prefix from
                // window_ordering_from_scalar_keys instead of gathering.
                let partition = items
                    .get(..window_partition_len)
                    .ok_or_else(|| "window ordering has no partition prefix".to_owned())?;
                let analytic_partition_exprs = partition.iter().map(|key| key.expr).collect();
                Operator::PhysicalSort(SortOp {
                    items,
                    analytic_partition_exprs,
                    partition_limit: None,
                    topn_type: None,
                })
            }
        };

        inner_node = OptimizedOperatorNode {
            op: enforcer_op,
            children: vec![inner_node],
            stats: group_stats.clone(),
            explain_stats: OptimizerExplainStats {
                cost_estimate: Some(enforcer_info.cost_estimate.clone()),
                reorder_cost: None,
            },
            output_columns: output_columns.clone(),
            execution_props: PlanExecutionProps {
                output_property: winner
                    .enforcers
                    .get(index + 1)
                    .map_or_else(|| winner.output.clone(), |next| next.child_props.clone()),
                child_output_properties: vec![enforcer_info.child_props.clone()],
                join_distribution: None,
                scalar_arena: None,
            },
        };
    }

    Ok(inner_node)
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
            let mut output = join_output_columns(join.join_type, children)?;
            let private_keys = join
                .condition
                .keys()
                .iter()
                .flat_map(|key| key.facts.private_columns())
                .collect::<std::collections::HashSet<_>>();
            if !private_keys.is_empty() {
                output.retain(|column| !private_keys.contains(&column.column_id));
            }
            Ok(output)
        }
        Operator::PhysicalNestLoopJoin(join) => join_output_columns(join.join_type, children),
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
) -> Result<Vec<OutputColumn>, String> {
    let [left, right] = children else {
        return Err(format!(
            "optimizer extraction requires two exact join input occurrence maps, got {}",
            children.len()
        ));
    };
    Ok(match join_type {
        crate::analysis::JoinKind::LeftMark { .. } => {
            let mut output = left.output_columns.clone();
            output.push(join_type.mark_output().expect("mark output"));
            output
        }
        crate::analysis::JoinKind::LeftSemi
        | crate::analysis::JoinKind::LeftAnti
        | crate::analysis::JoinKind::NullAwareLeftAnti => left.output_columns.clone(),
        crate::analysis::JoinKind::RightSemi | crate::analysis::JoinKind::RightAnti => {
            right.output_columns.clone()
        }
        crate::analysis::JoinKind::Inner | crate::analysis::JoinKind::Cross => {
            let mut columns = left.output_columns.clone();
            columns.extend(right.output_columns.clone());
            columns
        }
        crate::analysis::JoinKind::LeftOuter => {
            let mut columns = left.output_columns.clone();
            columns.extend(nullable_output_columns(right.output_columns.clone()));
            columns
        }
        crate::analysis::JoinKind::RightOuter => {
            let mut columns = nullable_output_columns(left.output_columns.clone());
            columns.extend(right.output_columns.clone());
            columns
        }
        crate::analysis::JoinKind::FullOuter => {
            let mut columns = nullable_output_columns(left.output_columns.clone());
            columns.extend(nullable_output_columns(right.output_columns.clone()));
            columns
        }
    })
}

fn nullable_output_columns(mut columns: Vec<OutputColumn>) -> Vec<OutputColumn> {
    for column in &mut columns {
        column.value_type = column
            .value_type
            .with_nullable(true)
            .expect("validated root NULL contract");
    }
    columns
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

/// Match whole comparisons in request order, then bind them to the layouts
/// delivered by the two children. Only the extracted copy is mutated.
fn bind_partitioned_keys(
    arena: &mut ScalarArena,
    keys: &mut [PhysicalHashJoinEqCondition],
    winner: &Winner,
    children: &[OptimizedOperatorNode],
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    use super::derive::scalar_expr_to_column_id;

    fn columns(
        props: &[PhysicalPropertySet],
        side: usize,
        count: usize,
    ) -> Result<&[crate::column_id::ColumnId], String> {
        props
            .get(side)
            .and_then(|prop| prop.distribution.hash_cols())
            .filter(|cols| cols.len() == count)
            .ok_or_else(|| format!("Partitioned join input {side} requires {count} hash keys"))
    }
    let left = columns(&winner.child_props, 0, keys.len())?;
    let right = columns(&winner.child_props, 1, keys.len())?;
    let delivered = [
        columns(&winner.child_outputs, 0, keys.len())?,
        columns(&winner.child_outputs, 1, keys.len())?,
    ];
    for (i, (&l, &r)) in left.iter().zip(right).enumerate() {
        control.checkpoint(CompilePhase::Validate, 1)?;
        let offset = keys[i..]
            .iter()
            .position(|key| {
                scalar_expr_to_column_id(arena, key.left) == Some(l)
                    && scalar_expr_to_column_id(arena, key.right) == Some(r)
            })
            .ok_or_else(|| {
                format!("No unused join comparison for partition key {i} ({l:?}, {r:?})")
            })?;
        keys.swap(i, i + offset);
        let key = &mut keys[i];
        for (side, (operand, requested)) in [(&mut key.left, l), (&mut key.right, r)]
            .into_iter()
            .enumerate()
        {
            let id = delivered[side][i];
            if id == requested {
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
fn ordering_spec_to_sort_keys(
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
