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

//! Implementation rule: multi-phase DISTINCT aggregation.
//!
//! Matches a `LogicalAggregate` with at least one DISTINCT aggregate call,
//! where all DISTINCT calls share a single simple column as their argument.
//! Emits one alternative physical chain:
//!   - 3-phase (LOCAL -> DISTINCT_GLOBAL -> GLOBAL) when `group_by` is non-empty.
//!   - 4-phase (LOCAL -> DISTINCT_GLOBAL -> DISTINCT_LOCAL -> GLOBAL) when scalar.
//!
//! Mirrors StarRocks's `SplitAggregateRule` / `AggType.java` convention.

use crate::column_id::ColumnId;
use crate::common::OutputColumn;
use crate::optimizer::memo::{MExpr, Memo};
use crate::optimizer::operator::{
    AggMode, AggregateOutputLayout, LogicalAggregateOp, Operator, PhysicalHashAggregateOp,
    ScalarAggregateSpec,
};
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;

use super::split_aggregate::{aggregate_group_key_output_ref, group_key_output_column_id};

pub(crate) struct SplitDistinctAgg;

fn permits_staging<A, O>(
    source: &crate::binding::AggregateArgumentSource<A, O>,
    distinct: bool,
) -> bool {
    source.binding().selected.aggregate.is_some()
        && source.order_by().is_empty()
        && (!distinct || (!source.has_projected_inputs() && source.arguments().len() == 1))
        // A representative state is aligned with the original ordered group
        // tuple. It is never staged in a finer group.
        && source.binding().aggregate_semantics()
            != Some(novarocks_functions::AggregateSemantics::JsonGroupRepresentative)
}

pub(crate) fn may_split(calls: &[crate::planner::payload::AggregateCall]) -> bool {
    calls.iter().any(|call| call.distinct)
        && calls.iter().all(|call| {
            permits_staging(&call.source, call.distinct)
                && (call.distinct || crate::agg_mergeability::may_merge(call))
        })
}

impl Rule for SplitDistinctAgg {
    fn name(&self) -> &str {
        "SplitDistinctAgg"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalAggregate(a) if a.aggregates.iter().any(|c| c.distinct))
    }

    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalAggregate(agg) = &expr.op else {
            return Ok(vec![]);
        };
        // Deduplicating stages cannot carry a group that has no row.
        if !agg.output_layout.empty_groups.is_empty() {
            return Ok(vec![]);
        }
        // Ordered calls own only a single-stage kernel. They share the
        // original raw rows with every other call in the aggregate.
        if agg
            .aggregates
            .iter()
            .any(|call| !permits_staging(&call.source, call.distinct))
        {
            return Ok(vec![]);
        }

        // Validate single-DISTINCT-column precondition.
        let distinct_col = match extract_single_distinct_col(&memo.scalars, &agg.aggregates) {
            Some(c) => c,
            None => return Ok(vec![]), // several arguments, or different DISTINCT columns
        };

        // Partition aggregates into DISTINCT-bearing (which are deduped away at LOCAL)
        // and non-DISTINCT (which flow as merge states through the phases).
        let non_distinct_indices: Vec<usize> = agg
            .aggregates
            .iter()
            .enumerate()
            .filter_map(|(idx, call)| (!call.distinct).then_some(idx))
            .collect();
        for &index in &non_distinct_indices {
            if crate::agg_mergeability::scalar_aggregate_mergeability(
                &agg.aggregates[index],
                &memo.scalars,
                control,
            )? != crate::agg_mergeability::AggMergeability::TwoPhase
            {
                return Ok(vec![]);
            }
        }
        let non_distinct: Vec<ScalarAggregateSpec> = non_distinct_indices
            .iter()
            .map(|idx| agg.aggregates[*idx].clone())
            .collect();
        let json_key = memo.scalars.value_type(distinct_col);
        let projected;
        let rebound;
        let (expr, agg, distinct_col) = if json_key.value_type().contains_json_leaf() {
            let [child] = expr.children.as_slice() else {
                return Ok(Vec::new());
            };
            if json_key.logical_type() != novarocks_scalar_types::ValueLogicalType::Json
                || agg.stage != crate::optimizer::operator::AggStage::Single
                || agg
                    .aggregates
                    .iter()
                    .filter(|call| call.distinct)
                    .any(|call| {
                        call.source.filter().is_some()
                            || call.source.binding().aggregate_semantics()
                                != Some(novarocks_functions::AggregateSemantics::DistinctCount)
                    })
            {
                // ARRAY_AGG DISTINCT needs original candidate values. Its
                // original aggregate states reduce those rows in each phase.
                return Ok(Vec::new());
            }
            let (child, key) = super::json_grouping::project_canonical_json_key(
                memo,
                *child,
                distinct_col,
                control,
            )?;
            let mut new_agg = agg.clone();
            for call in new_agg.aggregates.iter_mut().filter(|call| call.distinct) {
                let arguments = [crate::optimizer::scalar::function_argument(
                    &memo.scalars,
                    key,
                    control,
                )?];
                let original = call.source.binding();
                let novarocks_functions::FunctionResultType::Scalar(result) =
                    &original.selected.result_type
                else {
                    return Ok(Vec::new());
                };
                let exact = memo.function_catalog().resolve_distinct_aggregate(
                    "count",
                    novarocks_functions::FunctionBindingRequest {
                        arguments: &arguments,
                        logical_argument_count: 1,
                        expected_result_type: Some(result),
                    },
                    control,
                )?;
                if exact.function_id != original.function_id
                    || exact.aggregate_semantics()
                        != Some(novarocks_functions::AggregateSemantics::DistinctCount)
                {
                    return Ok(Vec::new());
                }
                let binding = crate::binding::SqlFunctionBinding::from_plan(
                    crate::optimizer::BINDING_AUTHORITY,
                    exact,
                    original.decimal_overflow_policy(),
                );
                call.source = crate::binding::AggregateArgumentSource::logical_update(
                    vec![key],
                    Vec::new(),
                    binding,
                );
            }
            projected = MExpr {
                id: expr.id,
                op: expr.op.clone(),
                children: vec![child],
            };
            rebound = new_agg;
            (&projected, &rebound, key)
        } else {
            (expr, agg, distinct_col)
        };
        // Only the scalar layout carries DISTINCT_LOCAL states to a final
        // merge. Grouped DISTINCT calls update directly into their result.
        if agg.group_by.is_empty() {
            use novarocks_functions::AggregateSemantics::*;
            for call in agg.aggregates.iter().filter(|call| call.distinct) {
                match call.source.binding().aggregate_semantics() {
                    Some(
                        DistinctCount | VariantDistinctCount | DistinctSum | DistinctAverage
                        | Array | Min | Max,
                    ) => {}
                    Some(ApproximateDistinct { .. })
                        if crate::agg_mergeability::approx_distinct_split_eligibility(
                            call,
                            &memo.scalars,
                            control,
                        )? == Some(true) => {}
                    _ => return Ok(Vec::new()),
                }
            }
        }
        Ok(if agg.group_by.is_empty() {
            apply_four_phase(
                expr,
                memo,
                agg,
                distinct_col,
                &non_distinct,
                &non_distinct_indices,
                control,
            )?
        } else {
            apply_three_phase(
                expr,
                memo,
                agg,
                &agg.group_by,
                distinct_col,
                &non_distinct,
                &non_distinct_indices,
                control,
            )?
        })
    }
}

/// Return the shared DISTINCT column if every DISTINCT aggregate takes exactly
/// one argument and all such arguments are the same simple `ColumnRef`.
/// Returns `None` for:
///   - no DISTINCT calls at all (shouldn't happen -- `matches` filters this)
///   - a call with several arguments (`regr_slope(distinct y, x)`)
///   - multiple distinct columns (`count(distinct a), count(distinct b)`)
///   - DISTINCT arg that is not a plain ColumnRef
fn extract_single_distinct_col(
    arena: &ScalarArena,
    calls: &[ScalarAggregateSpec],
) -> Option<ScalarId> {
    let mut distinct_calls = calls.iter().filter(|c| c.distinct);
    let first = distinct_calls.next()?;
    if first.source.arguments().len() != 1 {
        return None;
    }
    if !matches!(
        arena.node(first.source.arguments()[0]),
        ScalarNode::ColumnRef(_)
    ) {
        return None;
    }
    for c in distinct_calls {
        if c.source.arguments().len() != 1 {
            return None;
        }
        if c.source.arguments()[0] != first.source.arguments()[0] {
            return None;
        }
    }
    Some(first.source.arguments()[0])
}

fn distinct_aggregate_indices(aggregates: &[ScalarAggregateSpec]) -> Vec<usize> {
    aggregates
        .iter()
        .enumerate()
        .filter_map(|(idx, call)| call.distinct.then_some(idx))
        .collect()
}

fn rebind_distinct_arg_to_phase_output(
    mut call: ScalarAggregateSpec,
    phase_output: ScalarId,
) -> ScalarAggregateSpec {
    if call.distinct && call.source.arguments().len() == 1 {
        let arguments = vec![phase_output];
        let order_by = call.source.order_by().to_vec();
        let binding = call.source.binding().clone();
        // This phase is a genuine update only when its source was authored.
        call.source = if call.source.logical_parts().is_some() {
            crate::binding::AggregateArgumentSource::logical_update(arguments, order_by, binding)
        } else {
            crate::binding::AggregateArgumentSource::uncertified(arguments, order_by, binding)
        };
    }
    call
}

fn group_output_column_from_expr(
    arena: &ScalarArena,
    expr: ScalarId,
    fallback_name: String,
) -> OutputColumn {
    let (column_id, name) = match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => {
            (*column_id, scalar_expr::scalar_display_name(arena, expr))
        }
        _ => (ColumnId::UNSET, fallback_name),
    };
    OutputColumn {
        column_id,
        name,
        value_type: arena.value_type(expr).clone(),

        is_internal: false,
    }
}

fn phase_group_output_columns(arena: &ScalarArena, group_by: &[ScalarId]) -> Vec<OutputColumn> {
    group_by
        .iter()
        .enumerate()
        .map(|(idx, expr)| group_output_column_from_expr(arena, *expr, format!("group_{idx}")))
        .collect()
}

/// What an aggregate phase publishes for each of its calls.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PhaseOutput {
    /// A state a later phase reads.
    State,
    /// The value the statement asked for.
    Result,
}

fn aggregate_output_columns(
    arena: &ScalarArena,
    parent: &LogicalAggregateOp,
    aggregates: &[ScalarAggregateSpec],
    aggregate_indices: &[usize],
    publishes: PhaseOutput,
) -> Vec<OutputColumn> {
    aggregates
        .iter()
        .zip(aggregate_indices.iter())
        .map(|(call, aggregate_idx)| {
            let source_output = parent.output_layout.aggregate_columns.get(*aggregate_idx);
            OutputColumn {
                column_id: source_output
                    .map(|output| output.column_id)
                    .unwrap_or(ColumnId::UNSET),
                name: scalar_expr::aggregate_display_name(
                    arena,
                    &call.name,
                    call.source.arguments(),
                    call.distinct,
                    call.source.order_by(),
                ),
                // A phase that hands its calls on publishes the state it
                // built, not the result the statement asked for. Reading the
                // parent's type for it would name the type of a value this
                // phase never produces.
                value_type: match publishes {
                    PhaseOutput::State => {
                        crate::functions::aggregate_selection(call.source.binding())
                            .intermediate_type
                            .clone()
                    }
                    PhaseOutput::Result => {
                        crate::functions::aggregate_result_type(call.source.binding()).clone()
                    }
                },

                is_internal: true,
            }
        })
        .collect()
}

fn aggregate_phase_output_columns(
    arena: &ScalarArena,
    parent: &LogicalAggregateOp,
    group_outputs: &[OutputColumn],
    aggregates: &[ScalarAggregateSpec],
    aggregate_indices: &[usize],
) -> Vec<OutputColumn> {
    let mut outputs = Vec::with_capacity(group_outputs.len() + aggregates.len());
    outputs.extend(group_outputs.iter().cloned());
    outputs.extend(aggregate_output_columns(
        arena,
        parent,
        aggregates,
        aggregate_indices,
        PhaseOutput::State,
    ));
    outputs
}

fn scalar_key_matches(arena: &ScalarArena, left: ScalarId, right: ScalarId) -> bool {
    if left == right {
        return true;
    }
    matches!(
        (arena.node(left), arena.node(right)),
        (ScalarNode::ColumnRef(left_id), ScalarNode::ColumnRef(right_id)) if left_id == right_id
    )
}

fn apply_three_phase(
    expr: &MExpr,
    memo: &mut Memo,
    agg: &LogicalAggregateOp,
    group_by: &[ScalarId],
    distinct_col: ScalarId,
    non_distinct: &[ScalarAggregateSpec],
    non_distinct_indices: &[usize],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    // Group-by for LOCAL and DISTINCT_GLOBAL: original group_by plus the
    // DISTINCT column when it is not already a group key.
    let mut gb_with_distinct = group_by.to_vec();
    if !gb_with_distinct
        .iter()
        .any(|key| scalar_key_matches(&memo.scalars, *key, distinct_col))
    {
        gb_with_distinct.push(distinct_col);
    }
    let distinct_phase_arg_idx = gb_with_distinct
        .iter()
        .position(|key| scalar_key_matches(&memo.scalars, *key, distinct_col))
        .unwrap_or_else(|| gb_with_distinct.len().saturating_sub(1));
    // Reuse the original aggregate's group output ids for real group keys. The
    // parent GLOBAL phase consumes the DISTINCT_GLOBAL output layout, so its
    // group_by refs must target these phase output ids instead of the scan input
    // ids. The appended distinct column is still a plain input ColumnRef and
    // keeps its own id.
    let gb_with_distinct_outputs: Vec<OutputColumn> = gb_with_distinct
        .iter()
        .enumerate()
        .map(|(idx, expr)| {
            let layout_column = (idx < group_by.len())
                .then(|| agg.output_layout.group_key_columns.get(idx))
                .flatten()
                .filter(|output| output.column_id != ColumnId::UNSET);
            let name = layout_column
                .map(|output| output.name.clone())
                .unwrap_or_else(|| scalar_expr::scalar_display_name(&memo.scalars, *expr));
            let column_id = layout_column
                .map(|output| output.column_id)
                .unwrap_or_else(|| {
                    group_key_output_column_id(
                        &memo.scalars,
                        *expr,
                        &name,
                        &agg.output_layout.group_key_columns,
                    )
                });
            OutputColumn {
                column_id,
                name,
                value_type: memo.scalars.value_type(*expr).clone(),

                is_internal: layout_column
                    .map(|output| output.is_internal)
                    .unwrap_or(false),
            }
        })
        .collect();
    let partial_output_columns = aggregate_phase_output_columns(
        &memo.scalars,
        agg,
        &gb_with_distinct_outputs,
        non_distinct,
        non_distinct_indices,
    );
    let partial_output_layout = AggregateOutputLayout::new(
        partial_output_columns
            .iter()
            .take(gb_with_distinct.len())
            .cloned()
            .collect(),
        partial_output_columns
            .iter()
            .skip(gb_with_distinct.len())
            .cloned()
            .collect(),
    );

    let partial_states: Vec<_> = partial_output_layout
        .aggregate_columns
        .iter()
        .map(|column| Some(column.column_id))
        .collect();
    // LOCAL: group_by = g + x evaluated over the child; non_distinct aggs
    // computed with update semantics.
    let local_id = memo.next_expr_id();
    let local = MExpr {
        id: local_id,
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Local,
            group_by: gb_with_distinct,
            aggregates: non_distinct.to_vec(),
            output_layout: partial_output_layout.clone(),
            output_columns: partial_output_columns.clone(),
            state_inputs: vec![None; non_distinct.len()],
        }),
        children: expr.children.clone(),
    };
    let local_group = memo.new_group(local);

    // DISTINCT_GLOBAL: group by references to the LOCAL group outputs (the raw
    // expressions reference child columns the LOCAL no longer produces); merge
    // non_distinct states.
    let dg_group_by = aggregate_group_key_output_ref(
        &mut memo.scalars,
        &gb_with_distinct_outputs,
        gb_with_distinct_outputs.len(),
        control,
    )?;
    let distinct_phase_arg = dg_group_by
        .get(distinct_phase_arg_idx)
        .copied()
        .unwrap_or(distinct_col);
    let dg_id = memo.next_expr_id();
    let dg = MExpr {
        id: dg_id,
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::DistinctGlobal,
            group_by: dg_group_by,
            aggregates: non_distinct.to_vec(),
            output_layout: partial_output_layout,
            output_columns: partial_output_columns,
            state_inputs: partial_states.clone(),
        }),
        children: vec![local_group],
    };
    let dg_group = memo.new_group(dg);

    // GLOBAL: group_by = original g; aggregates = [first DISTINCT update, each
    // non_distinct merged, then remaining DISTINCT updates].
    //
    // Preserve every original distinct aggregate call so that
    // agg_call_display_name matches what the PROJECT node expects.
    let distinct_indices = distinct_aggregate_indices(&agg.aggregates);
    let distinct_aggs: Vec<ScalarAggregateSpec> = distinct_indices
        .iter()
        .map(|idx| agg.aggregates[*idx].clone())
        .map(|call| rebind_distinct_arg_to_phase_output(call, distinct_phase_arg))
        .collect();
    if distinct_aggs.is_empty() {
        return Ok(vec![]);
    }
    let mut global_aggs = Vec::with_capacity(distinct_aggs.len() + non_distinct.len());
    global_aggs.push(distinct_aggs[0].clone());
    global_aggs.extend(non_distinct.iter().cloned());
    global_aggs.extend(distinct_aggs.iter().skip(1).cloned());
    let mut global_indices = Vec::with_capacity(global_aggs.len());
    global_indices.push(distinct_indices[0]);
    global_indices.extend(non_distinct_indices.iter().copied());
    global_indices.extend(distinct_indices.iter().skip(1).copied());
    let mut global_merge = Vec::with_capacity(global_aggs.len());
    global_merge.push(None); // DISTINCT aggs are updates in the GLOBAL phase
    global_merge.extend(partial_states);
    global_merge.extend(std::iter::repeat_n(
        None,
        distinct_aggs.len().saturating_sub(1),
    ));
    let global_group_columns: Vec<OutputColumn> = agg
        .output_layout
        .group_key_columns
        .iter()
        .take(group_by.len())
        .cloned()
        .collect();
    let global_aggregate_columns = aggregate_output_columns(
        &memo.scalars,
        agg,
        &global_aggs,
        &global_indices,
        PhaseOutput::Result,
    );

    let global_group_by = aggregate_group_key_output_ref(
        &mut memo.scalars,
        &gb_with_distinct_outputs,
        group_by.len(),
        control,
    )?;
    let global_output_layout =
        AggregateOutputLayout::new(global_group_columns, global_aggregate_columns);

    Ok(vec![NewExpr {
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Global,
            // Reference DISTINCT_GLOBAL's original group outputs (drop the
            // trailing distinct column), not the raw group expressions which
            // reference child columns no longer produced below the GLOBAL phase.
            group_by: global_group_by,
            aggregates: global_aggs,
            output_layout: global_output_layout,
            output_columns: agg.output_columns.clone(),
            state_inputs: global_merge,
        }),
        children: vec![dg_group],
    }])
}

fn apply_four_phase(
    expr: &MExpr,
    memo: &mut Memo,
    agg: &LogicalAggregateOp,
    distinct_col: ScalarId,
    non_distinct: &[ScalarAggregateSpec],
    non_distinct_indices: &[usize],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
    let distinct_group_outputs = phase_group_output_columns(&memo.scalars, &[distinct_col]);
    let distinct_group_by = aggregate_group_key_output_ref(
        &mut memo.scalars,
        &distinct_group_outputs,
        distinct_group_outputs.len(),
        control,
    )?;
    let distinct_phase_arg = distinct_group_by.first().copied().unwrap_or(distinct_col);
    let partial_output_columns = aggregate_phase_output_columns(
        &memo.scalars,
        agg,
        &distinct_group_outputs,
        non_distinct,
        non_distinct_indices,
    );
    let partial_output_layout = AggregateOutputLayout::new(
        partial_output_columns
            .iter()
            .take(distinct_group_by.len())
            .cloned()
            .collect(),
        partial_output_columns
            .iter()
            .skip(distinct_group_by.len())
            .cloned()
            .collect(),
    );

    let partial_states: Vec<_> = partial_output_layout
        .aggregate_columns
        .iter()
        .map(|column| Some(column.column_id))
        .collect();
    // LOCAL: group_by = [x]; non_distinct aggs with update semantics.
    let local_id = memo.next_expr_id();
    let local = MExpr {
        id: local_id,
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Local,
            group_by: vec![distinct_col],
            aggregates: non_distinct.to_vec(),
            output_layout: partial_output_layout.clone(),
            output_columns: partial_output_columns.clone(),
            state_inputs: vec![None; non_distinct.len()],
        }),
        children: expr.children.clone(),
    };
    let local_group = memo.new_group(local);

    // DISTINCT_GLOBAL: group_by = [x]; merge non_distinct states.
    let dg_id = memo.next_expr_id();
    let dg = MExpr {
        id: dg_id,
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::DistinctGlobal,
            group_by: distinct_group_by,
            aggregates: non_distinct.to_vec(),
            output_layout: partial_output_layout,
            output_columns: partial_output_columns,
            state_inputs: partial_states.clone(),
        }),
        children: vec![local_group],
    };
    let dg_group = memo.new_group(dg);

    // Build the phase-boundary aggregate list shared by DISTINCT_LOCAL and GLOBAL:
    // [first DISTINCT first, then each non_distinct, then remaining DISTINCT].
    //
    // Use the original distinct aggregate calls so their display names match
    // what the PROJECT node expects.
    let distinct_indices = distinct_aggregate_indices(&agg.aggregates);
    let distinct_aggs: Vec<ScalarAggregateSpec> = distinct_indices
        .iter()
        .map(|idx| agg.aggregates[*idx].clone())
        .map(|call| rebind_distinct_arg_to_phase_output(call, distinct_phase_arg))
        .collect();
    if distinct_aggs.is_empty() {
        return Ok(vec![]);
    }
    let mut phase_aggs = Vec::with_capacity(distinct_aggs.len() + non_distinct.len());
    phase_aggs.push(distinct_aggs[0].clone());
    phase_aggs.extend(non_distinct.iter().cloned());
    phase_aggs.extend(distinct_aggs.iter().skip(1).cloned());
    let mut phase_indices = Vec::with_capacity(phase_aggs.len());
    phase_indices.push(distinct_indices[0]);
    phase_indices.extend(non_distinct_indices.iter().copied());
    phase_indices.extend(distinct_indices.iter().skip(1).copied());

    // DISTINCT_LOCAL: scalar; [DISTINCT update, non_distinct merge..., DISTINCT update...].
    let mut dl_merge = Vec::with_capacity(phase_aggs.len());
    dl_merge.push(None);
    dl_merge.extend(partial_states);
    dl_merge.extend(std::iter::repeat_n(
        None,
        distinct_aggs.len().saturating_sub(1),
    ));
    let dl_id = memo.next_expr_id();
    let dl_output_columns = aggregate_output_columns(
        &memo.scalars,
        agg,
        &phase_aggs,
        &phase_indices,
        PhaseOutput::State,
    );
    let dl_output_layout = AggregateOutputLayout::new(vec![], dl_output_columns.clone());
    let global_merge = dl_output_columns
        .iter()
        .map(|column| Some(column.column_id))
        .collect();
    let dl = MExpr {
        id: dl_id,
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::DistinctLocal,
            group_by: vec![],
            aggregates: phase_aggs.clone(),
            output_layout: dl_output_layout,
            output_columns: dl_output_columns,
            state_inputs: dl_merge,
        }),
        children: vec![dg_group],
    };
    let dl_group = memo.new_group(dl);

    // GLOBAL: scalar; aggregates all MERGES.
    //
    // Preserve the selected count DISTINCT state through the scalar rollup.
    // DISTINCT_GLOBAL has already reduced matchable keys across destinations.
    // The Variant state also carries each independent occurrence through
    // DISTINCT_LOCAL and adds its count during the final merge.
    let global_aggregate_columns = aggregate_output_columns(
        &memo.scalars,
        agg,
        &phase_aggs,
        &phase_indices,
        PhaseOutput::Result,
    );
    let global_output_layout = AggregateOutputLayout::new(vec![], global_aggregate_columns);

    Ok(vec![NewExpr {
        op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
            mode: AggMode::Global,
            group_by: vec![],
            aggregates: phase_aggs.clone(),
            output_layout: global_output_layout,
            output_columns: agg.output_columns.clone(),
            state_inputs: global_merge,
        }),
        children: vec![dl_group],
    }])
}

#[cfg(test)]
mod tests;
