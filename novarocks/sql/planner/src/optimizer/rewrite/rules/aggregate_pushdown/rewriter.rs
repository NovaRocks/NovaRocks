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

//! Aggregate pushdown rewriter — phase 2 of the rule.

use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::common::OutputColumn;
use crate::optimizer::operator::{
    AggStage, AggregateOutputLayout, LogicalAggregateOp, Operator, ProjectOp, ScalarAggregateSpec,
    ScalarProjectItem,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;

use super::context::PushPlan;

fn agg_spec_display_name(spec: &ScalarAggregateSpec, arena: &ScalarArena) -> String {
    scalar_expr::aggregate_display_name(
        arena,
        &spec.name,
        spec.source.arguments(),
        spec.distinct,
        spec.source.order_by(),
    )
}

fn group_by_display_name(id: ScalarId, arena: &ScalarArena) -> String {
    scalar_expr::scalar_display_name(arena, id)
}

fn append_extra_groupby(
    partial_groupby: &mut Vec<ScalarId>,
    extra_groupby: Vec<ScalarId>,
    arena: &mut ScalarArena,
) {
    for expr in extra_groupby {
        if partial_groupby
            .iter()
            .any(|id| same_column_ref_identity(arena, *id, expr))
        {
            continue;
        }
        partial_groupby.push(expr);
    }
}

fn same_column_ref_identity(arena: &ScalarArena, a: ScalarId, b: ScalarId) -> bool {
    match (arena.node(a), arena.node(b)) {
        (ScalarNode::ColumnRef(a_id), ScalarNode::ColumnRef(b_id)) => {
            if *a_id != ColumnId::UNSET && *b_id != ColumnId::UNSET {
                a_id == b_id
            } else {
                column_ref_display(arena, *a_id) == column_ref_display(arena, *b_id)
            }
        }
        _ => false,
    }
}

fn column_ref_display(arena: &ScalarArena, column_id: ColumnId) -> (Option<String>, String) {
    arena
        .column_display(column_id)
        .map(|display| (display.qualifier.clone(), display.column.clone()))
        .unwrap_or_else(|| (None, format!("col{}", column_id.0)))
}

fn column_ref_name(arena: &ScalarArena, column_id: ColumnId) -> String {
    column_ref_display(arena, column_id).1
}

fn column_ref_scalar(
    arena: &mut ScalarArena,
    column_id: ColumnId,
    name: String,
    value_type: novarocks_scalar_types::FunctionValueType,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    arena.remember_source_column_display(column_id, None, name);
    arena.intern_observed(ScalarNode::ColumnRef(column_id), value_type, control)
}

fn aggregate_result_type(spec: &ScalarAggregateSpec) -> novarocks_scalar_types::FunctionValueType {
    let mut value_type = crate::functions::aggregate_result_type(spec.source.binding()).clone();
    // Preserve the existing pushdown-output root nullability widening.
    value_type = value_type
        .with_nullable(true)
        .expect("validated root NULL contract");
    value_type
}

fn group_key_output_column_from_scalar(
    gb_id: ScalarId,
    column_ref_factory: &mut ColumnRefFactory,
    arena: &ScalarArena,
) -> OutputColumn {
    let (column_id, name) = match arena.node(gb_id) {
        ScalarNode::ColumnRef(column_id) if *column_id != ColumnId::UNSET => {
            (*column_id, column_ref_name(arena, *column_id))
        }
        _ => {
            let name = group_by_display_name(gb_id, arena);
            (
                column_ref_factory.create(None, name.clone(), arena.value_type(gb_id).clone()),
                name,
            )
        }
    };
    OutputColumn {
        column_id,
        name,
        value_type: arena.value_type(gb_id).clone(),

        is_internal: false,
    }
}

fn group_key_output_column(
    original: &LogicalAggregateOp,
    idx: usize,
    gb_id: ScalarId,
    column_ref_factory: &mut ColumnRefFactory,
    arena: &ScalarArena,
) -> OutputColumn {
    original
        .output_layout
        .group_key_columns
        .get(idx)
        .filter(|column| column.column_id != ColumnId::UNSET)
        .cloned()
        .unwrap_or_else(|| group_key_output_column_from_scalar(gb_id, column_ref_factory, arena))
}

/// Construct the final OptExpr: a top-level Aggregate (with is_split=true)
/// whose input is the original Join with one side wrapped by a partial
/// Aggregate.
pub(crate) fn rewrite(
    original: &LogicalAggregateOp,
    original_input: &OptExpr,
    plan: PushPlan,
    column_ref_factory: &mut ColumnRefFactory,
    arena: &mut ScalarArena,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<OptExpr, crate::compiler::SqlCompileError> {
    let PushPlan {
        side: plan_side,
        target_subtree,
        mut partial_groupby,
        partial_extra_groupby,
        partial_aggregates,
    } = plan;
    append_extra_groupby(&mut partial_groupby, partial_extra_groupby, arena);

    // 1. Build partial ScalarAggregateSpecs. For SUM/MIN/MAX the function name
    //    is unchanged at the partial stage; for COUNT it stays COUNT at partial
    //    and becomes SUM at final.
    //
    //    Each partial spec gets a fresh synthetic ColumnId so the final aggregate
    //    can reference the partial output. Both nodes are Single-phase calls:
    //    each publishes its selected full result domain, not encoded state.
    let group_by_len = original.group_by.len();

    let partial_specs_and_output_cols: Vec<(ScalarAggregateSpec, OutputColumn)> =
        partial_aggregates
            .iter()
            .map(|spec| {
                let partial_name = partial_fn_name(&spec.name);
                let partial_args = spec.source.arguments().to_vec();
                let display_name = scalar_expr::aggregate_display_name(
                    arena,
                    &partial_name,
                    &partial_args,
                    false,
                    &[],
                );
                // The same selected partial call supplies the complete result domain.
                let result_type = aggregate_result_type(spec);
                let partial_col_id =
                    column_ref_factory.create(None, display_name.clone(), result_type.clone());
                let partial_spec = ScalarAggregateSpec {
                    output_column_id: partial_col_id,
                    name: partial_name,
                    distinct: false,
                    // This retained call inherits its original provenance;
                    // a compatible signature does not mint an update source.
                    source: spec.source.try_map_parts(
                        |_| Ok::<_, crate::compiler::SqlCompileError>(partial_args),
                        |keys| Ok(keys.to_vec()),
                    )?,
                };
                let output_col = OutputColumn {
                    column_id: partial_col_id,
                    name: display_name,
                    value_type: result_type,

                    is_internal: false,
                };
                Ok((partial_spec, output_col))
            })
            .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;

    // 2. Partial group-by output columns (column-ref pass-through).
    let partial_groupby_outputs: Vec<OutputColumn> = partial_groupby
        .iter()
        .enumerate()
        .map(|(idx, gb_id)| {
            if idx < group_by_len {
                group_key_output_column(original, idx, *gb_id, column_ref_factory, arena)
            } else {
                group_key_output_column_from_scalar(*gb_id, column_ref_factory, arena)
            }
        })
        .collect();

    let partial_agg_output_cols: Vec<OutputColumn> = partial_specs_and_output_cols
        .iter()
        .map(|(_, oc)| oc.clone())
        .collect();
    let partial_output_layout = AggregateOutputLayout::new(
        partial_groupby_outputs.clone(),
        partial_agg_output_cols.clone(),
    );
    let partial_output_cols = partial_output_layout.full_output_columns();

    let partial_specs: Vec<ScalarAggregateSpec> = partial_specs_and_output_cols
        .into_iter()
        .map(|(spec, _)| spec)
        .collect();

    let state_inputs_partial = vec![None; partial_specs.len()];
    let partial_aggregate = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::staged(
            AggStage::Single,
            partial_groupby,
            partial_specs,
            partial_output_layout,
            partial_output_cols,
            state_inputs_partial,
            false, // partial isn't itself a final
        )),
        vec![target_subtree],
    );

    // 3. Splice partial into the chosen side of the join. v1 invariant
    //    (enforced by the collector): original input is a Join, and
    //    PushPlan.side identifies which side gets wrapped.
    let new_input = {
        let mut join = original_input.clone();
        match &join.op {
            Operator::LogicalJoin(_) => {}
            _ => unreachable!("collector guarantees original.input is a Join"),
        };
        match plan_side {
            super::context::Side::Left => join.children[0] = partial_aggregate,
            super::context::Side::Right => join.children[1] = partial_aggregate,
        }
        join
    };

    // 4. Rewrite top-level aggregate specs to reference partial outputs.
    //    The final aggregate's args are ColumnRefs into the partial output cols.
    let mut final_specs: Vec<ScalarAggregateSpec> = original
        .aggregates
        .iter()
        .zip(partial_agg_output_cols.iter())
        .map(
            |(orig_spec, pc)| -> Result<_, crate::compiler::SqlCompileError> {
                let arg_id = column_ref_scalar(
                    arena,
                    pc.column_id,
                    pc.name.clone(),
                    pc.value_type.clone(),
                    control,
                )?;
                let name = final_fn_name(&orig_spec.name);
                let resolved = crate::optimizer::scalar::resolve_aggregate_binding(
                    function_catalog,
                    arena,
                    &name,
                    &[arg_id],
                    orig_spec.source.order_by(),
                    true,
                    orig_spec.source.binding().decimal_overflow_policy(),
                    control,
                )
                .map_err(|error| match error {
                    crate::compiler::SqlCompileError::Compilation(message) => {
                        crate::compiler::SqlCompileError::Compilation(format!(
                            "failed to resolve aggregate pushdown `{name}`: {message}"
                        ))
                    }
                    control => control,
                })?;
                Ok(ScalarAggregateSpec {
                    output_column_id: orig_spec.output_column_id,
                    name,
                    distinct: false,
                    source: crate::binding::AggregateArgumentSource::logical_update(
                        vec![arg_id],
                        orig_spec.source.order_by().to_vec(),
                        resolved,
                    ),
                })
            },
        )
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;

    // 5. Final aggregate output columns.
    let final_group_output_cols: Vec<OutputColumn> = original
        .group_by
        .iter()
        .enumerate()
        .map(|(idx, gb_id)| {
            group_key_output_column(original, idx, *gb_id, column_ref_factory, arena)
        })
        .collect();
    let mut final_agg_output_cols: Vec<OutputColumn> = Vec::with_capacity(final_specs.len());
    for spec in &final_specs {
        let display_name = agg_spec_display_name(spec, arena);
        let result_type = aggregate_result_type(spec);
        let col_id = column_ref_factory.create(None, display_name.clone(), result_type.clone());
        final_agg_output_cols.push(OutputColumn {
            column_id: col_id,
            name: display_name,
            value_type: result_type,

            is_internal: false,
        });
    }
    for (spec, output_col) in final_specs.iter_mut().zip(final_agg_output_cols.iter()) {
        spec.output_column_id = output_col.column_id;
    }

    let state_inputs_final = vec![None; final_specs.len()];
    let final_output_layout =
        AggregateOutputLayout::new(final_group_output_cols, final_agg_output_cols);
    let final_output_cols = final_output_layout.full_output_columns();
    let final_aggregate = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::staged(
            AggStage::Single,
            original.group_by.clone(),
            final_specs.clone(),
            final_output_layout,
            final_output_cols.clone(),
            state_inputs_final,
            true, // is_split = true marks as already-pushed
        )),
        vec![new_input],
    );

    // 6. Exposure Project: expose original group-by and aggregate outputs
    //    under the original ColumnIds so the query above resolves correctly.
    let project_items: Vec<ScalarProjectItem> = exposure_project_items(
        original,
        &final_specs,
        &final_output_cols,
        group_by_len,
        arena,
        control,
    )?;
    Ok(OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: project_items,
            output_qualifier: None,
        }),
        vec![final_aggregate],
    ))
}

fn partial_fn_name(name: &str) -> String {
    name.to_ascii_lowercase()
}

fn final_fn_name(name: &str) -> String {
    match name.to_ascii_lowercase().as_str() {
        "count" => "sum".to_string(),
        other => other.to_string(),
    }
}

fn exposure_project_items(
    original: &LogicalAggregateOp,
    final_specs: &[ScalarAggregateSpec],
    final_output_cols: &[OutputColumn],
    group_by_len: usize,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<ScalarProjectItem>, crate::compiler::SqlCompileError> {
    let mut items: Vec<ScalarProjectItem> = original
        .group_by
        .iter()
        .enumerate()
        .map(|(idx, gb_id)| {
            let output_name = group_by_display_name(*gb_id, arena);
            let final_col = &final_output_cols[idx];
            let output_column_id = original
                .output_layout
                .group_key_columns
                .get(idx)
                .map(|column| column.column_id)
                .unwrap_or(final_col.column_id);
            // The exposure project emits a ColumnRef to the final aggregate's
            // group-by output column under the original layout ColumnId.
            Ok(ScalarProjectItem {
                expr: column_ref_scalar(
                    arena,
                    final_col.column_id,
                    final_col.name.clone(),
                    final_col.value_type.clone(),
                    control,
                )?,
                output_name,
                output_column_id,
                expr_display: None,
            })
        })
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;

    // Aggregate outputs: each final_spec exposes the already-computed result
    // as a ColumnRef so downstream operators see the original output ColumnId.
    items.extend(
        original
            .aggregates
            .iter()
            .zip(final_specs.iter())
            .enumerate()
            .map(|(idx, (orig_spec, final_spec))| {
                let final_col = &final_output_cols[group_by_len + idx];
                let final_display = agg_spec_display_name(final_spec, arena);
                let orig_display = agg_spec_display_name(orig_spec, arena);
                // The output_column_id from the original aggregate's output
                // columns (if present) so upstream selects resolve correctly.
                let orig_output_col_id = original
                    .output_layout
                    .aggregate_columns
                    .get(idx)
                    .map(|c| c.column_id)
                    .unwrap_or(orig_spec.output_column_id);
                Ok(ScalarProjectItem {
                    expr: column_ref_scalar(
                        arena,
                        final_col.column_id,
                        final_display,
                        final_col.value_type.clone(),
                        control,
                    )?,
                    output_name: orig_display,
                    output_column_id: orig_output_col_id,
                    expr_display: None,
                })
            })
            .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
    );

    Ok(items)
}

#[cfg(test)]
mod tests;
