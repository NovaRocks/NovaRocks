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

//! Aggregate rollup decision for SPJG-MV rewrites.
//! StarRocks counterpart: AggregatedMaterializedViewRewriter +
//! AggregateFunctionRollupUtils.

use std::collections::HashMap;

use crate::column_id::ColumnId;
use crate::common::group_representative::ambiguous_group_representative;
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::ScalarAggregateSpec;
use crate::optimizer::scalar::{ScalarArena, ScalarId};
use crate::optimizer::scalar_expr::{all_column_refs_match, column_id};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use super::column_mapping::{
    NormArgumentOrder, NormExpr, NormIndex, NormSortKey, norm_contains, normalize,
};
use super::descriptor::{SpjgAggregate, SpjgOutput, SpjgOutputExpr};

#[derive(Debug)]
pub(crate) enum RollupKind {
    /// Query group-by == MV group-by: each query aggregate maps 1:1 to an
    /// MV output column, no re-aggregation.
    Direct,
    /// Query group-by ⊂ MV group-by: re-aggregate MV rows.
    Rollup,
}

#[derive(Debug)]
pub(crate) struct RollupItem {
    /// Index into the MV outputs (the materialized aggregate column to read).
    pub mv_output_index: usize,
    /// Rollup function name ("sum"/"min"/"max"); for Direct this is unused.
    pub rollup_fn: &'static str,
    /// COUNT rolls up through nullable SUM, so restore its exact non-null
    /// result with COALESCE(_, 0). Grouped aggregation still emits no row
    /// when its input has no group.
    pub needs_coalesce: bool,
}

#[derive(Debug)]
pub(crate) struct RollupPlan {
    pub kind: RollupKind,
    /// One entry per query aggregate, in order.
    pub items: Vec<RollupItem>,
}

pub(super) fn stable_group_type(ty: &novarocks_scalar_types::FunctionValueType) -> bool {
    !ty.value_type().contains_json_leaf() && !ambiguous_group_representative(ty.value_type())
}

/// Prove this on the original predicates. A stored expression may hide a
/// reference to a key whose representative differs between rows in a group.
pub(super) fn can_compensate_groups(
    compensation: &[ScalarId],
    query_arena: &ScalarArena,
    query_base_names: &HashMap<ColumnId, String>,
    mv_agg: &SpjgAggregate,
    mv_arena: &ScalarArena,
    mv_base_names: &HashMap<ColumnId, String>,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    if compensation.is_empty() {
        return Ok(true);
    }
    // A global aggregate emits one row even for empty input. No row filter
    // (including a constant) may be applied to that synthetic row.
    if mv_agg.group_by.is_empty() {
        return Ok(false);
    }
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let mut keys = HashMap::new();
    for &key in &mv_agg.group_by {
        work.step()?;
        if let Some(id) = column_id(mv_arena, key)
            && let Some(name) = mv_base_names.get(&id)
        {
            keys.insert(name, mv_arena.value_type(key));
        }
    }
    for &predicate in compensation {
        work.step()?;
        if !all_column_refs_match(query_arena, predicate, |id, ty| {
            query_base_names
                .get(&id)
                .and_then(|name| keys.get(name))
                .copied()
                == Some(ty)
                && stable_group_type(ty)
        }) {
            work.finish()?;
            return Ok(false);
        }
    }
    work.finish()?;
    Ok(true)
}

fn norm_agg(
    arena: &ScalarArena,
    call: &ScalarAggregateSpec,
    base_names: &HashMap<ColumnId, String>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<NormExpr>, SqlCompileError> {
    let novarocks_functions::FunctionResultType::Scalar(value_type) =
        &call.source.binding().selected.result_type
    else {
        work.step()?;
        return Ok(None);
    };
    let mut order_by = Vec::with_capacity(call.source.order_by().len());
    for key in call.source.order_by() {
        work.flush()?;
        let Some(expr) = normalize(arena, key.expr, base_names, work.control())? else {
            return Ok(None);
        };
        order_by.push(NormSortKey {
            expr,
            asc: key.asc,
            nulls_first: key.nulls_first,
        });
        work.step()?;
    }
    let mut args = Vec::with_capacity(call.source.arguments().len());
    for arg in call.source.arguments() {
        work.flush()?;
        let Some(expr) = normalize(arena, *arg, base_names, work.control())? else {
            return Ok(None);
        };
        args.push(expr);
        work.step()?;
    }
    // These borrowed catalog facts are copied only after the original scope is
    // observed. Their opaque library work is not a memory admission claim.
    work.flush()?;
    let normalized = NormExpr::Call {
        value_type: value_type.clone(),
        name: format!("agg:{}", call.name.to_ascii_lowercase()),
        distinct: call.distinct,
        binding: Some(call.source.binding().clone()),
        decimal_overflow_policy: None,
        cast_mode: None,
        argument_order: NormArgumentOrder::Ordered,
        order_by: order_by.into(),
        args: args.into(),
    };
    work.step()?;
    work.flush()?;
    Ok(Some(normalized))
}

/// Decide whether (and how) the query aggregate can be answered from the MV.
/// Returns None when not rewritable. No candidate is published before the
/// original scope observes its completed tail.
pub(crate) fn plan_rollup(
    query_group_by: &[ScalarId],
    query_aggregates: &[ScalarAggregateSpec],
    query_arena: &ScalarArena,
    query_base_names: &HashMap<ColumnId, String>,
    mv_agg: &SpjgAggregate,
    mv_outputs: &[SpjgOutput],
    mv_arena: &ScalarArena,
    mv_base_names: &HashMap<ColumnId, String>,
    control: &dyn PureCompileControl,
) -> Result<Option<RollupPlan>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
    let result = (|| {
        let mut q_keys = Vec::with_capacity(query_group_by.len());
        for expr in query_group_by {
            work.flush()?;
            let Some(key) = normalize(query_arena, *expr, query_base_names, control)? else {
                return Ok(None);
            };
            q_keys.push(key);
            work.step()?;
        }
        let mut m_keys = Vec::with_capacity(mv_agg.group_by.len());
        for expr in &mv_agg.group_by {
            work.flush()?;
            let Some(key) = normalize(mv_arena, *expr, mv_base_names, control)? else {
                return Ok(None);
            };
            m_keys.push(key);
            work.step()?;
        }
        for key in &q_keys {
            work.flush()?;
            if !norm_contains(&m_keys, key, control)? {
                return Ok(None);
            }
            work.step()?;
        }
        let mut equal = q_keys.len() == m_keys.len();
        if equal {
            for key in &m_keys {
                work.flush()?;
                if !norm_contains(&q_keys, key, control)? {
                    equal = false;
                    break;
                }
                work.step()?;
            }
        }

        // Exact overwrites preserve the original last materialized output.
        let mut mv_agg_by_norm = NormIndex::new();
        for (i, out) in mv_outputs.iter().enumerate() {
            if let SpjgOutputExpr::Aggregate(call) = &out.expr
                && let Some(n) = norm_agg(mv_arena, call, mv_base_names, &mut work)?
            {
                work.flush()?;
                mv_agg_by_norm.insert(n, i, control)?;
            }
            work.step()?;
        }
        let mut items = Vec::with_capacity(query_aggregates.len());
        for q in query_aggregates {
            work.step()?;
            if q.distinct {
                return Ok(None);
            }
            let Some(qn) = norm_agg(query_arena, q, query_base_names, &mut work)? else {
                return Ok(None);
            };
            work.flush()?;
            let Some(&mv_idx) = mv_agg_by_norm.get(&qn, control)? else {
                return Ok(None);
            };
            if equal {
                items.push(RollupItem {
                    mv_output_index: mv_idx,
                    rollup_fn: "",
                    needs_coalesce: false,
                });
                continue;
            }
            // Subtotals can hide an overflowing BIGINT input step or introduce
            // a new one. REAL subtotals also round the DOUBLE state before
            // the final addition. Both are reusable at the original grain.
            let binding = q.source.binding();
            if binding.aggregate_semantics() == Some(novarocks_functions::AggregateSemantics::Sum)
                && matches!(&binding.selected.result_type,
                    novarocks_functions::FunctionResultType::Scalar(result)
                        if matches!(result.data_type(), arrow::datatypes::DataType::Int64 | arrow::datatypes::DataType::Float32))
            {
                return Ok(None);
            }
            work.flush()?;
            let name = q.name.to_ascii_lowercase();
            work.step()?;
            work.flush()?;
            let (rollup_fn, is_count) = match name.as_str() {
                "sum" => ("sum", false),
                "min" => ("min", false),
                "max" => ("max", false),
                "count" => ("sum", true),
                _ => return Ok(None),
            };
            items.push(RollupItem {
                mv_output_index: mv_idx,
                rollup_fn,
                needs_coalesce: is_count,
            });
        }
        Ok(Some(RollupPlan {
            kind: if equal {
                RollupKind::Direct
            } else {
                RollupKind::Rollup
            },
            items,
        }))
    })();
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

#[cfg(test)]
mod tests;
