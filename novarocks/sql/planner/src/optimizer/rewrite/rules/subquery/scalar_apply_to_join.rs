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

//! `ScalarApplyToJoin` — ports StarRocks `ScalarApply2JoinRule`.
//!
//! Matches a scalar `Apply` and lowers it to joins:
//!
//! - **Uncorrelated** → cross join a guaranteed single row. Otherwise
//!   left join the checked inner so that no rows yield a typed NULL.
//!
//! - **Correlated, `need_check_max_rows=false`** (PushDownApplyAggFilter already
//!   ran; inner is a vector aggregate): `LEFT OUTER JOIN(left, right) ON
//!   correlation_conjuncts`, then a `Project`.
//!
//! - **Correlated, `need_check_max_rows=true`** (PushDownApplyFilter already
//!   ran; inner is NOT an aggregate): build a `GROUP BY corr-key` aggregate with
//!   `count(1)` and `any_value(scalar)`, `LEFT OUTER JOIN` on the correlation,
//!   then a `Project` that maps the Apply output column to `anyval` and adds an
//!   internal `assert_true(cnt IS NULL OR cnt <= 1, ...)` per-group row-check.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use arrow::datatypes::DataType;

use super::scalar_utils;
use crate::column_id::ColumnId;
use crate::common::ApplyKind;
use crate::common::{JoinKind, OutputColumn};
use crate::optimizer::operator::{
    AggregateOutputLayout, ApplyOp, AssertOneRowOp, LogicalAggregateOp, Operator, ProjectOp,
    ScalarProjectItem,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

pub(crate) struct ScalarApplyToJoin;

impl LogicalRewriteRule for ScalarApplyToJoin {
    fn name(&self) -> &'static str {
        "ScalarApplyToJoin"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Apply,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, expr: &OptExpr, ctx: &RewriteContext) -> bool {
        let _ = ctx;
        matches_apply_fields(apply_payload_after_pattern_gate(expr))
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        match apply_opt(expr, ctx, &mut arena)? {
            Some(new_expr) => Ok(RewriteResult::Changed(new_expr)),
            None => Ok(RewriteResult::Unchanged),
        }
    }
}

fn matches_apply_fields(apply: &ApplyOp) -> bool {
    apply.kind == ApplyKind::Scalar
}

fn apply_payload_after_pattern_gate(expr: &OptExpr) -> &ApplyOp {
    let Operator::LogicalApply(apply) = &expr.op else {
        unreachable!("ScalarApplyToJoin::matches requires Apply pattern pre-gate");
    };
    apply
}

fn apply_opt(
    expr: OptExpr,
    ctx: &mut RewriteContext,
    arena: &mut ScalarArena,
) -> Result<Option<OptExpr>, SqlCompileError> {
    let OptExpr {
        op,
        mut children,
        required_output_columns: _,
    } = expr;
    let Operator::LogicalApply(a) = op else {
        return Ok(None);
    };
    if a.kind != ApplyKind::Scalar {
        return Ok(None);
    }
    if children.len() != 2 {
        return Ok(None);
    }
    let right = children.remove(1);
    let left = children.remove(0);

    // --- Uncorrelated arm ---
    if a.correlation_column_ids.is_empty() {
        // The row-count assertion rejects multiple rows but never creates
        // a row. Preserve every input occurrence when the scalar is absent.
        let join_type = if inner_is_single_row(&right) {
            JoinKind::Cross
        } else {
            JoinKind::LeftOuter
        };
        let project_items = build_output_project_items(
            ctx.function_catalog(),
            arena,
            &left,
            &right,
            &a,
            join_type,
            ctx.decimal_overflow_policy(),
            &ctx.control_view(),
        )?;

        let inner_plan = if join_type == JoinKind::Cross {
            right
        } else {
            OptExpr::new(
                Operator::LogicalAssertOneRow(AssertOneRowOp(
                    // The error a failed assertion raises names what returned
                    // too many rows. Unnesting leaves no subquery text to
                    // quote, but the statement's own name for the value the
                    // subquery delivers is what the user wrote and what they
                    // will look for.
                    crate::planner::payload::PlanAssertOneRowNode::global_at_most_one(
                        a.output_column.name.clone(),
                    ),
                )),
                vec![right],
            )
        };
        let join = scalar_utils::join(left, inner_plan, join_type, None);
        let project = scalar_utils::simple_project(join, project_items);
        return Ok(Some(project));
    }

    // --- Correlation-not-yet-hoisted guard ---
    // If there are correlation ids but correlation_conjuncts is still empty,
    // the push-down rule hasn't fired yet — leave unchanged so it fires first.
    if a.correlation_conjuncts.is_empty() {
        return Ok(None);
    }

    // --- Correlated, no-check arm (PushDownApplyAggFilter ran) ---
    if !a.need_check_max_rows {
        let cond =
            scalar_utils::combine_and(arena, a.correlation_conjuncts.clone(), &ctx.control_view())?;
        let project_items = build_output_project_items(
            ctx.function_catalog(),
            arena,
            &left,
            &right,
            &a,
            JoinKind::LeftOuter,
            ctx.decimal_overflow_policy(),
            &ctx.control_view(),
        )?;

        let join = scalar_utils::join(left, right, JoinKind::LeftOuter, cond);
        let project = scalar_utils::simple_project(join, project_items);
        return Ok(Some(project));
    }

    // --- Correlated, with-check arm (PushDownApplyFilter ran) ---
    // Extract group keys from the correlation conjuncts' inner sides.
    let corr_ids: HashSet<ColumnId> = a.correlation_column_ids.iter().copied().collect();
    let mut group_by: Vec<ScalarId> = Vec::new();
    let mut seen_gk_ids: HashSet<ColumnId> = HashSet::new();
    for conj in &a.correlation_conjuncts {
        let Some((_, inner_side)) = scalar_utils::orient_eq(arena, *conj, &corr_ids) else {
            // Cannot orient the conjunct — fall back to ApplyException.
            return Ok(None);
        };
        let Some(column_id) = scalar_utils::is_column_ref(arena, inner_side) else {
            // Non-ColumnRef inner side is out of M1b scope.
            return Ok(None);
        };
        if seen_gk_ids.insert(column_id) {
            group_by.push(inner_side);
        }
    }

    // Mint cnt and anyval output column ids.
    let factory = ctx.column_ref_factory().ok_or_else(|| {
        SqlCompileError::Compilation("ScalarApplyToJoin requires ColumnRefFactory".to_string())
    })?;
    let mut factory = factory.borrow_mut();

    let inner_scalar_value_type = scalar_utils::opt_output_columns(&right, arena)
        .map_err(SqlCompileError::Compilation)?
        .into_iter()
        .find(|column| column.column_id == a.inner_output_column_id)
        .map(|column| column.value_type)
        .ok_or_else(|| {
            SqlCompileError::Compilation("missing scalar subquery output column".into())
        })?;

    let cnt_id = factory.create(
        None,
        "count(1)".to_string(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let anyval_id = factory.create(None, "any_value".to_string(), {
        let mut value_type = inner_scalar_value_type.clone();
        value_type = value_type
            .with_nullable(true)
            .expect("validated root NULL contract");
        value_type
    });
    // Mint internal assertion column id.
    let assert_id = factory.create(
        None,
        "__subquery_assertion".to_string(),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    );
    drop(factory);

    // Ensure the agg input exposes both group keys and the inner scalar output.
    // If a leading Project doesn't include the group key columns, extend it.
    // The analyzer's leading Project always selects the inner scalar column,
    // so any_value's arg (a.inner_output_column_id) always resolves without
    // needing explicit enforcement here.
    let agg_input = ensure_exposes_columns(right, &group_by, arena)?;

    // Build group-key OutputColumns (reuse existing column ids, do NOT mint).
    let agg_input_columns = scalar_utils::opt_output_columns(&agg_input, arena)
        .map_err(SqlCompileError::Compilation)?;
    let gk_output_cols: Vec<OutputColumn> = group_by
        .iter()
        .map(|expr| {
            let column_id = scalar_utils::is_column_ref(arena, *expr)
                .expect("group key was verified as ColumnRef above");
            scalar_utils::find_output_column(&agg_input_columns, column_id)
                .cloned()
                .ok_or_else(|| format!("missing group key output column {:?}", column_id))
        })
        .collect::<Result<Vec<_>, _>>()?;

    // Build the vector aggregate: group by corr-key, count(1), any_value(scalar).
    let inner_scalar_ref = arena.intern_observed(
        ScalarNode::ColumnRef(a.inner_output_column_id),
        inner_scalar_value_type.clone(),
        &ctx.control_view(),
    )?;
    let count_argument = scalar_utils::int_literal(arena, 1, &ctx.control_view())?;
    let count_resolved = crate::optimizer::scalar::resolve_aggregate_binding(
        ctx.function_catalog(),
        arena,
        "count",
        &[count_argument],
        &[],
        true,
        ctx.decimal_overflow_policy(),
        &ctx.control_view(),
    )?;
    let any_value_resolved = crate::optimizer::scalar::resolve_aggregate_binding(
        ctx.function_catalog(),
        arena,
        "any_value",
        &[inner_scalar_ref],
        &[],
        true,
        ctx.decimal_overflow_policy(),
        &ctx.control_view(),
    )?;
    if let Some(inner_column) =
        scalar_utils::find_output_column(&agg_input_columns, a.inner_output_column_id)
    {
        arena.remember_project_output_display(
            inner_column.column_id,
            None,
            inner_column.name.clone(),
        );
    };

    let mut agg_output_cols = gk_output_cols.clone();
    let cnt_output = OutputColumn {
        column_id: cnt_id,
        name: "count(1)".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    };
    let anyval_output = OutputColumn {
        column_id: anyval_id,
        name: "any_value".to_string(),
        value_type: {
            let mut value_type = inner_scalar_value_type.clone();
            value_type = value_type
                .with_nullable(true)
                .expect("validated root NULL contract");
            value_type
        },

        is_internal: false,
    };
    agg_output_cols.push(cnt_output.clone());
    agg_output_cols.push(anyval_output.clone());

    let output_layout = AggregateOutputLayout::new(
        agg_output_cols
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        agg_output_cols
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    let vector_agg = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            group_by,
            vec![
                scalar_utils::count_one_spec(arena, cnt_id, count_resolved, &ctx.control_view())?,
                scalar_utils::any_value_spec(inner_scalar_ref, anyval_id, any_value_resolved),
            ],
            output_layout,
            agg_output_cols,
        )),
        vec![agg_input],
    );

    // LEFT OUTER JOIN on the correlation conjuncts.
    let cond =
        scalar_utils::combine_and(arena, a.correlation_conjuncts.clone(), &ctx.control_view())?;
    let mut items = scalar_utils::left_project_items(&left, arena, &ctx.control_view())?;
    let join = scalar_utils::join(left, vector_agg, JoinKind::LeftOuter, cond);

    // Build the output project.
    // Items: all left columns (pass-through) + anyval item (scalar output) +
    // internal assert_true item (row-check).
    // Map output_column to anyval (the scalar subquery result).
    let anyval_ref = scalar_utils::column_ref(arena, &anyval_output, &ctx.control_view())?;
    items.push(ScalarProjectItem {
        expr: anyval_ref,
        output_name: a.output_column.name.clone(),
        output_column_id: a.output_column.column_id,
        expr_display: None,
    });

    // Build the assert_true condition: cnt IS NULL OR cnt <= 1
    let mut joined_cnt_output = cnt_output.clone();
    joined_cnt_output.value_type = joined_cnt_output
        .value_type
        .with_nullable(true)
        .expect("validated root NULL contract");
    let cnt_ref = scalar_utils::column_ref(arena, &joined_cnt_output, &ctx.control_view())?;
    let cnt_is_null = arena.intern_observed(
        ScalarNode::IsNull {
            child: cnt_ref,
            negated: false,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        &ctx.control_view(),
    )?;
    let one = scalar_utils::int_literal(arena, 1, &ctx.control_view())?;
    let cnt_le_1 = crate::optimizer::scalar::intern_scalar_operator(
        ctx.function_catalog(),
        arena,
        novarocks_scalar_types::OperatorFunction::LessThanOrEqual,
        [cnt_ref, one],
        ctx.decimal_overflow_policy(),
        &ctx.control_view(),
    )?;
    let assert_cond = crate::optimizer::scalar_expr::combine_disjuncts(
        arena,
        vec![cnt_is_null, cnt_le_1],
        &ctx.control_view(),
    )?
    .expect("row-count assertion has two disjuncts");
    let assert_expr = scalar_utils::assert_true(
        ctx.function_catalog(),
        arena,
        assert_cond,
        "correlate scalar subquery result must 1 row",
        ctx.decimal_overflow_policy(),
        &ctx.control_view(),
    )?;
    items.push(ScalarProjectItem {
        expr: assert_expr,
        output_name: "__subquery_assertion".to_string(),
        output_column_id: assert_id,
        expr_display: None,
    });

    let project = scalar_utils::simple_project(join, items);

    // The assertion project item is a regular Project item. PruneProjectColumns
    // preserves it via the assert_true carve-out: items whose expr is an
    // assert_true FunctionCall are never dropped, even when their output_column_id
    // is not referenced upstream. tag_required_columns also unions the assert_true
    // item's column refs (cnt) into child_needed so the count column survives
    // through the aggregate below.

    Ok(Some(project))
}

/// Only an exact cardinality of one is sufficient for a scalar cross join.
fn inner_is_single_row(plan: &OptExpr) -> bool {
    match &plan.op {
        Operator::LogicalAggregate(agg) => agg.group_by.is_empty(),
        Operator::LogicalProject(_) => inner_is_single_row(plan.unary_input()),
        Operator::LogicalValues(v) => v.rows.len() == 1,
        _ => false,
    }
}

fn build_output_project_items(
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    arena: &mut ScalarArena,
    left: &OptExpr,
    right: &OptExpr,
    apply: &ApplyOp,
    join_type: JoinKind,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<ScalarProjectItem>, SqlCompileError> {
    let inner_output_column_id = apply.inner_output_column_id;
    let output_col = &apply.output_column;
    let mut items = scalar_utils::left_project_items(left, arena, control)?;
    let inner_value_type = scalar_utils::opt_output_columns(right, arena)
        .map_err(SqlCompileError::Compilation)?
        .into_iter()
        .find(|column| column.column_id == inner_output_column_id)
        .map(|column| column.value_type)
        .ok_or_else(|| {
            SqlCompileError::Compilation("missing scalar subquery output column".into())
        })?;
    let inner_value_type = if join_type == JoinKind::LeftOuter {
        inner_value_type
            .with_nullable(true)
            .expect("validated root NULL contract")
    } else {
        inner_value_type
    };
    let inner_col_ref = arena.intern_observed(
        ScalarNode::ColumnRef(inner_output_column_id),
        inner_value_type,
        control,
    )?;

    let scalar_expr = if !apply.correlation_column_ids.is_empty()
        && scalar_utils::is_count_aggregate_result(right, arena, inner_output_column_id)
    {
        // Only a group introduced by decorrelation needs the empty COUNT value.
        scalar_utils::coalesce_count_zero(function_catalog, arena, inner_col_ref, policy, control)?
    } else {
        inner_col_ref
    };

    items.push(ScalarProjectItem {
        expr: scalar_expr,
        output_name: output_col.name.clone(),
        output_column_id: output_col.column_id,
        expr_display: None,
    });

    Ok(items)
}

/// Ensure the plan exposes the given group-key columns.
///
/// If the plan is a `Project` that already exposes all needed columns, return it
/// as-is. If the Project is missing some group keys, add pass-through items for them.
/// If there is no leading Project, return the plan as-is (Scan/Filter expose all
/// columns anyway).
///
/// The inner scalar output column need not be checked here: the analyzer's
/// leading Project always selects it, so any_value's arg resolves without
/// explicit enforcement.
fn ensure_exposes_columns(
    plan: OptExpr,
    group_by: &[ScalarId],
    arena: &mut ScalarArena,
) -> Result<OptExpr, String> {
    let Operator::LogicalProject(project) = &plan.op else {
        return Ok(plan);
    };
    let projected_ids: HashSet<ColumnId> = project
        .items
        .iter()
        .map(|item| item.output_column_id)
        .collect();
    let child = plan.unary_input();
    let child_columns = scalar_utils::opt_output_columns(child, arena)?;

    let mut new_items = project.items.clone();
    for group_key in group_by {
        let Some(column_id) = scalar_utils::is_column_ref(arena, *group_key) else {
            continue;
        };
        if projected_ids.contains(&column_id) {
            continue;
        }
        let output_column = scalar_utils::find_output_column(&child_columns, column_id)
            .cloned()
            .unwrap_or_else(|| OutputColumn {
                column_id,
                name: format!("col_{}", column_id.0),
                value_type: arena.value_type(*group_key).clone(),

                is_internal: false,
            });
        new_items.push(ScalarProjectItem {
            expr: *group_key,
            output_name: output_column.name,
            output_column_id: column_id,
            expr_display: None,
        });
    }

    if new_items.len() == project.items.len() {
        return Ok(plan);
    }

    let mut children = plan.children;
    let child = children
        .pop()
        .ok_or_else(|| "LogicalProject must have one child".to_string())?;
    Ok(OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: new_items,
            output_qualifier: project.output_qualifier.clone(),
        }),
        vec![child],
    ))
}

#[cfg(test)]
mod tests;
