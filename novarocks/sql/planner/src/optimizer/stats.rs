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

//! Statistics derivation for Memo groups.
//!
//! Mirrors the logic in `sql::optimizer::cardinality` but operates on
//! Memo operators (`MExpr`) and reads child statistics from group logical
//! properties instead of recursing the `LogicalPlanNode` tree.

use crate::compiler::SqlCompileError;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::collections::HashMap;

use super::estimate::ndv::{agg_group_rows, cap_ndv_at_rows};
use super::estimate::selectivity::{apply_filter, range_column_and_bound};
use super::memo::{GroupId, JoinTree, MExpr, Memo};
use super::operator::Operator;
use crate::column_id::ColumnId;
use crate::common::{BinOp, JoinKind, LiteralValue, OutputColumn};
use crate::optimizer::estimate::arith::{damped_conjunction, sat_add};
use crate::optimizer::estimate::cardinality::{
    JoinCardInput, estimate_join_cardinality, except_rows, intersect_rows, union_all_rows,
    union_distinct_rows,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::statistics::*;
use crate::optimizer::stats_input::{OptimizerStatsInput, StatsSource};

// Neutral fallback used only when no real base table statistics are available.
const MISSING_BASE_ROW_COUNT_FALLBACK: f64 = 100_000.0;

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Remap a CTE producer group's column statistics onto a consume's output
/// columns. Producer and consume output columns line up positionally (the
/// consume re-exposes the producer's projection under fresh column ids), so a
/// producer stat at position `i` is rekeyed to the consume column at the same
/// position. Without this, join keys on a CTE consume carry no NDV and a
/// self-join of the same CTE (tpc-ds q4/q11/q31/q74) degrades to a
/// cross-product, exploding the row-count estimate.
fn remap_cte_consume_column_statistics(
    props: &super::memo::LogicalProperties,
    consume_output_columns: &[OutputColumn],
) -> HashMap<ColumnId, ColumnStatistic> {
    let mut remapped = HashMap::with_capacity(consume_output_columns.len());
    for (producer_col, consume_col) in props
        .output_columns
        .iter()
        .zip(consume_output_columns.iter())
    {
        if let Some(stat) = props.column_statistics.get(&producer_col.column_id) {
            remapped.insert(consume_col.column_id, stat.clone());
        }
    }
    remapped
}

/// Derive [`Statistics`] for a single `MExpr` using child group statistics
/// already stored in `memo.groups[child].logical_props`.
pub(crate) fn derive_statistics(
    expr: &MExpr,
    memo: &Memo,
    stats_input: &OptimizerStatsInput,
    work: &mut CompileCheckpoints<'_>,
    control: &dyn PureCompileControl,
) -> Result<Statistics, SqlCompileError> {
    work.step()?;
    control.checkpoint(CompilePhase::Validate, 0)?;
    // Non-VALUES operator helpers remain opaque. These surrounding observations
    // do not establish their internal work, growth, or host authorization.
    let result: Result<Statistics, SqlCompileError> = (|| {
        Ok(match &expr.op {
            // -- Leaf operators (no children) --
            Operator::LogicalScan(scan) => derive_scan(scan, &memo.scalars, stats_input, work)?,
            // Optimization sees the declaration only; snapshot rows are not statistics.
            Operator::LogicalSystemTable(table) | Operator::PhysicalSystemTable(table) => {
                Statistics {
                    output_row_count: MISSING_BASE_ROW_COUNT_FALLBACK,
                    row_count_confidence: Confidence::Fallback,
                    column_statistics: table
                        .columns
                        .iter()
                        .map(|column| (column.column_id, ColumnStatistic::unknown()))
                        .collect(),
                }
            }
            Operator::LogicalValues(vals) => Statistics {
                output_row_count: vals.rows.len() as f64,
                row_count_confidence: Confidence::Exact,
                column_statistics: values_column_statistics_scalar(
                    &memo.scalars,
                    &vals.rows,
                    &vals.columns,
                    control,
                    work,
                )?,
            },
            Operator::LogicalGenerateSeries(gs) => Statistics {
                output_row_count: generate_series_row_count_f64(gs.start, gs.end, gs.step),
                row_count_confidence: Confidence::Exact,
                column_statistics: generate_series_column_statistics(
                    gs.output_column_id,
                    gs.start,
                    gs.end,
                    gs.step,
                ),
            },
            Operator::LogicalTableFunction(tf) => {
                derive_table_function_stats(tf.is_left_join, expr, memo)
            }
            Operator::LogicalCTEConsume(cte) => {
                // Look up the CTEProduce group's row count from the memo.
                if let Some(&produce_group_id) = memo.cte_produce_groups.get(&cte.cte_id) {
                    if let Some(ref props) = memo.groups[produce_group_id].logical_props {
                        Statistics {
                            output_row_count: props.row_count,
                            row_count_confidence: Confidence::Estimated,
                            column_statistics: remap_cte_consume_column_statistics(
                                props,
                                &cte.output_columns,
                            ),
                        }
                    } else {
                        // CTEProduce group not yet derived (should not happen in bottom-up order).
                        Statistics {
                            output_row_count: 10_000.0,
                            row_count_confidence: Confidence::Fallback,
                            column_statistics: HashMap::new(),
                        }
                    }
                } else {
                    // No mapping found; conservative fallback.
                    Statistics {
                        output_row_count: 10_000.0,
                        row_count_confidence: Confidence::Fallback,
                        column_statistics: HashMap::new(),
                    }
                }
            }
            Operator::LogicalCTEAnchor(_) => child_statistics(memo, &expr.children, 1),

            // -- Unary operators (single child) --
            Operator::LogicalFilter(filter) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let selectivity = estimate_selectivity_scalar(
                    &memo.scalars,
                    filter.predicate,
                    &child_stats.column_statistics,
                    work,
                )?;
                let (output_rows, row_count_confidence) = apply_filter(
                    child_stats.output_row_count,
                    child_stats.row_count_confidence,
                    selectivity,
                );
                let mut column_statistics = child_stats.column_statistics;
                for stat in column_statistics.values_mut() {
                    cap_stat_ndv_at_rows(stat, output_rows);
                }
                Statistics {
                    output_row_count: output_rows,
                    row_count_confidence,
                    column_statistics,
                }
            }

            Operator::LogicalProject(proj) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let projected: HashMap<ColumnId, ColumnStatistic> = proj
                    .items
                    .iter()
                    .filter_map(|item| {
                        extract_column_id_scalar(&memo.scalars, item.expr)
                            .and_then(|column_id| child_stats.column_statistics.get(&column_id))
                            .cloned()
                            .map(|cs| (item.output_column_id, cs))
                    })
                    .collect();
                Statistics {
                    output_row_count: child_stats.output_row_count,
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: projected,
                }
            }

            Operator::LogicalAggregate(agg) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                if agg.group_by.is_empty() {
                    return Ok(Statistics {
                        output_row_count: 1.0,
                        row_count_confidence: Confidence::Estimated,
                        column_statistics: HashMap::new(),
                    });
                }
                let group_key_ndvs: Vec<f64> = agg
                    .group_by
                    .iter()
                    .map(|gb_expr| {
                        get_expr_ndv_scalar(&memo.scalars, *gb_expr, &child_stats.column_statistics)
                    })
                    .collect();
                let output_rows = agg_group_rows(&group_key_ndvs, child_stats.output_row_count);
                let column_statistics = aggregate_group_column_statistics_scalar(
                    &memo.scalars,
                    &agg.group_by,
                    &agg.output_columns,
                    &child_stats,
                    output_rows,
                );
                Statistics {
                    output_row_count: output_rows,
                    row_count_confidence: Confidence::derive(
                        &[child_stats.row_count_confidence],
                        false,
                    ),
                    column_statistics,
                }
            }

            Operator::LogicalSort(_) => {
                // Sort preserves row count.
                child_statistics(memo, &expr.children, 0)
            }

            Operator::LogicalTopN(topn) => {
                // TopN limits output rows to at most limit+offset.
                let child_stats = child_statistics(memo, &expr.children, 0);
                let limit_rows = match (topn.limit, topn.offset) {
                    (Some(l), Some(o)) => {
                        ((l as f64) + (o as f64)).min(child_stats.output_row_count)
                    }
                    (Some(l), None) => (l as f64).min(child_stats.output_row_count),
                    _ => child_stats.output_row_count,
                };
                Statistics {
                    output_row_count: limit_rows.max(0.0),
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: child_stats.column_statistics,
                }
            }

            Operator::LogicalLimit(limit) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let output_rows = if let Some(lim) = limit.limit {
                    (lim as f64).min(child_stats.output_row_count)
                } else {
                    child_stats.output_row_count
                };
                Statistics {
                    output_row_count: output_rows.max(0.0),
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: child_stats.column_statistics,
                }
            }

            Operator::LogicalWindow(window) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                derive_window_statistics_scalar(
                    child_stats,
                    window.window_exprs.len(),
                    &window.output_columns,
                )
            }

            Operator::LogicalRepeat(repeat) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let repeat_times = repeat.repeat_column_ref_list.len() as f64;
                Statistics {
                    output_row_count: child_stats.output_row_count * repeat_times,
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: child_stats.column_statistics,
                }
            }

            Operator::LogicalChangeEventExpand(expand) => {
                derive_change_event_expand_statistics(expand, expr, memo)
            }

            Operator::LogicalCTEProduce(_) => {
                // Passthrough child stats.
                child_statistics(memo, &expr.children, 0)
            }

            // -- Binary / multi-child operators --
            Operator::LogicalJoin(join) => {
                let left_stats = child_statistics(memo, &expr.children, 0);
                let right_stats = child_statistics(memo, &expr.children, 1);
                derive_join(join, &memo.scalars, &left_stats, &right_stats, work)?
            }

            Operator::LogicalUnion(union_op) => derive_set_op_statistics(
                memo,
                &expr.children,
                &union_op.output_columns,
                SetOpKind::Union { all: union_op.all },
            ),

            Operator::LogicalIntersect(intersect_op) => derive_set_op_statistics(
                memo,
                &expr.children,
                &intersect_op.output_columns,
                SetOpKind::Intersect,
            ),

            Operator::LogicalExcept(except_op) => derive_set_op_statistics(
                memo,
                &expr.children,
                &except_op.output_columns,
                SetOpKind::Except,
            ),

            // -- Physical operators: derive the same way as their logical counterparts --
            Operator::PhysicalScan(scan) => derive_scan(scan, &memo.scalars, stats_input, work)?,

            Operator::PhysicalFilter(filter) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let selectivity = estimate_selectivity_scalar(
                    &memo.scalars,
                    filter.predicate,
                    &child_stats.column_statistics,
                    work,
                )?;
                let (output_rows, row_count_confidence) = apply_filter(
                    child_stats.output_row_count,
                    child_stats.row_count_confidence,
                    selectivity,
                );
                let mut column_statistics = child_stats.column_statistics;
                for stat in column_statistics.values_mut() {
                    cap_stat_ndv_at_rows(stat, output_rows);
                }
                Statistics {
                    output_row_count: output_rows,
                    row_count_confidence,
                    column_statistics,
                }
            }

            Operator::PhysicalProject(proj) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let projected: HashMap<ColumnId, ColumnStatistic> = proj
                    .items
                    .iter()
                    .filter_map(|item| {
                        extract_column_id_scalar(&memo.scalars, item.expr)
                            .and_then(|column_id| child_stats.column_statistics.get(&column_id))
                            .cloned()
                            .map(|cs| (item.output_column_id, cs))
                    })
                    .collect();
                Statistics {
                    output_row_count: child_stats.output_row_count,
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: projected,
                }
            }

            Operator::PhysicalHashAggregate(agg) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                if agg.group_by.is_empty() {
                    return Ok(Statistics {
                        output_row_count: 1.0,
                        row_count_confidence: Confidence::Estimated,
                        column_statistics: HashMap::new(),
                    });
                }
                let group_key_ndvs: Vec<f64> = agg
                    .group_by
                    .iter()
                    .map(|gb_expr| {
                        get_expr_ndv_scalar(&memo.scalars, *gb_expr, &child_stats.column_statistics)
                    })
                    .collect();
                let output_rows = agg_group_rows(&group_key_ndvs, child_stats.output_row_count);
                let column_statistics = aggregate_group_column_statistics_scalar(
                    &memo.scalars,
                    &agg.group_by,
                    &agg.output_columns,
                    &child_stats,
                    output_rows,
                );
                Statistics {
                    output_row_count: output_rows,
                    row_count_confidence: Confidence::derive(
                        &[child_stats.row_count_confidence],
                        false,
                    ),
                    column_statistics,
                }
            }

            Operator::PhysicalHashJoin(join) => {
                let left_stats = child_statistics(memo, &expr.children, 0);
                let right_stats = child_statistics(memo, &expr.children, 1);
                #[expect(
                    clippy::type_complexity,
                    reason = "The tuple mirrors the independent statistics facts returned to the estimator."
                )]
                let eq_key_ndvs: Vec<(
                    f64,
                    f64,
                    Confidence,
                    Option<(ColumnId, ColumnId)>,
                )> = join
                    .condition
                    .keys()
                    .iter()
                    .map(|eq| {
                        let eq_key_pair = extract_column_id_scalar(&memo.scalars, eq.left)
                            .zip(extract_column_id_scalar(&memo.scalars, eq.right));
                        let (left_ndv, left_confidence) = best_join_key_ndv_scalar(
                            &memo.scalars,
                            eq.left,
                            &left_stats.column_statistics,
                            &right_stats.column_statistics,
                        );
                        let (right_ndv, right_confidence) = best_join_key_ndv_scalar(
                            &memo.scalars,
                            eq.right,
                            &right_stats.column_statistics,
                            &left_stats.column_statistics,
                        );
                        (
                            left_ndv,
                            right_ndv,
                            left_confidence.combine(right_confidence),
                            eq_key_pair,
                        )
                    })
                    .collect();
                let mut eq_key_ndvs_for_cardinality = Vec::new();
                let mut eq_key_pairs = Vec::new();
                for (left_ndv, right_ndv, confidence, pair) in eq_key_ndvs {
                    eq_key_ndvs_for_cardinality.push((left_ndv, right_ndv, confidence));
                    if let Some(pair) = pair {
                        eq_key_pairs.push(pair);
                    }
                }

                let (output_rows, row_count_confidence) =
                    estimate_join_cardinality(&JoinCardInput {
                        left: (left_stats.output_row_count, left_stats.row_count_confidence),
                        right: (
                            right_stats.output_row_count,
                            right_stats.row_count_confidence,
                        ),
                        kind: join.join_type,
                        eq_key_ndvs: eq_key_ndvs_for_cardinality,
                        non_equi_selectivity: None,
                    });

                let column_statistics = merge_join_column_statistics(
                    &left_stats,
                    &right_stats,
                    output_rows,
                    row_count_confidence,
                    join.join_type,
                    &eq_key_pairs,
                );
                Statistics {
                    output_row_count: output_rows,
                    row_count_confidence,
                    column_statistics,
                }
            }

            Operator::PhysicalNestLoopJoin(join) => {
                let left_stats = child_statistics(memo, &expr.children, 0);
                let right_stats = child_statistics(memo, &expr.children, 1);
                let non_equi_selectivity = join
                    .condition
                    .map(|cond| -> Result<_, SqlCompileError> {
                        Ok((
                            estimate_selectivity_scalar(
                                &memo.scalars,
                                cond,
                                &left_stats.column_statistics,
                                work,
                            )?,
                            Confidence::Estimated,
                        ))
                    })
                    .transpose()?;
                let eq_key_pairs =
                    collect_equi_join_column_pairs_scalar(&memo.scalars, join.condition);

                let (output_rows, row_count_confidence) =
                    estimate_join_cardinality(&JoinCardInput {
                        left: (left_stats.output_row_count, left_stats.row_count_confidence),
                        right: (
                            right_stats.output_row_count,
                            right_stats.row_count_confidence,
                        ),
                        kind: join.join_type,
                        eq_key_ndvs: Vec::new(),
                        non_equi_selectivity,
                    });

                let column_statistics = merge_join_column_statistics(
                    &left_stats,
                    &right_stats,
                    output_rows,
                    row_count_confidence,
                    join.join_type,
                    &eq_key_pairs,
                );
                Statistics {
                    output_row_count: output_rows,
                    row_count_confidence,
                    column_statistics,
                }
            }

            Operator::PhysicalSort(sort) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                if let Some(k) = sort.partition_limit {
                    let output_rows = sort_partition_limit_output_rows_scalar(
                        &memo.scalars,
                        child_stats.output_row_count,
                        &sort.analytic_partition_exprs,
                        &child_stats.column_statistics,
                        k,
                    );
                    Statistics {
                        output_row_count: output_rows,
                        row_count_confidence: Confidence::Estimated,
                        column_statistics: child_stats.column_statistics,
                    }
                } else {
                    child_stats
                }
            }

            Operator::PhysicalTopN(topn) => {
                // TopN limits output rows to at most limit+offset.
                let child_stats = child_statistics(memo, &expr.children, 0);
                let limit_rows = match (topn.limit, topn.offset) {
                    (Some(l), Some(o)) => {
                        ((l as f64) + (o as f64)).min(child_stats.output_row_count)
                    }
                    (Some(l), None) => (l as f64).min(child_stats.output_row_count),
                    _ => child_stats.output_row_count,
                };
                Statistics {
                    output_row_count: limit_rows.max(0.0),
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: child_stats.column_statistics,
                }
            }

            Operator::PhysicalLimit(limit) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let output_rows = if let Some(lim) = limit.limit {
                    (lim as f64).min(child_stats.output_row_count)
                } else {
                    child_stats.output_row_count
                };
                Statistics {
                    output_row_count: output_rows.max(0.0),
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: child_stats.column_statistics,
                }
            }

            Operator::PhysicalWindow(window) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                derive_window_statistics_scalar(
                    child_stats,
                    window.window_exprs.len(),
                    &window.output_columns,
                )
            }

            Operator::PhysicalDistribution(_) => {
                // Distribution enforcer preserves row count.
                child_statistics(memo, &expr.children, 0)
            }

            Operator::PhysicalCTEProduce(_) => child_statistics(memo, &expr.children, 0),

            Operator::PhysicalCTEConsume(cte) => {
                // Look up the CTEProduce group's row count from the memo.
                if let Some(&produce_group_id) = memo.cte_produce_groups.get(&cte.cte_id) {
                    if let Some(ref props) = memo.groups[produce_group_id].logical_props {
                        Statistics {
                            output_row_count: props.row_count,
                            row_count_confidence: Confidence::Estimated,
                            column_statistics: remap_cte_consume_column_statistics(
                                props,
                                &cte.output_columns,
                            ),
                        }
                    } else {
                        Statistics {
                            output_row_count: 10_000.0,
                            row_count_confidence: Confidence::Fallback,
                            column_statistics: HashMap::new(),
                        }
                    }
                } else {
                    Statistics {
                        output_row_count: 10_000.0,
                        row_count_confidence: Confidence::Fallback,
                        column_statistics: HashMap::new(),
                    }
                }
            }

            Operator::PhysicalCTEAnchor(_) => child_statistics(memo, &expr.children, 1),

            Operator::PhysicalRepeat(repeat) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                let repeat_times = repeat.repeat_column_ref_list.len() as f64;
                Statistics {
                    output_row_count: child_stats.output_row_count * repeat_times,
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: child_stats.column_statistics,
                }
            }

            Operator::LogicalPersistentGroupingHash(_)
            | Operator::PhysicalPersistentGroupingHash(_) => {
                child_statistics(memo, &expr.children, 0)
            }
            Operator::LogicalContentApply(_) | Operator::PhysicalContentApply(_) => {
                let weighted = child_statistics(memo, &expr.children, 0);
                Statistics {
                    output_row_count: weighted.output_row_count,
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: HashMap::new(),
                }
            }
            Operator::PhysicalChangeEventExpand(expand) => {
                derive_change_event_expand_statistics(expand, expr, memo)
            }

            Operator::PhysicalUnion(union_op) => derive_set_op_statistics(
                memo,
                &expr.children,
                &union_op.output_columns,
                SetOpKind::Union { all: union_op.all },
            ),

            Operator::PhysicalIntersect(intersect_op) => derive_set_op_statistics(
                memo,
                &expr.children,
                &intersect_op.output_columns,
                SetOpKind::Intersect,
            ),

            Operator::PhysicalExcept(except_op) => derive_set_op_statistics(
                memo,
                &expr.children,
                &except_op.output_columns,
                SetOpKind::Except,
            ),

            Operator::PhysicalValues(vals) => Statistics {
                output_row_count: vals.rows.len() as f64,
                row_count_confidence: Confidence::Exact,
                column_statistics: values_column_statistics_scalar(
                    &memo.scalars,
                    &vals.rows,
                    &vals.columns,
                    control,
                    work,
                )?,
            },

            Operator::PhysicalGenerateSeries(gs) => Statistics {
                output_row_count: generate_series_row_count_f64(gs.start, gs.end, gs.step),
                row_count_confidence: Confidence::Exact,
                column_statistics: generate_series_column_statistics(
                    gs.output_column_id,
                    gs.start,
                    gs.end,
                    gs.step,
                ),
            },
            Operator::PhysicalTableFunction(tf) => {
                derive_table_function_stats(tf.is_left_join, expr, memo)
            }

            Operator::LogicalAssertOneRow(_) | Operator::PhysicalAssertOneRow(_) => {
                let child_stats = child_statistics(memo, &expr.children, 0);
                Statistics {
                    output_row_count: child_stats.output_row_count.min(1.0),
                    row_count_confidence: Confidence::Estimated,
                    column_statistics: child_stats.column_statistics,
                }
            }

            // Apply and IMV markers are eliminated by the rewrite stage before
            // statistics derivation. Reaching here indicates a planner bug.
            Operator::LogicalApply(_) => {
                unreachable!(
                    "Apply operator must be eliminated by SubqueryRewrite before statistics derivation"
                )
            }
            Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => {
                unreachable!(
                    "IMV marker operators must be eliminated by the IMV rewrite stage before statistics derivation"
                )
            }
        })
    })();
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    // The caller owns this scope. Flush its actual completed work on ordinary
    // failure as well as success before publishing any candidate statistics.
    work.flush()?;
    control.checkpoint(CompilePhase::Validate, 0)?;
    result
}

pub(crate) fn derive_opt_expr_statistics(
    expr: &OptExpr,
    arena: &ScalarArena,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<Statistics, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    let mut memo =
        Memo::with_scalar_arena(ScalarArena::with_constant_policy(arena.constant_policy()));
    // The arena clone remains opaque; this is observation around the existing
    // operation, not a claim of cooperative work inside its allocations.
    memo.scalars = arena.clone();
    control.checkpoint(CompilePhase::Validate, 0)?;
    let root_group = super::memo_copy::opt_expr_to_memo(expr, &mut memo, control)?;
    derive_group_statistics(&mut memo, stats_input, control)?;
    let result = memo
        .groups
        .get(root_group)
        .and_then(|group| group.logical_props.as_ref())
        .map(|props| Statistics {
            output_row_count: props.row_count,
            row_count_confidence: props.row_count_confidence,
            column_statistics: props.column_statistics.clone(),
        })
        .unwrap_or_else(|| Statistics {
            output_row_count: 1.0,
            row_count_confidence: Confidence::Fallback,
            column_statistics: HashMap::new(),
        });
    control.checkpoint(CompilePhase::Validate, 0)?;
    Ok(result)
}

const DEFAULT_EXPR_NDV: f64 = 10.0;
const DEFAULT_JOIN_KEY_NDV: f64 = 40.0;
const UNKNOWN_JOIN_RESIDUAL_EQ_FILTER: f64 = 0.5;

#[derive(Default)]
struct ScalarJoinConditionEstimate {
    eq_key_ndvs: Vec<(f64, f64, Confidence)>,
    eq_key_pairs: Vec<(ColumnId, ColumnId)>,
    residual_selectivity: Option<(f64, Confidence)>,
}

fn best_join_key_ndv_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    primary_stats: &HashMap<ColumnId, ColumnStatistic>,
    secondary_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> (f64, Confidence) {
    let primary = get_join_key_ndv_with_confidence_scalar(arena, expr, primary_stats);
    let secondary = get_join_key_ndv_with_confidence_scalar(arena, expr, secondary_stats);
    match (
        primary.1 == Confidence::Fallback,
        secondary.1 == Confidence::Fallback,
    ) {
        (false, true) => primary,
        (true, false) => secondary,
        _ if secondary.0 > primary.0 => secondary,
        _ => primary,
    }
}

fn extract_column_id_scalar(arena: &ScalarArena, expr: ScalarId) -> Option<ColumnId> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) if *column_id != ColumnId::UNSET => Some(*column_id),
        ScalarNode::Cast { child, .. } | ScalarNode::Nested(child) => {
            extract_column_id_scalar(arena, *child)
        }
        _ => None,
    }
}

fn derive_change_event_expand_statistics(
    expand: &super::operator::ChangeEventExpandOp,
    expr: &MExpr,
    memo: &Memo,
) -> Statistics {
    let child_stats = child_statistics(memo, &expr.children, 0);
    let event_count = expand.events.len() as f64;
    let output_rows = child_stats.output_row_count * event_count;
    let mut column_statistics = HashMap::new();
    for event in &expand.events {
        for assignment in &event.assignments {
            let Some(expr) = assignment.expr else {
                continue;
            };
            let Some(input_id) = extract_column_id_scalar(&memo.scalars, expr) else {
                continue;
            };
            if let Some(stat) = child_stats.column_statistics.get(&input_id) {
                column_statistics.insert(assignment.output_column_id, stat.clone());
            }
        }
    }
    Statistics {
        output_row_count: output_rows,
        row_count_confidence: Confidence::Estimated,
        column_statistics,
    }
}

fn get_expr_ndv_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> f64 {
    real_expr_ndv_scalar(arena, expr, column_stats)
        .map(|(ndv, _)| ndv)
        .unwrap_or(DEFAULT_EXPR_NDV)
}

fn get_join_key_ndv_with_confidence_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> (f64, Confidence) {
    real_expr_ndv_scalar(arena, expr, column_stats)
        .unwrap_or((DEFAULT_JOIN_KEY_NDV, Confidence::Fallback))
}

fn real_expr_ndv_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> Option<(f64, Confidence)> {
    if let Some(column_id) = extract_column_id_scalar(arena, expr)
        && let Some(cs) = column_stats.get(&column_id)
        && let Some((ndv, confidence)) = cs.trusted_ndv()
    {
        return Some((ndv, confidence));
    }
    None
}

fn estimate_selectivity_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<f64, SqlCompileError> {
    let node = arena.node(expr);
    work.step()?;
    if let Some(operand) = crate::common::negation::scalar_boolean_operand(arena, expr) {
        return Ok(1.0 - estimate_selectivity_scalar(arena, operand, column_stats, work)?);
    }
    if let Some((probe, candidates)) = crate::common::binary_operator::scalar_in_list(arena, expr) {
        let ndv = extract_column_id_scalar(arena, probe)
            .and_then(|column_id| column_stats.get(&column_id))
            .and_then(ColumnStatistic::trusted_ndv_value);
        return Ok(ndv.map_or(IN_PREDICATE_DEFAULT_FILTER, |ndv| {
            (candidates.len() as f64 / ndv).min(1.0)
        }));
    }
    if let Some((op, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
    {
        return match op {
            BinOp::Eq | BinOp::EqForNull => {
                estimate_eq_selectivity_scalar(arena, left, right, column_stats, work)
            }
            BinOp::Ne => {
                Ok(1.0 - estimate_eq_selectivity_scalar(arena, left, right, column_stats, work)?)
            }
            BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                estimate_range_selectivity_scalar(arena, left, right, op, column_stats, work)
            }
            _ => Ok(PREDICATE_UNKNOWN_FILTER),
        };
    }
    Ok(match node {
        ScalarNode::BooleanConnective {
            left, op, right, ..
        } => match *op {
            crate::common::BooleanOp::And => {
                let mut conjuncts = Vec::new();
                flatten_and_scalar(arena, expr, &mut conjuncts, work)?;
                let mut sels = Vec::new();
                for conjunct in conjuncts {
                    sels.push(estimate_selectivity_scalar(
                        arena,
                        conjunct,
                        column_stats,
                        work,
                    )?);
                    work.step()?;
                }
                observed_damped_conjunction(&sels, work)?
            }
            crate::common::BooleanOp::ExpandedConjunction
            | crate::common::BooleanOp::ExpandedNegatedConjunction => {
                estimate_selectivity_scalar(arena, *left, column_stats, work)?
                    * estimate_selectivity_scalar(arena, *right, column_stats, work)?
            }
            crate::common::BooleanOp::Or => {
                let l = estimate_selectivity_scalar(arena, *left, column_stats, work)?;
                let r = estimate_selectivity_scalar(arena, *right, column_stats, work)?;
                l + r - l * r
            }
        },
        ScalarNode::IsNull { child, negated } => {
            let col_id = extract_column_id_scalar(arena, *child);
            let null_frac = col_id
                .and_then(|column_id| column_stats.get(&column_id))
                .map(|cs| {
                    if cs.nulls_fraction > 0.0 {
                        cs.nulls_fraction
                    } else {
                        IS_NULL_FILTER
                    }
                })
                .unwrap_or(IS_NULL_FILTER);
            if *negated { 1.0 - null_frac } else { null_frac }
        }
        ScalarNode::Nested(inner) => {
            estimate_selectivity_scalar(arena, *inner, column_stats, work)?
        }
        _ => PREDICATE_UNKNOWN_FILTER,
    })
}

fn observed_damped_conjunction(
    selectivities: &[f64],
    work: &mut CompileCheckpoints<'_>,
) -> Result<f64, SqlCompileError> {
    // Keep the existing sort and arithmetic, including non-finite filtering.
    // These boundaries do not prove cooperation inside that library helper.
    work.flush()?;
    let result = damped_conjunction(selectivities);
    work.flush()?;
    Ok(result)
}

fn flatten_and_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    out: &mut Vec<ScalarId>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        match arena.node(expr) {
            ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::And,
                left,
                right,
                ..
            } => {
                pending.push(*right);
                pending.push(*left);
            }
            ScalarNode::Nested(inner) => pending.push(*inner),
            _ => out.push(expr),
        }
        work.step()?;
    }
    Ok(())
}

fn estimate_eq_selectivity_scalar(
    arena: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<f64, SqlCompileError> {
    if let Some((column_id, column_expr, literal_expr)) =
        extract_column_literal_pair_scalar(arena, left, right, work)?
        && let Some(cs) = column_stats.get(&column_id)
    {
        if let Some(ndv) = cs.trusted_ndv_value() {
            return Ok(1.0 / ndv);
        }
        if let Some(selectivity) =
            discrete_domain_equality_selectivity_scalar(arena, column_expr, literal_expr, cs, work)?
        {
            return Ok(selectivity);
        }
    }
    Ok(PREDICATE_UNKNOWN_FILTER)
}

fn extract_column_literal_pair_scalar(
    arena: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<(ColumnId, ScalarId, ScalarId)>, SqlCompileError> {
    if let Some(column_id) = extract_column_id_scalar(arena, left)
        && scalar_literal_f64(arena, right, work)?.is_some()
    {
        return Ok(Some((column_id, left, right)));
    }
    if let Some(column_id) = extract_column_id_scalar(arena, right)
        && scalar_literal_f64(arena, left, work)?.is_some()
    {
        return Ok(Some((column_id, right, left)));
    }
    Ok(None)
}

fn discrete_domain_equality_selectivity_scalar(
    arena: &ScalarArena,
    column_expr: ScalarId,
    literal_expr: ScalarId,
    stat: &ColumnStatistic,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<f64>, SqlCompileError> {
    if !is_discrete_numeric_domain(arena.data_type(column_expr)) {
        return Ok(None);
    }
    let min = stat.min_value;
    let max = stat.max_value;
    if !min.is_finite() || !max.is_finite() || max < min {
        return Ok(None);
    }
    let Some(value) = scalar_literal_f64(arena, literal_expr, work)? else {
        return Ok(None);
    };
    if value < min || value > max {
        return Ok(Some(0.0));
    }
    let domain_width = (max.floor() - min.ceil() + 1.0).max(1.0);
    Ok(Some((1.0 / domain_width).clamp(0.0, 1.0)))
}

fn is_discrete_numeric_domain(data_type: &arrow::datatypes::DataType) -> bool {
    matches!(
        data_type,
        arrow::datatypes::DataType::Boolean
            | arrow::datatypes::DataType::Int8
            | arrow::datatypes::DataType::Int16
            | arrow::datatypes::DataType::Int32
            | arrow::datatypes::DataType::Int64
            | arrow::datatypes::DataType::UInt8
            | arrow::datatypes::DataType::UInt16
            | arrow::datatypes::DataType::UInt32
            | arrow::datatypes::DataType::UInt64
            | arrow::datatypes::DataType::Date32
    )
}

fn estimate_range_selectivity_scalar(
    arena: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
    op: BinOp,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<f64, SqlCompileError> {
    let (col_id, literal, op) = range_column_and_bound(arena, left, right, op);
    let literal_val = scalar_literal_f64(arena, literal, work)?;
    if let (Some(column_id), Some(val)) = (col_id, literal_val)
        && let Some(cs) = column_stats.get(&column_id)
    {
        let min = cs.min_value;
        let max = cs.max_value;
        if min.is_finite() && max.is_finite() && max > min {
            let range = max - min;
            return Ok(match op {
                BinOp::Lt => ((val - min) / range).clamp(0.01, 0.99),
                BinOp::Le => ((val - min + 1.0) / range).clamp(0.01, 0.99),
                BinOp::Gt => ((max - val) / range).clamp(0.01, 0.99),
                BinOp::Ge => ((max - val + 1.0) / range).clamp(0.01, 0.99),
                _ => 0.5,
            });
        }
    }
    Ok(0.5)
}

fn scalar_literal_f64(
    arena: &ScalarArena,
    expr: ScalarId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<f64>, SqlCompileError> {
    // Share the sole selected CV/type/NULL author with VALUES statistics.
    // Cast remains a transparent syntax wrapper, as in the previous estimator;
    // this is not execution of an implicit numeric cast.
    let control = work.control();
    Ok(
        match values_literal_f64_observed(arena, expr, control, work)? {
            ValuesLiteral::Number(value) => Some(value),
            ValuesLiteral::Null | ValuesLiteral::Unsupported => None,
        },
    )
}

fn aggregate_group_column_statistics_scalar(
    arena: &ScalarArena,
    group_by: &[ScalarId],
    output_columns: &[OutputColumn],
    child_stats: &Statistics,
    output_rows: f64,
) -> HashMap<ColumnId, ColumnStatistic> {
    group_by
        .iter()
        .zip(output_columns.iter())
        .map(|(expr, output)| {
            let mut stat = extract_column_id_scalar(arena, *expr)
                .and_then(|column_id| child_stats.column_statistics.get(&column_id))
                .cloned()
                .unwrap_or_else(ColumnStatistic::unknown);
            cap_stat_ndv_at_rows(&mut stat, output_rows);
            (output.column_id, stat)
        })
        .collect()
}

/// Derive statistics for all groups in the Memo, bottom-up.
///
/// Groups are visited in order (0..N). Since `memo_copy` inserts leaves
/// before their parents, group 0 is the deepest leaf and the last group
/// is the root. This guarantees that all child groups have their
/// `logical_props` set before any parent group is processed.
pub(crate) fn derive_group_statistics(
    memo: &mut Memo,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    for group_idx in 0..memo.groups.len() {
        work.step()?;
        // Memoized derive: a group's logical_props are computed exactly once,
        // when first needed (StarRocks isStatsDerived semantics). Under the
        // per-group argmax collapse (`pick_group_representative`), a group's
        // representative depends on ALL its members, so this skip is only sound
        // while every member appended to an already-derived group has a
        // source_confidence no greater than the current representative's. That
        // holds for every producer today:
        //   - reorder / join commutativity / associativity append logically-
        //     equivalent join members with an EQUAL key (same source
        //     confidence).
        //   - MvRewrite appends an MV-backed member whose TOP operator is the
        //     same SPJG shape (Project/Aggregate) as the incumbent; that top op
        //     derives `Estimated` (the buried MV-scan `Exact` is capped away by
        //     the Project/Aggregate derive), so its key also ties. The collapse
        //     key reads the representative's (top-op) confidence, not a buried
        //     child's, so a deeper Exact does not by itself raise the key.
        // Hence the skip reproduces the identical representative today.
        //
        // INVARIANT for a future producer that appends a member which RAISES the
        // representative's key — i.e. lifts the top-op source confidence above
        // the incumbent (e.g. `Measured` stats stamped at the representative, or
        // runtime feedback): it MUST eagerly re-derive that group by calling
        // `derive_group_statistics_for` at append time. It MUST NOT set
        // `logical_props = None`: `implement()` reads child-group `logical_props`
        // for join-input column ids, and a `None` there silently degrades
        // HashJoin to NestLoop (M1). Eager re-derive keeps `logical_props` Some
        // and updates the representative.
        if memo.groups[group_idx].logical_props.is_some() {
            continue;
        }
        let candidate = derive_group_candidate(memo, group_idx, stats_input, control, &mut work)?;
        control.checkpoint(CompilePhase::Validate, 0)?;
        memo.groups[group_idx].logical_props = Some(candidate);
    }
    work.finish()?;
    Ok(())
}

/// Derive and store [`super::memo::LogicalProperties`] for a single group. The
/// group's child groups must already have their `logical_props` set (the
/// bottom-up allocation invariant the bulk pass relies on). Used both by
/// [`derive_group_statistics`] and by [`copy_in_join_tree`] to stamp each
/// newly-created join group immediately, before `implement()` runs — otherwise
/// a bushy join's children have no column ids and `JoinToHashJoin` degrades the
/// join to a NestLoop.
///
/// Calling this function is also the **eager re-derive** mechanism: a producer
/// that appends a strictly-higher-key member to an already-derived group MUST
/// call this function directly at append time so the argmax is re-run against
/// all members. The function always keeps `logical_props` `Some` (never goes to
/// `None`), which preserves the M1 invariant that `implement()` relies on to
/// read child-group column ids.
pub(crate) fn derive_group_statistics_for(
    memo: &mut Memo,
    group_idx: usize,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let candidate = derive_group_candidate(memo, group_idx, stats_input, control, &mut work)?;
    // Retain the previously published properties on every failure, including
    // an interruption while observing a short candidate's final work batch.
    work.finish()?;
    memo.groups[group_idx].logical_props = Some(candidate);
    Ok(())
}

fn derive_group_candidate(
    memo: &Memo,
    group_idx: usize,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<super::memo::LogicalProperties, SqlCompileError> {
    work.step()?;
    control.checkpoint(CompilePhase::Validate, 0)?;
    // Output columns are a group-level invariant: all members of a memo group
    // are logically equivalent and expose the identical output columns, so
    // picking them via `first()` here is consistent with the argmax-chosen
    // member. The structural properties that DO vary by member shape
    // (equivalence classes, unique columns) are derived from the chosen member
    // inside `derive_for_expr` below.
    let output_columns = derive_output_columns(memo, group_idx);

    // Collapse the group to a single representative member by lexicographic
    // confidence argmax, then derive BOTH statistics and structural properties
    // from that SAME member (member-consistency). For a non-empty group we call
    // `derive_for_expr` with the chosen member; `derive_for_group` would re-pick
    // `first()` internally and break member-consistency when argmax selects a
    // non-first member.
    control.checkpoint(CompilePhase::Validate, 0)?;
    let candidate = if let Some((chosen, stats)) =
        pick_group_representative_observed(memo, group_idx, stats_input, control, work)?
    {
        super::logical_props::derive_for_expr(
            &chosen,
            memo,
            output_columns,
            stats.output_row_count,
            stats.row_count_confidence,
            stats.column_statistics,
        )
    } else {
        // Empty group: keep today's behavior — default statistics plus
        // `derive_for_group`, which handles the no-member case correctly.
        super::logical_props::derive_for_group(
            memo,
            group_idx,
            output_columns,
            1.0,
            Confidence::Fallback,
            HashMap::new(),
        )
    };
    // Structural-property derivation is still an opaque existing helper.
    control.checkpoint(CompilePhase::Validate, 0)?;
    Ok(candidate)
}

/// Pick a group's representative member by source-confidence argmax:
/// key = source_confidence; on tie prefer FFewerConj (inner-join only); on
/// final tie keep the lowest index (canonical-first). Mirrors GPORCA
/// PgexprBestPromise + FBetterPromise (minus the derivability axis, which is
/// redundant under NovaRocks's derive-then-pick model — per-member confidence
/// is already computed, so a shape-based promise proxy added no within-group
/// signal). Strict-greater replacement from the first member, so an all-equal
/// group degenerates to `first()` (zero-regression baseline). Returns the
/// chosen member (cloned) and its already-derived Statistics (reused, not
/// recomputed). Returns None for an empty group.
///
/// Member order is `logical_exprs` then `physical_exprs`, so the lowest index
/// is `logical_exprs[0]` — exactly today's pick
/// (`logical_exprs.first().or(physical_exprs.first())`).
pub(crate) fn pick_group_representative(
    memo: &Memo,
    group_idx: usize,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<Option<(MExpr, Statistics)>, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result =
        pick_group_representative_observed(memo, group_idx, stats_input, control, &mut work)?;
    work.finish()?;
    Ok(result)
}

fn pick_group_representative_observed(
    memo: &Memo,
    group_idx: usize,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<(MExpr, Statistics)>, SqlCompileError> {
    let group = &memo.groups[group_idx];
    let mut best: Option<(&MExpr, Statistics)> = None;
    // Visit the original members directly in the same canonical order. Avoid
    // cloning an entire member list before the first bounded observation.
    for cand in group
        .logical_exprs
        .iter()
        .chain(group.physical_exprs.iter())
    {
        work.step()?;
        let cand_stats = derive_statistics(cand, memo, stats_input, work, control)?;
        let replace = match &best {
            None => true,
            Some((incumbent, incumbent_stats)) => {
                let cand_key = cand_stats.row_count_confidence;
                let best_key = incumbent_stats.row_count_confidence;
                if cand_key > best_key {
                    true
                } else if cand_key == best_key {
                    inner_join_conjunct_count(&cand.op, &memo.scalars, work)?
                        .zip(inner_join_conjunct_count(
                            &incumbent.op,
                            &memo.scalars,
                            work,
                        )?)
                        .is_some_and(|(cand_conj, best_conj)| cand_conj < best_conj)
                } else {
                    false
                }
            }
        };
        if replace {
            best = Some((cand, cand_stats));
        }
    }
    let result = best.map(|(expr, stats)| (expr.clone(), stats));
    control.checkpoint(CompilePhase::Validate, 0)?;
    Ok(result)
}

/// Count real scalar conjuncts in an inner join, preserving the original
/// source-confidence tie break without a temporary flattened predicate list.
fn inner_join_conjunct_count(
    op: &Operator,
    scalars: &ScalarArena,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<usize>, SqlCompileError> {
    let Operator::LogicalJoin(join) = op else {
        return Ok(None);
    };
    if join.join_type != JoinKind::Inner {
        return Ok(None);
    }
    let Some(root) = join.condition else {
        return Ok(Some(0));
    };
    let mut stack = vec![root];
    let mut count = 0usize;
    while let Some(id) = stack.pop() {
        work.step()?;
        match scalars.node(id) {
            ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::And,
                left,
                right,
                ..
            } => {
                stack.push(*right);
                stack.push(*left);
            }
            ScalarNode::Nested(inner) => stack.push(*inner),
            _ => {
                count = count
                    .checked_add(1)
                    .ok_or(SqlCompileError::ResourceExhausted)?
            }
        }
    }
    Ok(Some(count))
}

/// Materialize a [`JoinTree`] candidate order bottom-up into the memo, returning
/// the group id of its root. Leaves reuse their existing group; each internal
/// join is deduplicated against `memo.join_group_index` and, when newly
/// created, has its statistics stamped immediately via
/// [`derive_group_statistics_for`].
pub(crate) fn copy_in_join_tree(
    memo: &mut Memo,
    tree: &JoinTree,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<GroupId, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let group = copy_in_join_tree_observed(memo, tree, stats_input, control, &mut work)?;
    work.finish()?;
    Ok(group)
}

fn copy_in_join_tree_observed(
    memo: &mut Memo,
    tree: &JoinTree,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<GroupId, SqlCompileError> {
    work.step()?;
    match tree {
        JoinTree::Leaf(group_id) => Ok(*group_id),
        JoinTree::Join { left, right, op } => {
            // Recurse children first so child group ids are always allocated
            // before the parent (the bottom-up invariant M2 relies on).
            let left_id = copy_in_join_tree_observed(memo, left, stats_input, control, work)?;
            let right_id = copy_in_join_tree_observed(memo, right, stats_input, control, work)?;
            let operator = Operator::LogicalJoin(op.clone());
            // Dedup: reuse an existing group for the same operator + child
            // groups, so candidates sharing intermediate sub-joins do not mint
            // duplicate groups.
            control.checkpoint(CompilePhase::Validate, 0)?;
            let key = (format!("{operator:?}"), vec![left_id, right_id]);
            control.checkpoint(CompilePhase::Validate, 0)?;
            if let Some(&existing) = memo.join_group_index.get(&key) {
                return Ok(existing);
            }
            let id = super::next_expr_id_observed(memo, work)?;
            let group_id = memo.new_group(MExpr {
                id,
                op: operator,
                children: vec![left_id, right_id],
            });
            debug_assert!(
                left_id < group_id && right_id < group_id,
                "copy_in_join_tree must allocate bottom-up (child < parent)"
            );
            // Stamp statistics immediately: implement() runs before the bulk
            // re-derive (mod.rs), and JoinToHashJoin reads child column ids from
            // logical_props — without this a bushy join degrades to NestLoop (M1).
            derive_group_statistics_for(memo, group_id, stats_input, control)?;
            memo.join_group_index.insert(key, group_id);
            Ok(group_id)
        }
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Get child group's statistics as a [`Statistics`] value.
///
/// Reads `logical_props` from the child group. If not yet derived (should
/// not happen when groups are processed in order), returns a default.
/// Returns a conservative default if `index` is out of bounds (malformed memo).
fn child_statistics(memo: &Memo, children: &[super::memo::GroupId], index: usize) -> Statistics {
    let Some(&group_id) = children.get(index) else {
        return Statistics {
            output_row_count: 10_000.0,
            row_count_confidence: Confidence::Fallback,
            column_statistics: HashMap::new(),
        };
    };
    let group = &memo.groups[group_id];
    if let Some(ref props) = group.logical_props {
        // Column statistics now travel on LogicalProperties, so propagate
        // them so parent operators estimate real selectivity / join NDV.
        Statistics {
            output_row_count: props.row_count,
            row_count_confidence: props.row_count_confidence,
            column_statistics: props.column_statistics.clone(),
        }
    } else {
        // Child not yet derived; use conservative default.
        Statistics {
            output_row_count: 10_000.0,
            row_count_confidence: Confidence::Fallback,
            column_statistics: HashMap::new(),
        }
    }
}

/// Estimate Sort output rows when `partition_limit = Some(k)`.
///
/// A per-partition TopN truncates each partition group to at most `k` rows, so
/// the total output is bounded by `ndv_partition_keys * k`. If NDV information
/// is available for *any* partition-key expression we use the product of their
/// NDVs (via `get_expr_ndv`); otherwise we fall back to pass-through
/// (`child_rows`) because we have no basis for a reduction estimate.
///
/// The result is capped at `child_rows` — we never inflate.
fn sort_partition_limit_output_rows_scalar(
    arena: &ScalarArena,
    child_rows: f64,
    partition_exprs: &[ScalarId],
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
    partition_limit: usize,
) -> f64 {
    if partition_exprs.is_empty() {
        return child_rows;
    }

    let mut ndv_product = 1.0_f64;
    let mut exp = 1.0_f64;
    let mut ndvs: Vec<f64> = partition_exprs
        .iter()
        .map(|expr| get_expr_ndv_scalar(arena, *expr, column_stats))
        .collect();
    ndvs.sort_by(|a, b| b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal));
    for ndv in ndvs {
        let n = if ndv.is_finite() { ndv.max(1.0) } else { 1.0 };
        ndv_product *= n.powf(exp);
        if !ndv_product.is_finite() {
            ndv_product = child_rows;
            break;
        }
        exp *= 0.5;
    }
    let estimated = ndv_product * partition_limit as f64;
    estimated.min(child_rows).max(1.0)
}

/// Exact per-column statistics for a `VALUES` relation, synthesized from the
/// literal rows. A column gets stats only when every value is a numeric literal
/// (or NULL); non-numeric columns are left unknown. NDV is the exact distinct
/// count, bounded by the literal min/max. Without this, a join on a `VALUES`
/// column (e.g. an `IN`-list lowered to a values join) has no NDV.
fn values_column_statistics_scalar(
    arena: &ScalarArena,
    rows: &[Vec<ScalarId>],
    columns: &[OutputColumn],
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<HashMap<ColumnId, ColumnStatistic>, SqlCompileError> {
    let mut out = HashMap::new();
    let row_count = rows.len() as f64;
    if row_count == 0.0 {
        return Ok(out);
    }
    for (col_idx, column) in columns.iter().enumerate() {
        work.step()?;
        if column.column_id == ColumnId::UNSET {
            continue;
        }
        // Vector/hash-map allocation and the original library sort remain
        // opaque. Observation does not authorize growth or prove internal
        // cooperation within those standard-library operations.
        control.checkpoint(CompilePhase::Validate, 0)?;
        let mut values: Vec<f64> = Vec::with_capacity(rows.len());
        control.checkpoint(CompilePhase::Validate, 0)?;
        let mut nulls = 0usize;
        let mut all_numeric_or_null = true;
        for row in rows {
            work.step()?;
            let cell = row.get(col_idx);
            work.step()?;
            match cell {
                Some(expr) if scalar_is_null_literal(arena, *expr) => nulls += 1,
                Some(expr) => match values_literal_f64_observed(arena, *expr, control, work)? {
                    ValuesLiteral::Number(v) => values.push(v),
                    ValuesLiteral::Null => nulls += 1,
                    ValuesLiteral::Unsupported => {
                        all_numeric_or_null = false;
                        break;
                    }
                },
                None => {
                    all_numeric_or_null = false;
                    break;
                }
            }
        }
        if !all_numeric_or_null {
            continue;
        }
        let non_null = values.len();
        control.checkpoint(CompilePhase::Validate, 0)?;
        let mut distinct = Vec::with_capacity(non_null);
        control.checkpoint(CompilePhase::Validate, 0)?;
        for &value in &values {
            work.step()?;
            distinct.push(value);
        }
        // Keep the exact old comparator, including its non-total NaN behavior;
        // substituting a sort algorithm would change that existing oracle.
        control.checkpoint(CompilePhase::Validate, 0)?;
        distinct.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        control.checkpoint(CompilePhase::Validate, 0)?;
        // Preserve Vec::dedup_by's comparison with the last retained value and
        // the exact EPSILON predicate, including NaN and signed-zero behavior.
        let mut retained = 0usize;
        for read in 0..distinct.len() {
            work.step()?;
            if retained == 0
                || (distinct[read] - distinct[retained - 1])
                    .abs()
                    .partial_cmp(&f64::EPSILON)
                    != Some(std::cmp::Ordering::Less)
            {
                distinct[retained] = distinct[read];
                retained += 1;
            }
        }
        distinct.truncate(retained);
        let mut min: Option<f64> = None;
        let mut max: Option<f64> = None;
        // Preserve the original input order of both f64 reductions.
        for &value in &values {
            work.step()?;
            min = Some(min.map_or(value, |previous| previous.min(value)));
            max = Some(max.map_or(value, |previous| previous.max(value)));
        }
        work.step()?;
        control.checkpoint(CompilePhase::Validate, 0)?;
        out.insert(
            column.column_id,
            ColumnStatistic {
                min_value: min.unwrap_or(f64::NEG_INFINITY),
                max_value: max.unwrap_or(f64::INFINITY),
                nulls_fraction: nulls as f64 / row_count,
                average_row_size: 8.0,
                confidence: Confidence::Exact,
                ..ColumnStatistic::unknown()
            }
            .with_known_ndv(
                (distinct.len().max(if non_null > 0 { 1 } else { 0 }) as f64).max(1.0),
                Confidence::Exact,
                StatsSource::Derived,
            ),
        );
        control.checkpoint(CompilePhase::Validate, 0)?;
    }
    Ok(out)
}

// Follow the same literal/Cast/Nested path as scalar_literal_f64 without
// retaining a recursive frame or skipping its actual scalar traversal.
enum ValuesLiteral {
    Number(f64),
    Null,
    Unsupported,
}

fn values_literal_f64_observed(
    arena: &ScalarArena,
    mut expr: ScalarId,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ValuesLiteral, SqlCompileError> {
    loop {
        work.step()?;
        match arena.node(expr) {
            ScalarNode::Literal(value) => {
                return Ok(match &value.0 {
                    LiteralValue::Int(v) => Some(*v as f64),
                    LiteralValue::LargeInt(v) => Some(*v as f64),
                    LiteralValue::Float(v) => Some(*v),
                    LiteralValue::Decimal(s) => {
                        // Decimal parsing remains an opaque standard helper.
                        control.checkpoint(CompilePhase::Validate, 0)?;
                        let value = s.parse::<f64>().ok();
                        control.checkpoint(CompilePhase::Validate, 0)?;
                        value
                    }
                    _ => None,
                }
                .map_or(ValuesLiteral::Unsupported, ValuesLiteral::Number));
            }
            ScalarNode::Constant(value) => {
                return values_constant_f64_observed(arena, expr, value, control, work);
            }
            ScalarNode::Cast { child, .. } | ScalarNode::Nested(child) => expr = *child,
            _ => return Ok(ValuesLiteral::Unsupported),
        }
    }
}

fn values_constant_f64_observed(
    arena: &ScalarArena,
    expr: ScalarId,
    value: &novarocks_functions::ConstantValue,
    control: &dyn PureCompileControl,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ValuesLiteral, SqlCompileError> {
    use arrow::datatypes::DataType;
    use novarocks_functions::ConstantError;
    use novarocks_scalar_types::ValueLogicalType;
    if !arena
        .value_type(expr)
        .exactly_equals_observed(value.value_type(), || {
            work.step().map_err(ConstantError::from)
        })?
    {
        return Err(SqlCompileError::InvalidRequest(
            "VALUES constant source differs from its frozen scalar type".into(),
        ));
    }
    // Flush completed parent work before borrowing the sole logical-NULL
    // author. This observes only the checked selected value, not other rows.
    work.flush()?;
    if value.is_null_observed(CompilePhase::Validate, control)? {
        return Ok(ValuesLiteral::Null);
    }
    let ty = value.value_type();
    let number = match (&ty.logical_type(), &ty.data_type()) {
        (
            ValueLogicalType::Physical,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
        ) => value.try_i64()?.map(|v| v as f64),
        (
            ValueLogicalType::Physical,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
        ) => value.try_u64()?.map(|v| v as f64),
        (ValueLogicalType::Physical, DataType::Float32) => {
            value.try_f32_bits()?.map(|v| f32::from_bits(v) as f64)
        }
        (ValueLogicalType::Physical, DataType::Float64) => {
            value.try_f64_bits()?.map(f64::from_bits)
        }
        (ValueLogicalType::Physical, DataType::Decimal128(_, scale)) => value
            .try_decimal128()?
            .map(|v| (v as f64) * 10f64.powi(-i32::from(*scale))),
        (ValueLogicalType::LargeInt, DataType::FixedSizeBinary(16)) => {
            value.try_largeint()?.map(|v| v as f64)
        }
        _ => None,
    };
    work.step()?;
    // f64 is the existing statistics representation, not constant equality.
    // Read integers with their actual signedness before that approximation.
    Ok(number.map_or(ValuesLiteral::Unsupported, ValuesLiteral::Number))
}

fn scalar_is_null_literal(arena: &ScalarArena, expr: ScalarId) -> bool {
    matches!(
        arena.node(expr),
        ScalarNode::Literal(value) if matches!(&value.0, LiteralValue::Null)
    )
}

/// Exact per-column statistics for a `generate_series` output column. Every
/// value in the arithmetic sequence is distinct, so NDV equals the row count,
/// bounded by `[min(start,end), max(start,end)]`. Without this the series
/// column has no NDV and a join on it falls back to `DEFAULT_JOIN_KEY_NDV`.
fn generate_series_column_statistics(
    output_column_id: ColumnId,
    start: i64,
    end: i64,
    step: i64,
) -> HashMap<ColumnId, ColumnStatistic> {
    let mut column_statistics = HashMap::new();
    if output_column_id == ColumnId::UNSET {
        return column_statistics;
    }
    let rows = generate_series_row_count_f64(start, end, step);
    column_statistics.insert(
        output_column_id,
        ColumnStatistic {
            min_value: start.min(end) as f64,
            max_value: start.max(end) as f64,
            nulls_fraction: 0.0,
            average_row_size: 8.0,
            confidence: Confidence::Exact,
            ..ColumnStatistic::unknown()
        }
        .with_known_ndv(rows.max(1.0), Confidence::Exact, StatsSource::Derived),
    );
    column_statistics
}

fn derive_table_function_stats(is_left_join: bool, expr: &MExpr, memo: &Memo) -> Statistics {
    let child = child_statistics(memo, &expr.children, 0);
    let estimated_rows = child.output_row_count * 3.0;
    let output_row_count = if is_left_join {
        estimated_rows.max(child.output_row_count)
    } else {
        estimated_rows.max(1.0)
    };
    Statistics {
        output_row_count,
        row_count_confidence: Confidence::Estimated,
        // Pass through child column statistics; the table function's generated
        // columns stay unknown (absent). The child columns survive on the
        // output (see `derive_output_columns`), so without this a left-join
        // table function silently drops the left side's NDVs.
        column_statistics: child.column_statistics,
    }
}

#[derive(Clone, Copy)]
enum SetOpKind {
    Union { all: bool },
    Intersect,
    Except,
}

fn derive_set_op_statistics(
    memo: &Memo,
    children: &[usize],
    output_columns: &[OutputColumn],
    kind: SetOpKind,
) -> Statistics {
    let child_stats: Vec<_> = children
        .iter()
        .enumerate()
        .map(|(i, _)| child_statistics(memo, children, i))
        .collect();
    let input_rows: Vec<_> = child_stats.iter().map(|s| s.output_row_count).collect();
    let (formula_rows, saturated_or_defaulted) = match kind {
        SetOpKind::Union { all: true } => union_all_rows(&input_rows),
        SetOpKind::Union { all: false } => union_distinct_rows(&input_rows),
        SetOpKind::Intersect => intersect_rows(&input_rows),
        SetOpKind::Except => except_rows(&input_rows),
    };
    let (output_rows, defaulted_output_rows) = positive_set_op_output_rows(formula_rows);
    let row_confidences: Vec<_> = child_stats.iter().map(|s| s.row_count_confidence).collect();
    let column_statistics = merge_set_op_column_statistics(
        memo,
        children,
        output_columns,
        &child_stats,
        output_rows,
        kind,
    );

    Statistics {
        output_row_count: output_rows,
        row_count_confidence: Confidence::derive(
            &row_confidences,
            saturated_or_defaulted || defaulted_output_rows,
        ),
        column_statistics,
    }
}

fn merge_set_op_column_statistics(
    memo: &Memo,
    children: &[usize],
    output_columns: &[OutputColumn],
    child_stats: &[Statistics],
    output_rows: f64,
    kind: SetOpKind,
) -> HashMap<ColumnId, ColumnStatistic> {
    let child_output_columns: Vec<_> = children
        .iter()
        .enumerate()
        .map(|(i, _)| child_output_columns(memo, children, i))
        .collect();
    let mut merged = HashMap::new();

    for (column_idx, output_column) in output_columns.iter().enumerate() {
        let mut stats_for_column = Vec::new();
        let mut missing_child_stat = false;
        for (child_idx, stats) in child_stats.iter().enumerate() {
            let child_column_id = child_output_columns
                .get(child_idx)
                .and_then(|columns| columns.get(column_idx))
                .map(|column| column.column_id);
            let child_stat = child_column_id
                .and_then(|column_id| stats.column_statistics.get(&column_id))
                .or_else(|| stats.column_statistics.get(&output_column.column_id));
            if let Some(stat) = child_stat {
                stats_for_column.push(stat);
            } else {
                missing_child_stat = true;
            }
        }
        let Some(first) = stats_for_column.first().copied() else {
            continue;
        };

        let mut min_value = first.min_value;
        let mut max_value = first.max_value;
        let mut nulls_fraction = first.nulls_fraction;
        let mut average_row_size = positive_row_size(first.average_row_size);
        let mut confidence = first.confidence;
        let mut union_ndv = 0.0;
        let mut min_ndv: Option<f64> = None;
        let mut missing_ndv = false;

        for stat in &stats_for_column {
            min_value = min_value.min(stat.min_value);
            max_value = max_value.max(stat.max_value);
            nulls_fraction = nulls_fraction.max(stat.nulls_fraction);
            average_row_size = average_row_size.max(positive_row_size(stat.average_row_size));
            confidence = confidence.combine(stat.confidence);

            if let Some((stat_ndv, ndv_confidence)) = stat.trusted_ndv() {
                let (next_ndv, _) = sat_add(union_ndv, stat_ndv);
                union_ndv = next_ndv;
                min_ndv = Some(min_ndv.map_or(stat_ndv, |current| current.min(stat_ndv)));
                confidence = confidence.combine(ndv_confidence);
            } else {
                missing_ndv = true;
            }
        }

        let raw_ndv = match kind {
            SetOpKind::Union { .. } if !missing_child_stat && !missing_ndv => Some(union_ndv),
            SetOpKind::Intersect | SetOpKind::Except if !missing_child_stat && !missing_ndv => {
                min_ndv
            }
            _ => None,
        };
        if missing_child_stat || missing_ndv {
            confidence = confidence.combine(Confidence::Fallback);
        }

        let mut stat = ColumnStatistic {
            min_value,
            max_value,
            nulls_fraction,
            average_row_size,
            confidence,
            ..ColumnStatistic::unknown()
        };
        if let Some(raw_ndv) = raw_ndv {
            stat.set_known_ndv(
                bounded_set_op_ndv(raw_ndv, output_rows),
                confidence,
                StatsSource::Derived,
            );
        }
        merged.insert(output_column.column_id, stat);
    }

    merged
}

fn positive_row_size(size: f64) -> f64 {
    if size.is_finite() && size > 0.0 {
        size
    } else {
        8.0
    }
}

fn bounded_set_op_ndv(ndv: f64, output_rows: f64) -> f64 {
    let bounded = if ndv.is_finite() {
        ndv.min(output_rows)
    } else {
        output_rows
    };
    bounded.max(1.0)
}

fn cap_column_ndvs(column_statistics: &mut HashMap<ColumnId, ColumnStatistic>, output_rows: f64) {
    for stat in column_statistics.values_mut() {
        cap_stat_ndv_at_rows(stat, output_rows);
    }
}

fn cap_stat_ndv_at_rows(stat: &mut ColumnStatistic, output_rows: f64) {
    let Some(ndv) = stat.ndv_value() else {
        return;
    };
    let capped_ndv = cap_ndv_at_rows(ndv, output_rows);
    if capped_ndv != ndv {
        let source = stat.ndv_source().unwrap_or(StatsSource::Derived);
        stat.set_known_ndv(capped_ndv, stat.confidence, source);
    }
}

fn positive_set_op_output_rows(rows: f64) -> (f64, bool) {
    if !rows.is_finite() || rows < 1.0 {
        (1.0, true)
    } else {
        (rows, false)
    }
}

fn merge_join_column_statistics(
    left_stats: &Statistics,
    right_stats: &Statistics,
    output_rows: f64,
    row_count_confidence: Confidence,
    join_type: JoinKind,
    eq_key_pairs: &[(ColumnId, ColumnId)],
) -> HashMap<ColumnId, ColumnStatistic> {
    if let JoinKind::LeftMark { mark } = join_type {
        let mut statistics = left_stats.column_statistics.clone();
        statistics.insert(
            mark,
            ColumnStatistic {
                average_row_size: 1.0,
                ..ColumnStatistic::unknown()
            },
        );
        return statistics;
    }
    let mut column_statistics = match join_type {
        JoinKind::LeftMark { .. }
        | JoinKind::LeftSemi
        | JoinKind::LeftAnti
        | JoinKind::NullAwareLeftAnti => left_stats.column_statistics.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti => right_stats.column_statistics.clone(),
        _ => {
            let mut stats = left_stats.column_statistics.clone();
            stats.extend(right_stats.column_statistics.clone());
            stats
        }
    };

    for (left_key, right_key) in eq_key_pairs {
        let Some((left_key, right_key)) =
            orient_join_key_pair(*left_key, *right_key, left_stats, right_stats)
        else {
            continue;
        };
        let left = &left_stats.column_statistics[&left_key];
        let right = &right_stats.column_statistics[&right_key];
        let Some((contained_ndv, confidence)) =
            contained_join_key_ndv(left, right, row_count_confidence)
        else {
            continue;
        };
        if let Some(stat) = column_statistics.get_mut(&left_key) {
            stat.set_known_ndv(contained_ndv, confidence, StatsSource::Derived);
            stat.confidence = confidence;
        }
        if let Some(stat) = column_statistics.get_mut(&right_key) {
            stat.set_known_ndv(contained_ndv, confidence, StatsSource::Derived);
            stat.confidence = confidence;
        }
    }

    for stat in column_statistics.values_mut() {
        let Some(ndv) = stat.ndv_value() else {
            continue;
        };
        let capped_ndv = cap_ndv_at_rows(ndv, output_rows);
        if capped_ndv != ndv {
            let source = stat.ndv_source().unwrap_or(StatsSource::Derived);
            let confidence = Confidence::derive(&[stat.confidence, row_count_confidence], false);
            stat.set_known_ndv(capped_ndv, confidence, source);
            stat.confidence = confidence;
        }
    }

    column_statistics
}

fn orient_join_key_pair(
    first: ColumnId,
    second: ColumnId,
    left_stats: &Statistics,
    right_stats: &Statistics,
) -> Option<(ColumnId, ColumnId)> {
    let forward = left_stats.column_statistics.contains_key(&first)
        && right_stats.column_statistics.contains_key(&second);
    let reverse = left_stats.column_statistics.contains_key(&second)
        && right_stats.column_statistics.contains_key(&first);
    match (forward, reverse) {
        (true, false) => Some((first, second)),
        (false, true) => Some((second, first)),
        _ => None,
    }
}

fn contained_join_key_ndv(
    left: &ColumnStatistic,
    right: &ColumnStatistic,
    row_count_confidence: Confidence,
) -> Option<(f64, Confidence)> {
    let left_ndv = real_column_ndv(left)?;
    let right_ndv = real_column_ndv(right)?;
    let ndv = left_ndv.min(right_ndv);
    let confidence = Confidence::derive(
        &[left.confidence, right.confidence, row_count_confidence],
        false,
    );
    Some((ndv, confidence))
}

fn real_column_ndv(stat: &ColumnStatistic) -> Option<f64> {
    stat.trusted_ndv_value()
}

fn collect_equi_join_column_pairs_scalar(
    arena: &ScalarArena,
    condition: Option<ScalarId>,
) -> Vec<(ColumnId, ColumnId)> {
    let mut pairs = Vec::new();
    if let Some(condition) = condition {
        collect_equi_join_column_pairs_inner_scalar(arena, condition, &mut pairs);
    }
    pairs
}

fn collect_equi_join_column_pairs_inner_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    pairs: &mut Vec<(ColumnId, ColumnId)>,
) {
    if let Some((BinOp::Eq | BinOp::EqForNull, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
    {
        if let (Some(left_id), Some(right_id)) = (
            extract_column_id_scalar(arena, left),
            extract_column_id_scalar(arena, right),
        ) {
            pairs.push((left_id, right_id));
        }
        return;
    }
    match arena.node(expr) {
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => {
            collect_equi_join_column_pairs_inner_scalar(arena, *left, pairs);
            collect_equi_join_column_pairs_inner_scalar(arena, *right, pairs);
        }
        ScalarNode::Nested(inner) => {
            collect_equi_join_column_pairs_inner_scalar(arena, *inner, pairs)
        }
        _ => {}
    }
}

fn derive_window_statistics_scalar(
    mut child_stats: Statistics,
    window_expr_count: usize,
    output_columns: &[OutputColumn],
) -> Statistics {
    assert!(
        output_columns.len() >= window_expr_count,
        "window output layout must include window result columns"
    );
    let window_output_start = output_columns.len() - window_expr_count;
    for output_column in output_columns.iter().skip(window_output_start) {
        child_stats
            .column_statistics
            .insert(output_column.column_id, ColumnStatistic::unknown());
    }
    child_stats
}

/// Derive scan statistics from a `ScanOp`.
fn derive_scan(
    scan: &super::operator::ScanOp,
    scalars: &ScalarArena,
    stats_input: &OptimizerStatsInput,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    match resolve_scan_table_statistics(scan, stats_input) {
        ScanStatsResolution::Resolved(resolved) => derive_scan_statistics_scalar(
            &scan.columns,
            &scan.predicates,
            scalars,
            Some(&resolved.table_stats),
            resolved.row_count_confidence,
            MISSING_BASE_ROW_COUNT_FALLBACK,
            work,
        ),
        ScanStatsResolution::MissingBoundRef => derive_scan_statistics_scalar(
            &scan.columns,
            &scan.predicates,
            scalars,
            None,
            Confidence::Fallback,
            MISSING_BASE_ROW_COUNT_FALLBACK,
            work,
        ),
    }
}

struct ResolvedScanTableStatistics {
    table_stats: TableStatistics,
    row_count_confidence: Confidence,
}

enum ScanStatsResolution {
    Resolved(ResolvedScanTableStatistics),
    MissingBoundRef,
}

fn resolve_scan_table_statistics(
    scan: &super::operator::ScanOp,
    stats_input: &OptimizerStatsInput,
) -> ScanStatsResolution {
    let Some(stats_ref) = scan.stats_ref else {
        return ScanStatsResolution::MissingBoundRef;
    };
    match stats_input
        .query_stats()
        .get(stats_ref)
        .and_then(TableStatistics::try_from_base_stats_with_confidence)
    {
        Some((table_stats, row_count_confidence)) => {
            ScanStatsResolution::Resolved(ResolvedScanTableStatistics {
                table_stats,
                row_count_confidence,
            })
        }
        None => ScanStatsResolution::MissingBoundRef,
    }
}

fn derive_scan_statistics_scalar(
    columns: &[OutputColumn],
    predicates: &[ScalarId],
    scalars: &ScalarArena,
    table_stats: Option<&TableStatistics>,
    table_row_count_confidence: Confidence,
    default_rows: f64,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    if let Some(ts) = table_stats {
        let row_count = ts.row_count.max(1) as f64;

        let mut output_rows = row_count;
        let mut row_count_confidence = table_row_count_confidence;
        let table_column_statistics = map_table_column_stats_to_ids(columns, ts);
        for pred in predicates {
            let selectivity =
                estimate_selectivity_scalar(scalars, *pred, &table_column_statistics, work)?;
            work.step()?;
            (output_rows, row_count_confidence) =
                apply_filter(output_rows, row_count_confidence, selectivity);
        }

        let mut column_statistics: HashMap<ColumnId, ColumnStatistic> = columns
            .iter()
            .map(|c| {
                let col_name = c.name.to_lowercase();
                let cs = ts
                    .column_stats
                    .get(&col_name)
                    .cloned()
                    .unwrap_or_else(ColumnStatistic::unknown);
                (c.column_id, cs)
            })
            .collect();
        cap_column_ndvs(&mut column_statistics, output_rows);

        Ok(Statistics {
            output_row_count: output_rows,
            row_count_confidence,
            column_statistics,
        })
    } else {
        let mut column_statistics: HashMap<ColumnId, ColumnStatistic> = columns
            .iter()
            .map(|c| (c.column_id, ColumnStatistic::unknown()))
            .collect();
        let mut output_rows = default_rows;
        let mut row_count_confidence = Confidence::Fallback;
        for pred in predicates {
            let selectivity =
                estimate_selectivity_scalar(scalars, *pred, &column_statistics, work)?;
            work.step()?;
            (output_rows, row_count_confidence) =
                apply_filter(output_rows, row_count_confidence, selectivity);
        }
        cap_column_ndvs(&mut column_statistics, output_rows);
        Ok(Statistics {
            output_row_count: output_rows,
            row_count_confidence,
            column_statistics,
        })
    }
}

fn map_table_column_stats_to_ids(
    columns: &[OutputColumn],
    table_stats: &TableStatistics,
) -> HashMap<ColumnId, ColumnStatistic> {
    columns
        .iter()
        .map(|column| {
            let stat = table_stats
                .column_stats
                .get(&column.name.to_lowercase())
                .cloned()
                .unwrap_or_else(ColumnStatistic::unknown);
            (column.column_id, stat)
        })
        .collect()
}

/// Derive join statistics from a `LogicalJoinOp` and child stats.
fn estimate_join_condition_scalar(
    arena: &ScalarArena,
    condition: Option<ScalarId>,
    left_stats: &HashMap<ColumnId, ColumnStatistic>,
    right_stats: &HashMap<ColumnId, ColumnStatistic>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarJoinConditionEstimate, SqlCompileError> {
    let Some(condition) = condition else {
        return Ok(ScalarJoinConditionEstimate::default());
    };

    let mut estimate = ScalarJoinConditionEstimate::default();
    let mut residuals = Vec::new();
    collect_join_conjuncts_scalar(
        arena,
        condition,
        left_stats,
        right_stats,
        &mut estimate,
        &mut residuals,
        work,
    )?;

    if !residuals.is_empty() {
        work.flush()?;
        let combined_stats = combined_column_statistics(left_stats, right_stats);
        work.flush()?;
        let mut selectivities = Vec::new();
        for expr in residuals {
            selectivities.push(estimate_join_residual_selectivity_scalar(
                arena,
                expr,
                &combined_stats,
                work,
            )?);
            work.step()?;
        }
        estimate.residual_selectivity = Some((
            observed_damped_conjunction(&selectivities, work)?,
            Confidence::Estimated,
        ));
    }

    Ok(estimate)
}

fn collect_join_conjuncts_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    left_stats: &HashMap<ColumnId, ColumnStatistic>,
    right_stats: &HashMap<ColumnId, ColumnStatistic>,
    estimate: &mut ScalarJoinConditionEstimate,
    residuals: &mut Vec<ScalarId>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SqlCompileError> {
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        match arena.node(expr) {
            ScalarNode::BooleanConnective {
                left,
                op: crate::common::BooleanOp::And,
                right,
                ..
            } => {
                pending.push(*right);
                pending.push(*left);
            }
            ScalarNode::Nested(inner) => pending.push(*inner),
            _ => {
                // Existing equi-key/NDV extraction stays opaque; do not claim
                // that these observations bound its internal scalar walks.
                work.flush()?;
                let equi =
                    try_collect_equi_key_scalar(arena, expr, left_stats, right_stats, estimate);
                work.flush()?;
                if !equi {
                    residuals.push(expr);
                }
            }
        }
        work.step()?;
    }
    Ok(())
}

fn try_collect_equi_key_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    left_stats: &HashMap<ColumnId, ColumnStatistic>,
    right_stats: &HashMap<ColumnId, ColumnStatistic>,
    estimate: &mut ScalarJoinConditionEstimate,
) -> bool {
    let Some((BinOp::Eq | BinOp::EqForNull, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
    else {
        return false;
    };

    let Some(left_id) = extract_column_id_scalar(arena, left) else {
        return false;
    };
    let Some(right_id) = extract_column_id_scalar(arena, right) else {
        return false;
    };

    let forward = left_stats.contains_key(&left_id) && right_stats.contains_key(&right_id);
    let reverse = left_stats.contains_key(&right_id) && right_stats.contains_key(&left_id);
    let (left_expr, right_expr, left_key, right_key) = match (forward, reverse) {
        (true, false) => (left, right, left_id, right_id),
        (false, true) => (right, left, right_id, left_id),
        (true, true) if left_id == right_id => {
            let (left_ndv, left_confidence) =
                get_join_key_ndv_with_confidence_scalar(arena, left, left_stats);
            let (right_ndv, right_confidence) =
                get_join_key_ndv_with_confidence_scalar(arena, right, right_stats);
            estimate.eq_key_ndvs.push((
                left_ndv,
                right_ndv,
                left_confidence.combine(right_confidence),
            ));
            return true;
        }
        _ => return false,
    };

    estimate.eq_key_pairs.push((left_key, right_key));
    let (left_ndv, left_confidence) =
        get_join_key_ndv_with_confidence_scalar(arena, left_expr, left_stats);
    let (right_ndv, right_confidence) =
        get_join_key_ndv_with_confidence_scalar(arena, right_expr, right_stats);
    estimate.eq_key_ndvs.push((
        left_ndv,
        right_ndv,
        left_confidence.combine(right_confidence),
    ));
    true
}

fn estimate_join_residual_selectivity_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<f64, SqlCompileError> {
    let selectivity = estimate_selectivity_scalar(arena, expr, column_stats, work)?;
    if (selectivity - PREDICATE_UNKNOWN_FILTER).abs() < f64::EPSILON
        && is_unknown_column_literal_eq_scalar(arena, expr, column_stats, work)?
    {
        Ok(UNKNOWN_JOIN_RESIDUAL_EQ_FILTER)
    } else {
        Ok(selectivity)
    }
}

fn is_unknown_column_literal_eq_scalar(
    arena: &ScalarArena,
    expr: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    let Some((BinOp::Eq | BinOp::EqForNull, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
    else {
        return Ok(false);
    };

    let Some(column_id) =
        extract_column_id_scalar(arena, left).or_else(|| extract_column_id_scalar(arena, right))
    else {
        return Ok(false);
    };
    if !(scalar_is_literal_like(arena, left, work)? || scalar_is_literal_like(arena, right, work)?)
    {
        return Ok(false);
    }
    Ok(column_stats
        .get(&column_id)
        .is_none_or(|cs| cs.trusted_ndv().is_none()))
}

fn scalar_is_literal_like(
    arena: &ScalarArena,
    mut expr: ScalarId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    loop {
        let node = arena.node(expr);
        work.step()?;
        match node {
            ScalarNode::Literal(_) | ScalarNode::Constant(_) => return Ok(true),
            ScalarNode::Cast { child, .. } | ScalarNode::Nested(child) => expr = *child,
            _ => return Ok(false),
        }
    }
}

fn combined_column_statistics(
    left_stats: &HashMap<ColumnId, ColumnStatistic>,
    right_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> HashMap<ColumnId, ColumnStatistic> {
    let mut combined = left_stats.clone();
    combined.extend(right_stats.clone());
    combined
}

fn derive_join(
    join: &super::operator::LogicalJoinOp,
    scalars: &ScalarArena,
    left_stats: &Statistics,
    right_stats: &Statistics,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Statistics, SqlCompileError> {
    let join_condition = estimate_join_condition_scalar(
        scalars,
        join.condition,
        &left_stats.column_statistics,
        &right_stats.column_statistics,
        work,
    )?;
    let (output_rows, row_count_confidence) = estimate_join_cardinality(&JoinCardInput {
        left: (left_stats.output_row_count, left_stats.row_count_confidence),
        right: (
            right_stats.output_row_count,
            right_stats.row_count_confidence,
        ),
        kind: join.join_type,
        eq_key_ndvs: join_condition.eq_key_ndvs,
        non_equi_selectivity: join_condition.residual_selectivity,
    });

    let column_statistics = merge_join_column_statistics(
        left_stats,
        right_stats,
        output_rows,
        row_count_confidence,
        join.join_type,
        &join_condition.eq_key_pairs,
    );

    Ok(Statistics {
        output_row_count: output_rows,
        row_count_confidence,
        column_statistics,
    })
}

/// Widen the nullable flags of `left_cols` and `right_cols` according to the
/// join's outer-join semantics and return the concatenated result.
///
///  - Inner, Cross:        no widening
///  - LeftOuter:           widen right columns to nullable
///  - RightOuter:          widen left columns to nullable
///  - FullOuter:           widen both sides to nullable
///  - LeftSemi, LeftAnti:  only left columns survive; no widening needed
///  - RightSemi, RightAnti: only right columns survive; no widening needed
fn widen_for_join_kind(
    join_type: crate::common::JoinKind,
    left_cols: Vec<crate::common::OutputColumn>,
    right_cols: Vec<crate::common::OutputColumn>,
) -> Vec<crate::common::OutputColumn> {
    use crate::common::JoinKind::*;
    fn widen(cols: Vec<crate::common::OutputColumn>) -> Vec<crate::common::OutputColumn> {
        cols.into_iter()
            .map(|mut c| {
                c.value_type = c
                    .value_type
                    .with_nullable(true)
                    .expect("validated root NULL contract");
                c
            })
            .collect()
    }
    match join_type {
        LeftMark { .. } => {
            let mut output = left_cols;
            output.push(join_type.mark_output().expect("mark output"));
            output
        }
        Inner | Cross => {
            let mut out = left_cols;
            out.extend(right_cols);
            out
        }
        LeftOuter => {
            let mut out = left_cols;
            out.extend(widen(right_cols));
            out
        }
        RightOuter => {
            let mut out = widen(left_cols);
            out.extend(right_cols);
            out
        }
        FullOuter => {
            let mut out = widen(left_cols);
            out.extend(widen(right_cols));
            out
        }
        LeftSemi | LeftAnti | NullAwareLeftAnti => left_cols,
        RightSemi | RightAnti => right_cols,
    }
}

/// Derive output columns for a group from its first expression.
fn derive_output_columns(memo: &Memo, group_idx: usize) -> Vec<crate::common::OutputColumn> {
    let group = &memo.groups[group_idx];
    let expr = group.logical_exprs.first().or(group.physical_exprs.first());

    let Some(expr) = expr else {
        return vec![];
    };

    match &expr.op {
        Operator::LogicalScan(s) => s.columns.clone(),
        Operator::LogicalProject(p) => p
            .items
            .iter()
            .map(|item| crate::common::OutputColumn {
                column_id: item.output_column_id,
                name: item.output_name.clone(),
                value_type: memo.scalars.value_type(item.expr).clone(),

                is_internal: false,
            })
            .collect(),
        Operator::LogicalAggregate(a) => a.output_columns.clone(),
        Operator::LogicalChangeEventExpand(e) => e.output_columns.clone(),
        Operator::LogicalWindow(w) => w.output_columns.clone(),
        Operator::LogicalValues(v) => v.columns.clone(),
        Operator::LogicalSystemTable(v) => v.columns.clone(),
        Operator::LogicalCTEAnchor(_) => child_output_columns(memo, &expr.children, 1),
        Operator::LogicalCTEProduce(c) => c.output_columns.clone(),
        Operator::LogicalCTEConsume(c) => c.output_columns.clone(),
        Operator::LogicalGenerateSeries(g) => {
            vec![crate::common::OutputColumn {
                column_id: g.output_column_id,
                name: g.column_name.clone(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),

                is_internal: false,
            }]
        }
        Operator::LogicalTableFunction(tf) => {
            let mut cols = child_output_columns(memo, &expr.children, 0);
            cols.extend(tf.output_columns.clone());
            cols
        }

        Operator::LogicalRepeat(repeat) => repeat_output_columns(memo, &expr.children, repeat),

        // Passthrough operators: inherit output columns from first child.
        Operator::LogicalFilter(_)
        | Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalAssertOneRow(_) => {
            if let Some(&child_id) = expr.children.first() {
                memo.groups[child_id]
                    .logical_props
                    .as_ref()
                    .map(|p| p.output_columns.clone())
                    .unwrap_or_default()
            } else {
                vec![]
            }
        }

        // Join: derive output columns with nullable widening per join kind.
        // SEMI/ANTI return only the surviving side; OUTER widens the null-producing side.
        Operator::LogicalJoin(j) => {
            let left_cols = expr
                .children
                .first()
                .and_then(|&id| memo.groups[id].logical_props.as_ref())
                .map(|p| p.output_columns.clone())
                .unwrap_or_default();
            let right_cols = expr
                .children
                .get(1)
                .and_then(|&id| memo.groups[id].logical_props.as_ref())
                .map(|p| p.output_columns.clone())
                .unwrap_or_default();
            widen_for_join_kind(j.join_type, left_cols, right_cols)
        }

        Operator::LogicalUnion(op) => op.output_columns.clone(),
        Operator::LogicalIntersect(op) => op.output_columns.clone(),
        Operator::LogicalExcept(op) => op.output_columns.clone(),

        // Physical operator counterparts.
        Operator::PhysicalScan(s) => s.columns.clone(),
        Operator::PhysicalProject(p) => p
            .items
            .iter()
            .map(|item| crate::common::OutputColumn {
                column_id: item.output_column_id,
                name: item.output_name.clone(),
                value_type: memo.scalars.value_type(item.expr).clone(),

                is_internal: false,
            })
            .collect(),
        Operator::PhysicalHashAggregate(a) => a.output_columns.clone(),
        Operator::PhysicalChangeEventExpand(e) => e.output_columns.clone(),
        Operator::LogicalPersistentGroupingHash(op)
        | Operator::PhysicalPersistentGroupingHash(op) => op.output_columns.clone(),
        Operator::LogicalContentApply(op) | Operator::PhysicalContentApply(op) => {
            op.output_columns.clone()
        }
        Operator::PhysicalWindow(w) => w.output_columns.clone(),
        Operator::PhysicalValues(v) => v.columns.clone(),
        Operator::PhysicalSystemTable(v) => v.columns.clone(),
        Operator::PhysicalCTEAnchor(_) => child_output_columns(memo, &expr.children, 1),
        Operator::PhysicalCTEProduce(c) => c.output_columns.clone(),
        Operator::PhysicalCTEConsume(c) => c.output_columns.clone(),
        Operator::PhysicalGenerateSeries(g) => {
            vec![crate::common::OutputColumn {
                column_id: g.output_column_id,
                name: g.column_name.clone(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),

                is_internal: false,
            }]
        }
        Operator::PhysicalTableFunction(tf) => {
            let mut cols = child_output_columns(memo, &expr.children, 0);
            cols.extend(tf.output_columns.clone());
            cols
        }
        Operator::PhysicalRepeat(repeat) => repeat_output_columns(memo, &expr.children, repeat),
        Operator::PhysicalFilter(_)
        | Operator::PhysicalSort(_)
        | Operator::PhysicalLimit(_)
        | Operator::PhysicalTopN(_)
        | Operator::PhysicalDistribution(_)
        | Operator::PhysicalAssertOneRow(_) => {
            if let Some(&child_id) = expr.children.first() {
                memo.groups[child_id]
                    .logical_props
                    .as_ref()
                    .map(|p| p.output_columns.clone())
                    .unwrap_or_default()
            } else {
                vec![]
            }
        }
        Operator::PhysicalHashJoin(j) => {
            let left_cols = expr
                .children
                .first()
                .and_then(|&id| memo.groups[id].logical_props.as_ref())
                .map(|p| p.output_columns.clone())
                .unwrap_or_default();
            let right_cols = expr
                .children
                .get(1)
                .and_then(|&id| memo.groups[id].logical_props.as_ref())
                .map(|p| p.output_columns.clone())
                .unwrap_or_default();
            widen_for_join_kind(j.join_type, left_cols, right_cols)
        }
        Operator::PhysicalNestLoopJoin(j) => {
            let left_cols = expr
                .children
                .first()
                .and_then(|&id| memo.groups[id].logical_props.as_ref())
                .map(|p| p.output_columns.clone())
                .unwrap_or_default();
            let right_cols = expr
                .children
                .get(1)
                .and_then(|&id| memo.groups[id].logical_props.as_ref())
                .map(|p| p.output_columns.clone())
                .unwrap_or_default();
            widen_for_join_kind(j.join_type, left_cols, right_cols)
        }
        Operator::PhysicalUnion(op) => op.output_columns.clone(),
        Operator::PhysicalIntersect(op) => op.output_columns.clone(),
        Operator::PhysicalExcept(op) => op.output_columns.clone(),

        // Apply and IMV markers are eliminated before statistics derivation.
        Operator::LogicalApply(_) => {
            unreachable!(
                "Apply operator must be eliminated by SubqueryRewrite before output-column derivation"
            )
        }
        Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => {
            unreachable!(
                "IMV marker operators must be eliminated by the IMV rewrite stage before output-column derivation"
            )
        }
    }
}

fn child_output_columns(
    memo: &Memo,
    children: &[usize],
    child_idx: usize,
) -> Vec<crate::common::OutputColumn> {
    children
        .get(child_idx)
        .and_then(|&child_id| memo.groups[child_id].logical_props.as_ref())
        .map(|props| props.output_columns.clone())
        .unwrap_or_default()
}

fn repeat_output_columns(
    memo: &Memo,
    children: &[usize],
    repeat: &super::operator::RepeatOp,
) -> Vec<crate::common::OutputColumn> {
    let mut columns = child_output_columns(memo, children, 0);
    for column in &mut columns {
        if repeat.all_rollup_column_ids.contains(&column.column_id)
            && repeat
                .repeat_column_ref_ids
                .iter()
                .any(|set| !set.contains(&column.column_id))
        {
            column.value_type = column
                .value_type
                .with_nullable(true)
                .expect("validated root NULL contract");
        }
    }
    columns.extend(repeat.grouping_fn_ids.iter().map(|(name, column_id)| {
        crate::common::OutputColumn {
            column_id: *column_id,
            name: name.clone(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),

            is_internal: true,
        }
    }));
    columns
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests;
