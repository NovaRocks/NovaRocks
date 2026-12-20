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

//! Predicate selectivity estimation kernel.

use std::collections::HashMap;

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::{BinOp, LiteralValue};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::statistics::{
    ColumnStatistic, Confidence, IN_PREDICATE_DEFAULT_FILTER, IS_NULL_FILTER,
    PREDICATE_UNKNOWN_FILTER,
};

use super::arith::{damped_conjunction, sat_mul};

/// Estimate selectivity of a predicate expression (0.0..1.0).
pub(crate) fn estimate_selectivity(
    arena: &ScalarArena,
    expr: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> f64 {
    if let Some(operand) = crate::common::negation::scalar_boolean_operand(arena, expr) {
        return 1.0 - estimate_selectivity(arena, operand, column_stats);
    }
    if let Some((probe, candidates)) = crate::common::binary_operator::scalar_in_list(arena, expr) {
        let ndv = extract_column_id(arena, probe)
            .and_then(|column_id| column_stats.get(&column_id))
            .and_then(ColumnStatistic::trusted_ndv_value);
        return ndv.map_or(IN_PREDICATE_DEFAULT_FILTER, |ndv| {
            (candidates.len() as f64 / ndv).min(1.0)
        });
    }
    if let Some((operator, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
    {
        return match operator {
            BinOp::Eq | BinOp::EqForNull => {
                estimate_eq_selectivity(arena, left, right, column_stats)
            }
            BinOp::Ne => 1.0 - estimate_eq_selectivity(arena, left, right, column_stats),
            BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                estimate_range_selectivity(arena, left, right, operator, column_stats)
            }
            _ => PREDICATE_UNKNOWN_FILTER,
        };
    }
    match arena.node(expr) {
        ScalarNode::BooleanConnective {
            left, op, right, ..
        } => match op {
            crate::common::BooleanOp::And => {
                let mut conjuncts = Vec::new();
                flatten_and(arena, expr, &mut conjuncts);
                let sels: Vec<f64> = conjuncts
                    .iter()
                    .map(|c| estimate_selectivity(arena, *c, column_stats))
                    .collect();
                damped_conjunction(&sels)
            }
            crate::common::BooleanOp::ExpandedConjunction
            | crate::common::BooleanOp::ExpandedNegatedConjunction => {
                estimate_selectivity(arena, *left, column_stats)
                    * estimate_selectivity(arena, *right, column_stats)
            }
            crate::common::BooleanOp::Or => {
                let l = estimate_selectivity(arena, *left, column_stats);
                let r = estimate_selectivity(arena, *right, column_stats);
                l + r - l * r
            }
        },
        ScalarNode::IsNull { negated, child } => {
            let col_id = extract_column_id(arena, *child);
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
        ScalarNode::Nested(inner) => estimate_selectivity(arena, *inner, column_stats),
        _ => PREDICATE_UNKNOWN_FILTER,
    }
}

/// Apply a filter selectivity to a child row count. Valid non-empty inputs
/// floor at 1.0 when the selectivity would collapse the row count below one.
/// Invalid inputs return bounded fallback rows so bad stats stay observable.
pub(crate) fn apply_filter(
    child_rows: f64,
    child_conf: Confidence,
    selectivity: f64,
) -> (f64, Confidence) {
    let valid_child_rows = child_rows.is_finite() && child_rows >= 0.0;
    let valid_selectivity = selectivity.is_finite() && (0.0..=1.0).contains(&selectivity);
    let bounded_selectivity = if selectivity.is_nan() {
        0.0
    } else {
        selectivity.clamp(0.0, 1.0)
    };
    let (raw, saturated) = sat_mul(child_rows, bounded_selectivity);
    if !valid_child_rows || !valid_selectivity || saturated {
        return (raw, Confidence::Fallback);
    }

    if raw < 1.0 && child_rows >= 1.0 {
        (1.0, Confidence::Fallback)
    } else {
        (raw.max(0.0), Confidence::derive(&[child_conf], false))
    }
}

/// Flatten a left/right-nested AND tree into its leaf conjuncts.
fn flatten_and(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<ScalarId>) {
    if let ScalarNode::BooleanConnective {
        op: crate::common::BooleanOp::And,
        left,
        right,
        ..
    } = arena.node(expr)
    {
        flatten_and(arena, *left, out);
        flatten_and(arena, *right, out);
    } else if let ScalarNode::Nested(inner) = arena.node(expr) {
        flatten_and(arena, *inner, out);
    } else {
        out.push(expr);
    }
}

fn estimate_eq_selectivity(
    arena: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> f64 {
    // col = literal: prefer trusted NDV, then finite min/max for discrete
    // numeric domains when NDV is only a fallback heuristic.
    if let Some((column_id, column_expr, literal_expr)) =
        extract_column_literal_pair(arena, left, right)
        && let Some(cs) = column_stats.get(&column_id)
    {
        if let Some(ndv) = cs.trusted_ndv_value() {
            return 1.0 / ndv;
        }
        if let Some(selectivity) =
            discrete_domain_equality_selectivity(arena, column_expr, literal_expr, cs)
        {
            return selectivity;
        }
    }
    PREDICATE_UNKNOWN_FILTER
}

fn extract_column_literal_pair(
    arena: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
) -> Option<(ColumnId, ScalarId, ScalarId)> {
    if let Some(column_id) = extract_column_id(arena, left)
        && extract_literal_f64(arena, right).is_some()
    {
        return Some((column_id, left, right));
    }
    if let Some(column_id) = extract_column_id(arena, right)
        && extract_literal_f64(arena, left).is_some()
    {
        return Some((column_id, right, left));
    }
    None
}

fn discrete_domain_equality_selectivity(
    arena: &ScalarArena,
    column_expr: ScalarId,
    literal_expr: ScalarId,
    stat: &ColumnStatistic,
) -> Option<f64> {
    if !is_discrete_numeric_domain(arena.data_type(column_expr)) {
        return None;
    }
    let min = stat.min_value;
    let max = stat.max_value;
    if !min.is_finite() || !max.is_finite() || max < min {
        return None;
    }
    let value = extract_literal_f64(arena, literal_expr)?;
    if value < min || value > max {
        return Some(0.0);
    }
    let domain_width = (max.floor() - min.ceil() + 1.0).max(1.0);
    Some((1.0 / domain_width).clamp(0.0, 1.0))
}

fn is_discrete_numeric_domain(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
    )
}

fn estimate_range_selectivity(
    arena: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
    op: BinOp,
    column_stats: &HashMap<ColumnId, ColumnStatistic>,
) -> f64 {
    // Try to use min/max range if available.
    let (col_id, literal, op) = range_column_and_bound(arena, left, right, op);
    let literal_val = extract_literal_f64(arena, literal);

    if let (Some(column_id), Some(val)) = (col_id, literal_val)
        && let Some(cs) = column_stats.get(&column_id)
    {
        let min = cs.min_value;
        let max = cs.max_value;
        if min.is_finite() && max.is_finite() && max > min {
            let range = max - min;
            return match op {
                BinOp::Lt => ((val - min) / range).clamp(0.01, 0.99),
                BinOp::Le => ((val - min + 1.0) / range).clamp(0.01, 0.99),
                BinOp::Gt => ((max - val) / range).clamp(0.01, 0.99),
                BinOp::Ge => ((max - val + 1.0) / range).clamp(0.01, 0.99),
                _ => 0.5,
            };
        }
    }
    0.5 // default for range predicates
}

pub(crate) fn range_column_and_bound(
    arena: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
    op: BinOp,
) -> (Option<ColumnId>, ScalarId, BinOp) {
    let column = extract_column_id(arena, left);
    if column.is_none()
        && let Some(right_column) = extract_column_id(arena, right)
    {
        // Selected > and >= calls use reversed operands. Orient the estimate
        // around the column without changing the selected expression.
        let reversed = match op {
            BinOp::Lt => BinOp::Gt,
            BinOp::Le => BinOp::Ge,
            BinOp::Gt => BinOp::Lt,
            BinOp::Ge => BinOp::Le,
            _ => return (column, right, op),
        };
        (Some(right_column), left, reversed)
    } else {
        (column, right, op)
    }
}

fn extract_literal_f64(arena: &ScalarArena, expr: ScalarId) -> Option<f64> {
    match arena.node(expr) {
        ScalarNode::Literal(lit) => match &lit.0 {
            LiteralValue::Int(v) => Some(*v as f64),
            LiteralValue::LargeInt(v) => Some(*v as f64),
            LiteralValue::Float(v) => Some(*v),
            LiteralValue::Decimal(s) => s.parse::<f64>().ok(),
            _ => None,
        },
        ScalarNode::Cast { child, .. } => extract_literal_f64(arena, *child),
        ScalarNode::Nested(inner) => extract_literal_f64(arena, *inner),
        _ => None,
    }
}

/// Extract ColumnId from a simple column reference expression.
pub(crate) fn extract_column_id(arena: &ScalarArena, expr: ScalarId) -> Option<ColumnId> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) if *column_id != ColumnId::UNSET => Some(*column_id),
        ScalarNode::Cast { child, .. } => extract_column_id(arena, *child),
        ScalarNode::Nested(inner) => extract_column_id(arena, *inner),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
