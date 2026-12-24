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

use crate::common::JoinKind;
use crate::optimizer::estimate::arith::{MAX_ROW_COUNT, damped_conjunction, sat_add, sat_mul};
use crate::optimizer::statistics::{
    ANTI_JOIN_SELECTIVITY, Confidence, PREDICATE_UNKNOWN_FILTER, SEMI_JOIN_SELECTIVITY,
    UNKNOWN_GROUP_BY_CORRELATION,
};

pub struct MatchCardInput {
    pub left: (f64, Confidence),
    pub right: (f64, Confidence),
    pub kind: JoinKind,
    pub eq_key_ndvs: Vec<(f64, f64, Confidence)>,
    pub non_equi_selectivity: Option<(f64, Confidence)>,
}

/// Rows of a semi, anti or mark join.
pub fn estimate_match_cardinality(input: &MatchCardInput) -> (f64, Confidence) {
    let (left_rows, left_saturated) = row_count(input.left.0);
    let (right_rows, right_saturated) = row_count(input.right.0);
    let input_saturated = left_saturated || right_saturated;

    let mut confidence_inputs = vec![input.left.1, input.right.1];
    let (rows, saturated, used_default_or_invalid) = match input.kind {
        JoinKind::LeftMark { .. } => return input.left,
        JoinKind::Inner
        | JoinKind::Cross
        | JoinKind::LeftOuter
        | JoinKind::RightOuter
        | JoinKind::FullOuter => {
            unreachable!("joins that return matching pairs are estimated from their keys")
        }
        JoinKind::LeftSemi => {
            let (selectivity, used_default_or_invalid) =
                semi_selectivity(input, right_rows, &mut confidence_inputs);
            let (rows, saturated) = bounded_side_rows(left_rows, selectivity);
            (rows, saturated, used_default_or_invalid)
        }
        JoinKind::RightSemi => {
            let (selectivity, used_default_or_invalid) =
                semi_selectivity(input, left_rows, &mut confidence_inputs);
            let (rows, saturated) = bounded_side_rows(right_rows, selectivity);
            (rows, saturated, used_default_or_invalid)
        }
        JoinKind::LeftAnti | JoinKind::NullAwareLeftAnti => {
            let (rows, saturated) = bounded_side_rows(left_rows, ANTI_JOIN_SELECTIVITY);
            (rows, saturated, true)
        }
        JoinKind::RightAnti => {
            let (rows, saturated) = bounded_side_rows(right_rows, ANTI_JOIN_SELECTIVITY);
            (rows, saturated, true)
        }
    };

    if input_saturated || saturated || rows >= MAX_ROW_COUNT {
        return (MAX_ROW_COUNT.min(rows), Confidence::Fallback);
    }

    let combined_input_conf = confidence_inputs
        .into_iter()
        .reduce(Confidence::combine)
        .unwrap_or(Confidence::Estimated);
    (
        rows,
        Confidence::derive(&[combined_input_conf], used_default_or_invalid),
    )
}

pub(crate) fn union_all_rows(inputs: &[f64]) -> (f64, bool) {
    let mut rows = 0.0;
    let mut saturated_or_defaulted = false;
    for &input in inputs {
        let (input_rows, input_defaulted) = normalize_set_op_input_rows(input);
        saturated_or_defaulted |= input_defaulted;
        let Some(input_rows) = input_rows else {
            continue;
        };
        let (next, next_saturated) = sat_add(rows, input_rows);
        rows = next;
        saturated_or_defaulted |= next_saturated;
    }
    (rows, saturated_or_defaulted)
}

pub(crate) fn union_distinct_rows(inputs: &[f64]) -> (f64, bool) {
    let (union_rows, union_saturated) = union_all_rows(inputs);
    let (rows, saturated) = sat_mul(union_rows, UNKNOWN_GROUP_BY_CORRELATION);
    (rows, union_saturated || saturated)
}

pub(crate) fn intersect_rows(inputs: &[f64]) -> (f64, bool) {
    let Some(min_rows) = inputs
        .iter()
        .copied()
        .filter(|rows| !rows.is_nan())
        .reduce(f64::min)
    else {
        return (1.0, true);
    };
    let (rows, saturated) = sat_mul(min_rows, 0.5);
    finite_positive_rows(rows, saturated)
}

pub(crate) fn except_rows(inputs: &[f64]) -> (f64, bool) {
    let Some(&first_rows) = inputs.first() else {
        return (1.0, true);
    };
    let (rows, saturated) = sat_mul(first_rows, 0.5);
    finite_positive_rows(rows, saturated)
}

fn finite_positive_rows(rows: f64, saturated_or_defaulted: bool) -> (f64, bool) {
    if !rows.is_finite() || rows < 1.0 {
        (1.0, true)
    } else {
        (rows, saturated_or_defaulted)
    }
}

fn normalize_set_op_input_rows(rows: f64) -> (Option<f64>, bool) {
    if rows.is_finite() && rows >= 0.0 {
        (Some(rows), false)
    } else {
        (None, true)
    }
}

fn row_count(rows: f64) -> (f64, bool) {
    if rows.is_nan() {
        return (1.0, true);
    }
    sat_mul(rows.max(1.0), 1.0)
}

fn ndv_denominator(left_ndv: f64, right_ndv: f64) -> (f64, bool) {
    let left = valid_ndv(left_ndv);
    let right = valid_ndv(right_ndv);
    let denominator = match (left, right) {
        (Some(left), Some(right)) => left.max(right),
        (Some(ndv), None) | (None, Some(ndv)) => ndv,
        (None, None) => 1.0,
    };
    (denominator, left.is_none() || right.is_none())
}

fn valid_ndv(ndv: f64) -> Option<f64> {
    if ndv.is_finite() && ndv > 0.0 {
        Some(ndv.max(1.0))
    } else {
        None
    }
}

fn semi_selectivity(
    input: &MatchCardInput,
    matching_side_rows: f64,
    confidence_inputs: &mut Vec<Confidence>,
) -> (f64, bool) {
    let mut selectivities = Vec::new();
    let mut key_selectivities = Vec::with_capacity(input.eq_key_ndvs.len());
    let mut used_default_or_invalid = false;
    let mut used_fallback_key_ndv = false;

    for &(left_ndv, right_ndv, confidence) in &input.eq_key_ndvs {
        confidence_inputs.push(confidence);
        used_fallback_key_ndv |= confidence == Confidence::Fallback;
        let (denominator, invalid_ndv) = ndv_denominator(left_ndv, right_ndv);
        used_default_or_invalid |= invalid_ndv;
        key_selectivities.push(1.0 / denominator);
    }

    if !key_selectivities.is_empty() {
        let key_selectivity = damped_conjunction(&key_selectivities);
        let (match_probability, saturated) = sat_mul(matching_side_rows, key_selectivity);
        used_default_or_invalid |= saturated;
        let upper_bound = if used_fallback_key_ndv {
            used_default_or_invalid = true;
            PREDICATE_UNKNOWN_FILTER
        } else {
            1.0
        };
        selectivities.push(match_probability.clamp(0.0, upper_bound));
    }

    if let Some((selectivity, confidence)) = input.non_equi_selectivity {
        confidence_inputs.push(confidence);
        let (selectivity, invalid_selectivity) = clamp_selectivity(selectivity);
        used_default_or_invalid |= invalid_selectivity;
        selectivities.push(selectivity);
    }

    if selectivities.is_empty() {
        return (SEMI_JOIN_SELECTIVITY, true);
    }

    (damped_conjunction(&selectivities), used_default_or_invalid)
}

fn bounded_side_rows(side_rows: f64, selectivity: f64) -> (f64, bool) {
    let (selectivity, invalid_selectivity) = clamp_selectivity(selectivity);
    let (rows, saturated) = sat_mul(side_rows, selectivity);
    (rows.clamp(1.0, side_rows), saturated || invalid_selectivity)
}

fn clamp_selectivity(selectivity: f64) -> (f64, bool) {
    if selectivity.is_finite() {
        (
            selectivity.clamp(0.0, 1.0),
            !(0.0..=1.0).contains(&selectivity),
        )
    } else {
        (1.0, true)
    }
}

#[cfg(test)]
mod tests;
