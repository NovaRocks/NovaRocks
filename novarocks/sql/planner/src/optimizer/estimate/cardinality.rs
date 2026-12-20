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

const INEXACT_KEY_FACT_DIM_SCALE_THRESHOLD: f64 = 16.0;

pub struct JoinCardInput {
    pub left: (f64, Confidence),
    pub right: (f64, Confidence),
    pub kind: JoinKind,
    pub eq_key_ndvs: Vec<(f64, f64, Confidence)>,
    pub non_equi_selectivity: Option<(f64, Confidence)>,
}

pub fn estimate_join_cardinality(input: &JoinCardInput) -> (f64, Confidence) {
    let (left_rows, left_saturated) = row_count(input.left.0);
    let (right_rows, right_saturated) = row_count(input.right.0);
    let input_saturated = left_saturated || right_saturated;

    let mut confidence_inputs = vec![input.left.1, input.right.1];
    let (rows, saturated, used_default_or_invalid) = match input.kind {
        JoinKind::LeftMark { .. } => return input.left,
        JoinKind::Cross => {
            let (rows, saturated) = sat_mul(left_rows, right_rows);
            (rows, saturated, false)
        }
        JoinKind::Inner => {
            let (rows, saturated, used_default_or_invalid) =
                inner_rows(left_rows, right_rows, input, &mut confidence_inputs);
            (rows.max(1.0), saturated, used_default_or_invalid)
        }
        JoinKind::LeftOuter => {
            let (inner, saturated, used_default_or_invalid) =
                inner_rows(left_rows, right_rows, input, &mut confidence_inputs);
            (inner.max(left_rows), saturated, used_default_or_invalid)
        }
        JoinKind::RightOuter => {
            let (inner, saturated, used_default_or_invalid) =
                inner_rows(left_rows, right_rows, input, &mut confidence_inputs);
            (inner.max(right_rows), saturated, used_default_or_invalid)
        }
        JoinKind::FullOuter => {
            let (inner, saturated, used_default_or_invalid) =
                inner_rows(left_rows, right_rows, input, &mut confidence_inputs);
            (
                inner.max(left_rows).max(right_rows),
                saturated,
                used_default_or_invalid,
            )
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

fn inner_rows(
    left_rows: f64,
    right_rows: f64,
    input: &JoinCardInput,
    confidence_inputs: &mut Vec<Confidence>,
) -> (f64, bool, bool) {
    let key_selectivity = if input.eq_key_ndvs.is_empty() {
        1.0
    } else {
        let mut selectivities = Vec::with_capacity(input.eq_key_ndvs.len());
        let mut used_default_or_invalid = false;
        let mut fallback_key_count = 0;
        for &(left_ndv, right_ndv, confidence) in &input.eq_key_ndvs {
            confidence_inputs.push(confidence);
            let (denominator, invalid_ndv) = ndv_denominator(left_ndv, right_ndv);
            used_default_or_invalid |= invalid_ndv;
            // Only a true Fallback NDV (no real stats, default DEFAULT_JOIN_KEY_NDV)
            // triggers the many-to-many hedge. An Estimated NDV is a real value
            // derived through joins/filters from base stats, so use the standard
            // |L|*|R|/max(ndv) denominator just like Exact. Previously Estimated
            // was lumped with Fallback (`!= Exact`), which made deep joins whose
            // key NDV was correctly propagated still collapse to many-to-many
            // (e.g. tpc-ds q72's depth-4 catalog_sales x customer_demographics).
            let selectivity = if confidence == Confidence::Fallback {
                fallback_key_count += 1;
                if fallback_key_count > 1 {
                    PREDICATE_UNKNOWN_FILTER
                } else {
                    1.0 / denominator
                }
            } else {
                1.0 / denominator
            };
            selectivities.push(selectivity);
        }
        if fallback_key_count > 0 {
            return inner_rows_with_inexact_key_statistics(
                left_rows,
                right_rows,
                input,
                confidence_inputs,
            );
        }
        return inner_rows_with_key_selectivity(
            left_rows,
            right_rows,
            input,
            confidence_inputs,
            damped_conjunction(&selectivities),
            used_default_or_invalid,
        );
    };

    inner_rows_with_key_selectivity(
        left_rows,
        right_rows,
        input,
        confidence_inputs,
        key_selectivity,
        false,
    )
}

fn inner_rows_with_inexact_key_statistics(
    left_rows: f64,
    right_rows: f64,
    input: &JoinCardInput,
    confidence_inputs: &mut Vec<Confidence>,
) -> (f64, bool, bool) {
    let max_rows = left_rows.max(right_rows);
    let min_rows = left_rows.min(right_rows).max(1.0);
    let scale_factor = max_rows / min_rows;

    let key_count = input.eq_key_ndvs.len().max(1) as i32;
    let (base_rows, base_saturated) = if scale_factor >= INEXACT_KEY_FACT_DIM_SCALE_THRESHOLD {
        (max_rows, false)
    } else {
        let (product, product_saturated) = sat_mul(left_rows, right_rows);
        let (rows, selectivity_saturated) =
            sat_mul(product, PREDICATE_UNKNOWN_FILTER.powi(key_count));
        (
            rows.max(max_rows),
            product_saturated || selectivity_saturated,
        )
    };

    let non_equi = non_equi_selectivity(input, confidence_inputs);
    let (rows, saturated) = sat_mul(base_rows, non_equi.0);
    (rows.max(1.0), base_saturated || saturated, true)
}

fn inner_rows_with_key_selectivity(
    left_rows: f64,
    right_rows: f64,
    input: &JoinCardInput,
    confidence_inputs: &mut Vec<Confidence>,
    key_selectivity: f64,
    mut used_default_or_invalid: bool,
) -> (f64, bool, bool) {
    let non_equi = non_equi_selectivity(input, confidence_inputs);
    used_default_or_invalid |= non_equi.1;
    let (product, product_saturated) = sat_mul(left_rows, right_rows);
    let (rows, selectivity_saturated) = sat_mul(product, key_selectivity * non_equi.0);
    (
        rows.max(1.0),
        product_saturated || selectivity_saturated,
        used_default_or_invalid,
    )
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

fn non_equi_selectivity(
    input: &JoinCardInput,
    confidence_inputs: &mut Vec<Confidence>,
) -> (f64, bool) {
    if let Some((selectivity, confidence)) = input.non_equi_selectivity {
        confidence_inputs.push(confidence);
        clamp_selectivity(selectivity)
    } else {
        (1.0, false)
    }
}

fn semi_selectivity(
    input: &JoinCardInput,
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
