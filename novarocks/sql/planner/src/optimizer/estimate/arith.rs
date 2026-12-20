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

//! Saturating arithmetic for row-count estimation.
//!
//! Row counts are `f64` but must never reach the magnitudes that the EXPLAIN
//! renderer would saturate into `i64::MAX`. Every product/sum/quotient that
//! feeds a row count goes through these helpers, which clamp to
//! [`MAX_ROW_COUNT`] and report whether the cap was hit (so callers can
//! downgrade confidence to `Fallback`).

/// Upper bound for any estimated row count. Far below `i64::MAX / 2` and any
/// realistic table size, so it both prevents f64 overflow in downstream
/// products and renders cleanly instead of `9223372036854775807`.
pub const MAX_ROW_COUNT: f64 = 1e15;

/// `a * b`, clamped to `[0, MAX_ROW_COUNT]`. Returns `(value, saturated)`.
/// Non-finite results saturate (never propagate NaN/inf).
pub fn sat_mul(a: f64, b: f64) -> (f64, bool) {
    clamp_row_count(a * b)
}

/// `a + b`, clamped to `[0, MAX_ROW_COUNT]`.
pub fn sat_add(a: f64, b: f64) -> (f64, bool) {
    clamp_row_count(a + b)
}

/// `a / b`. Guards `b <= 0` (returns the numerator + saturated=true rather
/// than NaN/inf).
#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub fn sat_div(a: f64, b: f64) -> (f64, bool) {
    if b <= 0.0 {
        let (v, _) = clamp_row_count(a);
        return (v, true);
    }
    clamp_row_count(a / b)
}

fn clamp_row_count(v: f64) -> (f64, bool) {
    if v.is_nan() {
        (0.0, true)
    } else if v >= MAX_ROW_COUNT || v.is_infinite() {
        (MAX_ROW_COUNT, true)
    } else if v < 0.0 {
        (0.0, true)
    } else {
        (v, false)
    }
}

/// Combine independent selectivities with exponential backoff so a conjunction
/// never collapses toward zero. Sorts ascending (strongest/smallest first),
/// then `s1 * s2^(1/2) * s3^(1/4) * ...`. Empty slice -> 1.0 (no reduction).
pub fn damped_conjunction(selectivities: &[f64]) -> f64 {
    let mut s: Vec<f64> = selectivities
        .iter()
        .copied()
        .filter(|v| v.is_finite())
        .map(|v| v.clamp(0.0, 1.0))
        .collect();
    if s.is_empty() {
        return 1.0;
    }
    s.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mut combined = 1.0f64;
    let mut exp = 1.0f64;
    for sel in s {
        combined *= sel.powf(exp);
        exp *= 0.5;
    }
    combined
}

#[cfg(test)]
mod tests;
