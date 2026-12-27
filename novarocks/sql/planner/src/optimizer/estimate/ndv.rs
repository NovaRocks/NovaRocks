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

use super::arith::sat_mul;

/// A column's NDV can never exceed the number of surviving rows.
///
/// Invalid row counts or NDVs collapse to the conservative minimum NDV of 1.0.
pub(crate) fn cap_ndv_at_rows(ndv: f64, rows: f64) -> f64 {
    if !rows.is_finite() || rows <= 0.0 {
        return 1.0;
    }

    let ndv = if !ndv.is_finite() || ndv < 1.0 {
        1.0
    } else {
        ndv
    };
    ndv.min(rows).max(1.0)
}

/// Estimate grouped-aggregate output rows from group-key NDVs. Uses a damped
/// product (so many keys don't explode) capped at child_rows (one row per group).
pub(crate) fn agg_group_rows(group_key_ndvs: &[f64], child_rows: f64) -> f64 {
    if group_key_ndvs.is_empty() {
        return 1.0;
    }

    let combined_ndv: f64 = {
        let mut sorted: Vec<f64> = group_key_ndvs
            .iter()
            .copied()
            .map(|n| if n.is_finite() { n.max(1.0) } else { 1.0 })
            .collect();
        sorted.sort_by(|a, b| b.partial_cmp(a).unwrap());
        let mut product = 1.0;
        let mut exp = 1.0;
        for ndv in sorted {
            product = sat_mul(product, ndv.powf(exp)).0;
            exp *= 0.5;
        }
        product
    };
    // The output has one row per distinct group, so the hard upper bound is the
    // input row count, NOT input * correlation. Capping at child_rows * 0.75 would
    // double-discount a two-phase aggregate's GLOBAL phase (whose input is the
    // already-reduced LOCAL output), making the estimate stage-DEPENDENT. child_rows
    // is the stage-idempotent cap. The 0.75 UNKNOWN_GROUP_BY_CORRELATION belongs to
    // multi-column NDV combination / unknown-NDV fallback, not to this row-count cap.
    let capped = if child_rows.is_finite() && child_rows > 0.0 {
        child_rows
    } else {
        1.0
    };
    combined_ndv.min(capped).max(1.0)
}

#[cfg(test)]
mod tests;
