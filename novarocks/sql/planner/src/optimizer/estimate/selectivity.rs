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

//! Row count after a filter.

use super::arith::sat_mul;
use crate::optimizer::statistics::Confidence;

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

#[cfg(test)]
mod tests;
