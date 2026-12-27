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

//! Check how the estimator treats missing distinct counts.

use super::*;

use crate::optimizer::estimate::arith::MAX_ROW_COUNT;

#[test]
fn filter_ndv_capped_at_output_rows() {
    // NDV cannot exceed surviving rows.
    assert_eq!(cap_ndv_at_rows(1000.0, 50.0), 50.0);
    assert_eq!(cap_ndv_at_rows(30.0, 50.0), 30.0);
}

#[test]
fn join_output_ndv_capped_at_output_rows() {
    assert_eq!(cap_ndv_at_rows(1e6, 8.0), 8.0);
}

#[test]
fn filter_ndv_cap_handles_invalid_inputs_conservatively() {
    assert_eq!(cap_ndv_at_rows(1000.0, 0.0), 1.0);
    assert_eq!(cap_ndv_at_rows(1000.0, f64::NAN), 1.0);
    assert_eq!(cap_ndv_at_rows(1000.0, f64::INFINITY), 1.0);
    assert_eq!(cap_ndv_at_rows(f64::NAN, 50.0), 1.0);
    assert_eq!(cap_ndv_at_rows(f64::INFINITY, 50.0), 1.0);
    assert_eq!(cap_ndv_at_rows(0.5, 50.0), 1.0);
}

#[test]
fn agg_group_rows_uses_damped_product_when_cap_does_not_bind() {
    let expected = 100.0 * 100.0_f64.sqrt() * 100.0_f64.powf(0.25);
    let rows = agg_group_rows(&[100.0, 100.0, 100.0], 1_000_000.0);
    assert!((rows - expected).abs() < 0.000_001);
    assert!(rows < 100.0 * 100.0 * 100.0);
}

#[test]
fn agg_group_rows_weights_larger_ndvs_first() {
    let expected = 10_000.0 * 100.0_f64.sqrt() * 10.0_f64.powf(0.25);
    let rows = agg_group_rows(&[10.0, 10_000.0, 100.0], 1_000_000.0);
    assert!((rows - expected).abs() < 0.000_001);
}

#[test]
fn agg_group_rows_damped_and_capped() {
    let rows = agg_group_rows(&[1_000_000.0, 1_000_000.0], 10_000.0);
    assert_eq!(rows, 10_000.0);
    assert!(rows > 1.0);
}

#[test]
fn agg_group_rows_handles_invalid_inputs_conservatively() {
    assert_eq!(agg_group_rows(&[10.0, 10.0], f64::NAN), 1.0);
    assert_eq!(agg_group_rows(&[10.0, 10.0], f64::INFINITY), 1.0);
    assert_eq!(agg_group_rows(&[f64::INFINITY, 25.0], 1_000.0), 25.0);
}

#[test]
fn agg_group_rows_caps_huge_inputs_at_max_row_count() {
    let rows = agg_group_rows(&[f64::MAX, f64::MAX, f64::MAX], f64::MAX);
    assert!(rows.is_finite());
    assert!(rows <= MAX_ROW_COUNT);
    assert_eq!(rows, MAX_ROW_COUNT);
}

#[test]
fn agg_group_rows_is_stage_idempotent_when_cap_binds() {
    // High NDV (1000) over few rows (200): combined_ndv (1000) > input_rows (200),
    // so the row-count cap BINDS (the case the old child_rows*0.75 cap got wrong).
    // A two-phase aggregate must equal a single-phase one: re-aggregating an
    // already-grouped input must NOT shrink it further (stage-idempotent).
    let ndvs = [1000.0];
    let input = 200.0;

    let single = agg_group_rows(&ndvs, input);
    let local = agg_group_rows(&ndvs, input);
    let global = agg_group_rows(&ndvs, local); // GLOBAL agg runs over LOCAL's output

    assert_eq!(
        single, global,
        "two-phase agg (global over local) must equal single-phase: stage-idempotent"
    );
    assert_eq!(
        single, input,
        "row-count cap must bind at input_rows, not input*0.75"
    );
}
