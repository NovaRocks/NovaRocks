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

//! Inspect the selectivity floor and the confidence assigned to the estimate.

use super::*;

use crate::optimizer::statistics::Confidence;

fn assert_finite_non_negative(rows: f64) {
    assert!(rows.is_finite(), "row count must be finite: {rows}");
    assert!(rows >= 0.0, "row count must be non-negative: {rows}");
}

#[test]
fn tiny_selectivity_floors_and_downgrades() {
    let (rows, conf) = apply_filter(1000.0, Confidence::Exact, 1e-6);
    assert_eq!(rows, 1.0);
    assert_eq!(conf, Confidence::Fallback);
}

#[test]
fn valid_non_floor_filters_derive_confidence() {
    let (rows, conf) = apply_filter(1000.0, Confidence::Exact, 0.5);
    assert_eq!(rows, 500.0);
    assert_eq!(conf, Confidence::Estimated);

    let (fallback_rows, fallback_conf) = apply_filter(1000.0, Confidence::Fallback, 0.5);
    assert_eq!(fallback_rows, 500.0);
    assert_eq!(fallback_conf, Confidence::Fallback);
}

#[test]
fn invalid_filter_inputs_return_finite_fallback_rows() {
    let cases = [
        (1000.0, f64::NAN, 0.0),
        (1000.0, f64::INFINITY, 1000.0),
        (f64::NAN, 0.5, 0.0),
        (-10.0, 0.5, 0.0),
        (1000.0, -0.5, 0.0),
    ];

    for (child_rows, selectivity, expected_rows) in cases {
        let (rows, conf) = apply_filter(child_rows, Confidence::Exact, selectivity);
        assert_finite_non_negative(rows);
        assert_eq!(
            rows, expected_rows,
            "child_rows={child_rows}, selectivity={selectivity}"
        );
        assert_eq!(
            conf,
            Confidence::Fallback,
            "child_rows={child_rows}, selectivity={selectivity}"
        );
    }
}
