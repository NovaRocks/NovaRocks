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

//! Check saturation and precision flags before estimates enter the cost model.

use super::*;

#[test]
fn sat_mul_caps_and_flags() {
    let (v, sat) = sat_mul(1e10, 1e10); // 1e20 > MAX_ROW_COUNT
    assert_eq!(v, MAX_ROW_COUNT);
    assert!(sat);
    let (v2, sat2) = sat_mul(1000.0, 1000.0);
    assert_eq!(v2, 1_000_000.0);
    assert!(!sat2);
    // infinity input saturates, never NaN
    let (v3, sat3) = sat_mul(f64::INFINITY, 2.0);
    assert_eq!(v3, MAX_ROW_COUNT);
    assert!(sat3);
}

#[test]
fn sat_div_guards_zero() {
    let (v, sat) = sat_div(100.0, 0.0);
    assert_eq!(v, 100.0); // numerator returned unchanged
    assert!(sat);
    let (inf, inf_sat) = sat_div(f64::INFINITY, 0.0);
    assert_eq!(inf, MAX_ROW_COUNT);
    assert!(inf_sat);
    let (nan, nan_sat) = sat_div(f64::NAN, 0.0);
    assert_eq!(nan, 0.0);
    assert!(nan_sat);
    let (negative, negative_sat) = sat_div(-1.0, 0.0);
    assert_eq!(negative, 0.0);
    assert!(negative_sat);
    let (v2, sat2) = sat_div(100.0, 4.0);
    assert_eq!(v2, 25.0);
    assert!(!sat2);
}

#[test]
fn damped_conjunction_never_collapses() {
    // 5 predicates at 0.25: naive product = 0.25^5 ~= 0.000977
    let naive = 0.25_f64.powi(5);
    let damped = damped_conjunction(&[0.25, 0.25, 0.25, 0.25, 0.25]);
    assert!(
        damped > naive * 10.0,
        "damped {damped} should be >> naive {naive}"
    );
    assert!(
        damped <= 0.25,
        "damped must not exceed the strongest selectivity"
    );
    assert!((damped_conjunction(&[0.3]) - 0.3).abs() < 1e-9);
    assert_eq!(damped_conjunction(&[]), 1.0);
}
