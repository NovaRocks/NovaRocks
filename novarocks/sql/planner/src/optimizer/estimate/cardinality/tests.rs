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

//! Observe the row count estimated from private key statistics.

use super::*;
use crate::analysis::JoinKind;
use crate::optimizer::statistics::Confidence;

fn inp(kind: JoinKind, l: f64, r: f64, keys: Vec<(f64, f64)>) -> MatchCardInput {
    inp_with_key_conf(kind, l, r, keys, Confidence::Exact)
}

fn inp_with_key_conf(
    kind: JoinKind,
    l: f64,
    r: f64,
    keys: Vec<(f64, f64)>,
    key_confidence: Confidence,
) -> MatchCardInput {
    MatchCardInput {
        left: (l, Confidence::Estimated),
        right: (r, Confidence::Estimated),
        kind,
        eq_key_ndvs: keys
            .into_iter()
            .map(|(a, b)| (a, b, key_confidence))
            .collect(),
        non_equi_selectivity: None,
    }
}

#[test]
fn default_semi_and_anti_selectivity_are_fallback() {
    let exact_input = MatchCardInput {
        left: (1000.0, Confidence::Exact),
        right: (50.0, Confidence::Exact),
        kind: JoinKind::LeftSemi,
        eq_key_ndvs: vec![],
        non_equi_selectivity: None,
    };
    let (_, semi_conf) = estimate_match_cardinality(&exact_input);
    assert_eq!(semi_conf, Confidence::Fallback);

    let anti_input = MatchCardInput {
        kind: JoinKind::LeftAnti,
        ..exact_input
    };
    let (_, anti_conf) = estimate_match_cardinality(&anti_input);
    assert_eq!(anti_conf, Confidence::Fallback);
}

#[test]
fn semi_join_uses_key_ndv_for_match_selectivity() {
    let (left_rows, left_conf) = estimate_match_cardinality(&inp(
        JoinKind::LeftSemi,
        1000.0,
        10.0,
        vec![(1000.0, 1000.0)],
    ));
    assert_eq!(left_conf, Confidence::Estimated);
    assert!((left_rows - 10.0).abs() < 1e-9, "got {left_rows}");

    let (right_rows, right_conf) = estimate_match_cardinality(&inp(
        JoinKind::RightSemi,
        10.0,
        1000.0,
        vec![(1000.0, 1000.0)],
    ));
    assert_eq!(right_conf, Confidence::Estimated);
    assert!((right_rows - 10.0).abs() < 1e-9, "got {right_rows}");
}

#[test]
fn multikey_semi_join_applies_matching_rows_once() {
    let (rows, conf) = estimate_match_cardinality(&inp(
        JoinKind::LeftSemi,
        1000.0,
        100.0,
        vec![(1000.0, 1000.0), (1000.0, 1000.0)],
    ));

    let key_selectivity = crate::optimizer::estimate::arith::damped_conjunction(&[0.001, 0.001]);
    let expected = 1000.0 * (100.0 * key_selectivity);
    assert_eq!(conf, Confidence::Estimated);
    assert!(
        (rows - expected).abs() < 1e-9,
        "got {rows}, expected {expected}"
    );
}

#[test]
fn invalid_ndv_and_selectivity_degrade_confidence() {
    let invalid_ndv_input = MatchCardInput {
        left: (1000.0, Confidence::Exact),
        right: (1000.0, Confidence::Exact),
        kind: JoinKind::LeftSemi,
        eq_key_ndvs: vec![(f64::NAN, -1.0, Confidence::Exact)],
        non_equi_selectivity: None,
    };
    let (ndv_rows, ndv_conf) = estimate_match_cardinality(&invalid_ndv_input);
    assert!(ndv_rows.is_finite());
    assert_eq!(ndv_conf, Confidence::Fallback);

    let invalid_selectivity_input = MatchCardInput {
        eq_key_ndvs: vec![],
        non_equi_selectivity: Some((f64::INFINITY, Confidence::Exact)),
        ..invalid_ndv_input
    };
    let (sel_rows, sel_conf) = estimate_match_cardinality(&invalid_selectivity_input);
    assert!(sel_rows.is_finite());
    assert_eq!(sel_conf, Confidence::Fallback);
}

#[test]
fn semi_and_anti_bounded_by_left() {
    let (semi, _) =
        estimate_match_cardinality(&inp(JoinKind::LeftSemi, 1000.0, 50.0, vec![(10.0, 10.0)]));
    assert!((1.0..=1000.0).contains(&semi));
    let (anti, _) =
        estimate_match_cardinality(&inp(JoinKind::LeftAnti, 1000.0, 50.0, vec![(10.0, 10.0)]));
    assert!((1.0..=1000.0).contains(&anti));
}

#[test]
fn union_all_rows_saturates_huge_inputs() {
    let (rows, saturated) = union_all_rows(&[9.0e14, 9.0e14]);

    assert_eq!(rows, crate::optimizer::estimate::arith::MAX_ROW_COUNT);
    assert!(saturated);
}

#[test]
fn union_all_rows_preserves_valid_rows_across_invalid_inputs() {
    let (rows, saturated_or_defaulted) =
        union_all_rows(&[100.0, f64::NAN, f64::INFINITY, -25.0, 50.0]);

    assert_eq!(rows, 150.0);
    assert!(saturated_or_defaulted);
}

#[test]
fn union_distinct_rows_applies_unknown_group_correlation() {
    let (rows, saturated) = union_distinct_rows(&[100.0, 300.0]);

    assert_eq!(rows, 300.0);
    assert!(!saturated);
}

#[test]
fn intersect_and_except_rows_are_finite_for_normal_inputs() {
    let (intersect, intersect_defaulted) = intersect_rows(&[1_000.0, 200.0, 500.0]);
    let (except, except_defaulted) = except_rows(&[1_000.0, 200.0, 500.0]);

    assert_eq!(intersect, 100.0);
    assert!(!intersect_defaulted);
    assert_eq!(except, 500.0);
    assert!(!except_defaulted);
}
