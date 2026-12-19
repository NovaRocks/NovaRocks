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

//! Inspect intermediate estimates computed from private column statistics.

use super::*;
use crate::analysis::JoinKind;
use crate::optimizer::statistics::Confidence;

fn inp(kind: JoinKind, l: f64, r: f64, keys: Vec<(f64, f64)>) -> JoinCardInput {
    inp_with_key_conf(kind, l, r, keys, Confidence::Exact)
}

fn inp_with_key_conf(
    kind: JoinKind,
    l: f64,
    r: f64,
    keys: Vec<(f64, f64)>,
    key_confidence: Confidence,
) -> JoinCardInput {
    JoinCardInput {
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
fn single_key_inner_matches_containment() {
    let (rows, _) =
        estimate_join_cardinality(&inp(JoinKind::Inner, 1000.0, 800.0, vec![(100.0, 50.0)]));
    assert!((rows - 8000.0).abs() < 1.0, "got {rows}");
}

#[test]
fn single_key_inner_equals_legacy_containment_formula() {
    // Single-key inner joins must stay equivalent to the legacy containment formula.
    for &(left, right, ndv) in &[(1000.0, 500.0, 50.0), (10.0, 8.0, 10.0), (1e6, 1e3, 1e4)] {
        let (rows, _) =
            estimate_join_cardinality(&inp(JoinKind::Inner, left, right, vec![(ndv, ndv)]));
        let expected =
            (left * right / ndv).clamp(1.0, crate::optimizer::estimate::arith::MAX_ROW_COUNT);
        assert!(
            (rows - expected).abs() <= expected * 1e-9 + 1.0,
            "left={left} right={right} ndv={ndv}: {rows} vs {expected}"
        );
    }
}

#[test]
fn multikey_inner_does_not_collapse_or_inflate() {
    let (rows, _) = estimate_join_cardinality(&inp(
        JoinKind::Inner,
        1000.0,
        1000.0,
        vec![(100.0, 100.0), (100.0, 100.0)],
    ));
    assert!(
        rows < 10000.0 && rows > 1.0,
        "multikey should reduce below single-key but not collapse: {rows}"
    );
    assert!((rows - 1000.0).abs() < 50.0, "got {rows}");
}

#[test]
fn multikey_inner_same_scale_fallback_keys_keep_many_to_many_risk() {
    let input = JoinCardInput {
        left: (81_000.0, Confidence::Estimated),
        right: (81_000.0, Confidence::Estimated),
        kind: JoinKind::Inner,
        eq_key_ndvs: vec![
            (40.0, 40.0, Confidence::Fallback),
            (40.0, 40.0, Confidence::Fallback),
        ],
        non_equi_selectivity: None,
    };
    let (rows, conf) = estimate_join_cardinality(&input);
    assert_eq!(conf, Confidence::Fallback);
    let expected = 81_000.0 * 81_000.0 * PREDICATE_UNKNOWN_FILTER.powi(2);
    assert!((rows - expected).abs() < 1.0, "got {rows}");
}

#[test]
fn fallback_inner_same_scale_self_join_does_not_collapse_to_input_scale() {
    let input = JoinCardInput {
        left: (350_066.0, Confidence::Fallback),
        right: (115_549.0, Confidence::Fallback),
        kind: JoinKind::Inner,
        eq_key_ndvs: vec![
            (40.0, 40.0, Confidence::Fallback),
            (40.0, 40.0, Confidence::Fallback),
        ],
        non_equi_selectivity: None,
    };

    let (rows, conf) = estimate_join_cardinality(&input);

    assert_eq!(conf, Confidence::Fallback);
    assert!(
        rows > 1_000_000_000.0,
        "same-scale fallback-key join should keep many-to-many risk, got {rows}"
    );
}

#[test]
fn fallback_inner_key_keeps_fact_side_scale() {
    let input = JoinCardInput {
        left: (4_861_000.0, Confidence::Estimated),
        right: (8_100.0, Confidence::Estimated),
        kind: JoinKind::Inner,
        eq_key_ndvs: vec![(10_000.0, 10_000.0, Confidence::Fallback)],
        non_equi_selectivity: None,
    };

    let (rows, conf) = estimate_join_cardinality(&input);

    assert_eq!(conf, Confidence::Fallback);
    assert!((rows - 4_861_000.0).abs() < 1.0, "got {rows}");
}

#[test]
fn fallback_inner_mid_scale_dimension_key_keeps_fact_side_scale() {
    let input = JoinCardInput {
        left: (1_441_548.0, Confidence::Estimated),
        right: (73_049.0, Confidence::Estimated),
        kind: JoinKind::Inner,
        eq_key_ndvs: vec![(12_006.0, 2_702.0, Confidence::Fallback)],
        non_equi_selectivity: None,
    };

    let (rows, conf) = estimate_join_cardinality(&input);

    assert_eq!(conf, Confidence::Fallback);
    assert!(
        rows <= 1_441_548.0,
        "single fallback key with a 20x fact/dimension scale must not inflate to many-to-many rows, got {rows}"
    );
}

#[test]
fn estimated_inner_key_uses_ndv_denominator() {
    // An Estimated NDV is a real value derived (through joins/filters) from
    // base stats, so the inner join uses the standard |L|*|R|/max(ndv)
    // denominator — NOT the many-to-many hedge, which is reserved for
    // Fallback (no-stats, default-NDV) keys. (Previously Estimated was lumped
    // with Fallback and this kept the fact-side max_rows scale.)
    let (rows, conf) = estimate_join_cardinality(&inp_with_key_conf(
        JoinKind::Inner,
        4_861_000.0,
        8_100.0,
        vec![(10_000.0, 10_000.0)],
        Confidence::Estimated,
    ));

    // 4_861_000 * 8_100 / 10_000 ~= 3.94M (System-R denominator estimate).
    let expected = 4_861_000.0 * 8_100.0 / 10_000.0;
    assert!(
        (rows - expected).abs() < 1.0,
        "got {rows}, expected {expected}"
    );
    // A derived NDV must not be downgraded to Fallback.
    assert_ne!(conf, Confidence::Fallback);
}

#[test]
fn outer_join_at_least_preserved_side() {
    let (rows, _) =
        estimate_join_cardinality(&inp(JoinKind::LeftOuter, 5000.0, 10.0, vec![(1e6, 1e6)]));
    assert!(rows >= 5000.0, "left outer must keep >= left rows: {rows}");
}

#[test]
fn cross_join_saturates_with_fallback() {
    let (rows, conf) = estimate_join_cardinality(&inp(JoinKind::Cross, 1e9, 1e9, vec![]));
    assert_eq!(rows, crate::optimizer::estimate::arith::MAX_ROW_COUNT);
    assert_eq!(conf, Confidence::Fallback);
}

#[test]
fn inner_join_reports_fallback_when_intermediate_product_saturates() {
    let (rows, conf) =
        estimate_join_cardinality(&inp(JoinKind::Inner, 1e12, 1e12, vec![(1e12, 1e12)]));
    assert!(rows < crate::optimizer::estimate::arith::MAX_ROW_COUNT);
    assert_eq!(conf, Confidence::Fallback);
}

#[test]
fn default_semi_and_anti_selectivity_are_fallback() {
    let exact_input = JoinCardInput {
        left: (1000.0, Confidence::Exact),
        right: (50.0, Confidence::Exact),
        kind: JoinKind::LeftSemi,
        eq_key_ndvs: vec![],
        non_equi_selectivity: None,
    };
    let (_, semi_conf) = estimate_join_cardinality(&exact_input);
    assert_eq!(semi_conf, Confidence::Fallback);

    let anti_input = JoinCardInput {
        kind: JoinKind::LeftAnti,
        ..exact_input
    };
    let (_, anti_conf) = estimate_join_cardinality(&anti_input);
    assert_eq!(anti_conf, Confidence::Fallback);
}

#[test]
fn semi_join_uses_key_ndv_for_match_selectivity() {
    let (left_rows, left_conf) = estimate_join_cardinality(&inp(
        JoinKind::LeftSemi,
        1000.0,
        10.0,
        vec![(1000.0, 1000.0)],
    ));
    assert_eq!(left_conf, Confidence::Estimated);
    assert!((left_rows - 10.0).abs() < 1e-9, "got {left_rows}");

    let (right_rows, right_conf) = estimate_join_cardinality(&inp(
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
    let (rows, conf) = estimate_join_cardinality(&inp(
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
    let invalid_ndv_input = JoinCardInput {
        left: (1000.0, Confidence::Exact),
        right: (1000.0, Confidence::Exact),
        kind: JoinKind::Inner,
        eq_key_ndvs: vec![(f64::NAN, -1.0, Confidence::Exact)],
        non_equi_selectivity: None,
    };
    let (ndv_rows, ndv_conf) = estimate_join_cardinality(&invalid_ndv_input);
    assert!(ndv_rows.is_finite());
    assert_eq!(ndv_conf, Confidence::Fallback);

    let invalid_selectivity_input = JoinCardInput {
        eq_key_ndvs: vec![],
        non_equi_selectivity: Some((f64::INFINITY, Confidence::Exact)),
        ..invalid_ndv_input
    };
    let (sel_rows, sel_conf) = estimate_join_cardinality(&invalid_selectivity_input);
    assert!(sel_rows.is_finite());
    assert_eq!(sel_conf, Confidence::Fallback);
}

#[test]
fn semi_and_anti_bounded_by_left() {
    let (semi, _) =
        estimate_join_cardinality(&inp(JoinKind::LeftSemi, 1000.0, 50.0, vec![(10.0, 10.0)]));
    assert!((1.0..=1000.0).contains(&semi));
    let (anti, _) =
        estimate_join_cardinality(&inp(JoinKind::LeftAnti, 1000.0, 50.0, vec![(10.0, 10.0)]));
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
