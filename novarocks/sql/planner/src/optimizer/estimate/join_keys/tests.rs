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

use super::*;

fn side(ndv: impl Into<Option<f64>>, nulls: impl Into<Option<f64>>) -> KeySide {
    KeySide {
        ndv: ndv.into(),
        nulls: nulls.into(),
    }
}

fn key(left: KeySide, right: KeySide) -> KeyInput {
    KeyInput {
        left,
        right,
        null_safe: false,
    }
}

fn close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() <= expected.abs() * 1e-9,
        "{actual} != {expected}"
    );
}

#[test]
fn later_keys_contribute_with_quarter_powers() {
    // TPC-H Q9: lineitem joins partsupp on part and supplier.
    let value = combine_keys(&mut [1. / 10_000., 1. / 200_000.]);
    close(value, 1. / 200_000. * (1f64 / 10_000.).powf(0.25));
    close(value * 6_000_000. * 800_000., 2_400_000.);
    close(
        combine_keys(&mut [0.5, 0.1, 0.25]),
        0.1 * 0.25f64.powf(0.25) * 0.5f64.powf(0.0625),
    );
    close(combine_keys(&mut []), 1.);
}

#[test]
fn nulls_reduce_equality_and_pair_with_each_other_when_safe() {
    let equal = key(side(10., 0.2), side(10., None));
    close(key_match(&equal, 1.).0, 0.08);

    let mut safe = key(side(500., 0.5), side(500., 0.5));
    safe.null_safe = true;
    close(key_match(&safe, 1.).0 * 1_000_000., 250_500.);

    // One side without NULL decides, whatever the other side reports.
    for other in [Some(0.5), None] {
        safe.left.nulls = Some(0.);
        safe.right.nulls = other;
        let plain = KeyInput {
            null_safe: false,
            ..safe
        };
        assert_eq!(key_match(&safe, 1.), key_match(&plain, 1.));
        assert!(!key_match(&safe, 1.).1);
    }
    safe.left.nulls = Some(0.5);
    safe.right.nulls = None;
    assert!(key_match(&safe, 1.).1);
}

#[test]
fn keys_without_counts_share_one_discount() {
    let known = join_key_selectivity(&key(side(100., 0.), side(50., 0.)), 1.);
    let missing = |base| join_key_selectivity(&key(side(None, 0.), side(5., 0.)), base);
    let value = |classes: Vec<Vec<KeySelectivity>>| keys_selectivity(classes);

    let mixed = value(vec![vec![missing(1000.)], vec![known], vec![missing(10.)]]);
    close(mixed.value, 0.9 / 100.);
    assert!(mixed.assumed);

    close(value(vec![vec![missing(1000.)]]).value, 1. / 1000.);
    close(
        value(vec![vec![missing(10.)], vec![missing(1000.)]]).value,
        0.9 / 1000.,
    );
    // Both comparisons cover one pair of classes, so the counted one stands.
    let same = value(vec![vec![missing(1000.), known]]);
    close(same.value, 1. / 100.);
    assert!(!same.assumed);
    close(value(vec![]).value, 1.);
}
