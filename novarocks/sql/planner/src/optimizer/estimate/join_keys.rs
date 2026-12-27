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

//! Selectivity of the equality keys of one join.
//!
//! The per-key formula and its combination follow Trino 484. A key without
//! distinct counts uses the unfiltered size of its relation instead.

use crate::optimizer::statistics::UNKNOWN_JOIN_KEYS_FILTER;

/// Trino 484's default for optimizer.join-multi-clause-independence-factor.
const NEXT_KEY_EXPONENT: f64 = 0.25;

#[derive(Clone, Copy, Debug)]
pub(crate) struct KeySide {
    pub ndv: Option<f64>,
    pub nulls: Option<f64>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct KeyInput {
    pub left: KeySide,
    pub right: KeySide,
    pub null_safe: bool,
}

impl KeyInput {
    pub(crate) fn rejects_nulls(&self) -> bool {
        !self.null_safe || self.left.nulls == Some(0.) || self.right.nulls == Some(0.)
    }
}

/// Matching share of the cross product, and whether the NULL share was unknown.
/// `missing_ndv` replaces an absent distinct count.
pub(crate) fn key_match(key: &KeyInput, missing_ndv: f64) -> (f64, bool) {
    let ndv = key
        .left
        .ndv
        .unwrap_or(missing_ndv)
        .max(key.right.ndv.unwrap_or(missing_ndv))
        .max(1.);
    let non_null = |side: KeySide| 1. - side.nulls.unwrap_or(0.);
    let equal = non_null(key.left) * non_null(key.right) / ndv;
    if key.rejects_nulls() {
        return (equal, false);
    }
    match key.left.nulls.zip(key.right.nulls) {
        Some((left, right)) => (equal + left * right, false),
        None => (equal, true),
    }
}

/// One key's share of the cross product.
#[derive(Clone, Copy, Debug)]
pub(crate) struct KeySelectivity {
    value: f64,
    /// Both distinct counts were known.
    counted: bool,
    unknown_nulls: bool,
}

impl KeySelectivity {
    pub(crate) fn parts(self) -> (f64, bool) {
        (self.value, self.counted)
    }
}

pub(crate) fn join_key_selectivity(key: &KeyInput, base_rows: f64) -> KeySelectivity {
    let (value, unknown_nulls) = key_match(key, base_rows);
    KeySelectivity {
        value,
        counted: key.left.ndv.is_some() && key.right.ndv.is_some(),
        unknown_nulls,
    }
}

pub(crate) struct KeysSelectivity {
    pub value: f64,
    /// Part of the value rests on an assumption instead of statistics.
    pub assumed: bool,
}

/// Combine the keys of one join. Each inner list holds the comparisons of one
/// pair of equivalence classes and counts once.
pub(crate) fn keys_selectivity(
    classes: impl IntoIterator<Item = Vec<KeySelectivity>>,
) -> KeysSelectivity {
    let mut counted = Vec::new();
    let mut missing = Vec::new();
    let mut assumed = false;
    for class in classes {
        let strongest = |known: bool| {
            class
                .iter()
                .filter(|key| key.counted == known)
                .min_by(|a, b| a.value.total_cmp(&b.value))
        };
        if let Some(key) = strongest(true) {
            assumed |= key.unknown_nulls;
            counted.push(key.value);
        } else if let Some(key) = strongest(false) {
            assumed = true;
            missing.push(key.value);
        }
    }
    let value = if !counted.is_empty() {
        let rest = if missing.is_empty() {
            1.
        } else {
            UNKNOWN_JOIN_KEYS_FILTER
        };
        combine_keys(&mut counted) * rest
    } else if let Some(strongest) = missing.iter().copied().reduce(f64::min) {
        let rest = if missing.len() == 1 {
            1.
        } else {
            UNKNOWN_JOIN_KEYS_FILTER
        };
        strongest * rest
    } else {
        1.
    };
    KeysSelectivity { value, assumed }
}

/// `s1 * s2^(1/4) * s3^(1/16) ...` with the most selective key first.
pub(crate) fn combine_keys(selectivities: &mut [f64]) -> f64 {
    selectivities.sort_by(f64::total_cmp);
    let mut exponent = 1.;
    selectivities.iter().fold(1., |product, selectivity| {
        let next = product * selectivity.powf(exponent);
        exponent *= NEXT_KEY_EXPONENT;
        next
    })
}

#[cfg(test)]
mod tests;
