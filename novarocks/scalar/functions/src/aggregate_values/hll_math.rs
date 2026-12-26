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

//! The common register coordinates and estimators used by both HLL owners.

#[path = "approx_distinct_bias.rs"]
mod bias;

use crate::KernelFailure;

/// A malformed external value belongs to the selected row. An interruption
/// still belongs to the caller, regardless of the input that exposed it.
#[derive(Debug, Eq, PartialEq)]
pub enum HllReadError {
    Invalid(&'static str),
    Call(KernelFailure),
}

impl From<KernelFailure> for HllReadError {
    fn from(error: KernelFailure) -> Self {
        Self::Call(error)
    }
}

impl HllReadError {
    pub(super) fn into_state(self) -> KernelFailure {
        match self {
            Self::Invalid(message) => crate::kernel_control::internal(message),
            Self::Call(error) => error,
        }
    }

    pub(super) fn into_aggregate(self) -> KernelFailure {
        match self {
            Self::Invalid(message) => crate::invalid_hyperloglog(message),
            Self::Call(error) => error,
        }
    }
}

pub(super) const SPARSE_PRECISION: u32 = 26;
pub(super) const SPARSE_RANK_BITS: u32 = u32::BITS - SPARSE_PRECISION;
pub(super) const SPARSE_RANK_MASK: u32 = (1 << SPARSE_RANK_BITS) - 1;

pub(super) const fn register_count(precision: u8) -> usize {
    1 << precision
}

/// The internal sketch stores the sparse rank, one greater than the public
/// representation's number of trailing-prefix zero bits.
pub(super) fn sparse_entry_from_hash(hash: u64) -> u32 {
    let bucket = (hash >> (u64::BITS - SPARSE_PRECISION)) as u32;
    let rank = ((hash << SPARSE_PRECISION) | (1 << (SPARSE_PRECISION - 1))).leading_zeros() + 1;
    (bucket << SPARSE_RANK_BITS) | rank
}

pub(super) fn apply_sparse_entry(precision: u8, registers: &mut [u8], entry: u32) {
    let extra_bits = SPARSE_PRECISION - u32::from(precision);
    let bucket = entry >> (SPARSE_RANK_BITS + extra_bits);
    let tail = (entry >> SPARSE_RANK_BITS) & ((1 << extra_bits) - 1);
    let rank = if tail == 0 {
        extra_bits + (entry & SPARSE_RANK_MASK)
    } else {
        (tail << (32 - extra_bits)).leading_zeros() + 1
    };
    let register = &mut registers[bucket as usize];
    *register = (*register).max(rank as u8);
}

pub(super) fn estimate_sparse(entries: usize) -> i64 {
    let count = 1 << SPARSE_PRECISION;
    linear_count(count, count - entries)
}

pub(super) fn estimate_dense(
    precision: u8,
    ranks: impl IntoIterator<Item = u8>,
    mut step: impl FnMut() -> Result<(), KernelFailure>,
) -> Result<i64, HllReadError> {
    let mut zero_buckets = 0;
    let mut harmonic = 0.0;
    for rank in ranks {
        step()?;
        zero_buckets += usize::from(rank == 0);
        harmonic += 1.0 / (1u64.wrapping_shl(u32::from(rank)) as f64);
    }
    let buckets = register_count(precision);
    let m = buckets as f64;
    if zero_buckets as f64 > 0.4 * m {
        return Ok(linear_count(buckets, zero_buckets));
    }
    // The Airlift bias curves start at p=4. Small archival payloads can
    // still use the zero-register estimate above.
    if precision < 4 {
        return Err(HllReadError::Invalid(
            "HyperLogLog precision has no dense bias curve",
        ));
    }
    let alpha = match precision {
        4 => 0.673,
        5 => 0.697,
        6 => 0.709,
        _ => 0.7213 / (1.0 + 1.079 / m),
    };
    let raw = alpha * m * m / harmonic;
    Ok(correct_bias(precision, raw).round() as i64)
}

fn linear_count(buckets: usize, zero_buckets: usize) -> i64 {
    let m = buckets as f64;
    (m * (m / zero_buckets as f64).ln()).round() as i64
}

fn correct_bias(precision: u8, estimate: f64) -> f64 {
    let index = (precision - 4) as usize;
    let estimates = bias::RAW_ESTIMATES[index];
    let biases = bias::BIAS[index];
    let bias = match estimates.binary_search_by(|value| value.total_cmp(&estimate)) {
        Ok(index) => biases[index],
        Err(index) if index == 0 || index == estimates.len() => return estimate,
        Err(index) => {
            let x0 = estimates[index - 1];
            let x1 = estimates[index];
            let y0 = biases[index - 1];
            let y1 = biases[index];
            (estimate - x0) * (y1 - y0) / (x1 - x0) + y0
        }
    };
    estimate - bias
}
