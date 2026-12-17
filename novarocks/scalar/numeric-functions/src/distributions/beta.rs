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

//! Regularized incomplete beta and its inverse for finite positive shapes.

use super::{RowFailure, RowWork, probability};

/// When the shape sum overflows, even the smaller shape exceeds 2^969.
/// The standard deviation is then far below one ulp of the mean. Compute
/// the sign of x(a+b)-a with an error-free sum and fused products: even
/// the least nonzero difference of these binary rationals is many standard
/// deviations from the mean. At exact equality skew is below binary64
/// precision. Halving both shapes prevents overflow in the sum.
fn concentrated_cdf(a: f64, b: f64, x: f64) -> f64 {
    let (a, b) = (a * 0.5, b * 0.5);
    let sum = a + b;
    let residual = (a.max(b) - sum) + a.min(b);
    let delta = x.mul_add(residual, x.mul_add(sum, -a));
    if delta < 0.0 {
        0.0
    } else if delta > 0.0 {
        1.0
    } else {
        0.5
    }
}

fn tail(a: f64, b: f64, x: f64, upper: bool) -> f64 {
    if !(a + b).is_finite() {
        let lower = concentrated_cdf(a, b, x);
        return if upper { 1.0 - lower } else { lower };
    }
    if upper {
        xsf::betaincc(a, b, x)
    } else {
        xsf::betainc(a, b, x)
    }
}

pub(super) fn evaluate(
    a: f64,
    b: f64,
    v: f64,
    inverse: bool,
    work: &RowWork<'_>,
) -> Result<f64, RowFailure> {
    if a == b && v == 0.5 {
        return Ok(0.5);
    }
    if a == 1.0 && b == 1.0 {
        return Ok(v);
    }
    if b == 1.0 {
        return Ok(if inverse {
            (v.ln() / a).exp()
        } else {
            v.powf(a)
        });
    }
    if a == 1.0 {
        // Subtracting exp(t) from one would erase representable lower tails.
        let t = (-v).ln_1p();
        let exponent = if inverse { t / b } else { t * b };
        return Ok(-exponent.exp_m1());
    }
    if !inverse {
        return probability(work.opaque(|| tail(a, b, v, false))?);
    }

    // Bisect in ordered nonnegative binary64 space. This reaches adjacent
    // representable values in at most 62 steps even for subnormal quantiles.
    // Compare the smaller tail directly to avoid subtraction near p = 1.
    let upper = v > 0.5;
    let target = if upper { 1.0 - v } else { v };
    let (mut lo, mut hi) = (0_u64, 1.0_f64.to_bits());
    while hi - lo > 1 {
        work.charge(1)?;
        let mid = lo.midpoint(hi);
        let x = f64::from_bits(mid);
        let observed = probability(work.opaque(|| tail(a, b, x, upper))?)?;
        if observed == target {
            return Ok(x);
        }
        if (observed < target) ^ upper {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    if lo == 0 {
        // At half the least subnormal, b*x <= 2^-51. The leading
        // x^a/(a B(a,b)) term decides whether the quantile rounds to zero.
        let log_mass = -1075.0 * std::f64::consts::LN_2 * a - (a.ln() + xsf::betaln(a, b));
        if log_mass >= v.ln() {
            return Ok(0.0);
        }
    }
    Ok(f64::from_bits(hi))
}
