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

//! Trino MathFunctions and WilsonInterval argument order and row errors.

use crate::Profile;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::MayRaise,
    FunctionVisibility::Public,
    KernelDiagnostic, KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        PureCompileControl,
        TypeSpec::{Float64, Int64},
        row::{
            BigInt, Double, RowFailure, RowFunction, RowInputs, RowKernelFactory, RowResult,
            RowWork, kernel_reason::INVALID_FUNCTION_ARGUMENT,
        },
    },
};
use std::f64::consts::SQRT_2;

mod beta;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let mut register = |name, args, kernel| {
        let profile = Profile::new(name)?;
        profile.register(
            builder,
            Public,
            vec![profile.overload(args, Float64, MayRaise, kernel)],
        )
    };
    for (name, function) in [
        ("normal_cdf", Distribution::Normal),
        ("inverse_normal_cdf", Distribution::InverseNormal),
        ("beta_cdf", Distribution::Beta),
        ("inverse_beta_cdf", Distribution::InverseBeta),
    ] {
        register(name, vec![Float64; 3], RowKernelFactory::new(function))?;
    }
    for (name, function) in [("t_cdf", Student::Cdf), ("t_pdf", Student::Pdf)] {
        register(name, vec![Float64; 2], RowKernelFactory::new(function))?;
    }
    for (name, function) in [
        ("wilson_interval_lower", Wilson::Lower),
        ("wilson_interval_upper", Wilson::Upper),
    ] {
        register(
            name,
            vec![Int64, Int64, Float64],
            RowKernelFactory::new(function),
        )?;
    }
    Ok(())
}

fn require(condition: bool, message: &'static str) -> Result<(), RowFailure> {
    if condition {
        Ok(())
    } else {
        Err(RowFailure::Data(RowDataError::with_static_reason(
            0,
            DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
            message,
        )))
    }
}

fn probability(value: f64) -> Result<f64, RowFailure> {
    if (0.0..=1.0).contains(&value) {
        Ok(value)
    } else {
        Err(KernelFailure::Internal(KernelDiagnostic::new(
            "distribution returned an invalid probability",
        ))
        .into())
    }
}

enum Distribution {
    Normal,
    InverseNormal,
    Beta,
    InverseBeta,
}
impl Distribution {
    fn evaluate_value(
        &self,
        a: f64,
        b: f64,
        v: f64,
        work: &RowWork<'_>,
    ) -> Result<f64, RowFailure> {
        match self {
            Self::Normal => {
                require(b > 0.0, "standardDeviation must be > 0")?;
                Ok(work.opaque(|| 0.5 * (1.0 + xsf::erf((v - a) / (b * SQRT_2))))?)
            }
            Self::InverseNormal => {
                require(v > 0.0 && v < 1.0, "p must be strictly between 0 and 1")?;
                require(b > 0.0, "sd must be > 0")?;
                // Trino rounds the erf argument before evaluating the inverse.
                Ok(work.opaque(|| a + b * SQRT_2 * xsf::erfinv(2.0 * v - 1.0))?)
            }
            Self::Beta | Self::InverseBeta => {
                let inverse = matches!(self, Self::InverseBeta);
                require(
                    (0.0..=1.0).contains(&v),
                    if inverse {
                        "p must be between 0 and 1"
                    } else {
                        "value must be between 0 and 1"
                    },
                )?;
                require(a > 0.0 && b > 0.0, "a, b must be > 0")?;
                if v == 0.0 || v == 1.0 {
                    return Ok(v.abs());
                }
                require(
                    a.is_finite() && b.is_finite(),
                    "a, b must be finite for interior values",
                )?;
                beta::evaluate(a, b, v, inverse, work)
            }
        }
    }
}

enum Student {
    Cdf,
    Pdf,
}
impl Student {
    fn evaluate_value(&self, x: f64, degrees: f64, work: &RowWork<'_>) -> Result<f64, RowFailure> {
        // The SQL check is strictly '< 1'. A NaN degree passes it.
        require(
            degrees.is_nan() || degrees >= 1.0,
            "degrees of freedom must be greater than or equal to 1",
        )?;
        if matches!(self, Self::Cdf) && x == 0.0 {
            return Ok(0.5);
        }
        if !degrees.is_finite() || x.is_nan() {
            return Ok(f64::NAN);
        }
        match self {
            Self::Cdf => probability(work.opaque(|| xsf::stdtr(degrees, x))?),
            Self::Pdf => Ok(work.opaque(|| {
                // B(1/2, nu/2) avoids subtracting two large log-gamma values.
                let norm = xsf::betaln(0.5, degrees * 0.5) + 0.5 * degrees.ln();
                let scaled = x / degrees.sqrt();
                let exponent = if scaled.abs() > f64::MAX.sqrt() {
                    2.0 * scaled.abs().ln()
                } else {
                    (scaled * scaled).ln_1p()
                };
                (-norm - (0.5 * degrees + 0.5) * exponent).exp()
            })?),
        }
    }
}

enum Wilson {
    Lower,
    Upper,
}
impl Wilson {
    fn evaluate_value(&self, successes: i64, trials: i64, z: f64) -> Result<f64, RowFailure> {
        require(successes >= 0, "number of successes must not be negative")?;
        require(trials > 0, "number of trials must be positive")?;
        require(
            successes <= trials,
            "number of successes must not be larger than number of trials",
        )?;
        require(z >= 0.0, "z-score must not be negative")?;
        let p = successes as f64 / trials as f64;
        let n = trials as f64;
        let bound = match self {
            Self::Lower => -1.0,
            Self::Upper => 1.0,
        };
        Ok(
            (p + z * z / (2.0 * n)
                + bound * z * (p * (1.0 - p) / n + z * z / (4.0 * n * n)).sqrt())
                / (1.0 + z * z / n),
        )
    }
}

impl RowFunction for Distribution {
    type Inputs = (Double, (Double, Double));
    type Output = Double;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        let (Some(a), (Some(b), Some(v))) = values else {
            return Ok(RowResult::Null);
        };
        self.evaluate_value(a, b, v, work).map(RowResult::Value)
    }
}

impl RowFunction for Student {
    type Inputs = (Double, Double);
    type Output = Double;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        let (Some(x), Some(degrees)) = values else {
            return Ok(RowResult::Null);
        };
        self.evaluate_value(x, degrees, work).map(RowResult::Value)
    }
}

impl RowFunction for Wilson {
    type Inputs = (BigInt, (BigInt, Double));
    type Output = Double;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        values: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        let (Some(successes), (Some(trials), Some(z))) = values else {
            return Ok(RowResult::Null);
        };
        self.evaluate_value(successes, trials, z)
            .map(RowResult::Value)
    }
}
