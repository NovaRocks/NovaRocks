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

use crate::{
    Profile,
    primitive::{binary, unary},
};
use arrow_array::types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::Public,
    KernelDiagnostic, KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        PureCompileControl, TypeSpec,
        row::{Decimal128, Double, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
    },
};

#[derive(Clone, Copy, PartialEq)]
enum Math {
    Abs,
    Ceiling,
    Floor,
    Sign,
}

impl Math {
    fn float(self, x: f64) -> f64 {
        match self {
            Self::Abs => x.abs(),
            Self::Ceiling => x.ceil(),
            Self::Floor => x.floor(),
            Self::Sign if x == 0.0 || x.is_nan() => x,
            Self::Sign => x.signum(),
        }
    }
}

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::*;
    for (name, op) in [
        ("abs", Math::Abs),
        ("ceil", Math::Ceiling),
        ("ceiling", Math::Ceiling),
        ("floor", Math::Floor),
        ("sign", Math::Sign),
    ] {
        let profile = Profile::new(
            name,
            if op == Math::Abs {
                "abs-profile-v1"
            } else {
                "numeric-unary-profile-v1"
            },
        )?;
        macro_rules! integer {
            ($ty:ident,$arrow:ty) => {
                profile.overload(
                    vec![$ty],
                    $ty,
                    if op == Math::Abs {
                        MayRaise
                    } else {
                        NoRowError
                    },
                    unary::<$arrow>(move |v| match op {
                        Math::Abs => v.checked_abs().ok_or_else(|| {
                            RowFailure::Data(RowDataError::with_reason(
                                0,
                                DataFailureReason::NumericOutOfRange,
                                "Absolute value exceeds the signed result width",
                            ))
                        }),
                        Math::Sign => Ok(v.signum()),
                        Math::Ceiling | Math::Floor => Ok(v),
                    }),
                )
            };
        }
        let decimal = match op {
            Math::Abs => Decimal128Of("D"),
            Math::Ceiling | Math::Floor => DecimalIntegralOf("D"),
            Math::Sign => TypeSpec::Decimal128(1, 0),
        };
        profile.register(
            builder,
            Public,
            vec![
                integer!(Int8, Int8Type),
                integer!(Int16, Int16Type),
                integer!(Int32, Int32Type),
                integer!(Int64, Int64Type),
                profile.overload(
                    vec![Float32],
                    Float32,
                    NoRowError,
                    unary::<Float32Type>(move |v| {
                        Ok(if op == Math::Abs {
                            v.abs()
                        } else {
                            op.float(f64::from(v)) as f32
                        })
                    }),
                ),
                profile.overload(
                    vec![Float64],
                    Float64,
                    NoRowError,
                    unary::<Float64Type>(move |v| Ok(op.float(v))),
                ),
                profile.overload(
                    vec![Decimal128Of("D")],
                    decimal,
                    NoRowError,
                    RowKernelFactory::new(op),
                ),
            ],
        )?;
    }
    macro_rules! double {
        ($name:literal,$method:ident) => {{
            let profile = Profile::new($name, "numeric-unary-profile-v1")?;
            profile.register(
                builder,
                Public,
                vec![profile.overload(
                    vec![Float64],
                    Float64,
                    NoRowError,
                    unary::<Float64Type>(|value| Ok(value.$method())),
                )],
            )?;
        }};
    }
    double!("sqrt", sqrt);
    double!("cbrt", cbrt);
    double!("exp", exp);
    double!("ln", ln);
    double!("log2", log2);
    double!("log10", log10);
    double!("sin", sin);
    double!("cos", cos);
    double!("tan", tan);
    double!("asin", asin);
    double!("acos", acos);
    double!("atan", atan);
    double!("radians", to_radians);
    double!("degrees", to_degrees);
    let log = Profile::new("log", "numeric-elementary-profile-v1")?;
    log.register(
        builder,
        Public,
        vec![log.overload(
            vec![Float64; 2],
            Float64,
            NoRowError,
            binary::<Float64Type, Float64Type>(|base, value| Ok(value.ln() / base.ln())),
        )],
    )?;
    for (name, constant) in [("e", std::f64::consts::E), ("pi", std::f64::consts::PI)] {
        let profile = Profile::new(name, "numeric-elementary-profile-v1")?;
        profile.register(
            builder,
            Public,
            vec![profile.overload(
                vec![],
                Float64,
                NoRowError,
                RowKernelFactory::new(Constant(constant)),
            )],
        )?;
    }
    Ok(())
}

impl RowFunction for Math {
    type Inputs = Decimal128;
    type Output = Decimal128;
    type State = i128;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<i128, KernelFailure> {
        let Some(DataType::Decimal128(_, scale)) = contract
            .value_argument_types()
            .next()
            .map(|v| v.data_type())
        else {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "Expected a decimal math input",
            )));
        };
        // ABS and SIGN read the coefficient directly, even for a negative scale.
        if matches!(self, Self::Abs | Self::Sign) {
            return Ok(1);
        }
        let scale = u32::try_from(*scale).map_err(|_| {
            KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "Cannot take the integral part at a negative scale",
            ))
        })?;
        Ok(10_i128.pow(scale))
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        &factor: &i128,
        value: Option<i128>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i128>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(match self {
            Self::Abs => value.abs(),
            Self::Ceiling => value / factor + i128::from(value % factor > 0),
            Self::Floor => value / factor - i128::from(value % factor < 0),
            Self::Sign => value.signum(),
        }))
    }
}

struct Constant(f64);
impl RowFunction for Constant {
    type Inputs = ();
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
        _: (),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<f64>, RowFailure> {
        Ok(RowResult::Value(self.0))
    }
}
