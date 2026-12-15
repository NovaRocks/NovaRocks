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
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionArgumentType, FunctionBindingError,
    FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionValueType,
    FunctionVisibility::Public,
    KernelDiagnostic, KernelFailure, RowDataError, ScalarCallContract,
    authoring::{
        DecimalResult, PureCompileControl, ScalarResultType, TypeSpec,
        row::{Decimal128, Integer, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork},
    },
};

#[derive(Clone, Copy, PartialEq)]
enum Operation {
    Round,
    Truncate,
}

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Decimal128Of, Float32, Float64, Int8, Int16, Int32, Int64};
    let round = Profile::version("round", "round-profile-v1", 2)?;
    let truncate = Profile::version("truncate", "truncate-profile-v1", 2)?;
    let mut rounded = Vec::new();
    macro_rules! integer {
        ($ty:ident,$arrow:ty,$native:ty) => {
            rounded.push(round.overload(vec![$ty], $ty, MayRaise, unary::<$arrow>(Ok)));
            rounded.push(round.overload(
                vec![$ty, Int32],
                $ty,
                MayRaise,
                binary::<$arrow, Int32Type>(|v, d| {
                    round_integer(i64::from(v), d)
                        .and_then(|x| <$native>::try_from(x).ok())
                        .ok_or_else(overflow)
                }),
            ));
        };
    }
    integer!(Int8, Int8Type, i8);
    integer!(Int16, Int16Type, i16);
    integer!(Int32, Int32Type, i32);
    integer!(Int64, Int64Type, i64);
    let mut truncated = Vec::new();
    macro_rules! floating {
        ($ty:ident,$arrow:ty,$round:ident) => {
            rounded.push(round.overload(
                vec![$ty],
                $ty,
                MayRaise,
                unary::<$arrow>(|v| Ok($round(v, 0))),
            ));
            rounded.push(round.overload(
                vec![$ty, Int32],
                $ty,
                MayRaise,
                binary::<$arrow, Int32Type>(|v, d| Ok($round(v, d))),
            ));
            truncated.push(truncate.overload(
                vec![$ty],
                $ty,
                NoRowError,
                unary::<$arrow>(|v| Ok(v.trunc())),
            ));
        };
    }
    floating!(Float32, Float32Type, round_real);
    floating!(Float64, Float64Type, round_float);
    for (profile, operation, errors, overloads) in [
        (&round, Operation::Round, MayRaise, &mut rounded),
        (&truncate, Operation::Truncate, NoRowError, &mut truncated),
    ] {
        let mut integral = profile.overload(
            vec![Decimal128Of("D")],
            TypeSpec::DecimalResult(DecimalResult::Integral),
            errors,
            RowKernelFactory::new(Integral(operation)),
        );
        integral.result_type = Some(match operation {
            Operation::Round => |args, _, _| decimal_result(Operation::Round, args),
            Operation::Truncate => |args, _, _| decimal_result(Operation::Truncate, args),
        });
        overloads.push(integral);
        let result = match operation {
            Operation::Round => TypeSpec::DecimalResult(DecimalResult::Rescaled),
            Operation::Truncate => Decimal128Of("D"),
        };
        let mut rescaled = profile.overload(
            vec![Decimal128Of("D"), Int32],
            result,
            errors,
            RowKernelFactory::new(Rescale(operation)),
        );
        if operation == Operation::Round {
            rescaled.result_type = Some(|args, _, _| decimal_result(Operation::Round, args));
        }
        overloads.push(rescaled);
    }
    // Keep the declaration conservative for static queries. Only an actual
    // two-argument call can need a checked integer or long-decimal rescale.
    for overload in &mut rounded {
        overload.refine_effects = Some(|input, mut effects, _| {
            if !matches!(input.selected.argument_types.as_ref(),
                [FunctionArgumentType::Value(value),_] if matches!(value.data_type(),
                    DataType::Int8|DataType::Int16|DataType::Int32|DataType::Int64|DataType::Decimal128(18..=38,_)))
            {
                effects.own_row_error = NoRowError;
            }
            Ok(effects)
        });
    }
    round.register(builder, Public, rounded)?;
    truncate.register(builder, Public, truncated)
}

fn decimal_result(
    operation: Operation,
    args: &[FunctionValueType],
) -> Result<ScalarResultType, FunctionBindingError> {
    let DataType::Decimal128(p, s) = *args[0].data_type() else {
        return Err(FunctionBindingError::InvalidBinding(
            "Expected a decimal rounding input".into(),
        ));
    };
    let (precision, scale) = match operation {
        Operation::Round if args.len() == 2 => ((p + 1).min(38), s),
        Operation::Round => (p - s as u8 + u8::from(s > 0), 0),
        Operation::Truncate => ((p - s as u8).max(1), 0),
    };
    Ok(ScalarResultType::Decimal128 {
        precision,
        scale,
        nullable: args.iter().any(FunctionValueType::nullable),
    })
}

fn overflow() -> RowFailure {
    RowFailure::Data(RowDataError::with_reason(
        0,
        DataFailureReason::NumericOutOfRange,
        "numeric overflow in rounding",
    ))
}

struct DecimalRounding {
    source_scale: i8,
    precision: u8,
    limit: u128,
    operation: Operation,
}
impl DecimalRounding {
    fn prepare(contract: &ScalarCallContract, operation: Operation) -> Result<Self, KernelFailure> {
        let (Some(DataType::Decimal128(_, source_scale)), DataType::Decimal128(precision, _)) = (
            contract
                .value_argument_types()
                .next()
                .map(FunctionValueType::data_type),
            contract.result_type().data_type(),
        ) else {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "Expected decimal rounding types",
            )));
        };
        Ok(Self {
            source_scale: *source_scale,
            precision: *precision,
            limit: 10_u128.pow(u32::from(*precision)),
            operation,
        })
    }
    fn apply(&self, value: i128, digits: Option<i32>) -> Result<RowResult<i128>, RowFailure> {
        decimal_at_digits(
            value,
            self.source_scale,
            self.precision,
            digits,
            self.operation == Operation::Round,
        )
        .filter(|v| v.unsigned_abs() < self.limit)
        .map(RowResult::Value)
        .ok_or_else(overflow)
    }
}

struct Integral(Operation);
impl RowFunction for Integral {
    type Inputs = Decimal128;
    type Output = Decimal128;
    type State = DecimalRounding;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        DecimalRounding::prepare(contract, self.0)
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        recipe: &Self::State,
        value: Option<i128>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i128>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        recipe.apply(value, None)
    }
}

struct Rescale(Operation);
impl RowFunction for Rescale {
    type Inputs = (Decimal128, Integer);
    type Output = Decimal128;
    type State = DecimalRounding;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        DecimalRounding::prepare(contract, self.0)
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        recipe: &Self::State,
        (value, digits): (Option<i128>, Option<i32>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i128>, RowFailure> {
        let Some((value, digits)) = value.zip(digits) else {
            return Ok(RowResult::Null);
        };
        recipe.apply(value, Some(digits))
    }
}

fn round_real(value: f32, digits: i32) -> f32 {
    if value.is_finite() {
        round_float(f64::from(value), digits) as f32
    } else {
        value
    }
}
fn round_float(value: f64, digits: i32) -> f64 {
    if !value.is_finite() {
        return value;
    }
    let factor = 10_f64.powf(f64::from(digits));
    let sign = if value < 0.0 { -1.0 } else { 1.0 };
    if value == 0.0 || factor == 0.0 {
        return sign * 0.0;
    }
    let rescaled = sign * value * factor;
    if rescaled.is_infinite() {
        return value;
    }
    sign * (rescaled.round() / factor)
}

fn round_integer(value: i64, digits: i32) -> Option<i64> {
    if digits >= 0 {
        return Some(value);
    }
    let factor = 10_i64.checked_pow(digits.unsigned_abs())?;
    let quotient = value / factor;
    let remainder = value % factor;
    let adjust = if remainder.unsigned_abs() >= factor as u64 / 2 {
        value.signum()
    } else {
        0
    };
    (quotient + adjust).checked_mul(factor)
}

fn decimal_at_digits(
    value: i128,
    source_scale: i8,
    output_precision: u8,
    digits: Option<i32>,
    round: bool,
) -> Option<i128> {
    let removed = i64::from(source_scale) - i64::from(digits.unwrap_or(0));
    if removed <= 0 {
        return Some(value);
    }
    if removed > 38 {
        // The long decimal ROUND path rescales the rounded coefficient back
        // with an Int128 power of ten. Its largest representable power is 38.
        return if round && output_precision > 18 {
            None
        } else {
            Some(0)
        };
    }
    let factor = 10_i128.pow(removed as u32);
    let quotient = value / factor;
    let remainder = value % factor;
    let adjusted = if round && remainder.unsigned_abs() >= factor as u128 / 2 {
        quotient + value.signum()
    } else {
        quotient
    };
    if digits.is_some() {
        adjusted.checked_mul(factor)
    } else {
        Some(adjusted)
    }
}
