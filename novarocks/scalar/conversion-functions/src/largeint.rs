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

//! Strict conversions to and from nominal signed 128-bit values.

use super::*;
use novarocks_functions::{
    CallEffectInput, DataFailureReason, FunctionBindingError, FunctionBindingSelection,
    FunctionResultType,
    authoring::{
        CallEffects, CompileCheckpoints, DecimalOverflowPolicy, i256,
        row::{
            BigInt, Boolean, BorrowedText, Decimal128, Decimal256, Double, Integer, LargeInt, Real,
            SmallInt, Text, TinyInt,
        },
    },
    largeint_text,
    value_conversion::{DecimalRecipe, decimal_to_largeint, decimal_to_largeint_can_overflow},
};

pub(super) fn decimal_error(
    selected: &FunctionBindingSelection,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionIntrinsicRowError, FunctionBindingError> {
    work.step()?;
    let ([FunctionArgumentType::Value(source)], FunctionResultType::Scalar(target)) =
        (selected.argument_types.as_ref(), &selected.result_type)
    else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    let overflow = match source.data_type() {
        DataType::Decimal128(..) | DataType::Decimal256(..) => {
            decimal_to_largeint_can_overflow(source.data_type())
        }
        _ => DecimalRecipe::try_new(target.data_type())
            .ok_or(FunctionBindingError::NoMatchingOverload)?
            .can_overflow(),
    };
    Ok(if overflow {
        FunctionIntrinsicRowError::MayRaise
    } else {
        FunctionIntrinsicRowError::NoRowError
    })
}

pub(super) fn refine_decimal(
    input: CallEffectInput<'_>,
    mut effects: CallEffects,
    work: &mut CompileCheckpoints<'_>,
) -> Result<CallEffects, FunctionBindingError> {
    work.step()?;
    if input.decimal_overflow_policy == DecimalOverflowPolicy::OutputNull {
        effects.own_row_error = FunctionIntrinsicRowError::NoRowError;
    }
    Ok(effects)
}

macro_rules! integer {
    ($from:ident, $to:ident, $ty:ty, $native:ty) => {
        unary!($from, $ty => LargeInt, (), |_contract| Ok(()),
            |value, _state, _writer, _work| Ok(RowResult::Value(i128::from(value))));
        unary!($to, LargeInt => $ty, (), |_contract| Ok(()),
            |value, _state, _writer, _work| Ok(<$native>::try_from(value).map_or(RowResult::Null, RowResult::Value)));
    };
}

integer!(FromTiny, ToTiny, TinyInt, i8);
integer!(FromSmall, ToSmall, SmallInt, i16);
integer!(FromInteger, ToInteger, Integer, i32);
integer!(FromBig, ToBig, BigInt, i64);

pub(super) fn signed() -> RowKernelFactory {
    RowKernelFactory::by_type(|args, _| {
        let [FunctionArgumentType::Value(source)] = args else {
            return Err(invalid());
        };
        Ok(match source.data_type() {
            DataType::Int8 => RowKernelFactory::new(FromTiny),
            DataType::Int16 => RowKernelFactory::new(FromSmall),
            DataType::Int32 => RowKernelFactory::new(FromInteger),
            DataType::Int64 => RowKernelFactory::new(FromBig),
            _ => return Err(invalid()),
        })
    })
}

pub(super) fn narrow() -> RowKernelFactory {
    RowKernelFactory::by_type(|_, target| {
        Ok(match target.data_type() {
            DataType::Int8 => RowKernelFactory::new(ToTiny),
            DataType::Int16 => RowKernelFactory::new(ToSmall),
            DataType::Int32 => RowKernelFactory::new(ToInteger),
            DataType::Int64 => RowKernelFactory::new(ToBig),
            _ => return Err(invalid()),
        })
    })
}

unary!(FromBoolean, Boolean => LargeInt, (), |_contract| Ok(()),
    |value, _state, _writer, _work| Ok(RowResult::Value(i128::from(value))));

fn checked_float(value: f64) -> RowResult<i128> {
    // Both powers of two are exact. i128::MAX rounds up to the excluded endpoint.
    let min = i128::MIN as f64;
    if (min..-min).contains(&value) {
        RowResult::Value(value as i128)
    } else {
        RowResult::Null
    }
}

unary!(FromReal, Real => LargeInt, (), |_contract| Ok(()),
    |value, _state, _writer, _work| Ok(checked_float(f64::from(value))));
unary!(FromDouble, Double => LargeInt, (), |_contract| Ok(()),
    |value, _state, _writer, _work| Ok(checked_float(value)));
unary!(ToReal, LargeInt => Real, (), |_contract| Ok(()),
    |value, _state, _writer, _work| Ok(RowResult::Value(value as f32)));
unary!(ToDouble, LargeInt => Double, (), |_contract| Ok(()),
    |value, _state, _writer, _work| Ok(RowResult::Value(value as f64)));

pub(super) fn float() -> RowKernelFactory {
    RowKernelFactory::by_type(|_, target| match target.data_type() {
        DataType::Float32 => Ok(RowKernelFactory::new(ToReal)),
        DataType::Float64 => Ok(RowKernelFactory::new(ToDouble)),
        _ => Err(invalid()),
    })
}

unary!(Parse, BorrowedText => LargeInt, (), |_contract| Ok(()),
|value, _state, _writer, work| {
    let parsed = work.opaque(|| largeint_text::parse_utf8(value))?;
    Ok(parsed.map_or(RowResult::Null, RowResult::Value))
});

unary!(Render, LargeInt => Text, (), |_contract| Ok(()),
|value, _state, writer, work| {
    let text = work.opaque(|| value.to_string())?;
    writer.append(&text)?;
    Ok(RowResult::Value(()))
});

fn overflow<T>(
    policy: DecimalOverflowPolicy,
    reason: DataFailureReason,
    work: &RowWork<'_>,
) -> Result<RowResult<T>, RowFailure> {
    if policy == DecimalOverflowPolicy::OutputNull {
        return Ok(RowResult::Null);
    }
    Err(work.diagnostic(
        reason,
        format_args!("Expr evaluate meet error: The numeric type cast involving decimal overflows"),
    ))
}

type SourceDecimal = (i8, DecimalOverflowPolicy);

fn source_decimal(contract: &ScalarCallContract) -> Result<SourceDecimal, KernelFailure> {
    let source = contract.value_argument_types().next().ok_or_else(invalid)?;
    let (DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale)) = source.data_type()
    else {
        return Err(invalid());
    };
    Ok((*scale, contract.decimal_overflow_policy()))
}

fn truncate(
    value: i256,
    (scale, policy): SourceDecimal,
    work: &RowWork<'_>,
) -> Result<RowResult<i128>, RowFailure> {
    match decimal_to_largeint(value, scale, || work.charge(1))? {
        Some(value) => Ok(RowResult::Value(value)),
        None => overflow(policy, DataFailureReason::NumericOutOfRange, work),
    }
}

unary!(FromDecimal128, Decimal128 => LargeInt, SourceDecimal, |contract| source_decimal(contract),
    |value, state, _writer, work| truncate(i256::from_i128(value), *state, work));
unary!(FromDecimal256, Decimal256 => LargeInt, SourceDecimal, |contract| source_decimal(contract),
    |value, state, _writer, work| truncate(value, *state, work));

type TargetDecimal = (DecimalRecipe, DecimalOverflowPolicy);
fn target_decimal(contract: &ScalarCallContract) -> Result<TargetDecimal, KernelFailure> {
    let recipe = DecimalRecipe::try_new(contract.result_type().data_type()).ok_or_else(invalid)?;
    Ok((recipe, contract.decimal_overflow_policy()))
}

unary!(ToDecimal128, LargeInt => Decimal128, TargetDecimal, |contract| target_decimal(contract),
|value, state, _writer, work| {
    match state.0.convert(value) {
        Some(value) => Ok(RowResult::Value(value.to_i128().ok_or_else(invalid)?)),
        None => overflow(state.1, DataFailureReason::InvalidValue, work),
    }
});
unary!(ToDecimal256, LargeInt => Decimal256, TargetDecimal, |contract| target_decimal(contract),
|value, state, _writer, work| {
    match state.0.convert(value) {
        Some(value) => Ok(RowResult::Value(value)),
        None => overflow(state.1, DataFailureReason::InvalidValue, work),
    }
});

pub(super) fn decimal() -> RowKernelFactory {
    RowKernelFactory::by_type(|_, target| match target.data_type() {
        DataType::Decimal128(..) => Ok(RowKernelFactory::new(ToDecimal128)),
        DataType::Decimal256(..) => Ok(RowKernelFactory::new(ToDecimal256)),
        _ => Err(invalid()),
    })
}

pub(super) fn boolean() -> RowKernelFactory {
    RowKernelFactory::new(FromBoolean)
}
pub(super) fn real() -> RowKernelFactory {
    RowKernelFactory::new(FromReal)
}
pub(super) fn double() -> RowKernelFactory {
    RowKernelFactory::new(FromDouble)
}
pub(super) fn decimal128() -> RowKernelFactory {
    RowKernelFactory::new(FromDecimal128)
}
pub(super) fn decimal256() -> RowKernelFactory {
    RowKernelFactory::new(FromDecimal256)
}
pub(super) fn render() -> RowKernelFactory {
    RowKernelFactory::new(Render)
}
pub(super) fn parse() -> RowKernelFactory {
    RowKernelFactory::new(Parse)
}
