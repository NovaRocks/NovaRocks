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

//! Numeric arithmetic for the shared hidden operator identities and public MOD.

use crate::{
    Profile,
    primitive::{binary, unary},
};
use arrow_array::types::{
    Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type,
};
use novarocks_functions::{
    ArithmeticOperator, DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingError,
    FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionValueType,
    FunctionVisibility::{Hidden, Public},
    KernelDiagnostic, KernelFailure, NegationOverflow, RowDataError, ScalarCallContract,
    SignedWidth,
    authoring::{
        DecimalResult, PureCompileControl, ResultTypeHook, ScalarResultType, TypeSpec,
        row::{
            Decimal128, LargeInt, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork,
        },
    },
    trino_decimal::{self, DecimalArithmetic},
};
use novarocks_scalar_types::OperatorFunction;

pub fn contribute_arithmetic(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for operator in [
        OperatorFunction::Add,
        OperatorFunction::Subtract,
        OperatorFunction::Multiply,
        OperatorFunction::Divide,
        OperatorFunction::Modulo,
    ] {
        let operation = operator.arithmetic().expect("numeric binary operator");
        let profile = Profile::new(operator.catalog_name(), "binary-operator-profile-v1")?;
        register_binary(builder, &profile, Hidden, operation)?;
    }
    let modulus = Profile::new("mod", "binary-operator-profile-v1")?;
    register_binary(builder, &modulus, Public, ArithmeticOperator::Modulo)?;
    register_negation(builder)
}

fn register_binary(
    builder: &mut EngineFunctionCatalogBuilder,
    profile: &Profile,
    visibility: novarocks_functions::FunctionVisibility,
    operation: ArithmeticOperator,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Decimal128Of, Float32, Float64, Int8, Int16, Int32, Int64};
    macro_rules! signed {
        ($ty:ident,$arrow:ty,$width:ident) => {
            profile.overload(
                vec![$ty; 2],
                $ty,
                MayRaise,
                binary::<$arrow, $arrow>(move |l, r| {
                    SignedWidth::$width
                        .evaluate(operation, i64::from(l), i64::from(r))
                        .map(|v| v as _)
                        .map_err(RowFailure::Data)
                }),
            )
        };
    }
    let mut decimal = profile.overload(
        vec![Decimal128Of("p1"), Decimal128Of("p2")],
        TypeSpec::DecimalResult(DecimalResult::Arithmetic),
        MayRaise,
        RowKernelFactory::new(Decimal(operation)),
    );
    decimal.result_type = Some(decimal_result(operation));
    let mut overloads = vec![
        signed!(Int8, Int8Type, I8),
        signed!(Int16, Int16Type, I16),
        signed!(Int32, Int32Type, I32),
        signed!(Int64, Int64Type, I64),
        profile.overload(
            vec![Float32; 2],
            Float32,
            NoRowError,
            binary::<Float32Type, Float32Type>(move |l, r| Ok(float(operation, l, r))),
        ),
        profile.overload(
            vec![Float64; 2],
            Float64,
            NoRowError,
            binary::<Float64Type, Float64Type>(move |l, r| Ok(float(operation, l, r))),
        ),
        decimal,
    ];
    if visibility == novarocks_functions::FunctionVisibility::Public {
        for overload in &mut overloads {
            overload.signature.compact_public_arguments();
        }
    }
    profile.register(builder, visibility, overloads)
}

fn decimal_result(operation: ArithmeticOperator) -> ResultTypeHook {
    use ArithmeticOperator::*;
    match operation {
        Add => |args, _, _| shape(Add, args),
        Subtract => |args, _, _| shape(Subtract, args),
        Multiply => |args, _, _| shape(Multiply, args),
        Divide => |args, _, _| shape(Divide, args),
        Modulo => |args, _, _| shape(Modulo, args),
    }
}

fn shape(
    operation: ArithmeticOperator,
    args: &[FunctionValueType],
) -> Result<ScalarResultType, FunctionBindingError> {
    let (precision, scale) = trino_decimal::result_shape(operation, &args[0], &args[1])?;
    Ok(ScalarResultType::Decimal128 {
        precision,
        scale,
        nullable: args.iter().any(FunctionValueType::nullable),
    })
}

struct Decimal(ArithmeticOperator);
impl RowFunction for Decimal {
    type Inputs = (Decimal128, Decimal128);
    type Output = Decimal128;
    type State = DecimalArithmetic;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let mut args = contract.value_argument_types();
        let (Some(left), Some(right)) = (args.next(), args.next()) else {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "Decimal arithmetic requires two operands",
            )));
        };
        DecimalArithmetic::try_new(self.0, left, right).map_err(|_| {
            KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "Invalid decimal arithmetic operands",
            ))
        })
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        recipe: &Self::State,
        (l, r): (Option<i128>, Option<i128>),
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i128>, RowFailure> {
        let Some((l, r)) = l.zip(r) else {
            return Ok(RowResult::Null);
        };
        recipe
            .evaluate(l, r)
            .map(RowResult::Value)
            .map_err(|reason| {
                RowFailure::Data(RowDataError::with_reason(
                    0,
                    reason,
                    if reason == DataFailureReason::DivisionByZero {
                        "Division by zero"
                    } else {
                        "Decimal overflow"
                    },
                ))
            })
    }
}

fn register_negation(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let profile = Profile::new(
        OperatorFunction::Negation.catalog_name(),
        "negation-profile-v1",
    )?;
    macro_rules! signed {
        ($ty:ident,$arrow:ty,$error:ident) => {
            profile.overload(
                vec![TypeSpec::$ty],
                TypeSpec::$ty,
                MayRaise,
                unary::<$arrow>(|value| {
                    value
                        .checked_neg()
                        .ok_or_else(|| overflow(NegationOverflow::$error))
                }),
            )
        };
    }
    // The primitive readers validate precision, so signed minima cannot be decimal values.
    profile.register(
        builder,
        Hidden,
        vec![
            signed!(Int8, Int8Type, TinyInt),
            signed!(Int16, Int16Type, SmallInt),
            signed!(Int32, Int32Type, Integer),
            signed!(Int64, Int64Type, BigInt),
            profile.overload(
                vec![TypeSpec::LargeInt],
                TypeSpec::LargeInt,
                MayRaise,
                RowKernelFactory::new(NegateLargeInt),
            ),
            profile.overload(
                vec![TypeSpec::Float32],
                TypeSpec::Float32,
                NoRowError,
                unary::<Float32Type>(|v| Ok(-v)),
            ),
            profile.overload(
                vec![TypeSpec::Float64],
                TypeSpec::Float64,
                NoRowError,
                unary::<Float64Type>(|v| Ok(-v)),
            ),
            profile.overload(
                vec![TypeSpec::Decimal128Of("D")],
                TypeSpec::Decimal128Of("D"),
                NoRowError,
                unary::<Decimal128Type>(|v| Ok(-v)),
            ),
            profile.overload(
                vec![TypeSpec::Decimal256Of("D")],
                TypeSpec::Decimal256Of("D"),
                NoRowError,
                unary::<Decimal256Type>(|v| Ok(-v)),
            ),
        ],
    )
}

fn overflow(cause: NegationOverflow) -> RowFailure {
    RowFailure::Data(RowDataError::negation_overflow(0, cause))
}

struct NegateLargeInt;
impl RowFunction for NegateLargeInt {
    type Inputs = LargeInt;
    type Output = LargeInt;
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
        input: Option<i128>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i128>, RowFailure> {
        let Some(value) = input else {
            return Ok(RowResult::Null);
        };
        value
            .checked_neg()
            .map(RowResult::Value)
            .ok_or_else(|| overflow(NegationOverflow::LargeInt))
    }
}

fn float<T>(operator: ArithmeticOperator, left: T, right: T) -> T
where
    T: std::ops::Add<Output = T>
        + std::ops::Sub<Output = T>
        + std::ops::Mul<Output = T>
        + std::ops::Div<Output = T>
        + std::ops::Rem<Output = T>,
{
    match operator {
        ArithmeticOperator::Add => left + right,
        ArithmeticOperator::Subtract => left - right,
        ArithmeticOperator::Multiply => left * right,
        ArithmeticOperator::Divide => left / right,
        ArithmeticOperator::Modulo => left % right,
    }
}
