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

//! Frame offsets are checked before either distance conversion or RANGE
//! arithmetic. Typed NULLs reach the same selected-row check as negative values.

use arrow_array::ArrowNativeTypeOp;
use arrow_array::types::{
    Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type,
};
use arrow_schema::DataType;
use novarocks_failure_types::kernel_reason::INVALID_WINDOW_FRAME;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingError, FunctionBindingRequest,
    FunctionCatalogError, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionValueType,
    FunctionVisibility, FunctionVolatility, KernelFailure, PureImplementationId, RowDataError,
    ScalarCallContract,
    authoring::{
        ArgumentControl, CompileCheckpoints, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionNullBehavior, IntervalPattern, ObservableEffects, PureCompileControl,
        ResultTypeHook, ScalarFunctionFacts, ScalarImplementation, ScalarOverload,
        ScalarPartialDefinition, ScalarResultType, Signature, TypeSpec,
        row::{
            Primitive, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork,
            ScalarPrimitive, Temporal,
        },
    },
    invalid,
};
use novarocks_scalar_types::TemporalValue;

#[cfg(test)]
mod tests;

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::*;

    let mut distance = definition("window_frame_distance");
    let mut count = |ty, kernel| {
        overload(
            &mut distance,
            Signature::new(vec![ty], Int64),
            distance_result,
            kernel,
        )
    };
    count(Int8, numeric::<Int8Type, Int64Type>(|v, _| v.into()))?;
    count(Int16, numeric::<Int16Type, Int64Type>(|v, _| v.into()))?;
    count(Int32, numeric::<Int32Type, Int64Type>(|v, _| v.into()))?;
    count(Int64, numeric::<Int64Type, Int64Type>(|v, _| v))?;
    count(
        Decimal128Of("D"),
        numeric::<Decimal128Type, Int64Type>(decimal_distance),
    )?;
    count(
        Decimal256Of("D"),
        numeric::<Decimal256Type, Int64Type>(|v, wide| {
            v.to_i128().map_or(i64::MAX, |n| decimal_distance(n, wide))
        }),
    )?;
    builder.register_partial_scalar("window", distance)?;

    let mut offset = definition("window_frame_offset");
    let mut range = |ty: TypeSpec, kernel| {
        overload(
            &mut offset,
            Signature::new(vec![ty.clone()], ty),
            |_, _, _| {
                Ok(ScalarResultType::Argument {
                    index: 0,
                    nullable: false,
                })
            },
            kernel,
        )
    };
    range(Int8, identity::<Int8Type>())?;
    range(Int16, identity::<Int16Type>())?;
    range(Int32, identity::<Int32Type>())?;
    range(Int64, identity::<Int64Type>())?;
    range(Float32, identity::<Float32Type>())?;
    range(Float64, identity::<Float64Type>())?;
    range(Decimal128Of("D"), identity::<Decimal128Type>())?;
    range(Decimal256Of("D"), identity::<Decimal256Type>())?;
    for family in [IntervalPattern::YearMonth, IntervalPattern::DayTime] {
        range(Interval(family, "i"), RowKernelFactory::new(IntervalOffset))?;
    }
    builder.register_partial_scalar("window", offset)
}

// Trino 484 saturates the entire p >= 20 domain, even for zero.
fn decimal_distance(value: i128, wide: bool) -> i64 {
    if wide {
        i64::MAX
    } else {
        i64::try_from(value).unwrap_or(i64::MAX)
    }
}

fn distance_result(
    args: &[FunctionValueType],
    _: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError> {
    work.step()?;
    match args[0].data_type() {
        DataType::Decimal128(_, s) | DataType::Decimal256(_, s) if *s != 0 => {
            Err(FunctionBindingError::NoMatchingOverload)
        }
        _ => Ok(ScalarResultType::Declared { nullable: false }),
    }
}

fn definition(name: &'static str) -> ScalarPartialDefinition {
    ScalarPartialDefinition {
        facts: ScalarFunctionFacts {
            name,
            visibility: FunctionVisibility::Hidden,
            description: "",
        },
        overloads: Vec::new(),
    }
}

fn overload(
    definition: &mut ScalarPartialDefinition,
    signature: Signature,
    result: ResultTypeHook,
    kernel: RowKernelFactory,
) -> Result<(), FunctionCatalogError> {
    let name = definition.facts.name;
    definition.overloads.push(ScalarOverload {
        result_type: Some(result),
        signature,
        effects: FunctionEffectDeclaration {
            value_stability: FunctionVolatility::Immutable,
            own_row_error: FunctionIntrinsicRowError::MayRaise,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control: ArgumentControl::OrderedNull,
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment_dependencies: Box::new([]),
        },
        implementation_id: PureImplementationId::try_new(format!(
            "builtin.scalar/{name}/selected-v1"
        ))?,
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        static_row_error: None,
        preimage: None,
        refine_effects: None,
        implementation: ScalarImplementation::Row(kernel),
    });
    Ok(())
}

fn invalid_offset() -> RowFailure {
    RowFailure::Data(RowDataError::with_static_reason(
        0,
        DataFailureReason::Domain(INVALID_WINDOW_FRAME),
        "Window frame offset value must not be negative or null",
    ))
}

struct Numeric<T: ScalarPrimitive, U: ScalarPrimitive>(fn(T::Native, bool) -> U::Native);

fn numeric<T: ScalarPrimitive, U: ScalarPrimitive>(
    convert: fn(T::Native, bool) -> U::Native,
) -> RowKernelFactory {
    RowKernelFactory::new(Numeric::<T, U>(convert))
}

fn identity<T: ScalarPrimitive>() -> RowKernelFactory {
    numeric::<T, T>(|v, _| v)
}

impl<T: ScalarPrimitive, U: ScalarPrimitive> RowFunction for Numeric<T, U> {
    type Inputs = Primitive<T>;
    type Output = Primitive<U>;
    type State = bool;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<bool, KernelFailure> {
        Ok(matches!(
            contract
                .value_argument_types()
                .next()
                .map(|ty| ty.data_type()),
            Some(DataType::Decimal128(20.., _) | DataType::Decimal256(20.., _))
        ))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        wide: &bool,
        value: Option<T::Native>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<U::Native>, RowFailure> {
        let value = value
            .filter(|v| *v >= T::Native::ZERO)
            .ok_or_else(invalid_offset)?;
        Ok(RowResult::Value((self.0)(value, *wide)))
    }
}

struct IntervalOffset;

impl RowFunction for IntervalOffset {
    type Inputs = Temporal;
    type Output = Temporal;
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
        value: Option<TemporalValue>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<TemporalValue>, RowFailure> {
        let value = value.ok_or_else(invalid_offset)?;
        let valid = match value {
            TemporalValue::IntervalDayTime(v) => v.as_picos() >= 0,
            TemporalValue::IntervalYearMonth(months) => months >= 0,
            _ => return Err(invalid("window frame offset requires an interval").into()),
        };
        if valid {
            Ok(RowResult::Value(value))
        } else {
            Err(invalid_offset())
        }
    }
}
