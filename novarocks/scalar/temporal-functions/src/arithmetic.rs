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

//! Hidden arithmetic overloads for temporal values and intervals.

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingError, FunctionBindingRequest,
    FunctionCatalogError, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionValueType,
    FunctionVisibility, FunctionVolatility, KernelDiagnostic, KernelFailure, PureImplementationId,
    ScalarCallContract,
    authoring::{
        ArgumentControl, CompileCheckpoints, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionNullBehavior, IntervalPattern, ObservableEffects, PureCompileControl,
        ResultTypeHook, ScalarFunctionFacts, ScalarImplementation, ScalarOverload,
        ScalarPartialDefinition, ScalarResultType, Signature, TemporalPrecision, TemporalType,
        TypeSpec,
        row::{
            BigInt as Bigint, Date, Double, RowFailure, RowFunction, RowInputs, RowKernelFactory,
            RowOutput, RowResult, RowWork, Temporal,
        },
    },
    temporal_arithmetic::{ArithmeticError, Operation, Value},
};
use novarocks_scalar_types::{IntervalQualifier, OperatorFunction, TemporalValue};

/// Register the temporal part of the shared arithmetic operators.
pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use FunctionIntrinsicRowError::{MayRaise, NoRowError};
    use IntervalPattern::{DayTime, DayToSecond, YearMonth, YearToMonth};
    use TypeSpec::{Interval, Time, TimeWithTimeZone, Timestamp, TimestampWithTimeZone};

    let mut add = Operator::new(Operation::Add)?;
    let mut subtract = Operator::new(Operation::Subtract)?;
    let mut multiply = Operator::new(Operation::Multiply)?;
    let mut divide = Operator::new(Operation::Divide)?;
    let mut negate = Operator::new(Operation::Negation)?;

    for range in [YearToMonth, DayToSecond] {
        let delta = Interval(range, "i");
        let date = Signature::new(vec![TypeSpec::Date, delta.clone()], TypeSpec::Date);
        add.push(date.clone(), MayRaise, declared, DateShift);
        subtract.push(date, MayRaise, declared, DateShift);
        add.push(
            Signature::new(vec![delta, TypeSpec::Date], TypeSpec::Date),
            MayRaise,
            declared,
            ReverseDateShift,
        );
    }

    for clock in [
        Time("p"),
        TimeWithTimeZone("p"),
        Timestamp("p"),
        TimestampWithTimeZone("p"),
    ] {
        let time_only = matches!(clock, Time(_) | TimeWithTimeZone(_));
        let errors = if time_only { NoRowError } else { MayRaise };
        subtract.push(
            Signature::new(
                vec![clock.clone(), clock.clone()],
                TypeSpec::IntervalDifference("p"),
            ),
            errors,
            declared,
            TemporalPair,
        );
        for range in [YearToMonth, DayToSecond] {
            if time_only && range == YearToMonth {
                continue;
            }
            let delta = Interval(range, "i");
            let shift = Signature::new(vec![clock.clone(), delta.clone()], clock.clone());
            add.push(shift.clone(), errors, shifted, TemporalPair);
            subtract.push(shift, errors, shifted, TemporalPair);
            add.push(
                Signature::new(vec![delta, clock.clone()], clock.clone()),
                errors,
                shifted,
                TemporalPair,
            );
        }
    }

    for family in [YearMonth, DayTime] {
        // Independent operands retain their qualifiers until the result is derived.
        let delta = Interval(family, "i");
        let pair = Signature::new(vec![delta.clone(), Interval(family, "j")], delta.clone());
        add.push(pair.clone(), MayRaise, interval, TemporalPair);
        subtract.push(pair, MayRaise, interval, TemporalPair);

        let scale = |factor| Signature::new(vec![delta.clone(), factor], delta.clone());
        let reverse = |factor| Signature::new(vec![factor, delta.clone()], delta.clone());
        multiply.push(scale(TypeSpec::Int64), MayRaise, interval, IntegralScale);
        multiply.push(
            reverse(TypeSpec::Int64),
            MayRaise,
            interval,
            ReverseIntegralScale,
        );
        multiply.push(scale(TypeSpec::Float64), MayRaise, interval, FloatingScale);
        multiply.push(
            reverse(TypeSpec::Float64),
            MayRaise,
            interval,
            ReverseFloatingScale,
        );
        divide.push(scale(TypeSpec::Float64), MayRaise, interval, FloatingScale);
        negate.push(
            Signature::new(vec![delta.clone()], delta),
            MayRaise,
            interval,
            Negate,
        );
    }

    for operator in [add, subtract, multiply, divide, negate] {
        builder.register_partial_scalar("temporal-functions", operator.part)?;
    }
    Ok(())
}

struct Operator {
    operation: Operation,
    implementation: PureImplementationId,
    part: ScalarPartialDefinition,
}

impl Operator {
    fn new(operation: Operation) -> Result<Self, FunctionCatalogError> {
        let identity = match operation {
            Operation::Add => OperatorFunction::Add,
            Operation::Subtract => OperatorFunction::Subtract,
            Operation::Multiply => OperatorFunction::Multiply,
            Operation::Divide => OperatorFunction::Divide,
            Operation::Negation => OperatorFunction::Negation,
        };
        let name = identity.catalog_name();
        Ok(Self {
            operation,
            implementation: PureImplementationId::try_new(format!(
                "builtin.scalar/{name}/temporal-v1"
            ))?,
            part: ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility: FunctionVisibility::Hidden,
                    description: "",
                },
                overloads: Vec::new(),
            },
        })
    }

    fn push<F: RowFunction>(
        &mut self,
        signature: Signature,
        own_row_error: FunctionIntrinsicRowError,
        result: ResultTypeHook,
        body: fn(Operation) -> F,
    ) {
        self.part.overloads.push(ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature,
            effects: FunctionEffectDeclaration {
                value_stability: FunctionVolatility::Immutable,
                own_row_error,
                failure_behavior: FunctionFailureBehavior::Propagate,
                null_behavior: FunctionNullBehavior::Strict,
                argument_control: ArgumentControl::OrderedNull,
                instance_state: FunctionInstanceState::None,
                observable_effects: ObservableEffects::NONE,
                environment_dependencies: Box::new([]),
            },
            implementation_id: self.implementation.clone(),
            support_version: "temporal-arithmetic-profile-v1",
            result_type: Some(result),
            static_row_error: None,
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::new(body(self.operation))),
        });
    }
}

fn declared(
    args: &[FunctionValueType],
    _: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError> {
    work.step()?;
    Ok(ScalarResultType::Declared {
        nullable: args.iter().any(FunctionValueType::nullable),
    })
}

fn intervals(args: &[FunctionValueType]) -> impl Iterator<Item = IntervalQualifier> + '_ {
    args.iter()
        .filter_map(|arg| match arg.value_type().temporal() {
            Some(TemporalType::Interval(q)) => Some(q),
            _ => None,
        })
}

fn shifted(
    args: &[FunctionValueType],
    clock: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError> {
    work.step()?;
    let invalid = || {
        FunctionBindingError::InvalidBinding(
            "Temporal shift requires a clock and an interval".into(),
        )
    };
    let clock = clock.value_type().temporal().ok_or_else(invalid)?;
    let delta = intervals(args).next().ok_or_else(invalid)?;
    let nullable = args.iter().any(FunctionValueType::nullable);
    if delta.is_year_month() {
        return Ok(ScalarResultType::Declared { nullable });
    }
    let p = clock
        .precision()
        .max(delta.fractional_precision())
        .max(TemporalPrecision::DEFAULT);
    let ty = match clock {
        TemporalType::Time(_) => TemporalType::Time(p),
        TemporalType::TimeWithTimeZone(_) => TemporalType::TimeWithTimeZone(p),
        TemporalType::Timestamp(_) => TemporalType::Timestamp(p),
        TemporalType::TimestampWithTimeZone(_) => TemporalType::TimestampWithTimeZone(p),
        TemporalType::Interval(_) => return Err(invalid()),
    };
    Ok(ScalarResultType::Temporal { ty, nullable })
}

fn interval(
    args: &[FunctionValueType],
    _: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError> {
    work.step()?;
    let mut qualifiers = intervals(args);
    let first = qualifiers.next().ok_or_else(|| {
        FunctionBindingError::InvalidBinding("Interval arithmetic requires an interval".into())
    })?;
    let second = qualifiers.next().unwrap_or(first);
    let start = first.start().min(second.start());
    let end = first.end().max(second.end());
    let precision = first
        .fractional_precision()
        .max(second.fractional_precision());
    let qualifier = IntervalQualifier::new(start, end, start.max_leading_precision(), precision)
        .map_err(|error| FunctionBindingError::InvalidBinding(error.to_string().into()))?;
    Ok(ScalarResultType::Temporal {
        ty: TemporalType::Interval(qualifier),
        nullable: args.iter().any(FunctionValueType::nullable),
    })
}

fn evaluate(
    op: Operation,
    result: Option<TemporalType>,
    left: Value,
    right: Option<Value>,
    work: &RowWork<'_>,
) -> Result<Value, RowFailure> {
    // Calendar-month shifts on zoned timestamps enter the zone rules library.
    let calculate = || op.evaluate(result, left, right);
    let months = |value| matches!(value, Value::Temporal(TemporalValue::IntervalYearMonth(_)));
    let value = if matches!(result, Some(TemporalType::TimestampWithTimeZone(_)))
        && (months(left) || right.is_some_and(months))
    {
        work.opaque(calculate)?
    } else {
        calculate()
    };
    value.map_err(|error| match error {
        ArithmeticError::Invariant => invalid_result(),
        other => RowFailure::data(other),
    })
}

fn invalid_result() -> RowFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(
        "Temporal arithmetic differs from the selected operands or result",
    ))
    .into()
}

// Statically adapt the selected reader and writer types to the shared value operation.
macro_rules! body {
    ($name:ident, ($left:ident, $right:ident) -> $output:ident) => {
        body!($name, ($left, $right), (Some(a), Some(b)) => (Value::$left(a), Some(Value::$right(b))), $output);
    };
    ($name:ident, $inputs:ty, $pattern:pat => ($left:expr, $right:expr), $output:ident) => {
        struct $name(Operation);

        impl RowFunction for $name {
            type Inputs = $inputs;
            type Output = $output;
            type State = Option<TemporalType>;

            fn prepare(
                &self,
                contract: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<Self::State, KernelFailure> {
                Ok(contract.result_type().value_type().temporal())
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                result: &Self::State,
                inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                work: &'row RowWork<'control>,
            ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
                let $pattern = inputs else {
                    return Ok(RowResult::Null);
                };
                match evaluate(self.0, *result, $left, $right, work)? {
                    Value::$output(value) => Ok(RowResult::Value(value)),
                    _ => Err(invalid_result()),
                }
            }
        }
    };
}

body!(DateShift, (Date, Temporal) -> Date);
body!(ReverseDateShift, (Temporal, Date) -> Date);
body!(TemporalPair, (Temporal, Temporal) -> Temporal);
body!(IntegralScale, (Temporal, Bigint) -> Temporal);
body!(ReverseIntegralScale, (Bigint, Temporal) -> Temporal);
body!(FloatingScale, (Temporal, Double) -> Temporal);
body!(ReverseFloatingScale, (Double, Temporal) -> Temporal);
body!(Negate, Temporal, Some(i) => (Value::Temporal(i), None), Temporal);
