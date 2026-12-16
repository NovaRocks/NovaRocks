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

use std::fmt;

use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingError, FunctionBindingRequest,
    FunctionCatalogError, FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionValueType,
    FunctionVisibility, FunctionVolatility, KernelDiagnostic, KernelFailure, PureImplementationId,
    ScalarCallContract,
    authoring::{
        ArgumentControl, CompileCheckpoints, FunctionEffectDeclaration, FunctionInstanceState,
        FunctionNullBehavior, ObservableEffects, PureCompileControl, ScalarFunctionFacts,
        ScalarImplementation, ScalarOverload, ScalarPartialDefinition, ScalarResultType, Signature,
        TemporalMicros, TemporalValue, TypeSpec,
        row::{
            Date, FailureClass, FailureFact, FailureProjection, RowFailure, RowFunction,
            RowKernelFactory, RowResult, RowWork, Temporal,
            kernel_reason::{INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE},
        },
    },
    datetime_value::date32_to_gregorian,
    temporal_value::{
        gregorian_month_start, shift_gregorian_month_millis, start_of_gregorian_month_millis,
    },
    temporal_zone_rules::{TemporalZoneSource, joda_local_to_utc, utc_to_local},
};

const MILLIS_PER_DAY: i64 = 86_400_000;
const PICOS_PER_MILLI: i128 = 1_000_000_000;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let effects = FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: FunctionIntrinsicRowError::MayRaise,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::Strict,
        argument_control: ArgumentControl::OrderedNull,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::new([]),
    };
    let implementation_id =
        PureImplementationId::try_new("builtin.scalar/last_day_of_month/selected-v1")?;
    let overloads = [
        (TypeSpec::Date, RowKernelFactory::new(LastDayDate)),
        (
            TypeSpec::Timestamp("p"),
            RowKernelFactory::new(LastDayTimestamp),
        ),
        (
            TypeSpec::TimestampWithTimeZone("p"),
            RowKernelFactory::new(LastDayTimestamp),
        ),
    ]
    .into_iter()
    .map(|(input, body)| ScalarOverload {
        dependencies: Vec::new(),
        may_raise_invocation_data: false,
        signature: Signature::new(vec![input], TypeSpec::Date),
        effects: effects.clone(),
        implementation_id: implementation_id.clone(),
        support_version: "date-shift-profile-v1",
        result_type: Some(result_type),
        static_row_error: None,
        refine_effects: None,
        implementation: ScalarImplementation::Row(body),
    })
    .collect();
    builder.register_partial_scalar(
        "temporal-functions",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: "last_day_of_month",
                visibility: FunctionVisibility::Public,
                description: "",
            },
            overloads,
        },
    )
}

fn result_type(
    arguments: &[FunctionValueType],
    _: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ScalarResultType, FunctionBindingError> {
    work.step()?;
    let [argument] = arguments else {
        return Err(FunctionBindingError::InvalidBinding(
            "last_day_of_month requires one bound argument".into(),
        ));
    };
    Ok(ScalarResultType::Declared {
        nullable: argument.nullable(),
    })
}

struct LastDayDate;

impl RowFunction for LastDayDate {
    type Inputs = Date;
    type Output = Date;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<i32>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        let Some(day) = value else {
            return Ok(RowResult::Null);
        };
        month_end(i64::from(day))
            .map(RowResult::Value)
            .map_err(RowFailure::data)
    }
}

struct LastDayTimestamp;

impl RowFunction for LastDayTimestamp {
    type Inputs = Temporal;
    type Output = Date;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<TemporalValue>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        let result = match value {
            None => return Ok(RowResult::Null),
            Some(TemporalValue::Timestamp(stamp)) => {
                month_end(stamp.floor_millis().div_euclid(MILLIS_PER_DAY))
            }
            Some(TemporalValue::TimestampWithTimeZone { instant, zone }) => work.opaque(|| {
                // The Joda ceiling must be strictly after the input instant.
                let at = instant
                    .floor_millis()
                    .checked_add(1)
                    .ok_or(MonthEndError::Arithmetic)?;
                let at = stamp_from_millis(at)?;
                let local = utc_to_local(zone, TemporalZoneSource::Joda, at)
                    .map_err(|_| MonthEndError::Arithmetic)?;
                let millis = local.floor_millis();
                let floor =
                    start_of_gregorian_month_millis(millis).ok_or(MonthEndError::Arithmetic)?;
                let ceiling = if millis == floor {
                    floor
                } else {
                    shift_gregorian_month_millis(floor, 1).ok_or(MonthEndError::Arithmetic)?
                };
                let local = stamp_from_millis(ceiling)?;
                let utc = joda_local_to_utc(zone, local, Some(at))
                    .map_err(|_| MonthEndError::Arithmetic)?;
                let next = utc_to_local(zone, TemporalZoneSource::Joda, utc)
                    .map_err(|_| MonthEndError::Arithmetic)?;
                let previous = next
                    .floor_millis()
                    .checked_sub(MILLIS_PER_DAY)
                    .ok_or(MonthEndError::Arithmetic)?;
                checked_date(previous / MILLIS_PER_DAY)
            })?,
            Some(_) => {
                return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                    "Calendar call received a foreign value",
                ))
                .into());
            }
        };
        result.map(RowResult::Value).map_err(RowFailure::data)
    }
}

fn month_end(day: i64) -> Result<i32, MonthEndError> {
    let (year, month, _) = date32_to_gregorian(checked_date(day)?);
    let next = gregorian_month_start(i64::from(year) * 12 + i64::from(month))
        .ok_or(MonthEndError::Arithmetic)?;
    checked_date(next - 1)
}

fn checked_date(days: i64) -> Result<i32, MonthEndError> {
    i32::try_from(days).map_err(|_| MonthEndError::DateRange(days))
}

fn stamp_from_millis(millis: i64) -> Result<TemporalMicros, MonthEndError> {
    TemporalMicros::from_picos(i128::from(millis) * PICOS_PER_MILLI)
        .ok_or(MonthEndError::Arithmetic)
}

#[derive(Debug)]
enum MonthEndError {
    Arithmetic,
    DateRange(i64),
}

impl fmt::Display for MonthEndError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Arithmetic => f.write_str("Date or time arithmetic result is out of range"),
            Self::DateRange(days) => write!(f, "Day ordinal {days} exceeds the range for DATE"),
        }
    }
}

impl std::error::Error for MonthEndError {}

impl FailureProjection for MonthEndError {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            match self {
                Self::Arithmetic => INVALID_FUNCTION_ARGUMENT,
                Self::DateRange(_) => NUMERIC_OUT_OF_RANGE,
            },
        )
    }
}
