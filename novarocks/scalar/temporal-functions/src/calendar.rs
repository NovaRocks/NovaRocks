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

use super::{overload, strict_result, varchar};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, FunctionVisibility,
    KernelDiagnostic, KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        IntervalPattern, PureCompileControl, ScalarFunctionFacts, ScalarPartialDefinition,
        Signature, TemporalPrecision, TemporalType, TypeSpec,
        row::{
            BigInt as Bigint, BorrowedText, Date, RowFailure, RowFunction, RowInputs,
            RowKernelFactory, RowOutput, RowResult, RowWork, Temporal, Text, TextPreflight,
        },
    },
    date_shift::{self, ShiftError, Unit},
    datetime_value::parse_trino_date32,
    preimage::PreimageHook,
    temporal_arithmetic::Value,
    temporal_cast::{Facts, Input, Output, Pair},
};

mod date_field;
pub(crate) mod date_pattern;
use date_field::{Field, IntervalExtraction};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Interval, Time, TimeWithTimeZone, Timestamp, TimestampWithTimeZone};
    let timestamp = Timestamp("p");
    let zoned = TimestampWithTimeZone("p");
    let clocks = [
        TypeSpec::Date,
        Time("p"),
        TimeWithTimeZone("p"),
        timestamp.clone(),
        zoned.clone(),
    ];
    let register = |builder: &mut EngineFunctionCatalogBuilder,
                    name: &'static str,
                    hook: Option<PreimageHook>,
                    declarations: Vec<(Signature, RowKernelFactory)>| {
        let id = PureImplementationId::try_new(format!("builtin.scalar/{name}/calendar-v1"))?;
        builder.register_partial_scalar(
            "temporal-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility: if name.starts_with("__extract_") {
                        FunctionVisibility::Hidden
                    } else {
                        FunctionVisibility::Public
                    },
                    description: "",
                },
                overloads: declarations
                    .into_iter()
                    .map(|(signature, body)| {
                        let mut entry = overload(signature, &id, body, &[], Some(strict_result));
                        if matches!(
                            entry.signature.args.last(),
                            Some(TypeSpec::Date | TypeSpec::Timestamp(_))
                        ) {
                            entry.preimage = hook;
                        }
                        entry
                    })
                    .collect(),
            },
        )
    };

    for (name, field) in [
        ("year", Field::Year),
        ("quarter", Field::Quarter),
        ("month", Field::Month),
        ("day", Field::Day),
        ("day_of_month", Field::Day),
        ("day_of_week", Field::DayOfWeek),
        ("dow", Field::DayOfWeek),
        ("day_of_year", Field::DayOfYear),
        ("doy", Field::DayOfYear),
        ("week", Field::Week),
        ("week_of_year", Field::Week),
        ("hour", Field::Hour),
        ("minute", Field::Minute),
        ("second", Field::Second),
        ("millisecond", Field::Millisecond),
        ("year_of_week", Field::YearOfWeek),
        ("yow", Field::YearOfWeek),
        ("timezone_hour", Field::TimeZoneHour),
        ("timezone_minute", Field::TimeZoneMinute),
        ("__extract_year_of_week", Field::YearOfWeek),
        ("__extract_timezone_hour", Field::TimeZoneHour),
        ("__extract_timezone_minute", Field::TimeZoneMinute),
    ] {
        let mut types = match field {
            Field::Hour | Field::Minute | Field::Second | Field::Millisecond => {
                clocks[1..].to_vec()
            }
            Field::TimeZoneHour | Field::TimeZoneMinute => {
                vec![TimeWithTimeZone("p"), zoned.clone()]
            }
            _ => vec![TypeSpec::Date, timestamp.clone(), zoned.clone()],
        };
        match field {
            Field::Year | Field::Month => types.push(Interval(IntervalPattern::YearMonth, "q")),
            Field::Day | Field::Hour | Field::Minute | Field::Second | Field::Millisecond => {
                types.push(Interval(IntervalPattern::DayTime, "q"))
            }
            _ => {}
        }
        register(
            builder,
            name,
            if field == Field::Year {
                Some(date_shift::preimage::year)
            } else {
                None
            },
            types
                .into_iter()
                .map(|ty| {
                    let body = if ty == TypeSpec::Date {
                        RowKernelFactory::new(DateField(field))
                    } else {
                        RowKernelFactory::new(TemporalField(field))
                    };
                    (Signature::new(vec![ty], TypeSpec::Int64), body)
                })
                .collect(),
        )?;
    }

    register(
        builder,
        "timezone",
        None,
        [TimeWithTimeZone("p"), zoned.clone()]
            .into_iter()
            .map(|ty| {
                (
                    Signature::new(vec![ty], TypeSpec::Utf8),
                    RowKernelFactory::new(ZoneName),
                )
            })
            .collect(),
    )?;

    let mut additions = Vec::new();
    let mut differences = Vec::new();
    let mut truncations = Vec::new();
    for ty in clocks {
        let date = ty == TypeSpec::Date;
        additions.push((
            Signature::new(vec![varchar("x"), TypeSpec::Int64, ty.clone()], ty.clone()),
            if date {
                RowKernelFactory::new(AddDate)
            } else {
                RowKernelFactory::new(AddTemporal)
            },
        ));
        differences.push((
            Signature::new(vec![varchar("x"), ty.clone(), ty.clone()], TypeSpec::Int64),
            if date {
                RowKernelFactory::new(DiffDate)
            } else {
                RowKernelFactory::new(DiffTemporal)
            },
        ));
        truncations.push((
            Signature::new(vec![varchar("x"), ty.clone()], ty),
            if date {
                RowKernelFactory::new(TruncDate)
            } else {
                RowKernelFactory::new(TruncTemporal)
            },
        ));
    }
    register(builder, "date_add", None, additions)?;
    register(builder, "date_diff", None, differences)?;
    register(
        builder,
        "date_trunc",
        Some(date_shift::preimage::truncate),
        truncations,
    )?;
    let mut projections = vec![(
        Signature::new(vec![varchar("x")], TypeSpec::Date),
        RowKernelFactory::new(TextDate),
    )];
    let mut formats = Vec::new();
    for ty in [timestamp, zoned] {
        projections.push((
            Signature::new(vec![ty.clone()], TypeSpec::Date),
            RowKernelFactory::new(TimestampDate),
        ));
        formats.push((
            Signature::new(vec![ty, varchar("x")], TypeSpec::Utf8).with_explicit_result_layout(),
            RowKernelFactory::new(Format),
        ));
    }
    register(
        builder,
        "date",
        Some(date_shift::preimage::date),
        projections,
    )?;
    register(builder, "date_format", None, formats)?;
    register(
        builder,
        "date_parse",
        None,
        vec![(
            Signature::new(
                vec![varchar("x"), varchar("y")],
                TypeSpec::FixedTemporal(TemporalType::Timestamp(TemporalPrecision::DEFAULT)),
            ),
            RowKernelFactory::new(Parse),
        )],
    )
}

fn invalid(message: &'static str) -> KernelFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(message))
}

fn unit(text: &str) -> Result<Unit, ShiftError> {
    Unit::parse(text).ok_or(ShiftError::InvalidUnit)
}

// Only zoned calendar operations enter the external zone-rule implementation.
fn calendar_value<T>(
    work: &RowWork<'_>,
    ty: Option<TemporalType>,
    calculate: impl FnOnce() -> Result<T, ShiftError>,
) -> Result<T, RowFailure> {
    let result = if matches!(ty, Some(TemporalType::TimestampWithTimeZone(_))) {
        work.opaque(calculate)?
    } else {
        calculate()
    };
    result.map_err(RowFailure::data)
}

macro_rules! shift {
    ($name:ident, $inputs:ty, $output:ident, $pattern:pat, |$ty:ident| $operation:expr) => {
        struct $name;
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
                Ok(contract
                    .value_argument_types()
                    .last()
                    .and_then(|arg| arg.value_type().temporal()))
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                state: &Self::State,
                inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                work: &'row RowWork<'control>,
            ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
                let $pattern = inputs else {
                    return Ok(RowResult::Null);
                };
                let $ty = *state;
                match calendar_value(work, *state, || $operation)? {
                    Value::$output(value) => Ok(RowResult::Value(value)),
                    _ => Err(invalid("Calendar result differs from its selected type").into()),
                }
            }
        }
    };
}

macro_rules! shifts {
    ($input:ident, $add:ident, $diff:ident, $trunc:ident) => {
        shift!(
            $add,
            (BorrowedText, (Bigint, $input)),
            $input,
            (Some(u), (Some(n), Some(a))),
            |ty| date_shift::add(unit(u)?, n, ty, Value::$input(a))
        );
        shift!(
            $diff,
            (BorrowedText, ($input, $input)),
            Bigint,
            (Some(u), (Some(a), Some(b))),
            |_ty| date_shift::difference(unit(u)?, Value::$input(a), Value::$input(b))
                .map(Value::Bigint)
        );
        shift!(
            $trunc,
            (BorrowedText, $input),
            $input,
            (Some(u), Some(a)),
            |ty| date_shift::truncate(unit(u)?, ty, Value::$input(a))
        );
    };
}
shifts!(Date, AddDate, DiffDate, TruncDate);
shifts!(Temporal, AddTemporal, DiffTemporal, TruncTemporal);

macro_rules! extraction {
    ($name:ident, $input:ident) => {
        struct $name(Field);
        impl RowFunction for $name {
            type Inputs = $input;
            type Output = Bigint;
            type State = (Option<TemporalType>, Option<IntervalExtraction>);

            fn prepare(
                &self,
                contract: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<Self::State, KernelFailure> {
                let ty = contract
                    .value_argument_types()
                    .next()
                    .and_then(|arg| arg.value_type().temporal());
                let interval = match ty {
                    Some(TemporalType::Interval(q)) => Some(
                        IntervalExtraction::new(self.0, q)
                            .map_err(|_| invalid("Unexpected interval field"))?,
                    ),
                    _ => None,
                };
                Ok((ty, interval))
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                state: &Self::State,
                input: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                work: &'row RowWork<'control>,
            ) -> Result<RowResult<i64>, RowFailure> {
                let Some(value) = input else {
                    return Ok(RowResult::Null);
                };
                let value = Value::$input(value);
                calendar_value(work, state.0, || match state.1 {
                    Some(interval) => interval.evaluate(value),
                    None => self.0.evaluate(value),
                })
                .map(RowResult::Value)
            }
        }
    };
}
extraction!(DateField, Date);
extraction!(TemporalField, Temporal);

struct TimestampDate;
impl RowFunction for TimestampDate {
    type Inputs = Temporal;
    type Output = Date;
    type State = Pair;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Pair, KernelFailure> {
        contract
            .value_argument_types()
            .next()
            .and_then(|ty| Pair::bind(ty, contract.result_type()))
            .ok_or_else(|| invalid("Date projection requires a timestamp"))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        pair: &Pair,
        value: Option<novarocks_scalar_types::TemporalValue>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        match work.opaque(|| pair.convert(Input::Temporal(value), Facts::default()))? {
            Ok(Output::Date(days)) => Ok(RowResult::Value(days)),
            Err(_) => Err(RowFailure::data(ShiftError::Cast)),
            _ => Err(invalid("Date projection returned a foreign value").into()),
        }
    }
}

fn pattern_failure(cause: date_pattern::Failure) -> RowFailure {
    match cause {
        date_pattern::Failure::Kernel(error) => RowFailure::Call(error),
        date_pattern::Failure::Value => RowFailure::data(ShiftError::InvalidPattern),
    }
}

macro_rules! text_body {
    ($name:ident, $inputs:ty, $output:ident, $preflight:ident, $pattern:pat, |$writer:ident,$work:ident| $operation:expr) => {
        struct $name;
        impl RowFunction for $name {
            type Inputs = $inputs;
            type Output = $output;
            type State = ();
            const TEXT_PREFLIGHT: TextPreflight = TextPreflight::$preflight;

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
                inputs: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                $writer: &mut <Self::Output as RowOutput>::Writer<'row, 'control>,
                $work: &'row RowWork<'control>,
            ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
                let $pattern = inputs else {
                    return Ok(RowResult::Null);
                };
                $operation.map(RowResult::Value)
            }
        }
    };
}
text_body!(
    TextDate,
    BorrowedText,
    Date,
    None,
    Some(text),
    |_writer, work| work
        .opaque(|| parse_trino_date32(text))?
        .ok_or_else(|| RowFailure::data(ShiftError::Cast))
);
text_body!(
    Parse,
    (BorrowedText, BorrowedText),
    Temporal,
    None,
    (Some(text), Some(pattern)),
    |_writer, work| date_pattern::parse(text, pattern, work).map_err(pattern_failure)
);
text_body!(
    Format,
    (Temporal, BorrowedText),
    Text,
    Row,
    (Some(value), Some(pattern)),
    |writer, work| date_pattern::format(value, pattern, work, writer).map_err(pattern_failure)
);

text_body!(
    ZoneName,
    Temporal,
    Text,
    None,
    Some(value),
    |writer, _work| {
        use novarocks_scalar_types::{TemporalValue, TimeZoneKey};
        let name = match value {
            TemporalValue::TimestampWithTimeZone { zone, .. } => zone.name(),
            // The fixed offset index uses UTC for zero, but TIME always displays an offset.
            TemporalValue::TimeWithTimeZone {
                offset_minutes: 0, ..
            } => "+00:00",
            TemporalValue::TimeWithTimeZone { offset_minutes, .. } => {
                TimeZoneKey::from_offset_minutes(offset_minutes)
                    .ok_or_else(|| invalid("Invalid TIME offset"))?
                    .name()
            }
            _ => return Err(invalid("Expected a zoned time or timestamp").into()),
        };
        writer.append(name).map_err(RowFailure::Call)
    }
);
