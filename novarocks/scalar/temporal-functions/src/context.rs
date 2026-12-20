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

//! Statement clocks, zone changes and Unix epoch conversions.

use super::{overload, strict_result, varchar};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, FunctionVisibility,
    KernelDiagnostic, KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        ExactPattern, IntervalPattern, PureCompileControl, ScalarFunctionFacts,
        ScalarPartialDefinition, Signature, TEMPORAL_SYNTAX_NAME, TemporalSyntax, TypeSpec,
        row::{
            BigInt, BorrowedText, Date, Double, FailureClass, FailureFact, FailureProjection,
            RowFailure, RowFunction, RowInputs, RowKernelFactory, RowOutput, RowResult, RowWork,
            Temporal, Text, TextWriter, kernel_reason,
        },
    },
    temporal_cast::Facts,
    temporal_value::{round_time, round_timestamp},
    temporal_zone_rules::{TemporalZoneSource, joda_local_to_utc, offset_seconds, utc_to_local},
};
use novarocks_scalar_types::{
    PICOS_PER_DAY, PICOS_PER_SECOND, SemanticParameterKey as Key, TemporalMicros,
    TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey,
};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TemporalSyntax as S;
    use TypeSpec::{Float64, Int64, Timestamp, TimestampWithTimeZone};
    let id =
        PureImplementationId::try_new("builtin.scalar/__temporal_statement_syntax/context-v1")?;
    let syntax = [
        (S::CurrentDate, RowKernelFactory::new(StatementDate)),
        (S::CurrentTime, RowKernelFactory::new(Clock(S::CurrentTime))),
        (
            S::CurrentTimestamp,
            RowKernelFactory::new(Clock(S::CurrentTimestamp)),
        ),
        (S::LocalTime, RowKernelFactory::new(Clock(S::LocalTime))),
        (
            S::LocalTimestamp,
            RowKernelFactory::new(Clock(S::LocalTimestamp)),
        ),
        (S::AtTimestampName, RowKernelFactory::new(NamedZone)),
        (S::AtTimestampInterval, RowKernelFactory::new(IntervalZone)),
        (S::AtTimestampLocal, RowKernelFactory::new(SessionZone)),
        (S::AtTimeName, RowKernelFactory::new(NamedZone)),
        (S::AtTimeInterval, RowKernelFactory::new(IntervalZone)),
        (S::AtTimeLocal, RowKernelFactory::new(SessionZone)),
    ];
    builder.register_partial_scalar(
        "temporal-functions",
        ScalarPartialDefinition {
            facts: ScalarFunctionFacts {
                name: TEMPORAL_SYNTAX_NAME,
                visibility: FunctionVisibility::Hidden,
                description: "",
            },
            overloads: syntax
                .into_iter()
                .map(|(op, body)| {
                    overload(ExactPattern::Syntax(op), &id, body, op.dependencies(), None)
                })
                .collect(),
        },
    )?;

    let millis = TypeSpec::FixedTemporal(TemporalType::TimestampWithTimeZone(
        TemporalPrecision::DEFAULT,
    ));
    let zoned = TimestampWithTimeZone("p");
    let mut public = |name: &'static str,
                      signatures: Vec<(Signature, RowKernelFactory, &[Key])>| {
        let id = PureImplementationId::try_new(format!("builtin.scalar/{name}/context-v1"))?;
        builder.register_partial_scalar(
            "temporal-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility: FunctionVisibility::Public,
                    description: "",
                },
                overloads: signatures
                    .into_iter()
                    .map(|(signature, body, keys)| {
                        overload(signature, &id, body, keys, Some(strict_result))
                    })
                    .collect(),
            },
        )
    };
    public(
        "now",
        vec![(
            Signature::new(vec![], millis.clone()),
            RowKernelFactory::new(Clock(S::CurrentTimestamp)),
            S::CurrentTimestamp.dependencies(),
        )],
    )?;
    public(
        "current_date",
        vec![(
            Signature::new(vec![], TypeSpec::Date),
            RowKernelFactory::new(StatementDate),
            S::CurrentDate.dependencies(),
        )],
    )?;
    public(
        "current_timezone",
        vec![(
            Signature::new(vec![], TypeSpec::Utf8),
            RowKernelFactory::new(CurrentTimeZone),
            &[Key::TimeZone],
        )],
    )?;
    public(
        "at_timezone",
        vec![
            (
                Signature::new(vec![zoned.clone(), varchar("x")], zoned.clone()),
                RowKernelFactory::new(NamedZone),
                &[],
            ),
            (
                Signature::new(
                    vec![
                        zoned.clone(),
                        TypeSpec::Interval(IntervalPattern::DayToSecond, "q"),
                    ],
                    zoned.clone(),
                ),
                RowKernelFactory::new(IntervalZone),
                &[],
            ),
        ],
    )?;
    public(
        "with_timezone",
        vec![(
            Signature::new(vec![Timestamp("p"), varchar("x")], zoned.clone()),
            RowKernelFactory::new(NamedZone),
            &[],
        )],
    )?;
    public(
        "from_unixtime",
        vec![
            (
                Signature::new(vec![Float64], millis.clone()),
                RowKernelFactory::new(EpochSession),
                &[Key::TimeZone],
            ),
            (
                Signature::new(vec![Float64, varchar("x")], millis.clone()),
                RowKernelFactory::new(EpochName),
                &[],
            ),
            (
                Signature::new(vec![Float64, Int64, Int64], millis),
                RowKernelFactory::new(EpochOffset),
                &[],
            ),
        ],
    )?;
    public(
        "to_unixtime",
        vec![(
            Signature::new(vec![zoned], Float64),
            RowKernelFactory::new(ToUnix),
            &[],
        )],
    )
}

struct State {
    facts: Facts,
    result: Option<TemporalType>,
    input: Option<TemporalType>,
}

impl State {
    fn prepare(contract: &ScalarCallContract) -> Result<Self, KernelFailure> {
        Ok(Self {
            facts: Facts::from_contract(contract)?,
            result: contract.result_type().value_type().temporal(),
            input: contract
                .value_argument_types()
                .next()
                .and_then(|arg| arg.value_type().temporal()),
        })
    }

    fn zone(&self) -> Result<TimeZoneKey, Error> {
        self.facts.zone.ok_or(Error::Zone)
    }

    fn instant(&self) -> Result<TemporalMicros, Error> {
        let start = self.facts.start.ok_or(Error::Range)?;
        TemporalMicros::from_picos(
            i128::from(start.seconds()) * i128::from(PICOS_PER_SECOND)
                + i128::from(start.nanos()) * 1_000,
        )
        .ok_or(Error::Range)
    }

    fn date(&self) -> Result<i32, Error> {
        let local = utc_to_local(self.zone()?, TemporalZoneSource::Joda, self.instant()?)
            .map_err(|_| Error::Range)?;
        i32::try_from(local.micros().div_euclid(86_400 * 1_000_000)).map_err(|_| Error::Range)
    }

    fn clock(&self, syntax: TemporalSyntax) -> Result<TemporalValue, Error> {
        use TemporalSyntax::*;
        let instant = self.instant()?;
        let zone = self.zone()?;
        let local =
            || utc_to_local(zone, TemporalZoneSource::Jdk, instant).map_err(|_| Error::Range);
        let precision = self.result.ok_or(Error::Range)?.precision();
        let rounded_clock = || {
            let picos = local()?.as_picos().rem_euclid(i128::from(PICOS_PER_DAY)) as i64;
            round_time(picos, precision).map_err(|_| Error::Range)
        };
        Ok(match syntax {
            CurrentTime => TemporalValue::TimeWithTimeZone {
                picos: rounded_clock()?,
                offset_minutes: offset_minutes(zone, instant)?,
            },
            CurrentTimestamp => TemporalValue::TimestampWithTimeZone {
                instant: round_timestamp(instant, precision).map_err(|_| Error::Range)?,
                zone,
            },
            LocalTime => TemporalValue::Time(rounded_clock()?),
            LocalTimestamp => TemporalValue::Timestamp(
                round_timestamp(local()?, precision).map_err(|_| Error::Range)?,
            ),
            _ => return Err(Error::Range),
        })
    }

    fn at_zone(&self, value: TemporalValue, zone: TimeZoneKey) -> Result<TemporalValue, Error> {
        Ok(match value {
            TemporalValue::Timestamp(local) => {
                let instant = joda_local_to_utc(zone, local, None).map_err(|_| Error::Range)?;
                TemporalValue::TimestampWithTimeZone { instant, zone }
            }
            TemporalValue::TimestampWithTimeZone { instant, .. } => {
                TemporalValue::TimestampWithTimeZone { instant, zone }
            }
            TemporalValue::TimeWithTimeZone {
                picos,
                offset_minutes: old,
            } => {
                let offset_minutes = match zone.fixed_offset_minutes() {
                    Some(minutes) => minutes,
                    None => offset_minutes(zone, self.instant()?)?,
                };
                let correction = i64::from(offset_minutes - old) * 60 * PICOS_PER_SECOND;
                TemporalValue::TimeWithTimeZone {
                    picos: (picos + correction).rem_euclid(PICOS_PER_DAY),
                    offset_minutes,
                }
            }
            _ => return Err(Error::Range),
        })
    }
}

fn offset_zone(minutes: i128) -> Result<TimeZoneKey, Error> {
    i16::try_from(minutes)
        .ok()
        .and_then(TimeZoneKey::from_offset_minutes)
        .ok_or(Error::Zone)
}

fn interval_zone(value: TemporalValue) -> Result<TimeZoneKey, RowFailure> {
    let TemporalValue::IntervalDayTime(value) = value else {
        return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
            "Time zone interval is from a different family",
        ))
        .into());
    };
    let picos = value.as_picos();
    let minute = i128::from(60 * PICOS_PER_SECOND);
    if picos % minute != 0 {
        return Err(RowFailure::data(Error::Minute));
    }
    offset_zone(picos / minute).map_err(RowFailure::data)
}

macro_rules! body {
    ($name:ident, $inputs:ty, $output:ident, |$this:ident,$state:ident,$work:ident,$args:ident| $expression:block) => {
        impl RowFunction for $name {
            type Inputs = $inputs;
            type Output = $output;
            type State = State;

            fn prepare(
                &self,
                contract: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<State, KernelFailure> {
                State::prepare(contract)
            }

            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                $state: &State,
                $args: <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
                _: &mut (),
                $work: &'row RowWork<'control>,
            ) -> Result<RowResult<<Self::Output as RowOutput>::Value>, RowFailure> {
                let $this = self;
                let result: Result<_, Error> = $expression;
                result.map(RowResult::Value).map_err(RowFailure::data)
            }
        }
    };
}

struct CurrentTimeZone;
impl RowFunction for CurrentTimeZone {
    type Inputs = ();
    type Output = Text;
    type State = &'static str;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Facts::from_contract(contract)?
            .zone
            .map(TimeZoneKey::name)
            .ok_or_else(|| {
                KernelFailure::InvalidProgram(KernelDiagnostic::new("Missing statement time zone"))
            })
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        name: &Self::State,
        _: (),
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        writer.append(name)?;
        Ok(RowResult::Value(()))
    }
}

struct StatementDate;
body!(StatementDate, (), Date, |_this, state, work, _args| {
    work.opaque(|| state.date())?
});

struct Clock(TemporalSyntax);
body!(Clock, (), Temporal, |this, state, work, _args| {
    work.opaque(|| state.clock(this.0))?
});

struct NamedZone;
body!(
    NamedZone,
    (Temporal, BorrowedText),
    Temporal,
    |_this, state, work, args| {
        let (Some(value), Some(name)) = args else {
            return Ok(RowResult::Null);
        };
        let zone = work
            .opaque(|| TimeZoneKey::parse(name))?
            .ok_or_else(|| RowFailure::data(Error::Zone))?;
        work.opaque(|| state.at_zone(value, zone))?
    }
);

struct IntervalZone;
body!(
    IntervalZone,
    (Temporal, Temporal),
    Temporal,
    |_this, state, _work, args| {
        let (Some(value), Some(offset)) = args else {
            return Ok(RowResult::Null);
        };
        state.at_zone(value, interval_zone(offset)?)
    }
);

struct SessionZone;
body!(
    SessionZone,
    Temporal,
    Temporal,
    |_this, state, work, args| {
        let Some(value) = args else {
            return Ok(RowResult::Null);
        };
        work.opaque(|| state.at_zone(value, state.zone()?))?
    }
);

struct EpochSession;
body!(
    EpochSession,
    Double,
    Temporal,
    |_this, state, _work, args| {
        let Some(seconds) = args else {
            return Ok(RowResult::Null);
        };
        state.zone().and_then(|zone| zoned_epoch(seconds, zone))
    }
);

struct EpochName;
body!(
    EpochName,
    (Double, BorrowedText),
    Temporal,
    |_this, _state, work, args| {
        let (Some(seconds), Some(name)) = args else {
            return Ok(RowResult::Null);
        };
        work.opaque(|| TimeZoneKey::parse(name))?
            .ok_or(Error::UnknownEpochZone)
            .and_then(|zone| zoned_epoch(seconds, zone))
    }
);

struct EpochOffset;
body!(
    EpochOffset,
    (Double, (BigInt, BigInt)),
    Temporal,
    |_this, _state, _work, args| {
        let (Some(seconds), (Some(hours), Some(minutes))) = args else {
            return Ok(RowResult::Null);
        };
        let offset = hours.wrapping_mul(60).wrapping_add(minutes);
        offset_zone(i128::from(offset)).and_then(|zone| zoned_epoch(seconds, zone))
    }
);

struct ToUnix;
body!(ToUnix, Temporal, Double, |_this, state, _work, args| {
    let Some(value) = args else {
        return Ok(RowResult::Null);
    };
    let (
        TemporalValue::TimestampWithTimeZone { instant, .. },
        Some(TemporalType::TimestampWithTimeZone(precision)),
    ) = (value, state.input)
    else {
        return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
            "Expected a zoned timestamp",
        ))
        .into());
    };
    Ok(epoch_seconds(instant, precision))
});

fn offset_minutes(zone: TimeZoneKey, instant: TemporalMicros) -> Result<i16, Error> {
    let seconds = offset_seconds(zone, TemporalZoneSource::Jdk, instant.floor_millis())
        .map_err(|_| Error::Range)?;
    i16::try_from(seconds / 60).map_err(|_| Error::Zone)
}
#[derive(Clone, Copy, Debug)]
enum Error {
    Zone,
    Minute,
    Range,
    EpochRange,
    UnknownEpochZone,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Zone => "Invalid time zone",
            Self::Minute => "Time zone offset must contain whole minutes",
            Self::Range => "Temporal value is outside the supported range",
            Self::EpochRange => "Epoch value cannot be represented as a timestamp with time zone",
            Self::UnknownEpochZone => "Time zone is not supported",
        })
    }
}
impl std::error::Error for Error {}
impl FailureProjection for Error {
    fn failure_fact(&self) -> FailureFact {
        use kernel_reason::{
            INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE, UNKNOWN_EPOCH_TIME_ZONE,
        };
        FailureFact::new(
            FailureClass::Data,
            match self {
                Self::Zone | Self::Minute | Self::EpochRange => INVALID_FUNCTION_ARGUMENT,
                Self::Range => NUMERIC_OUT_OF_RANGE,
                Self::UnknownEpochZone => UNKNOWN_EPOCH_TIME_ZONE,
            },
        )
    }
}
fn epoch_millis(seconds: f64) -> i64 {
    if seconds.is_nan() {
        return 0;
    }
    let millis = seconds * 1_000.0;
    if millis.abs() >= (1_u64 << 52) as f64 {
        return millis as i64;
    }
    let floor = millis.floor();
    let fraction = millis - floor;
    let magnitude = millis.abs();
    let ulp = magnitude.next_up() - magnitude;
    if (fraction - 0.5).abs() > 2.0 * ulp {
        return floor as i64 + i64::from(fraction >= 0.5);
    }
    // Compare with the canonical double nearest the decimal tie. The product
    // alone can move an adjacent double onto the same half-millisecond.
    let lower = floor as i64;
    let midpoint = (lower * 2 + 1) as f64 / 2_000.0;
    lower + i64::from(seconds > midpoint || seconds == midpoint && seconds > 0.0)
}

fn zoned_epoch(seconds: f64, zone: TimeZoneKey) -> Result<TemporalValue, Error> {
    use novarocks_scalar_types::{MAX_ZONED_TIMESTAMP_MILLIS, MIN_ZONED_TIMESTAMP_MILLIS};

    let millis = epoch_millis(seconds);
    if !(MIN_ZONED_TIMESTAMP_MILLIS..=MAX_ZONED_TIMESTAMP_MILLIS).contains(&millis) {
        return Err(Error::EpochRange);
    }
    Ok(TemporalValue::TimestampWithTimeZone {
        instant: TemporalMicros::whole_micros(millis * 1_000),
        zone,
    })
}

fn epoch_seconds(instant: TemporalMicros, precision: TemporalPrecision) -> f64 {
    if precision <= TemporalPrecision::DEFAULT {
        return instant.floor_millis() as f64 / 1_000.0;
    }
    let divisor = i128::from(novarocks_scalar_types::PICOS_PER_SECOND);
    let stamp = instant.as_picos();
    let seconds = stamp.div_euclid(divisor) as f64;
    let remainder = stamp.rem_euclid(divisor) as f64;
    let divisor = divisor as f64;
    let fraction = remainder / divisor;
    // Carry the lost parts of both operations, including cancellation for
    // a negative instant close to the epoch.
    let fraction_error = (-fraction).mul_add(divisor, remainder) / divisor;
    let sum = seconds + fraction;
    let sum_error = fraction - (sum - seconds);
    sum + (sum_error + fraction_error)
}
