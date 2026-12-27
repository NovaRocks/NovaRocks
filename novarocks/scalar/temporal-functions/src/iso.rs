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

//! Trino ISO functions and exact epoch nanoseconds.

mod parse;
mod render;

use super::{overload, strict_result, varchar};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, FunctionVisibility,
    KernelDiagnostic, KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, DataType, PureCompileControl, ScalarFunctionFacts,
        ScalarPartialDefinition, Signature, TypeSpec,
        row::{
            BigInt, Decimal128, FailureClass, FailureFact, FailureProjection, RowFailure,
            RowFunction, RowKernelFactory, RowResult, RowWork, kernel_reason,
        },
    },
    temporal_cast::Facts,
};
use novarocks_scalar_types::{
    MAX_ZONED_TIMESTAMP_MILLIS, MIN_ZONED_TIMESTAMP_MILLIS, PICOS_PER_SECOND,
    SemanticParameterKey as Key, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
    TimeZoneKey,
};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{
        Character, Date, FixedTemporal, Int64, SqlDecimal, Timestamp, TimestampWithTimeZone,
    };
    let mut register =
        |name: &'static str,
         keys: &[Key],
         signatures: Vec<(TypeSpec, TypeSpec, RowKernelFactory)>| {
            let id = PureImplementationId::try_new(format!("builtin.scalar/{name}/iso-v1"))?;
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
                        .map(|(arg, result, body)| {
                            overload(
                                Signature::new(vec![arg], result),
                                &id,
                                body,
                                keys,
                                Some(strict_result),
                            )
                        })
                        .collect(),
                },
            )
        };
    let zoned = |p| FixedTemporal(TemporalType::TimestampWithTimeZone(p));
    let nanos = zoned(TemporalPrecision::NANOSECONDS);
    register(
        "from_iso8601_date",
        &[],
        vec![(varchar("x"), Date, RowKernelFactory::new(parse::IsoDate))],
    )?;
    register(
        "from_iso8601_timestamp",
        &[Key::TimeZone],
        vec![(
            varchar("x"),
            zoned(TemporalPrecision::DEFAULT),
            RowKernelFactory::new(parse::TimestampParser::Millis),
        )],
    )?;
    register(
        "from_iso8601_timestamp_nanos",
        &[Key::TimeZone],
        vec![(
            varchar("x"),
            nanos.clone(),
            RowKernelFactory::new(parse::TimestampParser::Nanos),
        )],
    )?;
    register(
        "from_unixtime_nanos",
        &[Key::TimeZone],
        vec![
            (Int64, nanos.clone(), RowKernelFactory::new(EpochNanos)),
            (SqlDecimal, nanos, RowKernelFactory::new(DecimalNanos)),
        ],
    )?;
    let width = |zoned| {
        Character(
            CharacterKind::Varchar,
            CharacterWidth::Iso8601 {
                precision: "p",
                zoned,
            },
        )
    };
    register(
        "to_iso8601",
        &[],
        vec![
            (
                Date,
                Character(CharacterKind::Varchar, CharacterWidth::Fixed(16)),
                RowKernelFactory::new(render::DateText),
            ),
            (
                Timestamp("p"),
                width(false),
                RowKernelFactory::new(render::TimestampText),
            ),
            (
                TimestampWithTimeZone("p"),
                width(true),
                RowKernelFactory::new(render::TimestampText),
            ),
        ],
    )
}

fn invalid(message: &'static str) -> KernelFailure {
    KernelFailure::InvalidProgram(KernelDiagnostic::new(message))
}

fn session_zone(contract: &ScalarCallContract) -> Result<TimeZoneKey, KernelFailure> {
    Facts::from_contract(contract)?
        .zone
        .ok_or_else(|| invalid("Missing statement time zone"))
}

#[derive(Clone, Copy, Debug)]
enum Error {
    Invalid,
    UnsupportedZone,
    OffsetSeconds,
    DateOverflow,
    EpochOverflow,
    OutsideCarrier,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid => "Invalid ISO 8601 date or time",
            Self::UnsupportedZone => "Time zone is not supported",
            Self::OffsetSeconds => {
                "Timezone with non-zero seconds offset cannot be rendered as ISO8601"
            }
            Self::DateOverflow => "ISO date exceeds the DATE range",
            Self::EpochOverflow => "Epoch seconds overflow during conversion to milliseconds",
            Self::OutsideCarrier => "Milliseconds exceed the timestamp with time zone range",
        })
    }
}

impl std::error::Error for Error {}

impl FailureProjection for Error {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Data,
            match self {
                Self::Invalid | Self::EpochOverflow => kernel_reason::INVALID_FUNCTION_ARGUMENT,
                Self::UnsupportedZone => kernel_reason::UNSUPPORTED_TEMPORAL,
                Self::OffsetSeconds => kernel_reason::INVALID_ARGUMENTS,
                Self::OutsideCarrier => kernel_reason::TEMPORAL_INTERNAL,
                Self::DateOverflow => kernel_reason::NUMERIC_OUT_OF_RANGE,
            },
        )
    }
}

fn zoned(instant: TemporalMicros, zone: TimeZoneKey, range: Error) -> Result<TemporalValue, Error> {
    if !(MIN_ZONED_TIMESTAMP_MILLIS..=MAX_ZONED_TIMESTAMP_MILLIS).contains(&instant.floor_millis())
    {
        return Err(range);
    }
    Ok(TemporalValue::TimestampWithTimeZone { instant, zone })
}

// The long decimal path in Trino narrows the whole seconds to a Java long
// and corrects negative remainders. Euclidean division before narrowing
// preserves the same low 64 bits, including a borrow across the sign bit.
fn epoch(nanos: i128, zone: TimeZoneKey) -> Result<TemporalValue, Error> {
    let seconds = nanos.div_euclid(1_000_000_000) as i64;
    seconds.checked_mul(1000).ok_or(Error::EpochOverflow)?;
    let picos =
        i128::from(seconds) * i128::from(PICOS_PER_SECOND) + nanos.rem_euclid(1_000_000_000) * 1000;
    zoned(
        TemporalMicros::from_picos(picos).ok_or(Error::OutsideCarrier)?,
        zone,
        Error::OutsideCarrier,
    )
}

struct EpochNanos;
impl RowFunction for EpochNanos {
    type Inputs = BigInt;
    type Output = novarocks_functions::authoring::row::Temporal;
    type State = TimeZoneKey;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        session_zone(contract)
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        zone: &Self::State,
        nanos: Option<i64>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<TemporalValue>, RowFailure> {
        let Some(nanos) = nanos else {
            return Ok(RowResult::Null);
        };
        epoch(i128::from(nanos), *zone)
            .map(RowResult::Value)
            .map_err(RowFailure::data)
    }
}

struct DecimalNanos;
impl RowFunction for DecimalNanos {
    type Inputs = Decimal128;
    type Output = novarocks_functions::authoring::row::Temporal;
    type State = (TimeZoneKey, i128);

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let Some(DataType::Decimal128(_, scale @ 0..=38)) = contract
            .value_argument_types()
            .next()
            .map(|ty| ty.data_type())
        else {
            return Err(invalid("Expected SQL decimal nanoseconds"));
        };
        Ok((session_zone(contract)?, 10_i128.pow(*scale as u32)))
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        &(zone, divisor): &Self::State,
        value: Option<i128>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<TemporalValue>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let mut nanos = value / divisor;
        if divisor > 1 && (value % divisor).abs() >= divisor / 2 {
            nanos += value.signum();
        }
        epoch(nanos, zone)
            .map(RowResult::Value)
            .map_err(RowFailure::data)
    }
}
