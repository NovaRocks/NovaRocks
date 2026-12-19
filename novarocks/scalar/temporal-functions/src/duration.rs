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

//! Trino durations use whole milliseconds, even when the interval stores microseconds.

use super::{overload, strict_result, varchar};
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionVisibility, KernelDiagnostic, KernelFailure, MAX_ROW_ERROR_MESSAGE_BYTES,
    PureImplementationId, ScalarCallContract,
    authoring::{
        IntervalPattern, PureCompileControl, ScalarFunctionFacts, ScalarPartialDefinition,
        Signature, TypeSpec,
        row::{
            BigInt, Double, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork,
            Temporal, Text, TextValue, TextWriter,
            kernel_reason::{INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE},
        },
    },
};
use novarocks_scalar_types::{
    IntervalField, IntervalQualifier, TemporalMicros, TemporalPrecision, TemporalType,
    TemporalValue,
};

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let duration = IntervalQualifier::new(
        IntervalField::Day,
        IntervalField::Second,
        9,
        TemporalPrecision::MICROSECONDS,
    )
    .expect("INTERVAL DAY(9) TO SECOND(6) is a valid SQL type");
    for (name, input, output, body) in [
        (
            "parse_duration",
            varchar("x"),
            TypeSpec::FixedTemporal(TemporalType::Interval(duration)),
            RowKernelFactory::new(ParseDuration),
        ),
        (
            "to_milliseconds",
            TypeSpec::Interval(IntervalPattern::DayToSecond, "q"),
            TypeSpec::Int64,
            RowKernelFactory::new(ToMilliseconds),
        ),
        (
            "human_readable_seconds",
            TypeSpec::Float64,
            TypeSpec::Utf8,
            RowKernelFactory::new(HumanReadableSeconds),
        ),
    ] {
        let id = PureImplementationId::try_new(format!("builtin.scalar/{name}/duration-v1"))?;
        builder.register_partial_scalar(
            "temporal-functions",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name,
                    visibility: FunctionVisibility::Public,
                    description: "",
                },
                overloads: vec![overload(
                    Signature::new(vec![input], output),
                    &id,
                    body,
                    &[],
                    Some(strict_result),
                )],
            },
        )?;
    }
    Ok(())
}

struct ParseDuration;

impl RowFunction for ParseDuration {
    type Inputs = Text;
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
        input: Option<TextValue<'batch, 'row, 'control>>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<TemporalValue>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let text = input.as_str()?;
        let (number, scale) = parse_duration(text, work)?;
        // Airlift Duration.roundTo adds the half in binary64 before flooring.
        // A Java long converted to double rounds Long.MAX_VALUE up to 2^63.
        let millis = (number * scale + 0.5).floor();
        if millis > i64::MAX as f64 {
            return Err(work.diagnostic(
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                format_args!("Duration is too large to represent in milliseconds"),
            ));
        }
        let micros = (millis as i64).checked_mul(1000).ok_or_else(|| {
            work.diagnostic(
                DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE),
                format_args!("Duration exceeds interval range: {}", preview(text)),
            )
        })?;
        Ok(RowResult::Value(TemporalValue::IntervalDayTime(
            TemporalMicros::whole_micros(micros),
        )))
    }
}

fn preview(text: &str) -> &str {
    &text[..text.floor_char_boundary(MAX_ROW_ERROR_MESSAGE_BYTES)]
}

fn millis_per_unit(unit: &str) -> Option<f64> {
    Some(match unit {
        "ns" => 1e-6,
        "us" => 1e-3,
        "ms" => 1.0,
        "s" => 1_000.0,
        "m" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        _ => return None,
    })
}

// Consume ASCII runs in the whitespace-tolerant decimal grammar. Each pass
// observes the same checkpoints as numeric conversion, even on invalid input.
fn take_run<'a>(
    text: &mut &'a str,
    accept: impl Fn(u8) -> bool,
    work: &RowWork<'_>,
) -> Result<&'a str, KernelFailure> {
    let mut end = 0;
    for _ in text.bytes().take_while(|b| accept(*b)) {
        work.charge(1)?;
        end += 1;
    }
    let (head, tail) = text.split_at(end);
    *text = tail;
    Ok(head)
}

fn parse_duration(text: &str, work: &RowWork<'_>) -> Result<(f64, f64), RowFailure> {
    let invalid = DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT);
    if text.is_empty() {
        return Err(work.diagnostic(invalid, format_args!("duration is empty")));
    }
    // Airlift 1.13 first tries an exact unit suffix with a Java double
    // prefix. Trimming first would incorrectly accept "1Dms " as "1Dms".
    let size = if matches!(text.as_bytes(), [.., b'n' | b'u' | b'm', b's']) {
        2
    } else {
        1
    };
    if let Some((prefix, unit)) = text.split_at_checked(text.len() - size)
        && let Some(scale) = millis_per_unit(unit)
        && let Some(value) = work.parse_double(prefix)?
        && value.is_finite()
        && value >= 0.0
    {
        return Ok((value, scale));
    }

    let malformed = || {
        work.diagnostic(
            invalid,
            format_args!(
                "duration is not a valid data duration string: {}",
                preview(text)
            ),
        )
    };
    let space = |b: u8| b.is_ascii_whitespace() || b == 0x0b;
    let digit = |b: u8| b.is_ascii_digit();
    let mut rest = text;
    take_run(&mut rest, space, work)?;
    let start = rest;
    if take_run(&mut rest, digit, work)?.is_empty() {
        return Err(malformed());
    }
    if let Some(tail) = rest.strip_prefix('.') {
        rest = tail;
        if take_run(&mut rest, digit, work)?.is_empty() {
            return Err(malformed());
        }
    }
    let number = &start[..start.len() - rest.len()];
    take_run(&mut rest, space, work)?;
    let unit = take_run(&mut rest, |b| b.is_ascii_alphabetic(), work)?;
    take_run(&mut rest, space, work)?;
    if unit.is_empty() || !rest.is_empty() {
        return Err(malformed());
    }
    let scale = millis_per_unit(unit).ok_or_else(|| {
        work.diagnostic(
            invalid,
            format_args!("Unknown time unit: {}", preview(unit)),
        )
    })?;
    let value = work
        .parse_double(number)?
        .filter(|v| v.is_finite())
        .ok_or_else(malformed)?;
    Ok((value, scale))
}

struct ToMilliseconds;
impl RowFunction for ToMilliseconds {
    type Inputs = Temporal;
    type Output = BigInt;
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
        input: Option<TemporalValue>,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let TemporalValue::IntervalDayTime(value) = input else {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "Expected a day-time interval",
            ))
            .into());
        };
        // Truncate the full signed value once. The microsecond alone is floored.
        Ok(RowResult::Value((value.as_picos() / 1_000_000_000) as i64))
    }
}

struct HumanReadableSeconds;
impl RowFunction for HumanReadableSeconds {
    type Inputs = Double;
    type Output = Text;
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
        input: Option<f64>,
        writer: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = input else {
            return Ok(RowResult::Null);
        };
        if !value.is_finite() {
            let label = if value.is_nan() {
                "NaN"
            } else if value.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            };
            return Err(work.diagnostic(
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                format_args!("Invalid argument found: {label}"),
            ));
        }
        // Java Math.round saturates at Long.MAX_VALUE for large finite values.
        let mut seconds = value.abs().round() as i64;
        if seconds == 0 {
            writer.append("0 seconds")?;
        }
        let mut separator = "";
        for (width, unit) in [
            (604_800, "week"),
            (86_400, "day"),
            (3_600, "hour"),
            (60, "minute"),
            (1, "second"),
        ] {
            let count = seconds / width;
            seconds %= width;
            if count == 0 {
                continue;
            }
            writer.append(separator)?;
            writer.append(&count.to_string())?;
            writer.append(" ")?;
            writer.append(unit)?;
            if count != 1 {
                writer.append("s")?;
            }
            separator = ", ";
        }
        Ok(RowResult::Value(()))
    }
}
