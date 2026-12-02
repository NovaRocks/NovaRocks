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

//! Selected conversion between numeric values and data-size or abbreviated text.

use std::{fmt, io::Write, sync::Arc};

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array,
    builder::{Decimal128Builder, StringBuilder},
    types::{Decimal128Type, DecimalType},
};
use arrow_schema::DataType;
use novarocks_function_contract::kernel_failure::{
    INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE,
};
use novarocks_type_contract::{CharacterKind, ValueKind};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};

use super::string_measure::SelectedStrings;
use crate::{
    AggregateStateAllocator, DataFailureReason, EvaluatedArgument, FunctionArgumentType,
    KernelEvaluationControl, KernelFailure, RowDataError, ScalarCallInput, SelectedValues,
    Selection,
    aggregate_host_allocator::HostAggregateAllocator,
    arrow_result_custody::retain_result_backing_direct,
    kernel_control::{internal, invalid},
    kernel_input::EvaluationCheckpoints,
    opaque_memory::OpaqueRetainedCharge,
    scalar_output_resources::flat_arrow_output_peak,
    selected_copy::{ByteViewOutputCharge, byte_view_write_failure, observe_byte_view_work},
    unicode_decimal::bmp_decimal_digit,
};

const DATA_SIZE_PRECISION: u8 = 38;
const DATA_SIZE_TYPE: DataType = DataType::Decimal128(DATA_SIZE_PRECISION, 0);
const MAX_FORMAT_BYTES: usize = 9; // "-9223.37Q" is the widest possible output.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum NumericTextOp {
    ParseDataSize,
    FormatNumber,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DataSizeError {
    InvalidText,
    DecimalPrecision(i128),
}

fn data_size_parts(text: &str) -> Option<(&str, u128)> {
    let number = text.strip_suffix('B')?;
    let power = match number.as_bytes().last() {
        Some(b'k') => 1,
        Some(b'M') => 2,
        Some(b'G') => 3,
        Some(b'T') => 4,
        Some(b'P') => 5,
        Some(b'E') => 6,
        Some(b'Z') => 7,
        Some(b'Y') => 8,
        _ => return Some((number, 1)),
    };
    Some((&number[..number.len() - 1], 1 << (10 * power)))
}

fn parse_data_size(
    text: &str,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Result<i128, DataSizeError>, KernelFailure> {
    let Some((number, factor)) = data_size_parts(text) else {
        return Ok(Err(DataSizeError::InvalidText));
    };
    let mut whole = Some(0u128);
    let mut fraction_start = None;
    let mut saw_digit = false;
    for (offset, character) in number.char_indices() {
        work.step()?;
        if character == '.' {
            if fraction_start.replace(offset + 1).is_some() {
                return Ok(Err(DataSizeError::InvalidText));
            }
        } else if let Some(digit) = bmp_decimal_digit(character, work)? {
            saw_digit = true;
            if fraction_start.is_none() {
                whole = whole.and_then(|whole| whole.checked_mul(10)?.checked_add(digit as u128));
            }
        } else {
            return Ok(Err(DataSizeError::InvalidText));
        }
    }
    if !saw_digit {
        return Ok(Err(DataSizeError::InvalidText));
    }

    let mut fraction = 0;
    if let Some(start) = fraction_start {
        // Decimal multiplication from right to left discards only the final
        // sub-byte remainder. The carry is always smaller than the factor
        // (at most 2^80), regardless of the length of the fractional text.
        for character in number[start..].chars().rev() {
            work.step()?;
            let digit = bmp_decimal_digit(character, work)?
                .ok_or_else(|| internal("Validated data size fraction contains a non-digit"))?;
            fraction = (digit as u128 * factor + fraction) / 10;
        }
    }
    let bytes = whole
        .and_then(|whole| whole.checked_mul(factor)?.checked_add(fraction))
        .and_then(|bytes| i128::try_from(bytes).ok())
        .ok_or_else(|| internal("Decimal overflow"))?;
    if !Decimal128Type::is_valid_decimal_precision(bytes, DATA_SIZE_PRECISION) {
        return Ok(Err(DataSizeError::DecimalPrecision(bytes)));
    }
    Ok(Ok(bytes))
}

struct FormattedNumber {
    bytes: [u8; MAX_FORMAT_BYTES],
    len: usize,
}

impl FormattedNumber {
    fn as_str(&self) -> Result<&str, KernelFailure> {
        std::str::from_utf8(&self.bytes[..self.len])
            .map_err(|_| internal("Formatted number contains invalid UTF-8"))
    }
}

fn round_half_up(value: f64, scale: u64) -> u64 {
    if value == 0.0 {
        return 0;
    }
    // All scaled nonzero counts are normal and in [1, 9224). Multiplying
    // their exact binary significand by up to 100 fits u64. Multiplying
    // the f64 itself could turn a value just below a half into an exact tie.
    let bits = value.to_bits();
    let exponent = (bits >> 52) as u32;
    let significand = (bits & ((1 << 52) - 1)) | (1 << 52);
    let shift = 1023 + 52 - exponent;
    (significand * scale + (1 << (shift - 1))) >> shift
}

fn format_number(count: i64) -> Result<FormattedNumber, KernelFailure> {
    let mut scaled = count as f64;
    let mut suffix = "";
    for unit in ["K", "M", "B", "T", "Q"] {
        if scaled.abs() < 1000.0 {
            break;
        }
        scaled /= 1000.0;
        suffix = unit;
    }
    let scale = if scaled < 10.0 {
        100
    } else if scaled < 100.0 {
        10
    } else {
        1
    };
    let scaled_integer = round_half_up(scaled.abs(), scale);
    let integer = scaled_integer / scale;
    let decimals = scaled_integer % scale;
    let sign = if count < 0 { "-" } else { "" };
    let mut bytes = [0; MAX_FORMAT_BYTES];
    let mut output = &mut bytes[..];
    let written = match (scale, decimals) {
        (_, 0) => write!(output, "{sign}{integer}{suffix}"),
        (100, d) if !d.is_multiple_of(10) => {
            write!(output, "{sign}{integer}.{d:02}{suffix}")
        }
        (100, d) => write!(output, "{sign}{integer}.{}{suffix}", d / 10),
        (_, d) => write!(output, "{sign}{integer}.{d}{suffix}"),
    };
    written.map_err(|_| internal("Formatted number exceeds its maximum byte length"))?;
    let len = MAX_FORMAT_BYTES - output.len();
    Ok(FormattedNumber { bytes, len })
}

#[derive(Clone, Copy)]
enum FormatInput<'a> {
    Bigint(&'a Int64Array),
    Double(&'a Float64Array),
}

impl<'a> FormatInput<'a> {
    fn bind(argument: &'a ArrayRef, declared: &DataType) -> Result<Self, KernelFailure> {
        match declared {
            DataType::Int64 => argument.as_any().downcast_ref().map(Self::Bigint),
            DataType::Float64 => argument.as_any().downcast_ref().map(Self::Double),
            _ => return Err(invalid("format_number requires BIGINT or DOUBLE")),
        }
        .ok_or_else(|| internal("format_number argument differs from its selected type"))
    }

    fn value(self, row: usize) -> Option<i64> {
        match self {
            Self::Bigint(values) => (!values.is_null(row)).then(|| values.value(row)),
            // Rust's saturating cast agrees with Java's truncation, NaN-to-zero
            // rule, and limits for values outside the signed 64-bit range.
            Self::Double(values) => (!values.is_null(row)).then(|| values.value(row) as i64),
        }
    }
}

fn round_arrow_bytes(bytes: usize) -> Result<usize, KernelFailure> {
    Ok(bytes
        .checked_add(63)
        .ok_or(KernelFailure::ResourceExhausted)?
        / 64
        * 64)
}

fn flat_output(
    buffers: usize,
    rows: usize,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
    allocator: Option<&HostAggregateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
    build: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<ArrayRef, KernelFailure>,
) -> Result<ArrayRef, KernelFailure> {
    work.flush()?;
    match (host, allocator) {
        (Some(host), Some(allocator)) => {
            let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
            let mut reservation =
                charge.reserve_operation(flat_arrow_output_peak(buffers, rows)?)?;
            work.flush()?;
            let values = build(work)?;
            Ok(retain_result_backing_direct(
                values,
                charge,
                &mut reservation,
                allocator.clone(),
                work,
            )?
            .values)
        }
        (None, None) => build(work),
        _ => Err(invalid("Numeric text result lacks its allocation owner")),
    }
}

impl DataSizeError {
    fn at(
        self,
        ordinal: usize,
        text: &str,
        host: Option<&Arc<dyn AggregateStateAllocator>>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<RowDataError, KernelFailure> {
        fn diagnostic(
            ordinal: usize,
            reason: DataFailureReason,
            message: fmt::Arguments<'_>,
            host: Option<&Arc<dyn AggregateStateAllocator>>,
            work: &mut EvaluationCheckpoints<'_>,
        ) -> Result<RowDataError, KernelFailure> {
            match host {
                Some(host) => RowDataError::with_observed_diagnostic(
                    ordinal,
                    reason,
                    message,
                    Arc::clone(host),
                    work.control(),
                ),
                None => Ok(RowDataError::with_reason(
                    ordinal,
                    reason,
                    &message.to_string(),
                )),
            }
        }
        work.flush()?;
        let text = &text[..text.floor_char_boundary(crate::MAX_ROW_ERROR_MESSAGE_BYTES)];
        match self {
            Self::InvalidText => diagnostic(
                ordinal,
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                format_args!("Invalid data size: '{text}'"),
                host,
                work,
            ),
            Self::DecimalPrecision(bytes) => diagnostic(
                ordinal,
                DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE),
                format_args!("Value out of range: '{text}' ('{bytes}B')"),
                host,
                work,
            ),
        }
    }
}

fn evaluate_data_size<'a>(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'a>,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
    allocator: Option<&HostAggregateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let strings = SelectedStrings::bind(argument.array())?;
    let rows = selection.len();
    let width = rows
        .checked_mul(size_of::<i128>())
        .ok_or(KernelFailure::ResourceExhausted)?;
    let mut errors = Vec::new();
    let output = flat_output(
        round_arrow_bytes(width)?,
        rows,
        host,
        allocator,
        work,
        |work| {
            let mut values = Decimal128Builder::with_capacity(rows);
            for (ordinal, batch_row) in selection.iter().enumerate() {
                let row = argument.value_row(ordinal, batch_row);
                work.step()?;
                if row >= strings.len() {
                    return Err(internal("Data size selected row is outside its carrier"));
                }
                if strings.is_null(row) {
                    values.append_null();
                    continue;
                }
                let text = strings.value(row);
                match parse_data_size(text, work)? {
                    Ok(bytes) => values.append_value(bytes),
                    Err(error) => {
                        errors
                            .try_reserve(1)
                            .map_err(|_| KernelFailure::ResourceExhausted)?;
                        errors.push(error.at(ordinal, text, host, work)?);
                        values.append_null();
                    }
                }
            }
            let values = values
                .finish()
                .with_precision_and_scale(DATA_SIZE_PRECISION, 0)
                .map_err(|_| internal("Invalid selected data-size result type"))?;
            Ok(Arc::new(values))
        },
    )?;
    SelectedValues::try_new_observed(
        selection,
        &DATA_SIZE_TYPE,
        output,
        errors.into_boxed_slice(),
        || work.step(),
    )
}

fn evaluate_format<'a>(
    argument: EvaluatedArgument<'_>,
    declared: &DataType,
    target: &DataType,
    selection: Selection<'a>,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
    allocator: Option<&HostAggregateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let values = FormatInput::bind(argument.array(), declared)?;
    let evaluate_row = |ordinal, batch_row, work: &mut EvaluationCheckpoints<'_>| {
        let row = argument.value_row(ordinal, batch_row);
        work.step()?;
        if row >= argument.array().len() {
            return Err(internal(
                "Formatted number selected row is outside its carrier",
            ));
        }
        values.value(row).map(format_number).transpose()
    };
    if *target == DataType::Utf8View {
        let mut output = ValueBuilder::new(ByteLayout::Utf8View);
        let charge = ByteViewOutputCharge::new(host)?;
        let mut grow = |layout| charge.grow(layout);
        for (ordinal, batch_row) in selection.iter().enumerate() {
            let value = evaluate_row(ordinal, batch_row, work)?;
            let mut observe = |units| observe_byte_view_work(work, units);
            match value {
                Some(value) => output.append_str(value.as_str()?, &mut grow, &mut observe),
                None => output.append_null(&mut grow, &mut observe),
            }
            .map_err(byte_view_write_failure)?;
        }
        return charge.finish(output, work);
    }

    let rows = selection.len();
    let mut payload = 0usize;
    for (ordinal, batch_row) in selection.iter().enumerate() {
        if let Some(value) = evaluate_row(ordinal, batch_row, work)? {
            payload = payload
                .checked_add(value.len)
                .ok_or(KernelFailure::ResourceExhausted)?;
        }
    }
    i32::try_from(payload).map_err(|_| KernelFailure::ResourceExhausted)?;
    let offsets = rows
        .checked_add(1)
        .and_then(|offsets| offsets.checked_mul(size_of::<i32>()))
        .ok_or(KernelFailure::ResourceExhausted)?;
    let buffers = round_arrow_bytes(payload)?
        .checked_add(round_arrow_bytes(offsets)?)
        .ok_or(KernelFailure::ResourceExhausted)?;
    flat_output(buffers, rows, host, allocator, work, |work| {
        let mut output = StringBuilder::with_capacity(rows, payload);
        for (ordinal, batch_row) in selection.iter().enumerate() {
            match evaluate_row(ordinal, batch_row, work)? {
                Some(value) => output.append_value(value.as_str()?),
                None => output.append_null(),
            }
        }
        Ok(Arc::new(output.finish()))
    })
}

pub(super) fn evaluate<'a>(
    operation: NumericTextOp,
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
    allocator: Option<&HostAggregateAllocator>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        let ([FunctionArgumentType::Value(source)], [argument]) = (
            input.contract().selected().argument_types.as_ref(),
            input.arguments(),
        ) else {
            return Err(invalid(
                "Numeric text conversion requires one checked value argument",
            ));
        };
        let target = input.contract().result_type();
        let selection = input.selection();
        match operation {
            NumericTextOp::ParseDataSize
                if matches!(source.value_type().kind(), ValueKind::String)
                    || matches!(source.value_type().kind(), ValueKind::BoundedCharacter(ty)
                        if ty.kind() == CharacterKind::Varchar) =>
            {
                if target.value_type().kind() != &ValueKind::Scalar(DATA_SIZE_TYPE) {
                    return Err(invalid(
                        "Data size conversion requires a DECIMAL(38,0) result",
                    ));
                }
                evaluate_data_size(*argument, selection, host, allocator, &mut work)
            }
            NumericTextOp::FormatNumber
                if matches!(
                    source.value_type().kind(),
                    ValueKind::Scalar(DataType::Int64 | DataType::Float64)
                ) && matches!(target.value_type().kind(), ValueKind::String)
                    && matches!(target.data_type(), DataType::Utf8 | DataType::Utf8View) =>
            {
                let output = evaluate_format(
                    *argument,
                    source.data_type(),
                    target.data_type(),
                    selection,
                    host,
                    allocator,
                    &mut work,
                )?;
                SelectedValues::try_new_observed(
                    selection,
                    target.data_type(),
                    output,
                    Box::default(),
                    || work.step(),
                )
            }
            _ => Err(invalid(
                "Numeric text conversion differs from its checked profile",
            )),
        }
    })();
    work.finish_result(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Decimal128Array, StringArray};
    use std::{
        sync::atomic::{AtomicU32, Ordering},
        time::Duration,
    };

    #[derive(Default)]
    struct Control {
        observed: AtomicU32,
        limit: Option<u32>,
    }

    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            let observed = self.observed.fetch_add(units, Ordering::Relaxed) + units;
            if self.limit.is_some_and(|limit| observed > limit) {
                return Err(KernelFailure::Cancelled);
            }
            Ok(())
        }

        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("numeric text conversion does not wait")
        }
    }

    #[test]
    fn data_size_multiplies_before_truncating_and_accepts_bmp_digits() {
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        for (text, expected) in [
            ("0B", 0),
            (".9B", 0),
            ("01.5kB", 1536),
            ("1.B", 1),
            ("1.1234kB", 1150),
            ("١.٥kB", 1536),
            ("१२.५MB", 13_107_200),
            ("1GB", 1 << 30),
            ("1TB", 1 << 40),
            ("1PB", 1 << 50),
            ("1EB", 1 << 60),
            ("1ZB", 1 << 70),
            ("1YB", 1 << 80),
            (".0009765624999999999999999999999999999999kB", 0),
            (".0009765625000000000000000000000000000000kB", 1),
            ("0000000000000000000000000000000000000000001B", 1),
        ] {
            assert_eq!(parse_data_size(text, &mut work), Ok(Ok(expected)), "{text}");
        }
        for text in [
            "",
            "B",
            ".B",
            "1..2B",
            "1",
            "1k",
            "1KB",
            "1kb",
            "1KIB",
            "1 B",
            "-1B",
            "+1B",
            "1e3B",
            "𝟙B",
            "99999999999999999999999999999999999999999999.BB",
        ] {
            assert_eq!(
                parse_data_size(text, &mut work),
                Ok(Err(DataSizeError::InvalidText)),
                "{text}",
            );
        }
        work.finish().unwrap();
    }

    #[test]
    fn data_size_separates_sql_precision_and_signed_carrier_limits() {
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        let maximum = 10_i128.pow(38) - 1;
        assert_eq!(
            parse_data_size(&format!("{maximum}.9B"), &mut work),
            Ok(Ok(maximum)),
        );
        for bytes in [maximum + 1, i128::MAX] {
            assert_eq!(
                parse_data_size(&format!("{bytes}.9B"), &mut work),
                Ok(Err(DataSizeError::DecimalPrecision(bytes))),
            );
        }
        let int128_limit = i128::MAX as u128 + 1;
        for text in [
            format!("{int128_limit}B"),
            format!("{}kB", int128_limit / 1024),
            "10000000000000000000000000000000000000000000000000B".to_owned(),
        ] {
            assert_eq!(
                parse_data_size(&text, &mut work),
                Err(internal("Decimal overflow"))
            );
        }
    }

    #[test]
    fn data_size_errors_belong_to_selected_ordinals_and_outer_overflow_bypasses_them() {
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        let argument: ArrayRef = Arc::new(StringArray::from(vec![
            Some("170141183460469231731687303715884105728B"),
            Some("١.٥kB"),
            Some("1KB"),
            None,
            Some("100000000000000000000000000000000000000B"),
        ]));
        let selected = Selection::try_sparse(5, &[1, 2, 3, 4]).unwrap();
        let selected_output = evaluate_data_size(
            EvaluatedArgument::Column(&argument),
            selected,
            None,
            None,
            &mut work,
        )
        .unwrap();
        let values = selected_output
            .values()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(values.data_type(), &DATA_SIZE_TYPE);
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [Some(1536), None, None, None]
        );
        let errors = selected_output.errors();
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[0].selected_ordinal(), 1);
        assert_eq!(
            errors[0].reason(),
            DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT)
        );
        assert_eq!(errors[0].message(), "Invalid data size: '1KB'");
        assert_eq!(errors[1].selected_ordinal(), 3);
        assert_eq!(
            errors[1].reason(),
            DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE)
        );
        let outer = evaluate_data_size(
            EvaluatedArgument::Column(&argument),
            Selection::all(5),
            None,
            None,
            &mut work,
        );
        assert_eq!(outer.unwrap_err(), internal("Decimal overflow"));
    }

    #[test]
    fn wide_data_size_scanning_propagates_cancellation() {
        let control = Control {
            limit: Some(crate::MAX_UNOBSERVED_KERNEL_WORK - 1),
            ..Control::default()
        };
        let mut work = EvaluationCheckpoints::new(&control);
        let text = format!(
            "0.{}7YB",
            "0".repeat(crate::MAX_UNOBSERVED_KERNEL_WORK as usize)
        );
        assert_eq!(
            parse_data_size(&text, &mut work),
            Err(KernelFailure::Cancelled)
        );
    }

    #[test]
    fn format_number_rounds_the_binary_value_with_signed_precision() {
        for (number, expected) in [
            (i64::MIN, "-9223.37Q"),
            (-999999, "-1000K"),
            (-12345, "-12.35K"),
            (-10500, "-10.5K"),
            (-1125, "-1.13K"),
            (-1015, "-1.01K"),
            (-1005, "-1K"),
            (-999, "-999"),
            (0, "0"),
            (1005, "1K"),
            (1015, "1.01K"),
            (1125, "1.13K"),
            (9995, "9.99K"),
            (9999, "10K"),
            (10000, "10K"),
            (12345, "12.3K"),
            (99950, "100K"),
            (999499, "999K"),
            (999500, "1000K"),
            (1000000, "1M"),
            (1000000000, "1B"),
            (1000000000000, "1T"),
            (1000000000000000, "1Q"),
            (i64::MAX, "9223Q"),
        ] {
            assert_eq!(
                format_number(number).unwrap().as_str(),
                Ok(expected),
                "{number}"
            );
        }
    }

    #[test]
    fn format_number_narrows_double_and_builds_both_exact_string_carriers() {
        let argument: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(f64::NEG_INFINITY),
            Some(f64::INFINITY),
            Some(f64::NAN),
            Some(-0.0),
            Some(-999.999),
            Some(1005.99),
            Some(-1e40),
            Some(1e40),
            None,
        ]));
        let control = Control::default();
        let mut work = EvaluationCheckpoints::new(&control);
        for carrier in [DataType::Utf8, DataType::Utf8View] {
            let result = evaluate_format(
                EvaluatedArgument::Column(&argument),
                &DataType::Float64,
                &carrier,
                Selection::all(argument.len()),
                None,
                None,
                &mut work,
            )
            .unwrap();
            assert_eq!(result.data_type(), &carrier);
            let strings = SelectedStrings::bind(&result).unwrap();
            for (row, expected) in [
                Some("-9223.37Q"),
                Some("9223Q"),
                Some("0"),
                Some("0"),
                Some("-999"),
                Some("1K"),
                Some("-9223.37Q"),
                Some("9223Q"),
                None,
            ]
            .into_iter()
            .enumerate()
            {
                assert_eq!(
                    (!strings.is_null(row)).then(|| strings.value(row)),
                    expected
                );
            }
        }
        work.finish().unwrap();
    }
}
