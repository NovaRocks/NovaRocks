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

//! Text conversions and numeric display functions.

use crate::Profile;
use arrow_array::types::{Decimal128Type, DecimalType, Float64Type, Int64Type};
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionVisibility::Public,
    KernelDiagnostic, KernelFailure, MAX_ROW_ERROR_MESSAGE_BYTES, RowDataError, ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, PureCompileControl, TypeSpec,
        row::{
            BigInt, BorrowedText, Decimal128, RowFailure, RowFunction, RowKernelFactory, RowResult,
            RowWork, Text, TextWriter,
            kernel_reason::{INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE},
        },
    },
    radix::Radix,
    unicode_decimal::bmp_decimal_digit_observed,
};

mod bar;
mod format;
use bar::{Bar, WidthBucket};
use format::FormatNumber;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Float64, Int64, Utf8};
    let profile = |name| Profile::new(name, "scalar-rows-profile-v1");
    let varchar = |width| TypeSpec::Character(CharacterKind::Varchar, width);
    let text = varchar(CharacterWidth::Argument("x"));
    let bar = profile("bar")?;
    bar.register(
        builder,
        Public,
        vec![bar.overload(
            vec![Float64, Int64],
            Utf8,
            NoRowError,
            RowKernelFactory::new(Bar),
        )],
    )?;
    let bucket = profile("width_bucket")?;
    bucket.register(
        builder,
        Public,
        vec![bucket.overload(
            vec![Float64, Float64, Float64, Int64],
            Int64,
            MayRaise,
            RowKernelFactory::new(WidthBucket),
        )],
    )?;

    // These conversions have nullable results even when all inputs are required.
    for (name, arguments, result, factory) in [
        (
            "to_base",
            vec![Int64; 2],
            varchar(CharacterWidth::Fixed(64)),
            RowKernelFactory::new(ToBase),
        ),
        (
            "from_base",
            vec![text.clone(), Int64],
            Int64,
            RowKernelFactory::new(FromBase),
        ),
        (
            "parse_data_size",
            vec![text.clone()],
            TypeSpec::Decimal128(38, 0),
            RowKernelFactory::new(ParseDataSize),
        ),
        (
            "parse_presto_data_size",
            vec![text],
            TypeSpec::Decimal128(38, 0),
            RowKernelFactory::new(ParseDataSize),
        ),
    ] {
        let function = profile(name)?;
        let mut overload = function.overload(arguments, result, MayRaise, factory);
        overload.result_type = None;
        function.register(builder, Public, vec![overload])?;
    }
    let format = profile("format_number")?;
    let mut overloads = vec![
        format.overload(
            vec![Int64],
            Utf8,
            NoRowError,
            RowKernelFactory::new(FormatNumber::<Int64Type>::default()),
        ),
        format.overload(
            vec![Float64],
            Utf8,
            NoRowError,
            RowKernelFactory::new(FormatNumber::<Float64Type>::default()),
        ),
    ];
    for overload in &mut overloads {
        overload.result_type = None;
    }
    format.register(builder, Public, overloads)
}

fn internal(message: &str) -> KernelFailure {
    KernelFailure::Internal(KernelDiagnostic::new(message))
}

fn preview(value: &str) -> &str {
    &value[..value.floor_char_boundary(MAX_ROW_ERROR_MESSAGE_BYTES)]
}

fn radix(value: i64) -> Result<Radix, RowFailure> {
    Radix::new(value).ok_or_else(|| {
        RowFailure::Data(RowDataError::with_static_reason(
            0,
            DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
            "Radix must be between 2 and 36",
        ))
    })
}

struct ToBase;
impl RowFunction for ToBase {
    type Inputs = (BigInt, BigInt);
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
        (value, base): (Option<i64>, Option<i64>),
        writer: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some((value, base)) = value.zip(base) else {
            return Ok(RowResult::Null);
        };
        // The sign is the 65th character for the smallest BIGINT in base two.
        writer.append(radix(base)?.format(value, &mut [0; 65], || work.charge(1))?)?;
        Ok(RowResult::Value(()))
    }
}

struct FromBase;
impl RowFunction for FromBase {
    type Inputs = (BorrowedText, BigInt);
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
        (value, base): (Option<&'batch str>, Option<i64>),
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some((value, base)) = value.zip(base) else {
            return Ok(RowResult::Null);
        };
        radix(base)?
            .parse(value, || work.charge(1))?
            .map(RowResult::Value)
            .ok_or_else(|| {
                work.diagnostic(
                    DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                    format_args!("Not a valid base-{base} number: {}", preview(value)),
                )
            })
    }
}

struct ParseDataSize;
impl RowFunction for ParseDataSize {
    type Inputs = BorrowedText;
    type Output = Decimal128;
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
        text: Option<&'batch str>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i128>, RowFailure> {
        let Some(text) = text else {
            return Ok(RowResult::Null);
        };
        let invalid = || {
            work.diagnostic(
                DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
                format_args!("Invalid data size: '{}'", preview(text)),
            )
        };
        let (number, factor) = data_size_parts(text).ok_or_else(invalid)?;
        let mut whole = Some(0u128);
        let mut fraction_start = None;
        let mut saw_digit = false;
        for (offset, character) in number.char_indices() {
            work.charge(1)?;
            if character == '.' {
                if fraction_start.replace(offset + 1).is_some() {
                    return Err(invalid());
                }
            } else if let Some(digit) = bmp_decimal_digit_observed(character, || work.charge(1))? {
                saw_digit = true;
                // Keep validating the suffix after a failed checked accumulation.
                if fraction_start.is_none() {
                    whole =
                        whole.and_then(|whole| whole.checked_mul(10)?.checked_add(digit as u128));
                }
            } else {
                return Err(invalid());
            }
        }
        if !saw_digit {
            return Err(invalid());
        }
        let mut fraction = 0;
        if let Some(start) = fraction_start {
            // Right-to-left multiplication discards only the final sub-byte remainder.
            // Each carry is smaller than the unit multiplier, at most 2^80.
            for character in number[start..].chars().rev() {
                work.charge(1)?;
                let digit = bmp_decimal_digit_observed(character, || work.charge(1))?
                    .ok_or_else(|| internal("Validated data size fraction contains a non-digit"))?;
                fraction = (digit as u128 * factor + fraction) / 10;
            }
        }
        let range = DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE);
        let bytes = whole
            .and_then(|whole| whole.checked_mul(factor)?.checked_add(fraction))
            .and_then(|bytes| i128::try_from(bytes).ok())
            .ok_or_else(|| {
                work.diagnostic(
                    range,
                    format_args!("Value out of range: '{}'", preview(text)),
                )
            })?;
        if !Decimal128Type::is_valid_decimal_precision(bytes, 38) {
            return Err(work.diagnostic(
                range,
                format_args!("Value out of range: '{}' ('{bytes}B')", preview(text)),
            ));
        }
        Ok(RowResult::Value(bytes))
    }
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

#[cfg(test)]
mod tests;
