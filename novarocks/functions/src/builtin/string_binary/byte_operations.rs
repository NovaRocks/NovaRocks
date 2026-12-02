// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Selected byte operations for text encodings, binary conversions, digests, and hashes.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, Float32Array, Float64Array, Int32Array,
    Int64Array, StringArray,
    builder::{Int64Builder, PrimitiveBuilder},
    types::{Float32Type, Float64Type, Int32Type, Int64Type},
};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::DataType;
use md5::Md5;
use novarocks_value_arrays::{
    ByteLayout, ValueFailure,
    access::ByteSource,
    build::{ValueBuilder, WriteFailure},
};
use sha1::Sha1;
use sha2::{Sha256, Sha512};

use super::{
    Base64Alphabet,
    crc32::crc32_zlib_observed,
    digest::{Observation, digest_bytes, hmac_bytes},
    encoding::{Format, visit_utf8},
    hashes::{murmur3_bytes, spooky_hash64, xxhash64_bytes},
};
use crate::{
    EvaluatedArgument, KernelEvaluationControl, KernelFailure, RowDataError, ScalarCallInput,
    SelectedValues, Selection,
    aggregate_host_allocator::HostAggregateAllocator,
    arrow_result_custody::retain_result_backing_direct,
    kernel_control::{internal, invalid},
    kernel_input::EvaluationCheckpoints,
    opaque_memory::OpaqueRetainedCharge,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::builtin) enum ByteOperation {
    ToUtf8,
    FromUtf8,
    ToBigEndian32,
    ToBigEndian64,
    FromBigEndian32,
    FromBigEndian64,
    ToIeee75432,
    ToIeee75464,
    FromIeee75432,
    FromIeee75464,
    ToHex,
    FromHex,
    ToBase32,
    FromBase32,
    ToBase64,
    FromBase64,
    ToBase64Url,
    FromBase64Url,
    HmacMd5,
    HmacSha1,
    HmacSha256,
    HmacSha512,
    Md5,
    Sha1,
    Sha256,
    Sha512,
    Murmur3,
    SpookyHash32,
    SpookyHash64,
    XxHash64,
    Crc32,
}

impl ByteOperation {
    pub(in crate::builtin) fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "to_utf8" => Self::ToUtf8,
            "from_utf8" => Self::FromUtf8,
            "to_big_endian_32" => Self::ToBigEndian32,
            "to_big_endian_64" => Self::ToBigEndian64,
            "from_big_endian_32" => Self::FromBigEndian32,
            "from_big_endian_64" => Self::FromBigEndian64,
            "to_ieee754_32" => Self::ToIeee75432,
            "to_ieee754_64" => Self::ToIeee75464,
            "from_ieee754_32" => Self::FromIeee75432,
            "from_ieee754_64" => Self::FromIeee75464,
            "to_hex" => Self::ToHex,
            "from_hex" => Self::FromHex,
            "to_base32" => Self::ToBase32,
            "from_base32" => Self::FromBase32,
            "to_base64" => Self::ToBase64,
            "from_base64" => Self::FromBase64,
            "to_base64url" => Self::ToBase64Url,
            "from_base64url" => Self::FromBase64Url,
            "hmac_md5" => Self::HmacMd5,
            "hmac_sha1" => Self::HmacSha1,
            "hmac_sha256" => Self::HmacSha256,
            "hmac_sha512" => Self::HmacSha512,
            "md5" => Self::Md5,
            "sha1" => Self::Sha1,
            "sha256" => Self::Sha256,
            "sha512" => Self::Sha512,
            "murmur3" => Self::Murmur3,
            "spooky_hash_v2_32" => Self::SpookyHash32,
            "spooky_hash_v2_64" => Self::SpookyHash64,
            "xxhash64" => Self::XxHash64,
            "crc32" => Self::Crc32,
            _ => return None,
        })
    }

    fn is_hmac(self) -> bool {
        matches!(
            self,
            Self::HmacMd5 | Self::HmacSha1 | Self::HmacSha256 | Self::HmacSha512
        )
    }

    pub(super) fn may_raise(self) -> bool {
        matches!(
            self,
            Self::FromBigEndian32
                | Self::FromBigEndian64
                | Self::FromIeee75432
                | Self::FromIeee75464
                | Self::FromUtf8
                | Self::FromHex
                | Self::FromBase32
                | Self::FromBase64
                | Self::FromBase64Url
        ) || self.is_hmac()
    }

    pub(super) fn accepts(self, arguments: &[&DataType]) -> bool {
        if self.is_hmac() {
            return matches!(
                arguments,
                [
                    DataType::Binary | DataType::BinaryView,
                    DataType::Binary | DataType::BinaryView
                ]
            );
        }
        matches!(
            (self, arguments),
            (Self::ToUtf8, [DataType::Utf8 | DataType::Utf8View])
                | (Self::ToBigEndian32, [DataType::Int32])
                | (Self::ToBigEndian64, [DataType::Int64])
                | (Self::ToIeee75432, [DataType::Float32])
                | (Self::ToIeee75464, [DataType::Float64])
                | (
                    Self::FromUtf8,
                    [
                        DataType::Binary | DataType::BinaryView,
                        DataType::Utf8 | DataType::Utf8View | DataType::Int64,
                    ],
                )
                | (
                    Self::FromHex | Self::FromBase64 | Self::FromBase64Url | Self::FromBase32,
                    [DataType::Utf8 | DataType::Utf8View],
                )
                | (
                    Self::FromUtf8
                        | Self::ToHex
                        | Self::FromHex
                        | Self::ToBase64
                        | Self::FromBase64
                        | Self::ToBase64Url
                        | Self::FromBase64Url
                        | Self::ToBase32
                        | Self::FromBase32
                        | Self::FromBigEndian32
                        | Self::FromBigEndian64
                        | Self::FromIeee75432
                        | Self::FromIeee75464
                        | Self::Md5
                        | Self::Sha1
                        | Self::Sha256
                        | Self::Sha512
                        | Self::Murmur3
                        | Self::SpookyHash32
                        | Self::SpookyHash64
                        | Self::XxHash64
                        | Self::Crc32,
                    [DataType::Binary | DataType::BinaryView],
                )
        )
    }

    pub(super) fn accepts_result(self, result: &DataType) -> bool {
        match self {
            Self::FromBigEndian32 => result == &DataType::Int32,
            Self::Crc32 | Self::FromBigEndian64 => result == &DataType::Int64,
            Self::FromIeee75432 => result == &DataType::Float32,
            Self::FromIeee75464 => result == &DataType::Float64,
            Self::FromUtf8 | Self::ToHex | Self::ToBase32 | Self::ToBase64 | Self::ToBase64Url => {
                matches!(result, DataType::Utf8 | DataType::Utf8View)
            }
            Self::ToUtf8
            | Self::ToBigEndian32
            | Self::ToBigEndian64
            | Self::ToIeee75432
            | Self::ToIeee75464
            | Self::FromHex
            | Self::FromBase32
            | Self::FromBase64
            | Self::FromBase64Url
            | Self::Md5
            | Self::Sha1
            | Self::Sha256
            | Self::Sha512
            | Self::Murmur3
            | Self::SpookyHash32
            | Self::SpookyHash64
            | Self::XxHash64
            | Self::HmacMd5
            | Self::HmacSha1
            | Self::HmacSha256
            | Self::HmacSha512 => matches!(result, DataType::Binary | DataType::BinaryView),
        }
    }
}

type Host = (OpaqueRetainedCharge, HostAggregateAllocator);

pub(super) fn evaluate<'a>(
    operation: ByteOperation,
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    allocator: Option<&HostAggregateAllocator>,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
    char_width: Option<usize>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        let source = row_reader(
            operation,
            input.arguments(),
            &input.contract().selected().argument_types,
        )?;
        let target = input.contract().result_type().data_type();
        if let Some(layout) = ByteLayout::from_data_type(target).filter(|layout| layout.is_view()) {
            return build_views(
                operation, input, layout, &source, host, char_width, &mut work,
            );
        }
        let host = host
            .zip(allocator)
            .map(|(host, allocator)| {
                Ok::<_, KernelFailure>((
                    OpaqueRetainedCharge::try_new(Arc::clone(host))?,
                    allocator.clone(),
                ))
            })
            .transpose()?;
        let selection = input.selection();
        match operation {
            ByteOperation::FromBigEndian32 => {
                return decode_fixed::<Int32Type, 4>(
                    selection,
                    &source,
                    host,
                    &mut work,
                    i32::from_be_bytes,
                    "Expected exactly 4 bytes for INTEGER",
                );
            }
            ByteOperation::FromBigEndian64 => {
                return decode_fixed::<Int64Type, 8>(
                    selection,
                    &source,
                    host,
                    &mut work,
                    i64::from_be_bytes,
                    "Expected exactly 8 bytes for BIGINT",
                );
            }
            ByteOperation::FromIeee75432 => {
                return decode_fixed::<Float32Type, 4>(
                    selection,
                    &source,
                    host,
                    &mut work,
                    |word| f32::from_bits(u32::from_be_bytes(word)),
                    "Input floating-point value must be exactly 4 bytes long",
                );
            }
            ByteOperation::FromIeee75464 => {
                return decode_fixed::<Float64Type, 8>(
                    selection,
                    &source,
                    host,
                    &mut work,
                    |word| f64::from_bits(u64::from_be_bytes(word)),
                    "Input floating-point value must be exactly 8 bytes long",
                );
            }
            _ => {}
        }
        if operation == ByteOperation::Crc32 {
            let rows = input.selection().len();
            let bytes = rows
                .checked_mul(size_of::<i64>())
                .ok_or(KernelFailure::ResourceExhausted)?;
            // Int64Builder uses a cache-line-rounded MutableBuffer.
            let bytes = add(bytes, 63)? / 64 * 64;
            let output = build_with_custody(bytes, rows, host, &mut work, |work| {
                let mut values = Int64Builder::with_capacity(rows);
                for (ordinal, row) in input.selection().iter().enumerate() {
                    work.step()?;
                    match source.value(ordinal, row)? {
                        Some(ByteRow::Bytes(bytes, _)) => {
                            values.append_value(i64::from(crc32_zlib_observed(bytes, work)?));
                        }
                        None => values.append_null(),
                        Some(_) => {
                            return Err(internal("CRC32 requires an unkeyed byte carrier"));
                        }
                    }
                }
                Ok(Arc::new(values.finish()))
            })?;
            return SelectedValues::try_new_observed(
                input.selection(),
                &DataType::Int64,
                output,
                Box::default(),
                || work.step(),
            );
        }

        let mut bytes = 0usize;
        let mut error_count = 0;
        for (ordinal, row) in selection.iter().enumerate() {
            work.step()?;
            if let Some(row) = source.value(ordinal, row)? {
                match measure(operation, row, char_width, &mut work)? {
                    Ok(length) => bytes = add(bytes, length)?,
                    Err(_) => error_count += 1,
                }
            }
        }
        i32::try_from(bytes).map_err(|_| KernelFailure::ResourceExhausted)?;
        let offsets_bytes = add(selection.len(), 1)?
            .checked_mul(size_of::<i32>())
            .ok_or(KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let mut errors = Vec::new();
        errors
            .try_reserve_exact(error_count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        let output = build_with_custody(
            add(bytes, offsets_bytes)?,
            selection.len(),
            host,
            &mut work,
            |work| {
                work.flush()?;
                let mut payload = Vec::new();
                payload
                    .try_reserve_exact(bytes)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                work.flush()?;
                let mut offsets = Vec::new();
                offsets
                    .try_reserve_exact(selection.len() + 1)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                work.flush()?;
                let mut validity = BooleanBufferBuilder::new(selection.len());
                work.flush()?;
                offsets.push(0i32);
                let mut has_null = false;
                for (ordinal, row) in selection.iter().enumerate() {
                    work.step()?;
                    let mut valid = false;
                    if let Some(row) = source.value(ordinal, row)? {
                        let start = payload.len();
                        let mut exceeded = false;
                        let emitted = visit(operation, row, char_width, work, |chunk| {
                            if chunk.len() <= bytes - payload.len() {
                                payload.extend_from_slice(chunk);
                            } else {
                                exceeded = true;
                            }
                            Ok(())
                        })?;
                        match emitted {
                            Ok(()) if exceeded => {
                                return Err(internal("byte result exceeded its measured extent"));
                            }
                            Ok(()) => valid = true,
                            Err(message) => {
                                payload.truncate(start);
                                errors.push(RowDataError::with_reason(
                                    ordinal,
                                    crate::DataFailureReason::Domain(
                                        novarocks_function_contract::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                                    ),
                                    message,
                                ));
                            }
                        }
                    }
                    has_null |= !valid;
                    validity.append(valid);
                    offsets.push(
                        i32::try_from(payload.len())
                            .map_err(|_| KernelFailure::ResourceExhausted)?,
                    );
                }
                if payload.len() != bytes || errors.len() != error_count {
                    return Err(internal("byte result differs from its measured extent"));
                }
                work.flush()?;
                let offsets = OffsetBuffer::new(offsets.into());
                let payload = Buffer::from(payload);
                let nulls = has_null.then(|| NullBuffer::new(validity.finish()));
                match target {
                    DataType::Binary => BinaryArray::try_new(offsets, payload, nulls)
                        .map(|array| Arc::new(array) as ArrayRef)
                        .map_err(|_| internal("invalid selected Binary result")),
                    DataType::Utf8 => StringArray::try_new(offsets, payload, nulls)
                        .map(|array| Arc::new(array) as ArrayRef)
                        .map_err(|_| internal("invalid selected Utf8 result")),
                    _ => Err(internal("unexpected selected byte result type")),
                }
            },
        )?;
        SelectedValues::try_new_observed(
            selection,
            target,
            output,
            errors.into_boxed_slice(),
            || work.step(),
        )
    })();
    work.finish_result(result)
}

fn decode_fixed<'a, T: ArrowPrimitiveType, const WIDTH: usize>(
    selection: Selection<'a>,
    source: &Reader<'_>,
    host: Option<Host>,
    work: &mut EvaluationCheckpoints<'_>,
    decode: impl Fn([u8; WIDTH]) -> T::Native,
    length_error: &'static str,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let mut error_count = 0;
    for (ordinal, row) in selection.iter().enumerate() {
        work.step()?;
        if let Some(bytes) = source.bytes(ordinal, row)? {
            error_count += usize::from(bytes.len() != WIDTH);
        }
    }

    let value_bytes = selection
        .len()
        .checked_mul(size_of::<T::Native>())
        .ok_or(KernelFailure::ResourceExhausted)?;
    // PrimitiveBuilder uses a cache-line-rounded MutableBuffer.
    let value_bytes = add(value_bytes, 63)? / 64 * 64;
    let error_bytes = error_count
        .checked_mul(size_of::<RowDataError>())
        .ok_or(KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let _error_reservation = host
        .as_ref()
        .filter(|_| error_count != 0)
        .map(|(charge, _)| charge.reserve_operation(error_bytes))
        .transpose()?;
    let mut errors = Vec::new();
    errors
        .try_reserve_exact(error_count)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    let output = build_with_custody(value_bytes, selection.len(), host, work, |work| {
        let mut values = PrimitiveBuilder::<T>::with_capacity(selection.len());
        for (ordinal, row) in selection.iter().enumerate() {
            work.step()?;
            let Some(bytes) = source.bytes(ordinal, row)? else {
                values.append_null();
                continue;
            };
            match <[u8; WIDTH]>::try_from(bytes) {
                Ok(word) => values.append_value(decode(word)),
                Err(_) => {
                    values.append_null();
                    errors.push(RowDataError::with_static_reason(
                        ordinal,
                        crate::DataFailureReason::Domain(
                            novarocks_function_contract::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                        ),
                        length_error,
                    ));
                }
            }
        }
        Ok(Arc::new(values.finish()))
    })?;
    SelectedValues::try_new_observed(
        selection,
        &T::DATA_TYPE,
        output,
        errors.into_boxed_slice(),
        || work.step(),
    )
}

fn build_views<'a>(
    operation: ByteOperation,
    input: ScalarCallInput<'_, 'a>,
    layout: ByteLayout,
    source: &Reader<'a>,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
    char_width: Option<usize>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    use crate::selected_copy::{ByteViewOutputCharge, observe_byte_view_work};
    let write_failure = |error| match error {
        WriteFailure::Full => KernelFailure::ResourceExhausted,
        WriteFailure::Failure(ValueFailure::Caller(cause)) => cause,
        WriteFailure::Failure(ValueFailure::Value(cause)) => KernelFailure::from_domain(cause),
    };
    let selection = input.selection();
    let charge = ByteViewOutputCharge::new(host)?;
    let scratch = host
        .cloned()
        .map(OpaqueRetainedCharge::try_new)
        .transpose()?;
    let mut output = ValueBuilder::new(layout);
    let mut errors = Vec::new();
    let mut grow = |request| charge.grow(request);
    for (ordinal, row) in selection.iter().enumerate() {
        work.step()?;
        let selected = source.value(ordinal, row)?;
        let valid = match selected {
            None => None,
            Some(row) => match measure(operation, row, char_width, work)? {
                Ok(length) => Some((row, length)),
                Err(message) => {
                    errors
                        .try_reserve(1)
                        .map_err(|_| KernelFailure::ResourceExhausted)?;
                    errors.push(RowDataError::with_reason(
                        ordinal,
                        crate::DataFailureReason::Domain(
                            novarocks_function_contract::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                        ),
                        message,
                    ));
                    None
                }
            },
        };
        let Some((row, length)) = valid else {
            output
                .append_null(&mut grow, &mut |units| observe_byte_view_work(work, units))
                .map_err(write_failure)?;
            continue;
        };
        i32::try_from(length).map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let _scratch = scratch
            .as_ref()
            .map(|charge| charge.reserve_operation(length))
            .transpose()?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        let emitted = visit(operation, row, char_width, work, |chunk| {
            if chunk.len() > length - bytes.len() {
                return Err(internal("byte result exceeded its measured extent"));
            }
            bytes.extend_from_slice(chunk);
            Ok(())
        })?;
        if emitted.is_err() || bytes.len() != length {
            return Err(internal("byte result differs from its measured extent"));
        }
        let mut check = |units| observe_byte_view_work(work, units);
        if layout.is_utf8() {
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| internal("byte operation emitted invalid UTF-8"))?;
            output.append_str(text, &mut grow, &mut check)
        } else {
            output.append_bytes(&bytes, &mut grow, &mut check)
        }
        .map_err(write_failure)?;
    }
    let output = charge.finish(output, work)?;
    SelectedValues::try_new_observed(
        selection,
        input.contract().result_type().data_type(),
        output,
        errors.into_boxed_slice(),
        || work.step(),
    )
}

fn add(left: usize, right: usize) -> Result<usize, KernelFailure> {
    left.checked_add(right)
        .ok_or(KernelFailure::ResourceExhausted)
}

fn build_with_custody(
    buffers: usize,
    rows: usize,
    host: Option<Host>,
    work: &mut EvaluationCheckpoints<'_>,
    build: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<ArrayRef, KernelFailure>,
) -> Result<ArrayRef, KernelFailure> {
    let Some((charge, allocator)) = host else {
        return build(work);
    };
    let peak = crate::scalar_output_resources::flat_arrow_output_peak(buffers, rows)?;
    work.flush()?;
    let mut reservation = charge.reserve_operation(peak)?;
    work.flush()?;
    let output = build(work)?;
    Ok(retain_result_backing_direct(output, charge, &mut reservation, allocator, work)?.values)
}

#[derive(Clone, Copy)]
enum Replacement<'a> {
    Default,
    Text(&'a str),
    CodePoint(i64),
}

#[derive(Clone, Copy)]
enum ByteRow<'a> {
    Bytes(&'a [u8], Replacement<'a>),
    Keyed { bytes: &'a [u8], key: &'a [u8] },
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
}

enum Values<'a> {
    Bytes(ByteSource<'a>),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
}

impl<'a> Values<'a> {
    fn checked(
        argument: EvaluatedArgument<'a>,
        ty: &crate::FunctionArgumentType,
    ) -> Result<Self, KernelFailure> {
        let crate::FunctionArgumentType::Value(ty) = ty else {
            return Err(invalid("byte operation requires a checked value channel"));
        };
        if let Some(layout) = ByteLayout::from_data_type(ty.data_type()) {
            return ByteSource::parse(argument.array(), layout, None)
                .map(Self::Bytes)
                .map_err(KernelFailure::from_domain);
        }
        let array = argument.array().as_any();
        match ty.data_type() {
            DataType::Int32 => array.downcast_ref::<Int32Array>().map(Self::Int32),
            DataType::Int64 => array.downcast_ref::<Int64Array>().map(Self::Int64),
            DataType::Float32 => array.downcast_ref::<Float32Array>().map(Self::Float32),
            DataType::Float64 => array.downcast_ref::<Float64Array>().map(Self::Float64),
            _ => None,
        }
        .ok_or_else(|| internal("byte operation argument differs from its frozen carrier"))
    }
}

struct Reader<'a> {
    source: (EvaluatedArgument<'a>, Values<'a>),
    secondary: Option<Secondary<'a>>,
}

enum Secondary<'a> {
    Replacement(EvaluatedArgument<'a>, Values<'a>),
    Key(EvaluatedArgument<'a>, ByteSource<'a>),
}

fn row_reader<'a>(
    operation: ByteOperation,
    arguments: &[EvaluatedArgument<'a>],
    types: &[crate::FunctionArgumentType],
) -> Result<Reader<'a>, KernelFailure> {
    let (source, ty, secondary) = match (arguments, types) {
        ([source], [ty]) => (*source, ty, None),
        ([source, secondary], [ty, secondary_type]) => {
            let values = Values::checked(*secondary, secondary_type)?;
            let secondary = if operation.is_hmac() {
                let Values::Bytes(key) = values else {
                    return Err(internal("HMAC key differs from its frozen byte carrier"));
                };
                Secondary::Key(*secondary, key)
            } else {
                Secondary::Replacement(*secondary, values)
            };
            (*source, ty, Some(secondary))
        }
        _ => {
            return Err(invalid(
                "byte operation received an unexpected argument count",
            ));
        }
    };
    Ok(Reader {
        source: (source, Values::checked(source, ty)?),
        secondary,
    })
}

impl<'a> Reader<'a> {
    fn value(&self, ordinal: usize, row: usize) -> Result<Option<ByteRow<'a>>, KernelFailure> {
        let (argument, source) = &self.source;
        let source_row = argument.value_row(ordinal, row);
        let bytes =
            match source {
                Values::Bytes(source) => source
                    .value(source_row)
                    .map_err(KernelFailure::from_domain)?,
                Values::Int32(source) => {
                    return Ok((!source.is_null(source_row))
                        .then(|| ByteRow::Int32(source.value(source_row))));
                }
                Values::Int64(source) => {
                    return Ok((!source.is_null(source_row))
                        .then(|| ByteRow::Int64(source.value(source_row))));
                }
                Values::Float32(source) => {
                    return Ok((!source.is_null(source_row))
                        .then(|| ByteRow::Float32(source.value(source_row))));
                }
                Values::Float64(source) => {
                    return Ok((!source.is_null(source_row))
                        .then(|| ByteRow::Float64(source.value(source_row))));
                }
            };
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        let replacement = match &self.secondary {
            None => Replacement::Default,
            Some(Secondary::Key(argument, source)) => {
                let row = argument.value_row(ordinal, row);
                return Ok(source
                    .value(row)
                    .map_err(KernelFailure::from_domain)?
                    .map(|key| ByteRow::Keyed { bytes, key }));
            }
            Some(Secondary::Replacement(argument, values)) => {
                let row = argument.value_row(ordinal, row);
                match values {
                    Values::Bytes(source) => {
                        let Some(bytes) = source.value(row).map_err(KernelFailure::from_domain)?
                        else {
                            return Ok(None);
                        };
                        let text = std::str::from_utf8(bytes).map_err(|_| {
                            internal("byte operation replacement is not admitted UTF-8")
                        })?;
                        Replacement::Text(text)
                    }
                    Values::Int64(code) if code.is_null(row) => return Ok(None),
                    Values::Int64(code) => Replacement::CodePoint(code.value(row)),
                    _ => return Err(internal("unexpected UTF-8 replacement carrier")),
                }
            }
        };
        Ok(Some(ByteRow::Bytes(bytes, replacement)))
    }

    fn bytes(&self, ordinal: usize, row: usize) -> Result<Option<&'a [u8]>, KernelFailure> {
        match self.value(ordinal, row)? {
            Some(ByteRow::Bytes(bytes, _)) => Ok(Some(bytes)),
            None => Ok(None),
            Some(_) => Err(internal("word decoding requires a binary carrier")),
        }
    }
}

fn measure(
    operation: ByteOperation,
    row: ByteRow<'_>,
    char_width: Option<usize>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Result<usize, &'static str>, KernelFailure> {
    use ByteOperation as Op;
    let result = match (operation, row) {
        (Op::ToBigEndian32, ByteRow::Int32(_)) | (Op::ToIeee75432, ByteRow::Float32(_)) => 4,
        (Op::ToBigEndian64, ByteRow::Int64(_)) | (Op::ToIeee75464, ByteRow::Float64(_)) => 8,
        (Op::SpookyHash32, _) => 4,
        (Op::SpookyHash64 | Op::XxHash64, _) => 8,
        (Op::Md5 | Op::HmacMd5 | Op::Murmur3, _) => 16,
        (Op::Sha1 | Op::HmacSha1, _) => 20,
        (Op::Sha256 | Op::HmacSha256, _) => 32,
        (Op::Sha512 | Op::HmacSha512, _) => 64,
        (Op::ToUtf8, ByteRow::Bytes(bytes, _)) if char_width.is_none() => bytes.len(),
        (Op::ToHex, ByteRow::Bytes(bytes, _)) => Format::Hex.output_len(bytes)?,
        (Op::ToBase32, ByteRow::Bytes(bytes, _)) => Format::Base32.output_len(bytes)?,
        (Op::ToBase64, ByteRow::Bytes(bytes, _)) => {
            Format::Base64(Base64Alphabet::Standard).output_len(bytes)?
        }
        (Op::ToBase64Url, ByteRow::Bytes(bytes, _)) => {
            Format::Base64(Base64Alphabet::Url).output_len(bytes)?
        }
        _ => {
            let mut length = 0;
            if let Err(message) = visit(operation, row, char_width, work, |chunk| {
                length = add(length, chunk.len())?;
                Ok(())
            })? {
                return Ok(Err(message));
            }
            length
        }
    };
    Ok(Ok(result))
}

fn visit(
    operation: ByteOperation,
    row: ByteRow<'_>,
    char_width: Option<usize>,
    work: &mut EvaluationCheckpoints<'_>,
    mut emit: impl FnMut(&[u8]) -> Result<(), KernelFailure>,
) -> Result<Result<(), &'static str>, KernelFailure> {
    use ByteOperation as Op;
    let (bytes, replacement) = match (operation, row) {
        (_, ByteRow::Bytes(bytes, replacement)) => (bytes, replacement),
        (_, ByteRow::Keyed { bytes, key }) => {
            let mut observe = |event| observe_digest_work(work, event);
            match operation {
                Op::HmacMd5 => emit(&hmac_bytes::<Md5>(bytes, key, &mut observe)?)?,
                Op::HmacSha1 => emit(&hmac_bytes::<Sha1>(bytes, key, &mut observe)?)?,
                Op::HmacSha256 => emit(&hmac_bytes::<Sha256>(bytes, key, &mut observe)?)?,
                Op::HmacSha512 => emit(&hmac_bytes::<Sha512>(bytes, key, &mut observe)?)?,
                _ => return Err(internal("unexpected key for unary byte operation")),
            }
            return Ok(Ok(()));
        }
        (Op::ToBigEndian32, ByteRow::Int32(value)) => {
            emit(&value.to_be_bytes())?;
            return Ok(Ok(()));
        }
        (Op::ToBigEndian64, ByteRow::Int64(value)) => {
            emit(&value.to_be_bytes())?;
            return Ok(Ok(()));
        }
        (Op::ToIeee75432, ByteRow::Float32(value)) => {
            emit(&value.to_bits().to_be_bytes())?;
            return Ok(Ok(()));
        }
        (Op::ToIeee75464, ByteRow::Float64(value)) => {
            let bits = if value.is_nan() {
                // Java doubleToLongBits canonicalizes every NaN.
                0x7ff8_0000_0000_0000
            } else {
                value.to_bits()
            };
            emit(&bits.to_be_bytes())?;
            return Ok(Ok(()));
        }
        _ => return Err(internal("unexpected numeric byte operation input")),
    };
    match operation {
        Op::ToUtf8 => {
            for chunk in bytes.chunks(256) {
                for _ in chunk {
                    work.step()?;
                }
                emit(chunk)?;
            }
            if let Some(width) = char_width {
                let mut points = 0usize;
                for &byte in bytes {
                    points += usize::from(byte & 0xc0 != 0x80);
                    work.step()?;
                }
                let padding = width
                    .checked_sub(points)
                    .ok_or_else(|| internal("CHAR input exceeds its frozen width"))?;
                for _ in 0..padding {
                    emit(b" ")?;
                    work.step()?;
                }
            }
        }
        Op::FromUtf8 => {
            let mut encoded = [0u8; 4];
            let replacement = match replacement {
                Replacement::Default => Some("\u{fffd}".as_bytes()),
                Replacement::Text(text) if text.chars().take(2).count() <= 1 => {
                    Some(text.as_bytes())
                }
                Replacement::Text(_) => {
                    return Ok(Err("Replacement must be empty or a single character"));
                }
                Replacement::CodePoint(code) => {
                    // Trino validates the BIGINT upper bound and the Java
                    // int surrogate range before narrowing to a code point.
                    let narrowed = code as u32;
                    if code > 0x10ffff || (0xd800..=0xdfff).contains(&narrowed) {
                        return Ok(Err("Invalid UTF-8 replacement code point"));
                    }
                    char::from_u32(narrowed).map(|ch| ch.encode_utf8(&mut encoded).as_bytes())
                }
            };
            if !visit_utf8(bytes, replacement, work, emit)? {
                // A narrowed, otherwise unvalidated Java int fails only
                // when used to replace an invalid sequence. Trino exposes
                // this SDK failure outside the maskable row-error channel.
                return Err(internal("Invalid UTF-8 replacement code point"));
            }
        }
        Op::ToHex => Format::Hex.write(bytes, work, emit)?,
        Op::ToBase32 => Format::Base32.write(bytes, work, emit)?,
        Op::ToBase64 => Format::Base64(Base64Alphabet::Standard).write(bytes, work, emit)?,
        Op::ToBase64Url => Format::Base64(Base64Alphabet::Url).write(bytes, work, emit)?,
        Op::FromHex => {
            if !super::hex(bytes, work, |byte| emit(&[byte]))? {
                return Ok(Err("Invalid hexadecimal input"));
            }
        }
        Op::FromBase32 => {
            if !super::base32(bytes, work, |byte| emit(&[byte]))? {
                return Ok(Err("Invalid Base32 input"));
            }
        }
        Op::FromBase64 | Op::FromBase64Url => {
            let (alphabet, error) = match operation {
                Op::FromBase64 => (Base64Alphabet::Standard, "Invalid Base64 input"),
                _ => (Base64Alphabet::Url, "Invalid URL-safe Base64 input"),
            };
            if !super::base64(bytes, alphabet, work, |byte| emit(&[byte]))? {
                return Ok(Err(error));
            }
        }
        Op::Md5
        | Op::Sha1
        | Op::Sha256
        | Op::Sha512
        | Op::Murmur3
        | Op::SpookyHash32
        | Op::SpookyHash64
        | Op::XxHash64 => {
            let mut observe = |event| observe_digest_work(work, event);
            match operation {
                Op::Md5 => emit(&digest_bytes::<Md5, _>(bytes, &mut observe)?)?,
                Op::Sha1 => emit(&digest_bytes::<Sha1, _>(bytes, &mut observe)?)?,
                Op::Sha256 => emit(&digest_bytes::<Sha256, _>(bytes, &mut observe)?)?,
                Op::Sha512 => emit(&digest_bytes::<Sha512, _>(bytes, &mut observe)?)?,
                Op::Murmur3 => emit(&murmur3_bytes(bytes, &mut observe)?)?,
                Op::SpookyHash32 => {
                    emit(&(spooky_hash64(bytes, &mut observe)? as u32).to_be_bytes())?
                }
                Op::SpookyHash64 => emit(&spooky_hash64(bytes, &mut observe)?.to_be_bytes())?,
                Op::XxHash64 => emit(&xxhash64_bytes(bytes, &mut observe)?)?,
                _ => unreachable!("checked byte digest operation"),
            }
        }
        Op::HmacMd5 | Op::HmacSha1 | Op::HmacSha256 | Op::HmacSha512 => {
            return Err(internal("HMAC byte operation requires a key"));
        }
        Op::ToBigEndian32
        | Op::ToBigEndian64
        | Op::FromBigEndian32
        | Op::FromBigEndian64
        | Op::ToIeee75432
        | Op::ToIeee75464
        | Op::FromIeee75432
        | Op::FromIeee75464
        | Op::Crc32 => return Err(internal("unexpected numeric byte recipe")),
    }
    Ok(Ok(()))
}

fn observe_digest_work(
    work: &mut EvaluationCheckpoints<'_>,
    event: Observation,
) -> Result<(), KernelFailure> {
    match event {
        Observation::Step => work.step(),
        Observation::OpaqueBoundary => work.flush(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Control {
        polls: AtomicUsize,
        stop_at: Option<usize>,
    }

    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            assert!(units <= crate::MAX_UNOBSERVED_KERNEL_WORK);
            if self.stop_at == Some(self.polls.fetch_add(1, Ordering::Relaxed)) {
                Err(KernelFailure::Cancelled)
            } else {
                Ok(())
            }
        }

        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("byte operations do not wait")
        }
    }

    fn apply(
        operation: ByteOperation,
        row: ByteRow<'_>,
        char_width: Option<usize>,
    ) -> Result<Vec<u8>, &'static str> {
        let control = Control {
            polls: AtomicUsize::new(0),
            stop_at: None,
        };
        let mut work = EvaluationCheckpoints::new(&control);
        let measured = measure(operation, row, char_width, &mut work).unwrap();
        let mut output = Vec::new();
        let emitted = visit(operation, row, char_width, &mut work, |chunk| {
            output.extend_from_slice(chunk);
            Ok(())
        })
        .unwrap();
        work.finish().unwrap();
        assert_eq!(measured, emitted.map(|()| output.len()));
        emitted.map(|()| output)
    }

    fn bytes(input: &[u8]) -> ByteRow<'_> {
        ByteRow::Bytes(input, Replacement::Default)
    }

    #[test]
    fn big_endian_binary_is_exact_twos_complement() {
        for (number, expected) in [
            (0, "0000000000000000"),
            (26, "000000000000001A"),
            (-1, "FFFFFFFFFFFFFFFF"),
            (i64::MIN, "8000000000000000"),
            (i64::MAX, "7FFFFFFFFFFFFFFF"),
        ] {
            let result = apply(ByteOperation::ToBigEndian64, ByteRow::Int64(number), None).unwrap();
            assert_eq!(result.len(), 8);
            assert_eq!(hex::encode_upper(result), expected);
        }
    }

    #[test]
    fn hex_and_base64_have_binary_and_empty_results() {
        for (op, input, expected) in [
            (ByteOperation::FromHex, &b"fF00"[..], &b"\xff\x00"[..]),
            (ByteOperation::ToHex, b"\xff\x00", b"FF00"),
            (ByteOperation::FromBase64, b"/wA=", b"\xff\x00"),
            (ByteOperation::FromBase64, b"/wA", b"\xff\x00"),
            (ByteOperation::FromBase64, b"/w", b"\xff"),
            (ByteOperation::FromBase64, b"/x==", b"\xff"),
            (ByteOperation::ToBase64, b"\xff\x00", b"/wA="),
            (ByteOperation::FromHex, b"", b""),
            (ByteOperation::ToHex, b"", b""),
            (ByteOperation::FromBase64, b"", b""),
            (ByteOperation::ToBase64, b"", b""),
        ] {
            assert_eq!(apply(op, bytes(input), None).unwrap(), expected);
        }
        for invalid in [&b"F"[..], b"**", b"00\xffF"] {
            assert!(apply(ByteOperation::FromHex, bytes(invalid), None).is_err());
        }
        for invalid in [
            &b"A"[..],
            b"AA=",
            b"AA===",
            b"/w ==",
            b"YWJj====",
            b"\xff===",
        ] {
            assert!(apply(ByteOperation::FromBase64, bytes(invalid), None).is_err());
        }
        let long = [0x80u8; 385];
        let encoded = apply(ByteOperation::ToBase64, bytes(&long), None).unwrap();
        assert_eq!(
            apply(ByteOperation::FromBase64, bytes(&encoded), None).unwrap(),
            long
        );
    }

    #[test]
    fn utf8_handles_maximal_invalid_sequence_and_replacement() {
        use ByteOperation::{FromUtf8, ToUtf8};
        let invalid = b"A\xc0\xaf\xed\xa0\x80\xffB";
        for (replacement, expected) in [
            (Replacement::Default, "A���B"),
            (Replacement::Text(""), "AB"),
            (Replacement::Text("中"), "A中中中B"),
            (Replacement::CodePoint(0x1f600), "A😀😀😀B"),
        ] {
            assert_eq!(
                apply(FromUtf8, ByteRow::Bytes(invalid, replacement), None).unwrap(),
                expected.as_bytes()
            );
        }
        for replacement in [
            Replacement::Text("ab"),
            Replacement::CodePoint(0xd800),
            Replacement::CodePoint(0x110000),
        ] {
            assert!(
                apply(
                    FromUtf8,
                    ByteRow::Bytes(b"already valid", replacement),
                    None
                )
                .is_err()
            );
        }
        assert_eq!(
            apply(ToUtf8, bytes("é中".as_bytes()), Some(4)).unwrap(),
            "é中  ".as_bytes()
        );
        assert_eq!(
            apply(ToUtf8, bytes("é".as_bytes()), None).unwrap(),
            [0xc3, 0xa9]
        );
        assert_eq!(
            apply(
                FromUtf8,
                ByteRow::Bytes(b"A", Replacement::CodePoint(-1)),
                None
            )
            .unwrap(),
            b"A"
        );
        assert_eq!(
            apply(
                FromUtf8,
                ByteRow::Bytes(b"\xff", Replacement::CodePoint(-4294967231)),
                None,
            )
            .unwrap(),
            b"A"
        );
    }

    #[test]
    fn md5_and_sha2_return_raw_digest_bytes() {
        for (operation, expected) in [
            (ByteOperation::Md5, "e0e8bfafbb0689563b2fba789c97b3cc"),
            (
                ByteOperation::Sha256,
                "ea5dbf9596d187e9500f23e9a680109475341cf4e81f7e043f7d97152c10772f",
            ),
            (
                ByteOperation::Sha512,
                "823ff44c829aa3b7ca7926fb0f864f86b2a8e4ea4b4b3f2da6e25e7df5985a1eaa6bbb40460de1e6703b9405f7c0a0f3ceb20ede771d4241d55bd4b6f459f464",
            ),
        ] {
            assert_eq!(
                hex::encode(apply(operation, bytes(b"\xff\x00"), None).unwrap()),
                expected
            );
        }
    }

    #[test]
    fn noncryptographic_hashes_observe_stop_inside_one_selected_value() {
        let input = [0x80u8; 4096];
        for operation in [
            ByteOperation::Murmur3,
            ByteOperation::SpookyHash32,
            ByteOperation::SpookyHash64,
            ByteOperation::XxHash64,
        ] {
            let control = Control {
                polls: AtomicUsize::new(0),
                stop_at: Some(6),
            };
            let mut work = EvaluationCheckpoints::new(&control);
            let result = visit(operation, bytes(&input), None, &mut work, |_| {
                panic!("cancelled hash must not publish output")
            });
            assert!(
                matches!(result, Err(KernelFailure::Cancelled)),
                "{operation:?}"
            );
        }
    }

    #[test]
    fn binary_digest_observes_stop_inside_one_selected_value() {
        let control = Control {
            polls: AtomicUsize::new(0),
            stop_at: Some(3),
        };
        let mut work = EvaluationCheckpoints::new(&control);
        let input = [0x80u8; 4096];
        let result = visit(
            ByteOperation::Sha256,
            bytes(&input),
            None,
            &mut work,
            |_| panic!("cancelled digest must not publish output"),
        );
        assert!(matches!(result, Err(KernelFailure::Cancelled)));
    }
}
