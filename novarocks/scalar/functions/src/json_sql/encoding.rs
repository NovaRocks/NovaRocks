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

use super::JsonEncoding;
use crate::{
    KernelFailure,
    json_value::{JsonError, JsonWork},
    kernel_control::invalid,
};

pub(crate) fn reserve_vec<T>(len: usize) -> Result<Vec<T>, KernelFailure> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(len)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(values)
}

pub(crate) fn size<T>(len: usize) -> Result<usize, KernelFailure> {
    len.checked_mul(size_of::<T>())
        .ok_or(KernelFailure::ResourceExhausted)
}

pub(crate) fn add(a: usize, b: usize) -> Result<usize, KernelFailure> {
    a.checked_add(b).ok_or(KernelFailure::ResourceExhausted)
}

pub struct ReservedText<R> {
    pub text: String,
    pub(crate) _charge: R,
}

pub fn decode_text<W: JsonWork>(
    bytes: &[u8],
    encoding: JsonEncoding,
    work: &mut W,
) -> Result<ReservedText<W::Reservation>, JsonError> {
    // SQL/JSON byte input in Trino uses JDK InputStreamReader. Malformed
    // byte sequences become replacement characters before the JSON grammar.
    let mut capacity = 0usize;
    visit_decoded_text(bytes, encoding, work, |character| {
        capacity = add(capacity, character.len_utf8())?;
        Ok(())
    })?;
    let grant = work.reserve(capacity)?;
    let mut text = String::new();
    text.try_reserve_exact(capacity)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    visit_decoded_text(bytes, encoding, work, |character| {
        text.push(character);
        Ok(())
    })?;
    Ok(ReservedText {
        text,
        _charge: grant,
    })
}

fn visit_decoded_text(
    bytes: &[u8],
    encoding: JsonEncoding,
    work: &mut impl JsonWork,
    emit: impl FnMut(char) -> Result<(), JsonError>,
) -> Result<(), JsonError> {
    match encoding {
        JsonEncoding::Utf8 => visit_jdk_utf8(bytes, work, emit),
        JsonEncoding::Utf16 => visit_jdk_utf16(bytes, work, emit),
        JsonEncoding::Utf32 => visit_jdk_utf32(bytes, work, emit),
    }
}

fn visit_jdk_utf8(
    mut bytes: &[u8],
    work: &mut impl JsonWork,
    mut emit: impl FnMut(char) -> Result<(), JsonError>,
) -> Result<(), JsonError> {
    while let Some((&lead, next)) = bytes.split_first() {
        work.step()?;
        let width = match lead {
            0xc2..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf4 => 4,
            _ => 1,
        };
        let allowed_continuation = |index: usize, value: u8| {
            matches!(value, 0x80..=0xbf)
                && (index != 0
                    || (lead != 0xe0 || value >= 0xa0)
                        && (lead != 0xf0 || value >= 0x90)
                        && (lead != 0xf4 || value < 0x90))
        };
        let length = 1 + next
            .iter()
            .take(width - 1)
            .enumerate()
            .take_while(|&(index, value)| allowed_continuation(index, *value))
            .count();
        let (character, rest) = bytes.split_at(length);
        let character = std::str::from_utf8(character)
            .ok()
            .and_then(|character| character.chars().next())
            .unwrap_or(char::REPLACEMENT_CHARACTER);
        emit(character)?;
        bytes = rest;
    }
    Ok(())
}

fn visit_jdk_utf16(
    bytes: &[u8],
    work: &mut impl JsonWork,
    mut emit: impl FnMut(char) -> Result<(), JsonError>,
) -> Result<(), JsonError> {
    let (units, trailing) = bytes.as_chunks::<2>();
    let mut units = units.iter().copied().map(u16::from_le_bytes);
    while let Some(unit) = units.next() {
        work.step()?;
        let value = match unit {
            0xd800..=0xdbff => match units.next() {
                Some(next @ 0xdc00..=0xdfff) => {
                    let high = u32::from(unit - 0xd800) << 10;
                    let low = u32::from(next - 0xdc00);
                    char::from_u32(0x10000 + high + low).expect("valid UTF-16 surrogate pair")
                }
                Some(_) => char::REPLACEMENT_CHARACTER,
                None => {
                    // At end-of-input the decoder replaces the entire
                    // incomplete surrogate sequence, including a trailing byte.
                    emit(char::REPLACEMENT_CHARACTER)?;
                    return Ok(());
                }
            },
            0xdc00..=0xdfff => char::REPLACEMENT_CHARACTER,
            _ => char::from_u32(u32::from(unit)).expect("non-surrogate UTF-16 code unit"),
        };
        emit(value)?;
    }
    if !trailing.is_empty() {
        work.step()?;
        emit(char::REPLACEMENT_CHARACTER)?;
    }
    Ok(())
}

fn visit_jdk_utf32(
    bytes: &[u8],
    work: &mut impl JsonWork,
    mut emit: impl FnMut(char) -> Result<(), JsonError>,
) -> Result<(), JsonError> {
    let bytes = bytes.strip_prefix(&[0xff, 0xfe, 0, 0]).unwrap_or(bytes);
    let (units, trailing) = bytes.as_chunks::<4>();
    let mut units = units.iter().copied().map(u32::from_le_bytes);
    let mut offset = 0;
    while let Some(unit) = units.next() {
        work.step()?;
        let value = match unit {
            0xd800..=0xdbff => match units.next() {
                Some(low @ 0xdc00..=0xdfff) => {
                    offset += 4;
                    char::from_u32(0x10000 + ((unit - 0xd800) << 10) + (low - 0xdc00))
                        .expect("valid surrogate pair decoded by JDK to UTF-16")
                }
                _ => return Err(JsonError::InvalidText(offset)),
            },
            0xdc00..=0xdfff => return Err(JsonError::InvalidText(offset)),
            _ => char::from_u32(unit).unwrap_or(char::REPLACEMENT_CHARACTER),
        };
        emit(value)?;
        offset += 4;
    }
    if !trailing.is_empty() {
        work.step()?;
        emit(char::REPLACEMENT_CHARACTER)?;
    }
    Ok(())
}

pub fn encode_binary(
    text: &str,
    encoding: JsonEncoding,
    work: &mut impl JsonWork,
) -> Result<Vec<u8>, KernelFailure> {
    match encoding {
        JsonEncoding::Utf8 => Err(invalid(
            "UTF-8 serialization must preserve its original text",
        )),
        JsonEncoding::Utf16 => {
            let mut units = 0usize;
            for character in text.chars() {
                work.step()?;
                units = add(units, character.len_utf16())?;
            }
            let bytes = size::<u16>(units)?;
            work.reserve_output(bytes)?;
            let mut result = reserve_vec(bytes)?;
            for unit in text.encode_utf16() {
                work.step()?;
                result.extend_from_slice(&unit.to_le_bytes());
            }
            Ok(result)
        }
        JsonEncoding::Utf32 => {
            let mut units = 0usize;
            for _ in text.chars() {
                work.step()?;
                units = add(units, 1)?;
            }
            let bytes = size::<u32>(units)?;
            work.reserve_output(bytes)?;
            let mut result = reserve_vec(bytes)?;
            for character in text.chars() {
                work.step()?;
                result.extend_from_slice(&u32::from(character).to_le_bytes());
            }
            Ok(result)
        }
    }
}
