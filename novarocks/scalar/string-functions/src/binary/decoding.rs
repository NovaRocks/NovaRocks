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

//! Selected byte operations and bounded decoders.
use super::internal;
use base64::{
    DecodeSliceError, Engine, alphabet,
    engine::{
        DecodePaddingMode,
        general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD_NO_PAD, URL_SAFE_NO_PAD},
    },
};
use novarocks_functions::{KernelFailure, authoring::row::RowWork};

// Java's basic decoder accepts omitted final padding and nonzero unused bits.
// Nonfinal quads cannot contain padding in either decoder.
const BASE64_FINAL_QUAD_CONFIG: GeneralPurposeConfig = GeneralPurposeConfig::new()
    .with_decode_allow_trailing_bits(true)
    .with_decode_padding_mode(DecodePaddingMode::Indifferent);
const BASE64_STANDARD_FINAL_QUAD: GeneralPurpose =
    GeneralPurpose::new(&alphabet::STANDARD, BASE64_FINAL_QUAD_CONFIG);
const BASE64_URL_FINAL_QUAD: GeneralPurpose =
    GeneralPurpose::new(&alphabet::URL_SAFE, BASE64_FINAL_QUAD_CONFIG);

#[derive(Clone, Copy)]
pub(super) enum Base64Alphabet {
    Standard,
    Url,
}

fn base32(
    mut text: &[u8],
    work: &RowWork<'_>,
    mut emit: impl FnMut(u8) -> Result<(), KernelFailure>,
) -> Result<bool, KernelFailure> {
    // Guava strips every trailing pad character before checking the length.
    while let Some((b'=', rest)) = text.split_last() {
        work.charge(1)?;
        text = rest;
    }
    if !matches!(text.len() % 8, 0 | 2 | 4 | 5 | 7) {
        return Ok(false);
    }
    for chunk in text.chunks(8) {
        let mut bits = 0u64;
        for &byte in chunk {
            work.charge(1)?;
            let value = match byte {
                b'A'..=b'Z' => byte - b'A',
                b'2'..=b'7' => byte - b'2' + 26,
                _ => return Ok(false),
            };
            bits = (bits << 5) | u64::from(value);
        }
        let bit_count = chunk.len() * 5;
        // Guava ignores unused bits in the final base32 digit.
        let decoded = (bits >> (bit_count % 8)).to_be_bytes();
        for &byte in &decoded[decoded.len() - bit_count / 8..] {
            emit(byte)?;
            work.charge(1)?;
        }
    }
    Ok(true)
}

// This is the same hex crate parser v1 called through hex::decode. The
// selected adapter bounds each opaque invocation without introducing a parser.
fn hex(
    text: &[u8],
    work: &RowWork<'_>,
    mut emit: impl FnMut(u8) -> Result<(), KernelFailure>,
) -> Result<bool, KernelFailure> {
    work.charge(1)?;
    if !text.len().is_multiple_of(2) {
        return Ok(false);
    }
    let mut scratch = [0u8; 128];
    for chunk in text.chunks(256) {
        for _ in chunk {
            work.charge(1)?;
        }
        let result =
            work.opaque(|| hex::decode_to_slice(chunk, &mut scratch[..chunk.len() / 2]))?;
        if result.is_err() {
            return Ok(false);
        }
        for byte in &scratch[..chunk.len() / 2] {
            emit(*byte)?;
            work.charge(1)?;
        }
    }
    Ok(true)
}
fn base64(
    text: &[u8],
    alphabet: Base64Alphabet,
    work: &RowWork<'_>,
    mut emit: impl FnMut(u8) -> Result<(), KernelFailure>,
) -> Result<bool, KernelFailure> {
    // Explicit padding requires a full final quad. Java also accepts an
    // unpadded final group, with either alphabet.
    if text.last() == Some(&b'=') && !text.len().is_multiple_of(4) {
        return Ok(false);
    }
    let (nonfinal_engine, final_engine) = match alphabet {
        Base64Alphabet::Standard => (&STANDARD_NO_PAD, &BASE64_STANDARD_FINAL_QUAD),
        Base64Alphabet::Url => (&URL_SAFE_NO_PAD, &BASE64_URL_FINAL_QUAD),
    };
    let mut scratch = [0u8; 192];
    let chunks = text.chunks(256);
    let count = chunks.len();
    for (i, chunk) in chunks.enumerate() {
        for _ in chunk {
            work.charge(1)?;
        }
        let decoded = work.opaque(|| {
            if i + 1 == count {
                final_engine.decode_slice(chunk, &mut scratch)
            } else {
                nonfinal_engine.decode_slice(chunk, &mut scratch)
            }
        })?;
        let length = match decoded {
            Ok(n) => n,
            Err(DecodeSliceError::DecodeError(_)) => return Ok(false),
            Err(DecodeSliceError::OutputSliceTooSmall) => {
                return Err(internal("binary base64 fixed scratch too small"));
            }
        };
        for byte in &scratch[..length] {
            emit(*byte)?;
            work.charge(1)?;
        }
    }
    Ok(true)
}

use super::{Format, invalid_argument};
use novarocks_functions::{
    FunctionBindingRequest, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{
            ByteValue, ByteWriter, Bytes, RowFailure, RowFunction, RowResult, Text, TextPreflight,
            TextValue,
        },
    },
};

pub(super) struct DecodeText(pub(super) Format);
pub(super) struct DecodeBytes(pub(super) Format);

impl Format {
    fn decode(
        self,
        bytes: &[u8],
        work: &RowWork<'_>,
        emit: impl FnMut(u8) -> Result<(), KernelFailure>,
    ) -> Result<(), RowFailure> {
        let (valid, message) = match self {
            Self::Hex => (hex(bytes, work, emit)?, "Invalid hexadecimal input"),
            Self::Base32 => (base32(bytes, work, emit)?, "Invalid Base32 input"),
            Self::Base64(Base64Alphabet::Standard) => (
                base64(bytes, Base64Alphabet::Standard, work, emit)?,
                "Invalid Base64 input",
            ),
            Self::Base64(Base64Alphabet::Url) => (
                base64(bytes, Base64Alphabet::Url, work, emit)?,
                "Invalid URL-safe Base64 input",
            ),
        };
        if !valid {
            return Err(invalid_argument(message));
        }
        Ok(())
    }

    fn decoded_len(self, bytes: &[u8], work: &RowWork<'_>) -> Result<usize, RowFailure> {
        let mut len = 0;
        self.decode(bytes, work, |_| {
            len += 1;
            Ok(())
        })?;
        Ok(len)
    }

    fn write_decoded(
        self,
        bytes: &[u8],
        work: &RowWork<'_>,
        out: &mut ByteWriter<'_, '_>,
    ) -> Result<RowResult<()>, RowFailure> {
        // Offset outputs already validated every selected value. A View must
        // validate a late invalid group before growing this row's payload.
        if out.is_view() {
            out.check_lower_bound(self.decoded_len(bytes, work)?)?;
        }
        self.decode(bytes, work, |byte| out.append_byte(byte))?;
        Ok(RowResult::Value(()))
    }
}

impl RowFunction for DecodeText {
    type Inputs = Text;
    type Output = Bytes;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<TextValue<'batch, 'row, 'control>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(
            self.0.decoded_len(input.as_str()?.as_bytes(), work)?,
        ))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut ByteWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        self.0.write_decoded(input.as_str()?.as_bytes(), work, out)
    }
}

impl RowFunction for DecodeBytes {
    type Inputs = Bytes;
    type Output = Bytes;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<ByteValue<'batch, 'row, 'control>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(
            self.0.decoded_len(input.as_bytes()?, work)?,
        ))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<ByteValue<'batch, 'row, 'control>>,
        out: &mut ByteWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        self.0.write_decoded(input.as_bytes()?, work, out)
    }
}
