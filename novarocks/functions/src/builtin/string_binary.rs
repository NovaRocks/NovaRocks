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
use crate::{KernelFailure, kernel_control::internal, kernel_input::EvaluationCheckpoints};
use base64::{
    DecodeSliceError, Engine, alphabet,
    engine::{
        DecodePaddingMode,
        general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD_NO_PAD, URL_SAFE_NO_PAD},
    },
};

mod byte_operation_owner;
mod byte_operations;
mod crc32;
mod digest;
mod encoding;
mod hashes;
pub(super) use byte_operation_owner::{
    definition as byte_operation_definition, effects as byte_operation_effects,
};
pub(super) use byte_operations::ByteOperation;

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
enum Base64Alphabet {
    Standard,
    Url,
}

fn base32(
    mut text: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
    mut emit: impl FnMut(u8) -> Result<(), KernelFailure>,
) -> Result<bool, KernelFailure> {
    // Guava strips every trailing pad character before checking the length.
    while let Some((b'=', rest)) = text.split_last() {
        work.step()?;
        text = rest;
    }
    if !matches!(text.len() % 8, 0 | 2 | 4 | 5 | 7) {
        return Ok(false);
    }
    for chunk in text.chunks(8) {
        let mut bits = 0u64;
        for &byte in chunk {
            work.step()?;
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
            work.step()?;
        }
    }
    Ok(true)
}

// This is the same hex crate parser v1 called through hex::decode. The
// selected adapter bounds each opaque invocation without introducing a parser.
fn hex(
    text: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
    mut emit: impl FnMut(u8) -> Result<(), KernelFailure>,
) -> Result<bool, KernelFailure> {
    work.step()?;
    if !text.len().is_multiple_of(2) {
        return Ok(false);
    }
    let mut scratch = [0u8; 128];
    for chunk in text.chunks(256) {
        for _ in chunk {
            work.step()?;
        }
        work.flush()?;
        let result = hex::decode_to_slice(chunk, &mut scratch[..chunk.len() / 2]);
        work.flush()?;
        if result.is_err() {
            return Ok(false);
        }
        for byte in &scratch[..chunk.len() / 2] {
            emit(*byte)?;
            work.step()?;
        }
    }
    Ok(true)
}
fn base64(
    text: &[u8],
    alphabet: Base64Alphabet,
    work: &mut EvaluationCheckpoints<'_>,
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
            work.step()?;
        }
        work.flush()?;
        let decoded = if i + 1 == count {
            final_engine.decode_slice(chunk, &mut scratch)
        } else {
            nonfinal_engine.decode_slice(chunk, &mut scratch)
        };
        work.flush()?;
        let length = match decoded {
            Ok(n) => n,
            Err(DecodeSliceError::DecodeError(_)) => return Ok(false),
            Err(DecodeSliceError::OutputSliceTooSmall) => {
                return Err(internal("binary base64 fixed scratch too small"));
            }
        };
        for byte in &scratch[..length] {
            emit(*byte)?;
            work.step()?;
        }
    }
    Ok(true)
}
