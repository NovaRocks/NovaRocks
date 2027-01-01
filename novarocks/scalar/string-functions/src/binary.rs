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

use super::{MayRaise, NoRowError, Profile, Public, fixed, invalid_argument, total, varchar};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, KernelDiagnostic,
    KernelFailure, PureImplementationId, ScalarCallContract,
    authoring::{
        PureCompileControl, TypeSpec,
        row::{
            BigInt, ByteValue, ByteWord, ByteWriter, Bytes, Double, Integer, Real, RowFailure,
            RowFunction, RowResult, RowWork, Text, TextPreflight, TextValue, TextWriter,
        },
    },
    character_value::{fixed_char_padding, fixed_char_width},
};
mod crc32;
mod decoding;
mod digest;
mod encoding;
mod hashes;
mod hashing;
#[cfg(test)]
mod offset_tests;
use decoding::{Base64Alphabet, DecodeBytes, DecodeText};
use encoding::{Format, visit_utf8};
use hashing::{Digest, Hmac};

fn internal(message: &'static str) -> KernelFailure {
    KernelFailure::Internal(KernelDiagnostic::new(message))
}

fn profile(name: &'static str) -> Result<Profile, FunctionCatalogError> {
    Ok(Profile {
        name,
        implementation_id: PureImplementationId::try_new(format!(
            "builtin.scalar/{name}/trino-bytes-v1"
        ))?,
    })
}

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    use TypeSpec::{Binary, Float32, Float64, Int32, Int64, Utf8};
    let x = varchar("x");
    let utf = profile("to_utf8")?;
    utf.install(
        builder,
        Public,
        vec![
            total(utf.row(vec![x.clone()], Binary, NoRowError, ToUtf8)),
            total(utf.row(vec![fixed()], Binary, NoRowError, ToUtf8)),
        ],
    )?;
    let from = profile("from_utf8")?;
    from.install(
        builder,
        Public,
        vec![
            total(from.row(vec![Binary], Utf8, NoRowError, FromUtf8)),
            total(from.row(vec![Binary, x.clone()], Utf8, MayRaise, FromUtf8Text)),
            total(from.row(vec![Binary, Int64], Utf8, MayRaise, FromUtf8Point)),
        ],
    )?;
    let encode = profile("to_big_endian_32")?;
    encode.install(
        builder,
        Public,
        vec![total(encode.row(
            vec![Int32],
            Binary,
            NoRowError,
            EncodeInteger,
        ))],
    )?;
    let decode = profile("from_big_endian_32")?;
    decode.install(
        builder,
        Public,
        vec![total(decode.row(
            vec![Binary],
            Int32,
            MayRaise,
            DecodeInteger,
        ))],
    )?;
    let encode = profile("to_big_endian_64")?;
    encode.install(
        builder,
        Public,
        vec![total(encode.row(
            vec![Int64],
            Binary,
            NoRowError,
            EncodeBigInt,
        ))],
    )?;
    let decode = profile("from_big_endian_64")?;
    decode.install(
        builder,
        Public,
        vec![total(decode.row(
            vec![Binary],
            Int64,
            MayRaise,
            DecodeBigInt,
        ))],
    )?;
    let encode = profile("to_ieee754_32")?;
    encode.install(
        builder,
        Public,
        vec![total(encode.row(
            vec![Float32],
            Binary,
            NoRowError,
            EncodeReal,
        ))],
    )?;
    let decode = profile("from_ieee754_32")?;
    decode.install(
        builder,
        Public,
        vec![total(decode.row(
            vec![Binary],
            Float32,
            MayRaise,
            DecodeReal,
        ))],
    )?;
    let encode = profile("to_ieee754_64")?;
    encode.install(
        builder,
        Public,
        vec![total(encode.row(
            vec![Float64],
            Binary,
            NoRowError,
            EncodeDouble,
        ))],
    )?;
    let decode = profile("from_ieee754_64")?;
    decode.install(
        builder,
        Public,
        vec![total(decode.row(
            vec![Binary],
            Float64,
            MayRaise,
            DecodeDouble,
        ))],
    )?;
    for (to, from, format) in [
        ("to_hex", "from_hex", Format::Hex),
        ("to_base32", "from_base32", Format::Base32),
        (
            "to_base64",
            "from_base64",
            Format::Base64(Base64Alphabet::Standard),
        ),
        (
            "to_base64url",
            "from_base64url",
            Format::Base64(Base64Alphabet::Url),
        ),
    ] {
        let encode = profile(to)?;
        encode.install(
            builder,
            Public,
            vec![total(encode.row(vec![Binary], Utf8, NoRowError, format))],
        )?;
        let decode = profile(from)?;
        decode.install(
            builder,
            Public,
            vec![
                total(decode.row(vec![x.clone()], Binary, MayRaise, DecodeText(format))),
                total(decode.row(vec![Binary], Binary, MayRaise, DecodeBytes(format))),
            ],
        )?;
    }
    for (name, body) in [
        ("md5", Digest::Md5),
        ("sha1", Digest::Sha1),
        ("sha256", Digest::Sha256),
        ("sha512", Digest::Sha512),
        ("murmur3", Digest::Murmur3),
        ("spooky_hash_v2_32", Digest::Spooky32),
        ("spooky_hash_v2_64", Digest::Spooky64),
        ("xxhash64", Digest::XxHash64),
    ] {
        let hash = profile(name)?;
        hash.install(
            builder,
            Public,
            vec![total(hash.row(vec![Binary], Binary, NoRowError, body))],
        )?;
    }
    for (name, body) in [
        ("hmac_md5", Hmac::Md5),
        ("hmac_sha1", Hmac::Sha1),
        ("hmac_sha256", Hmac::Sha256),
        ("hmac_sha512", Hmac::Sha512),
    ] {
        let hash = profile(name)?;
        hash.install(
            builder,
            Public,
            vec![total(hash.row(vec![Binary; 2], Binary, MayRaise, body))],
        )?;
    }
    let crc = profile("crc32")?;
    crc.install(
        builder,
        Public,
        vec![total(crc.row(vec![Binary], Int64, NoRowError, Crc32))],
    )
}

struct Crc32;
impl RowFunction for Crc32 {
    type Inputs = Bytes;
    type Output = BigInt;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        value: Option<ByteValue<'batch, 'row, 'control>>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(i64::from(crc32::crc32_zlib_observed(
            value.as_bytes()?,
            work,
        )?)))
    }
}

macro_rules! word {
    ($encode:ident,$decode:ident,$ty:ty,$input:ty,$width:literal,$bytes:expr,$error:literal) => {
        struct $encode;
        impl RowFunction for $encode {
            type Inputs = $input;
            type Output = Bytes;
            type State = ();
            const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
            fn prepare(
                &self,
                _: &ScalarCallContract,
                _: FunctionBindingRequest<'_>,
                _: &dyn PureCompileControl,
            ) -> Result<(), KernelFailure> {
                Ok(())
            }
            fn measure<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                _: Option<$ty>,
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<usize>, RowFailure> {
                Ok(RowResult::Value($width))
            }
            fn evaluate<'batch, 'row, 'control: 'row>(
                &self,
                _: &(),
                value: Option<$ty>,
                out: &mut ByteWriter<'row, 'control>,
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<()>, RowFailure> {
                let Some(value) = value else {
                    return Ok(RowResult::Null);
                };
                out.append(&$bytes(value))?;
                Ok(RowResult::Value(()))
            }
        }
        struct $decode;
        impl RowFunction for $decode {
            type Inputs = ByteWord<$width>;
            type Output = $input;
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
                value: Option<Result<[u8; $width], std::array::TryFromSliceError>>,
                _: &mut (),
                _: &'row RowWork<'control>,
            ) -> Result<RowResult<$ty>, RowFailure> {
                let Some(word) = value else {
                    return Ok(RowResult::Null);
                };
                Ok(RowResult::Value(<$ty>::from_be_bytes(
                    word.map_err(|_| invalid_argument($error))?,
                )))
            }
        }
    };
}

word!(
    EncodeInteger,
    DecodeInteger,
    i32,
    Integer,
    4,
    i32::to_be_bytes,
    "Expected exactly 4 bytes for INTEGER"
);
word!(
    EncodeBigInt,
    DecodeBigInt,
    i64,
    BigInt,
    8,
    i64::to_be_bytes,
    "Expected exactly 8 bytes for BIGINT"
);
word!(
    EncodeReal,
    DecodeReal,
    f32,
    Real,
    4,
    f32::to_be_bytes,
    "Input floating-point value must be exactly 4 bytes long"
);
word!(
    EncodeDouble,
    DecodeDouble,
    f64,
    Double,
    8,
    double_bytes,
    "Input floating-point value must be exactly 8 bytes long"
);

// Java doubleToLongBits canonicalizes NaNs. The single precision overload keeps the original bits.
fn double_bytes(value: f64) -> [u8; 8] {
    if value.is_nan() {
        0x7ff8_0000_0000_0000u64.to_be_bytes()
    } else {
        value.to_be_bytes()
    }
}

impl RowFunction for Format {
    type Inputs = Bytes;
    type Output = Text;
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
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(self.output_len(input.byte_len())?))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<ByteValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let bytes = input.as_bytes()?;
        out.check_lower_bound(self.output_len(bytes.len())?)?;
        self.write(bytes, work, |chunk| {
            out.append(
                std::str::from_utf8(chunk)
                    .map_err(|_| internal("encoder emitted non-ASCII text"))?,
            )
        })?;
        Ok(RowResult::Value(()))
    }
}

fn to_utf8_padding(
    text: &TextValue<'_, '_, '_>,
    width: Option<usize>,
) -> Result<usize, KernelFailure> {
    let Some(width) = width else { return Ok(0) };
    let count = text.chars().try_fold(0usize, |n, ch| ch.map(|_| n + 1))?;
    fixed_char_padding(width, count)
}

struct ToUtf8;
impl RowFunction for ToUtf8 {
    type Inputs = Text;
    type Output = Bytes;
    type State = Option<usize>;
    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(contract
            .value_argument_types()
            .next()
            .and_then(fixed_char_width))
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        value: Option<TextValue<'batch, 'row, 'control>>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        Ok(RowResult::Value(
            value.byte_len() + to_utf8_padding(&value, *width)?,
        ))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        width: &Self::State,
        value: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut ByteWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(value) = value else {
            return Ok(RowResult::Null);
        };
        let padding = to_utf8_padding(&value, *width)?;
        out.check_lower_bound(value.byte_len() + padding)?;
        out.append(value.as_str()?.as_bytes())?;
        for _ in 0..padding {
            out.append_byte(b' ')?;
        }
        Ok(RowResult::Value(()))
    }
}

struct FromUtf8;
impl RowFunction for FromUtf8 {
    type Inputs = Bytes;
    type Output = Text;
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
        let replacement = "�";
        let mut size = 0;
        visit_utf8(input.as_bytes()?, replacement, work, |chunk| {
            size += chunk.len();
            Ok(())
        })?;
        Ok(RowResult::Value(size))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<ByteValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let replacement = "�";
        visit_utf8(input.as_bytes()?, replacement, work, |chunk| {
            out.append(chunk)
        })?;
        Ok(RowResult::Value(()))
    }
}

struct FromUtf8Text;
impl RowFunction for FromUtf8Text {
    type Inputs = (Bytes, Text);
    type Output = Text;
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
        (input, replacement): (
            Option<ByteValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(input), Some(replacement)) = (input, replacement) else {
            return Ok(RowResult::Null);
        };
        let replacement = replacement.as_str()?;
        if replacement.chars().nth(1).is_some() {
            return Err(invalid_argument(
                "Replacement must be empty or a single character",
            ));
        }
        let mut size = 0;
        visit_utf8(input.as_bytes()?, replacement, work, |chunk| {
            size += chunk.len();
            Ok(())
        })?;
        Ok(RowResult::Value(size))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (input, replacement): (
            Option<ByteValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(input), Some(replacement)) = (input, replacement) else {
            return Ok(RowResult::Null);
        };
        let replacement = replacement.as_str()?;
        if replacement.chars().nth(1).is_some() {
            return Err(invalid_argument(
                "Replacement must be empty or a single character",
            ));
        }
        visit_utf8(input.as_bytes()?, replacement, work, |chunk| {
            out.append(chunk)
        })?;
        Ok(RowResult::Value(()))
    }
}

fn replacement_point(code: i64, input: &[u8]) -> Result<char, RowFailure> {
    let invalid = || invalid_argument("Invalid replacement character");
    if code > i64::from(u32::from(char::MAX)) {
        return Err(invalid());
    }
    // Trino narrows the code to 32 bits after checking its upper bound.
    let point = code as u32;
    match char::from_u32(point) {
        Some(replacement) => Ok(replacement),
        // ASCII input never reaches the replacement, so only a surrogate is
        // rejected there.
        None if input.is_ascii() && !(0xd800..=0xdfff).contains(&point) => {
            Ok(char::REPLACEMENT_CHARACTER)
        }
        None => Err(invalid()),
    }
}

struct FromUtf8Point;
impl RowFunction for FromUtf8Point {
    type Inputs = (Bytes, BigInt);
    type Output = Text;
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
        (input, code): (Option<ByteValue<'batch, 'row, 'control>>, Option<i64>),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(input), Some(code)) = (input, code) else {
            return Ok(RowResult::Null);
        };
        let input = input.as_bytes()?;
        let mut encoded = [0; 4];
        let replacement = replacement_point(code, input)?.encode_utf8(&mut encoded);
        let mut size = 0;
        visit_utf8(input, replacement, work, |chunk| {
            size += chunk.len();
            Ok(())
        })?;
        Ok(RowResult::Value(size))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (input, code): (Option<ByteValue<'batch, 'row, 'control>>, Option<i64>),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(input), Some(code)) = (input, code) else {
            return Ok(RowResult::Null);
        };
        let input = input.as_bytes()?;
        let mut encoded = [0; 4];
        let replacement = replacement_point(code, input)?.encode_utf8(&mut encoded);
        visit_utf8(input, replacement, work, |chunk| out.append(chunk))?;
        Ok(RowResult::Value(()))
    }
}
