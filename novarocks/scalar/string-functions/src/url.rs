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

use super::{MayRaise, NoRowError, Profile, Public, invalid_argument, total, varchar};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionCatalogError, KernelFailure,
    ScalarCallContract,
    authoring::{
        CharacterKind, CharacterWidth, PureCompileControl, TypeSpec,
        row::{
            BigInt, RowFailure, RowFunction, RowResult, RowWork, Text, TextPreflight, TextValue,
            TextWriter,
        },
    },
};
mod uri;
use uri::{TrinoUri, TrinoUrlPart};
pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    let x = varchar("x");
    let support = "string-parse-url-profile-v1";
    for (name, part) in [
        ("url_extract_protocol", TrinoUrlPart::Protocol),
        ("url_extract_host", TrinoUrlPart::Host),
        ("url_extract_path", TrinoUrlPart::Path),
        ("url_extract_query", TrinoUrlPart::Query),
        ("url_extract_fragment", TrinoUrlPart::Fragment),
    ] {
        let extract = Profile::new(name, support)?;
        extract.install(
            builder,
            Public,
            vec![extract.row(vec![x.clone()], x.clone(), NoRowError, part)],
        )?;
    }
    let port = Profile::new("url_extract_port", support)?;
    port.install(
        builder,
        Public,
        vec![port.row(vec![x.clone()], TypeSpec::Int64, NoRowError, Port)],
    )?;
    let parameter = Profile::new("url_extract_parameter", support)?;
    parameter.install(
        builder,
        Public,
        vec![parameter.row(
            vec![x.clone(), varchar("y")],
            x.clone(),
            NoRowError,
            Parameter,
        )],
    )?;
    let decode = Profile::new("url_decode", support)?;
    decode.install(
        builder,
        Public,
        vec![total(decode.row(
            vec![x.clone()],
            x.clone(),
            MayRaise,
            Decode,
        ))],
    )?;
    let encode = Profile::new("url_encode", "string-url-encode-profile-v1")?;
    encode.install(
        builder,
        Public,
        vec![total(encode.row(
            vec![x],
            TypeSpec::Character(CharacterKind::Varchar, CharacterWidth::UrlEncode("x")),
            NoRowError,
            Encode,
        ))],
    )
}

struct Port;
impl RowFunction for Port {
    type Inputs = Text;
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
        input: Option<TextValue<'batch, 'row, 'control>>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i64>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        Ok(TrinoUri::parse(input.as_str()?, work)?
            .and_then(|uri| uri.port)
            .map_or(RowResult::Null, RowResult::Value))
    }
}

impl RowFunction for TrinoUrlPart {
    type Inputs = Text;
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let text = input.as_str()?;
        let Some(uri) = TrinoUri::parse(text, work)? else {
            return Ok(RowResult::Null);
        };
        let value = uri.text(*self);
        if matches!(self, Self::Host | Self::Protocol) {
            out.borrow(input.region(super::slices::region(text, value))?)?;
        } else {
            decode(value, false, work, |ch| out.append_char(ch))?;
        }
        Ok(RowResult::Value(()))
    }
}

struct Parameter;
impl RowFunction for Parameter {
    type Inputs = (Text, Text);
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (input, key): (
            Option<TextValue<'batch, 'row, 'control>>,
            Option<TextValue<'batch, 'row, 'control>>,
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(input), Some(key)) = (input, key) else {
            return Ok(RowResult::Null);
        };
        let Some(uri) = TrinoUri::parse(input.as_str()?, work)? else {
            return Ok(RowResult::Null);
        };
        let Some(value) = uri.raw_parameter(key.as_str()?, work)? else {
            return Ok(RowResult::Null);
        };
        decode(value, true, work, |ch| out.append_char(ch))?;
        Ok(RowResult::Value(()))
    }
}

struct Decode;
impl RowFunction for Decode {
    type Inputs = Text;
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

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        decode(input.as_str()?, true, work, |ch| out.append_char(ch))?;
        Ok(RowResult::Value(()))
    }
}

fn decode(
    mut input: &str,
    form: bool,
    work: &RowWork<'_>,
    mut write: impl FnMut(char) -> Result<(), KernelFailure>,
) -> Result<(), RowFailure> {
    while let Some(ch) = input.chars().next() {
        work.charge(1)?;
        if ch == '%' {
            let (decoded, consumed) = decode_escape(input, work)?.map_err(invalid_argument)?;
            write(decoded)?;
            input = &input[consumed..];
        } else {
            write(if form && ch == '+' { ' ' } else { ch })?;
            input = &input[ch.len_utf8()..];
        }
    }
    Ok(())
}
fn plain(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'*' | b' ')
}

struct Encode;
impl RowFunction for Encode {
    type Inputs = Text;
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
        input: Option<TextValue<'batch, 'row, 'control>>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        let mut size = 0;
        for byte in input.as_str()?.bytes() {
            work.charge(1)?;
            size += if plain(byte) { 1 } else { 3 };
        }
        Ok(RowResult::Value(size))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        input: Option<TextValue<'batch, 'row, 'control>>,
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(input) = input else {
            return Ok(RowResult::Null);
        };
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        for byte in input.as_str()?.bytes() {
            work.charge(1)?;
            if plain(byte) {
                out.append_char(if byte == b' ' { '+' } else { char::from(byte) })?;
            } else {
                out.append("%")?;
                out.append_char(char::from(HEX[usize::from(byte >> 4)]))?;
                out.append_char(char::from(HEX[usize::from(byte & 15)]))?;
            }
        }
        Ok(RowResult::Value(()))
    }
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
fn decode_escape(
    input: &str,
    work: &RowWork<'_>,
) -> Result<Result<(char, usize), &'static str>, KernelFailure> {
    let mut decoded = [0; 4];
    let mut boundaries = [0; 4];
    let mut length = 0;
    let mut consumed = 0;
    let mut expected = 1;
    while length < expected && input[consumed..].starts_with('%') {
        work.charge(1)?;
        let mut chars = input[consumed + 1..].chars();
        let (Some(left), Some(right)) = (chars.next(), chars.next()) else {
            return Ok(Err("URLDecoder: incomplete trailing escape (%) pattern"));
        };
        if !left.is_ascii() || !right.is_ascii() {
            return Ok(Err(
                "URLDecoder: illegal hexadecimal digit in escape (%) pattern",
            ));
        }
        let (Some(high), Some(low)) = (
            hex((left as u8).to_ascii_uppercase()),
            hex((right as u8).to_ascii_uppercase()),
        ) else {
            return Ok(Err(
                "URLDecoder: illegal hexadecimal digit in escape (%) pattern",
            ));
        };
        let byte = high * 16 + low;
        if length == 0 {
            expected = match byte {
                0xc2..=0xdf => 2,
                0xe0..=0xef => 3,
                0xf0..=0xf4 => 4,
                _ => 1,
            };
        }
        consumed += 1 + left.len_utf8() + right.len_utf8();
        decoded[length] = byte;
        boundaries[length] = consumed;
        length += 1;
    }
    let text = &decoded[..length];
    match std::str::from_utf8(text) {
        Ok(value) => Ok(Ok((
            value
                .chars()
                .next()
                .expect("an escape decodes at least one byte"),
            consumed,
        ))),
        Err(error) => {
            // Java UTF-8 consumes an entire encoded surrogate, or its available
            // continuation prefix, as a single malformed sequence.
            let malformed =
                if length >= 2 && decoded[0] == 0xed && (0xa0..=0xbf).contains(&decoded[1]) {
                    if length == 3 && (0x80..=0xbf).contains(&decoded[2]) {
                        3
                    } else {
                        2
                    }
                } else {
                    error.error_len().unwrap_or(length)
                };
            Ok(Ok(('\u{fffd}', boundaries[malformed - 1])))
        }
    }
}
