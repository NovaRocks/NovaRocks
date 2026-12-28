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

//! Optional presentation of a numeric scalar. Both creation and validation
//! re-derive the F6 value from the spelling, including NUMBER rounding.
use super::frame::{PRESENTED_NUMBER, SCALAR};

use super::{
    FixedText, JsonValueError as Error, Scalar,
    build::with_scalar,
    codec::{Reader as ScalarReader, leb_size, scalar_layout, write_leb, write_scalar},
    write_scalar_text,
};
use crate::{
    KernelFailure,
    cast::array_json::{LexWork, Reader, lex_number},
};

// The 484 direct element reader counts digits, excluding the sign, decimal
// point, exponent marker/sign and the leading zero in a fraction. Other
// operations (including extraction of scalar text) do not use this limit.
const ELEMENT_DIGITS: usize = 1000;
const MAX_TOKEN: usize = ELEMENT_DIGITS + 5;
// Tag, number discriminant, scale, one-byte length, and the F6 coefficient.
const MAX_SCALAR_BYTES: usize = 7 + super::number::CAPACITY;

pub(super) fn can_present_integer(token: &str) -> bool {
    let digits = token.strip_prefix('-').unwrap_or(token).len();
    digits > crate::cast::array_json::NUMBER_PRECISION && digits <= ELEMENT_DIGITS
}

pub fn encode_element_number(
    token: &str,
    work: &mut impl super::JsonWork,
) -> Result<Vec<u8>, super::JsonError> {
    for _ in token.as_bytes().chunks(32) {
        work.step()?;
    }
    let prepared = PreparedNumber::new(token).map_err(|_| super::JsonError::InvalidText(0))?;
    let size = 1 + prepared.encoded_len();
    work.reserve_output(size)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    bytes.push(super::VERSION);
    bytes.resize(size, 0);
    prepared.write(&mut bytes[1..]);
    Ok(bytes)
}

struct BoundedLex;
impl LexWork for BoundedLex {
    fn step(&mut self) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn flush(&mut self) -> Result<(), KernelFailure> {
        Ok(())
    }
}

pub(super) struct PreparedNumber<'a> {
    token: &'a str,
    scalar: [u8; MAX_SCALAR_BYTES],
    scalar_len: usize,
    preserve: bool,
}

impl<'a> PreparedNumber<'a> {
    pub(super) fn new(token: &'a str) -> Result<Self, Error> {
        let unsigned = token.strip_prefix('-').unwrap_or(token);
        let counted = unsigned.strip_prefix("0.").unwrap_or(unsigned);
        if token.len() > MAX_TOKEN
            || counted.bytes().filter(u8::is_ascii_digit).count() > ELEMENT_DIGITS
        {
            return Err(Error::Scalar);
        }
        let mut lexer = BoundedLex;
        let mut reader = Reader {
            raw: token,
            at: 0,
            work: &mut lexer,
        };
        let extent = reader.number_token().map_err(|_| Error::Scalar)?;
        if extent.end != token.len() {
            return Err(Error::Scalar);
        }
        let number = lex_number(token, &mut lexer).map_err(|_| Error::Scalar)?;
        with_scalar(number, |number| {
            let mut scalar = [0; MAX_SCALAR_BYTES];
            let (_, size) = scalar_layout(number)?;
            if size > scalar.len() {
                return Err(Error::Scalar.into());
            }
            write_scalar(number, &mut scalar)?;
            let mut canonical = FixedText::<MAX_TOKEN>::new();
            // A finite NUMBER can expand beyond the input in plain notation.
            // In that case it necessarily needs a presentation override.
            let fits = write_scalar_text(&mut canonical, number).is_ok();
            Ok(Self {
                token,
                scalar,
                scalar_len: size,
                preserve: !fits || token != canonical.as_str(),
            })
        })
        .map_err(|_| Error::Scalar)
    }

    pub(super) fn encoded_len(&self) -> usize {
        if self.preserve {
            1 + leb_size(self.scalar_len)
                + self.scalar_len
                + leb_size(self.token.len())
                + self.token.len()
        } else {
            self.scalar_len
        }
    }

    pub(super) fn write(&self, out: &mut [u8]) -> usize {
        let scalar = &self.scalar[..self.scalar_len];
        if !self.preserve {
            out[..scalar.len()].copy_from_slice(scalar);
            return scalar.len();
        }
        out[0] = PRESENTED_NUMBER;
        let start = 1 + write_leb(&mut out[1..], scalar.len());
        let token = start + scalar.len();
        out[start..token].copy_from_slice(scalar);
        let token = token + write_leb(&mut out[token..], self.token.len());
        let end = token + self.token.len();
        out[token..end].copy_from_slice(self.token.as_bytes());
        end
    }
}

pub(super) fn read(item: &[u8]) -> Result<(Scalar<'_>, &str), Error> {
    let mut body = ScalarReader(&item[1..]);
    let scalar = body.blob()?;
    let raw = body.blob()?;
    if raw.len() > MAX_TOKEN {
        return Err(Error::Scalar);
    }
    let token = std::str::from_utf8(raw).map_err(|_| Error::Scalar)?;
    let prepared = PreparedNumber::new(token)?;
    if !prepared.preserve || scalar != &prepared.scalar[..prepared.scalar_len] || !body.0.is_empty()
    {
        return Err(Error::Scalar);
    }
    let (&tag, body) = scalar.split_first().ok_or(Error::Scalar)?;
    if tag & 0xe1 != SCALAR {
        return Err(Error::Scalar);
    }
    Ok((ScalarReader(body).scalar((tag >> 1) & 15)?, token))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json_value::{Node, Scalar, VERSION};

    #[test]
    fn legacy_json_long_number_uses_the_computed_coefficient_and_checks_its_spelling() {
        let token = format!("1{}e+000", "2".repeat(192));
        let long = "9".repeat(210);
        for raw in [token.as_str(), long.as_str(), "-0", "1e+0099"] {
            let prepared = PreparedNumber::new(raw).unwrap();
            let mut bytes = vec![0; prepared.encoded_len()];
            prepared.write(&mut bytes);
            assert_eq!(read(&bytes).unwrap().1, raw);
            let start = bytes.len() - raw.len();
            bytes[start] = b'4';
            assert!(read(&bytes).is_err());
        }
        let digits = "7".repeat(200);
        let prepared = PreparedNumber::new(&digits).unwrap();
        assert!(prepared.scalar_len > 32);
        for (prefix, count, suffix, ok) in [
            ("-", 1000, "", true),
            ("", 1001, "", false),
            ("0.", 1000, "", true),
            ("0.", 1001, "", false),
            ("", 999, ".0", true),
            ("", 1000, "e1", false),
        ] {
            let raw = format!("{prefix}{}{suffix}", "9".repeat(count));
            assert_eq!(PreparedNumber::new(&raw).is_ok(), ok);
        }
    }

    #[test]
    fn variant_projected_number_rejects_a_contradictory_token_or_layout() {
        let prepared = PreparedNumber::new("1E-8").unwrap();
        let mut bytes = vec![0; prepared.encoded_len() + 1];
        bytes[0] = VERSION;
        let count = prepared.write(&mut bytes[1..]);
        assert_eq!(bytes.len(), 1 + count);
        let node = Node::from_root(&bytes).unwrap();
        assert!(
            matches!(node.kind().unwrap(), crate::json_value::Kind::Scalar(Scalar::Double(value)) if value == 1e-8)
        );
        assert_eq!(node.number_token().unwrap(), Some("1E-8"));
        node.validate(|| Ok::<_, KernelFailure>(())).unwrap();

        let last = bytes.len() - 4;
        bytes[last] = b'2';
        let node = Node::from_root(&bytes).unwrap();
        assert_eq!(node.number_token().unwrap_err(), Error::Scalar);
        assert!(node.validate(|| Ok::<_, KernelFailure>(())).is_err());
        bytes[0] = 1;
        assert_eq!(Node::from_root(&bytes).unwrap_err(), Error::Version);
    }
}
