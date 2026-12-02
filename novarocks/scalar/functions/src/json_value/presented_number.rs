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

//! The optional Variant numeric projection. Its bounded token is validated
//! against the semantic scalar by the same lexer used for native JSON input.

use novarocks_json_value_format::{PRESENTED_NUMBER, SCALAR};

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

// A projected Parquet Decimal16 has at most 38 digits. Java IEEE formatting
// emits at most 17 significant digits. Sign, decimal point and exponent fit
// beside either form. This limits generated numeric facts, not SQL JSON input.
const MAX_PROJECTED_TOKEN: usize = 48;
const MAX_SCALAR_BYTES: usize = 32;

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
        if token.len() > MAX_PROJECTED_TOKEN {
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
            let mut canonical = FixedText::<96>::new();
            write_scalar_text(&mut canonical, number).map_err(|_| Error::Scalar)?;
            Ok(Self {
                token,
                scalar,
                scalar_len: size,
                preserve: token != canonical.as_str(),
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
    let token = std::str::from_utf8(body.blob()?).map_err(|_| Error::Scalar)?;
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
