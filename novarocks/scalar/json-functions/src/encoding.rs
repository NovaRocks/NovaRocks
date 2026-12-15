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

use super::*;
use novarocks_functions::json_sql::{decode_text, encode_binary};

pub(super) struct Read {
    pub encoding: JsonEncoding,
    pub null_on_error: bool,
}

impl RowFunction for Read {
    type Inputs = JsonBinary;
    type Output = Json;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch [u8]>,
        writer: &mut JsonWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut guard = work.json()?;
        finish_read(
            parse_bytes(required(value)?, self.encoding, &mut guard),
            kernel_reason::JSON_INPUT_CONVERSION_ERROR,
            self.null_on_error,
            writer,
        )
    }
}

fn parse_bytes(
    value: &[u8],
    encoding: JsonEncoding,
    work: &mut impl JsonWork,
) -> Result<Vec<u8>, JsonError> {
    if encoding == JsonEncoding::Utf8 {
        match json_value::validate_utf8(value, &mut || work.step()) {
            Ok(()) => {
                // SAFETY: validation covered this entire immutable byte slice.
                let text = unsafe { std::str::from_utf8_unchecked(value) };
                return json_value::parse(text, work);
            }
            Err(ObservedError::Control(cause)) => return Err(cause.into()),
            // The input decoder replaces malformed sequences before parsing.
            Err(ObservedError::Value(_)) => {}
        }
    }
    let decoded = decode_text(value, encoding, work)?;
    json_value::parse(&decoded.text, work)
}

pub(super) struct Write(pub JsonEncoding);

impl RowFunction for Write {
    type Inputs = Json;
    type Output = Bytes;
    stateless!();

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        value: Option<&'batch [u8]>,
        writer: &mut ByteWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let mut formatted = work.json()?;
        let text = json_value::format(required(value)?, &mut formatted).map_err(format_failure)?;
        if self.0 == JsonEncoding::Utf8 {
            writer.append(text.as_bytes())?;
        } else {
            let mut encoded = work.json()?;
            let bytes = encode_binary(&text, self.0, &mut encoded)?;
            writer.append(&bytes)?;
        }
        Ok(RowResult::Value(()))
    }
}
