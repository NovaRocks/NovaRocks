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

use crate::builtin::{json_sql::JsonEncoding, json_sql_selected::decode_text};
use crate::kernel_control::internal;
use crate::{
    KernelFailure,
    json_value::{self, JsonError, JsonWork},
};

/// The allocation cannot be borrowed without retaining its original hold.
pub struct PathBuffer<R> {
    bytes: Vec<u8>,
    _reservation: R,
}

pub(super) struct PathText<R> {
    pub(super) text: String,
    _reservation: R,
}

impl<R> PathBuffer<R> {
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl<R> AsRef<[u8]> for PathBuffer<R> {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

pub enum PathInput<'a, R> {
    Borrowed(super::PathItem<'a>),
    Parsed(PathBuffer<R>),
}

pub fn prepare_path_input<'a, W: JsonWork>(
    array: &'a dyn arrow_array::Array,
    row: usize,
    input: &novarocks_function_contract::json_path::JsonPathInput,
    work: &mut W,
) -> Result<PathInput<'a, W::Reservation>, JsonError> {
    use super::PathItem;
    use arrow_array::{
        BinaryArray, BinaryViewArray, LargeBinaryArray, StringArray, StringViewArray,
    };
    use arrow_schema::DataType;
    use novarocks_function_contract::json_path::JsonPathInputFormat;
    if row >= array.len() || array.is_null(row) || array.data_type() != input.value_type.data_type()
    {
        return Err(internal("SQL/JSON path input differs from its checked carrier").into());
    }
    let wrong_carrier = || internal("SQL/JSON input format differs from its carrier");
    let binary = || {
        let value = match array.data_type() {
            DataType::Binary => array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .map(|a| a.value(row)),
            DataType::BinaryView => array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .map(|a| a.value(row)),
            DataType::LargeBinary => array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .map(|a| a.value(row)),
            _ => None,
        };
        value.ok_or_else(wrong_carrier)
    };
    match input.format {
        JsonPathInputFormat::Native => {
            let node = json_value::Node::from_root(binary()?)?;
            Ok(PathInput::Borrowed(PathItem::Native(node)))
        }
        JsonPathInputFormat::SqlValue => {
            let scalar = crate::builtin::json_sql::read_scalar(array, &input.value_type, row)?
                .ok_or_else(|| internal("SQL/JSON path lost a checked non-NULL input"))?;
            if let novarocks_type_contract::ValueKind::BoundedCharacter(ty) =
                input.value_type.value_type().kind()
                && ty.kind() == novarocks_type_contract::CharacterKind::Char
                && let json_value::Scalar::String(text) = scalar
            {
                let mut content = text;
                while let Some(shorter) = content.strip_suffix(' ') {
                    work.step()?;
                    content = shorter;
                }
                let mut characters = 0usize;
                for _ in content.chars() {
                    work.step()?;
                    characters += 1;
                }
                let padding = (ty.length() as usize)
                    .checked_sub(characters)
                    .ok_or_else(|| internal("SQL/JSON CHAR input exceeds its declared length"))?;
                return Ok(PathInput::Borrowed(PathItem::Char {
                    text: content,
                    padding,
                }));
            }
            Ok(PathInput::Borrowed(PathItem::Scalar(scalar)))
        }
        JsonPathInputFormat::Text => {
            let text = match array.data_type() {
                DataType::Utf8 => array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .map(|a| a.value(row)),
                DataType::Utf8View => array
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .map(|a| a.value(row)),
                _ => None,
            }
            .ok_or_else(wrong_carrier)?;
            prepare_path_text(text, work).map(PathInput::Parsed)
        }
        JsonPathInputFormat::Binary(encoding) => {
            prepare_path_binary(binary()?, encoding, work).map(PathInput::Parsed)
        }
    }
}

pub(super) struct BufferWork<'a, W: JsonWork> {
    pub(super) work: &'a mut W,
    hold: Option<W::Reservation>,
}

impl<'a, W: JsonWork> BufferWork<'a, W> {
    pub(super) fn new(work: &'a mut W) -> Self {
        Self { work, hold: None }
    }

    pub(super) fn finish(
        self,
        bytes: Vec<u8>,
    ) -> Result<PathBuffer<W::Reservation>, KernelFailure> {
        Ok(PathBuffer {
            bytes,
            _reservation: self.finish_reservation()?,
        })
    }

    pub(super) fn finish_text(
        self,
        text: String,
    ) -> Result<PathText<W::Reservation>, KernelFailure> {
        Ok(PathText {
            text,
            _reservation: self.finish_reservation()?,
        })
    }

    fn finish_reservation(self) -> Result<W::Reservation, KernelFailure> {
        self.hold
            .ok_or_else(|| internal("SQL/JSON path output has no original reservation"))
    }
}

impl<W: JsonWork> JsonWork for BufferWork<'_, W> {
    type Reservation = W::Reservation;

    fn step(&mut self) -> Result<(), KernelFailure> {
        self.work.step()
    }

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        self.work.reserve(bytes)
    }

    fn reserve_output(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        if self.hold.is_some() {
            return Err(internal("SQL/JSON path buffer has already been reserved"));
        }
        self.hold = Some(self.work.reserve(bytes)?);
        Ok(())
    }
}

pub fn prepare_path_text<W: JsonWork>(
    text: &str,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, JsonError> {
    let mut output = BufferWork::new(work);
    let bytes = json_value::parse(text, &mut output)?;
    output.finish(bytes).map_err(Into::into)
}

pub fn prepare_path_binary<W: JsonWork>(
    bytes: &[u8],
    encoding: novarocks_function_contract::json_path::JsonPathEncoding,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, JsonError> {
    let encoding = binary_encoding(encoding);
    if encoding == JsonEncoding::Utf8 {
        match json_value::validate_utf8(bytes, &mut || work.step()) {
            Ok(()) => {
                // SAFETY: the bounded scan just validated the entire input.
                let text = unsafe { std::str::from_utf8_unchecked(bytes) };
                return prepare_path_text(text, work);
            }
            Err(json_value::ObservedError::Control(cause)) => return Err(cause.into()),
            Err(json_value::ObservedError::Value(_)) => {}
        }
    }
    let text = decode_text(bytes, encoding, work)?;
    prepare_path_text(&text.text, work)
}

pub(super) fn binary_encoding(
    encoding: novarocks_function_contract::json_path::JsonPathEncoding,
) -> JsonEncoding {
    use novarocks_function_contract::json_path::JsonPathEncoding::*;
    match encoding {
        Utf8 => JsonEncoding::Utf8,
        Utf16 => JsonEncoding::Utf16,
        Utf32 => JsonEncoding::Utf32,
    }
}
