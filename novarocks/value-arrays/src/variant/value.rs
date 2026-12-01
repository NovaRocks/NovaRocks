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

use std::ops::Range;

use super::{VariantError, directory_position, read_unsigned, subrange};

#[derive(Debug, Clone, Copy)]
pub enum Primitive<'a> {
    Null,
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Double(f64),
    Decimal4(i32, u8),
    Decimal8(i64, u8),
    Decimal16(i128, u8),
    Date(i32),
    TimestampUtcMicros(i64),
    TimestampLocalMicros(i64),
    Float(f32),
    Binary(&'a [u8]),
    /// UTF-8 bytes. Callers rendering incrementally can validate one segment
    /// at a time. Callers reading a whole string use `as_text`.
    String(&'a [u8]),
    TimeMicros(i64),
    TimestampUtcNanos(i64),
    TimestampLocalNanos(i64),
    Uuid([u8; 16]),
}

impl<'a> Primitive<'a> {
    pub fn as_text(self) -> Result<Option<&'a str>, VariantError> {
        match self {
            Self::String(bytes) => std::str::from_utf8(bytes)
                .map(Some)
                .map_err(VariantError::Utf8),
            _ => Ok(None),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ValueKind<'a> {
    Primitive(Primitive<'a>),
    Object(Collection<'a>),
    Array(Collection<'a>),
}

#[derive(Clone, Copy, Debug)]
pub struct Value<'a> {
    bytes: &'a [u8],
    kind: ValueKind<'a>,
}

impl<'a> Value<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, VariantError> {
        let value = Self::parse_prefix(bytes)?;
        if value.bytes.len() != bytes.len() {
            return Err(VariantError::Invalid("value has trailing bytes"));
        }
        Ok(value)
    }

    fn parse_prefix(bytes: &'a [u8]) -> Result<Self, VariantError> {
        let header = *bytes
            .first()
            .ok_or(VariantError::Invalid("missing value header"))?;
        let tag = header >> 2;
        let (length, kind) = match header & 3 {
            0 => {
                let (length, primitive) = primitive(tag, bytes)?;
                (length, ValueKind::Primitive(primitive))
            }
            1 => {
                let length = 1 + usize::from(tag);
                let text = bytes
                    .get(1..length)
                    .ok_or(VariantError::Invalid("truncated short string"))?;
                (length, ValueKind::Primitive(Primitive::String(text)))
            }
            basic => {
                let object = basic == 2;
                let collection = Collection::parse(bytes, tag, object)?;
                let kind = if object {
                    ValueKind::Object(collection)
                } else {
                    ValueKind::Array(collection)
                };
                (collection.bytes.len(), kind)
            }
        };
        Ok(Self {
            bytes: &bytes[..length],
            kind,
        })
    }

    pub fn bytes(self) -> &'a [u8] {
        self.bytes
    }

    pub fn kind(self) -> ValueKind<'a> {
        self.kind
    }
}

fn fixed<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N], VariantError> {
    bytes
        .get(offset..offset + N)
        .and_then(|field| field.try_into().ok())
        .ok_or(VariantError::Invalid("truncated primitive"))
}

fn primitive(tag: u8, bytes: &[u8]) -> Result<(usize, Primitive<'_>), VariantError> {
    use Primitive::*;
    let result = match tag {
        0 => (1, Null),
        1 => (1, Boolean(true)),
        2 => (1, Boolean(false)),
        3 => (2, Int8(i8::from_le_bytes(fixed(bytes, 1)?))),
        4 => (3, Int16(i16::from_le_bytes(fixed(bytes, 1)?))),
        5 => (5, Int32(i32::from_le_bytes(fixed(bytes, 1)?))),
        6 => (9, Int64(i64::from_le_bytes(fixed(bytes, 1)?))),
        7 => (9, Double(f64::from_le_bytes(fixed(bytes, 1)?))),
        8 => (6, Decimal4(i32::from_le_bytes(fixed(bytes, 2)?), bytes[1])),
        9 => (10, Decimal8(i64::from_le_bytes(fixed(bytes, 2)?), bytes[1])),
        10 => (
            18,
            Decimal16(i128::from_le_bytes(fixed(bytes, 2)?), bytes[1]),
        ),
        11 => (5, Date(i32::from_le_bytes(fixed(bytes, 1)?))),
        12 => (9, TimestampUtcMicros(i64::from_le_bytes(fixed(bytes, 1)?))),
        13 => (
            9,
            TimestampLocalMicros(i64::from_le_bytes(fixed(bytes, 1)?)),
        ),
        14 => (5, Float(f32::from_le_bytes(fixed(bytes, 1)?))),
        15 | 16 => {
            let width = read_unsigned(bytes, 1, 4)? as usize;
            let length = directory_position(5, width, 1)?;
            let data = bytes
                .get(5..length)
                .ok_or(VariantError::Invalid("truncated variable-width primitive"))?;
            let value = if tag == 15 {
                Binary(data)
            } else {
                String(data)
            };
            (length, value)
        }
        17 => (9, TimeMicros(i64::from_le_bytes(fixed(bytes, 1)?))),
        18 => (9, TimestampUtcNanos(i64::from_le_bytes(fixed(bytes, 1)?))),
        19 => (9, TimestampLocalNanos(i64::from_le_bytes(fixed(bytes, 1)?))),
        20 => (17, Uuid(fixed(bytes, 1)?)),
        _ => return Err(VariantError::Invalid("unknown primitive type")),
    };
    Ok(result)
}

/// A collection directory and its exact payload. Object offsets are ordered by
/// field name and can differ from the order of the encoded child values.
#[derive(Clone, Copy, Debug)]
pub struct Collection<'a> {
    bytes: &'a [u8],
    count: usize,
    ids: usize,
    offsets: usize,
    payload: usize,
    id_width: usize,
    offset_width: usize,
}

impl<'a> Collection<'a> {
    fn parse(bytes: &'a [u8], header: u8, object: bool) -> Result<Self, VariantError> {
        let offset_width = 1 + usize::from(header & 3);
        let (id_width, wide) = if object {
            (1 + usize::from((header >> 2) & 3), header & 0x10 != 0)
        } else {
            (0, header & 4 != 0)
        };
        let count_width = if wide { 4 } else { 1 };
        let count = read_unsigned(bytes, 1, count_width)? as usize;
        let ids = 1 + count_width;
        let offsets = directory_position(ids, count, id_width)?;
        let last = directory_position(offsets, count, offset_width)?;
        let payload = directory_position(last, 1, offset_width)?;
        let width = read_unsigned(bytes, last, offset_width)? as usize;
        let end = directory_position(payload, width, 1)?;
        let bytes = bytes
            .get(..end)
            .ok_or(VariantError::Invalid("truncated collection"))?;
        if (!object || count == 0) && read_unsigned(bytes, offsets, offset_width)? != 0 {
            return Err(VariantError::Invalid("invalid initial collection offset"));
        }
        Ok(Self {
            bytes,
            count,
            ids,
            offsets,
            payload,
            id_width,
            offset_width,
        })
    }

    pub fn len(self) -> usize {
        self.count
    }

    pub fn is_empty(self) -> bool {
        self.count == 0
    }

    pub fn field_id(self, index: usize) -> Result<usize, VariantError> {
        if self.id_width == 0 || index >= self.count {
            return Err(VariantError::Invalid(
                "field ID outside the object directory",
            ));
        }
        Ok(read_unsigned(self.bytes, self.ids + index * self.id_width, self.id_width)? as usize)
    }

    pub fn child_range(self, index: usize) -> Result<Option<Range<usize>>, VariantError> {
        if index >= self.count {
            return Ok(None);
        }
        let at = self.offsets + index * self.offset_width;
        let relative = read_unsigned(self.bytes, at, self.offset_width)? as usize;
        let start = directory_position(self.payload, relative, 1)?;
        let end = if self.id_width == 0 {
            let next =
                read_unsigned(self.bytes, at + self.offset_width, self.offset_width)? as usize;
            directory_position(self.payload, next, 1)?
        } else {
            let suffix = self
                .bytes
                .get(start..)
                .ok_or(VariantError::Invalid("invalid object offset"))?;
            let child = Value::parse_prefix(suffix)?;
            start + child.bytes.len()
        };
        subrange(start, end, self.bytes.len()).map(Some)
    }

    pub fn child(self, index: usize) -> Result<Option<Value<'a>>, VariantError> {
        self.child_range(index)?
            .map(|range| Value::parse(&self.bytes[range]))
            .transpose()
    }
}
