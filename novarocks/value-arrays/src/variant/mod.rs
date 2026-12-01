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

//! Borrowed Parquet Variant values and the native length-prefixed envelope.
//!
//! Header parsing is independent of the number of descendants. Each access
//! checks the requested directory entry and the extent of the selected value.

mod value;
pub use value::{Collection, Primitive, Value, ValueKind};

use std::fmt;
use std::num::NonZeroU16;
use std::ops::Range;

use novarocks_failure_contract::{
    FailureClass, FailureFact, FailureProjection, FailureReason, OuterFailureProjection,
    RepresentationBoundary, RepresentationFacts, RepresentationLayout, domain,
};

const PREFIX: usize = size_of::<u32>();
pub const MAX_PAYLOAD: u64 = u32::MAX as u64;
pub const EMPTY_METADATA: [u8; 3] = [1, 0, 0];

#[derive(Debug, PartialEq, Eq)]
pub enum VariantError {
    Invalid(&'static str),
    Utf8(std::str::Utf8Error),
    EnvelopeSize { required: u128 },
}

impl fmt::Display for VariantError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(detail) => write!(f, "Invalid Variant encoding: {detail}"),
            Self::Utf8(cause) => write!(f, "Variant UTF-8 decoding failed: {cause}"),
            Self::EnvelopeSize { required } => write!(
                f,
                "Variant payload requires {required} bytes, maximum {MAX_PAYLOAD}"
            ),
        }
    }
}

impl std::error::Error for VariantError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Utf8(cause) => Some(cause),
            _ => None,
        }
    }
}

impl FailureProjection for VariantError {
    fn failure_fact(&self) -> FailureFact {
        let reason =
            |code| FailureReason::new(domain::TYPE_CONTRACT, NonZeroU16::new(code).unwrap());
        match self {
            Self::Invalid(_) => FailureFact::new(FailureClass::Data, reason(60)),
            Self::Utf8(_) => FailureFact::new(FailureClass::Data, reason(63)),
            Self::EnvelopeSize { required } => {
                FailureFact::new(FailureClass::Representation, reason(64)).with_representation(
                    RepresentationFacts {
                        boundary: RepresentationBoundary::MinimumUnit,
                        layout: RepresentationLayout {
                            domain: domain::TYPE_CONTRACT,
                            code: NonZeroU16::new(2).unwrap(),
                        },
                        required: u64::try_from(*required).ok(),
                        extent_limit: Some(MAX_PAYLOAD),
                        representable_prefix: None,
                    },
                )
            }
        }
    }
}

impl OuterFailureProjection for VariantError {}

/// Measure the native envelope before reserving space for a copy.
pub fn envelope_size(metadata_len: usize, value_len: usize) -> Result<usize, VariantError> {
    let required = metadata_len as u128 + value_len as u128;
    let error = VariantError::EnvelopeSize { required };
    let payload = u32::try_from(required).map_err(|_| error)?;
    (payload as usize)
        .checked_add(PREFIX)
        .ok_or(VariantError::EnvelopeSize { required })
}

#[derive(Clone, Copy, Debug)]
pub struct Dictionary<'a> {
    bytes: &'a [u8],
    count: usize,
    width: usize,
    strings: usize,
    sorted: bool,
}

impl<'a> Dictionary<'a> {
    pub fn parse(bytes: &'a [u8]) -> Result<Self, VariantError> {
        let dictionary = Self::parse_prefix(bytes)?;
        if dictionary.bytes.len() != bytes.len() {
            return Err(VariantError::Invalid("metadata has trailing bytes"));
        }
        Ok(dictionary)
    }

    fn parse_prefix(bytes: &'a [u8]) -> Result<Self, VariantError> {
        let header = *bytes
            .first()
            .ok_or(VariantError::Invalid("missing metadata header"))?;
        if header & 0x0f != 1 {
            return Err(VariantError::Invalid("unsupported metadata version"));
        }
        let width = 1 + usize::from(header >> 6);
        let count = read_unsigned(bytes, 1, width)? as usize;
        let offsets = 1 + width;
        let last = directory_position(offsets, count, width)?;
        let strings = directory_position(last, 1, width)?;
        let size = read_unsigned(bytes, last, width)? as usize;
        let end = directory_position(strings, size, 1)?;
        let bytes = bytes
            .get(..end)
            .ok_or(VariantError::Invalid("truncated dictionary"))?;
        if read_unsigned(bytes, offsets, width)? != 0 {
            return Err(VariantError::Invalid("nonzero first dictionary offset"));
        }
        Ok(Self {
            bytes,
            count,
            width,
            strings,
            sorted: header & 0x10 != 0,
        })
    }

    pub fn bytes(self) -> &'a [u8] {
        self.bytes
    }

    pub fn len(self) -> usize {
        self.count
    }

    pub fn is_empty(self) -> bool {
        self.count == 0
    }

    pub fn is_sorted(self) -> bool {
        self.sorted
    }

    pub fn key_bytes(self, index: usize) -> Result<&'a [u8], VariantError> {
        if index >= self.count {
            return Err(VariantError::Invalid(
                "field ID outside the metadata dictionary",
            ));
        }
        let at = 1 + self.width + index * self.width;
        let start = directory_position(
            self.strings,
            read_unsigned(self.bytes, at, self.width)? as usize,
            1,
        )?;
        let end = directory_position(
            self.strings,
            read_unsigned(self.bytes, at + self.width, self.width)? as usize,
            1,
        )?;
        self.bytes
            .get(start..end)
            .ok_or(VariantError::Invalid("invalid dictionary offsets"))
    }

    pub fn key(self, index: usize) -> Result<&'a str, VariantError> {
        std::str::from_utf8(self.key_bytes(index)?).map_err(VariantError::Utf8)
    }
}

/// An exact root or child, borrowing the original metadata dictionary.
#[derive(Clone, Copy, Debug)]
pub struct VariantRef<'a> {
    dictionary: Dictionary<'a>,
    value: Value<'a>,
}

impl<'a> VariantRef<'a> {
    pub fn from_serialized(bytes: &'a [u8]) -> Result<Self, VariantError> {
        let len = read_unsigned(bytes, 0, PREFIX)? as usize;
        let payload = bytes
            .get(PREFIX..)
            .ok_or(VariantError::Invalid("missing envelope"))?;
        if len != payload.len() {
            return Err(VariantError::Invalid(
                "envelope length does not match its payload",
            ));
        }
        let dictionary = Dictionary::parse_prefix(payload)?;
        Self::from_dictionary(dictionary, &payload[dictionary.bytes().len()..])
    }

    pub fn from_parts(metadata: &'a [u8], bytes: &'a [u8]) -> Result<Self, VariantError> {
        envelope_size(metadata.len(), bytes.len())?;
        Self::from_dictionary(Dictionary::parse(metadata)?, bytes)
    }

    pub fn from_dictionary(
        dictionary: Dictionary<'a>,
        bytes: &'a [u8],
    ) -> Result<Self, VariantError> {
        Ok(Self {
            dictionary,
            value: Value::parse(bytes)?,
        })
    }

    pub fn dictionary(self) -> Dictionary<'a> {
        self.dictionary
    }

    pub fn value(self) -> Value<'a> {
        self.value
    }

    pub fn element(self, index: usize) -> Result<Option<Self>, VariantError> {
        let ValueKind::Array(array) = self.value.kind() else {
            return Err(VariantError::Invalid("expected an array"));
        };
        array.child(index).map(|value| {
            value.map(|value| Self {
                dictionary: self.dictionary,
                value,
            })
        })
    }

    /// Search the object field directory in its lexical name order. The caller
    /// can check its Work scope before each inspected entry.
    pub fn field_observed<E: From<VariantError>>(
        self,
        key: &str,
        mut observe: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        let ValueKind::Object(object) = self.value.kind() else {
            return Err(VariantError::Invalid("expected an object").into());
        };
        let mut low = 0;
        let mut high = object.len();
        while low < high {
            let mid = low + (high - low) / 2;
            let name = self.dictionary.key_bytes(object.field_id(mid)?)?;
            observe(name.len().saturating_add(1))?;
            let name = std::str::from_utf8(name).map_err(VariantError::Utf8)?;
            match name.cmp(key) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => {
                    return Ok(object.child(mid)?.map(|value| Self {
                        dictionary: self.dictionary,
                        value,
                    }));
                }
            }
        }
        Ok(None)
    }

    /// Describe the exact envelope in emission order without allocating.
    pub fn envelope(self) -> Result<Envelope<'a>, VariantError> {
        let metadata = self.dictionary.bytes();
        let value = self.value.bytes();
        let total = envelope_size(metadata.len(), value.len())?;
        let payload = (total - PREFIX) as u32;
        Ok(Envelope {
            prefix: payload.to_le_bytes(),
            metadata,
            value,
        })
    }
}

pub struct Envelope<'a> {
    prefix: [u8; PREFIX],
    metadata: &'a [u8],
    value: &'a [u8],
}

impl Envelope<'_> {
    pub fn segments(&self) -> [&[u8]; 3] {
        [&self.prefix, self.metadata, self.value]
    }
}

pub fn read_unsigned(bytes: &[u8], at: usize, width: usize) -> Result<u32, VariantError> {
    if !(1..=4).contains(&width) {
        return Err(VariantError::Invalid("invalid encoded width"));
    }
    let end = directory_position(at, 1, width)?;
    let field = bytes
        .get(at..end)
        .ok_or(VariantError::Invalid("truncated integer field"))?;
    let mut integer = [0; 4];
    integer[..width].copy_from_slice(field);
    Ok(u32::from_le_bytes(integer))
}

fn directory_position(start: usize, entries: usize, width: usize) -> Result<usize, VariantError> {
    entries
        .checked_mul(width)
        .and_then(|n| start.checked_add(n))
        .ok_or(VariantError::Invalid("encoded offset overflow"))
}

fn subrange(start: usize, end: usize, parent: usize) -> Result<Range<usize>, VariantError> {
    if start >= end || end > parent {
        return Err(VariantError::Invalid("child outside its collection"));
    }
    Ok(start..end)
}

#[cfg(test)]
mod tests;
