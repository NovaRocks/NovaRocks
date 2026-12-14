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

//! Borrow one serialized Variant and preserve the dictionary in each
//! selected child's envelope. SQL NULL handling belongs to the caller.

use std::fmt;

use crate::KernelFailure;
use novarocks_value_arrays::variant::{Envelope, Primitive, ValueKind, VariantError, VariantRef};

mod legacy;
pub(crate) use legacy::{IS_NULL, Operation, SUBSCRIPT};

pub fn is_null(bytes: &[u8]) -> Result<bool, KernelFailure> {
    let root = VariantRef::from_serialized(bytes).map_err(KernelFailure::from_domain)?;
    Ok(matches!(
        root.value().kind(),
        ValueKind::Primitive(Primitive::Null)
    ))
}

/// The header, original dictionary and child payload are written in order.
/// Reading these segments never clones a dictionary or allocates an output.
pub struct Child<'a>(Envelope<'a>);

impl Child<'_> {
    pub fn len(&self) -> usize {
        // Envelope construction checked the sum and its prefix representation.
        self.segments().map(<[u8]>::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn segments(&self) -> impl Iterator<Item = &[u8]> {
        self.0.segments().into_iter()
    }
}

#[derive(Debug)]
pub enum AccessError {
    Outer(KernelFailure),
    Subscript(SubscriptError),
}

impl From<KernelFailure> for AccessError {
    fn from(value: KernelFailure) -> Self {
        Self::Outer(value)
    }
}

/// Missing object fields yield SQL NULL. A present Variant null retains
/// its own envelope. Array subscripts are one-based and report row errors.
pub fn subscript<'a>(
    bytes: &'a [u8],
    key: Key<'_>,
    observe: impl FnMut(usize) -> Result<(), KernelFailure>,
) -> Result<Option<Child<'a>>, AccessError> {
    let root = VariantRef::from_serialized(bytes)?;
    lookup(root, key, observe)?
        .map(|child| child.envelope().map(Child).map_err(Into::into))
        .transpose()
}

pub enum Key<'a> {
    Index(i64),
    Field(&'a str),
}

impl From<VariantError> for AccessError {
    fn from(value: VariantError) -> Self {
        Self::Outer(KernelFailure::from_domain(value))
    }
}

fn lookup<'a>(
    root: VariantRef<'a>,
    key: Key<'_>,
    mut observe: impl FnMut(usize) -> Result<(), KernelFailure>,
) -> Result<Option<VariantRef<'a>>, AccessError> {
    match key {
        Key::Index(index) => {
            let ValueKind::Array(array) = root.value().kind() else {
                return Err(AccessError::Subscript(SubscriptError::ExpectedArray(
                    value_name(root.value().kind()),
                )));
            };
            if index == 0 {
                return Err(AccessError::Subscript(SubscriptError::Zero));
            }
            if index < 0 {
                return Err(AccessError::Subscript(SubscriptError::Negative(index)));
            }
            if index as u64 > array.len() as u64 {
                return Err(AccessError::Subscript(SubscriptError::OutOfBounds {
                    index,
                    len: array.len(),
                }));
            }
            observe(1)?;
            root.element(index as usize - 1).map_err(Into::into)
        }
        Key::Field(key) => {
            if !matches!(root.value().kind(), ValueKind::Object(_)) {
                return Err(AccessError::Subscript(SubscriptError::ExpectedObject(
                    value_name(root.value().kind()),
                )));
            }
            root.field_observed(key, |bytes| observe(bytes).map_err(AccessError::Outer))
        }
    }
}

#[derive(Debug)]
pub enum SubscriptError {
    ExpectedArray(&'static str),
    ExpectedObject(&'static str),
    Zero,
    Negative(i64),
    OutOfBounds { index: i64, len: usize },
}

impl fmt::Display for SubscriptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExpectedArray(actual) => write!(f, "VARIANT value is {actual}, not an array"),
            Self::ExpectedObject(actual) => write!(f, "VARIANT value is {actual}, not an object"),
            Self::Zero => f.write_str("VARIANT array indices start at 1"),
            Self::Negative(index) => write!(f, "VARIANT array subscript is negative: {index}"),
            Self::OutOfBounds { index, len } => {
                write!(
                    f,
                    "VARIANT array subscript must be less than or equal to array length: {index} > {len}"
                )
            }
        }
    }
}

fn value_name(value: ValueKind<'_>) -> &'static str {
    use Primitive::*;
    match value {
        ValueKind::Object(_) => "object",
        ValueKind::Array(_) => "array",
        ValueKind::Primitive(value) => match value {
            Null => "null",
            Boolean(true) => "boolean_true",
            Boolean(false) => "boolean_false",
            Int8(_) => "int8",
            Int16(_) => "int16",
            Int32(_) => "int32",
            Int64(_) => "int64",
            Double(_) => "double",
            Decimal4(..) => "decimal4",
            Decimal8(..) => "decimal8",
            Decimal16(..) => "decimal16",
            Date(_) => "date",
            TimestampUtcMicros(_) => "timestamp_utc_micros",
            TimestampLocalMicros(_) => "timestamp_ntz_micros",
            Float(_) => "float",
            Binary(_) => "binary",
            String(_) => "string",
            TimeMicros(_) => "time_ntz_micros",
            TimestampUtcNanos(_) => "timestamp_utc_nanos",
            TimestampLocalNanos(_) => "timestamp_ntz_nanos",
            Uuid(_) => "uuid",
        },
    }
}

#[cfg(test)]
mod tests;
