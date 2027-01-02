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

//! Versioned SQL JSON values. All stored offsets and lengths are relative to
//! their enclosing item; borrowing an item does not materialize a value tree.

pub(crate) mod build;
mod codec;
pub use codec::validate_utf8;
mod number;
mod presented_number;
mod render;

pub use build::tokens::{TextScanner, Token, visit_string};
pub use build::{Input, encode, encode_extracted, encode_members, parse, parse_extracted};
pub use codec::{Container, Entries, Entry, Kind, Lookup, Node, Number, Scalar};
pub use presented_number::encode_element_number;
mod frame;
pub use frame::VERSION;
pub(crate) use number::{FixedText, number_digits, write_scalar_text};
pub use number::{
    java_double_decimal, java_double_text, java_real_decimal, java_real_text, write_scalar_cast,
};
pub use render::{TextCursor, TextEvent, format};

use crate::KernelFailure;
use std::fmt;

pub const MAX_DEPTH: usize = 1024;

/// Convert a checked SQL NUMBER to the JSON value NUMBER item.
pub fn encode_sql_number(
    value: novarocks_scalar_types::NumberRef<'_>,
    work: &mut impl JsonWork,
) -> Result<Vec<u8>, JsonError> {
    use novarocks_scalar_types::NumberClass;

    let coefficient;
    let number = match value.class() {
        NumberClass::Finite => {
            let (negative, scale, magnitude) =
                value.finite_parts().ok_or(JsonValueError::Scalar)?;
            coefficient = number::Coefficient::from_magnitude(magnitude, negative)?;
            Number::Finite {
                scale: i32::from(scale),
                coefficient: coefficient.as_bytes(),
            }
        }
        NumberClass::NegativeInfinity => Number::NegativeInfinity,
        NumberClass::PositiveInfinity => Number::PositiveInfinity,
        NumberClass::NaN => Number::NaN,
    };
    encode(Input::Scalar(Scalar::Number(number)), work)
}

/// Errors at the JSON value boundary. External text syntax errors and
/// failures reported by the actual query owner remain separate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JsonValueError {
    Version,
    Extent,
    Tag,
    Text,
    Scalar,
    Directory,
    Depth,
}

impl From<frame::FrameError> for JsonValueError {
    fn from(error: frame::FrameError) -> Self {
        use frame::FrameError;
        match error {
            FrameError::Version => Self::Version,
            FrameError::Extent => Self::Extent,
            FrameError::Tag => Self::Tag,
            FrameError::Scalar => Self::Scalar,
        }
    }
}

impl fmt::Display for JsonValueError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::Version => "Invalid JSON value version",
            Self::Extent => "Invalid JSON value extent",
            Self::Tag => "Invalid JSON value tag",
            Self::Text => "Invalid JSON value UTF-8",
            Self::Scalar => "Invalid JSON value scalar",
            Self::Directory => "Invalid JSON value directory",
            Self::Depth => "JSON nesting depth exceeds 1024",
        })
    }
}

impl std::error::Error for JsonValueError {}

impl novarocks_failure_types::FailureProjection for JsonValueError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::KERNEL, std::num::NonZeroU16::new(421).unwrap()),
        )
    }
}

impl novarocks_failure_types::OuterFailureProjection for JsonValueError {}

#[derive(Debug)]
pub enum ObservedError<E> {
    Value(JsonValueError),
    Control(E),
}

impl<E> From<JsonValueError> for ObservedError<E> {
    fn from(value: JsonValueError) -> Self {
        Self::Value(value)
    }
}

impl<E: fmt::Display> fmt::Display for ObservedError<E> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Value(error) => error.fmt(out),
            Self::Control(error) => error.fmt(out),
        }
    }
}

#[derive(Debug)]
pub enum JsonError {
    InvalidText(usize),
    Value(JsonValueError),
    Depth,
    Host(KernelFailure),
}

impl fmt::Display for JsonError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidText(offset) => write!(out, "Invalid JSON text at byte {offset}"),
            Self::Value(error) => error.fmt(out),
            Self::Depth => JsonValueError::Depth.fmt(out),
            Self::Host(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for JsonError {}

impl From<JsonValueError> for JsonError {
    fn from(error: JsonValueError) -> Self {
        Self::Value(error)
    }
}

impl From<KernelFailure> for JsonError {
    fn from(error: KernelFailure) -> Self {
        Self::Host(error)
    }
}

/// The caller supplies the original work control and memory custody. Scratch
/// reservations follow the actual allocations; output reservations belong to
/// the caller through adoption or the last alias of the returned allocation.
pub trait JsonWork {
    type Reservation;

    fn step(&mut self) -> Result<(), KernelFailure>;

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure>;

    fn reserve_output(&mut self, bytes: usize) -> Result<(), KernelFailure>;
}

/// JSON path hosts can return materialized strings through a pure scalar parser.
pub trait JsonScalarWork: JsonWork {
    fn advance(&mut self, bytes: usize) -> Result<(), KernelFailure>;
    fn flush(&mut self) -> Result<(), KernelFailure>;

    fn parse_text<T>(
        &mut self,
        text: &str,
        parse: impl FnOnce(&str) -> T,
    ) -> Result<T, KernelFailure> {
        self.advance(text.len())?;
        self.flush()?;
        let value = parse(text);
        self.flush()?;
        Ok(value)
    }
}

pub(crate) struct Scratch<T, R> {
    values: Vec<T>,
    grant: Option<R>,
}

impl<T, R> Scratch<T, R> {
    pub(crate) fn new() -> Self {
        Self {
            values: Vec::new(),
            grant: None,
        }
    }

    pub(crate) fn push(
        &mut self,
        value: T,
        work: &mut impl JsonWork<Reservation = R>,
    ) -> Result<(), KernelFailure> {
        if self.values.len() == self.values.capacity() {
            let capacity = self.values.capacity().saturating_mul(2).max(4);
            let bytes = capacity
                .checked_mul(size_of::<T>())
                .ok_or(KernelFailure::ResourceExhausted)?;
            let grant = work.reserve(bytes)?;
            let mut replacement = Vec::new();
            replacement
                .try_reserve_exact(capacity)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            {
                let mut previously_allocated = self.values.drain(..);
                while !previously_allocated.as_slice().is_empty() {
                    work.step()?;
                    replacement.extend(previously_allocated.by_ref().take(256));
                }
            }
            self.values = replacement;
            self.grant = Some(grant);
        }
        self.values.push(value);
        Ok(())
    }

    pub(crate) fn pop(&mut self) -> Option<T> {
        self.values.pop()
    }
}

impl<T, R> std::ops::Deref for Scratch<T, R> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl<T, R> std::ops::DerefMut for Scratch<T, R> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.values
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use crate::testkit::json_array as test_array;
