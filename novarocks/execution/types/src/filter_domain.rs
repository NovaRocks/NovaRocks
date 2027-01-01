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

//! Canonical membership values shared by filter contributions and scan feedback.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;

use arrow_schema::{DataType, TimeUnit};
use novarocks_scalar_types::LARGEINT_BYTE_WIDTH;
use sha2::{Digest, Sha256};

pub const FINGERPRINT_VERSION_TAG: &[u8] = b"novarocks.runtime-filter.value-domain-delta.v1";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContributionCodecError {
    Malformed,
    Truncated,
    UnknownVersion,
    UnknownKind,
    InvalidFlags,
    KindMismatch,
    SchemaMismatch,
    LengthOverflow,
    ArithmeticOverflow,
    TrailingBytes,
    NonCanonicalPayload,
    EncodedSizeExceeded,
    ResourceLimit,
}
impl fmt::Display for ContributionCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid runtime filter contribution: {self:?}")
    }
}
impl Error for ContributionCodecError {}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContributionSizeError {
    LengthExceedsCanonicalRange,
    SizeOverflow,
}
impl fmt::Display for ContributionSizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "canonical contribution size error: {self:?}")
    }
}
impl Error for ContributionSizeError {}
impl From<ContributionSizeError> for ContributionCodecError {
    fn from(source: ContributionSizeError) -> Self {
        match source {
            ContributionSizeError::LengthExceedsCanonicalRange => Self::LengthOverflow,
            ContributionSizeError::SizeOverflow => Self::ArithmeticOverflow,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalF32(u32);
impl CanonicalF32 {
    pub fn new(value: f32) -> Self {
        Self(if value == 0.0 {
            0
        } else if value.is_nan() {
            0x7fc0_0000
        } else {
            value.to_bits()
        })
    }
    pub const fn bits(self) -> u32 {
        self.0
    }
}
impl Ord for CanonicalF32 {
    fn cmp(&self, other: &Self) -> Ordering {
        f32::from_bits(self.0).total_cmp(&f32::from_bits(other.0))
    }
}
impl PartialOrd for CanonicalF32 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalF64(u64);
impl CanonicalF64 {
    pub fn new(value: f64) -> Self {
        Self(if value == 0.0 {
            0
        } else if value.is_nan() {
            0x7ff8_0000_0000_0000
        } else {
            value.to_bits()
        })
    }
    pub const fn bits(self) -> u64 {
        self.0
    }
}
impl Ord for CanonicalF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        f64::from_bits(self.0).total_cmp(&f64::from_bits(other.0))
    }
}
impl PartialOrd for CanonicalF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MembershipValues {
    Boolean(BTreeSet<bool>),
    Int8(BTreeSet<i8>),
    Int16(BTreeSet<i16>),
    Int32(BTreeSet<i32>),
    Int64(BTreeSet<i64>),
    LargeInt(BTreeSet<i128>),
    Float32(BTreeSet<CanonicalF32>),
    Float64(BTreeSet<CanonicalF64>),
    Utf8(BTreeSet<String>),
    Date32(BTreeSet<i32>),
    Timestamp {
        unit: TimeUnit,
        timezone: Option<String>,
        values: BTreeSet<i64>,
    },
    Temporal {
        carrier_width: i32,
        values: BTreeSet<[u8; 12]>,
    },
    Decimal128 {
        precision: u8,
        scale: i8,
        values: BTreeSet<i128>,
    },
}
macro_rules! set_constructor {
    ($name:ident, $variant:ident, $ty:ty) => {
        pub fn $name(values: impl IntoIterator<Item = $ty>) -> Self {
            Self::$variant(values.into_iter().collect())
        }
    };
}
impl MembershipValues {
    set_constructor!(boolean, Boolean, bool);
    set_constructor!(int8, Int8, i8);
    set_constructor!(int16, Int16, i16);
    set_constructor!(int32, Int32, i32);
    set_constructor!(int64, Int64, i64);
    set_constructor!(large_int, LargeInt, i128);
    set_constructor!(date32, Date32, i32);
    pub fn float32(values: impl IntoIterator<Item = f32>) -> Self {
        Self::Float32(values.into_iter().map(CanonicalF32::new).collect())
    }
    pub fn float64(values: impl IntoIterator<Item = f64>) -> Self {
        Self::Float64(values.into_iter().map(CanonicalF64::new).collect())
    }
    pub fn utf8<I, S>(values: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Utf8(values.into_iter().map(Into::into).collect())
    }
    pub fn timestamp(
        unit: TimeUnit,
        timezone: Option<impl Into<String>>,
        values: impl IntoIterator<Item = i64>,
    ) -> Self {
        Self::Timestamp {
            unit,
            timezone: timezone.map(Into::into),
            values: values.into_iter().collect(),
        }
    }
    pub fn decimal128(
        precision: u8,
        scale: i8,
        values: impl IntoIterator<Item = i128>,
    ) -> Result<Self, ContributionCodecError> {
        let values = values.into_iter().collect();
        validate_decimal(precision, scale, &values)?;
        Ok(Self::Decimal128 {
            precision,
            scale,
            values,
        })
    }
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Boolean(_) => DataType::Boolean,
            Self::Int8(_) => DataType::Int8,
            Self::Int16(_) => DataType::Int16,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::LargeInt(_) => DataType::FixedSizeBinary(LARGEINT_BYTE_WIDTH),
            Self::Float32(_) => DataType::Float32,
            Self::Float64(_) => DataType::Float64,
            Self::Utf8(_) => DataType::Utf8,
            Self::Date32(_) => DataType::Date32,
            Self::Timestamp { unit, timezone, .. } => {
                DataType::Timestamp(*unit, timezone.clone().map(Into::into))
            }
            Self::Temporal { carrier_width, .. } => DataType::FixedSizeBinary(*carrier_width),
            Self::Decimal128 {
                precision, scale, ..
            } => DataType::Decimal128(*precision, *scale),
        }
    }
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Boolean(values) => values.is_empty(),
            Self::Int8(values) => values.is_empty(),
            Self::Int16(values) => values.is_empty(),
            Self::Int32(values) => values.is_empty(),
            Self::Int64(values) => values.is_empty(),
            Self::LargeInt(values) => values.is_empty(),
            Self::Float32(values) => values.is_empty(),
            Self::Float64(values) => values.is_empty(),
            Self::Utf8(values) => values.is_empty(),
            Self::Date32(values) => values.is_empty(),
            Self::Timestamp { values, .. } => values.is_empty(),
            Self::Temporal { values, .. } => values.is_empty(),
            Self::Decimal128 { values, .. } => values.is_empty(),
        }
    }
    /// Exact size of the encoded membership values for this type declaration.
    /// Counts refer to the entire distinct set. For text, supply the sum of
    /// the UTF-8 bytes without the per-key length prefixes.
    pub fn encoded_len_for_count(
        &self,
        count: usize,
        utf8_bytes: usize,
    ) -> Result<usize, ContributionSizeError> {
        let mut encoding = MembershipEncoding::Measure {
            key_count: count,
            utf8_bytes,
            size: 0,
        };
        self.encode_values(&mut encoding)?;
        let MembershipEncoding::Measure { size, .. } = encoding else {
            unreachable!("value measurement keeps the original mode");
        };
        Ok(size)
    }

    fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), ContributionSizeError> {
        self.encode_values(&mut MembershipEncoding::Write(out))
    }

    fn encode_values(
        &self,
        encoding: &mut MembershipEncoding<'_>,
    ) -> Result<(), ContributionSizeError> {
        macro_rules! fixed {
            ($tag:expr, $values:expr, $encode:expr) => {{
                encoding.raw(&[$tag])?;
                encoding.fixed($values, $encode)
            }};
        }
        match self {
            Self::Boolean(v) => fixed!(1, v, |x: &bool| [u8::from(*x)]),
            Self::Int8(v) => fixed!(2, v, |x: &i8| x.to_be_bytes()),
            Self::Int16(v) => fixed!(3, v, |x: &i16| x.to_be_bytes()),
            Self::Int32(v) => fixed!(4, v, |x: &i32| x.to_be_bytes()),
            Self::Int64(v) => fixed!(5, v, |x: &i64| x.to_be_bytes()),
            Self::LargeInt(v) => fixed!(6, v, |x: &i128| x.to_be_bytes()),
            Self::Float32(v) => fixed!(7, v, |x: &CanonicalF32| x.bits().to_be_bytes()),
            Self::Float64(v) => fixed!(8, v, |x: &CanonicalF64| x.bits().to_be_bytes()),
            Self::Utf8(v) => {
                encoding.raw(&[9])?;
                encoding.text(v)
            }
            Self::Date32(v) => fixed!(10, v, |x: &i32| x.to_be_bytes()),
            Self::Timestamp {
                unit,
                timezone,
                values,
            } => {
                encoding.raw(&[11, time_unit_tag(unit), u8::from(timezone.is_some())])?;
                if let Some(timezone) = timezone {
                    encoding.bytes(timezone.as_bytes())?;
                }
                encoding.fixed(values, |value| value.to_be_bytes())
            }
            Self::Temporal {
                carrier_width,
                values,
            } => {
                encoding.raw(&[13, *carrier_width as u8])?;
                encoding.fixed(values, |values| *values)
            }
            Self::Decimal128 {
                precision,
                scale,
                values,
            } => {
                encoding.raw(&[12, *precision, *scale as u8])?;
                encoding.fixed(values, |value| value.to_be_bytes())
            }
        }
    }
}

enum MembershipEncoding<'a> {
    Write(&'a mut Vec<u8>),
    Measure {
        key_count: usize,
        utf8_bytes: usize,
        size: usize,
    },
}

impl MembershipEncoding<'_> {
    fn add_bytes(size: &mut usize, bytes: usize) -> Result<(), ContributionSizeError> {
        *size = size
            .checked_add(bytes)
            .ok_or(ContributionSizeError::SizeOverflow)?;
        Ok(())
    }

    fn raw(&mut self, bytes: &[u8]) -> Result<(), ContributionSizeError> {
        match self {
            Self::Write(out) => {
                out.extend_from_slice(bytes);
                Ok(())
            }
            Self::Measure { size, .. } => Self::add_bytes(size, bytes.len()),
        }
    }

    fn bytes(&mut self, bytes: &[u8]) -> Result<(), ContributionSizeError> {
        self.raw(&canonical_count(bytes.len())?)?;
        self.raw(bytes)
    }

    fn key_count(&mut self, actual: usize) -> Result<usize, ContributionSizeError> {
        let count = match self {
            Self::Write(_) => actual,
            Self::Measure { key_count, .. } => *key_count,
        };
        self.raw(&canonical_count(count)?)?;
        Ok(count)
    }

    fn fixed<T, const WIDTH: usize>(
        &mut self,
        values: &BTreeSet<T>,
        encode: impl Fn(&T) -> [u8; WIDTH],
    ) -> Result<(), ContributionSizeError> {
        let count = self.key_count(values.len())?;
        match self {
            Self::Write(out) => {
                for value in values {
                    out.extend_from_slice(&encode(value));
                }
                Ok(())
            }
            Self::Measure { size, .. } => Self::add_bytes(
                size,
                count
                    .checked_mul(WIDTH)
                    .ok_or(ContributionSizeError::SizeOverflow)?,
            ),
        }
    }

    fn text(&mut self, values: &BTreeSet<String>) -> Result<(), ContributionSizeError> {
        let count = self.key_count(values.len())?;
        match self {
            Self::Write(out) => {
                for value in values {
                    push_bytes(out, value.as_bytes())?;
                }
                Ok(())
            }
            Self::Measure {
                size, utf8_bytes, ..
            } => {
                let prefixes = count
                    .checked_mul(std::mem::size_of::<u64>())
                    .ok_or(ContributionSizeError::SizeOverflow)?;
                Self::add_bytes(size, prefixes)?;
                Self::add_bytes(size, *utf8_bytes)
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValueDomainDelta {
    values: MembershipValues,
    contains_null: bool,
}
impl ValueDomainDelta {
    pub const fn new(values: MembershipValues, contains_null: bool) -> Self {
        Self {
            values,
            contains_null,
        }
    }
    pub const fn values(&self) -> &MembershipValues {
        &self.values
    }
    pub const fn contains_null(&self) -> bool {
        self.contains_null
    }
    pub fn into_parts(self) -> (MembershipValues, bool) {
        (self.values, self.contains_null)
    }
    pub fn data_type(&self) -> DataType {
        self.values.data_type()
    }
    pub fn matches_data_type(&self, expected: &DataType) -> bool {
        self.data_type() == *expected
    }
    pub fn canonical_encoded_len(&self) -> Result<usize, ContributionSizeError> {
        let mut out = Vec::new();
        self.encode_canonical_into(&mut out)?;
        Ok(out.len())
    }
    pub fn encode_canonical_into(&self, out: &mut Vec<u8>) -> Result<(), ContributionSizeError> {
        push_bytes(out, FINGERPRINT_VERSION_TAG)?;
        self.values.encode_into(out)?;
        out.push(u8::from(self.contains_null));
        Ok(())
    }
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut canonical = Vec::new();
        self.encode_canonical_into(&mut canonical)
            .expect("canonical contribution lengths fit u64");
        Sha256::digest(canonical).into()
    }
}

/// Size of the canonical domain around the encoded membership values. The
/// version is length-prefixed and the NULL fact always occupies one byte.
pub fn value_domain_encoded_len(
    membership_values_bytes: usize,
) -> Result<usize, ContributionSizeError> {
    let overhead = std::mem::size_of::<u64>() + FINGERPRINT_VERSION_TAG.len() + 1;
    membership_values_bytes
        .checked_add(overhead)
        .ok_or(ContributionSizeError::SizeOverflow)
}

/// Encodes one membership domain without a contribution envelope.
///
/// Final-domain completion transports exactly this canonical typed payload;
/// the completion fence and routing authority remain outside this value.
pub fn encode_value_domain(
    domain: &ValueDomainDelta,
    max_encoded_bytes: usize,
) -> Result<Vec<u8>, ContributionCodecError> {
    let mut bytes = Vec::new();
    domain.encode_canonical_into(&mut bytes)?;
    if bytes.len() > max_encoded_bytes {
        return Err(ContributionCodecError::EncodedSizeExceeded);
    }
    Ok(bytes)
}

/// Strictly decodes a canonical membership-domain payload without a frame.
pub fn decode_value_domain(
    payload: &[u8],
    data_type: &DataType,
    max_encoded_bytes: usize,
) -> Result<ValueDomainDelta, ContributionCodecError> {
    if payload.len() > max_encoded_bytes {
        return Err(ContributionCodecError::EncodedSizeExceeded);
    }
    let domain = decode_membership(payload, data_type)?;
    if encode_value_domain(&domain, max_encoded_bytes)? != payload {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    Ok(domain)
}

pub fn decode_membership(
    bytes: &[u8],
    expected: &DataType,
) -> Result<ValueDomainDelta, ContributionCodecError> {
    let mut r = DomainReader::new(bytes);
    let version_len =
        usize::try_from(r.u64()?).map_err(|_| ContributionCodecError::LengthOverflow)?;
    if r.take(version_len)? != FINGERPRINT_VERSION_TAG {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    let tag = r.u8()?;
    let values = match expected {
        DataType::Boolean => {
            MembershipValues::Boolean(read_set(&mut r, tag, 1, |r| match r.u8()? {
                0 => Ok(false),
                1 => Ok(true),
                _ => Err(ContributionCodecError::NonCanonicalPayload),
            })?)
        }
        DataType::Int8 => MembershipValues::Int8(read_set(&mut r, tag, 2, |r| r.i8())?),
        DataType::Int16 => MembershipValues::Int16(read_set(&mut r, tag, 3, |r| r.i16())?),
        DataType::Int32 => MembershipValues::Int32(read_set(&mut r, tag, 4, |r| r.i32())?),
        DataType::Int64 => MembershipValues::Int64(read_set(&mut r, tag, 5, |r| r.i64())?),
        DataType::FixedSizeBinary(width) if *width == LARGEINT_BYTE_WIDTH => {
            MembershipValues::LargeInt(read_set(&mut r, tag, 6, |r| r.i128())?)
        }
        DataType::FixedSizeBinary(width @ (10 | 12 | 14)) => {
            if tag != 13 || r.u8()? != *width as u8 {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            MembershipValues::Temporal {
                carrier_width: *width,
                values: read_set(&mut r, tag, 13, |reader| reader.array::<12>())?,
            }
        }
        DataType::Float32 => MembershipValues::Float32(read_set(&mut r, tag, 7, |r| {
            let bits = r.u32()?;
            let x = f32::from_bits(bits);
            if (x == 0.0 && bits != 0) || (x.is_nan() && bits != 0x7fc0_0000) {
                return Err(ContributionCodecError::NonCanonicalPayload);
            }
            Ok(CanonicalF32(bits))
        })?),
        DataType::Float64 => MembershipValues::Float64(read_set(&mut r, tag, 8, |r| {
            let bits = r.u64()?;
            let x = f64::from_bits(bits);
            if (x == 0.0 && bits != 0) || (x.is_nan() && bits != 0x7ff8_0000_0000_0000) {
                return Err(ContributionCodecError::NonCanonicalPayload);
            }
            Ok(CanonicalF64(bits))
        })?),
        DataType::Utf8 => {
            expect_tag(tag, 9)?;
            let count = r.count()?;
            let mut values = BTreeSet::new();
            for _ in 0..count {
                let len = usize::try_from(r.u64()?)
                    .map_err(|_| ContributionCodecError::LengthOverflow)?;
                let value = std::str::from_utf8(r.take(len)?)
                    .map_err(|_| ContributionCodecError::NonCanonicalPayload)?
                    .to_owned();
                if !values.insert(value) {
                    return Err(ContributionCodecError::NonCanonicalPayload);
                }
            }
            MembershipValues::Utf8(values)
        }
        DataType::Date32 => MembershipValues::Date32(read_set(&mut r, tag, 10, |r| r.i32())?),
        DataType::Timestamp(unit, timezone) => {
            expect_tag(tag, 11)?;
            if r.u8()? != time_unit_tag(unit) {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            let actual_timezone = match r.u8()? {
                0 => None,
                1 => {
                    let len = usize::try_from(r.u64()?)
                        .map_err(|_| ContributionCodecError::LengthOverflow)?;
                    Some(
                        std::str::from_utf8(r.take(len)?)
                            .map_err(|_| ContributionCodecError::NonCanonicalPayload)?
                            .to_owned(),
                    )
                }
                _ => return Err(ContributionCodecError::NonCanonicalPayload),
            };
            if actual_timezone.as_deref() != timezone.as_deref() {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            MembershipValues::Timestamp {
                unit: *unit,
                timezone: actual_timezone,
                values: read_set_count(&mut r, |r| r.i64())?,
            }
        }
        DataType::Decimal128(precision, scale) => {
            expect_tag(tag, 12)?;
            if r.u8()? != *precision || r.u8()? as i8 != *scale {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            let values = read_set_count(&mut r, |r| r.i128())?;
            validate_decimal(*precision, *scale, &values)?;
            MembershipValues::Decimal128 {
                precision: *precision,
                scale: *scale,
                values,
            }
        }
        _ => return Err(ContributionCodecError::SchemaMismatch),
    };
    let contains_null = match r.u8()? {
        0 => false,
        1 => true,
        _ => return Err(ContributionCodecError::NonCanonicalPayload),
    };
    if !r.empty() {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    Ok(ValueDomainDelta::new(values, contains_null))
}
fn read_set<T: Ord>(
    r: &mut DomainReader<'_>,
    tag: u8,
    expected_tag: u8,
    mut read: impl FnMut(&mut DomainReader<'_>) -> Result<T, ContributionCodecError>,
) -> Result<BTreeSet<T>, ContributionCodecError> {
    expect_tag(tag, expected_tag)?;
    read_set_count(r, |r| read(r))
}
fn read_set_count<T: Ord>(
    r: &mut DomainReader<'_>,
    mut read: impl FnMut(&mut DomainReader<'_>) -> Result<T, ContributionCodecError>,
) -> Result<BTreeSet<T>, ContributionCodecError> {
    let count = r.count()?;
    let mut values = BTreeSet::new();
    for _ in 0..count {
        let value = read(r)?;
        if !values.insert(value) {
            return Err(ContributionCodecError::NonCanonicalPayload);
        }
    }
    Ok(values)
}
fn expect_tag(actual: u8, expected: u8) -> Result<(), ContributionCodecError> {
    if actual == expected {
        Ok(())
    } else if (1..=12).contains(&actual) {
        Err(ContributionCodecError::SchemaMismatch)
    } else {
        Err(ContributionCodecError::NonCanonicalPayload)
    }
}
pub fn validate_decimal<'a>(
    precision: u8,
    scale: i8,
    values: impl IntoIterator<Item = &'a i128>,
) -> Result<(), ContributionCodecError> {
    if !(1..=38).contains(&precision) || scale > 38 || (scale > 0 && scale as u8 > precision) {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    let bound = 10_i128
        .checked_pow(precision.into())
        .ok_or(ContributionCodecError::ArithmeticOverflow)?;
    if values
        .into_iter()
        .any(|value| *value <= -bound || *value >= bound)
    {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    Ok(())
}
fn time_unit_tag(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 2,
        TimeUnit::Microsecond => 3,
        TimeUnit::Nanosecond => 4,
    }
}
fn canonical_count(
    count: usize,
) -> Result<[u8; std::mem::size_of::<u64>()], ContributionSizeError> {
    Ok(u64::try_from(count)
        .map_err(|_| ContributionSizeError::LengthExceedsCanonicalRange)?
        .to_be_bytes())
}
fn push_count(out: &mut Vec<u8>, count: usize) -> Result<(), ContributionSizeError> {
    out.extend_from_slice(&canonical_count(count)?);
    Ok(())
}
fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), ContributionSizeError> {
    push_count(out, bytes.len())?;
    out.extend_from_slice(bytes);
    Ok(())
}

pub struct DomainReader<'a> {
    bytes: &'a [u8],
}
impl<'a> DomainReader<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }
    pub const fn remaining(&self) -> usize {
        self.bytes.len()
    }
    pub const fn empty(&self) -> bool {
        self.bytes.is_empty()
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], ContributionCodecError> {
        let (value, remaining) = self
            .bytes
            .split_at_checked(n)
            .ok_or(ContributionCodecError::Truncated)?;
        self.bytes = remaining;
        Ok(value)
    }
    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], ContributionCodecError> {
        self.take(N)?
            .try_into()
            .map_err(|_| ContributionCodecError::Truncated)
    }
    pub fn u8(&mut self) -> Result<u8, ContributionCodecError> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16, ContributionCodecError> {
        Ok(u16::from_be_bytes(self.array()?))
    }
    pub fn u32(&mut self) -> Result<u32, ContributionCodecError> {
        Ok(u32::from_be_bytes(self.array()?))
    }
    pub fn u64(&mut self) -> Result<u64, ContributionCodecError> {
        Ok(u64::from_be_bytes(self.array()?))
    }
    pub fn i8(&mut self) -> Result<i8, ContributionCodecError> {
        Ok(i8::from_be_bytes(self.array()?))
    }
    pub fn i16(&mut self) -> Result<i16, ContributionCodecError> {
        Ok(i16::from_be_bytes(self.array()?))
    }
    pub fn i32(&mut self) -> Result<i32, ContributionCodecError> {
        Ok(i32::from_be_bytes(self.array()?))
    }
    pub fn i64(&mut self) -> Result<i64, ContributionCodecError> {
        Ok(i64::from_be_bytes(self.array()?))
    }
    pub fn i128(&mut self) -> Result<i128, ContributionCodecError> {
        Ok(i128::from_be_bytes(self.array()?))
    }
    pub fn count(&mut self) -> Result<usize, ContributionCodecError> {
        usize::try_from(self.u64()?).map_err(|_| ContributionCodecError::LengthOverflow)
    }
}

impl novarocks_failure_types::FailureProjection for ContributionCodecError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::execution_reason::ExecutionReason;
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let (class, reason) = match self {
            Self::LengthOverflow => {
                return FailureFact::new(
                    FailureClass::Representation,
                    ExecutionReason::FilterContributionLength.reason(),
                )
                .with_representation(RepresentationFacts {
                    boundary: RepresentationBoundary::SingleOutput,
                    layout: RepresentationLayout {
                        domain: domain::EXECUTION,
                        code: std::num::NonZeroU16::new(14).unwrap(),
                    },
                    required: None,
                    extent_limit: None,
                    representable_prefix: None,
                });
            }
            Self::EncodedSizeExceeded | Self::ResourceLimit | Self::ArithmeticOverflow => (
                FailureClass::Resource,
                ExecutionReason::FilterContributionResource,
            ),
            _ => (
                FailureClass::Invariant,
                ExecutionReason::FilterContributionCodec,
            ),
        };
        FailureFact::new(class, reason.reason())
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum MembershipKey<S = String> {
    Signed(i128),
    Float32(u32),
    Float64(u64),
    Temporal([u8; 12]),
    Text(S),
}

impl MembershipKey {
    pub fn signed(&self) -> i128 {
        match self {
            Self::Signed(value) => *value,
            _ => unreachable!("validated membership type owns the index"),
        }
    }

    pub fn utf8_len(&self) -> usize {
        match self {
            Self::Text(value) => value.len(),
            _ => 0,
        }
    }
}

pub fn incoming_bounds(values: &MembershipValues) -> Option<(MembershipKey, MembershipKey)> {
    macro_rules! signed {
        ($values:expr) => {
            (
                MembershipKey::Signed(i128::from(*$values.first()?)),
                MembershipKey::Signed(i128::from(*$values.last()?)),
            )
        };
    }
    Some(match values {
        MembershipValues::Boolean(values) => (
            MembershipKey::Signed(i128::from(u8::from(*values.first()?))),
            MembershipKey::Signed(i128::from(u8::from(*values.last()?))),
        ),
        MembershipValues::Int8(values) => signed!(values),
        MembershipValues::Int16(values) => signed!(values),
        MembershipValues::Int32(values) | MembershipValues::Date32(values) => signed!(values),
        MembershipValues::Int64(values) | MembershipValues::Timestamp { values, .. } => {
            signed!(values)
        }
        MembershipValues::LargeInt(values) | MembershipValues::Decimal128 { values, .. } => {
            signed!(values)
        }
        MembershipValues::Utf8(values) => (
            MembershipKey::Text(values.first()?.clone()),
            MembershipKey::Text(values.last()?.clone()),
        ),
        // Relation keys compare in time order as raw bytes.
        MembershipValues::Temporal { values, .. } => (
            MembershipKey::Temporal(*values.first()?),
            MembershipKey::Temporal(*values.last()?),
        ),
        MembershipValues::Float32(_) | MembershipValues::Float64(_) => return None,
    })
}

impl<S: AsRef<str>> MembershipKey<S> {
    pub fn borrowed(&self) -> MembershipKey<&str> {
        match self {
            Self::Signed(value) => MembershipKey::Signed(*value),
            Self::Float32(bits) => MembershipKey::Float32(*bits),
            Self::Float64(bits) => MembershipKey::Float64(*bits),
            Self::Temporal(bytes) => MembershipKey::Temporal(*bytes),
            Self::Text(value) => MembershipKey::Text(value.as_ref()),
        }
    }

    pub fn into_key(self) -> MembershipKey
    where
        S: Into<String>,
    {
        match self {
            Self::Signed(value) => MembershipKey::Signed(value),
            Self::Float32(bits) => MembershipKey::Float32(bits),
            Self::Float64(bits) => MembershipKey::Float64(bits),
            Self::Temporal(bytes) => MembershipKey::Temporal(bytes),
            Self::Text(value) => MembershipKey::Text(value.into()),
        }
    }
}

// Hash and equality use the same discriminant and string contents for
// borrowed and owned keys. Only a new member or endpoint takes ownership.
impl hashbrown::Equivalent<MembershipKey> for MembershipKey<&str> {
    fn equivalent(&self, other: &MembershipKey) -> bool {
        *self == other.borrowed()
    }
}
