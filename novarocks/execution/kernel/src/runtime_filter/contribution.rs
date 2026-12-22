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

//! Execution-owned canonical runtime-filter contributions. This module has no
//! participant, connector, or delivery dependencies.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;

use arrow::array::{Array, ArrayRef};
use arrow::datatypes::{DataType, TimeUnit};
use novarocks_scalar_types::LARGEINT_BYTE_WIDTH;
use sha2::{Digest, Sha256};

use super::{
    RuntimeFilterContractViolation, RuntimeFilterContractViolationKind,
    RuntimeFilterContribution as ExecutionContribution, RuntimeFilterContributionKind,
    RuntimeFilterExecutionContract, RuntimeFilterFinalDomain, RuntimeFilterProducerContract,
    RuntimeFilterProducerKind,
};

pub const FINGERPRINT_VERSION_TAG: &[u8] = b"novarocks.runtime-filter.value-domain-delta.v1";
const MAGIC: &[u8; 4] = b"NRFC";
const CODEC_VERSION: u16 = 1;
const HEADER_LEN: usize = 48;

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

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OrderedScalar {
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    LargeInt(i128),
    Utf8(String),
    Date32(i32),
    Timestamp(i64),
    Decimal128(i128),
    Temporal([u8; 12]),
}

/// Borrowed values use the same frozen scalar vocabulary as owned tuples.
/// UTF-8 data remains with its original input or immutable bound owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderedScalarRef<'a> {
    Boolean(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    LargeInt(i128),
    Utf8(&'a str),
    Date32(i32),
    Timestamp(i64),
    Decimal128(i128),
    Temporal([u8; 12]),
}

impl OrderedScalarRef<'_> {
    /// Legacy owned tuples and inline numeric keys share this representation
    /// conversion. The controlled UTF8 host handles strings before this call.
    pub(crate) fn into_owned(self) -> OrderedScalar {
        match self {
            Self::Boolean(value) => OrderedScalar::Boolean(value),
            Self::Int8(value) => OrderedScalar::Int8(value),
            Self::Int16(value) => OrderedScalar::Int16(value),
            Self::Int32(value) => OrderedScalar::Int32(value),
            Self::Int64(value) => OrderedScalar::Int64(value),
            Self::LargeInt(value) => OrderedScalar::LargeInt(value),
            Self::Utf8(value) => OrderedScalar::Utf8(value.to_owned()),
            Self::Date32(value) => OrderedScalar::Date32(value),
            Self::Timestamp(value) => OrderedScalar::Timestamp(value),
            Self::Decimal128(value) => OrderedScalar::Decimal128(value),
            Self::Temporal(value) => OrderedScalar::Temporal(value),
        }
    }
}

impl OrderedScalar {
    pub fn as_borrowed(&self) -> OrderedScalarRef<'_> {
        match self {
            Self::Boolean(value) => OrderedScalarRef::Boolean(*value),
            Self::Int8(value) => OrderedScalarRef::Int8(*value),
            Self::Int16(value) => OrderedScalarRef::Int16(*value),
            Self::Int32(value) => OrderedScalarRef::Int32(*value),
            Self::Int64(value) => OrderedScalarRef::Int64(*value),
            Self::LargeInt(value) => OrderedScalarRef::LargeInt(*value),
            Self::Utf8(value) => OrderedScalarRef::Utf8(value),
            Self::Date32(value) => OrderedScalarRef::Date32(*value),
            Self::Timestamp(value) => OrderedScalarRef::Timestamp(*value),
            Self::Decimal128(value) => OrderedScalarRef::Decimal128(*value),
            Self::Temporal(value) => OrderedScalarRef::Temporal(*value),
        }
    }
}

/// A one-key bound needs no temporary owned tuple or scalar allocation.
#[derive(Clone, Copy, Debug)]
pub enum OrderedTupleRef<'a> {
    Owned(&'a OrderedTuple),
    Single(Option<OrderedScalarRef<'a>>),
}

impl<'a> OrderedTupleRef<'a> {
    fn len(self) -> usize {
        match self {
            Self::Owned(tuple) => tuple.values().len(),
            Self::Single(_) => 1,
        }
    }
    fn value(self, ordinal: usize) -> Option<OrderedScalarRef<'a>> {
        match self {
            Self::Owned(tuple) => tuple.values()[ordinal]
                .as_ref()
                .map(OrderedScalar::as_borrowed),
            Self::Single(value) => {
                debug_assert_eq!(ordinal, 0);
                value
            }
        }
    }
}

/// A control refusal never becomes an immutable tuple/type mismatch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlledOrderedTupleError {
    Tuple(OrderedTupleError),
    Kernel(novarocks_functions::KernelFailure),
}
impl From<OrderedTupleError> for ControlledOrderedTupleError {
    fn from(error: OrderedTupleError) -> Self {
        Self::Tuple(error)
    }
}
impl From<novarocks_functions::KernelFailure> for ControlledOrderedTupleError {
    fn from(error: novarocks_functions::KernelFailure) -> Self {
        Self::Kernel(error)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlledContributionCodecError {
    Codec(ContributionCodecError),
    Kernel(novarocks_functions::KernelFailure),
}
impl From<ContributionCodecError> for ControlledContributionCodecError {
    fn from(error: ContributionCodecError) -> Self {
        Self::Codec(error)
    }
}
impl From<novarocks_functions::KernelFailure> for ControlledContributionCodecError {
    fn from(error: novarocks_functions::KernelFailure) -> Self {
        Self::Kernel(error)
    }
}

fn legacy_codec_error(error: ControlledContributionCodecError) -> ContributionCodecError {
    match error {
        ControlledContributionCodecError::Codec(error) => error,
        ControlledContributionCodecError::Kernel(_) => {
            unreachable!("the explicit legacy codec control cannot refuse")
        }
    }
}

struct LegacyOrderControl;
impl novarocks_functions::KernelEvaluationControl for LegacyOrderControl {
    fn checkpoint(&self, _: u32) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), novarocks_functions::KernelFailure> {
        unreachable!("ordered comparison never waits")
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderedTuple {
    values: Vec<Option<OrderedScalar>>,
}
impl OrderedTuple {
    pub fn new(values: impl IntoIterator<Item = Option<OrderedScalar>>) -> Self {
        Self {
            values: values.into_iter().collect(),
        }
    }
    pub fn values(&self) -> &[Option<OrderedScalar>] {
        &self.values
    }
    pub fn try_new(
        contract: &RuntimeOrderContract,
        values: impl IntoIterator<Item = Option<OrderedScalar>>,
    ) -> Result<Self, OrderedTupleError> {
        let tuple = Self::new(values);
        contract.validate_tuple(&tuple)?;
        Ok(tuple)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderedBoundUpdate {
    contract_digest: [u8; 32],
    bound: OrderedTuple,
    replay_digest: [u8; 32],
}
impl OrderedBoundUpdate {
    pub fn new(contract_digest: [u8; 32], bound: OrderedTuple) -> Self {
        Self {
            contract_digest,
            replay_digest: ordered_replay_digest(contract_digest, &bound),
            bound,
        }
    }
    pub fn try_new(
        contract: &RuntimeOrderContract,
        bound: OrderedTuple,
    ) -> Result<Self, OrderedTupleError> {
        contract.validate_tuple(&bound)?;
        Ok(Self::new(contract.digest(), bound))
    }
    pub const fn contract_digest(&self) -> [u8; 32] {
        self.contract_digest
    }
    pub const fn bound(&self) -> &OrderedTuple {
        &self.bound
    }
    pub const fn replay_digest(&self) -> [u8; 32] {
        self.replay_digest
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TopKSummary {
    contract_digest: [u8; 32],
    candidates: Vec<OrderedTuple>,
    replay_digest: [u8; 32],
}
impl TopKSummary {
    pub fn new(
        contract_digest: [u8; 32],
        candidates: impl IntoIterator<Item = OrderedTuple>,
    ) -> Self {
        let candidates = candidates.into_iter().collect::<Vec<_>>();
        Self {
            contract_digest,
            replay_digest: topk_replay_digest(contract_digest, &candidates),
            candidates,
        }
    }
    pub fn try_new(
        contract: &RuntimeTopKSummaryContract,
        candidates: impl IntoIterator<Item = OrderedTuple>,
    ) -> Result<Self, TopKSummaryError> {
        let candidates = candidates.into_iter().collect::<Vec<_>>();
        if candidates.len() > contract.k() as usize {
            return Err(TopKSummaryError::TooManyCandidates);
        }
        for candidate in &candidates {
            contract
                .order()
                .validate_tuple(candidate)
                .map_err(TopKSummaryError::CandidateContractMismatch)?;
        }
        for pair in candidates.windows(2) {
            if contract
                .order()
                .compare(&pair[0], &pair[1])
                .map_err(TopKSummaryError::CandidateContractMismatch)?
                == Ordering::Greater
            {
                return Err(TopKSummaryError::NonCanonicalCandidates);
            }
        }
        let digest = topk_replay_digest(contract.digest(), &candidates);
        Ok(Self {
            contract_digest: contract.digest(),
            candidates,
            replay_digest: digest,
        })
    }
    pub const fn contract_digest(&self) -> [u8; 32] {
        self.contract_digest
    }
    pub fn candidates(&self) -> &[OrderedTuple] {
        &self.candidates
    }
    pub const fn replay_digest(&self) -> [u8; 32] {
        self.replay_digest
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinalDomainShard {
    fence_digest: [u8; 32],
    domain: ValueDomainDelta,
    replay_digest: [u8; 32],
}
impl FinalDomainShard {
    pub fn new(fence_digest: [u8; 32], domain: ValueDomainDelta) -> Self {
        Self {
            fence_digest,
            replay_digest: final_domain_replay_digest(fence_digest, &domain),
            domain,
        }
    }
    pub const fn fence_digest(&self) -> [u8; 32] {
        self.fence_digest
    }
    pub const fn domain(&self) -> &ValueDomainDelta {
        &self.domain
    }
    pub const fn replay_digest(&self) -> [u8; 32] {
        self.replay_digest
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeFilterContribution {
    Membership(ValueDomainDelta),
    OrderedBound(OrderedBoundUpdate),
    TopKSummary(TopKSummary),
    FinalDomain(FinalDomainShard),
}
impl RuntimeFilterContribution {
    pub const fn membership(delta: ValueDomainDelta) -> Self {
        Self::Membership(delta)
    }
    pub const fn ordered_bound(update: OrderedBoundUpdate) -> Self {
        Self::OrderedBound(update)
    }
    pub const fn top_k_summary(summary: TopKSummary) -> Self {
        Self::TopKSummary(summary)
    }
    pub const fn final_domain(shard: FinalDomainShard) -> Self {
        Self::FinalDomain(shard)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeOrderKey {
    data_type: DataType,
    complete_type: Option<novarocks_functions::FunctionValueType>,
    direction: RuntimeOrderSortDirection,
    null_order: RuntimeOrderNullOrder,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeOrderSortDirection {
    Ascending,
    Descending,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeOrderNullOrder {
    First,
    Last,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrderedTupleError {
    ArityMismatch,
    TypeMismatch,
}
impl fmt::Display for OrderedTupleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The existing boundary shell already presents this original Debug.
        fmt::Debug::fmt(self, f)
    }
}
impl Error for OrderedTupleError {}
impl novarocks_failure_types::FailureProjection for OrderedTupleError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        let reason = match self {
            Self::ArityMismatch => ExecutionReason::FilterOrderedTupleArity,
            Self::TypeMismatch => ExecutionReason::FilterOrderedTupleType,
        };
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            reason.reason(),
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TopKSummaryError {
    TooManyCandidates,
    CandidateContractMismatch(OrderedTupleError),
    NonCanonicalCandidates,
}
impl RuntimeOrderKey {
    pub const fn new(data_type: DataType) -> Self {
        Self::with_order(
            data_type,
            RuntimeOrderSortDirection::Ascending,
            RuntimeOrderNullOrder::Last,
        )
    }
    pub const fn with_order(
        data_type: DataType,
        direction: RuntimeOrderSortDirection,
        null_order: RuntimeOrderNullOrder,
    ) -> Self {
        Self {
            data_type,
            complete_type: None,
            direction,
            null_order,
        }
    }
    pub fn with_value_type(
        value_type: novarocks_functions::FunctionValueType,
        direction: RuntimeOrderSortDirection,
        null_order: RuntimeOrderNullOrder,
    ) -> Self {
        Self {
            data_type: value_type.data_type().clone(),
            complete_type: Some(value_type),
            direction,
            null_order,
        }
    }
    pub fn value_type(&self) -> Option<&novarocks_functions::FunctionValueType> {
        self.complete_type.as_ref()
    }
    pub fn temporal_type(&self) -> Option<novarocks_scalar_types::TemporalType> {
        self.value_type()
            .and_then(|value_type| value_type.value_type().temporal())
    }
    /// A data frame carries physical key encoding, not a new semantic author.
    /// Its channel retains and validates the complete execution binding.
    pub fn same_physical_key(&self, other: &Self) -> bool {
        self.data_type == other.data_type
            && self.direction == other.direction
            && self.null_order == other.null_order
    }
    pub const fn data_type(&self) -> &DataType {
        &self.data_type
    }
    pub const fn direction(&self) -> RuntimeOrderSortDirection {
        self.direction
    }
    pub const fn null_order(&self) -> RuntimeOrderNullOrder {
        self.null_order
    }
}
#[derive(Clone)]
enum RuntimeOrderKeys {
    Legacy(Vec<RuntimeOrderKey>),
    Owned(super::owned::OwnedOrderKeys),
}
impl RuntimeOrderKeys {
    fn as_slice(&self) -> &[RuntimeOrderKey] {
        match self {
            Self::Legacy(keys) => keys,
            Self::Owned(keys) => keys.as_slice(),
        }
    }
}
impl fmt::Debug for RuntimeOrderKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_slice().fmt(f)
    }
}
impl PartialEq for RuntimeOrderKeys {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}
impl Eq for RuntimeOrderKeys {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeOrderContract {
    keys: RuntimeOrderKeys,
    comparator_digest: [u8; 32],
    digest: [u8; 32],
}
/// Original contract rejection and the caller's work failure remain distinct.
#[derive(Debug)]
pub enum RuntimeOrderContractValidationFailure<H> {
    Contract(RuntimeFilterContractViolation),
    Schema(novarocks_local_program::FilterMembershipSchemaError),
    Work(H),
}
impl<H> From<novarocks_local_program::FilterMembershipSchemaError>
    for RuntimeOrderContractValidationFailure<H>
{
    fn from(cause: novarocks_local_program::FilterMembershipSchemaError) -> Self {
        Self::Schema(cause)
    }
}
impl RuntimeOrderContract {
    pub fn new(keys: impl IntoIterator<Item = RuntimeOrderKey>, digest: [u8; 32]) -> Self {
        Self::from_frozen(keys, digest, digest)
    }
    /// Construct from the comparator and order digests frozen by the fragment
    /// contract. The codec never recomputes either digest from mutable plan
    /// state.
    pub fn from_frozen(
        keys: impl IntoIterator<Item = RuntimeOrderKey>,
        comparator_digest: [u8; 32],
        order_contract_digest: [u8; 32],
    ) -> Self {
        Self {
            keys: RuntimeOrderKeys::Legacy(keys.into_iter().collect()),
            comparator_digest,
            digest: order_contract_digest,
        }
    }

    pub(crate) fn from_owned_keys(
        keys: super::owned::OwnedOrderKeys,
        comparator_digest: [u8; 32],
        order_contract_digest: [u8; 32],
    ) -> Self {
        Self {
            keys: RuntimeOrderKeys::Owned(keys),
            comparator_digest,
            digest: order_contract_digest,
        }
    }

    /// Take the already observed, exact key backing without recollecting it.
    pub fn from_frozen_keys(
        keys: Vec<RuntimeOrderKey>,
        comparator_digest: [u8; 32],
        order_contract_digest: [u8; 32],
    ) -> Self {
        Self {
            keys: RuntimeOrderKeys::Legacy(keys),
            comparator_digest,
            digest: order_contract_digest,
        }
    }

    /// Strictly reconstruct an ordered contract frozen in the fragment
    /// envelope.  The digests are verified from the canonical Execution key
    /// sequence rather than trusted from the caller.
    pub fn from_fragment_contract(
        keys: impl IntoIterator<Item = RuntimeOrderKey>,
        comparator_digest: [u8; 32],
        order_contract_digest: [u8; 32],
    ) -> Result<Self, super::RuntimeFilterFailure> {
        let keys: Vec<_> = keys.into_iter().collect();
        Self::validate_fragment_keys_observed(
            &keys,
            comparator_digest,
            order_contract_digest,
            |_| Ok::<_, std::convert::Infallible>(()),
        )
        .map_err(|failure| -> super::RuntimeFilterFailure {
            match failure {
                RuntimeOrderContractValidationFailure::Contract(cause) => cause.into(),
                RuntimeOrderContractValidationFailure::Schema(cause) => cause.into(),
                RuntimeOrderContractValidationFailure::Work(never) => match never {},
            }
        })?;
        Ok(Self::from_frozen_keys(
            keys,
            comparator_digest,
            order_contract_digest,
        ))
    }

    /// Verify the original canonical contract directly from observed key backing.
    /// Positive units observe actual hash input; zero flushes pending work before
    /// a digest verdict. No canonical byte buffer or key clone is constructed.
    pub fn validate_fragment_keys_observed<H>(
        keys: &[RuntimeOrderKey],
        comparator_digest: [u8; 32],
        order_contract_digest: [u8; 32],
        mut work: impl FnMut(usize) -> Result<(), H>,
    ) -> Result<(), RuntimeOrderContractValidationFailure<H>> {
        use RuntimeOrderContractValidationFailure::{Contract, Work};
        const COMPARATOR_DOMAIN: &[u8] = b"novarocks.runtime-filter.comparator";
        const ORDER_CONTRACT_DOMAIN: &[u8] = b"novarocks.runtime-filter.order-contract";
        const VERSION: u16 = 1;
        if keys.is_empty() {
            return Err(Contract(fragment_contract_error(
                "ordered contract has no keys",
            )));
        }
        let count = u32::try_from(keys.len()).map_err(|_| {
            Contract(fragment_contract_error(
                "ordered contract key count overflows",
            ))
        })?;
        let mut comparator = Sha256::new();
        work(COMPARATOR_DOMAIN.len()).map_err(Work)?;
        comparator.update(COMPARATOR_DOMAIN);
        work(2).map_err(Work)?;
        comparator.update(VERSION.to_be_bytes());
        let mut order = Sha256::new();
        work(ORDER_CONTRACT_DOMAIN.len()).map_err(Work)?;
        order.update(ORDER_CONTRACT_DOMAIN);
        work(2).map_err(Work)?;
        order.update(VERSION.to_be_bytes());
        let mut emit = |bytes: &[u8]| {
            if !bytes.is_empty() {
                work(bytes.len()).map_err(Work)?;
                comparator.update(bytes);
                work(bytes.len()).map_err(Work)?;
                order.update(bytes);
            }
            Ok::<_, RuntimeOrderContractValidationFailure<H>>(())
        };
        emit(&count.to_be_bytes())?;
        for key in keys {
            if key.temporal_type().is_none() && !ordered_key_type_supported(key.data_type()) {
                return Err(Contract(fragment_contract_error(
                    "ordered contract has unsupported key type",
                )));
            }
            novarocks_local_program::visit_ordered_filter_key_type(
                key.data_type(),
                key.temporal_type(),
                &mut emit,
            )?;
            emit(&[match key.direction() {
                RuntimeOrderSortDirection::Ascending => 1,
                RuntimeOrderSortDirection::Descending => 2,
            }])?;
            emit(&[match key.null_order() {
                RuntimeOrderNullOrder::First => 1,
                RuntimeOrderNullOrder::Last => 2,
            }])?;
        }
        work(0).map_err(Work)?;
        if <[u8; 32]>::from(comparator.finalize()) != comparator_digest {
            return Err(Contract(fragment_contract_error(
                "ordered comparator digest mismatch",
            )));
        }
        work(1).map_err(Work)?;
        order.update([1]); // inclusive bounds are the only frozen v1 contract.
        work(comparator_digest.len()).map_err(Work)?;
        order.update(comparator_digest);
        work(2).map_err(Work)?;
        order.update(VERSION.to_be_bytes());
        work(0).map_err(Work)?;
        if <[u8; 32]>::from(order.finalize()) != order_contract_digest {
            return Err(Contract(fragment_contract_error(
                "ordered contract digest mismatch",
            )));
        }
        Ok(())
    }
    pub fn keys(&self) -> &[RuntimeOrderKey] {
        self.keys.as_slice()
    }
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
    pub const fn comparator_digest(&self) -> [u8; 32] {
        self.comparator_digest
    }
    pub fn validate_tuple(&self, tuple: &OrderedTuple) -> Result<(), OrderedTupleError> {
        self.validate_borrowed_tuple(OrderedTupleRef::Owned(tuple), || Ok(()))
    }
    fn validate_borrowed_tuple<E: From<OrderedTupleError>>(
        &self,
        tuple: OrderedTupleRef<'_>,
        mut observe: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        if tuple.len() != self.keys().len() {
            return Err(OrderedTupleError::ArityMismatch.into());
        }
        for (ordinal, key) in self.keys().iter().enumerate() {
            observe()?;
            if tuple
                .value(ordinal)
                .is_some_and(|value| !scalar_ref_matches(value, key))
            {
                return Err(OrderedTupleError::TypeMismatch.into());
            }
        }
        Ok(())
    }
    pub fn compare(
        &self,
        left: &OrderedTuple,
        right: &OrderedTuple,
    ) -> Result<Ordering, OrderedTupleError> {
        self.compare_borrowed(OrderedTupleRef::Owned(left), OrderedTupleRef::Owned(right))
    }

    /// The legacy no-refusal wrapper also accepts an allocation-free view.
    pub fn compare_borrowed(
        &self,
        left: OrderedTupleRef<'_>,
        right: OrderedTupleRef<'_>,
    ) -> Result<Ordering, OrderedTupleError> {
        match self.compare_borrowed_controlled(left, right, &LegacyOrderControl) {
            Ok(ordering) => Ok(ordering),
            Err(ControlledOrderedTupleError::Tuple(error)) => Err(error),
            Err(ControlledOrderedTupleError::Kernel(_)) => {
                unreachable!("the explicit legacy order control cannot refuse")
            }
        }
    }

    /// The original NULL/direction/scalar order with explicit interruption.
    /// Single-key callers borrow UTF-8 directly instead of copying a tuple.
    pub fn compare_borrowed_controlled(
        &self,
        left: OrderedTupleRef<'_>,
        right: OrderedTupleRef<'_>,
        control: &dyn novarocks_functions::KernelEvaluationControl,
    ) -> Result<Ordering, ControlledOrderedTupleError> {
        let mut work = novarocks_functions::EvaluationCheckpoints::new(control);
        work.flush()?;
        self.validate_borrowed_tuple(left, || {
            work.step().map_err(ControlledOrderedTupleError::Kernel)
        })?;
        self.validate_borrowed_tuple(right, || {
            work.step().map_err(ControlledOrderedTupleError::Kernel)
        })?;
        for (ordinal, key) in self.keys().iter().enumerate() {
            work.step()?;
            let left = left.value(ordinal);
            let right = right.value(ordinal);
            let ordering = match (left, right) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => match key.null_order() {
                    RuntimeOrderNullOrder::First => Ordering::Less,
                    RuntimeOrderNullOrder::Last => Ordering::Greater,
                },
                (Some(_), None) => match key.null_order() {
                    RuntimeOrderNullOrder::First => Ordering::Greater,
                    RuntimeOrderNullOrder::Last => Ordering::Less,
                },
                (Some(left), Some(right)) => {
                    let ordering = compare_scalar_ref(left, right, control, &mut work)?;
                    match key.direction() {
                        RuntimeOrderSortDirection::Ascending => ordering,
                        RuntimeOrderSortDirection::Descending => ordering.reverse(),
                    }
                }
            };
            if ordering != Ordering::Equal {
                work.finish()?;
                return Ok(ordering);
            }
        }
        work.finish()?;
        Ok(Ordering::Equal)
    }
}

fn ordered_key_type_supported(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Timestamp(_, _)
            | DataType::Decimal128(_, _)
    ) || matches!(data_type, DataType::FixedSizeBinary(width) if *width == LARGEINT_BYTE_WIDTH)
}

fn fragment_contract_error(detail: &'static str) -> RuntimeFilterContractViolation {
    RuntimeFilterContractViolation::new(
        RuntimeFilterContractViolationKind::ContractMismatch,
        detail,
    )
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeTopKSummaryContract {
    order: RuntimeOrderContract,
    k: u32,
    digest: [u8; 32],
}
impl RuntimeTopKSummaryContract {
    pub const fn new(order: RuntimeOrderContract, k: u32, digest: [u8; 32]) -> Self {
        Self { order, k, digest }
    }
    pub const fn order(&self) -> &RuntimeOrderContract {
        &self.order
    }
    pub const fn k(&self) -> u32 {
        self.k
    }
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn validate_fragment_contract(
        order: &RuntimeOrderContract,
        k: u32,
        digest: [u8; 32],
    ) -> Result<(), RuntimeFilterContractViolation> {
        if k == 0 {
            return Err(fragment_contract_error("TopK contract has zero limit"));
        }
        let mut canonical = Sha256::new();
        canonical.update(b"novarocks.runtime-filter.top-k-summary-contract");
        canonical.update(1u16.to_be_bytes());
        canonical.update(order.digest());
        canonical.update(k.to_be_bytes());
        if <[u8; 32]>::from(canonical.finalize()) != digest {
            return Err(fragment_contract_error("TopK contract digest mismatch"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ContributionCodecExpectation<'a> {
    Membership {
        data_type: &'a DataType,
        digest: [u8; 32],
    },
    OrderedBound(&'a RuntimeOrderContract),
    TopKSummary(&'a RuntimeTopKSummaryContract),
    FinalDomain {
        data_type: &'a DataType,
        digest: [u8; 32],
    },
}
impl<'a> ContributionCodecExpectation<'a> {
    pub const fn membership(data_type: &'a DataType, digest: [u8; 32]) -> Self {
        Self::Membership { data_type, digest }
    }
    pub const fn final_domain(data_type: &'a DataType, digest: [u8; 32]) -> Self {
        Self::FinalDomain { data_type, digest }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EncodedContribution {
    schema_digest: [u8; 32],
    payload: Vec<u8>,
}
impl EncodedContribution {
    pub const fn schema_digest(&self) -> &[u8; 32] {
        &self.schema_digest
    }
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
    pub fn into_parts(self) -> ([u8; 32], Vec<u8>) {
        (self.schema_digest, self.payload)
    }
}

pub fn encode_contribution(
    contribution: &RuntimeFilterContribution,
    expectation: ContributionCodecExpectation<'_>,
    max_encoded_bytes: usize,
) -> Result<EncodedContribution, ContributionCodecError> {
    let (kind, digest, body) = encode_body(contribution, expectation)?;
    let body_len = u64::try_from(body.len()).map_err(|_| ContributionCodecError::LengthOverflow)?;
    let total = HEADER_LEN
        .checked_add(body.len())
        .ok_or(ContributionCodecError::ArithmeticOverflow)?;
    if total > max_encoded_bytes {
        return Err(ContributionCodecError::EncodedSizeExceeded);
    }
    let mut payload = Vec::new();
    payload
        .try_reserve_exact(total)
        .map_err(|_| ContributionCodecError::ResourceLimit)?;
    visit_contribution_header::<ContributionCodecError>(kind, &digest, body_len, |part| {
        payload.extend_from_slice(part);
        Ok(())
    })?;
    payload.extend_from_slice(&body);
    Ok(EncodedContribution {
        schema_digest: digest,
        payload,
    })
}

fn visit_contribution_header<E>(
    kind: u8,
    digest: &[u8; 32],
    body_len: u64,
    mut write: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    write(MAGIC)?;
    write(&CODEC_VERSION.to_be_bytes())?;
    write(&[kind, 0])?;
    write(digest)?;
    write(&body_len.to_be_bytes())
}

/// Count the SAME ordered canonical visitor without allocating a body.
pub fn borrowed_ordered_bound_encoded_len(
    tuple: OrderedTupleRef<'_>,
    contract: &RuntimeOrderContract,
    control: &dyn novarocks_functions::KernelEvaluationControl,
) -> Result<usize, ControlledContributionCodecError> {
    let mut body_len = 0usize;
    visit_ordered_tuple(tuple, Some(contract), control, |part| {
        body_len = body_len
            .checked_add(part.len())
            .ok_or(ContributionCodecError::LengthOverflow)?;
        Ok(())
    })?;
    HEADER_LEN
        .checked_add(body_len)
        .ok_or_else(|| ContributionCodecError::LengthOverflow.into())
}

/// Write an ordered NRFC frame into the caller's actual fallible sink. This
/// API grants no storage: the sink owns each allocation and any escaped bytes.
pub fn visit_borrowed_ordered_bound(
    tuple: OrderedTupleRef<'_>,
    contract: &RuntimeOrderContract,
    max_encoded_bytes: usize,
    control: &dyn novarocks_functions::KernelEvaluationControl,
    mut write: impl FnMut(&[u8]) -> Result<(), ControlledContributionCodecError>,
) -> Result<(), ControlledContributionCodecError> {
    let total = borrowed_ordered_bound_encoded_len(tuple, contract, control)?;
    if total > max_encoded_bytes {
        return Err(ContributionCodecError::EncodedSizeExceeded.into());
    }
    let body_len =
        u64::try_from(total - HEADER_LEN).map_err(|_| ContributionCodecError::LengthOverflow)?;
    control.checkpoint(0)?;
    visit_contribution_header(2, &contract.digest(), body_len, &mut write)?;
    visit_ordered_tuple(tuple, Some(contract), control, write)
}

pub fn max_encoded_len_for_contribution_budget(
    max_contribution_bytes: usize,
) -> Result<usize, ContributionCodecError> {
    HEADER_LEN
        .checked_add(max_contribution_bytes)
        .ok_or(ContributionCodecError::ArithmeticOverflow)
}

pub fn semantic_contribution_bytes(
    contribution: &RuntimeFilterContribution,
) -> Result<usize, ContributionCodecError> {
    let mut body = Vec::new();
    match contribution {
        RuntimeFilterContribution::Membership(domain) => domain.encode_canonical_into(&mut body)?,
        RuntimeFilterContribution::OrderedBound(update) => {
            visit_tuple(update.bound(), |part| body.extend_from_slice(part));
        }
        RuntimeFilterContribution::TopKSummary(summary) => {
            push_count(&mut body, summary.candidates().len())?;
            for candidate in summary.candidates() {
                visit_tuple(candidate, |part| body.extend_from_slice(part));
            }
        }
        RuntimeFilterContribution::FinalDomain(shard) => {
            body.extend_from_slice(&shard.fence_digest());
            shard.domain().encode_canonical_into(&mut body)?;
        }
    }
    Ok(body.len())
}

pub fn encoded_contribution_len(
    contribution: &RuntimeFilterContribution,
    expectation: ContributionCodecExpectation<'_>,
) -> Result<usize, ContributionCodecError> {
    let (_, _, body) = encode_body(contribution, expectation)?;
    max_encoded_len_for_contribution_budget(body.len())
}

pub fn validate_contribution_contract(
    contribution: &RuntimeFilterContribution,
    expectation: ContributionCodecExpectation<'_>,
) -> Result<(), ContributionCodecError> {
    encode_body(contribution, expectation).map(|_| ())
}

pub fn decode_contribution(
    payload: &[u8],
    envelope_digest: &[u8; 32],
    expectation: ContributionCodecExpectation<'_>,
    max_encoded_bytes: usize,
) -> Result<RuntimeFilterContribution, ContributionCodecError> {
    if payload.len() > max_encoded_bytes {
        return Err(ContributionCodecError::EncodedSizeExceeded);
    }
    let mut r = Reader::new(payload);
    if r.take(4)? != MAGIC {
        return Err(ContributionCodecError::Malformed);
    }
    if r.u16()? != CODEC_VERSION {
        return Err(ContributionCodecError::UnknownVersion);
    }
    let kind = r.u8()?;
    if !(1..=4).contains(&kind) {
        return Err(ContributionCodecError::UnknownKind);
    }
    if r.u8()? != 0 {
        return Err(ContributionCodecError::InvalidFlags);
    }
    let digest = r.array::<32>()?;
    let body_len = usize::try_from(r.u64()?).map_err(|_| ContributionCodecError::LengthOverflow)?;
    if body_len < r.len() {
        return Err(ContributionCodecError::TrailingBytes);
    }
    if body_len > r.len() {
        return Err(ContributionCodecError::Truncated);
    }
    let body = r.take(body_len)?;
    if kind != expectation_kind(expectation) {
        return Err(ContributionCodecError::KindMismatch);
    }
    if digest != *envelope_digest || digest != expectation_digest(expectation) {
        return Err(ContributionCodecError::SchemaMismatch);
    }
    let decoded = match expectation {
        ContributionCodecExpectation::Membership { data_type, .. } => {
            RuntimeFilterContribution::Membership(decode_membership(body, data_type)?)
        }
        ContributionCodecExpectation::OrderedBound(contract) => {
            RuntimeFilterContribution::OrderedBound(OrderedBoundUpdate::new(
                contract.digest(),
                decode_tuple(body, contract)?,
            ))
        }
        ContributionCodecExpectation::TopKSummary(contract) => {
            let mut body = Reader::new(body);
            let count =
                usize::try_from(body.u64()?).map_err(|_| ContributionCodecError::LengthOverflow)?;
            if count > contract.k() as usize {
                return Err(ContributionCodecError::NonCanonicalPayload);
            }
            let mut candidates = Vec::new();
            candidates
                .try_reserve_exact(count)
                .map_err(|_| ContributionCodecError::ResourceLimit)?;
            for _ in 0..count {
                candidates.push(decode_tuple_reader(&mut body, contract.order())?);
            }
            if !body.empty() {
                return Err(ContributionCodecError::NonCanonicalPayload);
            }
            RuntimeFilterContribution::TopKSummary(TopKSummary::new(contract.digest(), candidates))
        }
        ContributionCodecExpectation::FinalDomain { data_type, .. } => {
            let mut body = Reader::new(body);
            let fence = body.array::<32>()?;
            RuntimeFilterContribution::FinalDomain(FinalDomainShard::new(
                fence,
                decode_membership(body.take(body.len())?, data_type)?,
            ))
        }
    };
    let canonical = encode_contribution(&decoded, expectation, payload.len())?;
    if canonical.payload != payload {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    Ok(decoded)
}

fn encode_body(
    contribution: &RuntimeFilterContribution,
    expectation: ContributionCodecExpectation<'_>,
) -> Result<(u8, [u8; 32], Vec<u8>), ContributionCodecError> {
    let mut body = Vec::new();
    let (kind, digest) = match (contribution, expectation) {
        (
            RuntimeFilterContribution::Membership(domain),
            ContributionCodecExpectation::Membership { data_type, digest },
        ) => {
            if !domain.matches_data_type(data_type) {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            domain.encode_canonical_into(&mut body)?;
            (1, digest)
        }
        (
            RuntimeFilterContribution::OrderedBound(update),
            ContributionCodecExpectation::OrderedBound(contract),
        ) => {
            if update.contract_digest() != contract.digest() {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            encode_tuple(&update.bound, contract, &mut body)?;
            (2, contract.digest())
        }
        (
            RuntimeFilterContribution::TopKSummary(summary),
            ContributionCodecExpectation::TopKSummary(contract),
        ) => {
            if summary.contract_digest() != contract.digest()
                || summary.candidates().len() > contract.k() as usize
            {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            push_count(&mut body, summary.candidates().len())?;
            for candidate in summary.candidates() {
                encode_tuple(candidate, contract.order(), &mut body)?;
            }
            (3, contract.digest())
        }
        (
            RuntimeFilterContribution::FinalDomain(shard),
            ContributionCodecExpectation::FinalDomain { data_type, digest },
        ) => {
            if !shard.domain().matches_data_type(data_type) {
                return Err(ContributionCodecError::SchemaMismatch);
            }
            body.extend_from_slice(&shard.fence_digest());
            shard.domain().encode_canonical_into(&mut body)?;
            (4, digest)
        }
        _ => return Err(ContributionCodecError::KindMismatch),
    };
    Ok((kind, digest, body))
}
fn expectation_kind(expectation: ContributionCodecExpectation<'_>) -> u8 {
    match expectation {
        ContributionCodecExpectation::Membership { .. } => 1,
        ContributionCodecExpectation::OrderedBound(_) => 2,
        ContributionCodecExpectation::TopKSummary(_) => 3,
        ContributionCodecExpectation::FinalDomain { .. } => 4,
    }
}
fn expectation_digest(expectation: ContributionCodecExpectation<'_>) -> [u8; 32] {
    match expectation {
        ContributionCodecExpectation::Membership { digest, .. }
        | ContributionCodecExpectation::FinalDomain { digest, .. } => digest,
        ContributionCodecExpectation::OrderedBound(contract) => contract.digest(),
        ContributionCodecExpectation::TopKSummary(contract) => contract.digest(),
    }
}

fn encode_tuple(
    tuple: &OrderedTuple,
    contract: &RuntimeOrderContract,
    out: &mut Vec<u8>,
) -> Result<(), ContributionCodecError> {
    visit_ordered_tuple(
        OrderedTupleRef::Owned(tuple),
        Some(contract),
        &LegacyOrderControl,
        |part| {
            out.extend_from_slice(part);
            Ok(())
        },
    )
    .map_err(legacy_codec_error)
}

fn decode_membership(
    bytes: &[u8],
    expected: &DataType,
) -> Result<ValueDomainDelta, ContributionCodecError> {
    let mut r = Reader::new(bytes);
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MembershipContributionEncodingUnavailable {
    ResourceOrSize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MembershipContributionEncodingOutcome {
    Contributions(Vec<ExecutionContribution>),
    Unavailable(MembershipContributionEncodingUnavailable),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MembershipContributionEncodingError {
    ContractViolation {
        kind: RuntimeFilterContractViolationKind,
        detail: novarocks_failure_types::BoundedDetail,
    },
    TypeMismatch {
        expected: novarocks_failure_types::BoundedDetail,
        actual: novarocks_failure_types::BoundedDetail,
    },
    UnsupportedType(novarocks_failure_types::BoundedDetail),
    InvalidArray {
        data_type: novarocks_failure_types::BoundedDetail,
        detail: novarocks_failure_types::BoundedDetail,
    },
    InvalidDecimal {
        precision: u8,
        scale: i8,
        source: ContributionCodecError,
    },
}

impl fmt::Display for MembershipContributionEncodingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ContractViolation { kind, detail } => write!(
                formatter,
                "runtime-filter contract violation {kind:?}: {detail}"
            ),
            Self::TypeMismatch { expected, actual } => write!(
                formatter,
                "runtime-filter membership type mismatch: expected {expected}, got {actual}"
            ),
            Self::UnsupportedType(data_type) => write!(
                formatter,
                "unsupported runtime-filter membership type: {data_type}"
            ),
            Self::InvalidArray { data_type, detail } => write!(
                formatter,
                "invalid runtime-filter membership array for {data_type}: {detail}"
            ),
            Self::InvalidDecimal {
                precision,
                scale,
                source,
            } => write!(
                formatter,
                "invalid runtime-filter Decimal128({precision}, {scale}) membership value: {source}"
            ),
        }
    }
}
impl Error for MembershipContributionEncodingError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidDecimal { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for MembershipContributionEncodingError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let reason = match self {
            Self::ContractViolation { kind, .. } => return kind.failure_fact(),
            Self::InvalidDecimal { source, .. } => return source.failure_fact(),
            Self::TypeMismatch { .. } => ExecutionReason::FilterMembershipType,
            Self::UnsupportedType(_) => ExecutionReason::FilterMembershipUnsupported,
            Self::InvalidArray { .. } => ExecutionReason::FilterMembershipArray,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}

/// The result of deriving a canonical final-domain payload from a finalized
/// aggregate key column. The budget applies to exactly the canonical domain
/// bytes retained by `RuntimeFilterFinalDomain`; a fence is not serialized
/// into this payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ValueDomainArrayEncodingOutcome {
    ValueDomain(ValueDomainDelta),
    Unavailable(MembershipContributionEncodingUnavailable),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FinalDomainArrayEncodingOutcome {
    FinalDomain(RuntimeFilterFinalDomain),
    Unavailable(MembershipContributionEncodingUnavailable),
}

/// Derive one typed membership domain from an Arrow column under the frozen
/// data type. This has no producer/session authority and is therefore usable
/// by FinalDomain after its aggregate has been sealed.
pub fn derive_value_domain_from_array(
    data_type: &DataType,
    array: &ArrayRef,
    max_canonical_bytes: usize,
) -> Result<ValueDomainArrayEncodingOutcome, MembershipContributionEncodingError> {
    if !super::evaluator::row_carrier_matches(data_type, array.data_type()) {
        return Err(MembershipContributionEncodingError::TypeMismatch {
            expected: type_description(data_type),
            actual: type_description(array.data_type()),
        });
    }
    let collected = if data_type == &DataType::Utf8View
        || matches!(array.data_type(), DataType::Dictionary(..))
    {
        text_domain_from_array(array, data_type, None)?
    } else {
        value_domain_from_array(array.as_ref(), data_type, None)?
    };
    let ValueDomainArrayEncodingOutcome::ValueDomain(domain) = collected else {
        return Ok(collected);
    };
    match encode_value_domain(&domain, max_canonical_bytes) {
        Ok(_) => Ok(ValueDomainArrayEncodingOutcome::ValueDomain(domain)),
        Err(
            ContributionCodecError::EncodedSizeExceeded
            | ContributionCodecError::ResourceLimit
            | ContributionCodecError::LengthOverflow
            | ContributionCodecError::ArithmeticOverflow,
        ) => Ok(ValueDomainArrayEncodingOutcome::Unavailable(
            MembershipContributionEncodingUnavailable::ResourceOrSize,
        )),
        Err(error) => Err(contract_error(
            RuntimeFilterContractViolationKind::ContractMismatch,
            error.to_string(),
        )),
    }
}

/// Encode a sealed FinalDomain value directly from Arrow data. The returned
/// payload is canonical typed-domain bytes; `fence_digest` is intentionally
/// carried only by the execution final-domain wrapper and is validated by the
/// participant-owned completion authority.
pub fn encode_final_domain_from_array(
    data_type: &DataType,
    fence_digest: [u8; 32],
    array: &ArrayRef,
    max_canonical_bytes: usize,
) -> Result<FinalDomainArrayEncodingOutcome, MembershipContributionEncodingError> {
    let outcome = derive_value_domain_from_array(data_type, array, max_canonical_bytes)?;
    match outcome {
        ValueDomainArrayEncodingOutcome::Unavailable(reason) => {
            Ok(FinalDomainArrayEncodingOutcome::Unavailable(reason))
        }
        ValueDomainArrayEncodingOutcome::ValueDomain(domain) => {
            let typed = RuntimeFilterFinalDomain::from_value_domain(
                &domain,
                fence_digest,
                max_canonical_bytes,
            )
            .map_err(|error| {
                contract_error(
                    RuntimeFilterContractViolationKind::ContractMismatch,
                    error.to_string(),
                )
            })?;
            Ok(FinalDomainArrayEncodingOutcome::FinalDomain(typed))
        }
    }
}

/// Encode one complete Arrow membership build input against a frozen producer
/// contract. A contribution either fits in its entirety or produces the
/// typed unavailable outcome; the encoder never submits a partial domain.
pub fn encode_membership_contributions(
    producer: &RuntimeFilterProducerContract,
    array: &ArrayRef,
    max_encoded_bytes: usize,
) -> Result<MembershipContributionEncodingOutcome, MembershipContributionEncodingError> {
    if producer.kind() != RuntimeFilterProducerKind::Membership {
        return Err(contract_error(
            RuntimeFilterContractViolationKind::RoleMismatch,
            "membership encoder requires a membership producer contract",
        ));
    }
    let RuntimeFilterExecutionContract::Membership(schema) = producer.contract() else {
        return Err(contract_error(
            RuntimeFilterContractViolationKind::ContractMismatch,
            "membership producer does not carry a membership execution contract",
        ));
    };
    let key_type = schema.key_data_type();
    if !super::evaluator::row_carrier_matches(key_type, array.data_type()) {
        return Err(MembershipContributionEncodingError::TypeMismatch {
            expected: type_description(key_type),
            actual: type_description(array.data_type()),
        });
    }
    let expected = schema.data_type().clone();
    let domain = if matches!(key_type, DataType::Utf8View)
        || matches!(array.data_type(), DataType::Dictionary(..))
    {
        text_domain_from_array(array, key_type, Some(max_encoded_bytes))?
    } else if let DataType::FixedSizeBinary(width @ (10 | 12 | 14)) = expected {
        let ty = schema
            .value_type()
            .filter(|value_type| value_type.data_type() == &expected)
            .ok_or_else(|| invalid_array(&expected, "temporal filter has no complete key type"))?;
        let temporal = ty
            .value_type()
            .temporal()
            .ok_or_else(|| invalid_array(&expected, "temporal filter has a foreign key type"))?;
        let view = novarocks_value_arrays::decode::PreparedTemporalArray::bind(
            temporal,
            array.as_ref(),
            ty.nullable(),
        )
        .map_err(|_| invalid_array(&expected, "invalid temporal filter key array"))?;
        collect_members::<[u8; 12], _>(
            array.len(),
            Some(max_encoded_bytes),
            |row| {
                view.relation_key(row)
                    .map(|key| key.map(|key| key.order_bytes()))
                    .map_err(|_| invalid_array(&expected, "invalid temporal filter key"))
            },
            |_| 0,
            |values| MembershipValues::Temporal {
                carrier_width: width,
                values,
            },
        )?
    } else {
        value_domain_from_array(array.as_ref(), &expected, Some(max_encoded_bytes))?
    };
    let domain = match domain {
        ValueDomainArrayEncodingOutcome::ValueDomain(domain) => domain,
        ValueDomainArrayEncodingOutcome::Unavailable(reason) => {
            return Ok(MembershipContributionEncodingOutcome::Unavailable(reason));
        }
    };
    if domain.values().is_empty() && !domain.contains_null() {
        return Ok(MembershipContributionEncodingOutcome::Contributions(
            Vec::new(),
        ));
    }
    let typed = RuntimeFilterContribution::membership(domain);
    let encoded = match encode_contribution(
        &typed,
        ContributionCodecExpectation::membership(&expected, schema.digest()),
        max_encoded_bytes,
    ) {
        Ok(encoded) => encoded,
        Err(
            ContributionCodecError::EncodedSizeExceeded
            | ContributionCodecError::ResourceLimit
            | ContributionCodecError::LengthOverflow
            | ContributionCodecError::ArithmeticOverflow,
        ) => {
            return Ok(MembershipContributionEncodingOutcome::Unavailable(
                MembershipContributionEncodingUnavailable::ResourceOrSize,
            ));
        }
        Err(error) => {
            return Err(contract_error(
                RuntimeFilterContractViolationKind::ContractMismatch,
                error.to_string(),
            ));
        }
    };
    let (contract_digest, canonical_bytes) = encoded.into_parts();
    Ok(MembershipContributionEncodingOutcome::Contributions(vec![
        ExecutionContribution::new(
            RuntimeFilterContributionKind::Membership,
            contract_digest,
            canonical_bytes,
        ),
    ]))
}

/// A framed contribution is all-or-nothing. Once a distinct member would
/// exceed the frame, release the candidate but keep decoding the remaining
/// rows. A later carrier error still belongs to the query. FinalDomain uses
/// its own canonical budget and does not include an NRFC header.
fn collect_members<K, V>(
    rows: usize,
    frame_limit: Option<usize>,
    mut read: impl FnMut(usize) -> Result<Option<V>, MembershipContributionEncodingError>,
    text_len: impl Fn(&K) -> usize,
    wrap: impl Fn(BTreeSet<K::Owned>) -> MembershipValues,
) -> Result<ValueDomainArrayEncodingOutcome, MembershipContributionEncodingError>
where
    K: Ord + ToOwned + ?Sized,
    K::Owned: Ord,
    V: std::borrow::Borrow<K>,
{
    let frame = frame_limit.map(|limit| (wrap(BTreeSet::new()), limit));
    let mut members = Some(BTreeSet::<K::Owned>::new());
    let mut contains_null = false;
    let mut utf8_bytes = 0usize;
    for row in 0..rows {
        let Some(value) = read(row)? else {
            contains_null = true;
            continue;
        };
        let Some(values) = &mut members else {
            continue;
        };
        let key = value.borrow();
        if values.contains(key) {
            continue;
        }
        if let Some((declaration, limit)) = &frame {
            let Some(bytes) = utf8_bytes.checked_add(text_len(key)) else {
                members = None;
                continue;
            };
            // At most one new key per row, so the count cannot exceed rows.
            let encoded = declaration
                .encoded_len_for_count(values.len() + 1, bytes)
                .and_then(value_domain_encoded_len)
                .ok()
                .and_then(|body| HEADER_LEN.checked_add(body));
            if encoded.is_none_or(|total| total > *limit) {
                members = None;
                continue;
            }
            utf8_bytes = bytes;
        }
        values.insert(key.to_owned());
    }
    Ok(match members {
        Some(values) => ValueDomainArrayEncodingOutcome::ValueDomain(ValueDomainDelta::new(
            wrap(values),
            contains_null,
        )),
        None => ValueDomainArrayEncodingOutcome::Unavailable(
            MembershipContributionEncodingUnavailable::ResourceOrSize,
        ),
    })
}

fn text_domain_from_array(
    array: &ArrayRef,
    key_type: &DataType,
    frame_limit: Option<usize>,
) -> Result<ValueDomainArrayEncodingOutcome, MembershipContributionEncodingError> {
    use novarocks_value_arrays::{ByteLayout, access::ByteSource};
    let layout = ByteLayout::from_data_type(key_type)
        .ok_or_else(|| invalid_array(key_type, "invalid UTF-8 membership layout"))?;
    let source = ByteSource::parse(array, layout, None)
        .map_err(|_| invalid_array(key_type, "invalid UTF-8 membership carrier"))?;
    collect_members::<str, _>(
        array.len(),
        frame_limit,
        |row| {
            super::evaluator::borrowed_utf8_value(&source, row)
                .map_err(|_| invalid_array(key_type, "invalid UTF-8 membership cell"))
        },
        str::len,
        MembershipValues::Utf8,
    )
}

fn contract_error(
    kind: RuntimeFilterContractViolationKind,
    detail: impl Into<String>,
) -> MembershipContributionEncodingError {
    MembershipContributionEncodingError::ContractViolation {
        kind,
        detail: novarocks_failure_types::BoundedDetail::truncating(&detail.into()),
    }
}

fn value_domain_from_array(
    array: &dyn Array,
    expected: &DataType,
    frame_limit: Option<usize>,
) -> Result<ValueDomainArrayEncodingOutcome, MembershipContributionEncodingError> {
    let data = array.to_data();
    if data.data_type() != expected || data.len() != array.len() {
        return Err(invalid_array(
            expected,
            "Arrow physical array does not match its declared data type or length",
        ));
    }
    macro_rules! collect_fixed {
        ($key:ty, $variant:ident) => {
            collect_fixed!(
                $key,
                |row| <$key>::from_ne_bytes(fixed_value(&data, row, expected)?),
                MembershipValues::$variant
            )
        };
        ($key:ty, |$row:ident| $read:expr, $wrap:expr $(,)?) => {{
            collect_members::<$key, _>(
                data.len(),
                frame_limit,
                |$row| {
                    if row_is_null(&data, $row, expected)? {
                        Ok(None)
                    } else {
                        Ok(Some($read))
                    }
                },
                |_| 0,
                $wrap,
            )
        }};
    }
    match expected {
        DataType::Boolean => {
            collect_fixed!(
                bool,
                |row| boolean_value(&data, row, expected)?,
                MembershipValues::Boolean
            )
        }
        DataType::Int8 => collect_fixed!(i8, Int8),
        DataType::Int16 => collect_fixed!(i16, Int16),
        DataType::Int32 => collect_fixed!(i32, Int32),
        DataType::Int64 => collect_fixed!(i64, Int64),
        DataType::Date32 => collect_fixed!(i32, Date32),
        DataType::FixedSizeBinary(width) if *width == LARGEINT_BYTE_WIDTH => {
            collect_fixed!(
                i128,
                |row| {
                    let bytes = fixed_value::<16>(&data, row, expected)?;
                    novarocks_functions::largeint::i128_from_be_bytes(&bytes)
                        .map_err(|error| invalid_array(expected, error.to_string()))?
                },
                MembershipValues::LargeInt
            )
        }
        DataType::Float32 => collect_fixed!(
            CanonicalF32,
            |row| CanonicalF32::new(f32::from_ne_bytes(fixed_value(&data, row, expected)?)),
            MembershipValues::Float32
        ),
        DataType::Float64 => collect_fixed!(
            CanonicalF64,
            |row| CanonicalF64::new(f64::from_ne_bytes(fixed_value(&data, row, expected)?)),
            MembershipValues::Float64
        ),
        DataType::Utf8 => collect_members::<str, _>(
            data.len(),
            frame_limit,
            |row| {
                if row_is_null(&data, row, expected)? {
                    Ok(None)
                } else {
                    utf8_value(&data, row, expected).map(Some)
                }
            },
            str::len,
            MembershipValues::Utf8,
        ),
        DataType::Timestamp(unit, timezone) => {
            collect_fixed!(
                i64,
                |row| i64::from_ne_bytes(fixed_value(&data, row, expected)?),
                |values| MembershipValues::Timestamp {
                    unit: *unit,
                    timezone: timezone.as_deref().map(str::to_owned),
                    values,
                }
            )
        }
        DataType::Decimal128(precision, scale) => {
            // The signed precision bound is symmetric. Keep its largest
            // witness even after the candidate has been dropped, and check
            // it only after the complete Arrow carrier has been read.
            let mut widest = 0i128;
            let domain = collect_fixed!(
                i128,
                |row| {
                    let value = i128::from_ne_bytes(fixed_value(&data, row, expected)?);
                    if value.unsigned_abs() > widest.unsigned_abs() {
                        widest = value;
                    }
                    value
                },
                |values| MembershipValues::Decimal128 {
                    precision: *precision,
                    scale: *scale,
                    values
                }
            )?;
            validate_decimal(*precision, *scale, [&widest]).map_err(|source| {
                MembershipContributionEncodingError::InvalidDecimal {
                    precision: *precision,
                    scale: *scale,
                    source,
                }
            })?;
            Ok(domain)
        }
        other => Err(MembershipContributionEncodingError::UnsupportedType(
            type_description(other),
        )),
    }
}

fn invalid_array(
    data_type: &DataType,
    detail: impl Into<String>,
) -> MembershipContributionEncodingError {
    MembershipContributionEncodingError::InvalidArray {
        data_type: type_description(data_type),
        detail: novarocks_failure_types::BoundedDetail::truncating(&detail.into()),
    }
}

fn row_is_null(
    data: &arrow::array::ArrayData,
    row: usize,
    expected: &DataType,
) -> Result<bool, MembershipContributionEncodingError> {
    super::evaluator::row_is_null(data, row)
        .map_err(|error| invalid_array(expected, error.to_string()))
}

fn boolean_value(
    data: &arrow::array::ArrayData,
    row: usize,
    expected: &DataType,
) -> Result<bool, MembershipContributionEncodingError> {
    super::evaluator::boolean_value(data, row)
        .map_err(|error| invalid_array(expected, error.to_string()))
}

fn fixed_value<const WIDTH: usize>(
    data: &arrow::array::ArrayData,
    row: usize,
    expected: &DataType,
) -> Result<[u8; WIDTH], MembershipContributionEncodingError> {
    super::evaluator::fixed_value(data, row)
        .map_err(|error| invalid_array(expected, error.to_string()))
}

fn utf8_value<'a>(
    data: &'a arrow::array::ArrayData,
    row: usize,
    expected: &DataType,
) -> Result<&'a str, MembershipContributionEncodingError> {
    super::evaluator::utf8_value(data, row)
        .map_err(|error| invalid_array(expected, error.to_string()))
}

fn decode_tuple(
    bytes: &[u8],
    contract: &RuntimeOrderContract,
) -> Result<OrderedTuple, ContributionCodecError> {
    let mut reader = Reader::new(bytes);
    let tuple = decode_tuple_reader(&mut reader, contract)?;
    if !reader.empty() {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    Ok(tuple)
}
fn decode_tuple_reader(
    reader: &mut Reader<'_>,
    contract: &RuntimeOrderContract,
) -> Result<OrderedTuple, ContributionCodecError> {
    let arity = reader.count()?;
    if arity != contract.keys().len() {
        return Err(ContributionCodecError::NonCanonicalPayload);
    }
    let mut values = Vec::new();
    values
        .try_reserve_exact(arity)
        .map_err(|_| ContributionCodecError::ResourceLimit)?;
    for key in contract.keys() {
        values.push(match reader.u8()? {
            0 => None,
            1 => Some(decode_scalar(reader, key)?),
            _ => return Err(ContributionCodecError::NonCanonicalPayload),
        });
    }
    Ok(OrderedTuple::new(values))
}
fn decode_scalar(
    r: &mut Reader<'_>,
    key: &RuntimeOrderKey,
) -> Result<OrderedScalar, ContributionCodecError> {
    if let Some(declaration) = key.temporal_type() {
        let bytes = r.array()?;
        novarocks_scalar_types::TemporalRelationKey::from_order_bytes(declaration, bytes)
            .map_err(|_| ContributionCodecError::NonCanonicalPayload)?;
        return Ok(OrderedScalar::Temporal(bytes));
    }
    Ok(match key.data_type() {
        DataType::Boolean => OrderedScalar::Boolean(match r.u8()? {
            0 => false,
            1 => true,
            _ => return Err(ContributionCodecError::NonCanonicalPayload),
        }),
        DataType::Int8 => OrderedScalar::Int8(r.i8()?),
        DataType::Int16 => OrderedScalar::Int16(r.i16()?),
        DataType::Int32 => OrderedScalar::Int32(r.i32()?),
        DataType::Int64 => OrderedScalar::Int64(r.i64()?),
        DataType::FixedSizeBinary(width) if *width == LARGEINT_BYTE_WIDTH => {
            OrderedScalar::LargeInt(r.i128()?)
        }
        DataType::Utf8 | DataType::Utf8View => {
            let len =
                usize::try_from(r.u64()?).map_err(|_| ContributionCodecError::LengthOverflow)?;
            OrderedScalar::Utf8(
                std::str::from_utf8(r.take(len)?)
                    .map_err(|_| ContributionCodecError::NonCanonicalPayload)?
                    .to_owned(),
            )
        }
        DataType::Date32 => OrderedScalar::Date32(r.i32()?),
        DataType::Timestamp(_, _) => OrderedScalar::Timestamp(r.i64()?),
        DataType::Decimal128(_, _) => OrderedScalar::Decimal128(r.i128()?),
        _ => return Err(ContributionCodecError::SchemaMismatch),
    })
}
fn scalar_ref_matches(value: OrderedScalarRef<'_>, key: &RuntimeOrderKey) -> bool {
    if let Some(declaration) = key.temporal_type() {
        return matches!(value, OrderedScalarRef::Temporal(bytes)
            if novarocks_scalar_types::TemporalRelationKey::from_order_bytes(declaration, bytes).is_ok());
    }
    match (value, key.data_type()) {
        (OrderedScalarRef::Boolean(_), DataType::Boolean)
        | (OrderedScalarRef::Int8(_), DataType::Int8)
        | (OrderedScalarRef::Int16(_), DataType::Int16)
        | (OrderedScalarRef::Int32(_), DataType::Int32)
        | (OrderedScalarRef::Int64(_), DataType::Int64)
        | (OrderedScalarRef::Utf8(_), DataType::Utf8 | DataType::Utf8View)
        | (OrderedScalarRef::Date32(_), DataType::Date32)
        | (OrderedScalarRef::Timestamp(_), DataType::Timestamp(_, _)) => true,
        (OrderedScalarRef::Decimal128(value), DataType::Decimal128(precision, _)) => 10_i128
            .checked_pow((*precision).into())
            .is_some_and(|limit| value > -limit && value < limit),
        (OrderedScalarRef::LargeInt(_), DataType::FixedSizeBinary(width)) => {
            *width == LARGEINT_BYTE_WIDTH
        }
        _ => false,
    }
}

fn read_set<T: Ord>(
    r: &mut Reader<'_>,
    tag: u8,
    expected_tag: u8,
    mut read: impl FnMut(&mut Reader<'_>) -> Result<T, ContributionCodecError>,
) -> Result<BTreeSet<T>, ContributionCodecError> {
    expect_tag(tag, expected_tag)?;
    read_set_count(r, |r| read(r))
}
fn read_set_count<T: Ord>(
    r: &mut Reader<'_>,
    mut read: impl FnMut(&mut Reader<'_>) -> Result<T, ContributionCodecError>,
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
fn validate_decimal<'a>(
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
fn ordered_replay_digest(contract_digest: [u8; 32], tuple: &OrderedTuple) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"novarocks.runtime-filter.ordered-bound-replay");
    digest.update(1_u16.to_be_bytes());
    digest.update(contract_digest);
    visit_tuple(tuple, |part| digest.update(part));
    digest.finalize().into()
}
fn topk_replay_digest(contract_digest: [u8; 32], candidates: &[OrderedTuple]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"novarocks.runtime-filter.top-k-summary-replay");
    digest.update(1_u16.to_be_bytes());
    digest.update(contract_digest);
    digest.update((candidates.len() as u64).to_be_bytes());
    for candidate in candidates {
        visit_tuple(candidate, |part| digest.update(part));
    }
    digest.finalize().into()
}
fn final_domain_replay_digest(fence_digest: [u8; 32], domain: &ValueDomainDelta) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"novarocks.runtime-filter.final-domain-shard");
    digest.update(1_u16.to_be_bytes());
    digest.update(32_u64.to_be_bytes());
    digest.update(fence_digest);
    digest.update(32_u64.to_be_bytes());
    digest.update(domain.fingerprint());
    digest.finalize().into()
}
fn visit_tuple(tuple: &OrderedTuple, mut visit: impl FnMut(&[u8])) {
    match visit_ordered_tuple(
        OrderedTupleRef::Owned(tuple),
        None,
        &LegacyOrderControl,
        |part| {
            visit(part);
            Ok(())
        },
    ) {
        Ok(()) => {}
        Err(_) => unreachable!("an in-memory legacy tuple fits its canonical scalar vocabulary"),
    }
}

fn visit_ordered_tuple(
    tuple: OrderedTupleRef<'_>,
    contract: Option<&RuntimeOrderContract>,
    control: &dyn novarocks_functions::KernelEvaluationControl,
    mut visit: impl FnMut(&[u8]) -> Result<(), ControlledContributionCodecError>,
) -> Result<(), ControlledContributionCodecError> {
    let mut work = novarocks_functions::EvaluationCheckpoints::new(control);
    work.flush()?;
    if contract.is_some_and(|contract| tuple.len() != contract.keys().len()) {
        return Err(ContributionCodecError::SchemaMismatch.into());
    }
    let arity = u64::try_from(tuple.len()).map_err(|_| ContributionCodecError::LengthOverflow)?;
    visit(&arity.to_be_bytes())?;
    for ordinal in 0..tuple.len() {
        work.step()?;
        match tuple.value(ordinal) {
            None => visit(&[0])?,
            Some(value) => {
                if contract
                    .is_some_and(|contract| !scalar_ref_matches(value, &contract.keys()[ordinal]))
                {
                    return Err(ContributionCodecError::SchemaMismatch.into());
                }
                visit(&[1])?;
                visit_scalar_ref(value, control, &mut work, &mut visit)?;
            }
        }
    }
    work.finish()?;
    Ok(())
}

fn visit_scalar_ref(
    value: OrderedScalarRef<'_>,
    control: &dyn novarocks_functions::KernelEvaluationControl,
    work: &mut novarocks_functions::EvaluationCheckpoints<'_>,
    visit: &mut impl FnMut(&[u8]) -> Result<(), ControlledContributionCodecError>,
) -> Result<(), ControlledContributionCodecError> {
    match value {
        OrderedScalarRef::Temporal(value) => visit(&value)?,
        OrderedScalarRef::Boolean(value) => visit(&[u8::from(value)])?,
        OrderedScalarRef::Int8(value) => visit(&value.to_be_bytes())?,
        OrderedScalarRef::Int16(value) => visit(&value.to_be_bytes())?,
        OrderedScalarRef::Int32(value) | OrderedScalarRef::Date32(value) => {
            visit(&value.to_be_bytes())?
        }
        OrderedScalarRef::Int64(value) | OrderedScalarRef::Timestamp(value) => {
            visit(&value.to_be_bytes())?
        }
        OrderedScalarRef::LargeInt(value) | OrderedScalarRef::Decimal128(value) => {
            visit(&value.to_be_bytes())?
        }
        OrderedScalarRef::Utf8(value) => {
            let len =
                u64::try_from(value.len()).map_err(|_| ContributionCodecError::LengthOverflow)?;
            visit(&len.to_be_bytes())?;
            work.flush()?;
            for part in value
                .as_bytes()
                .chunks(novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK as usize)
            {
                control.checkpoint(part.len() as u32)?;
                visit(part)?;
            }
        }
    }
    Ok(())
}
/// Compare borrowed bytes in bounded public work windows. This is the same
/// byte-order leaf used by ordered UTF8 and resident membership probes; it
/// neither validates UTF8 nor supplies a frozen comparison contract.
pub fn compare_bytes_controlled(
    a: &[u8],
    b: &[u8],
    control: &dyn novarocks_functions::KernelEvaluationControl,
) -> Result<Ordering, novarocks_functions::KernelFailure> {
    let mut ordering = Ordering::Equal;
    let quantum = novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK as usize;
    for (a, b) in a.chunks(quantum).zip(b.chunks(quantum)) {
        ordering = a.cmp(b);
        // Each public byte comparison has bounded input. Report its
        // actual work before exposing even an early unequal result.
        control.checkpoint(a.len().max(b.len()) as u32)?;
        if ordering != Ordering::Equal {
            break;
        }
    }
    Ok(if ordering == Ordering::Equal {
        a.len().cmp(&b.len())
    } else {
        ordering
    })
}

fn compare_scalar_ref(
    left: OrderedScalarRef<'_>,
    right: OrderedScalarRef<'_>,
    control: &dyn novarocks_functions::KernelEvaluationControl,
    work: &mut novarocks_functions::EvaluationCheckpoints<'_>,
) -> Result<Ordering, ControlledOrderedTupleError> {
    Ok(match (left, right) {
        (OrderedScalarRef::Temporal(a), OrderedScalarRef::Temporal(b)) => a.cmp(&b),
        (OrderedScalarRef::Boolean(a), OrderedScalarRef::Boolean(b)) => a.cmp(&b),
        (OrderedScalarRef::Int8(a), OrderedScalarRef::Int8(b)) => a.cmp(&b),
        (OrderedScalarRef::Int16(a), OrderedScalarRef::Int16(b)) => a.cmp(&b),
        (OrderedScalarRef::Int32(a), OrderedScalarRef::Int32(b)) => a.cmp(&b),
        (OrderedScalarRef::Int64(a), OrderedScalarRef::Int64(b)) => a.cmp(&b),
        (OrderedScalarRef::LargeInt(a), OrderedScalarRef::LargeInt(b)) => a.cmp(&b),
        (OrderedScalarRef::Utf8(a), OrderedScalarRef::Utf8(b)) => {
            work.flush()?;
            compare_bytes_controlled(a.as_bytes(), b.as_bytes(), control)?
        }
        (OrderedScalarRef::Date32(a), OrderedScalarRef::Date32(b)) => a.cmp(&b),
        (OrderedScalarRef::Timestamp(a), OrderedScalarRef::Timestamp(b)) => a.cmp(&b),
        (OrderedScalarRef::Decimal128(a), OrderedScalarRef::Decimal128(b)) => a.cmp(&b),
        _ => return Err(OrderedTupleError::TypeMismatch.into()),
    })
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

struct Reader<'a> {
    bytes: &'a [u8],
}
impl<'a> Reader<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }
    const fn len(&self) -> usize {
        self.bytes.len()
    }
    const fn empty(&self) -> bool {
        self.bytes.is_empty()
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], ContributionCodecError> {
        let (value, remaining) = self
            .bytes
            .split_at_checked(n)
            .ok_or(ContributionCodecError::Truncated)?;
        self.bytes = remaining;
        Ok(value)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N], ContributionCodecError> {
        self.take(N)?
            .try_into()
            .map_err(|_| ContributionCodecError::Truncated)
    }
    fn u8(&mut self) -> Result<u8, ContributionCodecError> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, ContributionCodecError> {
        Ok(u16::from_be_bytes(self.array()?))
    }
    fn u32(&mut self) -> Result<u32, ContributionCodecError> {
        Ok(u32::from_be_bytes(self.array()?))
    }
    fn u64(&mut self) -> Result<u64, ContributionCodecError> {
        Ok(u64::from_be_bytes(self.array()?))
    }
    fn i8(&mut self) -> Result<i8, ContributionCodecError> {
        Ok(i8::from_be_bytes(self.array()?))
    }
    fn i16(&mut self) -> Result<i16, ContributionCodecError> {
        Ok(i16::from_be_bytes(self.array()?))
    }
    fn i32(&mut self) -> Result<i32, ContributionCodecError> {
        Ok(i32::from_be_bytes(self.array()?))
    }
    fn i64(&mut self) -> Result<i64, ContributionCodecError> {
        Ok(i64::from_be_bytes(self.array()?))
    }
    fn i128(&mut self) -> Result<i128, ContributionCodecError> {
        Ok(i128::from_be_bytes(self.array()?))
    }
    fn count(&mut self) -> Result<usize, ContributionCodecError> {
        usize::try_from(self.u64()?).map_err(|_| ContributionCodecError::LengthOverflow)
    }
}

#[cfg(test)]
mod tests;

fn type_description(value: &DataType) -> novarocks_failure_types::BoundedDetail {
    novarocks_failure_types::BoundedDetail::truncating_display(format_args!("{value:?}"))
}
impl novarocks_failure_types::FailureProjection for ContributionCodecError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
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

#[cfg(test)]
mod failure_source_tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use std::sync::Arc;
    #[test]
    fn actual_membership_type_refusal_does_not_pin_original_arrow_fields() {
        let field = Arc::new(arrow::datatypes::Field::new("value", DataType::Utf8, true));
        let weak = Arc::downgrade(&field);
        let expected = DataType::Struct(vec![field.clone()].into());
        let actual = Arc::new(arrow::array::Int32Array::from(vec![7])) as ArrayRef;
        let error = derive_value_domain_from_array(&expected, &actual, 4096).unwrap_err();
        drop(expected);
        drop(field);
        assert!(
            weak.upgrade().is_none(),
            "the failure keeps diagnostics, not unaccompanied metadata backing"
        );
        assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(
            error.failure_fact().reason(),
            crate::runtime::task::ExecutionReason::FilterMembershipType.reason()
        );
        assert!(error.to_string().contains("expected Struct"));
    }
}
