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
//! The shared canonical component framing and typed decoder.
//!
//! Local equality indexing belongs to `key_index`. These canonical helpers
//! retain their original distributed FNV/CRC and complex-value contracts;
//! their bytes and hashes are not an instance-local key-index identity.

#[cfg(test)]
use arrow::array::Int32Array;
use arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, LargeBinaryArray, LargeStringArray, ListArray, MapArray,
    StringArray, StringViewArray, StructArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::datatypes::{DataType, TimeUnit};
#[cfg(test)]
use std::sync::Arc;

#[cfg(test)]
use crate::exec::hash_table::allocation::AggregateAllocator;
use crate::exec::hash_table::allocation::AggregateVec;

mod map_identity;
#[cfg(test)]
pub(crate) use map_identity::permuted_map_fixture;
pub(crate) use map_identity::{
    append_map_identity_nullable, contains_map, hash_map_identity_column_observed,
    identity_bytes_equal, sort_key_references,
};
use novarocks_functions::largeint;

use super::hash::{canonical_f32_bits, canonical_f64_bits, content_f32_bits, content_f64_bits};

use crate::runtime::task::{ExecutionFailure, ExecutionResult};
#[derive(Clone, Debug, Eq, PartialEq)]
struct GroupKeyEncodingContract(novarocks_failure_types::BoundedDetail);
impl std::fmt::Display for GroupKeyEncodingContract {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for GroupKeyEncodingContract {}
impl novarocks_failure_types::FailureProjection for GroupKeyEncodingContract {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::GroupKeyEncodingContract.reason(),
        )
    }
}
fn group_key_encoding_contract(detail: impl std::fmt::Display) -> ExecutionFailure {
    ExecutionFailure::from_domain(GroupKeyEncodingContract(
        novarocks_failure_types::BoundedDetail::truncating_display(detail),
    ))
}
#[derive(Debug)]
struct GroupKeyComponentExtent {
    component: &'static str,
    required: usize,
    source: std::num::TryFromIntError,
}
impl std::fmt::Display for GroupKeyComponentExtent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "canonical group-key {} length {} exceeds UInt32",
            self.component, self.required
        )
    }
}
impl std::error::Error for GroupKeyComponentExtent {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_failure_types::FailureProjection for GroupKeyComponentExtent {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        FailureFact::new(
            FailureClass::Representation,
            crate::runtime::task::ExecutionReason::GroupKeyComponentExtent.reason(),
        )
        .with_representation(RepresentationFacts {
            boundary: RepresentationBoundary::MinimumUnit,
            layout: RepresentationLayout {
                domain: domain::EXECUTION,
                code: std::num::NonZeroU16::new(17).unwrap(),
            },
            required: u64::try_from(self.required).ok(),
            extent_limit: Some(u64::from(u32::MAX)),
            representable_prefix: None,
        })
    }
}
pub(super) fn group_key_component_len(
    required: usize,
    component: &'static str,
) -> ExecutionResult<u32> {
    u32::try_from(required).map_err(|source| {
        ExecutionFailure::from_domain(GroupKeyComponentExtent {
            component,
            required,
            source,
        })
    })
}
pub(super) fn group_key_request_arithmetic() -> ExecutionFailure {
    ExecutionFailure::from_domain(
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
    )
}

#[derive(Debug)]
enum GroupKeyDecodeFailure {
    Contract(novarocks_failure_types::BoundedDetail),
    Utf8(std::str::Utf8Error),
    Arrow(arrow::error::ArrowError),
}
impl std::fmt::Display for GroupKeyDecodeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Contract(detail) => detail.fmt(f),
            Self::Utf8(source) => write!(f, "invalid canonical utf8 key: {source}"),
            Self::Arrow(source) => source.fmt(f),
        }
    }
}
impl std::error::Error for GroupKeyDecodeFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Contract(_) => None,
            Self::Utf8(source) => Some(source),
            Self::Arrow(source) => Some(source),
        }
    }
}
impl novarocks_failure_types::FailureProjection for GroupKeyDecodeFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use arrow::error::ArrowError;
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let (class, reason) = match self {
            Self::Contract(_) => (
                FailureClass::Invariant,
                ExecutionReason::GroupKeyDecodeContract,
            ),
            Self::Utf8(_) => (FailureClass::Invariant, ExecutionReason::GroupKeyDecodeUtf8),
            Self::Arrow(ArrowError::MemoryError(_) | ArrowError::ArithmeticOverflow(_)) => (
                FailureClass::Resource,
                ExecutionReason::GroupKeyDecodeAllocation,
            ),
            Self::Arrow(ArrowError::OffsetOverflowError(_)) => (
                FailureClass::Representation,
                ExecutionReason::GroupKeyDecodeOffset,
            ),
            Self::Arrow(ArrowError::IoError(..) | ArrowError::ExternalError(_)) => (
                FailureClass::Unexpected,
                ExecutionReason::GroupKeyDecodeUnexpected,
            ),
            Self::Arrow(_) => (
                FailureClass::Invariant,
                ExecutionReason::GroupKeyDecodeArrow,
            ),
        };
        let fact = FailureFact::new(class, reason.reason());
        if matches!(self, Self::Arrow(ArrowError::OffsetOverflowError(_))) {
            fact.with_representation(RepresentationFacts {
                boundary: RepresentationBoundary::SingleOutput,
                layout: RepresentationLayout {
                    domain: domain::EXECUTION,
                    code: std::num::NonZeroU16::new(22).unwrap(),
                },
                required: None,
                extent_limit: None,
                representable_prefix: None,
            })
        } else {
            fact
        }
    }
}
pub(super) fn group_key_decoding_contract(detail: impl std::fmt::Display) -> ExecutionFailure {
    ExecutionFailure::from_domain(GroupKeyDecodeFailure::Contract(
        novarocks_failure_types::BoundedDetail::truncating_display(detail),
    ))
}
pub(super) fn group_key_decode_arrow(source: arrow::error::ArrowError) -> ExecutionFailure {
    ExecutionFailure::from_domain(GroupKeyDecodeFailure::Arrow(source))
}
pub(super) fn group_key_decode_utf8(source: std::str::Utf8Error) -> ExecutionFailure {
    ExecutionFailure::from_domain(GroupKeyDecodeFailure::Utf8(source))
}
#[derive(Clone, Copy, Debug)]
pub(super) enum GroupKeyOutputKind {
    Utf8,
    Binary,
    List,
    Map,
}
impl GroupKeyOutputKind {
    fn layout(self) -> u16 {
        match self {
            Self::Utf8 => 18,
            Self::Binary => 19,
            Self::List => 20,
            Self::Map => 21,
        }
    }
}
#[derive(Clone, Copy, Debug)]
struct GroupKeyOutputExtent {
    kind: GroupKeyOutputKind,
    total: u128,
    largest: u128,
}
impl std::fmt::Display for GroupKeyOutputExtent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "canonical group-key {:?} output extent {} (largest value {}) exceeds Int32 offsets",
            self.kind, self.total, self.largest
        )
    }
}
impl std::error::Error for GroupKeyOutputExtent {}
impl novarocks_failure_types::FailureProjection for GroupKeyOutputExtent {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let (boundary, required) = if self.largest > i32::MAX as u128 {
            (RepresentationBoundary::MinimumUnit, self.largest)
        } else {
            (RepresentationBoundary::SingleOutput, self.total)
        };
        FailureFact::new(
            FailureClass::Representation,
            crate::runtime::task::ExecutionReason::GroupKeyOutputExtent.reason(),
        )
        .with_representation(RepresentationFacts {
            boundary,
            layout: RepresentationLayout {
                domain: domain::EXECUTION,
                code: std::num::NonZeroU16::new(self.kind.layout()).unwrap(),
            },
            required: u64::try_from(required).ok(),
            extent_limit: Some(i32::MAX as u64),
            representable_prefix: None,
        })
    }
}
#[derive(Default)]
pub(super) struct GroupKeyOutputTally {
    total: u128,
    largest: u128,
}
impl GroupKeyOutputTally {
    pub(super) fn add(&mut self, length: usize) -> ExecutionResult<()> {
        self.total = self
            .total
            .checked_add(length as u128)
            .ok_or_else(group_key_request_arithmetic)?;
        self.largest = self.largest.max(length as u128);
        Ok(())
    }
    pub(super) fn finish(self, kind: GroupKeyOutputKind) -> ExecutionResult<()> {
        if self.total > i32::MAX as u128 {
            Err(ExecutionFailure::from_domain(GroupKeyOutputExtent {
                kind,
                total: self.total,
                largest: self.largest,
            }))
        } else {
            Ok(())
        }
    }
}
#[cfg(test)]
pub fn encode_group_key_row(array: &ArrayRef, row: usize) -> ExecutionResult<Option<Vec<u8>>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let mut out = Vec::new();
    encode_group_key_non_null_value(array, row, &mut out)?;
    Ok(Some(out))
}

#[cfg(test)]
pub(crate) fn encode_group_key_row_tracked(
    array: &ArrayRef,
    row: usize,
    allocator: AggregateAllocator,
) -> ExecutionResult<Option<AggregateVec<u8>>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let encoded_len = encoded_group_key_non_null_len(array, row)?;
    let mut out = AggregateVec::new_in(allocator.clone());
    allocator.reserve_operation("reserve canonical group-key bytes", || {
        out.try_reserve_exact(encoded_len)
    })?;
    encode_group_key_non_null_value(array, row, &mut out)?;
    debug_assert_eq!(out.len(), encoded_len);
    Ok(Some(out))
}

/// Append one precisely framed component using the existing grouping author.
/// The complete tuple's exact column types are frozen separately by its owner.
pub(crate) fn append_canonical_nullable_tracked(
    array: &ArrayRef,
    row: usize,
    out: &mut AggregateVec<u8>,
) -> ExecutionResult<()> {
    let count = if array.is_null(row) {
        1
    } else {
        5usize
            .checked_add(encoded_group_key_non_null_len(array, row)?)
            .ok_or_else(|| group_key_encoding_contract("canonical tuple extent overflow"))?
    };
    let allocator = out.allocator().clone();
    allocator.reserve_operation("reserve canonical tuple component", || {
        out.try_reserve_exact(count)
    })?;
    encode_nullable_nested(array, row, out, "tuple component")
}

trait KeyByteSink {
    fn push_byte(&mut self, value: u8) -> ExecutionResult<()>;
    fn extend_bytes(&mut self, values: &[u8]) -> ExecutionResult<()>;
    fn float32(&mut self, bits: u32) -> ExecutionResult<()> {
        self.extend_bytes(&bits.to_le_bytes())
    }
    fn float64(&mut self, bits: u64) -> ExecutionResult<()> {
        self.extend_bytes(&bits.to_le_bytes())
    }
}

impl KeyByteSink for Vec<u8> {
    fn push_byte(&mut self, value: u8) -> ExecutionResult<()> {
        self.push(value);
        Ok(())
    }

    fn extend_bytes(&mut self, values: &[u8]) -> ExecutionResult<()> {
        self.extend_from_slice(values);
        Ok(())
    }
}

impl KeyByteSink for AggregateVec<u8> {
    fn push_byte(&mut self, value: u8) -> ExecutionResult<()> {
        if self.len() == self.capacity() {
            return Err(group_key_encoding_contract(
                "canonical group-key byte reservation was too small",
            ));
        }
        self.push(value);
        Ok(())
    }

    fn extend_bytes(&mut self, values: &[u8]) -> ExecutionResult<()> {
        if values.len() > self.capacity().saturating_sub(self.len()) {
            return Err(group_key_encoding_contract(
                "canonical group-key byte reservation was too small",
            ));
        }
        self.extend_from_slice(values);
        Ok(())
    }
}

struct ComparingKeyByteSink<'a, const CONTENT: bool> {
    expected: &'a [u8],
    offset: usize,
    equal: bool,
}

impl<const CONTENT: bool> KeyByteSink for ComparingKeyByteSink<'_, CONTENT> {
    fn push_byte(&mut self, value: u8) -> ExecutionResult<()> {
        self.extend_bytes(&[value])
    }

    fn float32(&mut self, bits: u32) -> ExecutionResult<()> {
        if CONTENT {
            let end = self.offset.saturating_add(4);
            self.equal &= self.expected.get(self.offset..end).is_some_and(|bytes| {
                content_f32_bits(f32::from_le_bytes(
                    bytes.try_into().expect("fixed float width"),
                )) == content_f32_bits(f32::from_bits(bits))
            });
            self.offset = end;
            Ok(())
        } else {
            self.extend_bytes(&bits.to_le_bytes())
        }
    }
    fn float64(&mut self, bits: u64) -> ExecutionResult<()> {
        if CONTENT {
            let end = self.offset.saturating_add(8);
            self.equal &= self.expected.get(self.offset..end).is_some_and(|bytes| {
                content_f64_bits(f64::from_le_bytes(
                    bytes.try_into().expect("fixed float width"),
                )) == content_f64_bits(f64::from_bits(bits))
            });
            self.offset = end;
            Ok(())
        } else {
            self.extend_bytes(&bits.to_le_bytes())
        }
    }
    fn extend_bytes(&mut self, values: &[u8]) -> ExecutionResult<()> {
        let end = self.offset.saturating_add(values.len());
        if self.equal && self.expected.get(self.offset..end) != Some(values) {
            self.equal = false;
        }
        self.offset = end;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn canonical_group_key_equals(
    array: &ArrayRef,
    row: usize,
    expected: &[u8],
) -> ExecutionResult<bool> {
    if array.is_null(row) {
        return Ok(false);
    }
    let mut sink = ComparingKeyByteSink::<false> {
        expected,
        offset: 0,
        equal: true,
    };
    encode_group_key_non_null_value(array, row, &mut sink)?;
    Ok(sink.equal && sink.offset == expected.len())
}

/// Compare one normalized complex component using the original nullable
/// framing and cooperative canonical walker. Ordinary STRING/BINARY keys use
/// value-arrays batch equality instead of this nested-value author.
#[cfg(test)]
pub(crate) fn canonical_nullable_equals_observed(
    array: &ArrayRef,
    row: usize,
    expected: &[u8],
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<bool> {
    canonical_nullable_equals_with_policy_observed::<false>(array, row, None, expected, checkpoint)
}

pub(crate) fn canonical_nullable_equals_with_policy_observed<const CONTENT: bool>(
    array: &ArrayRef,
    row: usize,
    declaration: Option<&novarocks_scalar_types::ValueTypeRef>,
    expected: &[u8],
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<bool> {
    checkpoint()?;
    let mut sink = ComparingKeyByteSink::<CONTENT> {
        expected,
        offset: 0,
        equal: true,
    };
    let mut work = ObservedCanonicalKeyWork::new(checkpoint);
    encode_nullable_nested_with_policy::<CONTENT, false, false, _, _>(
        array,
        row,
        declaration,
        &mut sink,
        "tuple component",
        &mut work,
    )?;
    checkpoint()?;
    Ok(sink.equal && sink.offset == expected.len())
}

/// Encode a nested SQL key or its observable representative with the original
/// nullable-component framing. The declaration supplies all temporal leaves.
pub(crate) fn append_temporal_nullable_tracked_observed<
    const CONTENT: bool,
    const REPRESENTATIVE: bool,
>(
    array: &ArrayRef,
    row: usize,
    declaration: &novarocks_scalar_types::ValueTypeRef,
    out: &mut AggregateVec<u8>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    checkpoint()?;
    let mut work = ObservedCanonicalKeyWork::new(checkpoint);
    let count = if array.is_null(row) {
        1
    } else {
        5usize
            .checked_add(encoded_group_key_non_null_len_with(array, row, &mut work)?)
            .ok_or_else(group_key_request_arithmetic)?
    };
    let allocator = out.allocator().clone();
    allocator.reserve_operation("reserve temporal tuple component", || {
        out.try_reserve_exact(count)
    })?;
    encode_nullable_nested_with_policy::<CONTENT, REPRESENTATIVE, false, _, _>(
        array,
        row,
        Some(declaration),
        out,
        "tuple component",
        &mut work,
    )?;
    checkpoint()
}

struct HashingKeyByteSink {
    hash: u64,
}

impl HashingKeyByteSink {
    fn new(seed: u64) -> Self {
        Self {
            hash: seed ^ 0xcbf29ce484222325,
        }
    }

    fn finish(self) -> u64 {
        self.hash
    }
}

impl KeyByteSink for HashingKeyByteSink {
    fn push_byte(&mut self, value: u8) -> ExecutionResult<()> {
        self.hash ^= value as u64;
        self.hash = self.hash.wrapping_mul(0x100000001b3);
        Ok(())
    }

    fn extend_bytes(&mut self, values: &[u8]) -> ExecutionResult<()> {
        for value in values {
            self.push_byte(*value)?;
        }
        Ok(())
    }
}

fn canonical_group_key_hash_with_seed(
    array: &ArrayRef,
    row: usize,
    seed: u64,
) -> ExecutionResult<Option<u64>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let mut sink = HashingKeyByteSink::new(seed);
    encode_group_key_non_null_value(array, row, &mut sink)?;
    Ok(Some(sink.finish()))
}

pub(crate) fn canonical_group_key_fnv_hash(
    array: &ArrayRef,
    row: usize,
) -> ExecutionResult<Option<u64>> {
    canonical_group_key_hash_with_seed(array, row, 0)
}

struct Crc32KeyByteSink {
    crc: u32,
}

impl Crc32KeyByteSink {
    fn new() -> Self {
        Self { crc: 0xffff_ffff }
    }

    fn finish(self) -> u32 {
        self.crc ^ 0xffff_ffff
    }
}

impl KeyByteSink for Crc32KeyByteSink {
    fn push_byte(&mut self, value: u8) -> ExecutionResult<()> {
        self.crc ^= value as u32;
        for _ in 0..8 {
            self.crc = if self.crc & 1 != 0 {
                (self.crc >> 1) ^ 0xedb8_8320
            } else {
                self.crc >> 1
            };
        }
        Ok(())
    }

    fn extend_bytes(&mut self, values: &[u8]) -> ExecutionResult<()> {
        for value in values {
            self.push_byte(*value)?;
        }
        Ok(())
    }
}

pub(crate) fn canonical_group_key_crc32_hash(
    array: &ArrayRef,
    row: usize,
) -> ExecutionResult<Option<u32>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let mut sink = Crc32KeyByteSink::new();
    encode_group_key_non_null_value(array, row, &mut sink)?;
    Ok(Some(sink.finish()))
}

/// Legacy callers retain the same byte author without adding a runtime
/// control dependency. The observed entry points instantiate this same walk.
trait CanonicalKeyWork {
    fn step(&mut self) -> ExecutionResult<()>;
    fn push<S: KeyByteSink>(&mut self, out: &mut S, byte: u8) -> ExecutionResult<()> {
        out.push_byte(byte)
    }
    fn extend<S: KeyByteSink>(&mut self, out: &mut S, bytes: &[u8]) -> ExecutionResult<()>;
    fn float32<S: KeyByteSink>(&mut self, out: &mut S, bits: u32) -> ExecutionResult<()> {
        self.step()?;
        out.float32(bits)
    }
    fn float64<S: KeyByteSink>(&mut self, out: &mut S, bits: u64) -> ExecutionResult<()> {
        self.step()?;
        out.float64(bits)
    }
}
struct UnobservedCanonicalKeyWork;
impl CanonicalKeyWork for UnobservedCanonicalKeyWork {
    fn step(&mut self) -> ExecutionResult<()> {
        Ok(())
    }
    fn extend<S: KeyByteSink>(&mut self, out: &mut S, bytes: &[u8]) -> ExecutionResult<()> {
        out.extend_bytes(bytes)
    }
}
struct ObservedCanonicalKeyWork<'a> {
    checkpoint: &'a dyn Fn() -> ExecutionResult<()>,
    pending_nodes: usize,
    pending_bytes: usize,
}
impl<'a> ObservedCanonicalKeyWork<'a> {
    fn new(checkpoint: &'a dyn Fn() -> ExecutionResult<()>) -> Self {
        Self {
            checkpoint,
            pending_nodes: 0,
            pending_bytes: 0,
        }
    }
}
impl CanonicalKeyWork for ObservedCanonicalKeyWork<'_> {
    fn push<S: KeyByteSink>(&mut self, out: &mut S, byte: u8) -> ExecutionResult<()> {
        self.extend(out, &[byte])
    }
    fn step(&mut self) -> ExecutionResult<()> {
        self.pending_nodes += 1;
        if self.pending_nodes == 256 {
            self.pending_nodes = 0;
            self.pending_bytes = 0;
            (self.checkpoint)()?;
        }
        Ok(())
    }
    fn extend<S: KeyByteSink>(&mut self, out: &mut S, mut bytes: &[u8]) -> ExecutionResult<()> {
        while !bytes.is_empty() {
            let length = (64 * 1024 - self.pending_bytes).min(bytes.len());
            out.extend_bytes(&bytes[..length])?;
            self.pending_bytes += length;
            bytes = &bytes[length..];
            if self.pending_bytes == 64 * 1024 {
                (self.checkpoint)()?;
                self.pending_bytes = 0;
                self.pending_nodes = 0;
            }
        }
        Ok(())
    }
}

fn encode_group_key_non_null_value<S: KeyByteSink>(
    array: &ArrayRef,
    row: usize,
    out: &mut S,
) -> ExecutionResult<()> {
    encode_group_key_non_null_value_with(array, row, out, &mut UnobservedCanonicalKeyWork)
}
fn encode_nullable_nested<S: KeyByteSink>(
    array: &ArrayRef,
    row: usize,
    out: &mut S,
    context: &'static str,
) -> ExecutionResult<()> {
    encode_nullable_nested_with(array, row, out, context, &mut UnobservedCanonicalKeyWork)
}
fn encoded_group_key_non_null_len(array: &ArrayRef, row: usize) -> ExecutionResult<usize> {
    encoded_group_key_non_null_len_with(array, row, &mut UnobservedCanonicalKeyWork)
}

/// Cooperative control on the original FNV canonical writer, including the
/// lengths computed recursively while encoding nested components.
pub(crate) fn canonical_group_key_fnv_hash_observed(
    array: &ArrayRef,
    row: usize,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<Option<u64>> {
    checkpoint()?;
    if array.is_null(row) {
        return Ok(None);
    }
    let mut sink = HashingKeyByteSink::new(0);
    let mut work = ObservedCanonicalKeyWork::new(checkpoint);
    encode_group_key_non_null_value_with(array, row, &mut sink, &mut work)?;
    checkpoint()?;
    Ok(Some(sink.finish()))
}

pub(crate) fn canonical_typed_group_key_hash_observed(
    array: &ArrayRef,
    row: usize,
    declaration: &novarocks_scalar_types::ValueTypeRef,
    crc: bool,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<Option<u64>> {
    checkpoint()?;
    if array.is_null(row) {
        if !declaration.nullable() {
            return Err(group_key_encoding_contract(
                "required partition key is NULL",
            ));
        }
        return Ok(None);
    }
    let mut work = ObservedCanonicalKeyWork::new(checkpoint);
    let hash = if crc {
        let mut sink = Crc32KeyByteSink::new();
        encode_group_key_non_null_value_with_policy::<false, false, false, _, _>(
            array,
            row,
            Some(declaration),
            &mut sink,
            &mut work,
        )?;
        u64::from(sink.finish())
    } else {
        let mut sink = HashingKeyByteSink::new(0);
        encode_group_key_non_null_value_with_policy::<false, false, false, _, _>(
            array,
            row,
            Some(declaration),
            &mut sink,
            &mut work,
        )?;
        sink.finish()
    };
    checkpoint()?;
    Ok(Some(hash))
}

/// NUMBER authors store one payload for each grouping identity. Partition
/// hashes consume that same payload after checking the declared leaf.
pub(super) fn checked_number_key_bytes(bytes: &[u8]) -> ExecutionResult<&[u8]> {
    novarocks_scalar_types::NumberRef::decode(bytes).map_err(group_key_encoding_contract)?;
    Ok(bytes)
}

/// Exact old tuple bytes, with bounded sizing and writing work. Bounded fixed
/// scalar leaves keep the original fast path; byte/nested values use the same
/// canonical walker with actual caller control, never a replacement codec.
pub(crate) fn append_canonical_nullable_tracked_observed(
    array: &ArrayRef,
    row: usize,
    out: &mut AggregateVec<u8>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    checkpoint()?;
    if matches!(
        array.data_type(),
        DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Timestamp(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..)
            | DataType::FixedSizeBinary(16)
    ) {
        append_canonical_nullable_tracked(array, row, out)?;
        return checkpoint();
    }
    let mut work = ObservedCanonicalKeyWork::new(checkpoint);
    let count = if array.is_null(row) {
        1
    } else {
        5usize
            .checked_add(encoded_group_key_non_null_len_with(array, row, &mut work)?)
            .ok_or_else(|| group_key_encoding_contract("canonical tuple extent overflow"))?
    };
    checkpoint()?;
    let allocator = out.allocator().clone();
    allocator.reserve_operation("reserve canonical tuple component", || {
        out.try_reserve_exact(count)
    })?;
    checkpoint()?;
    encode_nullable_nested_with(array, row, out, "tuple component", &mut work)?;
    checkpoint()
}

/// Content identity and stored representatives share the original canonical
/// framing and walker. Identity canonicalizes NaNs under the selected policy;
/// representatives retain the first actually admitted value's raw NaN bits
/// for exact typed export, without promising a global source order.
pub(crate) fn append_content_nullable_tracked_observed<
    const REPRESENTATIVE: bool,
    const NEUTRAL_BYTES: bool,
>(
    array: &ArrayRef,
    row: usize,
    out: &mut AggregateVec<u8>,
    checkpoint: &dyn Fn() -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    checkpoint()?;
    let mut work = ObservedCanonicalKeyWork::new(checkpoint);
    let count = if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        1
    } else {
        5usize
            .checked_add(if NEUTRAL_BYTES {
                fingerprint_fixed_len(array.data_type())
                    .map(Ok)
                    .unwrap_or_else(|| encoded_group_key_non_null_len_with(array, row, &mut work))?
            } else {
                encoded_group_key_non_null_len_with(array, row, &mut work)?
            })
            .ok_or_else(group_key_request_arithmetic)?
    };
    let allocator = out.allocator().clone();
    allocator.reserve_operation("reserve content tuple component", || {
        out.try_reserve_exact(count)
    })?;
    encode_nullable_nested_with_policy::<true, REPRESENTATIVE, NEUTRAL_BYTES, _, _>(
        array,
        row,
        None,
        out,
        "tuple component",
        &mut work,
    )?;
    checkpoint()
}

/// Borrow the original byte leaf value and its existing canonical frame.
/// Physical UTF8 offsets/view layouts share marker8; BinaryView shares the
/// original Binary marker20. LargeBinary deliberately keeps marker21.
/// Dictionary encoding is removed by the original typed preparation owner.
fn canonical_byte_value(
    array: &ArrayRef,
    row: usize,
) -> ExecutionResult<(&[u8], u8, &'static str)> {
    macro_rules! value {
        ($array:ty) => {
            array
                .as_any()
                .downcast_ref::<$array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "canonical byte value does not match its declared carrier",
                    )
                })?
                .value(row)
        };
    }
    Ok(match array.data_type() {
        DataType::Utf8 => (value!(StringArray).as_bytes(), 8, "Utf8"),
        DataType::LargeUtf8 => (value!(LargeStringArray).as_bytes(), 8, "LargeUtf8"),
        DataType::Utf8View => (value!(StringViewArray).as_bytes(), 8, "Utf8View"),
        DataType::Binary => (value!(BinaryArray), 20, "Binary"),
        DataType::BinaryView => (value!(BinaryViewArray), 20, "BinaryView"),
        DataType::LargeBinary => (value!(LargeBinaryArray), 21, "LargeBinary"),
        _ => {
            return Err(group_key_encoding_contract(
                "canonical byte value requires a byte carrier",
            ));
        }
    })
}

fn encode_group_key_non_null_value_with<S: KeyByteSink, W: CanonicalKeyWork>(
    array: &ArrayRef,
    row: usize,
    out: &mut S,
    work: &mut W,
) -> ExecutionResult<()> {
    encode_group_key_non_null_value_with_policy::<false, false, false, _, _>(
        array, row, None, out, work,
    )
}
// Extra fixed K carriers need fingerprint bytes but do not alter the old
// grouping codec or the encoded complex storage representation.
fn fingerprint_fixed_len(ty: &DataType) -> Option<usize> {
    Some(match ty {
        DataType::UInt8 => 2,
        DataType::UInt16 => 3,
        DataType::UInt32 => 5,
        DataType::UInt64 => 9,
        DataType::Date64 | DataType::Time64(_) | DataType::Duration(_) => 9,
        DataType::Time32(_) => 5,
        DataType::FixedSizeBinary(width) if *width != 16 => {
            5usize.checked_add(usize::try_from(*width).ok()?)?
        }
        _ => return None,
    })
}
fn encode_fingerprint_fixed<S: KeyByteSink, W: CanonicalKeyWork>(
    array: &ArrayRef,
    row: usize,
    out: &mut S,
    work: &mut W,
) -> ExecutionResult<bool> {
    macro_rules! scalar {
        ($ty:ty, $marker:expr) => {{
            let values = array.as_any().downcast_ref::<$ty>().ok_or_else(|| {
                group_key_encoding_contract("fingerprint scalar carrier mismatch")
            })?;
            work.push(out, $marker)?;
            work.extend(out, &values.value(row).to_le_bytes())?;
        }};
    }
    match array.data_type() {
        DataType::UInt8 => scalar!(arrow::array::UInt8Array, 22),
        DataType::UInt16 => scalar!(arrow::array::UInt16Array, 23),
        DataType::UInt32 => scalar!(arrow::array::UInt32Array, 24),
        DataType::UInt64 => scalar!(arrow::array::UInt64Array, 25),
        DataType::Date64 => scalar!(arrow::array::Date64Array, 26),
        DataType::Time32(TimeUnit::Second) => scalar!(arrow::array::Time32SecondArray, 27),
        DataType::Time32(TimeUnit::Millisecond) => {
            scalar!(arrow::array::Time32MillisecondArray, 28)
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            scalar!(arrow::array::Time64MicrosecondArray, 29)
        }
        DataType::Time64(TimeUnit::Nanosecond) => scalar!(arrow::array::Time64NanosecondArray, 30),
        DataType::Duration(TimeUnit::Second) => scalar!(arrow::array::DurationSecondArray, 31),
        DataType::Duration(TimeUnit::Millisecond) => {
            scalar!(arrow::array::DurationMillisecondArray, 32)
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            scalar!(arrow::array::DurationMicrosecondArray, 33)
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            scalar!(arrow::array::DurationNanosecondArray, 34)
        }
        DataType::FixedSizeBinary(width) if *width != 16 => {
            let values = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    group_key_encoding_contract("fingerprint fixed binary carrier mismatch")
                })?;
            work.push(out, 35)?;
            work.extend(out, &width.to_le_bytes())?;
            work.extend(out, values.value(row))?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn encode_group_key_non_null_value_with_policy<
    const CONTENT: bool,
    const REPRESENTATIVE: bool,
    const NEUTRAL_BYTES: bool,
    S: KeyByteSink,
    W: CanonicalKeyWork,
>(
    array: &ArrayRef,
    row: usize,
    declaration: Option<&novarocks_scalar_types::ValueTypeRef>,
    out: &mut S,
    work: &mut W,
) -> ExecutionResult<()> {
    work.step()?;
    if let Some(ty) = declaration.and_then(novarocks_scalar_types::ValueTypeRef::temporal) {
        use novarocks_scalar_types::TemporalCarrier;
        let nullable = declaration.expect("temporal declaration").nullable();
        let values = novarocks_value_arrays::decode::PreparedTemporalArray::bind(
            ty,
            array.as_ref(),
            nullable,
        )
        .map_err(ExecutionFailure::from_domain)?;
        let value = values
            .value(row)
            .map_err(ExecutionFailure::from_domain)?
            .ok_or_else(|| group_key_encoding_contract("temporal value unexpectedly NULL"))?;
        if matches!(array.data_type(), DataType::FixedSizeBinary(..)) {
            let form = if CONTENT || REPRESENTATIVE {
                value.to_carrier(ty)
            } else {
                value.relation_carrier(ty)
            }
            .map_err(group_key_encoding_contract)?;
            let bytes: &[u8] = match &form {
                TemporalCarrier::ZonedTime(bytes) => bytes,
                TemporalCarrier::Wide(bytes) => bytes,
                TemporalCarrier::ZonedTimestamp(bytes) => bytes,
                _ => {
                    return Err(group_key_encoding_contract(
                        "unexpected temporal fixed carrier",
                    ));
                }
            };
            work.push(out, 35)?;
            work.extend(
                out,
                &group_key_component_len(bytes.len(), "temporal carrier")?.to_le_bytes(),
            )?;
            return work.extend(out, bytes);
        }
    }
    if NEUTRAL_BYTES && encode_fingerprint_fixed(array, row, out, work)? {
        return Ok(());
    }
    match array.data_type() {
        DataType::Boolean => {
            let arr = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast BooleanArray while encoding group key",
                    )
                })?;
            work.push(out, 1)?;
            work.push(out, arr.value(row) as u8)?;
            Ok(())
        }
        DataType::Int8 => {
            let arr = array
                .as_any()
                .downcast_ref::<arrow::array::Int8Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Int8Array while encoding group key",
                    )
                })?;
            work.push(out, 2)?;
            work.extend(out, &arr.value(row).to_le_bytes())?;
            Ok(())
        }
        DataType::Int16 => {
            let arr = array
                .as_any()
                .downcast_ref::<arrow::array::Int16Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Int16Array while encoding group key",
                    )
                })?;
            work.push(out, 3)?;
            work.extend(out, &arr.value(row).to_le_bytes())?;
            Ok(())
        }
        DataType::Int32 => {
            let arr = array
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Int32Array while encoding group key",
                    )
                })?;
            work.push(out, 4)?;
            work.extend(out, &arr.value(row).to_le_bytes())?;
            Ok(())
        }
        DataType::Int64 => {
            let arr = array
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Int64Array while encoding group key",
                    )
                })?;
            work.push(out, 5)?;
            work.extend(out, &arr.value(row).to_le_bytes())?;
            Ok(())
        }
        DataType::Float32 => {
            let arr = array
                .as_any()
                .downcast_ref::<arrow::array::Float32Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Float32Array while encoding group key",
                    )
                })?;
            work.push(out, 6)?;
            work.float32(
                out,
                if CONTENT {
                    if REPRESENTATIVE {
                        arr.value(row).to_bits()
                    } else {
                        content_f32_bits(arr.value(row))
                    }
                } else {
                    canonical_f32_bits(arr.value(row))
                },
            )?;
            Ok(())
        }
        DataType::Float64 => {
            let arr = array
                .as_any()
                .downcast_ref::<arrow::array::Float64Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Float64Array while encoding group key",
                    )
                })?;
            work.push(out, 7)?;
            work.float64(
                out,
                if CONTENT {
                    if REPRESENTATIVE {
                        arr.value(row).to_bits()
                    } else {
                        content_f64_bits(arr.value(row))
                    }
                } else {
                    canonical_f64_bits(arr.value(row))
                },
            )?;
            Ok(())
        }
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::BinaryView
        | DataType::LargeBinary => {
            let (value, marker, component) = canonical_byte_value(array, row)?;
            if declaration.is_some_and(|ty| {
                ty.domain() == Some(novarocks_scalar_types::ValueLogicalType::Number)
            }) {
                checked_number_key_bytes(value)?;
            }
            let len = group_key_component_len(value.len(), component)?;
            work.push(
                out,
                if NEUTRAL_BYTES && marker == 21 {
                    20
                } else {
                    marker
                },
            )?;
            work.extend(out, &len.to_le_bytes())?;
            work.extend(out, value)?;
            Ok(())
        }
        DataType::Date32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Date32Array while encoding group key",
                    )
                })?;
            work.push(out, 9)?;
            work.extend(out, &arr.value(row).to_le_bytes())?;
            Ok(())
        }
        DataType::Timestamp(unit, _) => {
            let marker = match unit {
                TimeUnit::Second => 10_u8,
                TimeUnit::Millisecond => 11_u8,
                TimeUnit::Microsecond => 12_u8,
                TimeUnit::Nanosecond => 13_u8,
            };
            let value = match unit {
                TimeUnit::Second => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .ok_or_else(|| {
                            group_key_encoding_contract(
                                "failed to downcast TimestampSecondArray while encoding group key",
                            )
                        })?;
                    arr.value(row)
                }
                TimeUnit::Millisecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .ok_or_else(|| {
                            group_key_encoding_contract("failed to downcast TimestampMillisecondArray while encoding group key")
                        })?;
                    arr.value(row)
                }
                TimeUnit::Microsecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .ok_or_else(|| {
                            group_key_encoding_contract("failed to downcast TimestampMicrosecondArray while encoding group key")
                        })?;
                    arr.value(row)
                }
                TimeUnit::Nanosecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| {
                            group_key_encoding_contract("failed to downcast TimestampNanosecondArray while encoding group key")
                        })?;
                    arr.value(row)
                }
            };
            work.push(out, marker)?;
            work.extend(out, &value.to_le_bytes())?;
            Ok(())
        }
        DataType::Decimal128(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Decimal128Array while encoding group key",
                    )
                })?;
            work.push(out, 14)?;
            work.extend(out, &arr.value(row).to_le_bytes())?;
            Ok(())
        }
        DataType::Decimal256(_, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast Decimal256Array while encoding group key",
                    )
                })?;
            work.push(out, 19)?;
            work.extend(out, &arr.value(row).to_le_bytes())?;
            Ok(())
        }
        DataType::FixedSizeBinary(width) if *width == largeint::LARGEINT_BYTE_WIDTH => {
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast FixedSizeBinaryArray while encoding group key",
                    )
                })?;
            if arr.value_length() != 16 {
                return Err(group_key_encoding_contract(
                    "canonical LARGEINT key has a foreign physical width",
                ));
            }
            let fixed: [u8; 16] = arr
                .value(row)
                .try_into()
                .expect("checked canonical LARGEINT physical width");
            let value = i128::from_be_bytes(fixed);
            work.push(out, 15)?;
            work.extend(out, &value.to_le_bytes())?;
            Ok(())
        }
        DataType::List(_) => {
            let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                group_key_encoding_contract("failed to downcast ListArray while encoding group key")
            })?;
            let offsets = list.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let values = list.values();
            work.push(out, 16)?;
            let len = group_key_component_len(end.saturating_sub(start), "List")?;
            work.extend(out, &len.to_le_bytes())?;
            for idx in start..end {
                encode_nullable_nested_with_policy::<CONTENT, REPRESENTATIVE, NEUTRAL_BYTES, _, _>(
                    values,
                    idx,
                    declaration.and_then(|ty| ty.child_type_at(0)),
                    out,
                    "group key list item",
                    work,
                )?;
            }
            Ok(())
        }
        DataType::Struct(_) => {
            let struct_arr = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast StructArray while encoding group key",
                    )
                })?;
            work.push(out, 17)?;
            let field_count = group_key_component_len(struct_arr.num_columns(), "Struct")?;
            work.extend(out, &field_count.to_le_bytes())?;
            for (index, column) in struct_arr.columns().iter().enumerate() {
                encode_nullable_nested_with_policy::<CONTENT, REPRESENTATIVE, NEUTRAL_BYTES, _, _>(
                    column,
                    row,
                    declaration.and_then(|ty| ty.child_type_at(index)),
                    out,
                    "group key struct field",
                    work,
                )?;
            }
            Ok(())
        }
        DataType::Map(_, _) => {
            let map = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                group_key_encoding_contract("failed to downcast MapArray while encoding group key")
            })?;
            let offsets = map.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let entries = map.entries();
            let keys = entries.column(0).clone();
            let values = entries.column(1).clone();
            work.push(out, 18)?;
            let len = group_key_component_len(end.saturating_sub(start), "Map")?;
            work.extend(out, &len.to_le_bytes())?;
            for idx in start..end {
                encode_nullable_nested_with_policy::<CONTENT, REPRESENTATIVE, NEUTRAL_BYTES, _, _>(
                    &keys,
                    idx,
                    declaration.and_then(|ty| ty.child_type_at(0)),
                    out,
                    "group key map key",
                    work,
                )?;
                encode_nullable_nested_with_policy::<CONTENT, REPRESENTATIVE, NEUTRAL_BYTES, _, _>(
                    &values,
                    idx,
                    declaration.and_then(|ty| ty.child_type_at(1)),
                    out,
                    "group key map value",
                    work,
                )?;
            }
            Ok(())
        }
        other => Err(group_key_encoding_contract(format_args!(
            "group key encode unsupported input type: {:?}",
            other
        ))),
    }
}

fn encode_nullable_nested_with<S: KeyByteSink, W: CanonicalKeyWork>(
    array: &ArrayRef,
    row: usize,
    out: &mut S,
    context: &'static str,
    work: &mut W,
) -> ExecutionResult<()> {
    encode_nullable_nested_with_policy::<false, false, false, _, _>(
        array, row, None, out, context, work,
    )
}
fn encode_nullable_nested_with_policy<
    const CONTENT: bool,
    const REPRESENTATIVE: bool,
    const NEUTRAL_BYTES: bool,
    S: KeyByteSink,
    W: CanonicalKeyWork,
>(
    array: &ArrayRef,
    row: usize,
    declaration: Option<&novarocks_scalar_types::ValueTypeRef>,
    out: &mut S,
    context: &'static str,
    work: &mut W,
) -> ExecutionResult<()> {
    work.step()?;
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        if declaration.is_some_and(|ty| {
            !ty.nullable()
                && (ty.temporal().is_some()
                    || ty.domain() == Some(novarocks_scalar_types::ValueLogicalType::Number))
        }) {
            return Err(group_key_encoding_contract(
                "required partition key is NULL",
            ));
        }
        work.push(out, 0)?;
        return Ok(());
    }
    work.push(out, 1)?;
    let len = if NEUTRAL_BYTES {
        fingerprint_fixed_len(array.data_type())
            .map(Ok)
            .unwrap_or_else(|| encoded_group_key_non_null_len_with(array, row, work))?
    } else {
        encoded_group_key_non_null_len_with(array, row, work)?
    };
    let len = group_key_component_len(len, context)?;
    work.extend(out, &len.to_le_bytes())?;
    encode_group_key_non_null_value_with_policy::<CONTENT, REPRESENTATIVE, NEUTRAL_BYTES, _, _>(
        array,
        row,
        declaration,
        out,
        work,
    )
}

fn encoded_group_key_non_null_len_with<W: CanonicalKeyWork>(
    array: &ArrayRef,
    row: usize,
    work: &mut W,
) -> ExecutionResult<usize> {
    work.step()?;
    let fixed = match array.data_type() {
        DataType::Boolean | DataType::Int8 => Some(2),
        DataType::Int16 => Some(3),
        DataType::Int32 | DataType::Float32 | DataType::Date32 => Some(5),
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(_, _) => Some(9),
        DataType::Decimal128(_, _) => Some(17),
        DataType::Decimal256(_, _) => Some(33),
        DataType::FixedSizeBinary(width) if *width == largeint::LARGEINT_BYTE_WIDTH => Some(17),
        DataType::FixedSizeBinary(width) if matches!(*width, 10 | 12 | 14) => {
            fingerprint_fixed_len(array.data_type())
        }
        _ => None,
    };
    if let Some(fixed) = fixed {
        return Ok(fixed);
    }
    match array.data_type() {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::BinaryView
        | DataType::LargeBinary => {
            let (value, _, component) = canonical_byte_value(array, row)?;
            group_key_component_len(value.len(), component)?;
            checked_encoded_len_add(5, value.len())
        }
        DataType::List(_) => {
            let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                group_key_encoding_contract("failed to downcast ListArray while sizing group key")
            })?;
            let offsets = list.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let values = list.values();
            nested_sequence_encoded_len_with(values, start..end, 5, work)
        }
        DataType::Struct(_) => {
            let values = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    group_key_encoding_contract(
                        "failed to downcast StructArray while sizing group key",
                    )
                })?;
            values.columns().iter().try_fold(5usize, |total, column| {
                nested_value_encoded_len_with(column, row, work)
                    .and_then(|len| checked_encoded_len_add(total, len))
            })
        }
        DataType::Map(_, _) => {
            let map = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                group_key_encoding_contract("failed to downcast MapArray while sizing group key")
            })?;
            let offsets = map.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let entries = map.entries();
            let keys = entries.column(0);
            let values = entries.column(1);
            (start..end).try_fold(5usize, |total, index| {
                let key_len = nested_value_encoded_len_with(keys, index, work)?;
                let value_len = nested_value_encoded_len_with(values, index, work)?;
                checked_encoded_len_add(total, key_len)
                    .and_then(|total| checked_encoded_len_add(total, value_len))
            })
        }
        other => Err(group_key_encoding_contract(format_args!(
            "group key encode unsupported input type: {:?}",
            other
        ))),
    }
}

fn nested_sequence_encoded_len_with<W: CanonicalKeyWork>(
    values: &ArrayRef,
    mut rows: std::ops::Range<usize>,
    initial: usize,
    work: &mut W,
) -> ExecutionResult<usize> {
    rows.try_fold(initial, |total, row| {
        nested_value_encoded_len_with(values, row, work)
            .and_then(|len| checked_encoded_len_add(total, len))
    })
}

fn nested_value_encoded_len_with<W: CanonicalKeyWork>(
    array: &ArrayRef,
    row: usize,
    work: &mut W,
) -> ExecutionResult<usize> {
    work.step()?;
    if matches!(array.data_type(), DataType::Null) || array.is_null(row) {
        Ok(1)
    } else {
        encoded_group_key_non_null_len_with(array, row, work)?
            .checked_add(5)
            .ok_or_else(group_key_request_arithmetic)
    }
}

fn checked_encoded_len_add(left: usize, right: usize) -> ExecutionResult<usize> {
    left.checked_add(right)
        .ok_or_else(group_key_request_arithmetic)
}

mod decode;
#[cfg(test)]
pub(crate) use decode::decode_group_key_rows;
pub(crate) use decode::decode_group_key_rows_construction;

struct EncodedCursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

/// Borrow the original nullable component frame without inventing a second
/// tuple parser in a key store. The payload remains the canonical author's
/// non-NULL group-key encoding, not an Arrow value or a physical value layout.
pub(crate) fn canonical_component_payload(bytes: &[u8]) -> ExecutionResult<Option<&[u8]>> {
    let (_, representative) = canonical_component_forms(bytes)?;
    let mut cursor = EncodedCursor::new(representative);
    let payload = cursor.read_nested()?;
    cursor.finish()?;
    Ok(payload)
}

pub(super) fn canonical_component_forms(bytes: &[u8]) -> ExecutionResult<(&[u8], &[u8])> {
    if bytes.first() != Some(&2) {
        return Ok((bytes, bytes));
    }
    let mut cursor = EncodedCursor::new(bytes);
    cursor.expect_marker(2)?;
    let key_len = cursor.read_u32()? as usize;
    let end = cursor
        .offset
        .checked_add(key_len)
        .ok_or_else(group_key_request_arithmetic)?;
    let key = bytes
        .get(cursor.offset..end)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| group_key_decoding_contract("truncated temporal comparison key"))?;
    let representative = bytes
        .get(end..)
        .filter(|representative| !representative.is_empty())
        .ok_or_else(|| group_key_decoding_contract("missing temporal key representative"))?;
    Ok((key, representative))
}

impl<'a> EncodedCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn expect_marker(&mut self, expected: u8) -> ExecutionResult<()> {
        let actual = self.read_u8()?;
        if actual != expected {
            return Err(group_key_decoding_contract(format_args!(
                "canonical group-key marker mismatch: expected {expected}, got {actual}"
            )));
        }
        Ok(())
    }

    fn read_u8(&mut self) -> ExecutionResult<u8> {
        let value = *self
            .bytes
            .get(self.offset)
            .ok_or_else(|| group_key_decoding_contract("truncated canonical group key"))?;
        self.offset += 1;
        Ok(value)
    }

    fn read_u32(&mut self) -> ExecutionResult<u32> {
        let bytes = self.read_slice(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("u32 bytes")))
    }

    fn read_slice(&mut self, len: usize) -> ExecutionResult<&'a [u8]> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or_else(|| group_key_decoding_contract("canonical group-key cursor overflow"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| group_key_decoding_contract("truncated canonical group key"))?;
        self.offset = end;
        Ok(value)
    }

    fn read_nested(&mut self) -> ExecutionResult<Option<&'a [u8]>> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => {
                let len = self.read_u32()? as usize;
                self.read_slice(len).map(Some)
            }
            marker => Err(group_key_decoding_contract(format_args!(
                "invalid canonical nested marker: {marker}"
            ))),
        }
    }

    fn finish(&self) -> ExecutionResult<()> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(group_key_decoding_contract(
                "trailing bytes in canonical group key",
            ))
        }
    }
}

#[cfg(test)]
mod tests;
