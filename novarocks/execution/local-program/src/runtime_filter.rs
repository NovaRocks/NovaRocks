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

//! Closed, immutable runtime-filter declarations. The session and its mutable
//! artifacts are bound separately when a task instance is installed.
//!
//! This module is also the single owner of the canonical membership artifact
//! schema: its bytes and SHA-256 digest are what a static membership contract
//! carries, and Execution derives its runtime schema from the same encoding.

use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;

use arrow_schema::{DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DataType, TimeUnit};
use novarocks_scalar_types::LARGEINT_BYTE_WIDTH;
use sha2::{Digest, Sha256};

#[path = "runtime_filter/order_keys.rs"]
mod order_keys;
pub use order_keys::FilterOrderKeys;
#[path = "runtime_filter/sites.rs"]
mod sites;
pub use sites::{AggregateTopNFilters, ScanFilterConsumers};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterNullSemantics {
    NeverMatches,
    NullSafeEqual,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterSortDirection {
    Ascending,
    Descending,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterNullOrder {
    First,
    Last,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FilterOrderKey {
    pub value_type: novarocks_scalar_types::FunctionValueType,
    pub direction: FilterSortDirection,
    pub null_order: FilterNullOrder,
}

/// The original v1 single-key comparator/order framing. Each caller supplies
/// its existing type visitor and observes the same individual key bytes; the
/// fixed headers and trailer retain the original observation boundaries.
pub fn single_key_ordered_filter_digests_observed<E>(
    direction: FilterSortDirection,
    null_order: FilterNullOrder,
    visit_key_type: impl FnOnce(&mut dyn FnMut(&[u8]) -> Result<(), E>) -> Result<(), E>,
    mut observe: impl FnMut() -> Result<(), E>,
) -> Result<([u8; 32], [u8; 32]), E> {
    let mut comparator = Sha256::new();
    comparator.update(b"novarocks.runtime-filter.comparator");
    comparator.update(1_u16.to_be_bytes());
    let mut order = Sha256::new();
    order.update(b"novarocks.runtime-filter.order-contract");
    order.update(1_u16.to_be_bytes());
    let mut emit = |bytes: &[u8]| {
        for byte in bytes {
            observe()?;
            comparator.update([*byte]);
            order.update([*byte]);
        }
        Ok::<_, E>(())
    };
    emit(&1_u32.to_be_bytes())?;
    visit_key_type(&mut emit)?;
    emit(&[match direction {
        FilterSortDirection::Ascending => 1,
        FilterSortDirection::Descending => 2,
    }])?;
    emit(&[match null_order {
        FilterNullOrder::First => 1,
        FilterNullOrder::Last => 2,
    }])?;
    let comparator: [u8; 32] = comparator.finalize().into();
    order.update([1]);
    order.update(comparator);
    order.update(1_u16.to_be_bytes());
    Ok((comparator, order.finalize().into()))
}

/// Static payload domain of an ordered Scan filter. This admits no
/// array provenance, allocation capacity, or interpretation of nominal values.
/// Preparation and optional planner placement must use this same contract.
pub fn is_ordered_filter_flat_payload_type(
    value_type: &novarocks_scalar_types::FunctionValueType,
) -> bool {
    if value_type.value_type().temporal().is_some() {
        return true;
    }
    use novarocks_scalar_types::ValueKind;
    if value_type.logical_type() == novarocks_scalar_types::ValueLogicalType::LargeInt {
        return matches!(value_type.data_type(), DataType::FixedSizeBinary(16));
    }
    matches!(
        value_type.value_type().kind(),
        ValueKind::Scalar(_) | ValueKind::String | ValueKind::Binary
    ) && matches!(
        value_type.data_type(),
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Timestamp(_, _)
            | DataType::Decimal128(_, _)
    )
}

/// Physical encodings understood by the existing ordered scalar projection.
/// This predicate grants no nominal identity or source/storage authority.
pub fn is_aggregate_topn_key_carrier(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Date32
            | DataType::Timestamp(_, None)
            | DataType::Decimal128(_, _)
            | DataType::FixedSizeBinary(16)
    )
}

/// Installed single-key Aggregate TopN domain. A 16-byte carrier alone never
/// establishes LARGEINT; the complete declared semantic identity is required.
pub fn is_aggregate_topn_key_type(value_type: &novarocks_scalar_types::FunctionValueType) -> bool {
    if value_type.value_type().temporal().is_some() {
        return true;
    }
    use novarocks_scalar_types::ValueLogicalType;
    match value_type.logical_type() {
        ValueLogicalType::Physical => {
            is_aggregate_topn_key_carrier(value_type.data_type())
                && !matches!(value_type.data_type(), DataType::FixedSizeBinary(_))
        }
        ValueLogicalType::LargeInt => {
            matches!(value_type.data_type(), DataType::FixedSizeBinary(16))
        }
        _ => false,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StaticFilterContract {
    Membership {
        canonical: FilterMembershipSchema,
        value_type: novarocks_scalar_types::FunctionValueType,
    },
    Ordered {
        keys: FilterOrderKeys,
        comparator_digest: [u8; 32],
        contract_digest: [u8; 32],
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterReduction {
    SetUnion,
    TightenOrderedBound,
    MergeTopKSummary { k: NonZeroU32 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterProducerKind {
    Membership,
    OrderedBound,
    TopKSummary,
    FinalDomain,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterLateApplyGranularity {
    Row,
    Batch,
    RowGroup,
    Split,
    File,
}

/// CompleteOnce membership live delivery applies its sole complete snapshot
/// from the next batch boundary; MonotonicUpdates applies successive updates.
/// Activation does not change the channel's declared lifecycle or reduction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterConsumerActivation {
    BlockingSnapshot,
    NonBlockingLive {
        late_apply: FilterLateApplyGranularity,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StaticFilterProducer {
    binding_id: u32,
    channel_id: u32,
    kind: FilterProducerKind,
    contract: StaticFilterContract,
    reduction: FilterReduction,
    exact_true_build_input: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StaticFilterConsumer {
    binding_id: u32,
    channel_id: u32,
    activation: FilterConsumerActivation,
    contract: StaticFilterContract,
    reduction: FilterReduction,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaticFilterError {
    EmptyOrderedKeys,
    KindContractMismatch,
    ReductionContractMismatch,
    BlockingOrderedConsumer,
}

impl fmt::Display for StaticFilterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid static runtime filter: {self:?}")
    }
}

impl std::error::Error for StaticFilterError {}

impl StaticFilterContract {
    /// The membership contract over `data_type` keys, digested by the
    /// canonical membership schema. This is the only way a compiler obtains
    /// the digest a runtime consumer and producer verify.
    pub fn membership(
        value_type: &novarocks_scalar_types::FunctionValueType,
        null_semantics: FilterNullSemantics,
    ) -> Result<Self, FilterMembershipSchemaError> {
        if !is_semantic_filter_key_type(value_type) {
            return Err(FilterMembershipSchemaError::UnsupportedType);
        }
        let canonical = FilterMembershipSchema::try_new(value_type.data_type(), null_semantics)?;
        Ok(Self::Membership {
            canonical,
            value_type: value_type.clone(),
        })
    }

    /// Adopt the original immutable artifact and independent complete domain.
    /// No canonical bytes or type tree are rebuilt here.
    pub fn membership_from_canonical(
        canonical: FilterMembershipSchema,
        value_type: novarocks_scalar_types::FunctionValueType,
    ) -> Result<Self, StaticFilterError> {
        let contract = Self::Membership {
            canonical,
            value_type,
        };
        contract.validate()?;
        Ok(contract)
    }

    fn validate(&self) -> Result<(), StaticFilterError> {
        if matches!(self, Self::Membership { canonical, value_type } if !canonical.matches_layout(value_type.data_type()))
        {
            return Err(StaticFilterError::KindContractMismatch);
        }

        if matches!(self, Self::Ordered { keys, .. } if keys.is_empty()) {
            return Err(StaticFilterError::EmptyOrderedKeys);
        }
        Ok(())
    }
}

/// Domain tag that prefixes every canonical membership schema.
const MEMBERSHIP_SCHEMA_DOMAIN: &[u8] = b"novarocks.runtime-filter.artifact-schema";
/// The only canonical membership schema version.
const MEMBERSHIP_SCHEMA_VERSION: u8 = 1;

/// Why a membership schema could not be encoded or decoded. Each variant
/// carries the exact diagnostic Execution reports for it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterMembershipSchemaError {
    UnsupportedType,
    TimezoneLengthOverflow {
        required: usize,
        source: std::num::TryFromIntError,
    },
    DigestMismatch,
    Truncated,
    UnknownPrefix,
    InvalidNullSemantics,
    TrailingBytes,
    InvalidTimeUnit,
    TimezoneLengthDecodeOverflow {
        required: u32,
        source: std::num::TryFromIntError,
    },
    TimezoneNotUtf8(std::str::Utf8Error),
    InvalidTimezoneMetadata,
    InvalidDecimal,
    UnsupportedTypeTag,
    Resource(novarocks_scalar_types::owned_resources::layout::LayoutResourceError),
}

impl FilterMembershipSchemaError {
    pub const fn detail(self) -> &'static str {
        match self {
            Self::UnsupportedType => "unsupported membership schema type",
            Self::TimezoneLengthOverflow { .. } => {
                "membership schema timezone length overflows u32"
            }
            Self::DigestMismatch => "membership schema digest does not match canonical bytes",
            Self::Truncated => "truncated membership schema",
            Self::UnknownPrefix => "unknown canonical membership schema prefix",
            Self::InvalidNullSemantics => "invalid membership null semantics",
            Self::TrailingBytes => "membership schema has trailing bytes",
            Self::InvalidTimeUnit => "invalid timestamp time unit",
            Self::TimezoneLengthDecodeOverflow { .. } => "timestamp timezone length overflow",
            Self::TimezoneNotUtf8(_) => "timestamp timezone is not UTF-8",
            Self::InvalidTimezoneMetadata => "invalid timestamp timezone metadata",
            Self::InvalidDecimal => "invalid decimal schema metadata",
            Self::UnsupportedTypeTag => "unsupported membership schema type tag",
            Self::Resource(_) => "membership schema construction resource failure",
        }
    }
}

impl fmt::Display for FilterMembershipSchemaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.detail())
    }
}

impl std::error::Error for FilterMembershipSchemaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::TimezoneLengthOverflow { source, .. }
            | Self::TimezoneLengthDecodeOverflow { source, .. } => Some(source),
            Self::TimezoneNotUtf8(source) => Some(source),
            Self::Resource(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for FilterMembershipSchemaError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{
            FailureClass, FailureFact, FailureReason, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let (class, code) = match self {
            Self::UnsupportedType => (FailureClass::Invariant, 100),
            Self::TimezoneLengthOverflow { required, .. } => {
                return FailureFact::new(
                    FailureClass::Representation,
                    FailureReason::new(
                        domain::LOCAL_PROGRAM,
                        std::num::NonZeroU16::new(101).unwrap(),
                    ),
                )
                .with_representation(RepresentationFacts {
                    boundary: RepresentationBoundary::SingleOutput,
                    layout: RepresentationLayout {
                        domain: domain::LOCAL_PROGRAM,
                        code: std::num::NonZeroU16::new(101).unwrap(),
                    },
                    required: u64::try_from(*required).ok(),
                    extent_limit: Some(u32::MAX as u64),
                    representable_prefix: None,
                });
            }
            Self::DigestMismatch => (FailureClass::Data, 102),
            Self::Truncated => (FailureClass::Data, 103),
            Self::UnknownPrefix => (FailureClass::Data, 104),
            Self::InvalidNullSemantics => (FailureClass::Data, 105),
            Self::TrailingBytes => (FailureClass::Data, 106),
            Self::InvalidTimeUnit => (FailureClass::Data, 107),
            Self::TimezoneLengthDecodeOverflow { .. } => (FailureClass::Data, 108),
            Self::TimezoneNotUtf8(_) => (FailureClass::Data, 109),
            Self::InvalidTimezoneMetadata => (FailureClass::Data, 110),
            Self::InvalidDecimal => (FailureClass::Data, 111),
            Self::UnsupportedTypeTag => (FailureClass::Data, 112),
            Self::Resource(source) => return source.failure_fact(),
        };
        FailureFact::new(
            class,
            FailureReason::new(
                domain::LOCAL_PROGRAM,
                std::num::NonZeroU16::new(code).unwrap(),
            ),
        )
    }
}
impl novarocks_failure_types::OuterFailureProjection for FilterMembershipSchemaError {}
impl From<novarocks_scalar_types::owned_resources::layout::LayoutResourceError>
    for FilterMembershipSchemaError
{
    fn from(error: novarocks_scalar_types::owned_resources::layout::LayoutResourceError) -> Self {
        Self::Resource(error)
    }
}

/// The canonical schema of one membership artifact: its key type and NULL
/// semantics, their canonical bytes, and the SHA-256 digest of those bytes.
#[derive(Clone, Debug)]
pub struct FilterMembershipSchema {
    data_type: DataType,
    null_semantics: FilterNullSemantics,
    canonical_bytes: Arc<[u8]>,
    digest: [u8; 32],
    _storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
impl PartialEq for FilterMembershipSchema {
    fn eq(&self, other: &Self) -> bool {
        self.data_type == other.data_type
            && self.null_semantics == other.null_semantics
            && self.canonical_bytes == other.canonical_bytes
            && self.digest == other.digest
    }
}
impl Eq for FilterMembershipSchema {}

impl FilterMembershipSchema {
    pub fn try_new(
        data_type: &DataType,
        null_semantics: FilterNullSemantics,
    ) -> Result<Self, FilterMembershipSchemaError> {
        Self::try_new_observed::<FilterMembershipSchemaError>(
            data_type,
            null_semantics,
            |_| Ok(()),
            |_| Ok(()),
        )
    }

    /// Construct the canonical artifact under the original caller's request
    /// and work observers. Artifact bytes describe only physical key encoding;
    /// the complete execution value binding is retained by its channel owner.
    pub fn try_new_observed<E>(
        data_type: &DataType,
        null_semantics: FilterNullSemantics,
        request: impl FnMut(std::alloc::Layout) -> Result<(), E>,
        work: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Self, E>
    where
        E: From<FilterMembershipSchemaError>
            + From<novarocks_scalar_types::owned_resources::layout::LayoutResourceError>,
    {
        Self::try_new_with_storage_observed(
            data_type,
            null_semantics,
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            request,
            work,
        )
    }

    /// The canonical bytes and reused carrier backing retain only their
    /// actual construction/source lifetimes, independently of a channel.
    pub fn try_new_with_storage_observed<E>(
        data_type: &DataType,
        null_semantics: FilterNullSemantics,
        storage: novarocks_scalar_types::ValueTypeStorageLifetime,
        mut request: impl FnMut(std::alloc::Layout) -> Result<(), E>,
        mut work: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Self, E>
    where
        E: From<FilterMembershipSchemaError>
            + From<novarocks_scalar_types::owned_resources::layout::LayoutResourceError>,
    {
        use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};
        let data_type = membership_value_encoding(data_type);
        let mut length = MEMBERSHIP_SCHEMA_DOMAIN
            .len()
            .checked_add(2)
            .ok_or(LayoutResourceError::Arithmetic)?;
        work(MEMBERSHIP_SCHEMA_DOMAIN.len() + 2)?;
        visit_filter_key_type::<E>(data_type, |bytes| {
            work(bytes.len())?;
            length = length
                .checked_add(bytes.len())
                .ok_or(LayoutResourceError::Arithmetic)?;
            Ok(())
        })?;
        let backing =
            std::alloc::Layout::array::<u8>(length).map_err(|_| LayoutResourceError::Arithmetic)?;
        request(backing)?;
        let mut canonical = Vec::with_capacity(length);
        work(MEMBERSHIP_SCHEMA_DOMAIN.len() + 1)?;
        canonical.extend_from_slice(MEMBERSHIP_SCHEMA_DOMAIN);
        canonical.push(MEMBERSHIP_SCHEMA_VERSION);
        visit_filter_key_type::<E>(data_type, |bytes| {
            work(bytes.len())?;
            canonical.extend_from_slice(bytes);
            Ok(())
        })?;
        work(1)?;
        canonical.push(match null_semantics {
            FilterNullSemantics::NeverMatches => 1,
            FilterNullSemantics::NullSafeEqual => 2,
        });
        work(canonical.len())?;
        let digest = Sha256::digest(&canonical).into();
        request(arc_layout(backing)?)?;
        work(1)?;
        Ok(Self {
            data_type: data_type.clone(),
            null_semantics,
            canonical_bytes: canonical.into(),
            digest,
            _storage: storage,
        })
    }

    /// Strictly decode canonical bytes whose digest must be `expected_digest`.
    pub fn from_canonical(
        canonical_bytes: impl AsRef<[u8]>,
        expected_digest: [u8; 32],
    ) -> Result<Self, FilterMembershipSchemaError> {
        let canonical = canonical_bytes.as_ref();
        let digest: [u8; 32] = Sha256::digest(canonical).into();
        if digest != expected_digest {
            return Err(FilterMembershipSchemaError::DigestMismatch);
        }
        let mut cursor = SchemaCursor {
            remaining: canonical,
        };
        if cursor.take(MEMBERSHIP_SCHEMA_DOMAIN.len())? != MEMBERSHIP_SCHEMA_DOMAIN
            || cursor.u8()? != MEMBERSHIP_SCHEMA_VERSION
        {
            return Err(FilterMembershipSchemaError::UnknownPrefix);
        }
        let data_type = decode_filter_key_type(&mut cursor)?;
        let null_semantics = match cursor.u8()? {
            1 => FilterNullSemantics::NeverMatches,
            2 => FilterNullSemantics::NullSafeEqual,
            _ => return Err(FilterMembershipSchemaError::InvalidNullSemantics),
        };
        if !cursor.remaining.is_empty() {
            return Err(FilterMembershipSchemaError::TrailingBytes);
        }
        Ok(Self {
            data_type,
            null_semantics,
            canonical_bytes: Arc::from(canonical),
            digest,
            _storage: novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        })
    }

    /// Match the signed Arrow layout to this artifact's existing value encoding.
    pub fn matches_layout(&self, data_type: &DataType) -> bool {
        &self.data_type == membership_value_encoding(data_type)
    }

    pub const fn data_type(&self) -> &DataType {
        &self.data_type
    }

    pub const fn null_semantics(&self) -> FilterNullSemantics {
        self.null_semantics
    }

    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical_bytes
    }

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

struct SchemaCursor<'a> {
    remaining: &'a [u8],
}

impl<'a> SchemaCursor<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], FilterMembershipSchemaError> {
        let (value, remaining) = self
            .remaining
            .split_at_checked(length)
            .ok_or(FilterMembershipSchemaError::Truncated)?;
        self.remaining = remaining;
        Ok(value)
    }

    fn u8(&mut self) -> Result<u8, FilterMembershipSchemaError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, FilterMembershipSchemaError> {
        Ok(u32::from_be_bytes(
            self.take(4)?
                .try_into()
                .expect("schema cursor guarantees four bytes"),
        ))
    }
}

fn membership_value_encoding(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Utf8View => &DataType::Utf8,
        _ => data_type,
    }
}

/// Append the canonical encoding of one runtime-filter key type. Membership
/// schemas and ordered contract keys share this one type vocabulary.
pub fn encode_filter_key_type(
    data_type: &DataType,
    output: &mut Vec<u8>,
) -> Result<(), FilterMembershipSchemaError> {
    visit_filter_key_type(data_type, |bytes| {
        output.extend_from_slice(bytes);
        Ok(())
    })
}

/// Whether the canonical membership schema can represent this physical key.
/// Planner placement and preparation share the canonical encoder's domain.
// Design: ADR-0236 (docs/adr/ADR-0236-installed-optimization-domains-and-partition-rank-retention.md)
pub fn is_semantic_filter_key_type(value_type: &novarocks_scalar_types::FunctionValueType) -> bool {
    if matches!(
        value_type.data_type(),
        DataType::FixedSizeBinary(10 | 12 | 14)
    ) {
        return value_type.value_type().temporal().is_some();
    }
    is_filter_key_type(value_type.data_type())
}

pub fn is_filter_key_type(data_type: &DataType) -> bool {
    visit_filter_key_type::<FilterMembershipSchemaError>(data_type, |_| Ok(())).is_ok()
}

/// Typed ordered comparators have a separate nominal tag. Equal-width
/// timestamp, time and interval payloads never share a comparator identity.
pub fn temporal_order_key_type_bytes(temporal: novarocks_scalar_types::TemporalType) -> [u8; 5] {
    use novarocks_scalar_types::TemporalType;
    match temporal {
        TemporalType::Time(p) => [14, 1, p.digits(), 0, 0],
        TemporalType::TimeWithTimeZone(p) => [14, 2, p.digits(), 0, 0],
        TemporalType::Timestamp(p) => [14, 3, p.digits(), 0, 0],
        TemporalType::TimestampWithTimeZone(p) => [14, 4, p.digits(), 0, 0],
        TemporalType::Interval(q) => [
            14,
            5 + q.start() as u8,
            q.end() as u8,
            q.leading_precision(),
            q.fractional_precision().digits(),
        ],
    }
}

pub fn visit_ordered_filter_key_type<E: From<FilterMembershipSchemaError>>(
    data_type: &DataType,
    temporal: Option<novarocks_scalar_types::TemporalType>,
    mut write: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    match temporal {
        Some(declaration) => {
            if data_type != &declaration.carrier() {
                return Err(FilterMembershipSchemaError::UnsupportedType.into());
            }
            write(&temporal_order_key_type_bytes(declaration))
        }
        None if matches!(
            data_type,
            DataType::FixedSizeBinary(10 | 12 | 14) | DataType::Float32 | DataType::Float64
        ) =>
        {
            Err(FilterMembershipSchemaError::UnsupportedType.into())
        }
        None => visit_filter_key_type(data_type, write),
    }
}

/// Visit canonical physical key bytes without allocating a shadow buffer.
/// Membership and ordered artifact encoders share this exact vocabulary.
pub fn visit_filter_key_type<E: From<FilterMembershipSchemaError>>(
    data_type: &DataType,
    mut write: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    // The schema tag names the value encoding of the separately declared key.
    match membership_value_encoding(data_type) {
        DataType::Boolean => write(&[1])?,
        DataType::Int8 => write(&[2])?,
        DataType::Int16 => write(&[3])?,
        DataType::Int32 => write(&[4])?,
        DataType::Int64 => write(&[5])?,
        DataType::FixedSizeBinary(width) if *width == LARGEINT_BYTE_WIDTH => write(&[6])?,
        DataType::FixedSizeBinary(width @ (10 | 12 | 14)) => write(&[13, *width as u8])?,
        DataType::Float32 => write(&[7])?,
        DataType::Float64 => write(&[8])?,
        DataType::Utf8 => write(&[9])?,
        DataType::Date32 => write(&[10])?,
        DataType::Timestamp(unit, timezone) => {
            write(&[
                11,
                match unit {
                    TimeUnit::Second => 1,
                    TimeUnit::Millisecond => 2,
                    TimeUnit::Microsecond => 3,
                    TimeUnit::Nanosecond => 4,
                },
            ])?;
            match timezone {
                Some(timezone) => {
                    write(&[1])?;
                    let length = u32::try_from(timezone.len()).map_err(|source| {
                        FilterMembershipSchemaError::TimezoneLengthOverflow {
                            required: timezone.len(),
                            source,
                        }
                    })?;
                    write(&length.to_be_bytes())?;
                    write(timezone.as_bytes())?;
                }
                None => write(&[0])?,
            }
        }
        DataType::Decimal128(precision, scale)
            if *precision != 0
                && *precision <= DECIMAL128_MAX_PRECISION
                && *scale <= DECIMAL128_MAX_SCALE
                && (*scale <= 0 || (*scale as u8) <= *precision) =>
        {
            write(&[12, *precision, *scale as u8])?;
        }
        _ => return Err(FilterMembershipSchemaError::UnsupportedType.into()),
    }
    Ok(())
}

fn decode_filter_key_type(
    cursor: &mut SchemaCursor<'_>,
) -> Result<DataType, FilterMembershipSchemaError> {
    match cursor.u8()? {
        1 => Ok(DataType::Boolean),
        2 => Ok(DataType::Int8),
        3 => Ok(DataType::Int16),
        4 => Ok(DataType::Int32),
        5 => Ok(DataType::Int64),
        6 => Ok(DataType::FixedSizeBinary(LARGEINT_BYTE_WIDTH)),
        13 => match cursor.u8()? {
            width @ (10 | 12 | 14) => Ok(DataType::FixedSizeBinary(i32::from(width))),
            _ => Err(FilterMembershipSchemaError::UnsupportedType),
        },
        7 => Ok(DataType::Float32),
        8 => Ok(DataType::Float64),
        9 => Ok(DataType::Utf8),
        10 => Ok(DataType::Date32),
        11 => {
            let unit = match cursor.u8()? {
                1 => TimeUnit::Second,
                2 => TimeUnit::Millisecond,
                3 => TimeUnit::Microsecond,
                4 => TimeUnit::Nanosecond,
                _ => return Err(FilterMembershipSchemaError::InvalidTimeUnit),
            };
            let timezone = match cursor.u8()? {
                0 => None,
                1 => {
                    let required = cursor.u32()?;
                    let length = usize::try_from(required).map_err(|source| {
                        FilterMembershipSchemaError::TimezoneLengthDecodeOverflow {
                            required,
                            source,
                        }
                    })?;
                    Some(
                        std::str::from_utf8(cursor.take(length)?)
                            .map_err(FilterMembershipSchemaError::TimezoneNotUtf8)?
                            .into(),
                    )
                }
                _ => return Err(FilterMembershipSchemaError::InvalidTimezoneMetadata),
            };
            Ok(DataType::Timestamp(unit, timezone))
        }
        12 => {
            let precision = cursor.u8()?;
            let scale = cursor.u8()? as i8;
            if precision == 0
                || precision > DECIMAL128_MAX_PRECISION
                || scale > DECIMAL128_MAX_SCALE
                || (scale > 0 && scale as u8 > precision)
            {
                return Err(FilterMembershipSchemaError::InvalidDecimal);
            }
            Ok(DataType::Decimal128(precision, scale))
        }
        _ => Err(FilterMembershipSchemaError::UnsupportedTypeTag),
    }
}

impl StaticFilterProducer {
    pub fn try_new(
        binding_id: u32,
        channel_id: u32,
        kind: FilterProducerKind,
        contract: StaticFilterContract,
        reduction: FilterReduction,
    ) -> Result<Self, StaticFilterError> {
        contract.validate()?;
        let valid = matches!(
            (kind, &contract, reduction),
            (
                FilterProducerKind::Membership | FilterProducerKind::FinalDomain,
                StaticFilterContract::Membership { .. },
                FilterReduction::SetUnion,
            ) | (
                FilterProducerKind::OrderedBound,
                StaticFilterContract::Ordered { .. },
                FilterReduction::TightenOrderedBound,
            ) | (
                FilterProducerKind::TopKSummary,
                StaticFilterContract::Ordered { .. },
                FilterReduction::MergeTopKSummary { .. },
            )
        );
        if !valid {
            return Err(StaticFilterError::KindContractMismatch);
        }
        Ok(Self {
            binding_id,
            channel_id,
            kind,
            contract,
            reduction,
            exact_true_build_input: false,
        })
    }

    /// The checked, keyless presence signal of an actual hash-join build input.
    pub fn with_exact_true_build_input(mut self) -> Result<Self, StaticFilterError> {
        if self.kind != FilterProducerKind::Membership
            || !matches!(
                &self.contract,
                StaticFilterContract::Membership { canonical, value_type }
                    if value_type.data_type() == &DataType::Boolean
                        && !value_type.nullable()
                        && canonical.null_semantics() == FilterNullSemantics::NullSafeEqual
            )
        {
            return Err(StaticFilterError::KindContractMismatch);
        }
        self.exact_true_build_input = true;
        Ok(self)
    }

    pub const fn is_exact_true_build_input(&self) -> bool {
        self.exact_true_build_input
    }

    pub const fn binding_id(&self) -> u32 {
        self.binding_id
    }

    pub const fn channel_id(&self) -> u32 {
        self.channel_id
    }

    pub const fn kind(&self) -> FilterProducerKind {
        self.kind
    }

    pub const fn contract(&self) -> &StaticFilterContract {
        &self.contract
    }

    pub const fn reduction(&self) -> FilterReduction {
        self.reduction
    }
}

impl StaticFilterConsumer {
    pub fn try_new(
        binding_id: u32,
        channel_id: u32,
        activation: FilterConsumerActivation,
        contract: StaticFilterContract,
        reduction: FilterReduction,
    ) -> Result<Self, StaticFilterError> {
        contract.validate()?;
        if matches!(activation, FilterConsumerActivation::BlockingSnapshot)
            && matches!(contract, StaticFilterContract::Ordered { .. })
        {
            return Err(StaticFilterError::BlockingOrderedConsumer);
        }
        let valid = matches!(
            (&contract, reduction),
            (
                StaticFilterContract::Membership { .. },
                FilterReduction::SetUnion,
            ) | (
                StaticFilterContract::Ordered { .. },
                FilterReduction::TightenOrderedBound | FilterReduction::MergeTopKSummary { .. },
            )
        );
        if !valid {
            return Err(StaticFilterError::ReductionContractMismatch);
        }
        Ok(Self {
            binding_id,
            channel_id,
            activation,
            contract,
            reduction,
        })
    }

    pub const fn binding_id(&self) -> u32 {
        self.binding_id
    }

    pub const fn channel_id(&self) -> u32 {
        self.channel_id
    }

    pub const fn activation(&self) -> FilterConsumerActivation {
        self.activation
    }

    pub const fn contract(&self) -> &StaticFilterContract {
        &self.contract
    }

    pub const fn reduction(&self) -> FilterReduction {
        self.reduction
    }
}
