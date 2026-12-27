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

//! Typed membership keys shared by build streams and Worker reductions.
//! A collector owns its keys. No Arrow buffer or dictionary survives append.

use arrow::{array::ArrayRef, datatypes::DataType};
use hashbrown::{Equivalent, HashSet};
use sha2::{Digest, Sha256};

use super::{
    RuntimeFilterContractViolationKind, RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
    contribution::{
        MembershipContributionEncodingError as Error, MembershipValues, ValueDomainDelta,
        contract_error, type_description, visit_membership,
    },
    feedback_domain::{RuntimeFilterFeedbackDomain as Domain, supports_enclosing_bounds},
};

pub fn empty_membership_values(data_type: &DataType) -> Option<MembershipValues> {
    Some(match data_type {
        DataType::Boolean => MembershipValues::boolean([]),
        DataType::Int8 => MembershipValues::int8([]),
        DataType::Int16 => MembershipValues::int16([]),
        DataType::Int32 => MembershipValues::int32([]),
        DataType::Int64 => MembershipValues::int64([]),
        DataType::FixedSizeBinary(16) => MembershipValues::large_int([]),
        DataType::FixedSizeBinary(width @ (10 | 12 | 14)) => MembershipValues::Temporal {
            carrier_width: *width,
            values: Default::default(),
        },
        DataType::Float32 => MembershipValues::float32([]),
        DataType::Float64 => MembershipValues::float64([]),
        DataType::Utf8 => MembershipValues::utf8(std::iter::empty::<String>()),
        DataType::Date32 => MembershipValues::date32([]),
        DataType::Timestamp(unit, timezone) => {
            MembershipValues::timestamp(*unit, timezone.as_ref().map(|value| value.to_string()), [])
        }
        DataType::Decimal128(precision, scale) => {
            MembershipValues::decimal128(*precision, *scale, []).ok()?
        }
        _ => return None,
    })
}

/// Hash the original typed key. The installed schema determines its variant
/// and codec metadata. Floats use the original canonical bits for equality.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum MembershipKey<S = String> {
    Signed(i128),
    Float32(u32),
    Float64(u64),
    Temporal([u8; 12]),
    Text(S),
}

impl MembershipKey {
    fn signed(&self) -> i128 {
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

#[derive(Debug, Default)]
pub struct MembershipBounds {
    pub lower: Option<MembershipKey>,
    pub upper: Option<MembershipKey>,
}

impl MembershipBounds {
    pub fn prepare<'a>(&self, keys: impl Iterator<Item = &'a MembershipKey>) -> Self {
        let Some((lower, upper)) = keys.fold(None, |bounds, key| {
            Some(match bounds {
                Some((lower, upper)) => (key.min(lower), key.max(upper)),
                None => (key, key),
            })
        }) else {
            return Self::default();
        };
        self.prepare_extrema(lower, upper)
    }

    pub fn prepare_extrema(&self, lower: &MembershipKey, upper: &MembershipKey) -> Self {
        Self {
            lower: self
                .lower
                .as_ref()
                .is_none_or(|old| lower < old)
                .then(|| lower.clone()),
            upper: self
                .upper
                .as_ref()
                .is_none_or(|old| upper > old)
                .then(|| upper.clone()),
        }
    }

    pub fn has_update(&self) -> bool {
        self.lower.is_some() || self.upper.is_some()
    }

    pub fn apply(&mut self, update: Self) {
        if update.lower.is_some() {
            self.lower = update.lower;
        }
        if update.upper.is_some() {
            self.upper = update.upper;
        }
    }
}

pub fn for_each_key(values: MembershipValues, mut accept: impl FnMut(MembershipKey)) {
    macro_rules! signed {
        ($values:expr) => {
            $values
                .into_iter()
                .map(|value| MembershipKey::Signed(i128::from(value)))
                .for_each(&mut accept)
        };
    }
    match values {
        MembershipValues::Boolean(values) => values
            .into_iter()
            .map(|value| MembershipKey::Signed(i128::from(u8::from(value))))
            .for_each(&mut accept),
        MembershipValues::Int8(values) => signed!(values),
        MembershipValues::Int16(values) => signed!(values),
        MembershipValues::Int32(values) | MembershipValues::Date32(values) => signed!(values),
        MembershipValues::Int64(values) | MembershipValues::Timestamp { values, .. } => {
            signed!(values)
        }
        MembershipValues::LargeInt(values) | MembershipValues::Decimal128 { values, .. } => {
            signed!(values)
        }
        MembershipValues::Float32(values) => values
            .into_iter()
            .map(|value| MembershipKey::Float32(value.bits()))
            .for_each(accept),
        MembershipValues::Float64(values) => values
            .into_iter()
            .map(|value| MembershipKey::Float64(value.bits()))
            .for_each(accept),
        MembershipValues::Utf8(values) => {
            values.into_iter().map(MembershipKey::Text).for_each(accept)
        }
        MembershipValues::Temporal { values, .. } => values
            .into_iter()
            .map(MembershipKey::Temporal)
            .for_each(accept),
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
        MembershipValues::Float32(_)
        | MembershipValues::Float64(_)
        | MembershipValues::Temporal { .. } => {
            return None;
        }
    })
}

pub fn ordered_values<'a>(
    declaration: &MembershipValues,
    keys: impl Iterator<Item = &'a MembershipKey>,
) -> MembershipValues {
    macro_rules! signed {
        ($variant:ident, $type:ty) => {
            MembershipValues::$variant(keys.map(|key| key.signed() as $type).collect())
        };
    }
    // Every key is constructed from a validated input of this exact type.
    match declaration {
        MembershipValues::Boolean(_) => {
            MembershipValues::boolean(keys.map(|key| key.signed() != 0))
        }
        MembershipValues::Int8(_) => signed!(Int8, i8),
        MembershipValues::Int16(_) => signed!(Int16, i16),
        MembershipValues::Int32(_) => signed!(Int32, i32),
        MembershipValues::Int64(_) => signed!(Int64, i64),
        MembershipValues::LargeInt(_) => signed!(LargeInt, i128),
        MembershipValues::Date32(_) => signed!(Date32, i32),
        MembershipValues::Timestamp { unit, timezone, .. } => MembershipValues::Timestamp {
            unit: *unit,
            timezone: timezone.clone(),
            values: keys.map(|key| key.signed() as i64).collect(),
        },
        MembershipValues::Decimal128 {
            precision, scale, ..
        } => MembershipValues::Decimal128 {
            precision: *precision,
            scale: *scale,
            values: keys.map(MembershipKey::signed).collect(),
        },
        MembershipValues::Float32(_) => MembershipValues::float32(keys.map(|key| match key {
            MembershipKey::Float32(bits) => f32::from_bits(*bits),
            _ => unreachable!("validated membership type owns the index"),
        })),
        MembershipValues::Float64(_) => MembershipValues::float64(keys.map(|key| match key {
            MembershipKey::Float64(bits) => f64::from_bits(*bits),
            _ => unreachable!("validated membership type owns the index"),
        })),
        MembershipValues::Utf8(_) => MembershipValues::utf8(keys.map(|key| match key {
            MembershipKey::Text(value) => value.clone(),
            _ => unreachable!("validated membership type owns the index"),
        })),
        MembershipValues::Temporal { carrier_width, .. } => MembershipValues::Temporal {
            carrier_width: *carrier_width,
            values: keys
                .map(|key| match key {
                    MembershipKey::Temporal(value) => *value,
                    _ => unreachable!("validated membership type owns the index"),
                })
                .collect(),
        },
    }
}

impl<S: AsRef<str>> MembershipKey<S> {
    fn borrowed(&self) -> MembershipKey<&str> {
        match self {
            Self::Signed(value) => MembershipKey::Signed(*value),
            Self::Float32(bits) => MembershipKey::Float32(*bits),
            Self::Float64(bits) => MembershipKey::Float64(*bits),
            Self::Temporal(bytes) => MembershipKey::Temporal(*bytes),
            Self::Text(value) => MembershipKey::Text(value.as_ref()),
        }
    }

    fn into_key(self) -> MembershipKey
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
impl Equivalent<MembershipKey> for MembershipKey<&str> {
    fn equivalent(&self, other: &MembershipKey) -> bool {
        *self == other.borrowed()
    }
}

type ArtifactSize = fn(&RuntimeFilterMembershipSchema, usize, usize, bool) -> Option<usize>;

/// Per-binding terminal capabilities. The Worker supplies the size function
/// shared with its exact artifact materializer. A zero artifact or feedback
/// budget means that consumer is absent. Local-only results need no wire cap.
#[derive(Clone, Copy, Debug)]
pub struct MembershipLimits {
    max_artifact_bytes: usize,
    max_feedback_bytes: usize,
    max_result_bytes: usize,
    artifact_minimum: ArtifactSize,
    retained_bytes: usize,
    range_rows: usize,
    framed: bool,
    feedback_bounds: bool,
}

impl MembershipLimits {
    pub fn new(
        max_artifact_bytes: usize,
        max_feedback_bytes: usize,
        max_result_bytes: usize,
        artifact_minimum: ArtifactSize,
    ) -> Self {
        // Trino 484 DynamicFilterConfig, non-pre-partitioned input. The
        // actual value encodings already limit useful distinct keys.
        Self {
            max_artifact_bytes,
            max_feedback_bytes,
            max_result_bytes,
            artifact_minimum,
            retained_bytes: 4 * 1024 * 1024,
            range_rows: 100_000,
            framed: false,
            feedback_bounds: true,
        }
    }

    /// Trino 484 uses a smaller per-driver budget for pre-partitioned input.
    pub fn pre_partitioned(self) -> Self {
        Self {
            retained_bytes: 200 * 1024,
            range_rows: 30_000,
            ..self
        }
    }

    pub fn with_feedback_bounds(self, enabled: bool) -> Self {
        Self {
            feedback_bounds: enabled,
            ..self
        }
    }

    pub(super) fn framed(frame_bytes: usize, measure: ArtifactSize) -> Self {
        Self {
            framed: true,
            retained_bytes: usize::MAX,
            ..Self::new(frame_bytes, 0, 0, measure)
        }
    }

    fn exact_fits(
        &self,
        schema: &RuntimeFilterMembershipSchema,
        values_size: usize,
        count: usize,
        contains_null: bool,
    ) -> bool {
        if self.max_result_bytes != 0
            && !Domain::task_exact_fits(values_size, self.max_result_bytes).unwrap_or(false)
        {
            return false;
        }
        (self.max_feedback_bytes != 0
            && Domain::exact_fits(values_size, self.max_feedback_bytes).unwrap_or(false))
            || (self.max_artifact_bytes != 0
                && (self.artifact_minimum)(schema, values_size, count, contains_null)
                    .is_some_and(|size| size <= self.max_artifact_bytes))
    }
}

#[derive(Debug, Default)]
struct Exact {
    keys: HashSet<MembershipKey>,
    utf8_bytes: usize,
}

// hashbrown reports usable capacity, excluding the empty buckets needed by
// open addressing. Estimate its power-of-two table and one control byte per
// bucket, without charging the input column or borrowed duplicate strings.
fn table_bytes(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    capacity
        .next_power_of_two()
        .saturating_mul(size_of::<MembershipKey>() + 1)
}

impl Exact {
    fn insertion_bytes(&self, utf8_bytes: usize) -> usize {
        let capacity = self.keys.capacity();
        let current = table_bytes(capacity);
        // During growth the old backing survives until rehashing completes.
        let growth = if self.keys.len() == capacity {
            if capacity == 0 {
                table_bytes(3)
            } else {
                current.saturating_mul(2)
            }
        } else {
            0
        };
        current.saturating_add(growth).saturating_add(utf8_bytes)
    }
}

#[derive(Debug)]
enum State {
    Exact(Exact),
    Bounds(MembershipBounds),
    All,
}

/// The Driver passes this owned domain to its Task. Each merge consumes the
/// incoming domain, so an accepted partition can never be mistaken for an
/// empty input simply because its keys are being merged outside the lock.
// Design: ADR-0421 (docs/adr/ADR-0421-collect-join-membership-by-task.md)
#[derive(Debug)]
pub struct MembershipCollector {
    schema: RuntimeFilterMembershipSchema,
    declaration: MembershipValues,
    limits: MembershipLimits,
    state: State,
    contains_null: bool,
    rows_seen: usize,
}

impl MembershipCollector {
    pub fn new(
        schema: RuntimeFilterMembershipSchema,
        limits: MembershipLimits,
    ) -> Result<Self, Error> {
        let declaration = empty_membership_values(schema.data_type())
            .ok_or_else(|| Error::UnsupportedType(type_description(schema.data_type())))?;
        let mut collector = Self {
            schema,
            declaration,
            limits,
            state: State::Exact(Exact::default()),
            contains_null: false,
            rows_seen: 0,
        };
        if !limits.framed && !collector.fits(0, 0) {
            collector.state = State::All;
        }
        Ok(collector)
    }

    pub fn schema(&self) -> &RuntimeFilterMembershipSchema {
        &self.schema
    }

    pub fn is_all(&self) -> bool {
        matches!(self.state, State::All)
    }

    pub fn retained_bytes(&self) -> usize {
        match &self.state {
            State::Exact(exact) => {
                table_bytes(exact.keys.capacity()).saturating_add(exact.utf8_bytes)
            }
            State::Bounds(bounds) => bounds
                .lower
                .iter()
                .chain(bounds.upper.iter())
                .map(|key| size_of::<MembershipKey>() + key.utf8_len())
                .sum(),
            State::All => 0,
        }
    }

    fn fits(&self, count: usize, utf8_bytes: usize) -> bool {
        self.declaration
            .encoded_len_for_count(count, utf8_bytes)
            .is_ok_and(|size| {
                self.limits
                    .exact_fits(&self.schema, size, count, self.contains_null)
            })
    }

    fn include_null(&mut self) {
        if !self.contains_null
            && (self.limits.framed
                || self.schema.null_semantics() == RuntimeFilterNullSemantics::NullSafeEqual)
        {
            self.contains_null = true;
            // A NULL-only artifact carries the typed value header, unlike an
            // empty artifact. A framed producer checks the final frame itself.
            if !self.limits.framed
                && let State::Exact(exact) = &self.state
                && exact.keys.is_empty()
                && !self.fits(0, 0)
            {
                self.state = State::All;
            }
        }
    }

    /// This is also called after All for carrier checks. No further keys are
    /// looked up or retained once collection has stopped.
    pub fn append(&mut self, array: &ArrayRef) -> Result<(), Error> {
        self.rows_seen = self.rows_seen.saturating_add(array.len());
        if self.rows_seen > self.limits.range_rows && matches!(self.state, State::Bounds(_)) {
            self.state = State::All;
        }
        let schema = self.schema.clone();
        visit_membership(&schema, array, self.is_all(), |value| {
            if let Some(key) = value {
                self.include(key)?;
            } else {
                self.include_null();
            }
            Ok(self.is_all())
        })
    }

    fn can_collect_bounds(&self) -> bool {
        self.limits.feedback_bounds
            && self.limits.max_feedback_bytes != 0
            && self.rows_seen <= self.limits.range_rows
            && supports_enclosing_bounds(&self.declaration)
    }

    fn widen(&mut self) {
        let State::Exact(exact) = &self.state else {
            return;
        };
        self.state = if self.can_collect_bounds() {
            State::Bounds(MembershipBounds::default().prepare(exact.keys.iter()))
        } else {
            State::All
        };
    }

    fn include<S: AsRef<str> + Into<String>>(
        &mut self,
        key: MembershipKey<S>,
    ) -> Result<(), Error> {
        let borrowed = key.borrowed();
        let text_len = match borrowed {
            MembershipKey::Text(text) => text.len(),
            _ => 0,
        };
        if let State::Exact(exact) = &self.state {
            if exact.keys.contains(&borrowed) {
                return Ok(());
            }
            let utf8_bytes = exact.utf8_bytes.saturating_add(text_len);
            if exact.insertion_bytes(utf8_bytes) <= self.limits.retained_bytes
                && self.fits(exact.keys.len() + 1, utf8_bytes)
            {
                let State::Exact(exact) = &mut self.state else {
                    unreachable!()
                };
                exact.keys.try_reserve(1).map_err(|_| {
                    contract_error(
                        RuntimeFilterContractViolationKind::ResourceLimit,
                        "cannot grow runtime-filter membership set",
                    )
                })?;
                exact.keys.insert(key.into_key());
                exact.utf8_bytes = utf8_bytes;
                return Ok(());
            }
            self.widen();
        }
        if let State::Bounds(bounds) = &mut self.state {
            let lower = bounds
                .lower
                .as_ref()
                .is_none_or(|old| borrowed < old.borrowed());
            let upper = bounds
                .upper
                .as_ref()
                .is_none_or(|old| borrowed > old.borrowed());
            if lower || upper {
                let size = |replace: bool, old: &Option<MembershipKey>| {
                    if replace {
                        text_len
                    } else {
                        old.as_ref().map_or(0, MembershipKey::utf8_len)
                    }
                };
                let retained = size(lower, &bounds.lower)
                    .saturating_add(size(upper, &bounds.upper))
                    .saturating_add(2 * size_of::<MembershipKey>());
                if retained > self.limits.retained_bytes {
                    self.state = State::All;
                    return Ok(());
                }
                let key = key.into_key();
                if lower && upper {
                    bounds.lower = Some(key.clone());
                    bounds.upper = Some(key);
                } else if lower {
                    bounds.lower = Some(key);
                } else {
                    bounds.upper = Some(key);
                }
            }
        }
        Ok(())
    }

    /// Both reductions consume owned keys. The Driver's row limit covers
    /// scans of the source, not visits to a completed set.
    pub fn union(&mut self, other: Self) -> Result<(), Error> {
        if self.schema.digest() != other.schema.digest() {
            return Err(contract_error(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "different membership schemas in the same union",
            ));
        }
        self.rows_seen = 0;
        if self.is_all() {
            return Ok(());
        }
        if other.contains_null {
            self.include_null();
        }
        match other.state {
            State::All => self.state = State::All,
            State::Bounds(bounds) => {
                self.widen();
                for key in bounds.lower.into_iter().chain(bounds.upper) {
                    self.include(key)?;
                }
            }
            State::Exact(mut incoming) => {
                // Keep the larger table when it can be used as-is. This also
                // lets an empty receiver take the first allocation by move.
                if let State::Exact(exact) = &self.state
                    && incoming.keys.len() > exact.keys.len()
                    && self.fits(incoming.keys.len(), incoming.utf8_bytes)
                    && let State::Exact(exact) = &mut self.state
                {
                    std::mem::swap(exact, &mut incoming);
                }
                for key in incoming.keys {
                    if self.is_all() {
                        break;
                    }
                    self.include(key)?;
                }
            }
        }
        Ok(())
    }

    /// Convert a canonical Task result after the transport has checked its
    /// schema digest. A mismatched NULL fact is a protocol error.
    pub fn from_domain(
        schema: RuntimeFilterMembershipSchema,
        limits: MembershipLimits,
        domain: Domain,
    ) -> Result<Self, Error> {
        let mut collector = Self::new(schema, limits)?.into_partial_union();
        let mismatch = || {
            contract_error(
                RuntimeFilterContractViolationKind::ContractMismatch,
                "runtime-filter Task result does not match the membership contract",
            )
        };
        let contains_null = match domain {
            Domain::All => {
                collector.state = State::All;
                false
            }
            Domain::Exact(delta) => {
                if !delta.matches_data_type(collector.schema.data_type()) {
                    return Err(mismatch());
                }
                let (values, contains_null) = delta.into_parts();
                let mut result = Ok(());
                for_each_key(values, |key| {
                    if result.is_ok() && !collector.is_all() {
                        result = collector.include(key);
                    }
                });
                result?;
                contains_null
            }
            Domain::EnclosingRange {
                lower,
                upper,
                contains_null,
            } => {
                if !lower.matches_data_type(collector.schema.data_type())
                    || !collector.can_collect_bounds()
                {
                    return Err(mismatch());
                }
                super::feedback_domain::validate_range(&lower, &upper).map_err(|_| mismatch())?;
                let (low, _) = incoming_bounds(lower.values()).ok_or_else(mismatch)?;
                let (_, high) = incoming_bounds(upper.values()).ok_or_else(mismatch)?;
                if low > high {
                    return Err(mismatch());
                }
                collector.widen();
                collector.include(low)?;
                collector.include(high)?;
                contains_null
            }
        };
        if contains_null {
            if collector.schema.null_semantics() != RuntimeFilterNullSemantics::NullSafeEqual {
                return Err(mismatch());
            }
            collector.include_null();
        }
        Ok(collector)
    }

    /// Fingerprint within the original binding. Sort references, never build
    /// a wire payload to hand a Driver result to the local Task.
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(self.schema.digest());
        let update = |hash: &mut Sha256, key: &MembershipKey| match key {
            MembershipKey::Signed(value) => hash.update(value.to_be_bytes()),
            MembershipKey::Float32(bits) => hash.update(bits.to_be_bytes()),
            MembershipKey::Float64(bits) => hash.update(bits.to_be_bytes()),
            MembershipKey::Temporal(bytes) => hash.update(bytes),
            MembershipKey::Text(text) => {
                hash.update(text.len().to_be_bytes());
                hash.update(text.as_bytes());
            }
        };
        match &self.state {
            State::All => digest.update([0]),
            State::Exact(exact) => {
                digest.update([1, u8::from(self.contains_null)]);
                let mut keys: Vec<_> = exact.keys.iter().collect();
                keys.sort_unstable();
                for key in keys {
                    update(&mut digest, key);
                }
            }
            State::Bounds(bounds) => {
                digest.update([2, u8::from(self.contains_null)]);
                for key in bounds.lower.iter().chain(&bounds.upper) {
                    update(&mut digest, key);
                }
            }
        }
        digest.finalize().into()
    }
    /// Range scans and retained hash table growth have separate costs.
    /// Worker merges visit distinct keys only, under the final consumers'
    /// size limits and the query's normal memory checks.
    pub fn into_partial_union(mut self) -> Self {
        self.rows_seen = 0;
        self.limits.retained_bytes = usize::MAX;
        self
    }

    /// Avoid serializing the whole set just to choose the feedback shape.
    pub fn can_publish_exact(&self) -> bool {
        let State::Exact(exact) = &self.state else {
            return false;
        };
        self.limits.max_feedback_bytes != 0
            && self
                .declaration
                .encoded_len_for_count(exact.keys.len(), exact.utf8_bytes)
                .is_ok_and(|bytes| {
                    Domain::exact_fits(bytes, self.limits.max_feedback_bytes).unwrap_or(false)
                })
    }

    /// Observe the synthetic integer fixture only after claiming its
    /// statement-scoped grant. Leave the original movable set in place.
    #[cfg(novarocks_dev_controls)]
    pub fn test_integer_maximum(&self) -> Option<i128> {
        let State::Exact(exact) = &self.state else {
            return None;
        };
        match exact.keys.iter().max()? {
            MembershipKey::Signed(value) => Some(*value),
            _ => None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn test_use_range(&mut self) {
        if matches!(&self.state,State::Exact(exact) if !exact.keys.is_empty()) {
            self.widen();
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn test_use_all(&mut self) {
        self.state = State::All;
    }

    pub fn can_materialize_exact(&self) -> bool {
        let State::Exact(exact) = &self.state else {
            return false;
        };
        let count = exact.keys.len();
        self.declaration
            .encoded_len_for_count(count, exact.utf8_bytes)
            .ok()
            .and_then(|bytes| {
                (self.limits.artifact_minimum)(&self.schema, bytes, count, self.contains_null)
            })
            .is_some_and(|size| size <= self.limits.max_artifact_bytes)
    }

    pub fn into_domain(self) -> Domain {
        match self.state {
            State::Exact(exact) => Domain::Exact(ValueDomainDelta::new(
                ordered_values(&self.declaration, exact.keys.iter()),
                self.contains_null,
            )),
            State::Bounds(bounds) => {
                let (Some(lower), Some(upper)) = (bounds.lower, bounds.upper) else {
                    unreachable!("a non-empty membership result supplies both endpoints");
                };
                // A later, shorter endpoint can make a text range fit again.
                // Check its wire cost only when this result is actually sealed.
                let range_bytes = self
                    .declaration
                    .encoded_len_for_count(1, lower.utf8_len())
                    .and_then(|lo| {
                        self.declaration
                            .encoded_len_for_count(1, upper.utf8_len())
                            .and_then(|hi| Domain::range_encoded_len(lo, hi))
                    });
                if !range_bytes.is_ok_and(|size| {
                    size <= self.limits.max_feedback_bytes
                        && (self.limits.max_result_bytes == 0
                            || size <= self.limits.max_result_bytes)
                }) {
                    return Domain::All;
                }
                let endpoint = |key| {
                    ValueDomainDelta::new(
                        ordered_values(&self.declaration, std::iter::once(key)),
                        false,
                    )
                };
                Domain::EnclosingRange {
                    lower: endpoint(&lower),
                    upper: endpoint(&upper),
                    contains_null: self.contains_null,
                }
            }
            State::All => Domain::All,
        }
    }
}

#[cfg(test)]
mod tests;
