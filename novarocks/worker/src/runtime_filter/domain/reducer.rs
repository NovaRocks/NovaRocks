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

use std::collections::{BTreeSet, HashSet};
use std::fmt;

use arrow::datatypes::DataType;

use novarocks_execution::runtime_filter::{
    RuntimeFilterMembershipSchema, RuntimeFilterNullSemantics,
    contribution::{MembershipValues, ValueDomainDelta},
    feedback_domain::{RuntimeFilterFeedbackDomain, supports_enclosing_bounds},
};

use crate::runtime_filter::materializer::membership_exact_minimum_bytes;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReducerError {
    TypeMismatch,
    UnsupportedType,
    SizeOverflow,
}

impl fmt::Display for ReducerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TypeMismatch => write!(formatter, "runtime filter membership type mismatch"),
            Self::UnsupportedType => {
                write!(formatter, "unsupported runtime filter membership type")
            }
            Self::SizeOverflow => write!(formatter, "runtime filter reducer size overflow"),
        }
    }
}

impl std::error::Error for ReducerError {}

#[derive(Clone, Debug)]
pub struct MembershipReducer {
    data_type: DataType,
    null_semantics: RuntimeFilterNullSemantics,
    /// Backend-owned mutable union state. Execution supplies canonical deltas;
    /// it never owns this participant-local reduction or its retained bytes.
    domain: ValueDomainDelta,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReducerProjection {
    retained_growth: usize,
}

impl ReducerProjection {
    pub const fn retained_growth(self) -> usize {
        self.retained_growth
    }
}

impl MembershipReducer {
    pub fn try_new(
        data_type: DataType,
        null_semantics: RuntimeFilterNullSemantics,
    ) -> Result<Self, ReducerError> {
        let values = empty_membership_values(&data_type).ok_or(ReducerError::UnsupportedType)?;
        Ok(Self {
            data_type,
            null_semantics,
            domain: ValueDomainDelta::new(values, false),
        })
    }

    pub fn preflight(&self, delta: &ValueDomainDelta) -> Result<ReducerProjection, ReducerError> {
        if !delta.matches_data_type(&self.data_type) {
            return Err(ReducerError::TypeMismatch);
        }
        let value_growth = projected_value_growth(self.domain.values(), delta.values())?;
        let null_growth = usize::from(
            delta.contains_null()
                && self.null_semantics == RuntimeFilterNullSemantics::NullSafeEqual
                && !self.domain.contains_null(),
        );
        Ok(ReducerProjection {
            retained_growth: value_growth
                .checked_add(null_growth)
                .ok_or(ReducerError::SizeOverflow)?,
        })
    }

    #[cfg(test)]
    pub fn commit_preflighted(&mut self, delta: &ValueDomainDelta) -> Result<(), ReducerError> {
        self.domain = self.prepare_delta(delta)?;
        Ok(())
    }

    pub(super) fn prepare_delta(
        &self,
        delta: &ValueDomainDelta,
    ) -> Result<ValueDomainDelta, ReducerError> {
        let mut values = self.domain.values().clone();
        union_membership_values(&mut values, delta.values())?;
        let contains_null = self.domain.contains_null()
            || (delta.contains_null()
                && self.null_semantics == RuntimeFilterNullSemantics::NullSafeEqual);
        Ok(ValueDomainDelta::new(values, contains_null))
    }

    pub(super) fn publish_delta(&mut self, domain: ValueDomainDelta) {
        self.domain = domain;
    }

    pub const fn domain(&self) -> &ValueDomainDelta {
        &self.domain
    }

    #[allow(
        dead_code,
        reason = "Retained for staged backend runtime-filter domain and materialization integration."
    )]
    pub fn into_domain(self) -> ValueDomainDelta {
        self.domain
    }
}

fn empty_membership_values(data_type: &DataType) -> Option<MembershipValues> {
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

fn union_membership_values(
    current: &mut MembershipValues,
    incoming: &MembershipValues,
) -> Result<(), ReducerError> {
    macro_rules! union {
        ($left:expr, $right:expr) => {{
            $left.extend($right.iter().copied());
            Ok(())
        }};
    }
    match (current, incoming) {
        (MembershipValues::Boolean(left), MembershipValues::Boolean(right)) => union!(left, right),
        (MembershipValues::Int8(left), MembershipValues::Int8(right)) => union!(left, right),
        (MembershipValues::Int16(left), MembershipValues::Int16(right)) => union!(left, right),
        (MembershipValues::Int32(left), MembershipValues::Int32(right)) => union!(left, right),
        (MembershipValues::Int64(left), MembershipValues::Int64(right)) => union!(left, right),
        (MembershipValues::LargeInt(left), MembershipValues::LargeInt(right)) => {
            union!(left, right)
        }
        (
            MembershipValues::Temporal {
                carrier_width: left_width,
                values: left,
            },
            MembershipValues::Temporal {
                carrier_width: right_width,
                values: right,
            },
        ) if left_width == right_width => union!(left, right),
        (MembershipValues::Float32(left), MembershipValues::Float32(right)) => union!(left, right),
        (MembershipValues::Float64(left), MembershipValues::Float64(right)) => union!(left, right),
        (MembershipValues::Utf8(left), MembershipValues::Utf8(right)) => {
            left.extend(right.iter().cloned());
            Ok(())
        }
        (MembershipValues::Date32(left), MembershipValues::Date32(right)) => union!(left, right),
        (
            MembershipValues::Timestamp {
                unit: left_unit,
                timezone: left_timezone,
                values: left,
            },
            MembershipValues::Timestamp {
                unit: right_unit,
                timezone: right_timezone,
                values: right,
            },
        ) if left_unit == right_unit && left_timezone == right_timezone => union!(left, right),
        (
            MembershipValues::Decimal128 {
                precision: left_precision,
                scale: left_scale,
                values: left,
            },
            MembershipValues::Decimal128 {
                precision: right_precision,
                scale: right_scale,
                values: right,
            },
        ) if left_precision == right_precision && left_scale == right_scale => union!(left, right),
        _ => Err(ReducerError::TypeMismatch),
    }
}

fn missing_fixed_bytes<T: Ord>(
    current: &BTreeSet<T>,
    incoming: &BTreeSet<T>,
    width: usize,
) -> Result<usize, ReducerError> {
    incoming
        .iter()
        .filter(|value| !current.contains(*value))
        .count()
        .checked_mul(width)
        .ok_or(ReducerError::SizeOverflow)
}

fn projected_value_growth(
    current: &MembershipValues,
    incoming: &MembershipValues,
) -> Result<usize, ReducerError> {
    match (current, incoming) {
        (MembershipValues::Boolean(left), MembershipValues::Boolean(right)) => {
            missing_fixed_bytes(left, right, size_of::<bool>())
        }
        (MembershipValues::Int8(left), MembershipValues::Int8(right)) => {
            missing_fixed_bytes(left, right, size_of::<i8>())
        }
        (MembershipValues::Int16(left), MembershipValues::Int16(right)) => {
            missing_fixed_bytes(left, right, size_of::<i16>())
        }
        (MembershipValues::Int32(left), MembershipValues::Int32(right))
        | (MembershipValues::Date32(left), MembershipValues::Date32(right)) => {
            missing_fixed_bytes(left, right, size_of::<i32>())
        }
        (MembershipValues::Int64(left), MembershipValues::Int64(right)) => {
            missing_fixed_bytes(left, right, size_of::<i64>())
        }
        (MembershipValues::LargeInt(left), MembershipValues::LargeInt(right)) => {
            missing_fixed_bytes(left, right, size_of::<i128>())
        }
        (
            MembershipValues::Temporal {
                carrier_width: left_width,
                values: left,
            },
            MembershipValues::Temporal {
                carrier_width: right_width,
                values: right,
            },
        ) if left_width == right_width => missing_fixed_bytes(left, right, 12),
        (MembershipValues::Float32(left), MembershipValues::Float32(right)) => {
            missing_fixed_bytes(left, right, size_of::<u32>())
        }
        (MembershipValues::Float64(left), MembershipValues::Float64(right)) => {
            missing_fixed_bytes(left, right, size_of::<u64>())
        }
        (MembershipValues::Utf8(left), MembershipValues::Utf8(right)) => right
            .iter()
            .filter(|value| !left.contains(*value))
            .try_fold(0usize, |total, value| {
                total
                    .checked_add(value.len())
                    .ok_or(ReducerError::SizeOverflow)
            }),
        (
            MembershipValues::Timestamp {
                unit: left_unit,
                timezone: left_timezone,
                values: left,
            },
            MembershipValues::Timestamp {
                unit: right_unit,
                timezone: right_timezone,
                values: right,
            },
        ) if left_unit == right_unit && left_timezone == right_timezone => {
            missing_fixed_bytes(left, right, size_of::<i64>())
        }
        (
            MembershipValues::Decimal128 {
                precision: left_precision,
                scale: left_scale,
                values: left,
            },
            MembershipValues::Decimal128 {
                precision: right_precision,
                scale: right_scale,
                values: right,
            },
        ) if left_precision == right_precision && left_scale == right_scale => {
            missing_fixed_bytes(left, right, size_of::<i128>())
        }
        _ => Err(ReducerError::TypeMismatch),
    }
}

/// The installed exact artifact and FE feedback have independent wire budgets.
/// Allocations by this reducer remain in the original Work.
pub(super) struct BoundedMembershipLimits {
    pub(super) artifact_budget: Option<usize>,
    pub(super) accepts_empty_artifact: bool,
    pub(super) coordinator_budget: Option<usize>,
}

pub(super) struct BoundedMembershipReducer {
    schema: RuntimeFilterMembershipSchema,
    empty_values: MembershipValues,
    limits: BoundedMembershipLimits,
    keys: Option<HashSet<MembershipKey>>,
    utf8_bytes: usize,
    bounds: MembershipBounds,
    contains_null: bool,
    has_content: bool,
    artifact_over_limit: bool,
    coordinator_exact: bool,
    sealed: bool,
}

pub(super) struct PreparedMembership {
    retained: Option<PreparedKeys>,
    bounds: MembershipBounds,
    contains_null: bool,
    has_content: bool,
    artifact_over_limit: bool,
    coordinator_exact: bool,
    changed: bool,
}

struct PreparedKeys {
    additions: Vec<MembershipKey>,
    growth: Option<HashSet<MembershipKey>>,
    utf8_bytes: usize,
}

pub(super) struct BoundedMembershipDomain {
    pub(super) artifact: Option<ValueDomainDelta>,
    pub(super) artifact_over_limit: bool,
    pub(super) coordinator: Option<RuntimeFilterFeedbackDomain>,
}

/// Hash the original typed key. The installed schema determines its variant
/// and codec metadata. Floats use the original canonical bits for equality.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum MembershipKey {
    Signed(i128),
    Float32(u32),
    Float64(u64),
    Temporal([u8; 12]),
    Text(String),
}

impl MembershipKey {
    fn signed(&self) -> i128 {
        match self {
            Self::Signed(value) => *value,
            _ => unreachable!("validated membership type owns the index"),
        }
    }

    fn utf8_len(&self) -> usize {
        match self {
            Self::Text(value) => value.len(),
            _ => 0,
        }
    }
}

#[derive(Default)]
struct MembershipBounds {
    lower: Option<MembershipKey>,
    upper: Option<MembershipKey>,
}

impl MembershipBounds {
    fn prepare<'a>(&self, keys: impl Iterator<Item = &'a MembershipKey>) -> Self {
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

    fn prepare_extrema(&self, lower: &MembershipKey, upper: &MembershipKey) -> Self {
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

    fn has_update(&self) -> bool {
        self.lower.is_some() || self.upper.is_some()
    }

    fn apply(&mut self, update: Self) {
        if update.lower.is_some() {
            self.lower = update.lower;
        }
        if update.upper.is_some() {
            self.upper = update.upper;
        }
    }
}

impl BoundedMembershipReducer {
    pub(super) fn new(
        schema: RuntimeFilterMembershipSchema,
        limits: BoundedMembershipLimits,
    ) -> Result<Self, ReducerError> {
        let empty_values =
            empty_membership_values(schema.data_type()).ok_or(ReducerError::UnsupportedType)?;
        let empty_bytes = empty_values
            .encoded_len_for_count(0, 0)
            .map_err(|_| ReducerError::SizeOverflow)?;
        let coordinator_exact = limits.coordinator_budget.is_some_and(|budget| {
            RuntimeFilterFeedbackDomain::exact_fits(empty_bytes, budget).unwrap_or(false)
        });
        let keys = (coordinator_exact || limits.artifact_budget.is_some()).then(HashSet::new);
        Ok(Self {
            schema,
            empty_values,
            limits,
            keys,
            utf8_bytes: 0,
            bounds: MembershipBounds::default(),
            contains_null: false,
            has_content: false,
            artifact_over_limit: false,
            coordinator_exact,
            sealed: false,
        })
    }

    pub(super) fn prepare(
        &self,
        delta: ValueDomainDelta,
    ) -> Result<Option<PreparedMembership>, ReducerError> {
        if !delta.matches_data_type(self.schema.data_type()) {
            return Err(ReducerError::TypeMismatch);
        }
        if self.sealed {
            return Ok(None);
        }
        let (values, delta_null) = delta.into_parts();
        let contains_null = self.contains_null
            || (delta_null
                && self.schema.null_semantics() == RuntimeFilterNullSemantics::NullSafeEqual);
        let has_content = self.has_content || contains_null || !values.is_empty();
        let mut update = PreparedMembership {
            retained: None,
            bounds: MembershipBounds::default(),
            contains_null,
            has_content,
            artifact_over_limit: self.artifact_over_limit,
            coordinator_exact: self.coordinator_exact,
            changed: contains_null != self.contains_null || has_content != self.has_content,
        };
        let Some(keys) = &self.keys else {
            // A known oversized exact set never becomes smaller. For an
            // authorized range only the incoming extrema can change it.
            if self.collect_bounds()
                && let Some((lower, upper)) = incoming_bounds(&values)
            {
                update.bounds = self.bounds.prepare_extrema(&lower, &upper);
                update.changed |= update.bounds.has_update();
            }
            return Ok(Some(update));
        };

        let mut additions = Vec::new();
        for_each_key(values, |key| {
            if !keys.contains(&key) {
                additions.push(key);
            }
        });
        let key_count = keys
            .len()
            .checked_add(additions.len())
            .ok_or(ReducerError::SizeOverflow)?;
        let utf8_bytes = additions
            .iter()
            .try_fold(self.utf8_bytes, |total, key| {
                total.checked_add(key.utf8_len())
            })
            .ok_or(ReducerError::SizeOverflow)?;
        let values_bytes = self
            .empty_values
            .encoded_len_for_count(key_count, utf8_bytes)
            .map_err(|_| ReducerError::SizeOverflow)?;
        if has_content
            && !self.artifact_over_limit
            && let Some(budget) = self.limits.artifact_budget
        {
            update.artifact_over_limit = !membership_exact_minimum_bytes(
                &self.schema,
                values_bytes,
                key_count,
                contains_null,
            )
            .is_ok_and(|bytes| bytes <= budget);
        }
        if self.coordinator_exact
            && let Some(budget) = self.limits.coordinator_budget
        {
            update.coordinator_exact =
                RuntimeFilterFeedbackDomain::exact_fits(values_bytes, budget).unwrap_or(false);
        }

        update.changed |= !additions.is_empty()
            || update.artifact_over_limit != self.artifact_over_limit
            || update.coordinator_exact != self.coordinator_exact;
        if (self.limits.artifact_budget.is_some() && !update.artifact_over_limit)
            || update.coordinator_exact
        {
            let growth = if key_count > keys.capacity() {
                let mut next = HashSet::new();
                next.try_reserve(expanded_capacity(keys.capacity(), key_count)?)
                    .map_err(|_| ReducerError::SizeOverflow)?;
                Some(next)
            } else {
                None
            };
            update.retained = Some(PreparedKeys {
                additions,
                growth,
                utf8_bytes,
            });
        } else if self.collect_bounds() {
            // Release the exact tree only when the candidate is committed.
            // Its history plus the new keys proves the full enclosing range.
            update.bounds = self.bounds.prepare(keys.iter().chain(additions.iter()));
        }
        Ok(Some(update))
    }

    fn collect_bounds(&self) -> bool {
        self.limits.coordinator_budget.is_some() && supports_enclosing_bounds(&self.empty_values)
    }

    pub(super) fn apply(&mut self, mut prepared: PreparedMembership) {
        if let Some(retained) = prepared.retained.take() {
            let keys = self.keys.as_mut().expect("retained delta owns exact keys");
            if let Some(mut replacement) = retained.growth {
                for key in std::mem::take(keys) {
                    replacement.insert(key);
                }
                *keys = replacement;
            }
            for key in retained.additions {
                keys.insert(key);
            }
            self.utf8_bytes = retained.utf8_bytes;
        } else {
            // Dropping the set returns the original Work-owned backing.
            self.keys = None;
            self.utf8_bytes = 0;
        }
        self.bounds.apply(prepared.bounds);
        self.contains_null = prepared.contains_null;
        self.has_content = prepared.has_content;
        self.artifact_over_limit = prepared.artifact_over_limit;
        self.coordinator_exact = prepared.coordinator_exact;
    }

    pub(super) fn prepare_completion(
        &self,
        empty_content_demand: bool,
    ) -> Option<BoundedMembershipDomain> {
        if !self.has_content && !empty_content_demand {
            return None;
        }
        let artifact_needed = if self.has_content {
            self.limits.artifact_budget.is_some() && !self.artifact_over_limit
        } else {
            self.limits.accepts_empty_artifact
        };
        let exact_needed = artifact_needed || self.coordinator_exact;
        let exact = exact_needed.then(|| {
            ValueDomainDelta::new(
                self.keys.as_ref().map_or_else(
                    || self.empty_values.clone(),
                    |keys| ordered_values(&self.empty_values, keys.iter()),
                ),
                self.contains_null,
            )
        });
        let coordinator = self.limits.coordinator_budget.and_then(|budget| {
            if self.coordinator_exact {
                return exact
                    .as_ref()
                    .map(|domain| RuntimeFilterFeedbackDomain::Exact(domain.clone()));
            }
            let bounds = if let Some(keys) = &self.keys {
                // A BE consumer can still use the full set even after FE's
                // smaller exact budget is exhausted.
                let temporary = MembershipBounds::default().prepare(keys.iter());
                self.encoded_bounds(&temporary)
            } else {
                self.encoded_bounds(&self.bounds)
            };
            RuntimeFilterFeedbackDomain::project_bounds(bounds, self.contains_null, budget).ok()
        });
        Some(BoundedMembershipDomain {
            artifact: exact.filter(|_| artifact_needed),
            artifact_over_limit: self.has_content && self.artifact_over_limit,
            coordinator,
        })
    }

    fn encoded_bounds(
        &self,
        bounds: &MembershipBounds,
    ) -> Option<(ValueDomainDelta, ValueDomainDelta)> {
        if !self.collect_bounds() {
            return None;
        }
        Some((
            ValueDomainDelta::new(
                ordered_values(&self.empty_values, [bounds.lower.as_ref()?].into_iter()),
                false,
            ),
            ValueDomainDelta::new(
                ordered_values(&self.empty_values, [bounds.upper.as_ref()?].into_iter()),
                false,
            ),
        ))
    }

    pub(super) const fn retained_exact_keys(&self) -> bool {
        self.keys.is_some()
    }

    pub(super) const fn sealed(&self) -> bool {
        self.sealed
    }

    pub(super) fn publish_completion(&mut self) {
        self.sealed = true;
        self.keys = None;
        self.bounds = MembershipBounds::default();
    }
}

impl PreparedMembership {
    pub(super) const fn changed(&self) -> bool {
        self.changed
    }
}

pub(super) fn expanded_capacity(current: usize, needed: usize) -> Result<usize, ReducerError> {
    current
        .checked_mul(2)
        .map(|grown| grown.max(needed))
        .ok_or(ReducerError::SizeOverflow)
}

fn for_each_key(values: MembershipValues, mut accept: impl FnMut(MembershipKey)) {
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

fn incoming_bounds(values: &MembershipValues) -> Option<(MembershipKey, MembershipKey)> {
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

fn ordered_values<'a>(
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

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType;

    use novarocks_execution::runtime_filter::{
        RuntimeFilterNullSemantics,
        contribution::{MembershipValues, ValueDomainDelta},
    };

    use super::MembershipReducer;

    #[test]
    fn value_domain_union_accepts_unseen_out_of_order_deltas() {
        let mut reducer =
            MembershipReducer::try_new(DataType::Int64, RuntimeFilterNullSemantics::NeverMatches)
                .unwrap();
        let first = ValueDomainDelta::new(MembershipValues::int64([30]), false);
        assert_eq!(reducer.preflight(&first).unwrap().retained_growth(), 8);
        reducer.commit_preflighted(&first).unwrap();
        let second = ValueDomainDelta::new(MembershipValues::int64([10, 20]), false);
        assert_eq!(reducer.preflight(&second).unwrap().retained_growth(), 16);
        reducer.commit_preflighted(&second).unwrap();

        assert_eq!(
            reducer.domain().values(),
            &MembershipValues::int64([10, 20, 30])
        );
    }

    #[test]
    fn reducer_deduplicates_values_and_retains_null_only_for_null_safe_equal() {
        let mut reducer =
            MembershipReducer::try_new(DataType::Int64, RuntimeFilterNullSemantics::NullSafeEqual)
                .unwrap();
        let first = ValueDomainDelta::new(MembershipValues::int64([1, 1]), true);
        assert_eq!(reducer.preflight(&first).unwrap().retained_growth(), 9);
        reducer.commit_preflighted(&first).unwrap();
        let second = ValueDomainDelta::new(MembershipValues::int64([1, 2]), true);
        assert_eq!(reducer.preflight(&second).unwrap().retained_growth(), 8);
        reducer.commit_preflighted(&second).unwrap();

        assert_eq!(reducer.domain().values(), &MembershipValues::int64([1, 2]));
        assert!(reducer.domain().contains_null());
    }

    #[test]
    fn reducer_rejects_type_mismatch_before_mutation() {
        let reducer =
            MembershipReducer::try_new(DataType::Int64, RuntimeFilterNullSemantics::NeverMatches)
                .unwrap();
        assert!(
            reducer
                .preflight(&ValueDomainDelta::new(MembershipValues::int32([1]), false))
                .is_err()
        );
        assert!(reducer.domain().values().is_empty());
    }

    #[test]
    fn duplicate_value_projection_has_zero_growth() {
        let mut reducer =
            MembershipReducer::try_new(DataType::Int64, RuntimeFilterNullSemantics::NeverMatches)
                .unwrap();
        let delta = ValueDomainDelta::new(MembershipValues::int64([1]), false);
        reducer.commit_preflighted(&delta).unwrap();
        assert_eq!(reducer.preflight(&delta).unwrap().retained_growth(), 0);
    }

    #[test]
    fn reducer_uses_port_owned_empty_largeint_construction() {
        let data_type = MembershipValues::large_int([]).data_type();
        let reducer =
            MembershipReducer::try_new(data_type.clone(), RuntimeFilterNullSemantics::NeverMatches)
                .unwrap();

        assert_eq!(reducer.domain().data_type(), data_type);
        assert!(reducer.domain().values().is_empty());
    }

    #[test]
    fn backend_union_preserves_timestamp_and_decimal_contracts() {
        let timestamp_type = DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None);
        let mut timestamps =
            MembershipReducer::try_new(timestamp_type, RuntimeFilterNullSemantics::NeverMatches)
                .unwrap();
        timestamps
            .commit_preflighted(&ValueDomainDelta::new(
                MembershipValues::timestamp(
                    arrow::datatypes::TimeUnit::Microsecond,
                    None::<String>,
                    [7],
                ),
                false,
            ))
            .unwrap();
        assert_eq!(
            timestamps.domain().values(),
            &MembershipValues::timestamp(
                arrow::datatypes::TimeUnit::Microsecond,
                None::<String>,
                [7],
            )
        );

        let decimal_type = DataType::Decimal128(12, 3);
        let mut decimals =
            MembershipReducer::try_new(decimal_type, RuntimeFilterNullSemantics::NeverMatches)
                .unwrap();
        decimals
            .commit_preflighted(&ValueDomainDelta::new(
                MembershipValues::decimal128(12, 3, [42]).unwrap(),
                false,
            ))
            .unwrap();
        assert_eq!(
            decimals.domain().values(),
            &MembershipValues::decimal128(12, 3, [42]).unwrap()
        );
    }

    #[test]
    fn rpc_text_membership_uses_canonical_bytes_across_view_contribute_merge_and_probe() {
        use crate::runtime_filter::artifact::{ArtifactKind, ConsumerArtifactProfile};
        use crate::runtime_filter::{
            artifact_query::WorkerRuntimeFilterArtifactQuery,
            materializer::{
                MaterializationAdmission, MaterializationOutcome, materialize_membership,
            },
        };
        use arrow::{
            array::{ArrayRef, DictionaryArray, Int32Array, StringArray, StringViewArray},
            datatypes::Int32Type,
        };
        use novarocks_execution::runtime_filter::{
            FunctionValueType, LogicalVersion, RuntimeFilterArtifactQuery, RuntimeFilterBindingId,
            RuntimeFilterChannelId, RuntimeFilterExecutionContract, RuntimeFilterMembershipSchema,
            RuntimeFilterProducerContract, RuntimeFilterRowEvaluation,
            contribution::{
                ContributionCodecExpectation, MembershipContributionEncodingOutcome,
                RuntimeFilterContribution, decode_contribution, encode_membership_contributions,
            },
            evaluator::evaluate_rows,
        };
        use novarocks_local_program::FilterMembershipSchemaError;
        use std::{collections::BTreeSet, sync::Arc};

        let semantics = RuntimeFilterNullSemantics::NullSafeEqual;
        let schema =
            RuntimeFilterMembershipSchema::new_value_typed_observed::<FilterMembershipSchemaError>(
                FunctionValueType::new(DataType::Utf8View, true),
                semantics,
                |_| Ok(()),
                |_| Ok(()),
            )
            .unwrap();
        let old = RuntimeFilterMembershipSchema::new(&DataType::Utf8, semantics).unwrap();
        assert_eq!(schema.canonical_bytes(), old.canonical_bytes());
        assert_eq!(schema.digest(), old.digest());
        assert_eq!(schema.data_type(), &DataType::Utf8);
        assert_eq!(schema.key_data_type(), &DataType::Utf8View);
        let producer = RuntimeFilterProducerContract::membership(
            RuntimeFilterBindingId::new(7),
            RuntimeFilterChannelId::new(9),
            RuntimeFilterExecutionContract::Membership(schema.clone()),
        )
        .unwrap();
        let view: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("Brighton Marina"),
            None,
            Some("Brighton Marina"),
        ]));
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![Some(2), Some(2), Some(0)]),
                Arc::new(StringArray::from(vec![
                    None,
                    Some("unreferenced"),
                    Some("Oslo Harbour"),
                ])),
            )
            .unwrap(),
        );
        let mut reducer =
            MembershipReducer::try_new(schema.data_type().clone(), semantics).unwrap();
        for input in [&view, &dictionary] {
            let MembershipContributionEncodingOutcome::Contributions(parts) =
                encode_membership_contributions(&producer, input, 4096).unwrap()
            else {
                panic!("each original domain contribution fits");
            };
            assert_eq!(parts.len(), 1);
            let RuntimeFilterContribution::Membership(delta) = decode_contribution(
                parts[0].canonical_bytes(),
                &schema.digest(),
                ContributionCodecExpectation::membership(schema.data_type(), schema.digest()),
                4096,
            )
            .unwrap() else {
                panic!("the original member bytes decode as a value domain");
            };
            reducer.preflight(&delta).unwrap();
            reducer.commit_preflighted(&delta).unwrap();
        }
        let domain = reducer.into_domain();
        assert_eq!(
            domain.values(),
            &MembershipValues::utf8(["Brighton Marina", "Oslo Harbour"])
        );
        assert!(domain.contains_null());
        let profile = ConsumerArtifactProfile::new(
            BTreeSet::from([ArtifactKind::ValueSet, ArtifactKind::EmptyDomain]),
            None,
        )
        .unwrap();
        let MaterializationOutcome::Published(bundle) = materialize_membership(
            9,
            &domain,
            &schema,
            LogicalVersion::FIRST,
            &profile,
            MaterializationAdmission::new(4096),
        ) else {
            panic!("membership profile materializes the complete canonical text domain");
        };
        let query = WorkerRuntimeFilterArtifactQuery::membership_typed(&bundle, &schema).unwrap();
        assert_eq!(query.data_type(), &DataType::Utf8View);
        let input: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some("Brighton Marina"),
            Some("unreferenced"),
            Some("Oslo Harbour"),
            None,
        ]));
        let outcome = evaluate_rows(
            RuntimeFilterBindingId::new(7),
            LogicalVersion::FIRST,
            &query,
            &input,
        )
        .unwrap();
        let RuntimeFilterRowEvaluation::Evaluated { mask, .. } = outcome.evaluation() else {
            panic!("text membership artifact is probeable");
        };
        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            [Some(true), Some(false), Some(true), Some(true)]
        );
    }
}
