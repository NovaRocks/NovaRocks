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

//! Trino-aligned predicate algebra for the connector read stack.
//!
//! `TupleDomain` / `Domain` / `ValueSet` / `Range` are the only predicate
//! contract crossing the SPI. They are transport-neutral and generic over the
//! connector's own column handle type, so no connector ordinal, wire tag, or
//! opaque payload appears in a predicate.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use crate::{ConnectorError, ConnectorErrorKind};

use super::value::{ConnectorValue, ConnectorValueRef, ConnectorValueType};

pub const MAX_TUPLE_DOMAIN_COLUMNS: usize = 4096;
pub const MAX_VALUE_SET_RANGES: usize = 4096;
pub const MAX_VALUE_SET_DISCRETE_VALUES: usize = 4096;
pub const MAX_CONNECTOR_EXPRESSION_NODES: usize = 16_384;
pub const MAX_CONNECTOR_EXPRESSION_DEPTH: usize = 64;
pub const MAX_CONNECTOR_VALUE_BYTES: usize = 64 * 1024;

fn invalid(message: &'static str) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

/// One end of a [`Range`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Bound {
    /// The range extends without limit on this side.
    Unbounded,
    /// The bounding value is part of the range.
    Inclusive(ConnectorValue),
    /// The bounding value is excluded from the range.
    Exclusive(ConnectorValue),
}

impl Bound {
    pub const fn value(&self) -> Option<&ConnectorValue> {
        match self {
            Self::Unbounded => None,
            Self::Inclusive(value) | Self::Exclusive(value) => Some(value),
        }
    }

    pub const fn is_unbounded(&self) -> bool {
        matches!(self, Self::Unbounded)
    }

    const fn is_inclusive(&self) -> bool {
        matches!(self, Self::Inclusive(_))
    }
}

/// A contiguous, exactly typed value interval.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Range {
    value_type: ConnectorValueType,
    low: Bound,
    high: Bound,
}

impl Range {
    /// The whole domain of a type.
    pub const fn all(value_type: ConnectorValueType) -> Self {
        Self {
            value_type,
            low: Bound::Unbounded,
            high: Bound::Unbounded,
        }
    }

    /// A single-value range.
    pub fn equal(value: ConnectorValue) -> Self {
        let value_type = value.value_type();
        Self {
            value_type,
            low: Bound::Inclusive(value.clone()),
            high: Bound::Inclusive(value),
        }
    }

    pub fn try_new(
        value_type: ConnectorValueType,
        low: Bound,
        high: Bound,
    ) -> Result<Self, ConnectorError> {
        let is_single_equal_value = low.is_inclusive() && high.is_inclusive() && low == high;
        let is_whole_domain = low.is_unbounded() && high.is_unbounded();
        if !value_type.is_orderable() && !is_whole_domain && !is_single_equal_value {
            return Err(invalid(
                "connector range requires an orderable type or a single equal value",
            ));
        }
        for bound in [&low, &high] {
            if let Some(value) = bound.value() {
                if value.value_type() != value_type {
                    return Err(invalid(
                        "connector range bound type differs from its column type",
                    ));
                }
                if value.payload_bytes() > MAX_CONNECTOR_VALUE_BYTES {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::ResourceExhausted,
                        "connector range bound exceeds the value size limit",
                    ));
                }
            }
        }
        let range = Self {
            value_type,
            low,
            high,
        };
        if range.is_provably_empty()? {
            return Err(invalid("connector range low bound is above its high bound"));
        }
        Ok(range)
    }

    pub const fn value_type(&self) -> ConnectorValueType {
        self.value_type
    }

    pub const fn low(&self) -> &Bound {
        &self.low
    }

    pub const fn high(&self) -> &Bound {
        &self.high
    }

    pub const fn is_all(&self) -> bool {
        self.low.is_unbounded() && self.high.is_unbounded()
    }

    /// The single value of this range when it holds exactly one.
    pub fn single_value(&self) -> Option<&ConnectorValue> {
        match (&self.low, &self.high) {
            (Bound::Inclusive(low), Bound::Inclusive(high)) if low == high => Some(low),
            _ => None,
        }
    }

    fn is_provably_empty(&self) -> Result<bool, ConnectorError> {
        let (Some(low), Some(high)) = (self.low.value(), self.high.value()) else {
            return Ok(false);
        };
        let ordering = low
            .try_compare_same_type(high)
            .ok_or_else(|| invalid("connector range bounds are not comparable"))?;
        Ok(match ordering {
            Ordering::Greater => true,
            Ordering::Equal => !(self.low.is_inclusive() && self.high.is_inclusive()),
            Ordering::Less => false,
        })
    }

    pub fn contains_value(&self, value: &ConnectorValue) -> Result<bool, ConnectorError> {
        if value.value_type() != self.value_type {
            return Ok(false);
        }
        if !self.lower_bound_allows(value)? {
            return Ok(false);
        }
        Ok(match &self.high {
            Bound::Unbounded => true,
            Bound::Inclusive(high) => matches!(
                value
                    .try_compare_same_type(high)
                    .ok_or_else(|| invalid("connector range bound is not comparable"))?,
                Ordering::Less | Ordering::Equal
            ),
            Bound::Exclusive(high) => matches!(
                value
                    .try_compare_same_type(high)
                    .ok_or_else(|| invalid("connector range bound is not comparable"))?,
                Ordering::Less
            ),
        })
    }
    fn lower_bound_allows(&self, value: &ConnectorValue) -> Result<bool, ConnectorError> {
        #[cfg(test)]
        tests::count_step();
        Ok(match &self.low {
            Bound::Unbounded => true,
            Bound::Inclusive(low) => matches!(
                value
                    .try_compare_same_type(low)
                    .ok_or_else(|| invalid("connector range bound is not comparable"))?,
                Ordering::Greater | Ordering::Equal
            ),
            Bound::Exclusive(low) => matches!(
                value
                    .try_compare_same_type(low)
                    .ok_or_else(|| invalid("connector range bound is not comparable"))?,
                Ordering::Greater
            ),
        })
    }
}

/// Order two low bounds; an unbounded low sorts first.
fn compare_low(left: &Bound, right: &Bound) -> Result<Ordering, ConnectorError> {
    #[cfg(test)]
    tests::count_step();
    match (left, right) {
        (Bound::Unbounded, Bound::Unbounded) => Ok(Ordering::Equal),
        (Bound::Unbounded, _) => Ok(Ordering::Less),
        (_, Bound::Unbounded) => Ok(Ordering::Greater),
        (left_bound, right_bound) => {
            let left_value = left_bound.value().expect("bounded");
            let right_value = right_bound.value().expect("bounded");
            let ordering = left_value
                .try_compare_same_type(right_value)
                .ok_or_else(|| invalid("connector range bounds are not comparable"))?;
            Ok(match ordering {
                Ordering::Equal => match (left_bound.is_inclusive(), right_bound.is_inclusive()) {
                    (true, false) => Ordering::Less,
                    (false, true) => Ordering::Greater,
                    _ => Ordering::Equal,
                },
                other => other,
            })
        }
    }
}

/// Order two high bounds; an unbounded high sorts last.
fn compare_high(left: &Bound, right: &Bound) -> Result<Ordering, ConnectorError> {
    match (left, right) {
        (Bound::Unbounded, Bound::Unbounded) => Ok(Ordering::Equal),
        (Bound::Unbounded, _) => Ok(Ordering::Greater),
        (_, Bound::Unbounded) => Ok(Ordering::Less),
        (left_bound, right_bound) => {
            let left_value = left_bound.value().expect("bounded");
            let right_value = right_bound.value().expect("bounded");
            let ordering = left_value
                .try_compare_same_type(right_value)
                .ok_or_else(|| invalid("connector range bounds are not comparable"))?;
            Ok(match ordering {
                Ordering::Equal => match (left_bound.is_inclusive(), right_bound.is_inclusive()) {
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    _ => Ordering::Equal,
                },
                other => other,
            })
        }
    }
}

/// Whether `left`'s high bound reaches `right`'s low bound, so the two ranges
/// can be merged. Adjacency of discrete values is deliberately not inferred.
fn bounds_meet(high: &Bound, low: &Bound) -> Result<bool, ConnectorError> {
    let (Some(high_value), Some(low_value)) = (high.value(), low.value()) else {
        return Ok(true);
    };
    let ordering = high_value
        .try_compare_same_type(low_value)
        .ok_or_else(|| invalid("connector range bounds are not comparable"))?;
    Ok(match ordering {
        Ordering::Less => false,
        Ordering::Greater => true,
        Ordering::Equal => high.is_inclusive() || low.is_inclusive(),
    })
}

/// Unlike merging, an intersection at a shared endpoint needs both sides closed.
fn strictly_before(
    high: ConnectorValueRef<'_>,
    high_closed: bool,
    low: ConnectorValueRef<'_>,
    low_closed: bool,
) -> Result<bool, ConnectorError> {
    Ok(
        match high
            .try_compare_same_type(&low)
            .ok_or_else(|| invalid("connector range bounds are not comparable"))?
        {
            Ordering::Less => true,
            Ordering::Equal => !(high_closed && low_closed),
            Ordering::Greater => false,
        },
    )
}

fn ends_before(
    range: &Range,
    low: ConnectorValueRef<'_>,
    low_closed: bool,
) -> Result<bool, ConnectorError> {
    let Some(high) = range.high.value() else {
        return Ok(false);
    };
    strictly_before(
        high.as_value_ref(),
        range.high.is_inclusive(),
        low,
        low_closed,
    )
}

/// Find the suffix starting with the first range that could intersect the
/// probe. Its high endpoint reaches the probe's low endpoint or is unbounded.
fn first_candidate<'a>(
    ranges: &'a [Range],
    low: ConnectorValueRef<'_>,
    low_closed: bool,
) -> Result<&'a [Range], ConnectorError> {
    let (mut start, mut end) = (0, ranges.len());
    while start < end {
        #[cfg(test)]
        tests::count_step();
        let mid = start + (end - start) / 2;
        if ends_before(&ranges[mid], low, low_closed)? {
            start = mid + 1;
        } else {
            end = mid;
        }
    }
    Ok(&ranges[start..])
}

/// The first range that holds a value between inclusive statistics bounds.
/// An absent bound leaves its side open.
fn first_within_bounds<'a>(
    ranges: &'a [Range],
    lower: Option<ConnectorValueRef<'_>>,
    upper: Option<ConnectorValueRef<'_>>,
) -> Result<Option<&'a Range>, ConnectorError> {
    let candidates = match lower {
        Some(low) => first_candidate(ranges, low, true)?,
        None => ranges,
    };
    let Some(first) = candidates.first() else {
        return Ok(None);
    };
    if let (Some(high), Some(low)) = (upper, first.low.value())
        && strictly_before(high, true, low.as_value_ref(), first.low.is_inclusive())?
    {
        return Ok(None);
    }
    Ok(Some(first))
}

/// Whether one range holds every value between inclusive statistics bounds.
/// An absent bound can only be enclosed by an unbounded end.
fn encloses_bounds(
    range: &Range,
    lower: Option<ConnectorValueRef<'_>>,
    upper: Option<ConnectorValueRef<'_>>,
) -> Result<bool, ConnectorError> {
    let low_enclosed = match (range.low.value(), lower) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(low), Some(bound)) => {
            !strictly_before(bound, true, low.as_value_ref(), range.low.is_inclusive())?
        }
    };
    Ok(low_enclosed
        && match (range.high.value(), upper) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(_), Some(bound)) => !ends_before(range, bound, true)?,
        })
}

/// Merge two or three sorted streams. No pair of endpoints is cloned and no
/// intermediate intersection has to fit the range or column count limits.
fn ranges_overlap<const N: usize>(mut streams: [&[Range]; N]) -> Result<bool, ConnectorError> {
    while streams.iter().all(|stream| !stream.is_empty()) {
        let (mut first_end, mut last_start) = (0, 0);
        for i in 1..N {
            if compare_high(&streams[i][0].high, &streams[first_end][0].high)?.is_lt() {
                first_end = i;
            }
            if compare_low(&streams[i][0].low, &streams[last_start][0].low)?.is_gt() {
                last_start = i;
            }
        }
        let low = &streams[last_start][0].low;
        let Some(value) = low.value() else {
            return Ok(true);
        };
        let value = value.as_value_ref();
        let remaining = streams[first_end];
        if !ends_before(&remaining[0], value, low.is_inclusive())? {
            return Ok(true);
        }

        // Only the earliest-ending range must advance. For skewed inputs
        // compare the cost of binary probes with scanning the longer stream.
        let probes = streams[last_start].len();
        let search_cost = remaining.len().ilog2() as usize + 1;
        streams[first_end] = if remaining.len() / probes > search_cost {
            first_candidate(&remaining[1..], value, low.is_inclusive())?
        } else {
            &remaining[1..]
        };
    }
    Ok(false)
}

/// A normalized, exactly typed set of values: sorted, non-overlapping ranges.
///
/// An empty range list is the empty set; a single unbounded range is the whole
/// set. Discrete values are unit ranges, so no second representation exists.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValueSet {
    value_type: ConnectorValueType,
    ranges: Vec<Range>,
}

impl ValueSet {
    pub const fn none(value_type: ConnectorValueType) -> Self {
        Self {
            value_type,
            ranges: Vec::new(),
        }
    }

    pub fn all(value_type: ConnectorValueType) -> Self {
        Self {
            value_type,
            ranges: vec![Range::all(value_type)],
        }
    }

    pub fn of_ranges(
        value_type: ConnectorValueType,
        ranges: Vec<Range>,
    ) -> Result<Self, ConnectorError> {
        if ranges.len() > MAX_VALUE_SET_RANGES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector value set range count exceeds the hard limit",
            ));
        }
        for range in &ranges {
            if range.value_type != value_type {
                return Err(invalid(
                    "connector value set range type differs from its column type",
                ));
            }
        }
        Ok(Self {
            value_type,
            ranges: normalize(ranges)?,
        })
    }

    pub fn of_values(
        value_type: ConnectorValueType,
        values: Vec<ConnectorValue>,
    ) -> Result<Self, ConnectorError> {
        if values.len() > MAX_VALUE_SET_DISCRETE_VALUES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector value set discrete value count exceeds the hard limit",
            ));
        }
        let ranges = values.into_iter().map(Range::equal).collect();
        Self::of_ranges(value_type, ranges)
    }

    pub const fn value_type(&self) -> ConnectorValueType {
        self.value_type
    }

    pub fn ranges(&self) -> &[Range] {
        &self.ranges
    }

    pub fn is_none(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn is_all(&self) -> bool {
        self.ranges.len() == 1 && self.ranges[0].is_all()
    }

    /// The exact discrete values when every range holds exactly one value.
    pub fn discrete_values(&self) -> Option<Vec<&ConnectorValue>> {
        self.ranges.iter().map(Range::single_value).collect()
    }

    pub fn contains_value(&self, value: &ConnectorValue) -> Result<bool, ConnectorError> {
        if value.value_type() != self.value_type {
            return Ok(false);
        }
        // Find the last range whose low bound admits the probe, including
        // the distinction between an open and a closed bound at the probe.
        let (mut start, mut end) = (0, self.ranges.len());
        while start < end {
            let mid = start + (end - start) / 2;
            if self.ranges[mid].lower_bound_allows(value)? {
                start = mid + 1;
            } else {
                end = mid;
            }
        }
        match start.checked_sub(1) {
            Some(i) => self.ranges[i].contains_value(value),
            None => Ok(false),
        }
    }

    fn check_type(&self, other: &Self) -> Result<(), ConnectorError> {
        if self.value_type != other.value_type {
            return Err(invalid("connector value sets have different exact types"));
        }
        Ok(())
    }

    /// Is there a common non-null candidate in these ordered sets?
    pub fn overlaps(&self, other: &Self) -> Result<bool, ConnectorError> {
        self.check_type(other)?;
        ranges_overlap([self.ranges(), other.ranges()])
    }

    pub fn intersect(&self, other: &Self) -> Result<Self, ConnectorError> {
        self.check_type(other)?;
        let (mut left, mut right) = (self.ranges.as_slice(), other.ranges.as_slice());
        let mut ranges = Vec::new();
        while let ([a, tail_a @ ..], [b, tail_b @ ..]) = (left, right) {
            let high = compare_high(&a.high, &b.high)?;
            let overlap = Range {
                value_type: self.value_type,
                low: if compare_low(&a.low, &b.low)?.is_lt() {
                    b.low.clone()
                } else {
                    a.low.clone()
                },
                high: if high.is_gt() {
                    b.high.clone()
                } else {
                    a.high.clone()
                },
            };
            if !overlap.is_provably_empty()? {
                ranges.push(overlap);
            }
            // A finished range cannot intersect a later disjoint range.
            // On identical high bounds both inputs are finished.
            if !high.is_gt() {
                left = tail_a;
            }
            if !high.is_lt() {
                right = tail_b;
            }
        }
        Ok(Self {
            value_type: self.value_type,
            ranges: checked_ranges(ranges)?,
        })
    }

    pub fn union(&self, other: &Self) -> Result<Self, ConnectorError> {
        self.check_type(other)?;
        let (mut left, mut right) = (self.ranges.as_slice(), other.ranges.as_slice());
        let mut ranges = Vec::new();
        while let ([a, tail_a @ ..], [b, tail_b @ ..]) = (left, right) {
            if compare_range(a, b)?.is_gt() {
                append_sorted(&mut ranges, b.clone())?;
                right = tail_b;
            } else {
                append_sorted(&mut ranges, a.clone())?;
                left = tail_a;
            }
        }
        for range in left.iter().chain(right) {
            append_sorted(&mut ranges, range.clone())?;
        }
        checked_ranges(ranges).map(|ranges| Self {
            value_type: self.value_type,
            ranges,
        })
    }
}

fn compare_range(a: &Range, b: &Range) -> Result<Ordering, ConnectorError> {
    match compare_low(&a.low, &b.low)? {
        Ordering::Equal => compare_high(&a.high, &b.high),
        order => Ok(order),
    }
}

fn normalize(mut ranges: Vec<Range>) -> Result<Vec<Range>, ConnectorError> {
    let mut comparison_error = None;
    ranges.sort_by(|left, right| {
        compare_range(left, right).unwrap_or_else(|error| {
            comparison_error.get_or_insert(error);
            Ordering::Equal
        })
    });
    if let Some(error) = comparison_error {
        return Err(error);
    }

    let mut merged: Vec<Range> = Vec::with_capacity(ranges.len());
    for range in ranges {
        append_sorted(&mut merged, range)?;
    }
    checked_ranges(merged)
}

fn append_sorted(merged: &mut Vec<Range>, range: Range) -> Result<(), ConnectorError> {
    match merged.last_mut() {
        Some(previous) if bounds_meet(&previous.high, &range.low)? => {
            if compare_high(&range.high, &previous.high)?.is_gt() {
                previous.high = range.high;
            }
        }
        _ => merged.push(range),
    }
    Ok(())
}

fn checked_ranges(mut merged: Vec<Range>) -> Result<Vec<Range>, ConnectorError> {
    if merged.len() > MAX_VALUE_SET_RANGES {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            "connector value set range count exceeds the hard limit",
        ));
    }
    // Inputs can merge into far fewer ranges than were reserved for them.
    merged.shrink_to_fit();
    Ok(merged)
}

/// The set of values one column may take, plus whether `NULL` is allowed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Domain {
    values: ValueSet,
    null_allowed: bool,
}

impl Domain {
    pub fn new(values: ValueSet, null_allowed: bool) -> Self {
        Self {
            values,
            null_allowed,
        }
    }

    pub fn all(value_type: ConnectorValueType) -> Self {
        Self::new(ValueSet::all(value_type), true)
    }

    pub const fn none(value_type: ConnectorValueType) -> Self {
        Self {
            values: ValueSet::none(value_type),
            null_allowed: false,
        }
    }

    pub const fn only_null(value_type: ConnectorValueType) -> Self {
        Self {
            values: ValueSet::none(value_type),
            null_allowed: true,
        }
    }

    pub fn not_null(value_type: ConnectorValueType) -> Self {
        Self::new(ValueSet::all(value_type), false)
    }

    pub fn single_value(value: ConnectorValue) -> Result<Self, ConnectorError> {
        let value_type = value.value_type();
        Ok(Self::new(
            ValueSet::of_values(value_type, vec![value])?,
            false,
        ))
    }

    pub const fn values(&self) -> &ValueSet {
        &self.values
    }

    pub const fn null_allowed(&self) -> bool {
        self.null_allowed
    }

    pub const fn value_type(&self) -> ConnectorValueType {
        self.values.value_type
    }

    pub fn is_none(&self) -> bool {
        self.values.is_none() && !self.null_allowed
    }

    pub fn is_all(&self) -> bool {
        self.values.is_all() && self.null_allowed
    }

    pub fn intersect(&self, other: &Self) -> Result<Self, ConnectorError> {
        Ok(Self::new(
            self.values.intersect(&other.values)?,
            self.null_allowed && other.null_allowed,
        ))
    }

    pub fn union(&self, other: &Self) -> Result<Self, ConnectorError> {
        Ok(Self::new(
            self.values.union(&other.values)?,
            self.null_allowed || other.null_allowed,
        ))
    }

    /// Whether this domain can be satisfied by any value or null.
    pub fn overlaps(&self, other: &Self) -> Result<bool, ConnectorError> {
        self.values.check_type(&other.values)?;
        Ok((self.null_allowed && other.null_allowed)
            || ranges_overlap([self.values.ranges(), other.values.ranges()])?)
    }

    /// Pairwise overlap alone does not prove a common candidate across three
    /// unions of ranges. Check all three streams together, including NULL.
    pub fn overlaps_three(&self, b: &Self, c: &Self) -> Result<bool, ConnectorError> {
        self.values.check_type(&b.values)?;
        self.values.check_type(&c.values)?;
        Ok((self.null_allowed && b.null_allowed && c.null_allowed)
            || ranges_overlap([self.values.ranges(), b.values.ranges(), c.values.ranges()])?)
    }

    /// Compare with a connector's validated inclusive statistics. Either side
    /// can be absent. Bounds constrain non-null values only.
    pub fn overlaps_bounds(
        &self,
        may_have_null: bool,
        may_have_non_null: bool,
        lower: Option<ConnectorValueRef<'_>>,
        upper: Option<ConnectorValueRef<'_>>,
    ) -> Result<bool, ConnectorError> {
        self.check_bound_types(lower, upper)?;
        if self.null_allowed && may_have_null {
            return Ok(true);
        }
        if !may_have_non_null {
            return Ok(false);
        }
        Ok(first_within_bounds(self.values.ranges(), lower, upper)?.is_some())
    }

    /// Judge the same statistics as [`Self::overlaps_bounds`], also reporting
    /// whether every row they describe satisfies this domain. One range lookup
    /// answers both questions.
    pub fn judge_bounds(
        &self,
        may_have_null: bool,
        may_have_non_null: bool,
        lower: Option<ConnectorValueRef<'_>>,
        upper: Option<ConnectorValueRef<'_>>,
    ) -> Result<BoundsJudgement, ConnectorError> {
        self.check_bound_types(lower, upper)?;
        let null_matches = may_have_null && self.null_allowed;
        let nulls_covered = !may_have_null || self.null_allowed;
        if !may_have_non_null {
            return Ok(BoundsJudgement {
                overlaps: null_matches,
                covers: nulls_covered,
            });
        }
        let first = first_within_bounds(self.values.ranges(), lower, upper)?;
        let covers = match first {
            Some(range) if nulls_covered => encloses_bounds(range, lower, upper)?,
            _ => false,
        };
        Ok(BoundsJudgement {
            overlaps: null_matches || first.is_some(),
            covers,
        })
    }

    fn check_bound_types(
        &self,
        lower: Option<ConnectorValueRef<'_>>,
        upper: Option<ConnectorValueRef<'_>>,
    ) -> Result<(), ConnectorError> {
        for endpoint in [lower, upper].into_iter().flatten() {
            if endpoint.value_type() != self.value_type() {
                return Err(invalid(
                    "connector statistics bound type differs from its column type",
                ));
            }
        }
        Ok(())
    }
}

/// What inclusive statistics prove about the rows they describe.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BoundsJudgement {
    /// Some row may satisfy the domain. `false` proves that none does.
    pub overlaps: bool,
    /// Every row satisfies the domain. `false` only means this is not proven:
    /// neighbouring ranges are never joined to cover a gap-free sequence.
    pub covers: bool,
}

/// A per-column conjunction of [`Domain`]s.
///
/// `None` means the predicate is unsatisfiable. A column absent from the map
/// is unconstrained, so an empty map is the unconstrained predicate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TupleDomain<C: Ord + Clone + Debug> {
    domains: Option<BTreeMap<C, Domain>>,
}

impl<C: Ord + Clone + Debug> TupleDomain<C> {
    pub const fn all() -> Self {
        Self {
            domains: Some(BTreeMap::new()),
        }
    }

    pub const fn none() -> Self {
        Self { domains: None }
    }

    pub fn with_column_domains(mut domains: BTreeMap<C, Domain>) -> Result<Self, ConnectorError> {
        if domains.len() > MAX_TUPLE_DOMAIN_COLUMNS {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector tuple domain column count exceeds the hard limit",
            ));
        }
        if domains.values().any(Domain::is_none) {
            return Ok(Self::none());
        }
        // Normalize the already owned map without reconstructing its tree.
        domains.retain(|_, domain| !domain.is_all());
        Ok(Self {
            domains: Some(domains),
        })
    }

    pub const fn is_none(&self) -> bool {
        self.domains.is_none()
    }

    pub fn is_all(&self) -> bool {
        self.domains.as_ref().is_some_and(BTreeMap::is_empty)
    }

    pub fn domains(&self) -> Option<&BTreeMap<C, Domain>> {
        self.domains.as_ref()
    }

    pub fn domain_for(&self, column: &C) -> Option<&Domain> {
        self.domains.as_ref()?.get(column)
    }

    pub fn columns(&self) -> impl Iterator<Item = &C> {
        self.domains.iter().flat_map(BTreeMap::keys)
    }

    /// Only columns constrained by both tuples can disprove overlap.
    pub fn overlaps(&self, other: &Self) -> Result<bool, ConnectorError> {
        let (Some(left), Some(right)) = (&self.domains, &other.domains) else {
            return Ok(false);
        };
        let (smaller, larger) = if left.len() <= right.len() {
            (left, right)
        } else {
            (right, left)
        };
        for (column, domain) in smaller {
            if let Some(other) = larger.get(column)
                && !domain.overlaps(other)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub fn intersect(&self, other: &Self) -> Result<Self, ConnectorError> {
        let (Some(left), Some(right)) = (&self.domains, &other.domains) else {
            return Ok(Self::none());
        };
        let mut merged = left.clone();
        for (column, domain) in right {
            match merged.get(column) {
                Some(existing) => {
                    let intersected = existing.intersect(domain)?;
                    if intersected.is_none() {
                        return Ok(Self::none());
                    }
                    merged.insert(column.clone(), intersected);
                }
                None => {
                    merged.insert(column.clone(), domain.clone());
                }
            }
        }
        Self::with_column_domains(merged)
    }

    /// Keep only the columns a caller can evaluate, widening the rest to all.
    pub fn filter_columns(&self, keep: impl Fn(&C) -> bool) -> Self {
        match &self.domains {
            None => Self::none(),
            Some(domains) => Self {
                domains: Some(
                    domains
                        .iter()
                        .filter(|(column, _)| keep(column))
                        .map(|(column, domain)| (column.clone(), domain.clone()))
                        .collect(),
                ),
            },
        }
    }

    pub fn transform_keys<D: Ord + Clone + Debug>(
        &self,
        mut map: impl FnMut(&C) -> Option<D>,
    ) -> TupleDomain<D> {
        match &self.domains {
            None => TupleDomain::none(),
            Some(domains) => TupleDomain {
                domains: Some(
                    domains
                        .iter()
                        .filter_map(|(column, domain)| {
                            map(column).map(|mapped| (mapped, domain.clone()))
                        })
                        .collect(),
                ),
            },
        }
    }
}

/// An optional, statement-local evaluator. Unknown results keep the candidate.
/// Only planning can borrow this capability. Never retain it in the scan.
pub type PartitionPredicate =
    dyn Fn(&BTreeMap<String, Option<ConnectorValue>>) -> Result<bool, ConnectorError> + Send + Sync;

/// A coordinator-side predicate for facts available only while enumerating
/// splits. It owns no planning controls. The caller supplies the deadline
/// and cancellation view of the current enumeration, including retries.
pub type SplitPredicate = dyn Fn(
        &BTreeMap<String, Option<ConnectorValue>>,
        std::time::Instant,
        Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<bool, ConnectorError>
    + Send
    + Sync;

#[derive(Clone)]
pub struct PartitionFilter {
    pub summary: TupleDomain<String>,
    pub predicate: Option<Arc<PartitionPredicate>>,
    pub split_predicate: Option<Arc<SplitPredicate>>,
}

impl Debug for PartitionFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionFilter")
            .field("has_predicate", &self.predicate.is_some())
            .field("has_split_predicate", &self.split_predicate.is_some())
            .finish_non_exhaustive()
    }
}

impl PartialEq for PartitionFilter {
    fn eq(&self, other: &Self) -> bool {
        self.summary == other.summary
            && match (&self.predicate, &other.predicate) {
                (None, None) => true,
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                _ => false,
            }
            && match (&self.split_predicate, &other.split_predicate) {
                (None, None) => true,
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                _ => false,
            }
    }
}

/// A named function reference inside a [`ConnectorExpression`].
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ConnectorFunctionName(Arc<str>);

impl ConnectorFunctionName {
    pub fn try_new(name: impl AsRef<str>) -> Result<Self, ConnectorError> {
        let name = name.as_ref();
        if name.is_empty() || name.len() > 256 || !name.is_ascii() {
            return Err(invalid("connector function name must be bounded ASCII"));
        }
        Ok(Self(Arc::from(name)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The residual expression a connector may accept beyond a [`TupleDomain`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorExpression {
    /// `None` is the typed `NULL` literal.
    Constant {
        value: Option<ConnectorValue>,
        value_type: ConnectorValueType,
    },
    Variable {
        name: Arc<str>,
        value_type: ConnectorValueType,
    },
    FieldDereference {
        target: Box<ConnectorExpression>,
        field_index: u32,
        value_type: ConnectorValueType,
    },
    Call {
        function: ConnectorFunctionName,
        value_type: ConnectorValueType,
        arguments: Vec<ConnectorExpression>,
    },
}

impl ConnectorExpression {
    pub const fn value_type(&self) -> ConnectorValueType {
        match self {
            Self::Constant { value_type, .. }
            | Self::Variable { value_type, .. }
            | Self::FieldDereference { value_type, .. }
            | Self::Call { value_type, .. } => *value_type,
        }
    }

    /// Validate node count and depth before an expression crosses the SPI.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        self.validate_observed(|_| Ok(()))
    }

    /// Borrow the original expression law and one callback per actual node.
    /// The caller owns numerical admission and its checkpoint scope.
    pub fn validate_observed<E: From<ConnectorError>>(
        &self,
        mut observe: impl FnMut(&Self) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut nodes = 0_usize;
        self.walk(1, &mut nodes, &mut observe)
    }

    fn walk<E: From<ConnectorError>>(
        &self,
        depth: usize,
        nodes: &mut usize,
        observe: &mut impl FnMut(&Self) -> Result<(), E>,
    ) -> Result<(), E> {
        if depth > MAX_CONNECTOR_EXPRESSION_DEPTH {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector expression depth exceeds the hard limit",
            )
            .into());
        }
        *nodes += 1;
        if *nodes > MAX_CONNECTOR_EXPRESSION_NODES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector expression node count exceeds the hard limit",
            )
            .into());
        }
        match self {
            Self::Constant { value, value_type } => {
                if let Some(value) = value
                    && value.value_type() != *value_type
                {
                    return Err(invalid("connector constant type differs from its value").into());
                }
                observe(self)
            }
            Self::Variable { name, .. } => {
                if name.is_empty() {
                    return Err(
                        invalid("connector expression variable name must not be empty").into(),
                    );
                }
                observe(self)
            }
            Self::FieldDereference { target, .. } => {
                observe(self)?;
                target.walk(depth + 1, nodes, observe)
            }
            Self::Call { arguments, .. } => {
                observe(self)?;
                for argument in arguments {
                    argument.walk(depth + 1, nodes, observe)?;
                }
                Ok(())
            }
        }
    }

    /// Every free variable name referenced by this expression.
    pub fn variable_names(&self, out: &mut Vec<Arc<str>>) {
        let result = self.visit_variable_names_observed(&mut |name| {
            out.push(name.clone());
            Ok::<_, std::convert::Infallible>(())
        });
        match result {
            Ok(()) => {}
            Err(never) => match never {},
        }
    }

    pub(crate) fn visit_variable_names_observed<E>(
        &self,
        observe: &mut impl FnMut(&Arc<str>) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Constant { .. } => Ok(()),
            Self::Variable { name, .. } => observe(name),
            Self::FieldDereference { target, .. } => target.visit_variable_names_observed(observe),
            Self::Call { arguments, .. } => {
                for argument in arguments {
                    argument.visit_variable_names_observed(observe)?;
                }
                Ok(())
            }
        }
    }
    /// The always-true expression.
    pub fn constant_true() -> Self {
        Self::Constant {
            value: Some(ConnectorValue::Boolean(true)),
            value_type: ConnectorValueType::Boolean,
        }
    }

    pub fn is_constant_true(&self) -> bool {
        matches!(
            self,
            Self::Constant {
                value: Some(ConnectorValue::Boolean(true)),
                ..
            }
        )
    }
}

/// The full filter offered to a connector: a summary domain plus a residual
/// expression whose variables are all bound to column handles.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Constraint<C: Ord + Clone + Debug> {
    summary: TupleDomain<C>,
    expression: ConnectorExpression,
    assignments: BTreeMap<Arc<str>, C>,
}

impl<C: Ord + Clone + Debug> Constraint<C> {
    pub fn try_new(
        summary: TupleDomain<C>,
        expression: ConnectorExpression,
        assignments: BTreeMap<Arc<str>, C>,
    ) -> Result<Self, ConnectorError> {
        expression.validate()?;
        let mut variables = Vec::new();
        expression.variable_names(&mut variables);
        for variable in &variables {
            if !assignments.contains_key(variable) {
                return Err(invalid(
                    "connector constraint expression variable has no column assignment",
                ));
            }
        }
        Ok(Self {
            summary,
            expression,
            assignments,
        })
    }

    /// A constraint that carries only a summary domain.
    pub fn of_summary(summary: TupleDomain<C>) -> Self {
        Self {
            summary,
            expression: ConnectorExpression::constant_true(),
            assignments: BTreeMap::new(),
        }
    }

    pub const fn summary(&self) -> &TupleDomain<C> {
        &self.summary
    }

    pub const fn expression(&self) -> &ConnectorExpression {
        &self.expression
    }

    pub const fn assignments(&self) -> &BTreeMap<Arc<str>, C> {
        &self.assignments
    }
}

#[cfg(test)]
mod tests;
