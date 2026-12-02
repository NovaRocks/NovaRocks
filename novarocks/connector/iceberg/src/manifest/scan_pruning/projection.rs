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

use std::cmp::Ordering;

use arrow::datatypes::Date32Type;
use novarocks_spi::connector::read_stack::{Bound, ConnectorValue, Range};

use crate::iceberg::expr::PredicateOperator;
use crate::iceberg::spec::{Datum, FieldSummary, PrimitiveLiteral, PrimitiveType, Transform};
use crate::iceberg::transform::create_transform_function;
use crate::manifest::domain_projection::{
    connector_native_datum, range_comparisons, shift_legacy_time_bound,
};
use crate::manifest::partition_pruning::decode_typed_bound;

pub(super) struct ScanSummaryBounds {
    bounds: Option<(Datum, Datum)>,
    contains_nan: Option<bool>,
    floating: bool,
}

impl ScanSummaryBounds {
    pub(super) fn new(ty: &PrimitiveType, summary: &FieldSummary, narrow_encoding: bool) -> Self {
        let ordered = || {
            let lower = decode_scan_bound(ty, summary.lower_bound.as_ref()?, narrow_encoding)?;
            let upper = decode_scan_bound(ty, summary.upper_bound.as_ref()?, narrow_encoding)?;
            (!compare(&lower, &upper)?.is_gt()).then_some((lower, upper))
        };
        Self {
            bounds: ordered(),
            contains_nan: summary.contains_nan,
            floating: matches!(ty, PrimitiveType::Float | PrimitiveType::Double),
        }
    }

    fn satisfies(&self, operator: PredicateOperator, value: &Datum) -> bool {
        if self.floating && value.is_nan() {
            return self.contains_nan != Some(false) || operator != PredicateOperator::Eq;
        }
        if self.floating && self.contains_nan != Some(false) {
            // SQL can place NaN above regular numbers, while the Iceberg
            // bounds describe only the ordinary values.
            return true;
        }
        let Some((lower, upper)) = &self.bounds else {
            return true;
        };
        let (Some(lower), Some(upper)) = (compare(lower, value), compare(upper, value)) else {
            return true;
        };
        match operator {
            PredicateOperator::Eq => !lower.is_gt() && !upper.is_lt(),
            PredicateOperator::LessThan => lower.is_lt(),
            PredicateOperator::LessThanOrEq => !lower.is_gt(),
            PredicateOperator::GreaterThan => upper.is_gt(),
            PredicateOperator::GreaterThanOrEq => !upper.is_lt(),
            _ => true,
        }
    }

    fn overlaps_ordinals(&self, low: Option<Datum>, high: Option<Datum>) -> bool {
        low.as_ref()
            .is_none_or(|point| self.satisfies(PredicateOperator::GreaterThanOrEq, point))
            && high
                .as_ref()
                .is_none_or(|point| self.satisfies(PredicateOperator::LessThanOrEq, point))
    }
}

fn decode_scan_bound(ty: &PrimitiveType, bytes: &[u8], narrow_encoding: bool) -> Option<Datum> {
    match ty {
        PrimitiveType::Long | PrimitiveType::Double if bytes.len() == 4 && !narrow_encoding => {
            return None;
        }
        PrimitiveType::Decimal { .. } if bytes.is_empty() || bytes.len() > size_of::<i128>() => {
            return None;
        }
        // There is no portable total order of UUID bounds across writers.
        PrimitiveType::Uuid => return None,
        _ => {}
    }
    let datum = decode_typed_bound(ty, bytes)?;
    if datum.is_nan() {
        return None;
    }
    if let (PrimitiveType::Decimal { precision, .. }, PrimitiveLiteral::Int128(unscaled)) =
        (ty, datum.literal())
    {
        let limit = 10i128.checked_pow(*precision)?;
        if unscaled.unsigned_abs() >= limit as u128 {
            return None;
        }
    }
    Some(datum)
}

fn compare(left: &Datum, right: &Datum) -> Option<Ordering> {
    use PrimitiveLiteral::*;
    let left_type = left.data_type();
    let right_type = right.data_type();
    if left_type == right_type {
        // Datum's float order distinguishes -0 from +0.
        return match (left.literal(), right.literal()) {
            (Float(a), Float(b)) => a.0.partial_cmp(&b.0),
            (Double(a), Double(b)) => a.0.partial_cmp(&b.0),
            (UInt128(_), UInt128(_)) => None,
            _ => left.partial_cmp(right),
        };
    }
    match (left_type, right_type, left.literal(), right.literal()) {
        (PrimitiveType::Int, PrimitiveType::Long, Int(a), Long(b)) => Some(i64::from(*a).cmp(b)),
        (PrimitiveType::Long, PrimitiveType::Int, Long(a), Int(b)) => Some(a.cmp(&i64::from(*b))),
        (PrimitiveType::Float, PrimitiveType::Double, Float(a), Double(b)) => {
            f64::from(a.0).partial_cmp(&b.0)
        }
        (PrimitiveType::Double, PrimitiveType::Float, Double(a), Float(b)) => {
            a.0.partial_cmp(&f64::from(b.0))
        }
        (
            PrimitiveType::Decimal { scale: a, .. },
            PrimitiveType::Decimal { scale: b, .. },
            Int128(left),
            Int128(right),
        ) if a == b => Some(left.cmp(right)),
        _ => None,
    }
}

pub(super) fn variable_payload(value: &ConnectorValue) -> u64 {
    match value {
        ConnectorValue::Varchar(value) => value.len() as u64,
        ConnectorValue::Varbinary(value) | ConnectorValue::Fixed(value) => value.len() as u64,
        _ => 0,
    }
}

pub(super) fn may_match_range(
    transform: Transform,
    range: &Range,
    query: &PrimitiveType,
    writer: &PrimitiveType,
    bounds: &ScanSummaryBounds,
) -> bool {
    // Without both bounds only the independent NULL/NaN evidence is usable.
    if bounds.bounds.is_none() {
        return range.single_value().is_none_or(|value| {
            !matches!(value, ConnectorValue::Real(value) if value.is_nan())
                && !matches!(value, ConnectorValue::Double(value) if value.is_nan())
                || bounds.contains_nan != Some(false)
        });
    }

    match transform {
        Transform::Identity => range_comparisons(range).all(|(operator, value)| {
            exact_datum(value, query).is_none_or(|value| bounds.satisfies(operator, &value))
        }),
        Transform::Bucket(_) => range.single_value().is_none_or(|point| {
            bucket_point(transform, point, query, writer, bounds).unwrap_or(true)
        }),
        Transform::Truncate(width)
            if matches!(
                writer,
                PrimitiveType::Int | PrimitiveType::Long | PrimitiveType::Decimal { .. }
            ) =>
        {
            truncate_integral(range, query, writer, width, bounds).unwrap_or(true)
        }
        Transform::Truncate(width) => truncate_variable(range, query, width, bounds),
        Transform::Year | Transform::Month | Transform::Day | Transform::Hour => {
            temporal_range(transform, range, query, writer, bounds).unwrap_or(true)
        }
        _ => true,
    }
}

fn exact_datum(value: &ConnectorValue, ty: &PrimitiveType) -> Option<Datum> {
    connector_native_datum(value, ty).filter(|datum| datum.data_type() == ty)
}

type Span = (i128, i128);

fn carrier_limits(ty: &PrimitiveType) -> Option<Span> {
    Some(match ty {
        PrimitiveType::Int | PrimitiveType::Date => (i128::from(i32::MIN), i128::from(i32::MAX)),
        PrimitiveType::Long
        | PrimitiveType::Timestamp
        | PrimitiveType::Timestamptz
        | PrimitiveType::TimestampNs
        | PrimitiveType::TimestamptzNs => (i128::from(i64::MIN), i128::from(i64::MAX)),
        PrimitiveType::Decimal { precision, .. } => {
            let max = 10i128.checked_pow(*precision)? - 1;
            (-max, max)
        }
        _ => return None,
    })
}

/// Convert an orderable integral domain to closed writer bounds using a
/// wider arithmetic carrier. An empty intersection is still known.
fn writer_span(range: &Range, query: &PrimitiveType, writer: &PrimitiveType) -> Option<Span> {
    let (min, max) = carrier_limits(query)?;
    let endpoints = |bound: &Bound, default: i128, adjustment: i128| -> Option<i128> {
        let point = |value| {
            Some(match exact_datum(value, query)?.literal() {
                PrimitiveLiteral::Int(value) => i128::from(*value),
                PrimitiveLiteral::Long(value) => i128::from(*value),
                PrimitiveLiteral::Int128(value) => *value,
                _ => return None,
            })
        };
        match bound {
            Bound::Unbounded => Some(default),
            Bound::Inclusive(value) => point(value),
            Bound::Exclusive(value) => point(value)?.checked_add(adjustment),
        }
    };
    let mut low = endpoints(range.low(), min, 1)?;
    let mut high = endpoints(range.high(), max, -1)?;
    if writer != query {
        match (query, writer) {
            (PrimitiveType::Int, PrimitiveType::Long)
            | (PrimitiveType::Long, PrimitiveType::Int) => {}
            (PrimitiveType::Decimal { scale: a, .. }, PrimitiveType::Decimal { scale: b, .. })
                if a == b => {}
            (PrimitiveType::Timestamp | PrimitiveType::TimestampNs, PrimitiveType::Date) => {
                let day = temporal_unit(query)? * 24;
                low = low.div_euclid(day) + i128::from(low.rem_euclid(day) != 0);
                high = high.div_euclid(day);
            }
            _ => return None,
        }
    }
    let (writer_min, writer_max) = carrier_limits(writer)?;
    Some((low.max(writer_min), high.min(writer_max)))
}

/// Compare the complete source interval across native floor arithmetic and
/// fixed-width Java arithmetic. A wrap anywhere in a non-point interval can
/// make endpoints insufficient.
fn truncate_integral(
    range: &Range,
    query: &PrimitiveType,
    writer: &PrimitiveType,
    width: u32,
    bounds: &ScanSummaryBounds,
) -> Option<bool> {
    let (low, high) = writer_span(range, query, writer)?;
    if high < low {
        return Some(false);
    }
    let width = i128::from(width);
    let floor = |value: i128| value.checked_sub(value.rem_euclid(width));
    let (min, max) = carrier_limits(writer)?;
    if low == high {
        let normal = floor(low)?;
        let matches = |value| {
            partition_integral(writer, value)
                .is_none_or(|value| bounds.satisfies(PredicateOperator::Eq, &value))
        };
        return Some(match writer {
            PrimitiveType::Int => {
                let value = low as i32;
                let width = width as i32;
                let java = value.wrapping_sub(((value % width).wrapping_add(width)) % width);
                matches(i128::from(normal as i32)) || matches(i128::from(java))
            }
            PrimitiveType::Long => {
                let value = low as i64;
                let width = width as i64;
                let java = value.wrapping_sub(((value % width).wrapping_add(width)) % width);
                matches(i128::from(normal as i64)) || matches(i128::from(java))
            }
            _ => matches(normal),
        });
    }
    let (projected_low, projected_high) = (floor(low)?, floor(high)?);
    if projected_low < min || projected_high > max {
        return None;
    }
    if *writer == PrimitiveType::Int && high >= 0 {
        let nonnegative_low = low.max(0);
        let max_remainder = if nonnegative_low / width < high / width {
            width - 1
        } else {
            high % width
        };
        if max_remainder + width > max {
            return None;
        }
    }
    Some(bounds.overlaps_ordinals(
        partition_integral(writer, projected_low),
        partition_integral(writer, projected_high),
    ))
}

fn partition_integral(ty: &PrimitiveType, value: i128) -> Option<Datum> {
    Some(match ty {
        PrimitiveType::Int => Datum::int(i32::try_from(value).ok()?),
        PrimitiveType::Long => Datum::long(i64::try_from(value).ok()?),
        PrimitiveType::Date => Datum::date(i32::try_from(value).ok()?),
        PrimitiveType::Timestamp => Datum::timestamp_micros(i64::try_from(value).ok()?),
        PrimitiveType::Timestamptz => Datum::timestamptz_micros(i64::try_from(value).ok()?),
        PrimitiveType::TimestampNs => Datum::timestamp_nanos(i64::try_from(value).ok()?),
        PrimitiveType::TimestamptzNs => Datum::timestamptz_nanos(i64::try_from(value).ok()?),
        PrimitiveType::Decimal { .. } => {
            Datum::try_from_bytes(&value.to_be_bytes(), ty.clone()).ok()?
        }
        _ => return None,
    })
}

fn bucket_point(
    transform: Transform,
    point: &ConnectorValue,
    query: &PrimitiveType,
    writer: &PrimitiveType,
    bounds: &ScanSummaryBounds,
) -> Option<bool> {
    let datum = exact_datum(point, query)?;
    let writer_datum = if query == writer {
        datum
    } else {
        let value = match (query, writer, datum.literal()) {
            (PrimitiveType::Int, PrimitiveType::Long, PrimitiveLiteral::Int(value)) => {
                i128::from(*value)
            }
            (PrimitiveType::Long, PrimitiveType::Int, PrimitiveLiteral::Long(value)) => {
                let Ok(value) = i32::try_from(*value) else {
                    return Some(false);
                };
                i128::from(value)
            }
            (
                PrimitiveType::Decimal { scale: a, .. },
                PrimitiveType::Decimal { scale: b, .. },
                PrimitiveLiteral::Int128(value),
            ) if a == b => *value,
            (
                PrimitiveType::Timestamp | PrimitiveType::TimestampNs,
                PrimitiveType::Date,
                PrimitiveLiteral::Long(value),
            ) => {
                let unit = temporal_unit(query)? * 24;
                let value = i128::from(*value);
                if value.rem_euclid(unit) != 0 {
                    return Some(false);
                }
                let Ok(days) = i32::try_from(value.div_euclid(unit)) else {
                    return Some(false);
                };
                i128::from(days)
            }
            _ => return None,
        };
        partition_integral(writer, value)?
    };
    let partition = create_transform_function(&transform)
        .ok()?
        .transform_literal(&writer_datum)
        .ok()??;
    Some(bounds.satisfies(PredicateOperator::Eq, &partition))
}

fn truncate_variable(
    range: &Range,
    query: &PrimitiveType,
    width: u32,
    bounds: &ScanSummaryBounds,
) -> bool {
    range_comparisons(range).all(|(operator, value)| {
        let Some(value) = exact_datum(value, query) else {
            return true;
        };
        let Some(truncated) = create_transform_function(&Transform::Truncate(width))
            .ok()
            .and_then(|transform| transform.transform_literal(&value).ok().flatten())
        else {
            return true;
        };
        // A prefix equal to the width can represent many different source
        // values. Only a shorter prefix proves a strict range boundary.
        let is_complete = match truncated.literal() {
            PrimitiveLiteral::String(value) => value.chars().count() < width as usize,
            PrimitiveLiteral::Binary(value) => value.len() < width as usize,
            _ => return true,
        };
        let projected_operator = match (operator, is_complete) {
            (PredicateOperator::GreaterThan, false) => PredicateOperator::GreaterThanOrEq,
            (PredicateOperator::LessThan, false) => PredicateOperator::LessThanOrEq,
            _ => operator,
        };
        bounds.satisfies(projected_operator, &truncated)
    })
}

fn temporal_unit(ty: &PrimitiveType) -> Option<i128> {
    match ty {
        PrimitiveType::Timestamp | PrimitiveType::Timestamptz => Some(3_600_000_000),
        PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => Some(3_600_000_000_000),
        _ => None,
    }
}

fn temporal_range(
    transform: Transform,
    range: &Range,
    query: &PrimitiveType,
    writer: &PrimitiveType,
    bounds: &ScanSummaryBounds,
) -> Option<bool> {
    let (low, high) = writer_span(range, query, writer)?;
    if high < low {
        return Some(false);
    }
    if transform == Transform::Hour {
        let unit = temporal_unit(writer)?;
        let (low, high) = (low.div_euclid(unit), high.div_euclid(unit));
        // Verify the entire matching source span. The upper test is needed
        // even when the lower SQL argument itself projects into INT32.
        let (low, high) = (
            Datum::int(i32::try_from(low).ok()?),
            Datum::int(i32::try_from(high).ok()?),
        );
        let high = shift_legacy_time_bound(&high, false).unwrap_or(high);
        return Some(bounds.overlaps_ordinals(Some(low), Some(high)));
    }
    let project = |point: i128| -> Option<Datum> {
        if transform == Transform::Day {
            let days = if *writer == PrimitiveType::Date {
                point
            } else {
                point.div_euclid(temporal_unit(writer)? * 24)
            };
            return Some(Datum::date(i32::try_from(days).ok()?));
        }
        // Guard the SDK Date32 literal path before entering its conversion.
        // A failed conversion of one endpoint weakens only that endpoint.
        if *writer == PrimitiveType::Date {
            Date32Type::to_naive_date_opt(i32::try_from(point).ok()?)?;
        }
        let datum = partition_integral(writer, point)?;
        create_transform_function(&transform)
            .ok()?
            .transform_literal(&datum)
            .ok()?
    };
    let low = project(low);
    let high = project(high).map(|point| {
        if transform == Transform::Day && *writer == PrimitiveType::Date {
            point
        } else {
            shift_legacy_time_bound(&point, false).unwrap_or(point)
        }
    });
    Some(bounds.overlaps_ordinals(low, high))
}
