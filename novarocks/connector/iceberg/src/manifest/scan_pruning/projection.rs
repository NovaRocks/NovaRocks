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

//! Values a partition field can hold for rows matching a source predicate.
//!
//! The projection knows nothing about its consumer. Manifest summaries, file
//! partition values and metadata DELETE all compare against the same domain.

use std::collections::BTreeSet;

use arrow::datatypes::Date32Type;
use novarocks_connector_types::{
    Bound, ConnectorError, ConnectorErrorKind, ConnectorValue, ConnectorValueType, Domain,
    MAX_VALUE_SET_RANGES, Range, ValueSet,
};

use crate::iceberg::spec::{
    Datum, FormatVersion, PrimitiveLiteral, PrimitiveType, Transform, Type,
};
use crate::iceberg::transform::create_transform_function;
use crate::manifest::domain_projection::{
    connector_native_datum, connector_value_ref, connector_value_type,
};
use crate::manifest::partition_types::legal_partition_type_join;

#[cfg(test)]
mod tests;

/// Closed bounds on a wider arithmetic carrier. The interval is empty when
/// the low bound is above the high bound.
type Span = (i128, i128);
/// A projected interval. A missing end could not be computed safely.
type Ends = (Option<i128>, Option<i128>);

/// Values one partition field may hold for rows whose source value lies in
/// `source`. `None` means that not even NULL can be inferred.
///
/// `declared` is the source type of the snapshot or table being evaluated.
/// Files can also have been written with its legal predecessor, so each
/// possible writer contributes its own values. `partition` is the resolved
/// type of the partition field, and `source` can be narrower than `declared`
/// when a condition was bound before a type promotion.
// Design: ADR-0387 (docs/adr/ADR-0387-project-iceberg-partitions-once-per-spec-from-writer-semantics.md)
pub(crate) fn project_partition(
    transform: Transform,
    declared: &PrimitiveType,
    version: FormatVersion,
    partition: &PrimitiveType,
    source: &Domain,
) -> Result<Option<Domain>, ConnectorError> {
    if !supports_projection(transform) {
        return Ok(None);
    }
    let Some(value_type) = connector_value_type(partition) else {
        return Ok(None);
    };
    let writers: Vec<_> = writer_types(declared, version)
        .filter_map(|writer| {
            match transform.result_type(&Type::Primitive(writer.clone())) {
                Ok(Type::Primitive(result)) => Some((writer, result)),
                // This writer cannot have used the transform, such as DATE
                // with hour.
                _ => None,
            }
        })
        .collect();
    if writers.is_empty() {
        return Ok(None);
    }
    let values = source.values();
    let projected = if values.is_none() {
        Some(ValueSet::none(value_type))
    } else if values.is_all()
        || writers.iter().any(|(_, result)| {
            legal_partition_type_join(version, partition, result).as_ref() != Some(partition)
        })
    {
        None
    } else {
        match project_ranges(transform, &writers, partition, value_type, values)? {
            Some(ranges) => merge(value_type, ranges)?,
            None => None,
        }
    };
    Ok(Some(Domain::new(
        projected.unwrap_or_else(|| ValueSet::all(value_type)),
        source.null_allowed(),
    )))
}

/// Whether a domain of the source column restricts partition values.
pub(crate) fn supports_projection(transform: Transform) -> bool {
    match transform {
        Transform::Unknown | Transform::Void => false,
        Transform::Bucket(width) | Transform::Truncate(width) => {
            width != 0 && i32::try_from(width).is_ok()
        }
        _ => true,
    }
}

/// A writer schema can be expired while its files remain live, so the wider
/// declaration does not prove that every live file was written with it.
fn writer_types(
    declared: &PrimitiveType,
    version: FormatVersion,
) -> impl Iterator<Item = PrimitiveType> {
    let predecessor = match declared {
        PrimitiveType::Long => Some(PrimitiveType::Int),
        PrimitiveType::Double => Some(PrimitiveType::Float),
        PrimitiveType::Timestamp | PrimitiveType::TimestampNs if version == FormatVersion::V3 => {
            Some(PrimitiveType::Date)
        }
        _ => None,
    };
    std::iter::once(declared.clone()).chain(predecessor)
}

/// `None` leaves every non-null partition value possible.
fn project_ranges(
    transform: Transform,
    writers: &[(PrimitiveType, PrimitiveType)],
    partition: &PrimitiveType,
    value_type: ConnectorValueType,
    values: &ValueSet,
) -> Result<Option<Vec<Range>>, ConnectorError> {
    let Some(source) = source_primitive(values.value_type()) else {
        return Ok(None);
    };
    let mut projected = Vec::new();
    match transform {
        Transform::Identity => {
            // Every writer stores the source value itself.
            for range in values.ranges() {
                let bounds = [range.low(), range.high()]
                    .map(|bound| map_bound(bound, |value| promote(value, &source, partition)));
                let [Some(low), Some(high)] = bounds else {
                    return Ok(None);
                };
                projected.push(Range::try_new(value_type, low, high)?);
            }
        }
        Transform::Bucket(_) => {
            let Some(buckets) = project_buckets(transform, writers, &source, values) else {
                return Ok(None);
            };
            projected.extend(
                buckets
                    .into_iter()
                    .map(|bucket| Range::equal(ConnectorValue::Integer(bucket))),
            );
        }
        Transform::Truncate(width)
            if matches!(source, PrimitiveType::String | PrimitiveType::Binary) =>
        {
            if writers.iter().any(|(writer, _)| *writer != source) {
                return Ok(None);
            }
            for range in values.ranges() {
                let bounds =
                    [range.low(), range.high()].map(|bound| truncate_bound(bound, width as usize));
                let [Some(low), Some(high)] = bounds else {
                    return Ok(None);
                };
                projected.push(Range::try_new(value_type, low, high)?);
            }
        }
        _ => {
            for range in values.ranges() {
                for (writer, _) in writers {
                    let Some(span) = writer_span(range, &source, writer) else {
                        return Ok(None);
                    };
                    if span.0 > span.1 {
                        continue;
                    }
                    let Some(intervals) = project_span(transform, span, writer) else {
                        return Ok(None);
                    };
                    for (low, high) in intervals {
                        // An end outside the partition type is only widened.
                        let bound = |end: Option<i128>| {
                            end.and_then(|end| integral_value(partition, end))
                                .map_or(Bound::Unbounded, Bound::Inclusive)
                        };
                        projected.push(Range::try_new(value_type, bound(low), bound(high))?);
                    }
                }
            }
        }
    }
    Ok(Some(projected))
}

/// Join the projected ranges. A set that still exceeds the range limit after
/// merging restricts nothing. Wire decoding relies on the limit that
/// `of_ranges` places on its input, so the input is passed in batches.
fn merge(
    value_type: ConnectorValueType,
    ranges: Vec<Range>,
) -> Result<Option<ValueSet>, ConnectorError> {
    let mut merged = ValueSet::none(value_type);
    let mut ranges = ranges.into_iter().peekable();
    while ranges.peek().is_some() {
        let batch = ranges.by_ref().take(MAX_VALUE_SET_RANGES).collect();
        merged = match merged.union(&ValueSet::of_ranges(value_type, batch)?) {
            Ok(merged) => merged,
            Err(error) if error.kind() == ConnectorErrorKind::ResourceExhausted => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
    }
    Ok(Some(merged))
}

fn source_primitive(value_type: ConnectorValueType) -> Option<PrimitiveType> {
    Some(match value_type {
        ConnectorValueType::Boolean => PrimitiveType::Boolean,
        ConnectorValueType::TinyInt
        | ConnectorValueType::SmallInt
        | ConnectorValueType::Integer => PrimitiveType::Int,
        ConnectorValueType::BigInt => PrimitiveType::Long,
        ConnectorValueType::Real => PrimitiveType::Float,
        ConnectorValueType::Double => PrimitiveType::Double,
        ConnectorValueType::Decimal { precision, scale } => PrimitiveType::Decimal {
            precision: u32::from(precision),
            scale: u32::try_from(scale).ok()?,
        },
        ConnectorValueType::Date => PrimitiveType::Date,
        ConnectorValueType::TimeMicros => PrimitiveType::Time,
        ConnectorValueType::TimestampMicros => PrimitiveType::Timestamp,
        ConnectorValueType::TimestampTzMicros => PrimitiveType::Timestamptz,
        ConnectorValueType::TimestampNanos => PrimitiveType::TimestampNs,
        ConnectorValueType::TimestampTzNanos => PrimitiveType::TimestamptzNs,
        ConnectorValueType::Varchar => PrimitiveType::String,
        ConnectorValueType::Varbinary => PrimitiveType::Binary,
        ConnectorValueType::Uuid => PrimitiveType::Uuid,
        ConnectorValueType::Fixed { length } => PrimitiveType::Fixed(u64::from(length)),
        ConnectorValueType::TimestampMillis
        | ConnectorValueType::Temporal(_)
        | ConnectorValueType::NonComparable => return None,
    })
}

fn map_bound(
    bound: &Bound,
    convert: impl FnOnce(&ConnectorValue) -> Option<ConnectorValue>,
) -> Option<Bound> {
    Some(match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Inclusive(value) => Bound::Inclusive(convert(value)?),
        Bound::Exclusive(value) => Bound::Exclusive(convert(value)?),
    })
}

/// Represent a source value in a type that keeps its value and its order.
pub(crate) fn promote(
    value: &ConnectorValue,
    source: &PrimitiveType,
    target: &PrimitiveType,
) -> Option<ConnectorValue> {
    match (source, target) {
        (source, target) if source == target => {}
        (PrimitiveType::Int, PrimitiveType::Long)
        | (PrimitiveType::Float, PrimitiveType::Double) => {}
        (
            PrimitiveType::Decimal {
                precision: from,
                scale: a,
            },
            PrimitiveType::Decimal {
                precision: to,
                scale: b,
            },
        ) if a == b && from <= to => {}
        _ => return None,
    }
    let datum = connector_native_datum(value, target)?;
    Some(connector_value_ref(datum.literal(), target)?.into_owned())
}

fn limits(ty: &PrimitiveType) -> Option<Span> {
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

fn integral(value: &ConnectorValue) -> Option<i128> {
    Some(match value {
        ConnectorValue::TinyInt(value) => i128::from(*value),
        ConnectorValue::SmallInt(value) => i128::from(*value),
        ConnectorValue::Integer(value) | ConnectorValue::Date(value) => i128::from(*value),
        ConnectorValue::BigInt(value)
        | ConnectorValue::TimestampMicros(value)
        | ConnectorValue::TimestampTzMicros(value)
        | ConnectorValue::TimestampNanos(value)
        | ConnectorValue::TimestampTzNanos(value) => i128::from(*value),
        ConnectorValue::Decimal { unscaled, .. } => *unscaled,
        _ => return None,
    })
}

fn integral_value(ty: &PrimitiveType, value: i128) -> Option<ConnectorValue> {
    let (min, max) = limits(ty)?;
    if value < min || value > max {
        return None;
    }
    Some(match ty {
        PrimitiveType::Int => ConnectorValue::Integer(value as i32),
        PrimitiveType::Date => ConnectorValue::Date(value as i32),
        PrimitiveType::Long => ConnectorValue::BigInt(value as i64),
        PrimitiveType::Timestamp => ConnectorValue::TimestampMicros(value as i64),
        PrimitiveType::Timestamptz => ConnectorValue::TimestampTzMicros(value as i64),
        PrimitiveType::TimestampNs => ConnectorValue::TimestampNanos(value as i64),
        PrimitiveType::TimestamptzNs => ConnectorValue::TimestampTzNanos(value as i64),
        PrimitiveType::Decimal { precision, scale } => ConnectorValue::try_decimal(
            value,
            u8::try_from(*precision).ok()?,
            i8::try_from(*scale).ok()?,
        )
        .ok()?,
        _ => return None,
    })
}

/// The values of `writer` inside a source range, in the writer's own unit.
/// `None` means that the two types have no exact integral correspondence.
fn writer_span(range: &Range, source: &PrimitiveType, writer: &PrimitiveType) -> Option<Span> {
    let end = |bound: &Bound, inward: i128| -> Option<Option<i128>> {
        Some(match bound {
            Bound::Unbounded => None,
            Bound::Inclusive(value) => Some(integral(value)?),
            Bound::Exclusive(value) => Some(integral(value)?.checked_add(inward)?),
        })
    };
    let mut low = end(range.low(), 1)?;
    let mut high = end(range.high(), -1)?;
    match (source, writer) {
        (source, writer) if source == writer => {}
        (PrimitiveType::Int, PrimitiveType::Long) | (PrimitiveType::Long, PrimitiveType::Int) => {}
        (PrimitiveType::Decimal { scale: a, .. }, PrimitiveType::Decimal { scale: b, .. })
            if a == b => {}
        (PrimitiveType::Timestamp | PrimitiveType::TimestampNs, PrimitiveType::Date) => {
            // A DATE was promoted to its midnight, so only whole days match.
            let day = hour_units(source)? * 24;
            low = low.map(|low| low.div_euclid(day) + i128::from(low.rem_euclid(day) != 0));
            high = high.map(|high| high.div_euclid(day));
        }
        _ => return None,
    }
    // An open end reaches the limit of the writer's type. The limit of a
    // narrower source type, or a limit in another unit, would lose values.
    let (min, max) = limits(writer)?;
    Some((
        low.map_or(min, |low| low.max(min)),
        high.map_or(max, |high| high.min(max)),
    ))
}

fn hour_units(ty: &PrimitiveType) -> Option<i128> {
    match ty {
        PrimitiveType::Timestamp | PrimitiveType::Timestamptz => Some(3_600_000_000),
        PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => Some(3_600_000_000_000),
        _ => None,
    }
}

fn project_span(transform: Transform, span: Span, writer: &PrimitiveType) -> Option<Vec<Ends>> {
    let (low, high) = span;
    let closed = |(low, high): Span| (Some(low), Some(high));
    let intervals = match transform {
        Transform::Truncate(width) => truncate_span(span, writer, i128::from(width))?,
        // DATE is already the ordinal of its day.
        Transform::Day if *writer == PrimitiveType::Date => vec![span],
        Transform::Hour | Transform::Day => {
            let unit = hour_units(writer)? * if transform == Transform::Day { 24 } else { 1 };
            let low = low.div_euclid(unit);
            fold_int((
                low - i128::from(low < 0),
                shift_legacy(high.div_euclid(unit)),
            ))
        }
        Transform::Year | Transform::Month => {
            let project = |point: i128| -> Option<i128> {
                // Guard the SDK literal path before entering its conversion.
                if *writer == PrimitiveType::Date {
                    Date32Type::to_naive_date_opt(i32::try_from(point).ok()?)?;
                }
                let datum = writer_datum(writer, point)?;
                match *transform_datum(transform, &datum)?.literal() {
                    PrimitiveLiteral::Int(value) => Some(i128::from(value)),
                    _ => None,
                }
            };
            // A failed conversion of one end only releases that end.
            let low =
                project(low).map(|low| low - i128::from(low < 0 && *writer != PrimitiveType::Date));
            return Some(vec![(low, project(high).map(shift_legacy))]);
        }
        _ => return None,
    };
    Some(intervals.into_iter().map(closed).collect())
}

/// Iceberg Java 0.10.0 and earlier stored negative time ordinals one too
/// high. Release 1.12.0 stores some of them one too low for timestamps, which
/// widens the low end where a timestamp is projected.
fn shift_legacy(high: i128) -> i128 {
    high + i128::from(high < 0)
}

/// Hours are computed on 64 bits and stored in 32. The part that leaves the
/// range is contiguous, so it returns as one interval at the opposite end.
fn fold_int((low, high): Span) -> Vec<Span> {
    let (min, max) = (i128::from(i32::MIN), i128::from(i32::MAX));
    if high - low >= max - min {
        return vec![(min, max)];
    }
    let (low, high) = (i128::from(low as i32), i128::from(high as i32));
    if low <= high {
        vec![(low, high)]
    } else {
        vec![(min, high), (low, max)]
    }
}

/// Truncate a non-empty interval with native floor arithmetic and with the
/// fixed-width formula of the Java writer.
fn truncate_span((low, high): Span, writer: &PrimitiveType, width: i128) -> Option<Vec<Span>> {
    let (min, max) = limits(writer)?;
    let floor = |value: i128| value - value.rem_euclid(width);
    let wrap = |value: i128| match writer {
        PrimitiveType::Int => i128::from(value as i32),
        _ => i128::from(value as i64),
    };
    if matches!(writer, PrimitiveType::Decimal { .. }) {
        // Arbitrary precision never wraps. An end that leaves the partition
        // precision is released by the caller.
        return Some(vec![(floor(low), floor(high))]);
    }
    if low == high {
        let java = match writer {
            PrimitiveType::Int => {
                let (value, width) = (low as i32, width as i32);
                i128::from(value.wrapping_sub(((value % width).wrapping_add(width)) % width))
            }
            PrimitiveType::Long => {
                let (value, width) = (low as i64, width as i64);
                i128::from(value.wrapping_sub(((value % width).wrapping_add(width)) % width))
            }
            _ => return None,
        };
        let normal = wrap(floor(low));
        return Some(vec![(normal, normal), (java, java)]);
    }
    if *writer == PrimitiveType::Int && high >= 0 {
        let nonnegative_low = low.max(0);
        let max_remainder = if nonnegative_low / width < high / width {
            width - 1
        } else {
            high % width
        };
        if max_remainder + width > max {
            // The Java sum can wrap inside the interval, where the endpoints
            // say nothing. The result still fits this writer's type.
            return Some(vec![(min, max)]);
        }
    }
    // Values below the first multiple inside the type share one truncated
    // value outside it, which wraps to a single point near the maximum.
    let first = min + (-min).rem_euclid(width);
    let mut intervals = Vec::with_capacity(2);
    if low < first {
        let wrapped = wrap(first - width);
        intervals.push((wrapped, wrapped));
    }
    if high >= first {
        intervals.push((floor(low).max(first), floor(high)));
    }
    Some(intervals)
}

fn writer_datum(writer: &PrimitiveType, value: i128) -> Option<Datum> {
    connector_native_datum(&integral_value(writer, value)?, writer)
}

fn transform_datum(transform: Transform, datum: &Datum) -> Option<Datum> {
    create_transform_function(&transform)
        .ok()?
        .transform_literal(datum)
        .ok()?
}

/// A hash proves nothing about a range, so one range among the points already
/// leaves every bucket possible.
fn project_buckets(
    transform: Transform,
    writers: &[(PrimitiveType, PrimitiveType)],
    source: &PrimitiveType,
    values: &ValueSet,
) -> Option<BTreeSet<i32>> {
    let points: Vec<_> = values
        .ranges()
        .iter()
        .map(|range| Some((range, range.single_value()?)))
        .collect::<Option<_>>()?;
    let mut buckets = BTreeSet::new();
    for (writer, _) in writers {
        for (range, point) in &points {
            let datum = if writer == source {
                connector_native_datum(point, writer)?
            } else {
                let (low, high) = writer_span(range, source, writer)?;
                if low > high {
                    continue;
                }
                writer_datum(writer, low)?
            };
            match *transform_datum(transform, &datum)?.literal() {
                PrimitiveLiteral::Int(bucket) => buckets.insert(bucket),
                _ => return None,
            };
        }
    }
    Some(buckets)
}

/// Text is truncated by code points and binary by bytes. A prefix as long as
/// the width can represent many source values, so only a shorter one keeps an
/// open bound open.
fn truncate_bound(bound: &Bound, width: usize) -> Option<Bound> {
    let mut complete = true;
    let truncated = map_bound(bound, |value| {
        Some(match value {
            ConnectorValue::Varchar(text) => {
                complete = text.chars().take(width).count() < width;
                match text.char_indices().nth(width) {
                    Some((end, _)) => ConnectorValue::Varchar(text[..end].into()),
                    None => value.clone(),
                }
            }
            ConnectorValue::Varbinary(bytes) => {
                complete = bytes.len() < width;
                match bytes.get(..width) {
                    Some(prefix) if prefix.len() < bytes.len() => {
                        ConnectorValue::Varbinary(prefix.into())
                    }
                    _ => value.clone(),
                }
            }
            _ => return None,
        })
    })?;
    Some(match truncated {
        Bound::Exclusive(value) if !complete => Bound::Inclusive(value),
        bound => bound,
    })
}
