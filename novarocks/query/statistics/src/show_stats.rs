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

//! SHOW STATS uses Trino's connector-to-symbol normalization and presentation.
//! Expected values come from Trino 484's TableScanStatsRule, StatsNormalizer,
//! ShowStatsRewrite and the independently captured A/X/F/E statement groups.
use arrow::{
    array::{ArrayRef, Float64Array, StringArray},
    buffer::{BooleanBuffer, NullBuffer, ScalarBuffer},
    datatypes::DataType,
    error::ArrowError,
};
use novarocks_connector_types::{
    StatisticsSummaryColumn, StatisticsSummaryColumnType as Kind, TableStatisticsSummary,
};
use novarocks_coordination::delivery::ResultField;
use novarocks_query::{
    api::{LocalResultBuffer, LocalResultProducer, LocalUtf8Column, OwnedLocalResult},
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use std::{alloc::Layout, fmt::Write, sync::Arc};

#[derive(Debug, PartialEq)]
struct ColumnOutput<T> {
    data_size: Option<f64>,
    ndv: Option<f64>,
    nulls: Option<f64>,
    low: Option<T>,
    high: Option<T>,
}
impl<T> ColumnOutput<T> {
    fn zero() -> Self {
        Self {
            data_size: Some(0.0),
            ndv: Some(0.0),
            nulls: Some(1.0),
            low: None,
            high: None,
        }
    }
}

fn finite(value: f64) -> Option<f64> {
    value.is_finite().then_some(value)
}
#[cfg(test)]
fn normalize(
    rows: u64,
    column: &StatisticsSummaryColumn,
) -> Result<ColumnOutput<String>, ArrowError> {
    normalize_with(rows, column, render_bound)
}

fn normalize_with<T, E>(
    rows: u64,
    column: &StatisticsSummaryColumn,
    render: impl Fn(Kind, f64) -> Result<Option<T>, E>,
) -> Result<ColumnOutput<T>, E> {
    if rows == 0 {
        return Ok(ColumnOutput::zero());
    }
    let estimate = column.column_type.estimate_column_size(
        column.column_size,
        rows,
        column.null_count,
        column.ndv.map(|n| n as f64),
    );
    let rows = rows as f64;
    let mut nulls = estimate.null_fraction.unwrap_or(f64::NAN);
    let mut ndv = column.ndv.map(|count| count as f64).unwrap_or(f64::NAN);
    // SHOW STATS exposes data size only for the supported binary and text domains.
    let average = match column.column_type {
        Kind::Varchar | Kind::Varbinary | Kind::FixedBinary { .. } => {
            estimate.non_null_average.unwrap_or(f64::NAN)
        }
        _ if nulls == 1.0 => 0.0,
        _ => f64::NAN,
    };
    let range = column
        .lower_bound
        .zip(column.upper_bound)
        .filter(|(low, high)| low.is_finite() && high.is_finite());
    if !ndv.is_nan() {
        if let Some((low, high)) = range {
            let width = if low == high {
                Some(1.0)
            } else {
                match column.column_type {
                    Kind::Integer | Kind::Boolean | Kind::Date => Some((high - low + 1.0).floor()),
                    Kind::Decimal { scale } => {
                        Some(((high - low) * 10f64.powf(f64::from(scale)) + 1.0).floor())
                    }
                    _ => None,
                }
            };
            if let Some(width) = width
                && ndv > width
            {
                ndv = width;
            }
        }
        if ndv > rows {
            ndv = rows;
        }
        let mut non_nulls = rows * (1.0 - nulls);
        if ndv > non_nulls {
            let difference = ndv - non_nulls;
            ndv -= difference / 2.0;
            non_nulls += difference / 2.0;
            nulls = 1.0 - non_nulls / rows;
        }
    }
    if ndv == 0.0 {
        return Ok(ColumnOutput::zero());
    }
    let (low, high) = match range {
        Some((low, high)) => (
            render(column.column_type, low)?,
            render(column.column_type, high)?,
        ),
        // A promoted DATE may have only one representable timestamp bound.
        // Keep it visible without deriving a range width for NDV.
        None if matches!(
            column.column_type,
            Kind::Timestamp {
                with_time_zone: false,
                ..
            }
        ) =>
        {
            let endpoint = |value: Option<f64>| match value.and_then(finite) {
                Some(value) => render(column.column_type, value),
                None => Ok(None),
            };
            (endpoint(column.lower_bound)?, endpoint(column.upper_bound)?)
        }
        None => (None, None),
    };
    Ok(ColumnOutput {
        data_size: finite(average * rows * (1.0 - nulls)),
        ndv: finite(ndv),
        nulls: finite(nulls),
        low,
        high,
    })
}

const COLUMNS: [(&str, DataType); 7] = [
    ("column_name", DataType::Utf8),
    ("data_size", DataType::Float64),
    ("distinct_values_count", DataType::Float64),
    ("nulls_fraction", DataType::Float64),
    ("row_count", DataType::Float64),
    ("low_value", DataType::Utf8),
    ("high_value", DataType::Utf8),
];

/// The connector's integer row count belongs only to stored evidence.
/// A projected estimate can be fractional or unknown.
pub(super) enum DisplayStatistics {
    Stored(TableStatisticsSummary),
    Live(novarocks_sql::compiler::SqlOutputEstimates),
    Unknown(Vec<arrow::datatypes::FieldRef>),
    Projected(novarocks_sql::compiler::SqlOutputEstimates),
}

type NumericOutput = ColumnOutput<(Kind, f64)>;

impl DisplayStatistics {
    pub(super) fn from_read(
        summary: Option<TableStatisticsSummary>,
        fields: &arrow::datatypes::Fields,
    ) -> Self {
        match summary {
            Some(summary) => Self::Stored(summary),
            None => Self::Unknown(crate::application::sql_visible_columns(fields)),
        }
    }
    fn row_count(&self) -> Option<f64> {
        match self {
            Self::Unknown(_) => None,
            Self::Stored(summary) => Some(summary.row_count as f64),
            Self::Projected(output) | Self::Live(output) => output.row_count,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Unknown(columns) => columns.len(),
            Self::Stored(summary) => summary.columns.len(),
            Self::Projected(output) | Self::Live(output) => output.columns.len(),
        }
    }

    fn column(&self, row: usize) -> (&str, NumericOutput) {
        match self {
            Self::Unknown(columns) => (
                columns[row].name(),
                ColumnOutput {
                    data_size: None,
                    ndv: None,
                    nulls: None,
                    low: None,
                    high: None,
                },
            ),
            Self::Stored(summary) => {
                let column = &summary.columns[row];
                let output = normalize_with(summary.row_count, column, |kind, value| {
                    Ok::<_, std::convert::Infallible>(Some((kind, value)))
                })
                .expect("normalization of numeric facts is infallible");
                (&column.name, output)
            }
            Self::Projected(output) | Self::Live(output) => {
                let column = &output.columns[row];
                if matches!(self, Self::Projected(_))
                    && (output.row_count == Some(0.)
                        || (column.column_type.is_some() && column.ndv == Some(0.)))
                {
                    return (&column.name, ColumnOutput::zero());
                }
                let bound = |n| column.column_type.map(|kind| (kind, n));
                (
                    &column.name,
                    ColumnOutput {
                        data_size: column.data_size,
                        ndv: column.ndv,
                        nulls: column.null_fraction,
                        low: column.bounds.and_then(|(low, _)| bound(low)),
                        high: column.bounds.and_then(|(_, high)| bound(high)),
                    },
                )
            }
        }
    }
}

pub(super) fn render_local(
    producer: LocalResultProducer,
    summary: &DisplayStatistics,
) -> Result<OwnedLocalResult, QueryServiceError> {
    let rows = summary
        .len()
        .checked_add(1)
        .ok_or_else(|| contract("SHOW STATS row count overflows"))?;
    let layouts = COLUMNS.map(|(name, ty)| {
        (
            name,
            match ty {
                DataType::Utf8 => Layout::new::<StringArray>(),
                _ => Layout::new::<Float64Array>(),
            },
        )
    });
    let backing = producer.reserve_result_layout(&layouts)?;
    let mut columns = [
        LocalUtf8Column::new(&producer, rows, true)?,
        LocalUtf8Column::new(&producer, rows, true)?,
        LocalUtf8Column::new(&producer, rows, true)?,
    ];
    let mut doubles = [
        DoubleColumn::new(&producer, rows)?,
        DoubleColumn::new(&producer, rows)?,
        DoubleColumn::new(&producer, rows)?,
        DoubleColumn::new(&producer, rows)?,
    ];
    for row in 0..summary.len() {
        producer.check()?;
        let (name, output) = summary.column(row);
        columns[0].push(&producer, Some(name))?;
        for (column, value) in
            doubles
                .iter_mut()
                .zip([output.data_size, output.ndv, output.nulls, None])
        {
            column.push(&producer, row, value)?;
        }
        for (column, bound) in columns[1..].iter_mut().zip([output.low, output.high]) {
            match bound {
                Some((kind, value)) => {
                    with_bound_text(kind, value, |text| column.push(&producer, text))
                        .map_err(|error| contract(error.to_string()))??
                }
                None => column.push(&producer, None)?,
            }
        }
    }
    let last = rows - 1;
    for column in &mut columns {
        column.push(&producer, None)?;
    }
    for (column, value) in doubles
        .iter_mut()
        .zip([None, None, None, summary.row_count()])
    {
        column.push(&producer, last, value)?;
    }
    let fields = COLUMNS
        .into_iter()
        .map(|(name, ty)| {
            ResultField::new(
                name,
                novarocks_scalar_types::FunctionValueType::new(ty, true),
            )
        })
        .collect();
    let [names, low, high] = columns;
    let [size, distinct, nulls, count] = doubles;
    let arrays = vec![
        Arc::new(names.finish(&producer)?),
        size.finish(&producer, rows)?,
        distinct.finish(&producer, rows)?,
        nulls.finish(&producer, rows)?,
        count.finish(&producer, rows)?,
        Arc::new(low.finish(&producer)?),
        Arc::new(high.finish(&producer)?),
    ];
    producer.finish_arrays(fields, arrays, backing)
}

fn contract(detail: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, detail)
}

struct Validity(LocalResultBuffer<u8>);
impl Validity {
    fn new(producer: &LocalResultProducer, rows: usize) -> Result<Self, QueryServiceError> {
        let mut bitmap = LocalResultBuffer::new();
        bitmap.reserve_exact(producer, rows.div_ceil(8))?;
        Ok(Self(bitmap))
    }
    fn push(
        &mut self,
        producer: &LocalResultProducer,
        row: usize,
        valid: bool,
    ) -> Result<(), QueryServiceError> {
        if row.is_multiple_of(8) {
            self.0.extend(producer, &[0])?;
        }
        if valid {
            *self.0.last_mut().expect("current validity byte") |= 1 << (row % 8);
        }
        Ok(())
    }
    fn finish(
        self,
        producer: &LocalResultProducer,
        rows: usize,
    ) -> Result<NullBuffer, QueryServiceError> {
        Ok(NullBuffer::new(BooleanBuffer::new(
            self.0.into_arrow(producer)?,
            0,
            rows,
        )))
    }
}

struct DoubleColumn {
    values: LocalResultBuffer<f64>,
    validity: Validity,
}
impl DoubleColumn {
    fn new(producer: &LocalResultProducer, rows: usize) -> Result<Self, QueryServiceError> {
        let mut values = LocalResultBuffer::new();
        values.reserve_exact(producer, rows)?;
        Ok(Self {
            values,
            validity: Validity::new(producer, rows)?,
        })
    }
    fn push(
        &mut self,
        producer: &LocalResultProducer,
        row: usize,
        value: Option<f64>,
    ) -> Result<(), QueryServiceError> {
        self.values.extend(producer, &[value.unwrap_or_default()])?;
        self.validity.push(producer, row, value.is_some())
    }
    fn finish(
        self,
        producer: &LocalResultProducer,
        rows: usize,
    ) -> Result<ArrayRef, QueryServiceError> {
        Ok(Arc::new(Float64Array::new(
            ScalarBuffer::from(self.values.into_arrow(producer)?),
            Some(self.validity.finish(producer, rows)?),
        )))
    }
}

#[cfg(test)]
fn render_bound(kind: Kind, value: f64) -> Result<Option<String>, ArrowError> {
    with_bound_text(kind, value, |text| text.map(str::to_owned))
}

fn with_bound_text<T>(
    kind: Kind,
    value: f64,
    emit: impl FnOnce(Option<&str>) -> T,
) -> Result<T, ArrowError> {
    let mut text = BoundText::new();
    let outcome = match kind {
        Kind::Boolean if value == 0.0 => return Ok(emit(Some("false"))),
        Kind::Boolean if value == 1.0 => return Ok(emit(Some("true"))),
        Kind::Boolean | Kind::Double | Kind::Decimal { .. } => {
            return novarocks_result_render::with_java_double_text(value, |value| {
                emit(Some(value))
            })
            .map_err(|error| ArrowError::ComputeError(error.to_string()));
        }
        Kind::Real => {
            return novarocks_result_render::with_java_float_text(value as f32, |value| {
                emit(Some(value))
            })
            .map_err(|error| ArrowError::ComputeError(error.to_string()));
        }
        Kind::Integer => write!(&mut text, "{}", java_round(value)),
        Kind::Date => write_calendar_date(&mut text, java_round(value)),
        Kind::Timestamp {
            precision,
            with_time_zone,
        } => {
            let raw = value as i64;
            let (factor, precision) = if with_time_zone {
                (1_000i64, precision.min(3))
            } else {
                (1_000_000i64, precision.min(6))
            };
            let seconds = raw.div_euclid(factor);
            let nanos = (raw.rem_euclid(factor) * (1_000_000_000 / factor)) as u32;
            let within_day = seconds.rem_euclid(86_400);
            write_calendar_date(&mut text, seconds.div_euclid(86_400))
                .map_err(bound_format_error)?;
            write!(
                &mut text,
                " {:02}:{:02}:{:02}",
                within_day / 3600,
                within_day / 60 % 60,
                within_day % 60
            )
            .map_err(bound_format_error)?;
            if precision != 0 {
                write!(
                    &mut text,
                    ".{:0width$}",
                    nanos / 10u32.pow(9 - u32::from(precision)),
                    width = usize::from(precision)
                )
                .map_err(bound_format_error)?;
            }
            if with_time_zone {
                text.write_str(" UTC").map_err(bound_format_error)?;
            }
            Ok(())
        }
        _ => return Ok(emit(None)),
    };
    outcome.map_err(bound_format_error)?;
    Ok(emit(Some(
        std::str::from_utf8(&text.bytes[..text.len]).expect("formatted bound UTF-8"),
    )))
}

// An i64 day count uses at most 17 year digits. Timestamp suffixes
// contain at most 21 ASCII bytes including spaces, precision, and zone.
struct BoundText {
    bytes: [u8; 48],
    len: usize,
}
impl BoundText {
    fn new() -> Self {
        Self {
            bytes: [0; 48],
            len: 0,
        }
    }
}
impl std::fmt::Write for BoundText {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let end = self.len.checked_add(text.len()).ok_or(std::fmt::Error)?;
        self.bytes
            .get_mut(self.len..end)
            .ok_or(std::fmt::Error)?
            .copy_from_slice(text.as_bytes());
        self.len = end;
        Ok(())
    }
}
fn bound_format_error(_: std::fmt::Error) -> ArrowError {
    ArrowError::ComputeError("statistics bound exceeded its numeric display layout".into())
}

// Decompose Gregorian 400-year cycles with Euclidean division. The original
// Date32 and signed-microsecond carriers extend beyond chrono's calendar range;
// i128 intermediates preserve them without adding a presentation limit.
fn write_calendar_date(out: &mut impl std::fmt::Write, days: i64) -> std::fmt::Result {
    let shifted = i128::from(days) + 719_468;
    let era = shifted.div_euclid(146_097);
    let day_of_era = shifted.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = march_month + if march_month < 10 { 3 } else { -9 };
    let year = year_of_era + era * 400 + i128::from(month <= 2);
    if year < 0 {
        write!(out, "-{:04}", -year)?;
    } else if year > 9999 {
        write!(out, "+{year}")?;
    } else {
        write!(out, "{year:04}")?;
    }
    write!(out, "-{month:02}-{day:02}")
}

#[cfg(test)]
fn calendar_date(days: i64) -> String {
    let mut out = String::new();
    write_calendar_date(&mut out, days).expect("write calendar date");
    out
}

fn java_round(value: f64) -> i64 {
    let floor = value.floor();
    (if value - floor >= 0.5 {
        floor + 1.0
    } else {
        floor
    }) as i64
}

#[cfg(test)]
mod tests;
