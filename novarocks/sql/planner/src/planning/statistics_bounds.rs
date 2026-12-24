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

//! Optimizer read metrics and their comparison coordinates. The connector
//! independently selects the metrics collected by ANALYZE.

use crate::column_value_type::ColumnValueType;
use arrow::datatypes::{DataType, TimeUnit};
use novarocks_catalog_types::schema::{ColumnDef, SqlType};
use novarocks_connector_types::{StatisticsMetric, StatisticsMetricValue};
use novarocks_scalar_types::{TemporalPrecision, TemporalType, TemporalValue};
use std::sync::Arc;

/// Request facts in binding order, retaining columns without comparable bounds.
pub fn statistics_metrics(columns: &[ColumnDef]) -> Box<[StatisticsMetric]> {
    let mut metrics = Vec::with_capacity(1 + columns.len().saturating_mul(5));
    metrics.push(StatisticsMetric::RowCount);
    for column in columns {
        let name = Arc::<str>::from(column.name.as_str());
        metrics.push(StatisticsMetric::NullCount {
            column: Arc::clone(&name),
        });
        if MetricScale::bounds(column).is_some() {
            metrics.push(StatisticsMetric::Minimum {
                column: Arc::clone(&name),
            });
            metrics.push(StatisticsMetric::Maximum {
                column: Arc::clone(&name),
            });
        }
        metrics.push(StatisticsMetric::AverageSize {
            column: Arc::clone(&name),
        });
        metrics.push(StatisticsMetric::ThetaNdv { column: name });
    }
    metrics.into_boxed_slice()
}

#[derive(Clone, Copy)]
pub(super) enum MetricScale {
    Numeric,
    LargeInt,
    Epoch { units_per_coordinate: i64 },
}

impl MetricScale {
    pub(super) fn bounds(column: &ColumnDef) -> Option<Self> {
        if let Some(SqlType::Temporal(_)) = column.logical_type {
            // Iceberg binds its microsecond and nanosecond types at exactly
            // these precisions. Intervals and TIME can share integer layouts.
            let declaration = column.declared_value_type().ok()?.value_type().temporal()?;
            return match declaration {
                TemporalType::Timestamp(p) => Self::timestamp(p, false),
                TemporalType::TimestampWithTimeZone(p) => Self::timestamp(p, true),
                _ => None,
            };
        }
        match &column.data_type {
            DataType::Date32 => Some(Self::Epoch {
                units_per_coordinate: 1,
            }),
            DataType::Timestamp(unit, zone) => {
                let precision = match unit {
                    TimeUnit::Microsecond => TemporalPrecision::MICROSECONDS,
                    TimeUnit::Nanosecond => TemporalPrecision::NANOSECONDS,
                    _ => return None,
                };
                Self::timestamp(precision, zone.is_some())
            }
            DataType::Float32 | DataType::Float64 => Some(Self::Numeric),
            ty if ty.is_integer() => Some(Self::Numeric),
            ty if column.logical_type == Some(SqlType::LargeInt)
                && novarocks_scalar_types::is_largeint_data_type(ty) =>
            {
                Some(Self::LargeInt)
            }
            _ => None,
        }
    }

    fn timestamp(precision: TemporalPrecision, zoned: bool) -> Option<Self> {
        // Local timestamps use microseconds, instants use UTC milliseconds.
        let units_per_coordinate = match (precision, zoned) {
            (TemporalPrecision::MICROSECONDS, false) => 1,
            (TemporalPrecision::NANOSECONDS, false) | (TemporalPrecision::MICROSECONDS, true) => {
                1_000
            }
            (TemporalPrecision::NANOSECONDS, true) => 1_000_000,
            _ => return None,
        };
        Some(Self::Epoch {
            units_per_coordinate,
        })
    }

    pub(super) fn coordinate(self, value: &StatisticsMetricValue) -> Option<f64> {
        use StatisticsMetricValue::*;
        match (self, value) {
            (
                Self::Epoch {
                    units_per_coordinate,
                },
                I64(raw),
            ) => exact_integer(raw.div_euclid(units_per_coordinate).into()),
            (Self::Epoch { .. }, _) => None,
            (Self::LargeInt, Bytes(bytes)) => {
                exact_integer(novarocks_functions::largeint::i128_from_be_bytes(bytes).ok()?)
            }
            (_, I64(value)) => exact_integer((*value).into()),
            (_, U64(value)) => exact_integer((*value).into()),
            (_, F64(value)) if value.is_finite() => Some(*value),
            _ => None,
        }
    }
}

fn exact_integer(value: i128) -> Option<f64> {
    (value.unsigned_abs() <= 1_u128 << 53).then_some(value as f64)
}

/// The bound value already has a Euclidean microsecond and a sub-tick
/// fraction. Its original relation key remains authoritative for equality.
pub(crate) fn timestamp_coordinate(value: TemporalValue) -> Option<f64> {
    let coordinate = match value {
        TemporalValue::Timestamp(local) => local.micros(),
        TemporalValue::TimestampWithTimeZone { instant, .. } => instant.floor_millis(),
        _ => return None,
    };
    exact_integer(coordinate.into())
}

#[cfg(test)]
mod tests;
