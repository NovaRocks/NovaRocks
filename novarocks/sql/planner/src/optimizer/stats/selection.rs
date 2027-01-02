// SPDX-License-Identifier: Apache-2.0

//! Adapt an already selected input without turning ordinary NDV into a
//! sketch, inferring null counts or flooring the public estimate.
use super::*;
use crate::optimizer::operator::ScanOp;
use crate::optimizer::stats_input::SelectedInput;
use novarocks_connector_types::{
    ConnectorValue as Value, SelectedColumnStatistics, SelectionEstimate, SelectionStatistics,
};

pub(in crate::optimizer) fn input<'a>(
    scan: &ScanOp,
    stats: &'a OptimizerStatsInput,
) -> Option<(&'a SelectionEstimate, &'a SelectedInput)> {
    let selected = stats.query_stats().selection(scan.stats_ref?)?;
    let SelectionStatistics::Estimated(value) = &selected.statistics else {
        return None;
    };
    Some((value, selected))
}

fn coordinate(value: &Value) -> Option<f64> {
    let exact = |n: i64| (n.unsigned_abs() <= 1u64 << 53).then_some(n as f64);
    match value {
        Value::Boolean(b) => Some(f64::from(u8::from(*b))),
        Value::TinyInt(n) => Some(f64::from(*n)),
        Value::SmallInt(n) => Some(f64::from(*n)),
        Value::Integer(n) | Value::Date(n) => Some(f64::from(*n)),
        Value::BigInt(n) | Value::TimestampMicros(n) => exact(*n),
        Value::Temporal { value, .. } => {
            crate::planning::statistics_bounds::timestamp_coordinate(*value)
        }
        Value::Decimal {
            unscaled, scale, ..
        } => Some(*unscaled as f64 * 10f64.powi(-i32::from(*scale))),
        Value::Real(n) if n.is_finite() => Some(f64::from(*n)),
        Value::Double(n) if n.is_finite() => Some(*n),
        _ => None,
    }
}

fn column(
    out: &OutputColumn,
    metric: Option<&SelectedColumnStatistics>,
    rows: Option<f64>,
) -> ColumnStatistic {
    let mut result = ColumnStatistic::width_only(out.value_type.data_type());
    let Some(metric) = metric else { return result };
    if let Some(ndv) = metric.distinct {
        let n = ndv.get();
        result.set_known_ndv(n, Confidence::Estimated, StatsSource::ConnectorEstimate);
        result.grounded.ndv = Some(n);
    }
    if let Some(nulls) = metric.null_fraction {
        result.nulls_fraction = nulls.get();
        result.nulls_estimated = true;
        result.grounded.nulls = Some(nulls.get());
    }
    if let Some((lo, hi)) = &metric.range
        && let Some(bounds) = coordinate(lo).zip(coordinate(hi))
    {
        (result.min_value, result.max_value) = bounds;
        result.grounded.bounds = Some(bounds);
    }
    if let ColumnWidth::Variable { .. } = result.width
        && let Some((bytes, rows)) = metric.data_size.zip(rows)
    {
        let non_null = rows * (1. - result.nulls_fraction);
        if non_null > 0. || bytes.get() == 0. {
            result.width = ColumnWidth::Variable {
                non_null_average: if non_null > 0. {
                    bytes.get() / non_null
                } else {
                    0.
                },
            };
            result.reported_width_source = Some(StatsSource::ConnectorEstimate);
        }
    }
    result
}

pub(in crate::optimizer) fn base(scan: &ScanOp, estimate: &SelectionEstimate) -> Statistics {
    let rows = estimate.rows.map(|n| n.get());
    Statistics {
        reported_scan_rows: rows,
        output_row_count: rows.unwrap_or(MISSING_BASE_ROW_COUNT_FALLBACK).max(1.),
        grounded_rows: rows.map_or(GroundedRows::MissingBase, GroundedRows::known),
        row_count_confidence: if rows.is_some() {
            Confidence::Estimated
        } else {
            Confidence::Fallback
        },
        column_statistics: scan
            .columns
            .iter()
            .map(|c| (c.column_id, column(c, estimate.columns.get(&c.name), rows)))
            .collect(),
        ..Default::default()
    }
    .with_outputs(&scan.columns)
}
