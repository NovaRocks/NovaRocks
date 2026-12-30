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

//! Statistics types for the cost-based optimizer.

use std::collections::HashMap;

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::optimizer::stats_input::{StatsMissingReason, StatsSource};

pub(crate) const MAX_FINITE_COST: f64 = 1.0e300;
pub(crate) const DEFAULT_CPU_COST_WEIGHT: f64 = 0.5;
pub(crate) const DEFAULT_MEMORY_COST_WEIGHT: f64 = 2.0;
pub(crate) const DEFAULT_NETWORK_COST_WEIGHT: f64 = 1.5;

pub(crate) fn finite_non_negative_dimension(value: f64) -> f64 {
    if value.is_finite() {
        if value > 0.0 {
            value.min(MAX_FINITE_COST)
        } else {
            0.0
        }
    } else if value.is_infinite() && value.is_sign_positive() {
        MAX_FINITE_COST
    } else {
        0.0
    }
}

fn finite_non_negative_weight(value: f64) -> f64 {
    if value.is_finite() && value > 0.0 {
        value.min(MAX_FINITE_COST)
    } else {
        0.0
    }
}

fn add_cost_dimensions(left: f64, right: f64) -> f64 {
    finite_non_negative_dimension(
        finite_non_negative_dimension(left) + finite_non_negative_dimension(right),
    )
}

/// Trustworthiness of a statistic. Variant order is meaningful: derived
/// `Ord` makes `Measured > Exact > Estimated > Fallback`, so `min` yields
/// the least-confident input.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum Confidence {
    #[default]
    Fallback, // relied on a heuristic/default (missing-stats rows, default selectivity/NDV)
    Estimated, // derived via formula from at-least-partially-real inputs
    Exact,     // sourced from real catalog/Iceberg stats (Puffin NDV, metadata row_count)
    /// Measured source (MV materialized row count / runtime feedback / sampling).
    /// Strictly more trustworthy than catalog `Exact`.
    /// Currently has no producer (stub) — inert until a measured source lands.
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    Measured,
}

impl Confidence {
    /// Least-confident of two confidences.
    pub fn combine(self, other: Confidence) -> Confidence {
        self.min(other)
    }

    /// Confidence of a value produced by applying a formula to `inputs`.
    /// A formula result is never better than `Estimated`; any `Fallback`
    /// input — or `used_default` — degrades the result to `Fallback`.
    pub fn derive(inputs: &[Confidence], used_default: bool) -> Confidence {
        if used_default {
            return Confidence::Fallback;
        }
        let least = inputs
            .iter()
            .copied()
            .min()
            .unwrap_or(Confidence::Estimated);
        least.min(Confidence::Estimated)
    }
}

/// Per-column distinct-value metadata with explicit missing state.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum DistinctValueCount {
    /// The layout gives an expression a width, but no value distribution
    /// was estimated. A base column with a missing metric still has an
    /// estimate and uses the ordinary unknown-NDV join formula.
    Unestimated,
    Known {
        value: f64,
        confidence: Confidence,
        source: StatsSource,
    },
    Unknown {
        reason: StatsMissingReason,
    },
}

impl DistinctValueCount {
    pub(crate) fn known(value: f64, confidence: Confidence, source: StatsSource) -> Self {
        Self::Known {
            value,
            confidence,
            source,
        }
    }

    pub(crate) fn unknown(reason: StatsMissingReason) -> Self {
        Self::Unknown { reason }
    }

    pub(crate) fn known_value(&self) -> Option<f64> {
        match self {
            Self::Known { value, .. } => Some(*value),
            Self::Unknown { .. } | Self::Unestimated => None,
        }
    }

    pub(crate) fn trusted_value(&self) -> Option<(f64, Confidence)> {
        match self {
            Self::Known {
                value, confidence, ..
            } if *confidence > Confidence::Fallback && value.is_finite() && *value >= 1.0 => {
                Some((*value, *confidence))
            }
            _ => None,
        }
    }

    pub(crate) fn source(&self) -> Option<StatsSource> {
        match self {
            Self::Known { source, .. } => Some(*source),
            Self::Unknown { .. } | Self::Unestimated => None,
        }
    }
}

impl Default for DistinctValueCount {
    fn default() -> Self {
        Self::unknown(StatsMissingReason::ColumnNotReported("ndv".to_string()))
    }
}

/// Per-column statistics derived from catalog or connector metadata.

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) enum GroundedRows {
    Known(f64),
    /// A semantic row bound over an input with no reported row count.
    /// It cannot turn a placeholder column width into a byte estimate.
    UpperBound(f64),
    MissingBase,
    #[default]
    Unbounded,
}

impl GroundedRows {
    pub(crate) fn known(rows: f64) -> Self {
        if rows.is_finite() && (0.0..super::estimate::arith::MAX_ROW_COUNT).contains(&rows) {
            Self::Known(rows)
        } else {
            Self::Unbounded
        }
    }
    pub(crate) fn value(self) -> Option<f64> {
        match self {
            Self::Known(n) | Self::UpperBound(n) => Some(n),
            _ => None,
        }
    }
    pub(crate) fn map(self, f: impl FnOnce(f64) -> f64) -> Self {
        self.value().map_or(self, |n| self.with_value(f(n)))
    }
    /// Losing the current bound must not turn an unreported base count
    /// into reported input evidence when a later LIMIT supplies another one.
    pub(crate) fn without_bound(inputs: &[Self]) -> Self {
        if inputs
            .iter()
            .any(|input| matches!(input, Self::MissingBase | Self::UpperBound(_)))
        {
            Self::MissingBase
        } else {
            Self::Unbounded
        }
    }
    pub(crate) fn combine(self, other: Self, f: impl FnOnce(f64, f64) -> f64) -> Self {
        let base = Self::without_bound(&[self, other]);
        match (self.value(), other.value()) {
            (Some(l), Some(r)) => base.with_value(f(l, r)),
            _ => base,
        }
    }
    pub(crate) fn limited(self, bound: f64) -> Self {
        self.with_value(self.value().map_or(bound, |rows| rows.min(bound)))
    }

    fn with_value(self, rows: f64) -> Self {
        match (self, Self::known(rows)) {
            (Self::MissingBase | Self::UpperBound(_), Self::Known(n)) => Self::UpperBound(n),
            (Self::MissingBase | Self::UpperBound(_), _) => Self::MissingBase,
            (_, result) => result,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct GroundedColumn {
    pub ndv: Option<f64>,
    pub bounds: Option<(f64, f64)>,
    pub nulls: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum ColumnWidth {
    Fixed(f64),
    Variable { non_null_average: f64 },
}

pub(crate) fn fixed_payload_width(ty: &DataType) -> Option<f64> {
    match ty {
        DataType::Boolean => Some(1.0),
        DataType::Null => Some(0.0),
        DataType::FixedSizeBinary(width) => u32::try_from(*width).ok().map(f64::from),
        other => other.primitive_width().map(|width| width as f64),
    }
}

impl Default for ColumnWidth {
    fn default() -> Self {
        Self::Variable {
            non_null_average: 50.0,
        }
    }
}
impl ColumnWidth {
    pub(crate) fn for_type(ty: &DataType) -> Self {
        fixed_payload_width(ty).map(Self::Fixed).unwrap_or_default()
    }

    pub(crate) fn bytes(self, nulls: f64) -> f64 {
        match self {
            Self::Fixed(n) => n + 1.0,
            Self::Variable { non_null_average } => 5.0 + (1.0 - nulls) * non_null_average,
        }
    }

    #[cfg(test)]
    pub(crate) fn fixture(total: f64) -> Self {
        Self::Fixed(total - 1.0)
    }
}
#[derive(Clone, Debug, Default)]
pub struct ColumnStatistic {
    pub min_value: f64,
    pub max_value: f64,
    pub nulls_fraction: f64,
    /// Distinguishes an estimated zero from the width calculation's placeholder zero.
    pub(crate) nulls_estimated: bool,
    pub(crate) width: ColumnWidth,
    pub(crate) grounded: GroundedColumn,
    pub(crate) reported_width_source: Option<StatsSource>,
    /// Rows of the relation this column came from, before filters removed any.
    /// It stands in for a missing join-key NDV and never becomes one.
    pub(crate) base_rows: Option<f64>,
    pub ndv: DistinctValueCount,
    pub confidence: Confidence,
}

impl ColumnStatistic {
    pub(crate) fn width_only(ty: &DataType) -> Self {
        Self {
            ndv: DistinctValueCount::Unestimated,
            ..Self::for_type(ty)
        }
    }
    pub(crate) fn has_distribution_estimate(&self) -> bool {
        !matches!(self.ndv, DistinctValueCount::Unestimated)
    }

    pub(crate) fn for_type(ty: &DataType) -> Self {
        Self {
            width: ColumnWidth::for_type(ty),
            ..Self::unknown()
        }
    }
    pub(crate) fn row_size(&self) -> f64 {
        self.width.bytes(self.nulls_fraction)
    }

    pub(crate) fn estimated_null_fraction(&self) -> Option<f64> {
        (self.nulls_estimated || self.grounded.nulls.is_some()).then_some(self.nulls_fraction)
    }

    pub(crate) fn clear_nullable_distribution(&mut self) {
        self.nulls_fraction = 0.0;
        self.nulls_estimated = false;
        self.grounded.nulls = self.grounded.nulls.filter(|v| *v == 0.0);
    }

    pub fn unknown() -> Self {
        Self {
            min_value: f64::NEG_INFINITY,
            max_value: f64::INFINITY,
            nulls_fraction: 0.0,
            nulls_estimated: false,
            width: Default::default(),
            grounded: Default::default(),
            reported_width_source: None,
            base_rows: None,
            ndv: DistinctValueCount::unknown(StatsMissingReason::ColumnNotReported(
                "ndv".to_string(),
            )),
            confidence: Confidence::Fallback,
        }
    }

    pub(crate) fn with_known_ndv(
        mut self,
        ndv: f64,
        confidence: Confidence,
        source: StatsSource,
    ) -> Self {
        self.set_known_ndv(ndv, confidence, source);
        self
    }

    pub(crate) fn set_known_ndv(&mut self, ndv: f64, confidence: Confidence, source: StatsSource) {
        self.ndv = DistinctValueCount::known(ndv, confidence, source);
        self.confidence = self.confidence.max(confidence);
    }

    pub(crate) fn ndv_value(&self) -> Option<f64> {
        self.ndv.known_value()
    }

    #[cfg(test)]
    pub(crate) fn ndv_or_legacy_unknown_sentinel_for_test(&self) -> f64 {
        self.ndv_value().unwrap_or(1.0)
    }

    pub(crate) fn trusted_ndv(&self) -> Option<(f64, Confidence)> {
        self.ndv.trusted_value()
    }

    pub(crate) fn trusted_ndv_value(&self) -> Option<f64> {
        self.trusted_ndv().map(|(value, _)| value)
    }

    pub(crate) fn ndv_source(&self) -> Option<StatsSource> {
        self.ndv.source()
    }

    #[cfg(test)]
    pub(crate) fn for_test_with_ndv(ndv: f64, confidence: Confidence) -> Self {
        Self::unknown().with_known_ndv(ndv, confidence, StatsSource::TestFixture)
    }
}

/// Operator-level statistics propagated through the plan tree.
#[derive(Clone, Debug, Default)]
pub struct Statistics {
    /// The reported scan count before the cost model floors it at one.
    /// Used only for display. A projection can retain a known empty input.
    pub(crate) reported_scan_rows: Option<f64>,
    pub(crate) grounded_rows: GroundedRows,
    pub(crate) row_layout: Vec<ColumnId>,
    pub(crate) filter: Option<std::sync::Arc<super::stats::FilterEvidence>>,
    pub output_row_count: f64,
    pub row_count_confidence: Confidence,
    pub column_statistics: HashMap<ColumnId, ColumnStatistic>,
}

impl Statistics {
    const MAX_FINITE_SIZE: f64 = 1.0e300;

    /// A cost placeholder cannot tighten a semantic upper bound.
    pub(crate) fn apply_row_bound(&mut self, bound: f64) {
        self.output_row_count = if self.rows_known() {
            self.output_row_count.min(bound).max(0.)
        } else {
            bound
        };
        self.grounded_rows = self.grounded_rows.limited(bound);
    }

    /// A planning worker count is an estimate. It never establishes a
    /// semantic bound for broadcast admission or a missing base count.
    pub(crate) fn estimated_candidates(&self, prefix: f64, workers: Option<f64>) -> f64 {
        match workers {
            Some(count) if self.rows_known() => self.output_row_count.min(prefix * count),
            _ => self.output_row_count,
        }
    }

    /// False when the row count stands in for a base table count nobody reported.
    pub(crate) fn rows_known(&self) -> bool {
        self.grounded_rows != GroundedRows::MissingBase
    }

    pub(crate) fn bytes_known(&self) -> bool {
        match self.grounded_rows {
            GroundedRows::MissingBase => false,
            GroundedRows::UpperBound(_) => self.payload_width_known(),
            // Preserve the cost model's variable-width estimate for reported inputs.
            GroundedRows::Known(_) | GroundedRows::Unbounded => true,
        }
    }

    pub(crate) fn payload_width_known(&self) -> bool {
        !self.row_layout.is_empty()
            && self.row_layout.iter().all(|id| {
                self.column_statistics.get(id).is_some_and(|column| {
                    matches!(column.width, ColumnWidth::Fixed(_))
                        || column.reported_width_source.is_some()
                })
            })
    }

    pub fn avg_row_size(&self) -> f64 {
        self.width_for_columns(&self.row_layout)
    }

    pub fn compute_size(&self) -> f64 {
        self.output_row_count * self.avg_row_size()
    }

    pub fn safe_output_row_count(&self) -> f64 {
        if self.output_row_count.is_finite() && self.output_row_count > 0.0 {
            self.output_row_count
        } else if self.output_row_count.is_infinite() && self.output_row_count.is_sign_positive() {
            Self::MAX_FINITE_SIZE
        } else {
            1.0
        }
    }

    pub fn compute_size_for_columns(&self, columns: &[ColumnId]) -> f64 {
        self.safe_size(if columns.is_empty() {
            self.avg_row_size()
        } else {
            self.width_for_columns(columns)
        })
    }

    fn width_for_columns(&self, columns: &[ColumnId]) -> f64 {
        if columns.is_empty() {
            return 8.0;
        }
        columns.iter().fold(0.0, |total, id| {
            Self::add_safe_width(
                total,
                self.column_statistics
                    .get(id)
                    .map(ColumnStatistic::row_size),
            )
        })
    }

    fn add_safe_width(total: f64, width: Option<f64>) -> f64 {
        let contribution = match width {
            Some(width) if width.is_finite() && width > 0.0 => width,
            Some(width) if width.is_infinite() && width.is_sign_positive() => {
                return Self::MAX_FINITE_SIZE;
            }
            _ => 8.0,
        };
        let total = total + contribution;
        if total.is_finite() && total >= 0.0 {
            total.min(Self::MAX_FINITE_SIZE)
        } else {
            Self::MAX_FINITE_SIZE
        }
    }

    fn safe_size(&self, row_width: f64) -> f64 {
        if row_width >= Self::MAX_FINITE_SIZE {
            return Self::MAX_FINITE_SIZE;
        }
        let row_count = self.safe_output_row_count();
        if row_count >= Self::MAX_FINITE_SIZE {
            return Self::MAX_FINITE_SIZE;
        }
        let size = row_count * row_width;
        if size.is_finite() && size >= 0.0 {
            size.min(Self::MAX_FINITE_SIZE)
        } else {
            Self::MAX_FINITE_SIZE
        }
    }
}

pub(crate) fn generate_series_row_count_f64(start: i64, end: i64, step: i64) -> f64 {
    if step == 0 {
        return 1.0;
    }
    let start = i128::from(start);
    let end = i128::from(end);
    let step = i128::from(step);
    if step > 0 {
        if start > end {
            return 0.0;
        }
        ((end - start) / step + 1) as f64
    } else {
        if start < end {
            return 0.0;
        }
        ((start - end) / step.abs() + 1) as f64
    }
}

/// Whether each cost dimension rests only on row counts that have a base.
///
/// The numbers alone cannot say this: a node without base row counts still
/// carries a placeholder count, because the search has to compare something.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KnownCosts {
    pub cpu: bool,
    pub memory: bool,
    pub network: bool,
}

impl KnownCosts {
    pub const ALL: Self = Self {
        cpu: true,
        memory: true,
        network: true,
    };

    fn and(self, other: Self) -> Self {
        Self {
            cpu: self.cpu && other.cpu,
            memory: self.memory && other.memory,
            network: self.network && other.network,
        }
    }
}

/// A cost of zero is a fact, so the default is fully known.
impl Default for KnownCosts {
    fn default() -> Self {
        Self::ALL
    }
}

/// Cost of one or more operators. Plan choice reads the numbers; `known`
/// decides which of them a user may see.
#[derive(Clone, Debug, Default)]
pub struct CostEstimate {
    pub cpu_cost: f64,
    pub memory_cost: f64,
    pub network_cost: f64,
    pub known: KnownCosts,
}

impl CostEstimate {
    #[cfg(test)]
    pub fn total_cost(&self) -> f64 {
        self.weighted_total(
            DEFAULT_CPU_COST_WEIGHT,
            DEFAULT_MEMORY_COST_WEIGHT,
            DEFAULT_NETWORK_COST_WEIGHT,
        )
    }

    pub fn sanitized(&self) -> CostEstimate {
        CostEstimate {
            cpu_cost: finite_non_negative_dimension(self.cpu_cost),
            memory_cost: finite_non_negative_dimension(self.memory_cost),
            network_cost: finite_non_negative_dimension(self.network_cost),
            known: self.known,
        }
    }

    pub fn weighted_total(&self, cpu_weight: f64, memory_weight: f64, network_weight: f64) -> f64 {
        let cost = self.sanitized();
        let cpu =
            finite_non_negative_dimension(cost.cpu_cost * finite_non_negative_weight(cpu_weight));
        let memory = finite_non_negative_dimension(
            cost.memory_cost * finite_non_negative_weight(memory_weight),
        );
        let network = finite_non_negative_dimension(
            cost.network_cost * finite_non_negative_weight(network_weight),
        );
        add_cost_dimensions(add_cost_dimensions(cpu, memory), network)
    }

    #[allow(dead_code)] // used by cost model tests
    pub fn add(&self, other: &CostEstimate) -> CostEstimate {
        self.add_sanitized(other)
    }

    pub fn add_sanitized(&self, other: &CostEstimate) -> CostEstimate {
        CostEstimate {
            cpu_cost: add_cost_dimensions(self.cpu_cost, other.cpu_cost),
            memory_cost: add_cost_dimensions(self.memory_cost, other.memory_cost),
            network_cost: add_cost_dimensions(self.network_cost, other.network_cost),
            known: self.known.and(other.known),
        }
    }
}

/// Output and cumulative cost at one position in the winning plan.
/// Search adds memory across operators. Only a single operator supplies
/// its own peak independently of that sum.
#[derive(Clone, Debug)]
pub(crate) struct SelectedEstimate {
    pub rows: Option<f64>,
    pub bytes: Option<f64>,
    pub cost: CostEstimate,
    pub max_memory: Option<f64>,
}

impl SelectedEstimate {
    pub(crate) fn freeze(stats: &Statistics, cost: &CostEstimate, leaf: bool) -> Self {
        let rows = stats
            .rows_known()
            .then_some(if stats.reported_scan_rows == Some(0.) {
                0.
            } else {
                stats.output_row_count
            });
        Self {
            rows,
            bytes: rows
                .filter(|_| stats.bytes_known())
                .map(|rows| rows * stats.avg_row_size()),
            cost: cost.clone(),
            max_memory: (leaf && cost.known.memory).then_some(cost.memory_cost),
        }
    }
}

/// A scan can itself be the selected root. The two positions then
/// describe the same output but can have different cost evidence.
#[derive(Clone, Debug, Default)]
pub(crate) struct SelectedEstimates {
    pub root: Option<std::sync::Arc<SelectedEstimate>>,
    pub scan: Option<std::sync::Arc<SelectedEstimate>>,
}

/// Table-level statistics aggregated from file metadata.
#[derive(Clone, Debug)]
pub struct TableStatistics {
    pub row_count: u64,
    pub column_stats: HashMap<String, ColumnStatistic>,
}

impl TableStatistics {
    pub(crate) fn try_from_base_stats_with_confidence(
        base: &crate::optimizer::stats_input::BaseTableStatistics,
        columns: &[crate::common::OutputColumn],
    ) -> Option<(Self, Confidence)> {
        use crate::optimizer::stats_input::StatValue;

        let (row_count, row_count_confidence) = match &base.row_count {
            StatValue::Known {
                value, confidence, ..
            } => (*value, *confidence),
            StatValue::Missing { .. } => return None,
        };

        use novarocks_connector_types::StatisticsSummaryColumnType as Kind;
        let facts: HashMap<_, _> = base
            .columns
            .iter()
            .map(|(name, stat)| (name.to_ascii_lowercase(), stat))
            .collect();
        let column_stats = columns
            .iter()
            .map(|column| {
                let name = column.name.to_ascii_lowercase();
                let ty = column.value_type.data_type();
                let mut stat = ColumnStatistic::for_type(ty);
                let Some(base_column) = facts.get(&name) else {
                    return (name, stat);
                };
                let measured = |metric: &StatValue<f64>| match metric {
                    StatValue::Known {
                        value,
                        confidence,
                        source,
                    } if *confidence >= Confidence::Estimated
                        && *source != StatsSource::Fallback
                        && value.is_finite() =>
                    {
                        Some(*value)
                    }
                    _ => None,
                };
                stat.grounded.bounds =
                    measured(&base_column.min_value).zip(measured(&base_column.max_value));
                stat.grounded.nulls = measured(&base_column.nulls_fraction);
                stat.grounded.ndv = measured(&base_column.ndv).filter(|v| *v > 0.);
                if let StatValue::Known { value, .. } = base_column.min_value {
                    stat.min_value = value;
                }
                if let StatValue::Known { value, .. } = base_column.max_value {
                    stat.max_value = value;
                }
                if let StatValue::Known {
                    value,
                    confidence,
                    source,
                } = base_column.ndv
                {
                    stat.set_known_ndv(value, confidence, source);
                }
                let bytes = measured(&base_column.average_row_size)
                    .map(|n| (n * row_count as f64).round() as u64);
                let nulls = stat
                    .grounded
                    .nulls
                    .map(|n| (n * row_count as f64).round() as u64);
                let kind = match ty {
                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Kind::Varchar,
                    DataType::Binary | DataType::BinaryView | DataType::LargeBinary => {
                        Kind::Varbinary
                    }
                    _ => Kind::Complex,
                };
                let size = kind.estimate_column_size(bytes, row_count, nulls, stat.grounded.ndv);
                stat.nulls_estimated =
                    matches!(base_column.nulls_fraction, StatValue::Known { .. })
                        || size.null_fraction.is_some();
                stat.nulls_fraction = match base_column.nulls_fraction {
                    StatValue::Known { value, .. } => value,
                    _ => size.null_fraction.unwrap_or(0.0),
                };
                if let ColumnWidth::Variable { .. } = stat.width
                    && let Some(non_null_average) = size.non_null_average
                {
                    stat.width = ColumnWidth::Variable { non_null_average };
                }
                if let StatValue::Known { source, .. } = base_column.average_row_size
                    && bytes.is_some()
                    && (size.non_null_average.is_some()
                        || matches!(stat.width, ColumnWidth::Fixed(_)))
                {
                    stat.reported_width_source = Some(source);
                }
                (name, stat)
            })
            .collect();

        Some((
            Self {
                row_count,
                column_stats,
            },
            row_count_confidence,
        ))
    }
}

/// SQL-owned manifest facts used by optimizer test support. Connector adapters
/// project concrete file metadata into this narrow value before it reaches the
/// compiler; the optimizer never needs a connector data-file model.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct SqlManifestColumnStatistics {
    pub(crate) null_count: Option<i64>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) value_count: Option<i64>,
    pub(crate) column_size: Option<i64>,
    pub(crate) lower_bound: Option<Vec<u8>>,
    pub(crate) upper_bound: Option<Vec<u8>>,
}

#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct SqlManifestFileStatistics {
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) path: String,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) size: i64,
    pub(crate) row_count: Option<i64>,
    pub(crate) column_stats: Option<HashMap<String, SqlManifestColumnStatistics>>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) partition_spec_id: Option<i32>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) partition_key: Option<String>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) first_row_id: Option<i64>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) data_sequence_number: Option<i64>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) ivm_change_op: Option<i8>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) included_positions: Option<Vec<i64>>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) delete_files: Vec<()>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) manifest_path: Option<String>,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) partition_values: Vec<()>,
}

#[cfg(test)]
type IcebergColumnStats = SqlManifestColumnStatistics;

/// Build table-level statistics from SQL manifest facts.
///
/// Aggregates row counts and per-column Iceberg statistics across all files.
/// Returns `None` if no file has a row count (e.g., non-Iceberg sources).
///
/// `columns`, when provided, supplies the per-column Arrow data type used to
/// decode manifest `lower_bound`/`upper_bound` bytes into numeric `min_value`
/// / `max_value` ranges. Without it, bounds stay at +/-infinity (the legacy
/// behavior).
#[allow(dead_code)] // kept for tests and external callers that do not have column schema handy
#[cfg(test)]
pub fn build_table_statistics(files: &[SqlManifestFileStatistics]) -> Option<TableStatistics> {
    build_table_statistics_with_columns(files, &[])
}

/// Like `build_table_statistics`, but also decodes manifest min/max bounds
/// using the supplied column schema. The `columns` slice should match
/// `TableDef::columns` so that `column.name` maps to the correct Arrow
/// `DataType` for decoding.
#[cfg(test)]
pub fn build_table_statistics_with_columns(
    files: &[SqlManifestFileStatistics],
    columns: &[novarocks_catalog_types::schema::ColumnDef],
) -> Option<TableStatistics> {
    build_table_statistics_with_ndv(files, columns, &HashMap::new(), &HashMap::new())
}

/// Like `build_table_statistics_with_columns`, but additionally accepts an
/// Iceberg Puffin NDV map keyed by column name (lowercased) so that the
/// optimizer can use precise Theta-sketch cardinality where available.
///
/// `name_to_field_id` is unused by this function (NDV is keyed by name to
/// match the column lookup), but is retained on the signature so callers can
/// pre-compute it from `IcebergSchemaDef` once per query.
///
/// Puffin NDV is retained when present for the column. Without Puffin, NDV
/// remains missing and consumers decide whether their local fallback is valid.
///
/// Iceberg manifest `value_counts` is a non-null value count, not an NDV. Using
/// it as distinct-count metadata makes equality predicates on low-cardinality
/// string columns look almost unique, which causes severe join-order mistakes.
#[cfg(test)]
pub fn build_table_statistics_with_ndv(
    files: &[SqlManifestFileStatistics],
    columns: &[novarocks_catalog_types::schema::ColumnDef],
    ndv_by_name: &HashMap<String, f64>,
    _name_to_field_id: &HashMap<String, i32>,
) -> Option<TableStatistics> {
    // Need at least one file with a row count to produce meaningful stats.
    let all_have_row_count = !files.is_empty() && files.iter().all(|f| f.row_count.is_some());
    if !all_have_row_count {
        return None;
    }

    let total_rows: u64 = files
        .iter()
        .map(|f| f.row_count.unwrap().max(0) as u64)
        .sum();

    // Build a column name → Arrow type lookup for bound decoding.
    let type_by_name: HashMap<&str, &DataType> = columns
        .iter()
        .map(|c| (c.name.as_str(), &c.data_type))
        .collect();

    // Aggregate per-column stats across files.
    let mut col_null_total: HashMap<String, i64> = HashMap::new();
    let mut col_size_total: HashMap<String, i64> = HashMap::new();
    let mut col_count: HashMap<String, u64> = HashMap::new();
    let mut col_min: HashMap<String, f64> = HashMap::new();
    let mut col_max: HashMap<String, f64> = HashMap::new();

    for file in files {
        if let Some(ref cs) = file.column_stats {
            for (col_name, stats) in cs {
                *col_count.entry(col_name.clone()).or_default() += 1;
                if let Some(nc) = stats.null_count {
                    *col_null_total.entry(col_name.clone()).or_default() += nc;
                }
                if let Some(sz) = stats.column_size {
                    *col_size_total.entry(col_name.clone()).or_default() += sz;
                }
                if let Some(dtype) = type_by_name.get(col_name.as_str()) {
                    if let Some(bytes) = stats.lower_bound.as_deref()
                        && let Some(lo) = decode_bound_to_f64(bytes, dtype)
                    {
                        let entry = col_min.entry(col_name.clone()).or_insert(lo);
                        if lo < *entry {
                            *entry = lo;
                        }
                    }
                    if let Some(bytes) = stats.upper_bound.as_deref()
                        && let Some(hi) = decode_bound_to_f64(bytes, dtype)
                    {
                        let entry = col_max.entry(col_name.clone()).or_insert(hi);
                        if hi > *entry {
                            *entry = hi;
                        }
                    }
                }
            }
        }
    }

    let num_files = files.len() as u64;
    let mut column_stats = HashMap::new();
    for (col_name, count) in &col_count {
        // Only include columns that appear in all files for consistency.
        if *count < num_files {
            continue;
        }
        let nulls = col_null_total.get(col_name).copied().unwrap_or(0);
        let nulls_fraction = if total_rows > 0 {
            nulls as f64 / total_rows as f64
        } else {
            0.0
        };
        let avg_row_size = if total_rows > 0 {
            let total_size = col_size_total.get(col_name).copied().unwrap_or(0);
            total_size as f64 / total_rows as f64
        } else {
            8.0
        };
        let min_value = col_min.get(col_name).copied().unwrap_or(f64::NEG_INFINITY);
        let max_value = col_max.get(col_name).copied().unwrap_or(f64::INFINITY);
        let key = col_name.to_lowercase();
        let non_null = (total_rows as f64 * (1.0 - nulls_fraction)).max(1.0);
        let known_ndv = ndv_by_name
            .get(&key)
            .filter(|ndv| ndv.is_finite() && **ndv >= 0.0)
            .map(|ndv| ndv.min(non_null).max(1.0));
        let mut stat = ColumnStatistic {
            min_value,
            max_value,
            nulls_fraction,
            width: ColumnWidth::fixture(if avg_row_size > 0.0 {
                avg_row_size
            } else {
                8.0
            }),
            confidence: if known_ndv.is_some() {
                Confidence::Exact
            } else {
                Confidence::Fallback
            },
            ..ColumnStatistic::unknown()
        };
        if let Some(ndv) = known_ndv {
            stat.set_known_ndv(ndv, Confidence::Exact, StatsSource::IcebergPuffin);
        }
        column_stats.insert(col_name.clone(), stat);
    }

    Some(TableStatistics {
        row_count: total_rows,
        column_stats,
    })
}

/// Build base-table statistics straight from manifest facts plus a
/// name-keyed NDV map.
///
/// This is a test fixture, not a production path, and the difference matters
/// because it also labels NDV differently. Production statistics reach the
/// optimizer through `evidence_to_base_statistics`, which derives every
/// value's confidence from the connector's own `StatisticsNumericNature` --
/// so a Theta sketch arrives as `Estimated`. This fixture is handed bare
/// `f64`s with no such fact attached and calls them `Exact`, which is only
/// admissible because the values are the test's own.
#[cfg(test)]
pub(crate) fn build_base_table_statistics_with_ndv(
    files: &[SqlManifestFileStatistics],
    columns: &[novarocks_catalog_types::schema::ColumnDef],
    ndv_by_name: &HashMap<String, f64>,
    name_to_field_id: &HashMap<String, i32>,
) -> crate::optimizer::stats_input::BaseTableStatistics {
    use crate::optimizer::stats_input::{
        BaseColumnStatistics, BaseTableStatistics, StatValue, StatsMissingReason, StatsSource,
    };

    if files.is_empty() {
        return BaseTableStatistics {
            row_count: StatValue::known(0, Confidence::Exact, StatsSource::IcebergManifest),
            columns: HashMap::new(),
            source: StatsSource::IcebergManifest,
        };
    }

    if files.iter().any(|file| file.row_count.is_none()) {
        return BaseTableStatistics::missing(StatsMissingReason::ManifestMissingRowCount);
    }

    let total_rows: u64 = files
        .iter()
        .map(|file| file.row_count.unwrap().max(0) as u64)
        .sum();
    let type_by_name: HashMap<String, &DataType> = columns
        .iter()
        .map(|column| (column.name.to_ascii_lowercase(), &column.data_type))
        .collect();
    let mut column_names: Vec<String> = type_by_name.keys().cloned().collect();
    for name in ndv_by_name.keys().chain(name_to_field_id.keys()) {
        let lower = name.to_ascii_lowercase();
        if !column_names.iter().any(|existing| existing == &lower) {
            column_names.push(lower);
        }
    }

    let columns = column_names
        .into_iter()
        .map(|column_name| {
            let missing_reason = StatsMissingReason::ColumnNotReported(column_name.clone());
            let mut all_null_counts = true;
            let mut null_count_total: i64 = 0;
            let mut all_column_sizes = true;
            let mut column_size_total: i64 = 0;
            let mut all_lower_bounds = true;
            let mut min_value: Option<f64> = None;
            let mut all_upper_bounds = true;
            let mut max_value: Option<f64> = None;

            for file in files {
                let file_stats = file.column_stats.as_ref().and_then(|stats| {
                    stats
                        .iter()
                        .find(|(name, _)| name.eq_ignore_ascii_case(&column_name))
                        .map(|(_, stats)| stats)
                });
                match file_stats.and_then(|stats| stats.null_count) {
                    Some(value) => null_count_total += value,
                    None => all_null_counts = false,
                }
                match file_stats.and_then(|stats| stats.column_size) {
                    Some(value) => column_size_total += value,
                    None => all_column_sizes = false,
                }

                let data_type = type_by_name.get(&column_name).copied();
                let decoded_lower = data_type.and_then(|data_type| {
                    file_stats
                        .and_then(|stats| stats.lower_bound.as_deref())
                        .and_then(|bytes| decode_bound_to_f64(bytes, data_type))
                        .filter(|value| value.is_finite())
                });
                match decoded_lower {
                    Some(value) => {
                        min_value = Some(min_value.map_or(value, |current| current.min(value)))
                    }
                    None => all_lower_bounds = false,
                }
                let decoded_upper = data_type.and_then(|data_type| {
                    file_stats
                        .and_then(|stats| stats.upper_bound.as_deref())
                        .and_then(|bytes| decode_bound_to_f64(bytes, data_type))
                        .filter(|value| value.is_finite())
                });
                match decoded_upper {
                    Some(value) => {
                        max_value = Some(max_value.map_or(value, |current| current.max(value)))
                    }
                    None => all_upper_bounds = false,
                }
            }

            let nulls_fraction = if all_null_counts {
                let fraction = if total_rows == 0 {
                    0.0
                } else {
                    null_count_total as f64 / total_rows as f64
                };
                StatValue::known(fraction, Confidence::Exact, StatsSource::IcebergManifest)
            } else {
                StatValue::missing(missing_reason.clone())
            };
            let average_row_size = if all_column_sizes {
                let average = if total_rows == 0 {
                    0.0
                } else {
                    column_size_total as f64 / total_rows as f64
                };
                StatValue::known(average, Confidence::Exact, StatsSource::IcebergManifest)
            } else {
                StatValue::missing(missing_reason.clone())
            };
            let min_value = if all_lower_bounds {
                min_value
                    .map(|value| {
                        StatValue::known(value, Confidence::Exact, StatsSource::IcebergManifest)
                    })
                    .unwrap_or_else(|| StatValue::missing(missing_reason.clone()))
            } else {
                StatValue::missing(missing_reason.clone())
            };
            let max_value = if all_upper_bounds {
                max_value
                    .map(|value| {
                        StatValue::known(value, Confidence::Exact, StatsSource::IcebergManifest)
                    })
                    .unwrap_or_else(|| StatValue::missing(missing_reason.clone()))
            } else {
                StatValue::missing(missing_reason.clone())
            };
            let ndv = ndv_by_name
                .get(&column_name)
                .filter(|value| value.is_finite() && **value >= 0.0)
                .map(|value| {
                    StatValue::known(*value, Confidence::Exact, StatsSource::IcebergPuffin)
                })
                .unwrap_or_else(|| StatValue::missing(missing_reason.clone()));

            (
                column_name,
                BaseColumnStatistics {
                    nulls_fraction,
                    average_row_size,
                    min_value,
                    max_value,
                    ndv,
                },
            )
        })
        .collect();

    BaseTableStatistics {
        row_count: StatValue::known(total_rows, Confidence::Exact, StatsSource::IcebergManifest),
        columns,
        source: StatsSource::IcebergManifest,
    }
}

/// Decode an Iceberg manifest lower/upper bound byte payload into a numeric
/// `f64` based on the column's Arrow data type. Returns `None` for types that
/// do not have a meaningful numeric ordering (strings, binary, nested).
///
/// Encoding follows the Iceberg spec (see `Datum::to_bytes`):
/// - BOOLEAN: 1 byte, 0 or 1
/// - INT: 4-byte little-endian i32
/// - LONG / DATE+epoch days are encoded as INT; TIMESTAMP/TIMESTAMPTZ as LONG
/// - FLOAT: 4-byte little-endian f32
/// - DOUBLE: 8-byte little-endian f64
/// - DECIMAL: big-endian two's-complement unscaled, truncated to min bytes
#[cfg(test)]
fn decode_bound_to_f64(bytes: &[u8], dtype: &DataType) -> Option<f64> {
    match dtype {
        DataType::Boolean => match bytes {
            [0] => Some(0.0),
            [1] => Some(1.0),
            _ => None,
        },
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Date32 => {
            if bytes.len() == 4 {
                let arr: [u8; 4] = bytes.try_into().ok()?;
                Some(f64::from(i32::from_le_bytes(arr)))
            } else {
                None
            }
        }
        DataType::Int64
        | DataType::Date64
        | DataType::Timestamp(_, _)
        | DataType::Time64(_)
        | DataType::Duration(_) => {
            if bytes.len() == 8 {
                let arr: [u8; 8] = bytes.try_into().ok()?;
                Some(i64::from_le_bytes(arr) as f64)
            } else {
                None
            }
        }
        DataType::Time32(_) => {
            if bytes.len() == 4 {
                let arr: [u8; 4] = bytes.try_into().ok()?;
                Some(f64::from(i32::from_le_bytes(arr)))
            } else {
                None
            }
        }
        DataType::Float32 => {
            if bytes.len() == 4 {
                let arr: [u8; 4] = bytes.try_into().ok()?;
                Some(f64::from(f32::from_le_bytes(arr)))
            } else {
                None
            }
        }
        DataType::Float64 => {
            if bytes.len() == 8 {
                let arr: [u8; 8] = bytes.try_into().ok()?;
                Some(f64::from_le_bytes(arr))
            } else {
                None
            }
        }
        DataType::Decimal128(_, scale) => decode_decimal_be_bytes(bytes, *scale as i32),
        DataType::Decimal256(_, scale) => decode_decimal_be_bytes(bytes, *scale as i32),
        // Strings, binary, nested and other types have no meaningful numeric
        // ordering for optimizer cost; leave bounds unset.
        _ => None,
    }
}

/// Decode a big-endian two's-complement unscaled decimal byte payload into an
/// approximate `f64` using the given scale. Lossy for large precision but
/// sufficient as a cost-model bound.
#[cfg(test)]
fn decode_decimal_be_bytes(bytes: &[u8], scale: i32) -> Option<f64> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    // Sign-extend to 16 bytes.
    let sign_byte = bytes[0];
    let is_negative = sign_byte & 0x80 != 0;
    let mut buf = [if is_negative { 0xFF } else { 0x00 }; 16];
    let start = 16 - bytes.len();
    buf[start..].copy_from_slice(bytes);
    let raw = i128::from_be_bytes(buf);
    let pow = 10f64.powi(scale);
    if pow == 0.0 {
        None
    } else {
        Some(raw as f64 / pow)
    }
}

/// Selectivity constants aligned with StarRocks StatisticsEstimateCoefficient.
pub const PREDICATE_UNKNOWN_FILTER: f64 = 0.25;
/// Applied once for all join keys without usable distinct counts. The value
/// is Trino 484's UNKNOWN_FILTER_COEFFICIENT.
pub(crate) const UNKNOWN_JOIN_KEYS_FILTER: f64 = 0.9;
pub const IS_NULL_FILTER: f64 = 0.1;
pub const IN_PREDICATE_DEFAULT_FILTER: f64 = 0.5;
pub const UNKNOWN_GROUP_BY_CORRELATION: f64 = 0.75;
pub const SEMI_JOIN_SELECTIVITY: f64 = 0.3;
pub const ANTI_JOIN_SELECTIVITY: f64 = 0.4;

#[cfg(test)]
mod tests;
