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

use crate::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind, ConnectorMutationOperationId,
    LocalConnectorBindingEpoch,
};
use arrow_schema::DataType;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt, sync::Arc};

/// Maximum size of one connector-owned data-version, evidence-revision, plan,
/// result, or receipt payload. The values may cross a durable FE boundary but
/// are never executable code or BE runtime state.
pub const MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES: usize = 64 * 1024;

/// Maximum number of columns addressed by one statistics operation.
pub const MAX_CONNECTOR_STATISTICS_COLUMNS: usize = 1024;

/// Maximum number of independently requested column metrics in one connector
/// read. Each bounded column can request every currently defined column metric;
/// a request may additionally contain the single table-level
/// [`StatisticsMetric::RowCount`] metric.
pub const MAX_CONNECTOR_STATISTICS_METRICS: usize = MAX_CONNECTOR_STATISTICS_COLUMNS * 5;

/// Opaque connector token that pins a table's data state. It is deliberately
/// distinct from `ConnectorTableMetadata::version`, whose current connectors
/// may use it for a schema-level version.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StatisticsDataVersion(Bytes);

impl StatisticsDataVersion {
    pub fn try_new(bytes: Bytes) -> Result<Self, ConnectorError> {
        bounded_payload(bytes, "statistics data version").map(Self)
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

impl fmt::Debug for StatisticsDataVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        redacted_debug(formatter, "StatisticsDataVersion", &self.0)
    }
}

/// Opaque connector token identifying one immutable statistics artifact/evidence
/// revision for a pinned data version.
#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StatisticsEvidenceRevision(Bytes);

impl StatisticsEvidenceRevision {
    pub fn try_new(bytes: Bytes) -> Result<Self, ConnectorError> {
        bounded_payload(bytes, "statistics evidence revision").map(Self)
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

impl fmt::Debug for StatisticsEvidenceRevision {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        redacted_debug(formatter, "StatisticsEvidenceRevision", &self.0)
    }
}

/// Stable, typed metric selection. The field names identify logical table
/// columns; connectors must resolve them against the schema pinned by
/// `StatisticsDataVersion`.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum StatisticsMetric {
    RowCount,
    /// Bytes in the original visible data-file roster, excluding delete files.
    DataFileBytes,
    NullCount {
        column: Arc<str>,
    },
    Minimum {
        column: Arc<str>,
    },
    Maximum {
        column: Arc<str>,
    },
    AverageSize {
        column: Arc<str>,
    },
    ThetaNdv {
        column: Arc<str>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsMetricRequest {
    metrics: Vec<StatisticsMetric>,
}

impl StatisticsMetricRequest {
    pub fn try_new(metrics: Vec<StatisticsMetric>) -> Result<Self, ConnectorError> {
        if metrics.is_empty() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "statistics metric request must not be empty",
            ));
        }
        let column_metrics = metrics.iter().filter_map(metric_column);
        let column_metric_count = column_metrics.clone().count();
        if column_metric_count > MAX_CONNECTOR_STATISTICS_METRICS {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "statistics metric request exceeds the column metric limit",
            ));
        }
        if metrics
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != metrics.len()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "statistics metric request contains a duplicate metric",
            ));
        }
        if column_metrics
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            > MAX_CONNECTOR_STATISTICS_COLUMNS
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "statistics metric request exceeds the column limit",
            ));
        }
        for metric in &metrics {
            if let Some(column) = metric_column(metric)
                && column.is_empty()
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "statistics metric column must not be empty",
                ));
            }
        }
        Ok(Self { metrics })
    }

    pub fn metrics(&self) -> &[StatisticsMetric] {
        &self.metrics
    }
}

/// Column selection supplied to a connector-owned collection session.
///
/// Default selection silently omits unsupported columns. Explicit selection
/// must reject an unsupported column before distributed work or object writes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StatisticsColumnSelection {
    Default,
    Explicit(Vec<Arc<str>>),
}

impl StatisticsColumnSelection {
    pub fn explicit(columns: Vec<Arc<str>>) -> Result<Self, ConnectorError> {
        if columns.len() > MAX_CONNECTOR_STATISTICS_COLUMNS {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "statistics column selection exceeds the column limit",
            ));
        }
        let mut normalized = std::collections::BTreeSet::new();
        for column in &columns {
            if column.is_empty() || column.len() > MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "statistics column name is empty or exceeds the payload limit",
                ));
            }
            if !normalized.insert(column.to_ascii_lowercase()) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "statistics column selection contains a duplicate column",
                ));
            }
        }
        Ok(Self::Explicit(columns))
    }
}

/// Collection-level fact: whether this measurement observed every visible row
/// of its basis. It is deliberately independent of how accurate the resulting
/// numbers are — a scan can cover every visible row and still report an
/// approximate sketch value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsRowCoverage {
    AllVisibleRows,
    PartialRows,
}

/// Per-metric fact: which kind of artifact the value was read from.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum StatisticsMetricSource {
    CurrentManifest,
    ConnectorArtifact,
    VisibleRowScan,
    Connector(Arc<str>),
}

/// Per-metric fact: how the value relates to the true value **on its own
/// basis**. It says nothing about how that basis relates to the queried
/// version; that is `StatisticsBasisRelation`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsNumericNature {
    Exact,
    UpperBound,
    LowerBound,
    /// Estimated in both directions. Sketch-derived values such as Theta NDV
    /// are always this, even when their basis is the queried version.
    TwoSidedApproximate,
}

/// Per-metric fact: how the metric's basis row set relates to the row set of
/// the queried version. It says nothing about whether the value is accurate on
/// that basis; that is `StatisticsNumericNature`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsBasisRelation {
    Identical,
    BasisIsSubset,
    BasisIsSuperset,
    /// The connector could not prove any of the above. Connectors must return
    /// this rather than guessing.
    Incomparable,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StatisticsInterval {
    pub lower: f64,
    pub upper: f64,
}

impl StatisticsInterval {
    pub fn try_new(lower: f64, upper: f64) -> Result<Self, ConnectorError> {
        if !lower.is_finite() || !upper.is_finite() || lower > upper {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "statistics interval must be finite and ordered",
            ));
        }
        Ok(Self { lower, upper })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum StatisticsMetricValue {
    U64(u64),
    I64(i64),
    F64(f64),
    Bytes(Bytes),
}

impl StatisticsMetricValue {
    pub fn try_bytes(bytes: Bytes) -> Result<Self, ConnectorError> {
        Ok(Self::Bytes(bounded_payload(
            bytes,
            "statistics metric value",
        )?))
    }
}

/// One provided metric value together with the three per-metric facts that
/// describe it. Keeping them on the value rather than on the whole evidence is
/// what lets one answer carry an exact current row count, a directional bound,
/// and an approximate ancestor NDV without any of them polluting the others.
#[derive(Clone, Debug, PartialEq)]
pub struct StatisticsMetricObservation {
    value: StatisticsMetricValue,
    basis_version: StatisticsDataVersion,
    source: StatisticsMetricSource,
    numeric_nature: StatisticsNumericNature,
    basis_relation: StatisticsBasisRelation,
    interval: Option<StatisticsInterval>,
}

impl StatisticsMetricObservation {
    pub fn new(
        value: StatisticsMetricValue,
        basis_version: StatisticsDataVersion,
        source: StatisticsMetricSource,
        numeric_nature: StatisticsNumericNature,
        basis_relation: StatisticsBasisRelation,
    ) -> Self {
        Self {
            value,
            basis_version,
            source,
            numeric_nature,
            basis_relation,
            interval: None,
        }
    }

    /// Attaches a confidence interval. No producer fills one today; the setter
    /// exists so a future estimator does not have to reshape the observation.
    pub fn with_interval(mut self, interval: StatisticsInterval) -> Self {
        self.interval = Some(interval);
        self
    }

    pub fn value(&self) -> &StatisticsMetricValue {
        &self.value
    }
    pub fn basis_version(&self) -> &StatisticsDataVersion {
        &self.basis_version
    }
    pub fn source(&self) -> &StatisticsMetricSource {
        &self.source
    }
    pub const fn numeric_nature(&self) -> StatisticsNumericNature {
        self.numeric_nature
    }
    pub const fn basis_relation(&self) -> StatisticsBasisRelation {
        self.basis_relation
    }
    pub const fn interval(&self) -> Option<StatisticsInterval> {
        self.interval
    }

    /// Whether this value describes the row set the caller is asking about.
    ///
    /// This is the admission question for a consumer, and `Identical` is
    /// exactly the claim it needs: the basis holds the same rows. That can be
    /// true of a *different* snapshot — a compaction rewrites files without
    /// changing which rows exist — so this deliberately does not also require
    /// the basis version to match. Requiring it would re-tie "same version" to
    /// "same rows", which is the conflation this model exists to remove.
    ///
    /// Numeric nature is likewise not part of it: a bound or a sketch estimate
    /// still describes the right rows, and how far to trust it is a separate,
    /// consumer-owned confidence decision.
    pub fn describes_queried_rows(&self) -> bool {
        self.basis_relation == StatisticsBasisRelation::Identical
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsMissingKind {
    NotCollected,
    NotAvailableForVersion,
    UnsupportedMetric,
    IncompleteEvidence,
    CorruptArtifact,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsMissing {
    pub kind: StatisticsMissingKind,
    pub message: Arc<str>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsMetricErrorKind {
    Unavailable,
    PermissionDenied,
    CorruptData,
    Internal,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StatisticsMetricError {
    pub kind: StatisticsMetricErrorKind,
    pub message: Arc<str>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum StatisticsMetricState {
    Available(StatisticsMetricObservation),
    Missing(StatisticsMissing),
    Error(StatisticsMetricError),
}

/// One immutable statistics answer. It has no table client, runtime handle, or
/// executable artifact, so callers may cache it using the explicit version pair.
///
/// Fields are private because two of its invariants cannot be restored after
/// the fact: a sketch-derived metric must never claim to be exact, and there
/// must be no evidence-level accuracy or provenance that can disagree with the
/// per-metric facts. `try_new` is the only way to build one.
#[derive(Clone, Debug, PartialEq)]
pub struct StatisticsEvidence {
    data_version: StatisticsDataVersion,
    evidence_revision: StatisticsEvidenceRevision,
    row_coverage: StatisticsRowCoverage,
    metrics: BTreeMap<StatisticsMetric, StatisticsMetricState>,
}

impl StatisticsEvidence {
    pub fn try_new(
        data_version: StatisticsDataVersion,
        evidence_revision: StatisticsEvidenceRevision,
        row_coverage: StatisticsRowCoverage,
        metrics: BTreeMap<StatisticsMetric, StatisticsMetricState>,
    ) -> Result<Self, ConnectorError> {
        let evidence = Self {
            data_version,
            evidence_revision,
            row_coverage,
            metrics,
        };
        evidence.validate()?;
        Ok(evidence)
    }

    /// Rejects evidence whose per-metric facts contradict themselves.
    ///
    /// `try_new` is the only constructor and the fields are private, so no
    /// connector — in this crate or outside it — can produce evidence that
    /// skipped this check.
    fn validate(&self) -> Result<(), ConnectorError> {
        for (metric, state) in &self.metrics {
            let StatisticsMetricState::Available(observation) = state else {
                continue;
            };
            if matches!(metric, StatisticsMetric::ThetaNdv { .. })
                && observation.numeric_nature() != StatisticsNumericNature::TwoSidedApproximate
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Theta NDV is a two-sided estimate and cannot be reported as an exact or one-sided value",
                ));
            }
            // A value measured on the queried version itself cannot claim its
            // rows differ from that version's. The converse does not hold: a
            // compaction produces a new snapshot over the same logical rows, so
            // an older basis may legitimately be `Identical`.
            if *observation.basis_version() == self.data_version
                && observation.basis_relation() != StatisticsBasisRelation::Identical
            {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "statistics metric measured on the queried version cannot claim a different row set",
                ));
            }
        }
        Ok(())
    }

    pub fn data_version(&self) -> &StatisticsDataVersion {
        &self.data_version
    }
    pub fn evidence_revision(&self) -> &StatisticsEvidenceRevision {
        &self.evidence_revision
    }
    pub const fn row_coverage(&self) -> StatisticsRowCoverage {
        self.row_coverage
    }
    pub fn metrics(&self) -> &BTreeMap<StatisticsMetric, StatisticsMetricState> {
        &self.metrics
    }
    pub fn into_metrics(self) -> BTreeMap<StatisticsMetric, StatisticsMetricState> {
        self.metrics
    }
}

/// One connector-resolved physical input column for a statistics collection.
///
/// A durable ANALYZE job owns only an opaque table handle and data-version.
/// It therefore cannot ask Core to resolve the table name or schema again when
/// the worker eventually runs.  This compact layout supplies exactly the
/// scan-facing schema needed to compile the already-pinned projection.  It is
/// not catalog metadata: defaults and connector credentials are excluded.
/// The complete admitted value domain and nested Arrow field facts are kept;
/// a carrier alone cannot declare numeric or opaque logical identity.
#[derive(Clone, Debug, PartialEq)]
pub struct StatisticsScanColumn {
    ordinal: usize,
    name: Arc<str>,
    value_type: novarocks_scalar_types::FunctionValueType,
}

impl StatisticsScanColumn {
    pub fn try_new(
        ordinal: usize,
        name: impl Into<Arc<str>>,
        value_type: novarocks_scalar_types::FunctionValueType,
    ) -> Result<Self, ConnectorError> {
        let name = name.into();
        if name.is_empty() || name.len() > MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "statistics scan column name is empty or exceeds the payload limit",
            ));
        }
        value_type.validate().map_err(|error| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("statistics scan column has invalid complete value type: {error}"),
            )
        })?;
        Ok(Self {
            ordinal,
            name,
            value_type,
        })
    }

    pub const fn ordinal(&self) -> usize {
        self.ordinal
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub const fn value_type(&self) -> &novarocks_scalar_types::FunctionValueType {
        &self.value_type
    }

    pub fn data_type(&self) -> &DataType {
        self.value_type.data_type()
    }

    pub fn nullable(&self) -> bool {
        self.value_type.nullable()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct StatisticsReceipt {
    descriptor: CatalogConnectorBinding,
    incarnation: LocalConnectorBindingEpoch,
    operation_id: ConnectorMutationOperationId,
    data_version: StatisticsDataVersion,
    evidence_revision: StatisticsEvidenceRevision,
    connector_payload: Bytes,
}

impl StatisticsReceipt {
    pub fn try_new(
        descriptor: CatalogConnectorBinding,
        incarnation: LocalConnectorBindingEpoch,
        operation_id: ConnectorMutationOperationId,
        data_version: StatisticsDataVersion,
        evidence_revision: StatisticsEvidenceRevision,
        connector_payload: Bytes,
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            descriptor,
            incarnation,
            operation_id,
            data_version,
            evidence_revision,
            connector_payload: bounded_payload(connector_payload, "statistics receipt")?,
        })
    }

    pub fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }
    pub const fn incarnation(&self) -> LocalConnectorBindingEpoch {
        self.incarnation
    }
    pub const fn operation_id(&self) -> ConnectorMutationOperationId {
        self.operation_id
    }
    pub fn data_version(&self) -> &StatisticsDataVersion {
        &self.data_version
    }
    pub fn evidence_revision(&self) -> &StatisticsEvidenceRevision {
        &self.evidence_revision
    }
    pub fn connector_payload(&self) -> &Bytes {
        &self.connector_payload
    }
}

impl fmt::Debug for StatisticsReceipt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StatisticsReceipt")
            .field("descriptor", &self.descriptor)
            .field("incarnation", &self.incarnation)
            .field("operation_id", &self.operation_id)
            .field("data_version", &self.data_version)
            .field("evidence_revision", &self.evidence_revision)
            .field("connector_payload_len", &self.connector_payload.len())
            .finish()
    }
}

/// Connector-authored statistics presentation identity. These facts come from
/// the source declaration, not from the normalized Arrow carrier (which can
/// intentionally erase a timestamp's time zone or a fixed binary domain).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsSummaryColumnType {
    Boolean,
    Integer,
    Real,
    Double,
    Decimal { scale: u32 },
    Date,
    Timestamp { precision: u8, with_time_zone: bool },
    Varchar,
    Varbinary,
    FixedBinary { width: u64 },
    Time,
    Uuid,
    Complex,
}

/// Raw optional manifest and registered-Puffin facts for one visible top-level
/// column. Missing optional file metrics remain unknown; counts are physical
/// and do not subtract delete files. Bounds use the source type's statistics
/// representation: ordinary timestamps in microseconds, zoned ones in millis.
#[derive(Clone, Debug)]
pub struct StatisticsSummaryColumn {
    pub name: Arc<str>,
    pub value_type: novarocks_scalar_types::FunctionValueType,
    pub column_type: StatisticsSummaryColumnType,
    pub null_count: Option<u64>,
    pub column_size: Option<u64>,
    pub lower_bound: Option<f64>,
    pub upper_bound: Option<f64>,
    pub ndv: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct TableStatisticsSummary {
    pub row_count: u64,
    pub columns: Vec<StatisticsSummaryColumn>,
}

fn bounded_payload(bytes: Bytes, label: &str) -> Result<Bytes, ConnectorError> {
    if bytes.len() > MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            format!("{label} exceeds 64 KiB"),
        ));
    }
    Ok(bytes)
}

fn metric_column(metric: &StatisticsMetric) -> Option<&str> {
    match metric {
        StatisticsMetric::RowCount | StatisticsMetric::DataFileBytes => None,
        StatisticsMetric::NullCount { column }
        | StatisticsMetric::Minimum { column }
        | StatisticsMetric::Maximum { column }
        | StatisticsMetric::AverageSize { column }
        | StatisticsMetric::ThetaNdv { column } => Some(column),
    }
}

fn redacted_debug(
    formatter: &mut fmt::Formatter<'_>,
    name: &'static str,
    bytes: &Bytes,
) -> fmt::Result {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    formatter
        .debug_struct(name)
        .field("len", &bytes.len())
        .field("digest", &digest)
        .finish()
}

/// Mean payload among non-null rows. Missing file metrics stay unknown.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ColumnSizeEstimate {
    pub null_fraction: Option<f64>,
    pub non_null_average: Option<f64>,
}

impl StatisticsSummaryColumnType {
    /// Normalize file bytes using the same expansion and truncation as Trino's
    /// Iceberg statistics reader. NDV can suggest a fraction for presentation
    /// and costing, but it cannot establish the actual number of nulls.
    pub fn estimate_column_size(
        self,
        bytes: Option<u64>,
        rows: u64,
        nulls: Option<u64>,
        ndv: Option<f64>,
    ) -> ColumnSizeEstimate {
        let rows = rows as f64;
        if rows == 0.0 {
            return ColumnSizeEstimate {
                null_fraction: Some(0.0),
                non_null_average: Some(0.0),
            };
        }
        let null_fraction = nulls
            .map(|count| count as f64 / rows)
            .or_else(|| ndv.map(|count| ((rows - count) / rows).clamp(0.0, 0.1)));
        let size = match self {
            Self::Varchar => bytes.map(|b| (b as f64 * 2.7) as i64 as f64),
            Self::Varbinary => bytes.map(|b| (b as f64 * 1.4) as i64 as f64),
            Self::Complex => bytes.map(|b| b as f64),
            Self::FixedBinary { width } => Some(width as f64),
            _ => None,
        };
        let non_null_average = null_fraction.and_then(|fraction| {
            let count = nulls.map_or_else(|| rows * (1.0 - fraction), |n| rows - n as f64);
            if count == 0.0 {
                Some(0.0)
            } else {
                size.map(|n| n / count)
            }
        });
        ColumnSizeEstimate {
            null_fraction,
            non_null_average,
        }
    }
}
