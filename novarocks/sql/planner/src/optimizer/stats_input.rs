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

//! Query-scoped statistics input for the optimizer.
//!
//! No engine, connector, or catalog dependencies belong in this module.

#![allow(dead_code)]

use std::collections::HashMap;

use crate::binding::SqlTableBindingId;
use crate::optimizer::statistics::{Confidence, TableStatistics};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct StatsRef(u32);

impl StatsRef {
    pub(crate) fn new(value: u32) -> Self {
        Self(value)
    }

    pub(crate) fn as_u32(self) -> u32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatsSource {
    IcebergManifest,
    IcebergPuffin,
    ManagedLakeMetadata,
    StarRocksTableMetadata,
    ConnectorEstimate,
    Derived,
    Fallback,
    TestFixture,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StatsMissingReason {
    NoCurrentSnapshot,
    NoDataFiles,
    ManifestMissingRowCount,
    StatsFileMissing,
    TableChangesStatisticsUnavailable,
    ConnectorUnsupported(String),
    CatalogLoadError(String),
    ColumnNotReported(String),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum StatValue<T> {
    Known {
        value: T,
        confidence: Confidence,
        source: StatsSource,
    },
    Missing {
        reason: StatsMissingReason,
    },
}

impl<T> StatValue<T> {
    pub(crate) fn known(value: T, confidence: Confidence, source: StatsSource) -> Self {
        Self::Known {
            value,
            confidence,
            source,
        }
    }

    pub(crate) fn missing(reason: StatsMissingReason) -> Self {
        Self::Missing { reason }
    }

    pub(crate) fn known_value(&self) -> Option<&T> {
        match self {
            Self::Known { value, .. } => Some(value),
            Self::Missing { .. } => None,
        }
    }

    pub(crate) fn confidence(&self) -> Confidence {
        match self {
            Self::Known { confidence, .. } => *confidence,
            Self::Missing { .. } => Confidence::Fallback,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BaseColumnStatistics {
    pub nulls_fraction: StatValue<f64>,
    pub average_row_size: StatValue<f64>,
    pub min_value: StatValue<f64>,
    pub max_value: StatValue<f64>,
    pub ndv: StatValue<f64>,
}

impl BaseColumnStatistics {
    pub(crate) fn missing(column: &str) -> Self {
        let reason = StatsMissingReason::ColumnNotReported(column.to_ascii_lowercase());
        Self {
            nulls_fraction: StatValue::missing(reason.clone()),
            average_row_size: StatValue::missing(reason.clone()),
            min_value: StatValue::missing(reason.clone()),
            max_value: StatValue::missing(reason.clone()),
            ndv: StatValue::missing(reason),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BaseTableStatistics {
    pub row_count: StatValue<u64>,
    pub columns: HashMap<String, BaseColumnStatistics>,
    pub source: StatsSource,
}

/// Typed failures for evidence that claims to describe a query-local binding
/// but cannot be proven to do so.  These are deliberately distinct from
/// incomplete statistics: absence remains conservative optimizer input,
/// whereas a mismatched or malformed fact must stop planning before a stale
/// connector generation can be used.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SqlStatisticsFatalError {
    BindingMissing,
    OwnerMismatch,
    IncarnationMismatch,
    DataVersionMismatch,
    CorruptEvidence(String),
}

impl std::fmt::Display for SqlStatisticsFatalError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BindingMissing => formatter.write_str("SQL statistics binding is missing"),
            Self::OwnerMismatch => {
                formatter.write_str("SQL statistics owner does not match binding")
            }
            Self::IncarnationMismatch => {
                formatter.write_str("SQL statistics incarnation does not match binding")
            }
            Self::DataVersionMismatch => {
                formatter.write_str("SQL statistics data version does not match binding")
            }
            Self::CorruptEvidence(message) => {
                write!(formatter, "SQL statistics evidence is corrupt: {message}")
            }
        }
    }
}

/// One immutable SQL-facing statistics observation.  The application has
/// already validated and projected any connector evidence before constructing
/// this value; it intentionally contains no connector authority or bytes.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SqlTableStatisticsEvidence {
    pub(crate) label: String,
    pub(crate) statistics: BaseTableStatistics,
}

/// Query-scoped SQL statistics input keyed by the exact table binding token.
/// Both successes and typed fatal failures are memoized before compilation, so
/// optimizer phases cannot refresh a connector or observe another request.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SqlStatisticsSnapshot {
    entries:
        HashMap<SqlTableBindingId, Result<SqlTableStatisticsEvidence, SqlStatisticsFatalError>>,
    pub(crate) mv_scan_volumes: Vec<crate::planning::mv::SqlMvCostScanVolume>,
    pub(crate) require_mv_scan_volumes: bool,
}

impl SqlStatisticsSnapshot {
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    pub(crate) fn insert(
        &mut self,
        binding: SqlTableBindingId,
        evidence: SqlTableStatisticsEvidence,
    ) {
        self.entries.insert(binding, Ok(evidence));
    }

    pub(crate) fn insert_fatal(
        &mut self,
        binding: SqlTableBindingId,
        error: SqlStatisticsFatalError,
    ) {
        self.entries.insert(binding, Err(error));
    }

    pub(crate) fn get(
        &self,
        binding: SqlTableBindingId,
    ) -> Result<&SqlTableStatisticsEvidence, SqlStatisticsFatalError> {
        self.entries
            .get(&binding)
            .ok_or(SqlStatisticsFatalError::BindingMissing)?
            .as_ref()
            .map_err(Clone::clone)
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}

impl BaseTableStatistics {
    pub(crate) fn missing(reason: StatsMissingReason) -> Self {
        Self {
            row_count: StatValue::missing(reason),
            columns: HashMap::new(),
            source: StatsSource::Fallback,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct QueryStatsEntry {
    pub label: String,
    pub stats: BaseTableStatistics,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct QueryStatsSnapshot {
    entries: HashMap<StatsRef, QueryStatsEntry>,
    file_bytes: HashMap<StatsRef, u128>,
}

/// Frozen base-table statistics used by the optimizer, displayed by the plan.
pub(crate) const TABLE_STATISTICS_ANNOTATION_KEY: &str = "optimizer.table_statistics";

impl QueryStatsSnapshot {
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    pub(crate) fn insert(
        &mut self,
        stats_ref: StatsRef,
        label: impl Into<String>,
        stats: BaseTableStatistics,
    ) {
        self.entries.insert(
            stats_ref,
            QueryStatsEntry {
                label: label.into(),
                stats,
            },
        );
    }

    pub(crate) fn set_file_bytes(&mut self, stats_ref: StatsRef, bytes: u128) {
        self.file_bytes.insert(stats_ref, bytes);
    }

    pub(crate) fn file_bytes(&self, stats_ref: StatsRef) -> Option<u128> {
        self.file_bytes.get(&stats_ref).copied()
    }

    pub(crate) fn get(&self, stats_ref: StatsRef) -> Option<&BaseTableStatistics> {
        self.entries.get(&stats_ref).map(|entry| &entry.stats)
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Keep precisely the facts optimization consumed, without consulting a
    /// catalog or converting derived operator estimates into base-table facts.
    pub(crate) fn annotate_final_plan(
        &self,
        draft: &mut crate::planner::distributed::build::LoweredSqlPhysicalDraft,
    ) {
        for row in self.display_rows() {
            draft.add_annotation(novarocks_physical_plan::PlanAnnotation {
                subject: novarocks_physical_plan::AnnotationSubject::Plan,
                key: TABLE_STATISTICS_ANNOTATION_KEY.into(),
                value: row.into_boxed_str(),
            });
        }
    }

    pub(crate) fn display_rows(&self) -> Vec<String> {
        let mut entries: Vec<_> = self.entries.iter().collect();
        entries.sort_by_key(|(stats_ref, _)| stats_ref.as_u32());

        entries
            .into_iter()
            .map(|(stats_ref, entry)| match &entry.stats.row_count {
                StatValue::Known {
                    value,
                    confidence,
                    source,
                } => format!(
                    "TABLE STATS ref={} table={} rows={} confidence={:?} source={:?}",
                    stats_ref.as_u32(),
                    entry.label,
                    value,
                    confidence,
                    source
                ),
                StatValue::Missing { reason } => format!(
                    "TABLE STATS ref={} table={} rows=missing reason={:?}",
                    stats_ref.as_u32(),
                    entry.label,
                    reason
                ),
            })
            .collect()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct OptimizerStatsInput {
    query_stats: QueryStatsSnapshot,
    // Transitional bridge for legacy rewrite/test callers that have not been
    // moved to query-scoped StatsRef binding yet. Base scan row counts must
    // come from `query_stats`, never from this table-name map.
    test_table_statistics: Option<HashMap<String, TableStatistics>>,
}

impl OptimizerStatsInput {
    pub(crate) fn from_query_stats(query_stats: &QueryStatsSnapshot) -> Self {
        Self {
            query_stats: query_stats.clone(),
            test_table_statistics: None,
        }
    }

    pub(crate) fn from_test_table_statistics(
        table_stats: &HashMap<String, TableStatistics>,
    ) -> Self {
        Self {
            query_stats: QueryStatsSnapshot::empty(),
            test_table_statistics: Some(table_stats.clone()),
        }
    }

    pub(crate) fn query_stats(&self) -> &QueryStatsSnapshot {
        &self.query_stats
    }

    pub(crate) fn test_table_statistics(&self) -> Option<&HashMap<String, TableStatistics>> {
        self.test_table_statistics.as_ref()
    }
}

#[cfg(test)]
mod tests;
