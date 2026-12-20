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

//! Exercise missing and fatal lookups against private statistics snapshots.

use std::num::{NonZeroU32, NonZeroU64};

use super::*;
use crate::optimizer::statistics::TableStatistics;

fn binding(ordinal: u32) -> SqlTableBindingId {
    SqlTableBindingId::new(
        crate::binding::SqlTableBindingScopeId::new(NonZeroU64::new(11).expect("nonzero scope")),
        NonZeroU32::new(ordinal).expect("nonzero ordinal"),
    )
}

#[test]
fn sqlx2_resolution_snapshot_keeps_missing_evidence_conservative() {
    let mut snapshot = SqlStatisticsSnapshot::empty();
    snapshot.insert(
        binding(1),
        SqlTableStatisticsEvidence {
            label: "ice.db.orders".to_string(),
            statistics: BaseTableStatistics::missing(StatsMissingReason::NoDataFiles),
        },
    );

    let evidence = snapshot.get(binding(1)).expect("snapshot evidence");
    assert!(evidence.statistics.row_count.known_value().is_none());
    assert_eq!(snapshot.len(), 1);
}

#[test]
fn sqlx2_resolution_snapshot_preserves_typed_fatal_binding_failures() {
    let mut snapshot = SqlStatisticsSnapshot::empty();
    snapshot.insert_fatal(binding(2), SqlStatisticsFatalError::DataVersionMismatch);
    snapshot.insert_fatal(
        binding(3),
        SqlStatisticsFatalError::CorruptEvidence("invalid bounds".to_string()),
    );

    assert_eq!(
        snapshot.get(binding(2)).unwrap_err(),
        SqlStatisticsFatalError::DataVersionMismatch
    );
    assert_eq!(
        snapshot.get(binding(3)).unwrap_err(),
        SqlStatisticsFatalError::CorruptEvidence("invalid bounds".to_string())
    );
    assert_eq!(
        snapshot.get(binding(4)).unwrap_err(),
        SqlStatisticsFatalError::BindingMissing
    );
}

#[test]
fn display_rows_sort_by_numeric_ref() {
    let mut snapshot = QueryStatsSnapshot::empty();
    snapshot.insert(
        StatsRef::new(10),
        "ten",
        BaseTableStatistics::missing(StatsMissingReason::NoDataFiles),
    );
    snapshot.insert(
        StatsRef::new(2),
        "two",
        BaseTableStatistics {
            row_count: StatValue::known(
                7,
                crate::optimizer::statistics::Confidence::Exact,
                StatsSource::IcebergManifest,
            ),
            columns: std::collections::HashMap::new(),
            source: StatsSource::IcebergManifest,
        },
    );

    assert_eq!(
        snapshot.display_rows(),
        vec![
            "TABLE STATS ref=2 table=two rows=7 confidence=Exact source=IcebergManifest"
                .to_string(),
            "TABLE STATS ref=10 table=ten rows=missing reason=NoDataFiles".to_string(),
        ]
    );
}

#[test]
fn get_returns_base_table_statistics() {
    let mut snapshot = QueryStatsSnapshot::empty();
    snapshot.insert(
        StatsRef::new(1),
        "orders",
        BaseTableStatistics {
            row_count: StatValue::known(42, Confidence::Exact, StatsSource::IcebergManifest),
            columns: std::collections::HashMap::new(),
            source: StatsSource::IcebergManifest,
        },
    );

    assert_eq!(
        snapshot
            .get(StatsRef::new(1))
            .unwrap()
            .row_count
            .known_value(),
        Some(&42)
    );
}

#[test]
fn missing_confidence_falls_back() {
    let value: StatValue<u64> = StatValue::missing(StatsMissingReason::NoCurrentSnapshot);

    assert_eq!(value.confidence(), Confidence::Fallback);
}

#[test]
fn connector_unsupported_preserves_reason() {
    let value: StatValue<u64> =
        StatValue::missing(StatsMissingReason::ConnectorUnsupported("jdbc".to_string()));

    assert_eq!(
        value,
        StatValue::Missing {
            reason: StatsMissingReason::ConnectorUnsupported("jdbc".to_string()),
        }
    );
}

#[test]
fn query_stats_input_constructor_has_no_legacy_map() {
    let mut snapshot = QueryStatsSnapshot::empty();
    snapshot.insert(
        StatsRef::new(7),
        "orders",
        BaseTableStatistics::missing(StatsMissingReason::NoDataFiles),
    );

    let input = OptimizerStatsInput::from_query_stats(&snapshot);

    assert_eq!(input.query_stats().len(), 1);
    assert!(input.test_table_statistics().is_none());
}

#[test]
fn legacy_stats_input_constructor_preserves_table_entry() {
    let mut table_stats = HashMap::new();
    table_stats.insert(
        "orders".to_string(),
        TableStatistics {
            row_count: 42,
            column_stats: HashMap::new(),
        },
    );

    let input = OptimizerStatsInput::from_test_table_statistics(&table_stats);

    assert_eq!(input.query_stats().len(), 0);
    assert_eq!(
        input
            .test_table_statistics()
            .unwrap()
            .get("orders")
            .unwrap()
            .row_count,
        42
    );
}
