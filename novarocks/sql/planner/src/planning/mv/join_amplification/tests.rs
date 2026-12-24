// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use bytes::Bytes;
use novarocks_connector_types::{
    StatisticsDataVersion, StatisticsEvidenceRevision, StatisticsMetric,
    StatisticsMetricObservation, StatisticsMetricSource, StatisticsMetricState,
    StatisticsMetricValue, StatisticsNumericNature,
};

use super::*;
use crate::compiler::{
    SqlImvJoinContractFacts, SqlImvJoinKindFacts, SqlImvJoinPredicateFacts,
    SqlImvQualifiedFieldFacts, SqlMvRelationOccurrenceId,
};

fn version(token: &'static [u8]) -> StatisticsDataVersion {
    StatisticsDataVersion::new(Bytes::from_static(token))
}

/// `distinct` is the key's NDV and the version it was measured on.
fn evidence(
    queried: &'static [u8],
    rows: u64,
    key: &str,
    distinct: Option<(f64, StatisticsDataVersion)>,
) -> StatisticsEvidence {
    let queried = version(queried);
    let count = StatisticsMetricObservation::new(
        StatisticsMetricValue::U64(rows),
        queried.clone(),
        StatisticsMetricSource::CurrentManifest,
        StatisticsNumericNature::Exact,
    );
    let mut metrics = std::collections::BTreeMap::from([(
        StatisticsMetric::RowCount,
        StatisticsMetricState::Available(count),
    )]);
    if let Some((value, basis)) = distinct {
        metrics.insert(
            StatisticsMetric::ThetaNdv {
                column: Arc::from(key),
            },
            StatisticsMetricState::Available(StatisticsMetricObservation::new(
                StatisticsMetricValue::F64(value),
                basis,
                StatisticsMetricSource::ConnectorArtifact,
                StatisticsNumericNature::TwoSidedApproximate,
            )),
        );
    }
    StatisticsEvidence::try_new(
        queried,
        StatisticsEvidenceRevision::new(Bytes::from_static(b"original-revision")),
        StatisticsRowCoverage::AllVisibleRows,
        metrics,
    )
    .unwrap()
}

fn estimate(
    left: &StatisticsEvidence,
    right: &StatisticsEvidence,
    events_left: u128,
    events_right: u128,
) -> Option<f64> {
    let left_schema = Schema::new(vec![Field::new("left_key", DataType::Int64, false)]);
    let right_schema = Schema::new(vec![Field::new(
        "right_key_at_from",
        DataType::Int64,
        false,
    )]);
    estimate_content_join_amplification(
        SqlMvContentJoinSource {
            schema: &left_schema,
            evidence: left,
        },
        SqlMvContentJoinSource {
            schema: &right_schema,
            evidence: right,
        },
        &[SqlMvContentJoinKey {
            left_to: "left_key",
            right_from: "right_key_at_from",
        }],
        events_left,
        events_right,
    )
}

#[test]
fn content_join_uses_the_original_delta_counts_and_the_correct_unchanged_endpoint() {
    let left = evidence(b"L@To", 100, "left_key", Some((7.0, version(b"L@To"))));
    let right = evidence(
        b"R@From",
        1000,
        "right_key_at_from",
        Some((100.0, version(b"R@From"))),
    );
    assert_eq!(estimate(&left, &right, 10, 0), Some(10.0));
    assert_eq!(estimate(&left, &right, 0, 20), Some(5.0));
    assert_eq!(estimate(&left, &right, 10, 20), Some(10.0));
}

#[test]
fn content_join_refuses_missing_ndv_and_keeps_original_empty_row_evidence() {
    let left = evidence(b"L@To", 100, "left_key", Some((7.0, version(b"L@To"))));
    let right_missing = evidence(b"R@From", 1000, "right_key_at_from", None);
    assert_eq!(estimate(&left, &right_missing, 10, 20), None);
    let empty = evidence(b"R@From", 0, "right_key_at_from", None);
    assert_eq!(estimate(&left, &empty, 10, 0), Some(1.0));
}

#[test]
fn content_join_accepts_ndv_measured_on_an_older_version() {
    let left = evidence(b"L@To", 100, "left_key", Some((7.0, version(b"L@To"))));
    let right = evidence(
        b"R@From",
        1000,
        "right_key_at_from",
        Some((100.0, version(b"R@Older"))),
    );
    // Left delta: 10 * 1000 / max(7, 100) = 100 rows, 10 per event.
    assert_eq!(estimate(&left, &right, 10, 0), Some(10.0));
    // Right delta: its 20 rows cap the NDV at 20, so 100 * 20 / max(7, 20) = 100
    // rows, 5 per event.
    assert_eq!(estimate(&left, &right, 0, 20), Some(5.0));
    assert_eq!(estimate(&left, &right, 10, 20), Some(10.0));
}

#[test]
fn content_join_orients_reversed_keys_by_the_original_self_join_occurrences() {
    let left = SqlMvRelationOccurrenceId::new(27);
    let right = SqlMvRelationOccurrenceId::new(21);
    let left_key = SqlImvQualifiedFieldFacts::try_new(
        left,
        "c.s.t".into(),
        "source_left".into(),
        Bytes::from_static(b"field-a"),
    )
    .unwrap();
    let right_key = SqlImvQualifiedFieldFacts::try_new(
        right,
        "c.s.t".into(),
        "source_right".into(),
        Bytes::from_static(b"field-b"),
    )
    .unwrap();
    let join = SqlImvJoinContractFacts::try_new(
        SqlImvJoinKindFacts::InnerEquiJoin,
        vec![SqlImvJoinPredicateFacts::try_new(right_key, left_key).unwrap()],
    )
    .unwrap();
    assert_eq!(
        join.content_key_field_pairs(left, right),
        Some(vec![(&b"field-a"[..], &b"field-b"[..])])
    );
    assert_eq!(join.content_key_field_pairs(left, left), None);
}
