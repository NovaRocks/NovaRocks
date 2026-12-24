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

use bytes::Bytes;
use novarocks_connector_types::{
    ConnectorErrorKind, StatisticsColumnSelection, StatisticsDataVersion,
    StatisticsEvidenceRevision, StatisticsMetric, StatisticsMetricRequest, StatisticsMetricValue,
};
use std::sync::Arc;

#[test]
fn opaque_statistics_values_preserve_all_bytes_and_redact_tokens() {
    let data = Bytes::from("snapshot-42".repeat(8_192));
    let evidence = Bytes::from("puffin-42".repeat(8_192));
    let version = StatisticsDataVersion::new(data.clone());
    let revision = StatisticsEvidenceRevision::new(evidence.clone());
    assert_eq!(version.as_bytes(), &data);
    assert_eq!(revision.as_bytes(), &evidence);
    let debug = format!("{version:?} {revision:?}");
    assert!(debug.contains("digest"));
    assert!(!debug.contains("snapshot-42"));
    assert!(!debug.contains("puffin-42"));

    use novarocks_connector_types::{
        StatisticsBasisRelation, StatisticsMetricObservation, StatisticsMetricSource,
        StatisticsNumericNature,
    };
    let metric = StatisticsMetricObservation::new(
        StatisticsMetricValue::Bytes(evidence.clone()),
        version,
        StatisticsMetricSource::ConnectorArtifact,
        StatisticsNumericNature::Exact,
        StatisticsBasisRelation::Identical,
    );
    assert_eq!(metric.value(), &StatisticsMetricValue::Bytes(evidence));
}

#[test]
fn explicit_selection_preserves_order_and_spelling_and_rejects_case_duplicates() {
    let columns = vec![Arc::from("V".repeat(90_000)), Arc::from("id")];
    assert_eq!(
        StatisticsColumnSelection::explicit(columns.clone()).unwrap(),
        StatisticsColumnSelection::Explicit(columns),
    );
    for columns in [
        vec![],
        vec![Arc::from("")],
        vec![Arc::from("v"), Arc::from("V")],
    ] {
        assert_eq!(
            StatisticsColumnSelection::explicit(columns)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest,
        );
    }
}

#[test]
fn statistics_request_preserves_table_metrics_and_every_ordered_column_metric() {
    let mut metrics = vec![StatisticsMetric::RowCount, StatisticsMetric::DataFileBytes];
    for index in (0..1_025).rev() {
        let column: Arc<str> = Arc::from(format!("c{index}"));
        metrics.extend([
            StatisticsMetric::NullCount {
                column: column.clone(),
            },
            StatisticsMetric::Minimum {
                column: column.clone(),
            },
            StatisticsMetric::Maximum {
                column: column.clone(),
            },
            StatisticsMetric::AverageSize {
                column: column.clone(),
            },
            StatisticsMetric::ThetaNdv { column },
        ]);
    }
    let request = StatisticsMetricRequest::try_new(metrics.clone()).unwrap();
    assert_eq!(request.metrics(), metrics);
}

#[test]
fn statistics_metrics_must_be_nonempty_and_unique() {
    let column = StatisticsMetric::Minimum {
        column: Arc::from("v"),
    };
    for metrics in [
        vec![],
        vec![StatisticsMetric::RowCount, StatisticsMetric::RowCount],
        vec![
            StatisticsMetric::DataFileBytes,
            StatisticsMetric::DataFileBytes,
        ],
        vec![column.clone(), column],
        vec![StatisticsMetric::NullCount {
            column: Arc::from(""),
        }],
    ] {
        assert_eq!(
            StatisticsMetricRequest::try_new(metrics)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest,
        );
    }
}

#[test]
fn file_sizes_use_non_null_rows_and_truncate_expanded_bytes() {
    use novarocks_connector_types::StatisticsSummaryColumnType::*;
    for (kind, expected) in [(Varchar, 13.), (Varbinary, 7.), (Complex, 5.)] {
        let estimate = kind.estimate_column_size(Some(5), 5, Some(3), None);
        assert_eq!(estimate.non_null_average, Some(expected / 2.));
        assert_eq!(estimate.null_fraction, Some(0.6));
    }
    let estimate = Varchar.estimate_column_size(Some(10), 10, None, Some(4.));
    assert_eq!(estimate.null_fraction, Some(0.1));
    assert_eq!(estimate.non_null_average, Some(3.));
    assert_eq!(
        Varchar
            .estimate_column_size(Some(10), 10, Some(10), None)
            .non_null_average,
        Some(0.)
    );
    assert_eq!(
        Varchar
            .estimate_column_size(Some(10), 10, None, None)
            .non_null_average,
        None
    );
    assert_eq!(
        Varchar
            .estimate_column_size(None, 10, Some(1), None)
            .non_null_average,
        None
    );
}
