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
    ConnectorErrorKind, MAX_CONNECTOR_STATISTICS_COLUMNS, MAX_CONNECTOR_STATISTICS_METRICS,
    MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES, StatisticsDataVersion, StatisticsEvidenceRevision,
    StatisticsMetric, StatisticsMetricRequest,
};
use std::sync::Arc;

#[test]
fn statistics_tokens_are_bounded_and_redacted() {
    let version = StatisticsDataVersion::try_new(Bytes::from_static(b"snapshot-42"))
        .expect("bounded data version");
    let revision = StatisticsEvidenceRevision::try_new(Bytes::from_static(b"puffin-42"))
        .expect("bounded evidence revision");
    let debug = format!("{version:?} {revision:?}");
    assert!(debug.contains("digest"));
    assert!(!debug.contains("snapshot-42"));
    assert!(!debug.contains("puffin-42"));

    assert_eq!(
        StatisticsDataVersion::try_new(Bytes::from(vec![
            0;
            MAX_CONNECTOR_STATISTICS_PAYLOAD_BYTES + 1
        ]))
        .expect_err("oversized token must fail")
        .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}

#[test]
fn statistics_metric_request_requires_a_bounded_nonempty_typed_selection() {
    assert_eq!(
        StatisticsMetricRequest::try_new(vec![])
            .expect_err("empty statistics request must fail")
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    let bounded_wide_request = std::iter::once(StatisticsMetric::RowCount)
        .chain(
            (0..MAX_CONNECTOR_STATISTICS_COLUMNS).map(|index| StatisticsMetric::ThetaNdv {
                column: Arc::from(format!("c{index}")),
            }),
        )
        .collect();
    StatisticsMetricRequest::try_new(bounded_wide_request)
        .expect("one table metric plus the maximum column metrics must fit");

    let mut all_metrics_wide_request = Vec::with_capacity(1 + MAX_CONNECTOR_STATISTICS_METRICS);
    all_metrics_wide_request.push(StatisticsMetric::RowCount);
    for index in 0..MAX_CONNECTOR_STATISTICS_COLUMNS {
        let column: Arc<str> = Arc::from(format!("c{index}"));
        all_metrics_wide_request.extend([
            StatisticsMetric::NullCount {
                column: Arc::clone(&column),
            },
            StatisticsMetric::Minimum {
                column: Arc::clone(&column),
            },
            StatisticsMetric::Maximum {
                column: Arc::clone(&column),
            },
            StatisticsMetric::AverageSize {
                column: Arc::clone(&column),
            },
            StatisticsMetric::ThetaNdv { column },
        ]);
    }
    StatisticsMetricRequest::try_new(all_metrics_wide_request)
        .expect("every metric for the maximum column count must fit");

    let oversized_column_request = (0..=MAX_CONNECTOR_STATISTICS_COLUMNS)
        .map(|index| StatisticsMetric::ThetaNdv {
            column: Arc::from(format!("c{index}")),
        })
        .collect();
    assert_eq!(
        StatisticsMetricRequest::try_new(oversized_column_request)
            .expect_err("oversized column metric request must fail")
            .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
    assert_eq!(
        StatisticsMetricRequest::try_new(vec![
            StatisticsMetric::RowCount,
            StatisticsMetric::RowCount,
        ])
        .expect_err("duplicate table metrics must fail")
        .kind(),
        ConnectorErrorKind::InvalidRequest
    );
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
