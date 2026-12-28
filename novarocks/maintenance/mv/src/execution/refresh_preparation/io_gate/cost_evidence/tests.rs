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

use super::super::super::captured_sources::tests::{observed, planning_pin};
use super::*;
use bytes::Bytes;
use novarocks_connector_api::connector::{
    ConnectorProcessLocalPayload, read_stack::SchemaTableName,
};
use novarocks_connector_types::{
    ConnectorChangePartitionTransform, ConnectorChangePartitionValue,
    ConnectorExactSourcePartitionField, ConnectorExactSourcePartitionSlice,
    LocalConnectorBindingKey, StatisticsDataVersion, StatisticsEvidenceRevision, StatisticsMetric,
    StatisticsMetricError, StatisticsMetricErrorKind, StatisticsMissing, StatisticsMissingKind,
    StatisticsRowCoverage,
};

fn observation(pin: &ConnectorControlPlanningPin) -> ConnectorProcessLocalPayload {
    ConnectorProcessLocalPayload::new(
        LocalConnectorBindingKey {
            catalog_name: pin.binding().descriptor().catalog_name.clone(),
            incarnation: pin.binding().incarnation(),
        },
        Arc::new(17_i64),
    )
}

fn answer(revision: u8, metrics: Vec<StatisticsMetric>, failed: bool) -> StatisticsEvidence {
    let facts = metrics
        .into_iter()
        .map(|metric| {
            let state = if failed {
                StatisticsMetricState::Error(StatisticsMetricError {
                    kind: StatisticsMetricErrorKind::CorruptData,
                    message: "corrupt".into(),
                })
            } else {
                StatisticsMetricState::Missing(StatisticsMissing {
                    kind: StatisticsMissingKind::NotCollected,
                    message: "not collected".into(),
                })
            };
            (metric, state)
        })
        .collect();
    StatisticsEvidence::try_new(
        StatisticsDataVersion::new(Bytes::from_static(b"17")),
        StatisticsEvidenceRevision::new(Bytes::from(vec![revision])),
        StatisticsRowCoverage::AllVisibleRows,
        facts,
    )
    .unwrap()
}

#[test]
fn a_single_complete_answer_covers_subsets_without_stitching_or_sharing_errors() {
    use StatisticsMetric::*;
    let pin = planning_pin(1);
    let context = novarocks_catalog::test_support::test_request_context();
    let origin = || Origin::new(&pin, &context);
    let ndv = ThetaNdv {
        column: "id".into(),
    };
    let volume = answer(1, vec![RowCount, DataFileBytes], false);
    let mut table = observed(pin.clone(), 17)
        .observed
        .with_source_read_facts(observation(&pin));
    table.statistics_data_version = Some(volume.data_version().clone());
    let bytes = StatisticsMetricRequest::try_new(vec![DataFileBytes]).unwrap();
    let all = StatisticsMetricRequest::try_new(vec![RowCount, DataFileBytes, ndv.clone()]).unwrap();
    let mut scope = Evidence::default();
    scope.remember(origin(), &table, &volume);
    assert_eq!(scope.find(&origin(), &table, &bytes), Some(volume.clone()));
    assert!(scope.find(&origin(), &table, &all).is_none());
    scope.remember(origin(), &table, &answer(2, vec![ndv.clone()], true));
    assert_eq!(scope.find(&origin(), &table, &bytes), Some(volume));
    scope.remember(origin(), &table, &answer(2, vec![ndv.clone()], false));
    assert!(scope.find(&origin(), &table, &bytes).is_none());
    assert!(scope.find(&origin(), &table, &all).is_none());
    let combined = answer(2, vec![RowCount, ndv, DataFileBytes], false);
    scope.remember(origin(), &table, &combined);
    assert_eq!(scope.find(&origin(), &table, &all), Some(combined));
    assert!(
        scope
            .find(&Origin::new(&planning_pin(2), &context), &table, &bytes)
            .is_none()
    );
    let mut other = table.clone().with_source_read_facts(observation(&pin));
    assert!(scope.find(&origin(), &other, &bytes).is_none());
    other = table.clone();
    other.version = Some(Bytes::from_static(b"new-schema"));
    assert!(scope.find(&origin(), &other, &bytes).is_none());
    let mut unauthorized = origin();
    unauthorized.identity = OperationIdentity::Background;
    assert!(!unauthorized.matches(&origin()));
    assert!(
        Evidence::default()
            .find(&origin(), &table, &bytes)
            .is_none()
    );
}

#[test]
fn only_unsliced_history_on_the_original_observation_matches() {
    let pin = planning_pin(1);
    let source = observed(pin.clone(), 17);
    let history = |facts, id, revision| {
        ConnectorReadSourcePreparationRequest::snapshot(
            SchemaTableName::try_new("ns", "source").unwrap(),
            source.observed.table.clone(),
            facts,
            source.object.clone(),
            id,
            revision,
        )
    };
    let original = observation(&pin);
    let request = history(original.clone(), 17, source.revision.clone());
    assert!(same_history(&request, &request.clone()));
    assert!(!same_history(
        &request,
        &history(observation(&pin), 17, source.revision.clone())
    ));
    assert!(!same_history(
        &request,
        &history(original.clone(), 18, source.revision.clone())
    ));
    assert!(!same_history(
        &request,
        &history(original, 17, observed(pin, 18).revision)
    ));
    let restricted = request
        .clone()
        .with_exact_partition_slice(
            ConnectorExactSourcePartitionSlice::try_new(
                vec![ConnectorExactSourcePartitionField {
                    source_field_id: Bytes::from_static(b"id"),
                    transform: ConnectorChangePartitionTransform::Identity,
                }],
                Arc::from([vec![ConnectorChangePartitionValue::Null]]),
            )
            .unwrap(),
        )
        .unwrap();
    assert!(!same_history(&request, &restricted));
    assert!(!same_history(&restricted, &restricted));
}
