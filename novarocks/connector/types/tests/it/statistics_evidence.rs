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
    ConnectorError, ConnectorErrorKind, StatisticsDataVersion, StatisticsEvidence,
    StatisticsEvidenceRevision, StatisticsMetric, StatisticsMetricObservation,
    StatisticsMetricSource, StatisticsMetricState, StatisticsMetricValue, StatisticsNumericNature,
    StatisticsRowCoverage,
};
use std::collections::BTreeMap;
use std::sync::Arc;

fn data_version(token: &'static [u8]) -> StatisticsDataVersion {
    StatisticsDataVersion::new(Bytes::from_static(token))
}

fn revision() -> StatisticsEvidenceRevision {
    StatisticsEvidenceRevision::new(Bytes::from_static(b"rev-1"))
}

fn theta() -> StatisticsMetric {
    StatisticsMetric::ThetaNdv {
        column: Arc::from("k"),
    }
}

fn observation(
    basis: StatisticsDataVersion,
    nature: StatisticsNumericNature,
) -> StatisticsMetricObservation {
    StatisticsMetricObservation::new(
        StatisticsMetricValue::F64(7.0),
        basis,
        StatisticsMetricSource::ConnectorArtifact,
        nature,
    )
}

fn evidence(
    metrics: BTreeMap<StatisticsMetric, StatisticsMetricState>,
) -> Result<StatisticsEvidence, ConnectorError> {
    StatisticsEvidence::try_new(
        data_version(b"data-v1"),
        revision(),
        StatisticsRowCoverage::AllVisibleRows,
        metrics,
    )
}

#[test]
fn no_connector_can_present_a_theta_sketch_as_an_exact_value() {
    for (source, value) in [
        (StatisticsMetricSource::VisibleRowScan, 3.0),
        (StatisticsMetricSource::ConnectorArtifact, 7.0),
    ] {
        let labelled = |nature| {
            evidence(BTreeMap::from([(
                theta(),
                StatisticsMetricState::Available(StatisticsMetricObservation::new(
                    StatisticsMetricValue::F64(value),
                    data_version(b"data-v1"),
                    source.clone(),
                    nature,
                )),
            )]))
        };

        for nature in [
            StatisticsNumericNature::Exact,
            StatisticsNumericNature::UpperBound,
            StatisticsNumericNature::LowerBound,
        ] {
            let error = labelled(nature).expect_err("Theta NDV must be a two-sided estimate");
            assert_eq!(
                error.kind(),
                ConnectorErrorKind::InvalidRequest,
                "{source:?} {nature:?}"
            );
        }
        labelled(StatisticsNumericNature::TwoSidedApproximate)
            .expect("two-sided approximate Theta NDV is admissible");
    }
}

#[test]
fn one_evidence_carries_exact_bounded_and_ancestor_metrics_without_cross_contamination() {
    let evidence = evidence(BTreeMap::from([
        (
            StatisticsMetric::RowCount,
            StatisticsMetricState::Available(observation(
                data_version(b"data-v1"),
                StatisticsNumericNature::Exact,
            )),
        ),
        (
            StatisticsMetric::Maximum {
                column: Arc::from("k"),
            },
            StatisticsMetricState::Available(observation(
                data_version(b"data-v1"),
                StatisticsNumericNature::UpperBound,
            )),
        ),
        (
            theta(),
            StatisticsMetricState::Available(observation(
                data_version(b"data-v0"),
                StatisticsNumericNature::TwoSidedApproximate,
            )),
        ),
    ]))
    .expect("mixed-provenance evidence is the point of the per-metric model");

    let metrics = evidence.metrics();
    let nature = |metric: &StatisticsMetric| match metrics.get(metric) {
        Some(StatisticsMetricState::Available(observation)) => observation.numeric_nature(),
        _ => panic!("metric must be available"),
    };
    assert_eq!(
        nature(&StatisticsMetric::RowCount),
        StatisticsNumericNature::Exact
    );
    assert_eq!(
        nature(&StatisticsMetric::Maximum {
            column: Arc::from("k")
        }),
        StatisticsNumericNature::UpperBound
    );
    assert_eq!(
        nature(&theta()),
        StatisticsNumericNature::TwoSidedApproximate
    );
    assert_eq!(
        evidence.row_coverage(),
        StatisticsRowCoverage::AllVisibleRows
    );
}
