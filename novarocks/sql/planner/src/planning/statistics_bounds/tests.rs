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

//! Check that the read request and private optimizer coordinates agree
//! for each physical carrier, including unsupported and inexact bounds.

use super::*;
use novarocks_scalar_types::{IntervalField, IntervalQualifier, TemporalMicros, TimeZoneKey};

fn column(name: &str, data_type: DataType, logical_type: Option<SqlType>) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        data_type,
        logical_type,
        nullable: true,
        write_default: None,
    }
}

fn temporal(name: &str, ty: TemporalType) -> ColumnDef {
    column(name, ty.carrier(), Some(SqlType::Temporal(ty)))
}

#[test]
fn read_metrics_follow_the_binding_and_keep_unbounded_columns() {
    use StatisticsMetric::*;
    let columns = [
        column("day", DataType::Date32, Some(SqlType::Date)),
        temporal("clock", TemporalType::Time(TemporalPrecision::MICROSECONDS)),
        temporal(
            "ts",
            TemporalType::Timestamp(TemporalPrecision::NANOSECONDS),
        ),
        temporal(
            "tz",
            TemporalType::TimestampWithTimeZone(TemporalPrecision::MICROSECONDS),
        ),
    ];
    assert!(MetricScale::bounds(&columns[1]).is_none());
    let expected = [
        RowCount,
        NullCount {
            column: "day".into(),
        },
        Minimum {
            column: "day".into(),
        },
        Maximum {
            column: "day".into(),
        },
        AverageSize {
            column: "day".into(),
        },
        ThetaNdv {
            column: "day".into(),
        },
        NullCount {
            column: "clock".into(),
        },
        AverageSize {
            column: "clock".into(),
        },
        ThetaNdv {
            column: "clock".into(),
        },
        NullCount {
            column: "ts".into(),
        },
        Minimum {
            column: "ts".into(),
        },
        Maximum {
            column: "ts".into(),
        },
        AverageSize {
            column: "ts".into(),
        },
        ThetaNdv {
            column: "ts".into(),
        },
        NullCount {
            column: "tz".into(),
        },
        Minimum {
            column: "tz".into(),
        },
        Maximum {
            column: "tz".into(),
        },
        AverageSize {
            column: "tz".into(),
        },
        ThetaNdv {
            column: "tz".into(),
        },
    ];
    assert_eq!(statistics_metrics(&columns).as_ref(), expected);
}

#[test]
fn numeric_and_temporal_carriers_need_their_own_domains() {
    for ty in [
        DataType::Int64,
        DataType::UInt32,
        DataType::Float32,
        DataType::Float64,
    ] {
        assert!(MetricScale::bounds(&column("n", ty, None)).is_some());
    }
    let large = column(
        "large",
        DataType::FixedSizeBinary(16),
        Some(SqlType::LargeInt),
    );
    let bound = StatisticsMetricValue::Bytes((-257_i128).to_be_bytes().to_vec().into());
    assert_eq!(
        MetricScale::bounds(&large).unwrap().coordinate(&bound),
        Some(-257.0)
    );
    for width in [12, 14, 16] {
        let binary = column(
            "binary",
            DataType::FixedSizeBinary(width),
            Some(SqlType::Binary),
        );
        assert!(MetricScale::bounds(&binary).is_none());
    }
    for precision in [
        TemporalPrecision::MICROSECONDS,
        TemporalPrecision::NANOSECONDS,
    ] {
        let interval =
            IntervalQualifier::new(IntervalField::Day, IntervalField::Second, 4, precision)
                .unwrap();
        assert!(
            MetricScale::bounds(&temporal("interval", TemporalType::Interval(interval))).is_none()
        );
    }
    for ty in [
        TemporalType::TimeWithTimeZone(TemporalPrecision::MICROSECONDS),
        TemporalType::Timestamp(TemporalPrecision::PICOSECONDS),
    ] {
        assert!(MetricScale::bounds(&temporal("unsupported", ty)).is_none());
    }
}

#[test]
fn source_units_are_converted_before_testing_integer_precision() {
    use TemporalPrecision as P;
    use TemporalType::{Timestamp, TimestampWithTimeZone};
    let micros = 1_700_000_000_000_000;
    let nanos = 1_700_000_000_000_000_000;
    let millis = 1_700_000_000_000;
    for (ty, raw, expected) in [
        (Timestamp(P::MICROSECONDS), micros, micros),
        (Timestamp(P::NANOSECONDS), nanos, micros),
        (TimestampWithTimeZone(P::MICROSECONDS), micros, millis),
        (TimestampWithTimeZone(P::NANOSECONDS), nanos, millis),
    ] {
        let scale = MetricScale::bounds(&temporal("ts", ty)).unwrap();
        assert_eq!(
            scale.coordinate(&StatisticsMetricValue::I64(raw)),
            Some(expected as f64)
        );
        assert_eq!(
            scale.coordinate(&StatisticsMetricValue::I64(-1)),
            Some(-1.0)
        );
    }
    let local = MetricScale::bounds(&temporal("ts", Timestamp(P::NANOSECONDS))).unwrap();
    let limit = 1_i64 << 53;
    for (raw, expected) in [
        (limit * 1000 + 999, Some(limit as f64)),
        (limit * 1000 + 1000, None),
        (-limit * 1000, Some(-limit as f64)),
        (-limit * 1000 - 1, None),
    ] {
        assert_eq!(local.coordinate(&StatisticsMetricValue::I64(raw)), expected);
    }
    let day = MetricScale::bounds(&column("day", DataType::Date32, None)).unwrap();
    assert_eq!(day.coordinate(&StatisticsMetricValue::I64(-2)), Some(-2.0));
}

#[test]
fn timestamp_constants_use_the_instant_or_local_wall_clock() {
    let before_epoch = TemporalMicros::from_picos(-1_000).unwrap();
    let instant = TemporalMicros::whole_micros(1_700_000_000_000_000);
    for zone in [
        TimeZoneKey::UTC,
        TimeZoneKey::from_offset_minutes(480).unwrap(),
    ] {
        assert_eq!(
            timestamp_coordinate(TemporalValue::TimestampWithTimeZone { instant, zone }),
            Some(1_700_000_000_000.0)
        );
        assert_eq!(
            timestamp_coordinate(TemporalValue::TimestampWithTimeZone {
                instant: before_epoch,
                zone
            }),
            Some(-1.0)
        );
    }
    assert_eq!(
        timestamp_coordinate(TemporalValue::Timestamp(instant)),
        Some(1_700_000_000_000_000.0)
    );
    assert_eq!(
        timestamp_coordinate(TemporalValue::Timestamp(before_epoch)),
        Some(-1.0)
    );
}

#[test]
fn nanosecond_bounds_use_local_microseconds_without_scaling_other_metrics() {
    use crate::planning::dml::evidence_to_base_statistics;
    use novarocks_connector_types::{
        StatisticsBasisRelation, StatisticsDataVersion, StatisticsEvidence,
        StatisticsEvidenceRevision, StatisticsMetricObservation, StatisticsMetricSource,
        StatisticsMetricState, StatisticsNumericNature, StatisticsRowCoverage,
    };

    let ts = temporal(
        "ts",
        TemporalType::Timestamp(TemporalPrecision::NANOSECONDS),
    );
    let queried = StatisticsDataVersion::try_new(bytes::Bytes::from_static(b"data-v1")).unwrap();
    let observation = |value| {
        StatisticsMetricState::Available(StatisticsMetricObservation::new(
            StatisticsMetricValue::I64(value),
            queried.clone(),
            StatisticsMetricSource::CurrentManifest,
            StatisticsNumericNature::Exact,
            StatisticsBasisRelation::Identical,
        ))
    };
    let evidence = StatisticsEvidence::try_new(
        queried.clone(),
        StatisticsEvidenceRevision::try_new(bytes::Bytes::from_static(b"rev-1")).unwrap(),
        StatisticsRowCoverage::AllVisibleRows,
        std::collections::BTreeMap::from([
            (StatisticsMetric::RowCount, observation(100)),
            (
                StatisticsMetric::NullCount {
                    column: "ts".into(),
                },
                observation(20),
            ),
            (
                StatisticsMetric::Minimum {
                    column: "ts".into(),
                },
                observation(1_700_000_000_000_000_123),
            ),
            (
                StatisticsMetric::Maximum {
                    column: "ts".into(),
                },
                observation(i64::MAX),
            ),
            (
                StatisticsMetric::AverageSize {
                    column: "ts".into(),
                },
                observation(8),
            ),
            (
                StatisticsMetric::ThetaNdv {
                    column: "ts".into(),
                },
                StatisticsMetricState::Available(StatisticsMetricObservation::new(
                    StatisticsMetricValue::F64(32.0),
                    queried,
                    StatisticsMetricSource::ConnectorArtifact,
                    StatisticsNumericNature::TwoSidedApproximate,
                    StatisticsBasisRelation::Identical,
                )),
            ),
        ]),
    )
    .unwrap();
    let statistics = evidence_to_base_statistics(&evidence, &[ts]);
    let facts = &statistics.columns["ts"];
    assert_eq!(
        facts.min_value.known_value(),
        Some(&1_700_000_000_000_000.0)
    );
    assert_eq!(facts.max_value.known_value(), None);
    assert_eq!(facts.ndv.known_value(), Some(&32.0));
    assert_eq!(facts.average_row_size.known_value(), Some(&8.0));
    assert_eq!(facts.nulls_fraction.known_value(), Some(&0.2));
}
