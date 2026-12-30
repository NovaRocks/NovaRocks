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

//! Exercise the actual optimizer entry point on both manifest projections.
//! No data files are opened to recover optional bounds.
use crate::catalog_control::statistics::{
    IcebergMetadata, StatisticsEvidence, StatisticsMetric, StatisticsMetricSource,
    StatisticsMetricState, StatisticsMetricValue, StatisticsNumericNature, StatisticsReadRequest,
    StatisticsReader,
    tests::{connector, context},
};
use crate::iceberg::spec::{
    DataContentType, DataFileFormat, Datum, FormatVersion, ManifestListWriter,
    ManifestWriterBuilder, NestedField, Operation, PartitionSpec, PrimitiveType, Schema, Snapshot,
    SortOrder, Struct, Summary, TableMetadataBuilder,
};
use crate::iceberg::{TableIdent, io::FileIO, table::Table};
use crate::loaded_table::IcebergPhysicalTable;
use crate::metadata::{
    TableMetadataBuildInput, TableMetadataProjection, build_table_metadata,
    metadata_creation_error, with_pure_schema_creation,
};
use crate::read_snapshot::tests::file;
use novarocks_connector_api::connector::{ConnectorTableRequest, ConnectorTableResolution};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorTableIdentity, StatisticsMetricRequest,
};
use std::{collections::HashMap, sync::Arc};

fn schema(ty: PrimitiveType) -> Schema {
    Schema::builder()
        .with_fields([
            Arc::new(NestedField::optional(1, "d", ty.into())),
            Arc::new(NestedField::required(2, "i", PrimitiveType::Int.into())),
        ])
        .build()
        .unwrap()
}

struct Source {
    ty: PrimitiveType,
    format: DataFileFormat,
    low: Option<Datum>,
    high: Datum,
}

fn dates(format: DataFileFormat) -> Source {
    Source {
        ty: PrimitiveType::Date,
        format,
        low: Some(Datum::date(-2)),
        high: Datum::date(3),
    }
}

fn timestamps(ty: PrimitiveType, format: DataFileFormat, low: i64, high: i64) -> Source {
    let value = if ty == PrimitiveType::Timestamp {
        Datum::timestamp_micros
    } else {
        Datum::timestamp_nanos
    };
    Source {
        ty,
        format,
        low: Some(value(low)),
        high: value(high),
    }
}

async fn table(
    path: &std::path::Path,
    target: PrimitiveType,
    sources: Vec<Source>,
    delete: bool,
) -> IcebergPhysicalTable {
    let location = format!("file://{}", path.display());
    let io = FileIO::new_with_fs();
    let metadata = TableMetadataBuilder::new(
        schema(sources[0].ty.clone()),
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        location.clone(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let original = metadata.current_schema().clone();
    let metadata = metadata
        .into_builder(None)
        .add_current_schema(schema(target))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let mut descriptors = Vec::new();
    let mut snapshot_schema = original.clone();
    for (index, source) in sources.into_iter().enumerate() {
        if source.ty != PrimitiveType::Date {
            snapshot_schema = metadata.current_schema().clone();
        }
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(format!("{location}/{index}.avro")).unwrap(),
            Some(77),
            snapshot_schema.clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v3_data();
        let mut lower = HashMap::from([(2, Datum::int(12))]);
        if let Some(low) = source.low {
            lower.insert(1, low);
        }
        let data = file(
            &format!("{location}/part-{index}"),
            DataContentType::Data,
            Struct::empty(),
        )
        .file_format(source.format)
        .column_sizes(HashMap::from([(1, 80)]))
        .lower_bounds(lower)
        .upper_bounds(HashMap::from([(1, source.high), (2, Datum::int(22))]))
        .build()
        .unwrap();
        writer.add_file(data, 5).unwrap();
        descriptors.push(writer.write_manifest_file().await.unwrap());
    }
    if delete {
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(format!("{location}/deletes.avro")).unwrap(),
            Some(77),
            snapshot_schema.clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v3_deletes();
        let position = file(
            &format!("{location}/positions"),
            DataContentType::PositionDeletes,
            Struct::empty(),
        )
        .referenced_data_file(Some(format!("{location}/part-0")))
        .record_count(1)
        .build()
        .unwrap();
        writer.add_file(position, 6).unwrap();
        descriptors.push(writer.write_manifest_file().await.unwrap());
    }
    let list_path = format!("{location}/list.avro");
    let mut list = ManifestListWriter::v3(
        io.new_output(&list_path).unwrap().writer().await.unwrap(),
        77,
        None,
        7,
        Some(0),
    );
    list.add_manifests(descriptors.into_iter()).unwrap();
    let rows = list.next_row_id().unwrap();
    list.close().await.unwrap();
    let snapshot = Snapshot::builder()
        .with_snapshot_id(77)
        .with_sequence_number(7)
        .with_timestamp_ms(metadata.last_updated_ms())
        .with_manifest_list(list_path)
        .with_summary(Summary {
            operation: Operation::Overwrite,
            additional_properties: HashMap::new(),
        })
        .with_schema_id(snapshot_schema.schema_id())
        .with_row_range(0, rows)
        .build();
    let metadata = metadata
        .into_builder(None)
        .set_branch_snapshot(snapshot, "main")
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    IcebergPhysicalTable::new(
        Table::builder()
            .runtime(crate::iceberg::Runtime::try_current().unwrap())
            .file_io(io)
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .disable_cache()
            .build()
            .unwrap(),
    )
}

fn minimum() -> StatisticsMetric {
    StatisticsMetric::Minimum { column: "d".into() }
}
fn maximum() -> StatisticsMetric {
    StatisticsMetric::Maximum { column: "d".into() }
}
fn size() -> StatisticsMetric {
    StatisticsMetric::AverageSize { column: "d".into() }
}
fn integer() -> StatisticsMetric {
    StatisticsMetric::Minimum { column: "i".into() }
}

async fn observe(
    connector: &IcebergMetadata,
    table: &IcebergPhysicalTable,
    projection: TableMetadataProjection,
    average: bool,
) -> Result<StatisticsEvidence, ConnectorError> {
    let context = context();
    let observed = with_pure_schema_creation(&context, |creation| {
        build_table_metadata(
            TableMetadataBuildInput {
                descriptor: connector.descriptor(),
                incarnation: connector.incarnation(),
                request: ConnectorTableRequest {
                    table: ConnectorTableIdentity {
                        catalog_name: connector.descriptor().catalog_name.clone(),
                        namespace: "db".into(),
                        table: "t".into(),
                    },
                    resolution: ConnectorTableResolution::StrictBaseTable,
                    context: context.clone(),
                },
                loaded: table.clone(),
                table_name: "t".into(),
                metadata_table_type: None,
                snapshots: crate::catalog::SnapshotLoading::All,
                projection,
            },
            creation,
        )
        .map_err(metadata_creation_error)
    })
    .unwrap();
    let mut metrics = vec![StatisticsMetric::RowCount, minimum(), maximum(), integer()];
    if average {
        metrics.push(size());
    }
    connector
        .read_statistics_async(StatisticsReadRequest {
            observed_source: observed.source_read_facts().cloned(),
            table: observed.table,
            row_mutation_current: None,
            narrowed_read: None,
            data_version: observed.statistics_data_version.unwrap(),
            metrics: StatisticsMetricRequest::try_new(metrics).unwrap(),
            context,
        })
        .await
}

fn check(evidence: &StatisticsEvidence, expected: [Option<i64>; 2], deletes: bool, rows: u64) {
    for (metric, value) in [minimum(), maximum()].into_iter().zip(expected) {
        let state = &evidence.metrics()[&metric];
        let Some(value) = value else {
            assert!(
                matches!(state, StatisticsMetricState::Missing(_)),
                "{state:?}"
            );
            continue;
        };
        let StatisticsMetricState::Available(actual) = state else {
            panic!("missing {metric:?}: {state:?}")
        };
        assert_eq!(actual.source(), &StatisticsMetricSource::CurrentManifest);
        assert_eq!(actual.value(), &StatisticsMetricValue::I64(value));
        let nature = if !deletes {
            StatisticsNumericNature::Exact
        } else if metric == minimum() {
            StatisticsNumericNature::LowerBound
        } else {
            StatisticsNumericNature::UpperBound
        };
        assert_eq!(actual.numeric_nature(), nature);
    }
    let StatisticsMetricState::Available(actual) = &evidence.metrics()[&integer()] else {
        panic!("integer bound")
    };
    assert_eq!(actual.value(), &StatisticsMetricValue::I64(12));
    let StatisticsMetricState::Available(actual) = &evidence.metrics()[&StatisticsMetric::RowCount]
    else {
        panic!("rows")
    };
    assert_eq!(actual.value(), &StatisticsMetricValue::U64(rows));
    if let Some(state) = evidence.metrics().get(&size()) {
        let StatisticsMetricState::Available(actual) = state else {
            panic!("column size")
        };
        assert_eq!(actual.value(), &StatisticsMetricValue::F64(8.0));
    }
}

#[test]
fn date_history_and_mixed_files_use_the_requested_timeline() {
    let (runtime, warehouse, connector) = connector();
    runtime.block_on(async {
        for (ty, day) in [
            (PrimitiveType::Timestamp, 86_400_000_000i64),
            (PrimitiveType::TimestampNs, 86_400_000_000_000),
        ] {
            let old = table(
                warehouse.path(),
                ty.clone(),
                vec![dates(DataFileFormat::Orc)],
                false,
            )
            .await;
            for avg in [false, true] {
                let history = observe(
                    &connector,
                    &old,
                    TableMetadataProjection::SnapshotTo(77),
                    avg,
                )
                .await
                .unwrap();
                check(&history, [Some(-2), Some(3)], false, 10);
                let current = observe(&connector, &old, TableMetadataProjection::Current, avg)
                    .await
                    .unwrap();
                check(&current, [Some(-2 * day), Some(3 * day)], false, 10);
            }
            for (low, high, delete) in [(-15, 17, false), (-3 * day - 1, 4 * day + 1, true)] {
                let mixed = table(
                    warehouse.path(),
                    ty.clone(),
                    vec![
                        dates(DataFileFormat::Orc),
                        timestamps(ty.clone(), DataFileFormat::Parquet, low, high),
                    ],
                    delete,
                )
                .await;
                for avg in [false, true] {
                    let evidence =
                        observe(&connector, &mixed, TableMetadataProjection::Current, avg)
                            .await
                            .unwrap();
                    check(
                        &evidence,
                        [Some(low.min(-2 * day)), Some(high.max(3 * day))],
                        delete,
                        20,
                    );
                }
            }
        }
    });
}

#[test]
fn incomplete_temporal_bounds_are_independent_and_never_exact() {
    let (runtime, warehouse, connector) = connector();
    runtime.block_on(async {
        let mut missing = dates(DataFileFormat::Parquet);
        missing.low = None;
        let mut overflow = dates(DataFileFormat::Parquet);
        overflow.high = Datum::date(120530);
        for (source, expected) in [
            (missing, [None, Some(259200000000000)]),
            (overflow, [Some(-172800000000000), None]),
            (
                timestamps(
                    PrimitiveType::TimestampNs,
                    DataFileFormat::Orc,
                    -999999000,
                    -999999000,
                ),
                [None, None],
            ),
        ] {
            let mixed = table(
                warehouse.path(),
                PrimitiveType::TimestampNs,
                vec![
                    source,
                    timestamps(PrimitiveType::TimestampNs, DataFileFormat::Parquet, -15, 17),
                ],
                false,
            )
            .await;
            for avg in [false, true] {
                let evidence = observe(&connector, &mixed, TableMetadataProjection::Current, avg)
                    .await
                    .unwrap();
                check(&evidence, expected, false, 20);
            }
        }
    });
}

#[test]
fn invalid_manifest_lengths_remain_failures_in_both_projections() {
    let (runtime, warehouse, connector) = connector();
    runtime.block_on(async {
        for (lower, unsupported) in [(Datum::date(-2), true), (Datum::binary([1, 2, 3]), false)] {
            let mut source = timestamps(PrimitiveType::Timestamp, DataFileFormat::Parquet, 0, 17);
            source.low = Some(lower);
            let table = table(
                warehouse.path(),
                PrimitiveType::Timestamp,
                vec![source],
                false,
            )
            .await;
            for avg in [false, true] {
                let error = observe(&connector, &table, TableMetadataProjection::Current, avg)
                    .await
                    .err()
                    .unwrap();
                assert_eq!(
                    error.kind() == ConnectorErrorKind::Unsupported,
                    unsupported,
                    "{error}"
                );
            }
        }
    });
}
