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

//! File selection by the partition values each file was written with.

use novarocks_connector_types::{Bound, ConnectorValue, Domain, Range, ValueSet};

use super::*;
use crate::iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, Datum, SortOrder, TableMetadataBuilder,
    UnboundPartitionSpec,
};

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;

/// Column 1 is `v` of the given type, column 2 is `other`. Each transform of
/// `v` becomes one spec, numbered from 0.
fn metadata(primitive: PrimitiveType, transforms: &[Transform]) -> TableMetadata {
    let schema = Arc::new(schema(primitive));
    // Field ids are left to the table, which numbers every field once.
    let spec = |index: usize, transform| {
        UnboundPartitionSpec::builder()
            .add_partition_field(1, format!("v_part_{index}"), transform)
            .unwrap()
            .build()
    };
    let mut metadata = TableMetadataBuilder::new(
        schema.as_ref().clone(),
        spec(0, transforms[0]),
        SortOrder::unsorted_order(),
        "memory:///table".into(),
        FormatVersion::V3,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    for (index, transform) in transforms.iter().enumerate().skip(1) {
        metadata = metadata
            .into_builder(None)
            .add_partition_spec(spec(index, *transform))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
    }
    metadata
}

fn schema(primitive: PrimitiveType) -> Schema {
    Schema::builder()
        .with_fields([
            Arc::new(NestedField::optional(1, "v", primitive.into())),
            Arc::new(NestedField::optional(
                2,
                "other",
                PrimitiveType::Long.into(),
            )),
        ])
        .build()
        .unwrap()
}

fn promoted(metadata: TableMetadata, primitive: PrimitiveType) -> TableMetadata {
    metadata
        .into_builder(None)
        .add_schema(schema(primitive))
        .unwrap()
        .set_current_schema(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata
}

fn file(name: &str, partition: Option<Datum>) -> DataFileBuilder {
    let mut builder = DataFileBuilder::default();
    builder
        .content(DataContentType::Data)
        .file_path(format!("memory:///table/data/{name}"))
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::from_iter([partition.map(Into::into)]))
        .record_count(2)
        .file_size_in_bytes(100);
    builder
}

fn files(partitions: impl IntoIterator<Item = (&'static str, Datum)>) -> Vec<DataFile> {
    partitions
        .into_iter()
        .map(|(name, partition)| file(name, Some(partition)).build().unwrap())
        .collect()
}

fn buckets() -> Vec<DataFile> {
    (0..16)
        .map(|bucket| {
            file(&format!("bucket-{bucket}"), Some(Datum::int(bucket)))
                .build()
                .unwrap()
        })
        .collect()
}

fn range(low: Bound, high: Bound) -> Domain {
    let kind = low.value().or(high.value()).unwrap().value_type();
    let range = Range::try_new(kind, low, high).unwrap();
    Domain::new(ValueSet::of_ranges(kind, vec![range]).unwrap(), false)
}

fn from(value: ConnectorValue) -> Domain {
    range(Bound::Inclusive(value), Bound::Unbounded)
}

fn before(value: ConnectorValue) -> Domain {
    range(Bound::Unbounded, Bound::Exclusive(value))
}

fn big_ints(values: &[i64]) -> Domain {
    let values = values.iter().copied().map(ConnectorValue::BigInt).collect();
    Domain::new(
        ValueSet::of_values(ConnectorValueType::BigInt, values).unwrap(),
        false,
    )
}

struct Read {
    metadata: TableMetadata,
    manifests: Vec<(i32, Vec<DataFile>)>,
    dynamic: BTreeSet<i32>,
    pinned: Option<IcebergPinnedDataFileSet>,
    /// Replaces the spec recorded for every prepared file.
    spec_override: Option<i32>,
}

impl Read {
    fn new(metadata: TableMetadata, files: Vec<DataFile>) -> Self {
        Self {
            metadata,
            manifests: vec![(0, files)],
            dynamic: BTreeSet::new(),
            pinned: None,
            spec_override: None,
        }
    }

    /// Plan with and without manifest selection and from prepared files. All
    /// of them must keep the same files or report the same error.
    fn plan(&self, domain: Domain) -> Result<Vec<String>, ConnectorError> {
        let (executor, _warehouse, template, _) =
            prepared_source_relation_tests::inventory_fixture();
        let manifests = self
            .manifests
            .iter()
            .map(|(spec, files)| (*spec, files.iter().map(|file| (file.clone(), 7)).collect()))
            .collect();
        let physical = executor.block_on(crate::read_snapshot::tests::table_with_manifests(
            self.metadata.clone(),
            manifests,
            None,
        ));
        let metadata = physical.metadata();
        let schema = metadata.current_schema();
        let name = SchemaTableName::try_new("db", "t").unwrap();
        let boundary = template.for_request_with_pinned_table(
            template.prepared_source_request_context().unwrap(),
            name.clone(),
            IcebergPhysicalTable::new(physical.clone()),
        );
        let handle = pinned_table_handle_with_schema(
            &name,
            metadata,
            Some(77),
            schema.clone(),
            self.pinned.clone(),
        )
        .unwrap();
        let column = |id| IcebergColumnHandle::base_column_of(schema, id).unwrap();
        let constraint = Constraint::of_summary(
            TupleDomain::with_column_domains(BTreeMap::from([(column(1), domain)])).unwrap(),
        );
        let dynamic = self.dynamic.iter().map(|id| column(*id)).collect();
        let names = |planned: Vec<IcebergPlannedDataFile>| {
            planned
                .into_iter()
                .map(|file| file.read_file.path.rsplit('/').next().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        let observed = executor
            .block_on(plan_pinned_snapshot(
                physical.clone(),
                handle.read_domain().unwrap().clone(),
                ObservationSource::Control(None),
                None,
            ))
            .unwrap();
        let mut prepared = observed.files;
        if let Some(spec) = self.spec_override {
            for file in &mut prepared {
                file.partition_spec_id = Some(spec);
            }
        }
        let prepared = boundary
            .planned_files_from_observation(&handle, 77, prepared, &constraint, &dynamic, None)
            .map(names);
        if self.spec_override.is_none() {
            for handle in [handle.clone(), handle.with_static_manifest_pruning()] {
                let ordinary = executor
                    .block_on(boundary.planned_files_runtime(&handle, 77, &constraint, &dynamic))
                    .map(names);
                match (&prepared, &ordinary) {
                    (Ok(prepared), Ok(ordinary)) => assert_eq!(prepared, ordinary),
                    (Err(prepared), Err(ordinary)) => {
                        assert_eq!(prepared.message(), ordinary.message());
                    }
                    _ => panic!("prepared {prepared:?} differs from ordinary {ordinary:?}"),
                }
            }
        }
        prepared
    }

    fn kept(&self, domain: Domain) -> Vec<String> {
        self.plan(domain).unwrap()
    }
}

#[test]
fn buckets_in_one_manifest_are_selected_by_points_only() {
    let mut all = buckets();
    all.push(file("null", None).build().unwrap());
    let mut read = Read::new(metadata(PrimitiveType::Long, &[Transform::Bucket(16)]), all);
    assert_eq!(read.kept(big_ints(&[42])), ["bucket-14"]);
    assert_eq!(
        read.kept(big_ints(&[42, 34, 1001])),
        ["bucket-3", "bucket-14"]
    );
    let around = range(
        Bound::Inclusive(ConnectorValue::BigInt(41)),
        Bound::Inclusive(ConnectorValue::BigInt(43)),
    );
    // A range proves nothing about a hash, except that NULL cannot match.
    assert_eq!(read.kept(around).len(), 16);
    assert_eq!(
        read.kept(Domain::only_null(ConnectorValueType::BigInt)),
        ["null"]
    );
    read.pinned =
        Some(IcebergPinnedDataFileSet::try_new(["memory:///table/data/bucket-3"]).unwrap());
    assert_eq!(read.kept(big_ints(&[42])), ["bucket-3"]);
}

#[test]
fn partition_and_statistics_each_exclude_their_file() {
    let bounded = file("bounds", Some(Datum::int(14)))
        .value_counts(HashMap::from([(1, 2)]))
        .null_value_counts(HashMap::from([(1, 0)]))
        .lower_bounds(HashMap::from([(1, Datum::long(100))]))
        .upper_bounds(HashMap::from([(1, Datum::long(200))]))
        .build()
        .unwrap();
    let mut all = files([("partition", Datum::int(3)), ("kept", Datum::int(14))]);
    all.push(bounded);
    let read = Read::new(metadata(PrimitiveType::Long, &[Transform::Bucket(16)]), all);
    assert_eq!(read.kept(big_ints(&[42])), ["kept"]);
}

#[test]
fn each_file_uses_the_spec_it_was_written_with() {
    let mut read = Read::new(
        metadata(PrimitiveType::Date, &[Transform::Month, Transform::Day]),
        files([("april", Datum::int(675)), ("may", Datum::int(676))]),
    );
    read.manifests.push((
        1,
        files([
            ("may-02", Datum::date(20_575)),
            ("may-03", Datum::date(20_576)),
            ("may-04", Datum::date(20_577)),
            ("may-05", Datum::date(20_578)),
        ]),
    ));
    let days = range(
        Bound::Inclusive(ConnectorValue::Date(20_576)),
        Bound::Exclusive(ConnectorValue::Date(20_578)),
    );
    assert_eq!(read.kept(days), ["may", "may-03", "may-04"]);
}

#[test]
fn extreme_partition_values_keep_their_matching_files() {
    let old_month = Read::new(
        metadata(PrimitiveType::Date, &[Transform::Month]),
        files([("extreme", Datum::int(0)), ("other", Datum::int(1))]),
    );
    assert_eq!(old_month.kept(before(ConnectorValue::Date(0))), ["extreme"]);
    let truncate = Read::new(
        metadata(PrimitiveType::Int, &[Transform::Truncate(10)]),
        files([
            ("extreme", Datum::int(2_147_483_646)),
            ("other", Datum::int(200)),
        ]),
    );
    assert_eq!(
        truncate.kept(before(ConnectorValue::Integer(100))),
        ["extreme"]
    );
    let widened = Read::new(
        promoted(
            metadata(PrimitiveType::Int, &[Transform::Truncate(1_500_000_000)]),
            PrimitiveType::Long,
        ),
        files([
            ("extreme", Datum::long(1_294_967_296_i64)),
            ("other", Datum::long(3_000_000_000_i64)),
        ]),
    );
    assert_eq!(widened.kept(big_ints(&[1_000_000_000])), ["extreme"]);
    for (transform, extreme, other, low) in [
        (Transform::Hour, Datum::int(i32::MIN), Datum::int(-100), 0),
        (Transform::Hour, Datum::int(-25), Datum::int(-26), -DAY),
        (Transform::Day, Datum::date(-2), Datum::date(-3), -DAY),
    ] {
        let read = Read::new(
            metadata(PrimitiveType::Timestamp, &[transform]),
            files([("extreme", extreme), ("other", other)]),
        );
        assert_eq!(
            read.kept(from(ConnectorValue::TimestampMicros(low))),
            ["extreme"]
        );
    }
}

#[test]
fn count_conflicts_are_reported_before_partitions_and_skipped_after_them() {
    let conflicting = |column, bucket| {
        let mut read = Read::new(
            metadata(PrimitiveType::Long, &[Transform::Bucket(16)]),
            vec![
                file("conflict", Some(Datum::int(bucket)))
                    .value_counts(HashMap::from([(column, 3)]))
                    .build()
                    .unwrap(),
                // Keeps the manifest a candidate in every case.
                file("kept", Some(Datum::int(14))).build().unwrap(),
                file("low", Some(Datum::int(0))).build().unwrap(),
            ],
        );
        read.dynamic.insert(2);
        read.plan(big_ints(&[42]))
    };
    for (column, bucket) in [(1, 3), (1, 14), (2, 14)] {
        let error = conflicting(column, bucket).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
        assert!(error.message().contains(&format!("field id {column}")));
    }
    assert_eq!(conflicting(2, 3).unwrap(), ["kept"]);
}

#[test]
fn a_missing_spec_keeps_its_original_error() {
    let mut read = Read::new(
        metadata(PrimitiveType::Long, &[Transform::Bucket(16)]),
        buckets(),
    );
    read.spec_override = Some(99);
    let restricted = read.plan(big_ints(&[42])).unwrap_err();
    let unrestricted = read
        .plan(Domain::all(ConnectorValueType::BigInt))
        .unwrap_err();
    assert_eq!(restricted.message(), unrestricted.message());
    assert!(restricted.message().contains("99"));
}
