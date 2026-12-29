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

use std::collections::BTreeMap;
use std::sync::Arc;

use novarocks_connector_types::{Bound, ConnectorValue, ConnectorValueType, Domain, ValueSet};

use crate::iceberg::spec::{Datum, NestedField, SortOrder, TableMetadataBuilder};

use super::*;

fn schema(columns: &[(&str, PrimitiveType)]) -> Schema {
    Schema::builder()
        .with_fields(columns.iter().enumerate().map(|(index, (name, ty))| {
            Arc::new(NestedField::optional(
                index as i32 + 1,
                *name,
                Type::Primitive(ty.clone()),
            ))
        }))
        .build()
        .unwrap()
}

fn metadata(
    columns: &[(&str, PrimitiveType)],
    partitions: &[(&str, &str, Transform)],
) -> TableMetadata {
    let schema = Arc::new(schema(columns));
    let mut builder = PartitionSpec::builder(schema.clone()).with_spec_id(0);
    for (source, name, transform) in partitions {
        builder = builder
            .add_partition_field(*source, *name, *transform)
            .unwrap();
    }
    let spec = builder.build().unwrap();
    TableMetadataBuilder::new(
        schema.as_ref().clone(),
        spec.into_unbound(),
        SortOrder::unsorted_order(),
        "memory:///table".into(),
        FormatVersion::V3,
        Default::default(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

fn manifest(spec_id: i32, partitions: Vec<FieldSummary>) -> ManifestFile {
    ManifestFile {
        manifest_path: format!("memory:///data-{spec_id}.avro"),
        manifest_length: 100,
        partition_spec_id: spec_id,
        content: ManifestContentType::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 10,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: Some(partitions),
        key_metadata: None,
        first_row_id: Some(0),
    }
}

fn singleton(value: Datum) -> FieldSummary {
    span(value.clone(), value)
}

fn span(low: Datum, high: Datum) -> FieldSummary {
    FieldSummary {
        contains_null: false,
        contains_nan: Some(false),
        lower_bound: Some(low.to_bytes().unwrap()),
        upper_bound: Some(high.to_bytes().unwrap()),
    }
}

fn predicate(schema: &Schema, columns: [(i32, Domain); 1]) -> TupleDomain<IcebergColumnHandle> {
    predicates(schema, columns)
}

fn predicates(
    schema: &Schema,
    columns: impl IntoIterator<Item = (i32, Domain)>,
) -> TupleDomain<IcebergColumnHandle> {
    TupleDomain::with_column_domains(
        columns
            .into_iter()
            .map(|(field, domain)| {
                (
                    IcebergColumnHandle::base_column_of(schema, field).unwrap(),
                    domain,
                )
            })
            .collect::<BTreeMap<_, _>>(),
    )
    .unwrap()
}

fn points(values: Vec<ConnectorValue>) -> Domain {
    Domain::new(
        ValueSet::of_values(values[0].value_type(), values).unwrap(),
        false,
    )
}

fn ranges(
    ty: ConnectorValueType,
    ranges: impl IntoIterator<Item = (Bound, Bound)>,
    nulls: bool,
) -> Domain {
    let ranges = ranges
        .into_iter()
        .map(|(low, high)| Range::try_new(ty, low, high).unwrap())
        .collect();
    Domain::new(ValueSet::of_ranges(ty, ranges).unwrap(), nulls)
}

struct Selector<'a> {
    metadata: &'a TableMetadata,
    schema: &'a Schema,
    projections: PartitionProjections,
    /// Each load stands for one parse of the spec and of its partition type.
    loads: usize,
}

impl<'a> Selector<'a> {
    fn new(
        metadata: &'a TableMetadata,
        schema: &'a Schema,
        predicate: &TupleDomain<IcebergColumnHandle>,
    ) -> Self {
        Self {
            metadata,
            schema,
            projections: PartitionProjections::new(
                Arc::new(schema.clone()),
                metadata.format_version(),
                Arc::new(predicate.clone()),
                ScanBacking::new(None),
            ),
            loads: 0,
        }
    }
}

async fn selected(
    selector: &mut Selector<'_>,
    spec: &PartitionSpec,
    manifest: &ManifestFile,
) -> bool {
    let Selector {
        metadata,
        schema,
        projections,
        loads,
    } = selector;
    projections
        .manifest_may_match(
            metadata,
            manifest,
            || {
                *loads += 1;
                Ok::<_, ()>((spec.clone(), spec.partition_type(schema).unwrap()))
            },
            || Ok(()),
            |_| (),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn same_spec_wide_truncate_admits_old_int_and_new_long_writers() {
    let original = metadata(
        &[("x", PrimitiveType::Int)],
        &[("x", "short", Transform::Truncate(1_500_000_000))],
    );
    let metadata = original
        .clone()
        .into_builder(None)
        .add_schema(schema(&[("x", PrimitiveType::Long)]))
        .unwrap()
        .set_current_schema(TableMetadataBuilder::LAST_ADDED)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let spec = metadata.default_partition_spec();
    // These are independently authored Java 1.12.0 partition values.
    let old = manifest(spec.spec_id(), vec![singleton(Datum::int(1_294_967_296))]);
    let new = manifest(spec.spec_id(), vec![singleton(Datum::long(0))]);
    let other = manifest(spec.spec_id(), vec![singleton(Datum::long(1_500_000_000))]);
    for query in [
        points(vec![ConnectorValue::BigInt(1_000_000_000)]),
        points(vec![
            ConnectorValue::BigInt(1_000_000_000),
            ConnectorValue::BigInt(7),
        ]),
    ] {
        let predicate = predicate(metadata.current_schema(), [(1, query)]);
        let mut selector = Selector::new(&metadata, metadata.current_schema(), &predicate);
        assert!(selected(&mut selector, spec, &old).await);
        assert!(selected(&mut selector, spec, &new).await);
        assert!(!selected(&mut selector, spec, &other).await);
    }
    let predicate = predicate(
        original.current_schema(),
        [(1, points(vec![ConnectorValue::Integer(1_000_000_000)]))],
    );
    let mut selector = Selector::new(&original, original.current_schema(), &predicate);
    assert!(selected(&mut selector, original.default_partition_spec(), &old).await);
}

#[tokio::test]
async fn truncate_range_keeps_a_matching_wrapped_int_and_projects_safe_open_ranges() {
    let metadata = metadata(
        &[("x", PrimitiveType::Int)],
        &[("x", "decade", Transform::Truncate(10))],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let wrapped = manifest(spec.spec_id(), vec![singleton(Datum::int(2_147_483_646))]);
    let later = manifest(spec.spec_id(), vec![singleton(Datum::int(120))]);
    let matches_min = ranges(
        ConnectorValueType::Integer,
        [(
            Bound::Unbounded,
            Bound::Exclusive(ConnectorValue::Integer(100)),
        )],
        false,
    );
    assert!(
        matches_min
            .values()
            .contains_value(&ConnectorValue::Integer(i32::MIN))
            .unwrap()
    );
    assert!(
        !matches_min
            .values()
            .contains_value(&ConnectorValue::Integer(120))
            .unwrap()
    );
    for domain in [
        matches_min,
        points(vec![ConnectorValue::Integer(i32::MIN)]),
        points(vec![
            ConnectorValue::Integer(i32::MIN),
            ConnectorValue::Integer(7),
        ]),
    ] {
        let frozen = predicate(schema, [(1, domain)]);
        let mut selector = Selector::new(&metadata, schema, &frozen);
        assert!(selected(&mut selector, spec, &wrapped).await);
        assert!(!selected(&mut selector, spec, &later).await);
    }
    let safe = ranges(
        ConnectorValueType::Integer,
        [(
            Bound::Inclusive(ConnectorValue::Integer(7)),
            Bound::Exclusive(ConnectorValue::Integer(100)),
        )],
        false,
    );
    let frozen = predicate(schema, [(1, safe)]);
    let mut selector = Selector::new(&metadata, schema, &frozen);
    assert!(
        selected(
            &mut selector,
            spec,
            &manifest(spec.spec_id(), vec![singleton(Datum::int(0))])
        )
        .await
    );
    assert!(!selected(&mut selector, spec, &later).await);
}

#[tokio::test]
async fn an_hour_range_proves_the_entire_microsecond_or_nanosecond_span() {
    for (source, ty, epoch, include_wrapped) in [
        (
            PrimitiveType::Timestamp,
            ConnectorValueType::TimestampMicros,
            ConnectorValue::TimestampMicros(0),
            true,
        ),
        (
            PrimitiveType::TimestampNs,
            ConnectorValueType::TimestampNanos,
            ConnectorValue::TimestampNanos(0),
            false,
        ),
    ] {
        let metadata = metadata(&[("ts", source)], &[("ts", "h", Transform::Hour)]);
        let schema = metadata.current_schema();
        let spec = metadata.default_partition_spec();
        let domain = ranges(ty, [(Bound::Inclusive(epoch), Bound::Unbounded)], false);
        let frozen = predicate(schema, [(1, domain)]);
        let mut selector = Selector::new(&metadata, schema, &frozen);
        // 7730941132800000000 microseconds has logical hour 2^31.
        let wrapped = manifest(spec.spec_id(), vec![singleton(Datum::int(i32::MIN))]);
        let ordinary = manifest(spec.spec_id(), vec![singleton(Datum::int(24))]);
        assert!(selected(&mut selector, spec, &wrapped).await);
        assert!(selected(&mut selector, spec, &ordinary).await);
        let earlier = manifest(spec.spec_id(), vec![singleton(Datum::int(-2))]);
        assert!(selected(&mut selector, spec, &earlier).await);
        let projection = selector.projections.loaded(spec.spec_id()).unwrap();
        for (hour, kept) in [(i32::MIN, include_wrapped), (24, true), (-2, false)] {
            let values = Struct::from_iter([Some(Datum::int(hour).into())]);
            assert_eq!(
                projection
                    .file_may_match(Some(&values), DataFileFormat::Parquet)
                    .unwrap(),
                kept
            );
            assert!(
                projection
                    .file_may_match(Some(&values), DataFileFormat::Orc)
                    .unwrap()
            );
        }
    }
}

#[tokio::test]
async fn historical_field_ordinals_preserve_the_standard_and_legacy_negative_day() {
    let metadata = metadata(
        &[("ts", PrimitiveType::Timestamp), ("p", PrimitiveType::Int)],
        &[
            ("p", "p_key", Transform::Identity),
            ("ts", "by_month", Transform::Month),
        ],
    );
    let by_day = PartitionSpec::builder(metadata.current_schema().clone())
        .with_spec_id(1)
        .add_partition_field("ts", "by_day", Transform::Day)
        .unwrap()
        .add_partition_field("p", "p_key", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let metadata = metadata
        .into_builder(None)
        .add_partition_spec(by_day.into_unbound())
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let schema = metadata.current_schema();
    let old = metadata.partition_spec_by_id(0).unwrap();
    let new = metadata.partition_spec_by_id(1).unwrap();
    let datum = ConnectorValue::TimestampMicros(-86_400_500_000);
    let frozen = predicates(
        schema,
        [
            (1, points(vec![datum])),
            (2, points(vec![ConnectorValue::Integer(7)])),
        ],
    );
    let mut selector = Selector::new(&metadata, schema, &frozen);
    assert!(
        selected(
            &mut selector,
            old,
            &manifest(0, vec![singleton(Datum::int(7)), singleton(Datum::int(-1))])
        )
        .await
    );
    assert!(
        selected(
            &mut selector,
            old,
            &manifest(0, vec![singleton(Datum::int(7)), singleton(Datum::int(1))])
        )
        .await
    );
    for possible in [-2, -1] {
        assert!(
            selected(
                &mut selector,
                new,
                &manifest(
                    1,
                    vec![singleton(Datum::date(possible)), singleton(Datum::int(7))]
                )
            )
            .await
        );
    }
    assert!(
        selected(
            &mut selector,
            new,
            &manifest(1, vec![singleton(Datum::date(2)), singleton(Datum::int(7))])
        )
        .await
    );

    assert!(
        !selected(
            &mut selector,
            old,
            &manifest(0, vec![singleton(Datum::int(9)), singleton(Datum::int(-1))])
        )
        .await
    );
    let previous = selector.projections.loaded(0).unwrap();
    let later = selector.projections.loaded(1).unwrap();
    let month = Struct::from_iter([Some(Datum::int(7).into()), Some(Datum::int(1).into())]);
    let day = Struct::from_iter([Some(Datum::date(2).into()), Some(Datum::int(7).into())]);
    for (projection, partition) in [(previous, month), (later, day)] {
        assert!(
            !projection
                .file_may_match(Some(&partition), DataFileFormat::Parquet)
                .unwrap()
        );
        assert!(
            projection
                .file_may_match(Some(&partition), DataFileFormat::Orc)
                .unwrap()
        );
    }
}

#[tokio::test]
async fn null_and_disjoint_alternatives_use_all_transforms_of_the_same_source() {
    let metadata = metadata(
        &[("x", PrimitiveType::Int), ("unknown", PrimitiveType::Uuid)],
        &[
            ("x", "decade", Transform::Truncate(10)),
            ("x", "x_copy", Transform::Identity),
            ("unknown", "unknown_copy", Transform::Identity),
        ],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let union = ranges(
        ConnectorValueType::Integer,
        [
            (
                Bound::Exclusive(ConnectorValue::Integer(0)),
                Bound::Exclusive(ConnectorValue::Integer(4)),
            ),
            (
                Bound::Inclusive(ConnectorValue::Integer(50)),
                Bound::Inclusive(ConnectorValue::Integer(60)),
            ),
        ],
        true,
    );
    let uuid = points(vec![ConnectorValue::Uuid([0; 16])]);
    let frozen = predicates(schema, [(1, union), (2, uuid)]);
    let mut selector = Selector::new(&metadata, schema, &frozen);
    let summary = |covers_null| {
        let mut identity = singleton(Datum::int(9));
        identity.contains_null = covers_null;
        let mut decade = singleton(Datum::int(0));
        decade.contains_null = covers_null;
        manifest(
            spec.spec_id(),
            vec![
                decade,
                identity,
                singleton(Datum::uuid(uuid::Uuid::from_bytes([0xff; 16]))),
            ],
        )
    };
    assert!(!selected(&mut selector, spec, &summary(false)).await);
    assert!(selected(&mut selector, spec, &summary(true)).await);
}

#[tokio::test]
async fn optional_decimal_bounds_and_unproved_uuid_order_never_exclude() {
    let metadata = metadata(
        &[
            (
                "amount",
                PrimitiveType::Decimal {
                    precision: 3,
                    scale: 0,
                },
            ),
            ("id", PrimitiveType::Uuid),
        ],
        &[
            ("amount", "amount_copy", Transform::Identity),
            ("id", "id_copy", Transform::Identity),
        ],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let mut id = [0; 16];
    id[8] = 0x80;
    let frozen = predicates(
        schema,
        [
            (
                1,
                points(vec![ConnectorValue::try_decimal(5, 3, 0).unwrap()]),
            ),
            (2, points(vec![ConnectorValue::Uuid(id)])),
        ],
    );
    let mut selector = Selector::new(&metadata, schema, &frozen);
    let uuid_summary = singleton(Datum::uuid(uuid::Uuid::from_bytes([0x40; 16])));
    for invalid in [vec![], vec![0x03, 0xe8]] {
        let decimal = FieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: Some(invalid.clone().into()),
            upper_bound: Some(invalid.into()),
        };
        assert!(
            selected(
                &mut selector,
                spec,
                &manifest(spec.spec_id(), vec![decimal, uuid_summary.clone()])
            )
            .await
        );
    }
    let mut missing = FieldSummary {
        contains_null: true,
        contains_nan: None,
        lower_bound: Some(vec![6].into()),
        upper_bound: None,
    };
    assert!(
        selected(
            &mut selector,
            spec,
            &manifest(spec.spec_id(), vec![missing.clone(), uuid_summary.clone()])
        )
        .await
    );
    missing.upper_bound = Some(vec![6].into());
    assert!(
        !selected(
            &mut selector,
            spec,
            &manifest(spec.spec_id(), vec![missing, uuid_summary])
        )
        .await
    );
}

#[tokio::test]
async fn floating_bounds_compare_signed_zero_without_claiming_order_for_possible_nan() {
    let metadata = metadata(
        &[("x", PrimitiveType::Double)],
        &[("x", "x_copy", Transform::Identity)],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let frozen = predicate(schema, [(1, points(vec![ConnectorValue::Double(0.0)]))]);
    let mut selector = Selector::new(&metadata, schema, &frozen);
    let summary = singleton(Datum::double(-0.0));
    assert!(
        selected(
            &mut selector,
            spec,
            &manifest(spec.spec_id(), vec![summary])
        )
        .await
    );
    let frozen = predicate(
        schema,
        [(
            1,
            ranges(
                ConnectorValueType::Double,
                [(
                    Bound::Exclusive(ConnectorValue::Double(1.0)),
                    Bound::Unbounded,
                )],
                false,
            ),
        )],
    );
    let mut selector = Selector::new(&metadata, schema, &frozen);
    let mut summary = singleton(Datum::double(0.0));
    assert!(
        !selected(
            &mut selector,
            spec,
            &manifest(spec.spec_id(), vec![summary.clone()])
        )
        .await
    );
    for possible in [Some(true), None] {
        summary.contains_nan = possible;
        assert!(
            selected(
                &mut selector,
                spec,
                &manifest(spec.spec_id(), vec![summary.clone()])
            )
            .await
        );
    }
}

#[tokio::test]
async fn bucket_only_uses_proven_points_and_delete_descriptors_are_always_kept() {
    let metadata = metadata(
        &[("x", PrimitiveType::Int)],
        &[("x", "b", Transform::Bucket(16))],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    // Iceberg's published hash test vector: bucket[16](34) is 3.
    let alternate = manifest(spec.spec_id(), vec![singleton(Datum::int(7))]);
    let frozen = predicate(schema, [(1, points(vec![ConnectorValue::Integer(34)]))]);
    let mut selector = Selector::new(&metadata, schema, &frozen);
    assert!(
        selected(
            &mut selector,
            spec,
            &manifest(spec.spec_id(), vec![singleton(Datum::int(3))])
        )
        .await
    );
    assert!(!selected(&mut selector, spec, &alternate).await);
    let mut delete = alternate.clone();
    delete.content = ManifestContentType::Deletes;
    assert!(selected(&mut selector, spec, &delete).await);
    let frozen = predicate(
        schema,
        [(
            1,
            ranges(
                ConnectorValueType::Integer,
                [(
                    Bound::Inclusive(ConnectorValue::Integer(33)),
                    Bound::Inclusive(ConnectorValue::Integer(35)),
                )],
                false,
            ),
        )],
    );
    let mut selector = Selector::new(&metadata, schema, &frozen);
    assert!(selected(&mut selector, spec, &alternate).await);
}

#[tokio::test]
async fn each_spec_is_projected_once_and_keeps_its_own_values() {
    let by_day = metadata(
        &[("ts", PrimitiveType::Timestamp)],
        &[("ts", "by_month", Transform::Month)],
    );
    let spec = PartitionSpec::builder(by_day.current_schema().clone())
        .with_spec_id(1)
        .add_partition_field("ts", "by_day", Transform::Day)
        .unwrap()
        .build()
        .unwrap();
    let metadata = by_day
        .into_builder(None)
        .add_partition_spec(spec.into_unbound())
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let schema = metadata.current_schema();
    // 2026-05-03 is day 20576 and lies in month 676.
    let frozen = predicate(
        schema,
        [(
            1,
            points(vec![ConnectorValue::TimestampMicros(
                20_576 * 86_400_000_000,
            )]),
        )],
    );
    let mut selector = Selector::new(&metadata, schema, &frozen);
    for _ in 0..3 {
        for (id, value, expected) in [
            (0, Datum::int(676), true),
            (1, Datum::date(20_576), true),
            (0, Datum::int(675), false),
            (1, Datum::date(20_575), false),
        ] {
            let spec = metadata.partition_spec_by_id(id).unwrap();
            let manifest = manifest(id, vec![singleton(value.clone())]);
            assert!(selected(&mut selector, spec, &manifest).await);
            let partition = Struct::from_iter([Some(value.into())]);
            assert_eq!(
                selector
                    .projections
                    .loaded(id)
                    .unwrap()
                    .file_may_match(Some(&partition), DataFileFormat::Parquet)
                    .unwrap(),
                expected
            );
        }
    }
    assert_eq!(selector.loads, 2);
}

#[tokio::test]
async fn a_cancelled_selection_does_not_test_the_next_manifest() {
    let metadata = metadata(
        &[("x", PrimitiveType::Int)],
        &[("x", "x_copy", Transform::Identity)],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let frozen = predicate(schema, [(1, points(vec![ConnectorValue::Integer(7)]))]);
    let mut selector = Selector::new(&metadata, schema, &frozen);
    let candidate = manifest(spec.spec_id(), vec![singleton(Datum::int(7))]);
    assert!(selected(&mut selector, spec, &candidate).await);
    let result = selector
        .projections
        .manifest_may_match(
            &metadata,
            &candidate,
            || panic!("the spec was already projected"),
            || Err("original cancellation"),
            |_| "unexpected projection failure",
        )
        .await;
    assert_eq!(result, Err("original cancellation"));
}

#[tokio::test]
async fn selection_yields_across_manifests() {
    let metadata = metadata(
        &[("x", PrimitiveType::Int)],
        &[("x", "x_copy", Transform::Identity)],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let frozen = predicate(schema, [(1, points(vec![ConnectorValue::Integer(7)]))]);
    let mut selector = Selector::new(&metadata, schema, &frozen);
    let candidate = manifest(spec.spec_id(), vec![singleton(Datum::int(8))]);
    let mut selection = std::pin::pin!(async {
        for _ in 0..PartitionProjections::STEPS_PER_POLL {
            assert!(!selected(&mut selector, spec, &candidate).await);
        }
    });
    assert!(futures::poll!(selection.as_mut()).is_pending());
    selection.await;
}

#[tokio::test]
async fn files_reuse_the_projection_of_their_manifest() {
    let metadata = metadata(
        &[("x", PrimitiveType::Int)],
        &[("x", "decade", Transform::Truncate(10))],
    );
    let schema = metadata.current_schema();
    let spec = metadata.default_partition_spec();
    let predicate = predicate(schema, [(1, points(vec![ConnectorValue::Integer(12)]))]);
    let mut selector = Selector::new(&metadata, schema, &predicate);
    let manifest = manifest(spec.spec_id(), vec![span(Datum::int(0), Datum::int(20))]);
    assert!(selected(&mut selector, spec, &manifest).await);
    for (value, kept) in [(0, false), (10, true), (20, false)] {
        let projection = selector
            .projections
            .for_files(spec.spec_id(), || panic!("the spec was already resolved"))
            .unwrap();
        let partition = Struct::from_iter([Some(Datum::int(value).into())]);
        assert_eq!(
            projection
                .file_may_match(Some(&partition), DataFileFormat::Parquet)
                .unwrap(),
            kept
        );
        assert!(
            projection
                .file_may_match(None, DataFileFormat::Parquet)
                .unwrap()
        );
        assert!(
            projection
                .file_may_match(Some(&Struct::empty()), DataFileFormat::Parquet)
                .unwrap()
        );
    }
    assert_eq!(selector.loads, 1);
}
