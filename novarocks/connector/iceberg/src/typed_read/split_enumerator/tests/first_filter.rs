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

//! The partition values of a file are tested with the filter of the first
//! batch. A filter that arrives later sees only the statistics of the file.

use super::*;
use crate::iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Transform};
use novarocks_connector_types::{Bound, Range};

const DAY: i64 = 86_400_000_000;

fn events() -> (Schema, PartitionSpec) {
    let schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "at",
                Type::Primitive(PrimitiveType::Timestamptz),
            )),
        ])
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(Arc::new(schema.clone()))
        .with_spec_id(7)
        .add_partition_field("at", "at_day", Transform::Day)
        .unwrap()
        .add_partition_field("id", "id_bucket", Transform::Bucket(4))
        .unwrap()
        .build()
        .unwrap();
    (schema, spec)
}

fn file(path: &str, day: i32, bucket: i32) -> IcebergPlannedDataFile {
    let (schema, spec) = events();
    let values = Struct::from_iter([
        Some(IcebergLiteral::date(day)),
        Some(IcebergLiteral::int(bucket)),
    ]);
    planned(read_partitioned_file(path, 100, 10, &schema, &spec, values))
}

fn open(files: Vec<IcebergPlannedDataFile>) -> IcebergSplitEnumerator {
    let (schema, spec) = events();
    let handle = IcebergTableHandle::try_new(table_handle_params(&schema, Some(&spec))).unwrap();
    split_source_for(&handle, files)
}

fn on(field: i32, domain: Domain) -> TupleDomain<IcebergColumnHandle> {
    let column = IcebergColumnHandle::base_column_of(&events().0, field).unwrap();
    TupleDomain::with_column_domains(BTreeMap::from([(column, domain)])).unwrap()
}

/// The SQL value a dynamic filter carries for an instant.
fn instant(micros: i64) -> ConnectorValue {
    let data_type = crate::temporal::declaration(&PrimitiveType::Timestamptz).unwrap();
    ConnectorValue::Temporal {
        data_type,
        value: crate::temporal::from_storage(data_type, micros).unwrap(),
    }
}

fn at(micros: i64) -> DynamicFilterSnapshot<IcebergColumnHandle> {
    let domain = Domain::single_value(instant(micros)).unwrap();
    DynamicFilterSnapshot::new(on(2, domain), false)
}

fn paths(
    source: &mut IcebergSplitEnumerator,
    filter: &DynamicFilterSnapshot<IcebergColumnHandle>,
) -> Vec<String> {
    let batch = source.next_batch(16, filter).unwrap();
    assert!(batch.no_more_splits());
    batch
        .splits()
        .iter()
        .map(|split| split.path().to_owned())
        .collect()
}

#[test]
fn the_first_filter_leaves_out_files_by_their_transformed_partition() {
    let mut source = open(vec![
        file("day-0", 0, 0),
        file("day-1", 1, 0),
        file("day-2", 2, 0),
    ]);
    assert_eq!(paths(&mut source, &at(DAY + 5)), ["day-1"]);
    let profile = source.profile_snapshot();
    assert_eq!((profile.files_considered, profile.files_pruned), (3, 2));

    let bucket = crate::iceberg::transform::create_transform_function(&Transform::Bucket(4))
        .unwrap()
        .transform_literal(&Datum::long(42))
        .unwrap()
        .unwrap();
    let crate::iceberg::spec::PrimitiveLiteral::Int(bucket) = bucket.literal() else {
        panic!("a bucket is an int")
    };
    let mut source = open((0..4).map(|n| file(&n.to_string(), 0, n)).collect());
    let id = Domain::single_value(ConnectorValue::BigInt(42)).unwrap();
    assert_eq!(
        paths(&mut source, &DynamicFilterSnapshot::new(on(1, id), true)),
        [bucket.to_string()]
    );
}

#[test]
fn a_later_filter_is_compared_with_file_statistics_only() {
    let stored = |low, high| {
        let bound = |day: i64| Bound::Inclusive(ConnectorValue::TimestampTzMicros(day * DAY));
        let ty = ConnectorValueType::TimestampTzMicros;
        let range = Range::try_new(ty, bound(low), bound(high)).unwrap();
        on(
            2,
            Domain::new(ValueSet::of_ranges(ty, vec![range]).unwrap(), false),
        )
    };
    let unknown = file("unknown", 1, 0);
    let mut excluded = file("excluded", 1, 0);
    excluded.file_statistics_domain = stored(1, 2);
    let mut kept = file("kept", 2, 0);
    kept.file_statistics_domain = stored(2, 3);

    let mut source = open(vec![file("first", 0, 0), unknown, excluded, kept]);
    let first = source
        .next_batch(1, &DynamicFilterSnapshot::all_complete())
        .unwrap();
    assert_eq!(first.splits()[0].path(), "first");
    // The day of the file without statistics could rule it out as well.
    assert_eq!(paths(&mut source, &at(2 * DAY + 5)), ["unknown", "kept"]);
    assert_eq!(source.profile_snapshot().files_pruned, 1);
}
