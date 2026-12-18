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

//! Observe the borrowed facts before projecting them for a split. The
//! projection deliberately loses evidence that cannot be transported.

use super::*;
use crate::iceberg::spec::DataFileFormat;
use crate::iceberg::spec::NestedField;
use crate::typed_read::IcebergTableHandleParams;
use novarocks_connector_api::connector::read_stack::SchemaTableName;
use novarocks_connector_types::{ConnectorErrorKind, ConnectorValue};
use std::collections::HashMap;
use std::sync::Arc;

pub(in crate::typed_boundary) fn facts_for_int_bounds(
    lower: i32,
    upper: i32,
) -> DataFileManifestFacts {
    DataFileManifestFacts {
        file_format: DataFileFormat::Parquet,
        split_offsets: Vec::new(),
        key_metadata: Vec::new(),
        value_counts: HashMap::from([(1, 10)]),
        null_value_counts: HashMap::from([(1, 0)]),
        nan_value_counts: HashMap::new(),
        lower_bounds: HashMap::from([(1, Datum::int(lower))]),
        upper_bounds: HashMap::from([(1, Datum::int(upper))]),
    }
}

fn projection(
    primitive: &PrimitiveType,
    manifest: &DataFileManifestFacts,
) -> Result<Domain, ConnectorError> {
    ColumnFacts::from_manifest(1, primitive, Some(10), manifest)?
        .dynamic_projection(connector_value_type(primitive).unwrap())
}

#[test]
fn manifest_metric_reconstructs_a_non_null_current_schema_range() {
    let domain =
        projection(&PrimitiveType::Int, &facts_for_int_bounds(10, 20)).expect("valid metrics");
    assert!(!domain.null_allowed());
    assert_eq!(
        domain.values().ranges(),
        &[Range::try_new(
            ConnectorValueType::Integer,
            Bound::Inclusive(ConnectorValue::Integer(10)),
            Bound::Inclusive(ConnectorValue::Integer(20)),
        )
        .expect("range")]
    );
}

#[test]
fn contradictory_manifest_bounds_fail_the_query() {
    let error = projection(&PrimitiveType::Int, &facts_for_int_bounds(20, 10))
        .expect_err("inverted bounds are corruption");
    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
}

#[test]
fn nan_risk_precludes_range_proofs() {
    let mut metrics = facts_for_int_bounds(10, 20);
    metrics.nan_value_counts.insert(1, 1);
    assert!(
        projection(&PrimitiveType::Int, &metrics)
            .unwrap()
            .values()
            .is_all()
    );
    metrics.lower_bounds.insert(1, Datum::float(10.0_f32));
    metrics.upper_bounds.insert(1, Datum::float(20.0_f32));
    for nans in [Some(1), None, Some(0)] {
        metrics.nan_value_counts = nans.into_iter().map(|n| (1, n)).collect();
        let domain = projection(&PrimitiveType::Double, &metrics).unwrap();
        assert!(!domain.null_allowed());
        assert_eq!(
            domain
                .values()
                .contains_value(&ConnectorValue::Double(9.0))
                .unwrap(),
            nans != Some(0)
        );
    }
}

#[test]
fn a_missing_upper_bound_keeps_the_lower_bound_and_independent_null_evidence() {
    let mut metrics = facts_for_int_bounds(10, 20);
    metrics.upper_bounds.clear();
    for nulls in [Some(0), None] {
        metrics.null_value_counts = nulls.into_iter().map(|n| (1, n)).collect();
        let domain = projection(&PrimitiveType::Int, &metrics).unwrap();
        assert_eq!(domain.null_allowed(), nulls.is_none());
        let range = &domain.values().ranges()[0];
        assert_eq!(range.low(), &Bound::Inclusive(ConnectorValue::Integer(10)));
        assert_eq!(range.high(), &Bound::Unbounded);
    }
}

#[test]
fn counts_are_independent_of_bounds_and_zero_is_not_all_null() {
    let mut metrics = facts_for_int_bounds(10, 20);
    metrics.null_value_counts.clear();
    assert!(
        projection(&PrimitiveType::Int, &metrics)
            .unwrap()
            .null_allowed()
    );
    metrics.upper_bounds.clear();
    metrics.lower_bounds.clear();
    for (values, nulls, expected) in [
        (
            Some(10),
            Some(10),
            Domain::only_null(ConnectorValueType::Integer),
        ),
        (None, Some(0), Domain::not_null(ConnectorValueType::Integer)),
        (
            Some(0),
            Some(0),
            Domain::not_null(ConnectorValueType::Integer),
        ),
        (None, Some(2), Domain::all(ConnectorValueType::Integer)),
        (Some(10), None, Domain::all(ConnectorValueType::Integer)),
    ] {
        metrics.value_counts = values.into_iter().map(|n| (1, n)).collect();
        metrics.null_value_counts = nulls.into_iter().map(|n| (1, n)).collect();
        assert_eq!(projection(&PrimitiveType::Int, &metrics).unwrap(), expected);
    }
}

#[test]
fn invalid_counts_are_checked_before_using_bounds_or_skipping_empty_files() {
    let mut metrics = facts_for_int_bounds(10, 20);
    for (rows, values, nulls, nans) in [
        (Some(0), 1, 0, 0),
        (Some(10), 11, 0, 0),
        (None, 10, 11, 0),
        (None, 10, 0, 11),
        (None, 10, 5, 6),
        (None, u64::MAX, u64::MAX, 1),
    ] {
        metrics.value_counts.insert(1, values);
        metrics.null_value_counts.insert(1, nulls);
        metrics.nan_value_counts.insert(1, nans);
        let error = ColumnFacts::from_manifest(1, &PrimitiveType::Int, rows, &metrics).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    }
}

#[test]
fn signed_int_promotion_and_incompatible_sides_are_independent() {
    let mut metrics = facts_for_int_bounds(-1, 10);
    metrics.upper_bounds.insert(1, Datum::date(10));
    let domain = projection(&PrimitiveType::Long, &metrics).unwrap();
    let range = &domain.values().ranges()[0];
    assert_eq!(range.low(), &Bound::Inclusive(ConnectorValue::BigInt(-1)));
    assert_eq!(range.high(), &Bound::Unbounded);
    let domain = projection(&PrimitiveType::Date, &metrics).unwrap();
    let range = &domain.values().ranges()[0];
    assert_eq!(range.low(), &Bound::Unbounded);
    assert_eq!(range.high(), &Bound::Inclusive(ConnectorValue::Date(10)));
}

#[test]
fn epoch_bounds_require_the_original_unit_and_zone() {
    use PrimitiveType as P;
    let endpoints = [
        (
            P::Time,
            Datum::time_micros(1).unwrap(),
            ConnectorValue::TimeMicros(1),
        ),
        (
            P::Timestamp,
            Datum::timestamp_micros(-1),
            ConnectorValue::TimestampMicros(-1),
        ),
        (
            P::TimestampNs,
            Datum::timestamp_nanos(-1),
            ConnectorValue::TimestampNanos(-1),
        ),
        (
            P::Timestamptz,
            Datum::timestamptz_micros(-1),
            ConnectorValue::TimestampTzMicros(-1),
        ),
        (
            P::TimestamptzNs,
            Datum::timestamptz_nanos(-1),
            ConnectorValue::TimestampTzNanos(-1),
        ),
        (P::Long, Datum::long(-1), ConnectorValue::BigInt(-1)),
    ];
    for (source, datum, expected) in &endpoints {
        for (target, _, _) in &endpoints {
            assert_eq!(
                bound(datum, target).map(Value::into_owned).as_ref(),
                (source == target).then_some(expected)
            );
        }
    }
}

#[test]
fn only_restrictive_boolean_sides_form_singletons() {
    let mut metrics = facts_for_int_bounds(10, 20);
    for (lower, upper, singleton) in [
        (None, Some(false), Some(false)),
        (Some(true), None, Some(true)),
        (None, Some(true), None),
        (Some(false), None, None),
        (Some(false), Some(true), None),
    ] {
        metrics.lower_bounds = lower.into_iter().map(|v| (1, Datum::bool(v))).collect();
        metrics.upper_bounds = upper.into_iter().map(|v| (1, Datum::bool(v))).collect();
        let domain = projection(&PrimitiveType::Boolean, &metrics).unwrap();
        let expected = singleton.map_or_else(
            || Domain::not_null(ConnectorValueType::Boolean),
            |v| Domain::single_value(ConnectorValue::Boolean(v)).unwrap(),
        );
        assert_eq!(domain, expected);
    }
}

fn table(schema: &Schema, spec: &PartitionSpec) -> IcebergTableHandle {
    IcebergTableHandle::try_new(IcebergTableHandleParams {
        schema_table_name: SchemaTableName::try_new("db", "events").unwrap(),
        snapshot_id: Some(11),
        read_domain: Some(crate::delete_semantics::test_read_domain(
            schema,
            std::slice::from_ref(spec),
            11,
        )),
        table_schema_json: serde_json::to_string(schema).unwrap(),
        spec_id: Some(spec.spec_id()),
        partition_spec_jsons: BTreeMap::from([(
            spec.spec_id(),
            serde_json::to_string(spec).unwrap(),
        )]),
        format_version: 2,
        unenforced_predicate: TupleDomain::all(),
        enforced_predicate: TupleDomain::all(),
        limit: None,
        projected_columns: Default::default(),
        name_mapping_json: None,
        table_location: "s3://warehouse/db/events".into(),
        storage_properties: Default::default(),
        pinned_data_files: None,
    })
    .unwrap()
}

fn file(
    schema: &Schema,
    spec: &PartitionSpec,
    partition: Struct,
    rows: u64,
    metrics: DataFileManifestFacts,
) -> IcebergReadFile {
    use crate::delete_semantics::{
        DataFileFact, DataSequenceNumber, DeleteCandidateIndex, DeleteObservation, FileMetrics,
        StatisticsPolicy, TypedPartition, test_read_domain,
    };
    let path = "s3://warehouse/db/events/data.parquet";
    let domain = test_read_domain(schema, std::slice::from_ref(spec), 11);
    let data = DataFileFact::try_new(
        path,
        DataSequenceNumber::try_new(1).unwrap(),
        TypedPartition::bind(spec, schema, &partition).unwrap(),
        rows,
        FileMetrics::default(),
    )
    .unwrap();
    let index =
        DeleteCandidateIndex::try_new(domain, DeleteObservation::from_manifests([]).unwrap())
            .unwrap();
    IcebergReadFile {
        path: path.to_string(),
        size: 32,
        record_count: Some(i64::try_from(rows).unwrap()),
        column_stats: None,
        partition_spec_id: Some(spec.spec_id()),
        partition_key: None,
        partition_values: Some(partition),
        manifest_path: Some("manifest.avro".to_string()),
        first_row_id: None,
        data_sequence_number: Some(1),
        manifest: Arc::new(metrics),
        deletes: index
            .for_data(&data)
            .unwrap()
            .load_view(StatisticsPolicy::Disabled),
    }
}

fn single_field(primitive: PrimitiveType) -> (Schema, PartitionSpec) {
    let schema = Schema::builder()
        .with_fields([Arc::new(NestedField::optional(
            1,
            "key",
            Type::Primitive(primitive),
        ))])
        .build()
        .unwrap();
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field("key", "partition_key", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    (schema, spec)
}

#[test]
fn empty_files_are_unconstrained_even_with_identity_and_two_zero_counts() {
    let (schema, spec) = single_field(PrimitiveType::Int);
    let handle = table(&schema, &spec);
    let column = IcebergColumnHandle::base_column_of(&schema, 1).unwrap();
    let binding = ColumnBinding::bind(&schema, &handle, &column)
        .unwrap()
        .unwrap();
    for point in [None, Some(Literal::Primitive(PrimitiveLiteral::Int(7)))] {
        let mut metrics = facts_for_int_bounds(0, 0);
        metrics.lower_bounds.clear();
        metrics.upper_bounds.clear();
        metrics.value_counts.insert(1, 0);
        let file = file(&schema, &spec, Struct::from_iter([point]), 0, metrics);
        let domain = dynamic_domain(std::slice::from_ref(&binding), &file, Some(&spec)).unwrap();
        assert!(domain.is_all());
    }
}

#[test]
fn identity_must_agree_with_the_complete_local_bounds() {
    let (schema, spec) = single_field(PrimitiveType::Int);
    let handle = table(&schema, &spec);
    let column = IcebergColumnHandle::base_column_of(&schema, 1).unwrap();
    let binding = ColumnBinding::bind(&schema, &handle, &column)
        .unwrap()
        .unwrap();
    for point in [None, Some(Literal::Primitive(PrimitiveLiteral::Int(7)))] {
        let file = file(
            &schema,
            &spec,
            Struct::from_iter([point]),
            10,
            facts_for_int_bounds(1, 5),
        );
        assert_eq!(
            binding.facts(&file, Some(&spec)).unwrap_err().kind(),
            ConnectorErrorKind::CorruptData
        );
    }
}

#[test]
fn narrow_bounds_match_the_declared_type_after_identity_intersection() {
    use crate::scalar_integer_domain::ScalarIntegerDomain;
    let (schema, spec) = single_field(PrimitiveType::Int);
    let handle = table(&schema, &spec)
        .with_scalar_integer_domains(BTreeMap::from([(1, ScalarIntegerDomain::Int8)]))
        .unwrap();
    let column = IcebergColumnHandle::base_column_of(&schema, 1)
        .unwrap()
        .with_scalar_integer_domain(Some(ScalarIntegerDomain::Int8))
        .unwrap();
    let binding = ColumnBinding::bind(&schema, &handle, &column)
        .unwrap()
        .unwrap();
    let partition = Struct::from_iter([Some(Literal::Primitive(PrimitiveLiteral::Int(7)))]);
    let file = file(&schema, &spec, partition, 10, facts_for_int_bounds(-1, 10));
    let facts = binding.facts(&file, Some(&spec)).unwrap();
    assert!(matches!(
        binding.bounds(&facts).unwrap(),
        (Some(Value::TinyInt(7)), Some(Value::TinyInt(7)))
    ));
    let domain = dynamic_domain(&[binding], &file, Some(&spec)).unwrap();
    assert_eq!(
        domain.domain_for(&column),
        Some(&Domain::single_value(ConnectorValue::TinyInt(7)).unwrap())
    );
}

/// The closed wire tests must use the actual projection with the matching
/// Iceberg endpoint and original partition tuple.
pub(crate) fn projected_file_stats(
    schema: &Schema,
    spec: &PartitionSpec,
    partition: Struct,
    bytes: usize,
) -> TupleDomain<IcebergColumnHandle> {
    let handle = table(schema, spec);
    let metrics = DataFileManifestFacts {
        file_format: DataFileFormat::Parquet,
        split_offsets: Vec::new(),
        key_metadata: Vec::new(),
        value_counts: HashMap::from([(1, 1), (2, 1), (3, 1)]),
        null_value_counts: HashMap::from([(1, 0), (3, 0)]),
        nan_value_counts: Default::default(),
        lower_bounds: HashMap::from([
            (1, Datum::string("a")),
            (2, Datum::binary(vec![0x10; bytes])),
            (3, Datum::string("a")),
        ]),
        upper_bounds: HashMap::from([
            (1, Datum::string("m".repeat(bytes))),
            (2, Datum::binary([0xff])),
            (3, Datum::string("z")),
        ]),
    };
    let file = file(schema, spec, partition, 1, metrics);
    let columns = [1, 2, 3].map(|id| IcebergColumnHandle::base_column_of(schema, id).unwrap());
    let bindings = columns
        .iter()
        .map(|c| ColumnBinding::bind(schema, &handle, c).unwrap().unwrap())
        .collect::<Vec<_>>();
    let facts = bindings[2].facts(&file, Some(spec)).unwrap();
    let (Some(Value::Varchar(lo)), Some(Value::Varchar(hi))) = bindings[2].bounds(&facts).unwrap()
    else {
        panic!("expected an identity point");
    };
    assert_eq!(lo.len(), bytes);
    assert_eq!(lo, hi);
    dynamic_domain(&bindings, &file, Some(spec)).unwrap()
}
