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

use super::super::{
    ConnectorColumnPath, ConnectorDataType, ConnectorSchemaChange, PrimitiveType, Schema,
    StructType, TableUpdate, prepare_schema_updates,
};
use super::*;
use crate::commit::staging::PreparedChange;
use crate::iceberg::spec::{
    ListType, Map, MapType, PartitionSpec, SortOrder, Struct, TableMetadataBuilder,
};
use novarocks_connector_types::ConnectorErrorKind;
use novarocks_scalar_types::{TemporalPrecision, TemporalType};

fn date() -> NestedField {
    NestedField::optional(1, "d", PrimitiveType::Date.into())
}

fn metadata(
    version: FormatVersion,
    field: NestedField,
    transforms: Vec<Transform>,
) -> TableMetadata {
    let schema = Schema::builder()
        .with_fields([Arc::new(field)])
        .build()
        .unwrap();
    let mut builder = PartitionSpec::builder(schema.clone());
    for (index, transform) in transforms.into_iter().enumerate() {
        builder = builder
            .add_partition_field("d", format!("date_part_{index}"), transform)
            .unwrap();
    }
    TableMetadataBuilder::new(
        schema,
        builder.build().unwrap().into_unbound(),
        SortOrder::unsorted_order(),
        "memory:///dates".into(),
        version,
        Default::default(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

fn change(path: &str, data_type: ConnectorDataType) -> ConnectorSchemaChange {
    ConnectorSchemaChange::ModifyColumn {
        path: ConnectorColumnPath {
            segments: path.split('.').map(Arc::from).collect(),
        },
        data_type,
    }
}

fn rejected(base: &TableMetadata, path: &str, data_type: ConnectorDataType) -> ConnectorError {
    match prepare_schema_updates(base, &change(path, data_type)) {
        Ok(_) => panic!("unexpected schema publication"),
        Err(error) => {
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
            error
        }
    }
}

fn published(base: &TableMetadata, edit: PreparedChange) -> TableMetadata {
    let mut builder = base.clone().into_builder(None);
    for requirement in &edit.requirements {
        requirement.check(Some(base)).unwrap();
    }
    for update in edit.updates {
        builder = update.apply(builder).unwrap();
    }
    let next = builder.build().unwrap().metadata;
    let bytes = serde_json::to_vec(&next).unwrap();
    let decoded: TableMetadata = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded.current_schema(), next.current_schema());
    assert_eq!(
        decoded.schema_by_id(base.current_schema_id()).unwrap(),
        base.current_schema()
    );
    decoded
}

#[test]
fn date_widening_is_unzoned_and_requires_the_table_version() {
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        let base = metadata(version, date(), vec![]);
        for precision in [
            TemporalPrecision::MICROSECONDS,
            TemporalPrecision::NANOSECONDS,
        ] {
            rejected(
                &base,
                "d",
                ConnectorDataType::Temporal(TemporalType::TimestampWithTimeZone(precision)),
            );
            if version != FormatVersion::V3 {
                rejected(
                    &base,
                    "d",
                    ConnectorDataType::Temporal(TemporalType::Timestamp(precision)),
                );
            }
        }
        assert!(
            prepare_schema_updates(&base, &change("d", ConnectorDataType::Date))
                .unwrap()
                .updates
                .is_empty()
        );
    }
}

#[test]
fn initial_and_write_defaults_are_converted_before_schema_serialization() {
    let base = metadata(
        FormatVersion::V3,
        date()
            .with_initial_default(Literal::date(-1))
            .with_write_default(Literal::date(1)),
        vec![],
    );
    for (target, scale) in [
        (ConnectorDataType::DateTime, 86_400_000_000_i64),
        (ConnectorDataType::DateTimeNs, 86_400_000_000_000),
    ] {
        let edit = prepare_schema_updates(&base, &change("d", target)).unwrap();
        let [
            TableUpdate::AddSchema { schema },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ] = edit.updates.as_slice()
        else {
            panic!("expected one schema change")
        };
        let json = serde_json::to_value(schema).unwrap();
        assert_eq!(json["fields"][0]["initial-default"], "1969-12-31T00:00:00");
        assert_eq!(json["fields"][0]["write-default"], "1970-01-02T00:00:00");
        let next = published(&base, edit);
        let field = next.current_schema().field_by_id(1).unwrap();
        assert_eq!(field.initial_default, Some(Literal::timestamp(-scale)));
        assert_eq!(field.write_default, Some(Literal::timestamp(scale)));
    }
}

#[test]
fn either_default_can_refuse_an_unrepresentable_promotion() {
    let far = Literal::date_from_ymd(2300, 1, 1).unwrap();
    for (field, kind) in [
        (date().with_initial_default(far.clone()), "initial-default"),
        (date().with_write_default(far), "write-default"),
    ] {
        let base = metadata(FormatVersion::V3, field, vec![]);
        let error = rejected(&base, "d", ConnectorDataType::DateTimeNs);
        assert!(error.message().contains(kind));
        let edit =
            prepare_schema_updates(&base, &change("d", ConnectorDataType::DateTime)).unwrap();
        let next = published(&base, edit);
        let promoted = next.current_schema().field_by_id(1).unwrap();
        assert_eq!(
            promoted.initial_default.is_some(),
            kind == "initial-default"
        );
        assert_eq!(promoted.write_default.is_some(), kind == "write-default");
    }
    // The day fits an i64 microsecond count but not the SDK calendar.
    let base = metadata(
        FormatVersion::V3,
        date().with_initial_default(Literal::date(100_000_000)),
        vec![],
    );
    assert!(
        rejected(&base, "d", ConnectorDataType::DateTime)
            .message()
            .contains("codec")
    );
}

#[test]
fn nested_defaults_follow_the_modified_path_through_arrays_maps_and_rows() {
    let row = Type::Struct(StructType::new(vec![
        Arc::new(NestedField::optional(5, "i", PrimitiveType::Int.into())),
        Arc::new(
            NestedField::optional(6, "day", PrimitiveType::Date.into())
                .with_write_default(Literal::date(-1)),
        ),
    ]));
    let map = Type::Map(MapType::new(
        Arc::new(NestedField::map_key_element(
            3,
            PrimitiveType::String.into(),
        )),
        Arc::new(NestedField::map_value_element(4, row, false)),
    ));
    let record = |day| Literal::Struct(Struct::from_iter([Some(Literal::int(42)), day]));
    let entries = |day| {
        Literal::Map(Map::from([
            (Literal::string("present"), Some(record(Some(day)))),
            (Literal::string("absent"), Some(record(None))),
        ]))
    };
    let input = |day| Literal::List(vec![Some(entries(day)), Some(Literal::Map(Map::new()))]);
    // The SDK only decodes JSON null for primitive literals. Exercise null
    // containers directly, then round-trip the serializable schema below.
    let nullable = Literal::List(vec![
        None,
        Some(Literal::Map(Map::from([(Literal::string("null"), None)]))),
    ]);
    assert_eq!(
        convert(nullable.clone(), &[1, 1, 0], DatePromotion::Nanos).unwrap(),
        nullable
    );
    let base = metadata(
        FormatVersion::V3,
        NestedField::optional(
            1,
            "a",
            Type::List(ListType::new(Arc::new(NestedField::list_element(
                2, map, false,
            )))),
        )
        .with_initial_default(input(Literal::date(1)))
        .with_write_default(Literal::List(vec![])),
        vec![],
    );
    let edit = prepare_schema_updates(
        &base,
        &change("a.element.value.day", ConnectorDataType::DateTimeNs),
    )
    .unwrap();
    let next = published(&base, edit);
    let promoted = next.current_schema().field_by_id(1).unwrap();
    assert_eq!(
        promoted.initial_default,
        Some(input(Literal::timestamp(86_400_000_000_000)))
    );
    assert_eq!(promoted.write_default, Some(Literal::List(vec![])));
    let leaf = next.current_schema().field_by_id(6).unwrap();
    assert_eq!(
        leaf.write_default,
        Some(Literal::timestamp(-86_400_000_000_000))
    );
}

#[test]
fn all_retained_transforms_and_both_partition_requirements_protect_date_changes() {
    for transforms in [
        vec![Transform::Identity],
        vec![Transform::Bucket(16)],
        vec![Transform::Day, Transform::Bucket(16)],
    ] {
        let base = metadata(FormatVersion::V3, date(), transforms);
        rejected(&base, "d", ConnectorDataType::DateTime);
        let historical = base
            .into_builder(None)
            .add_default_partition_spec(PartitionSpec::unpartition_spec().into_unbound())
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        rejected(&historical, "d", ConnectorDataType::DateTime);
    }
    for transform in [Transform::Year, Transform::Month, Transform::Day] {
        let active = metadata(FormatVersion::V3, date(), vec![transform]);
        rejected(&active, "d", ConnectorDataType::DateTime);
        rejected(&active, "d", ConnectorDataType::DateTimeNs);
    }
    let switched = metadata(FormatVersion::V3, date(), vec![Transform::Day]);
    let base = switched
        .clone()
        .into_builder(None)
        .add_default_partition_spec(PartitionSpec::unpartition_spec().into_unbound())
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let edit = prepare_schema_updates(&base, &change("d", ConnectorDataType::DateTime)).unwrap();
    let next = published(&base, edit.clone());
    assert_eq!(next.default_partition_spec(), base.default_partition_spec());
    let concurrent = crate::iceberg::spec::UnboundPartitionSpec::builder()
        .add_partition_field(1, "bucket", Transform::Bucket(16))
        .unwrap()
        .build();
    let new_spec = base
        .clone()
        .into_builder(None)
        .add_partition_spec(concurrent)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    assert!(edit.requirements.iter().any(|r| matches!(
        r,
        TableRequirement::LastAssignedPartitionIdMatch { .. }
    ) && r.check(Some(&new_spec)).is_err()));
    assert!(
        edit.requirements
            .iter()
            .any(|r| matches!(r, TableRequirement::DefaultSpecIdMatch { .. })
                && r.check(Some(&switched)).is_err())
    );
}
