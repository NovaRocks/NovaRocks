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

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields};
use novarocks_scalar_types::NR_LOGICAL_TYPE_KEY;
use novarocks_scalar_types::arrow_logical_type::{
    LogicalType, field_with_logical_type, logical_type_of_field,
};
use novarocks_scalar_types::wider_type;

fn logical(name: &str, ty: DataType, nullable: bool, domain: LogicalType) -> Field {
    field_with_logical_type(Field::new(name, ty, nullable), domain)
}

fn list(field: Field) -> DataType {
    DataType::List(Arc::new(field))
}

fn item(ty: &DataType) -> &Field {
    let DataType::List(field) = ty else {
        panic!("expected List");
    };
    field
}

fn fields(ty: &DataType) -> &[Arc<Field>] {
    let DataType::Struct(fields) = ty else {
        panic!("expected Struct");
    };
    fields.as_ref()
}

fn map(key: Field, value: Field, nullable: bool, sorted: bool) -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "source_entries",
            DataType::Struct(vec![Arc::new(key), Arc::new(value)].into()),
            nullable,
        )),
        sorted,
    )
}

fn map_fields(ty: &DataType) -> &[Arc<Field>] {
    let DataType::Map(entries, sorted) = ty else {
        panic!("expected Map");
    };
    assert_eq!(entries.name(), "entries");
    assert!(!entries.is_nullable());
    assert!(!sorted);
    assert!(entries.metadata().is_empty());
    fields(entries.data_type())
}

fn assert_domain(field: &Field, expected: Option<LogicalType>) {
    assert_eq!(logical_type_of_field(field), expected);
    match expected {
        Some(domain) => {
            assert_eq!(field.metadata().len(), 1);
            assert_eq!(
                field.metadata()[NR_LOGICAL_TYPE_KEY],
                domain.metadata_value()
            );
        }
        None => assert!(field.metadata().is_empty()),
    }
}

#[test]
fn list_same_json_domain_survives_nullability_merge() {
    let left = list(logical(
        "item",
        DataType::LargeBinary,
        false,
        LogicalType::Json,
    ));
    let right = list(logical(
        "item",
        DataType::LargeBinary,
        true,
        LogicalType::Json,
    ));
    for merged in [wider_type(&left, &right), wider_type(&right, &left)] {
        assert_eq!(item(&merged).data_type(), &DataType::LargeBinary);
        assert!(item(&merged).is_nullable());
        assert_domain(item(&merged), Some(LogicalType::Json));
    }
}

#[test]
fn legacy_text_carriers_cannot_author_json_during_merge() {
    let old = list(logical("item", DataType::Utf8, false, LogicalType::Json));
    let current_type = list(logical(
        "item",
        DataType::LargeBinary,
        true,
        LogicalType::Json,
    ));
    for merged in [
        wider_type(&old, &current_type),
        wider_type(&current_type, &old),
    ] {
        assert!(item(&merged).is_nullable());
        assert_eq!(item(&merged).metadata()[NR_LOGICAL_TYPE_KEY], "invalid");
    }
}

#[test]
fn all_opaque_identities_survive_same_domain_rebuild() {
    for domain in [LogicalType::Object, LogicalType::Percentile] {
        for storage in [DataType::Binary, DataType::LargeBinary] {
            let left = list(logical("item", storage.clone(), false, domain));
            let right = list(logical("item", storage.clone(), true, domain));
            let merged = wider_type(&left, &right);
            assert_eq!(item(&merged).data_type(), &storage);
            assert!(item(&merged).is_nullable());
            assert_domain(item(&merged), Some(domain));
        }
    }
}

#[test]
fn physical_null_is_neutral_in_either_operand_order() {
    let null = list(Field::new("item", DataType::Null, true).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            NR_LOGICAL_TYPE_KEY.to_owned(),
            "unknown".to_owned(),
        )]),
    ));
    for (storage, domain) in [
        (DataType::LargeBinary, LogicalType::Json),
        (DataType::Binary, LogicalType::Percentile),
    ] {
        let value = list(logical("item", storage.clone(), false, domain));
        for merged in [wider_type(&null, &value), wider_type(&value, &null)] {
            assert_eq!(item(&merged).data_type(), &storage);
            assert!(item(&merged).is_nullable());
            assert_domain(item(&merged), Some(domain));
        }
    }
}

#[test]
fn json_and_plain_binary_do_not_erase_a_json_domain() {
    let json = list(logical(
        "item",
        DataType::LargeBinary,
        false,
        LogicalType::Json,
    ));
    let plain = list(Field::new("item", DataType::LargeBinary, true));
    for merged in [wider_type(&json, &plain), wider_type(&plain, &json)] {
        assert_eq!(item(&merged).data_type(), &DataType::LargeBinary);
        assert!(item(&merged).is_nullable());
        assert_eq!(item(&merged).metadata()[NR_LOGICAL_TYPE_KEY], "invalid");
    }
    let object = list(logical(
        "item",
        DataType::Binary,
        false,
        LogicalType::Object,
    ));
    let percentile = list(logical(
        "item",
        DataType::Binary,
        true,
        LogicalType::Percentile,
    ));
    assert_domain(item(&wider_type(&object, &percentile)), None);
    assert_domain(item(&wider_type(&percentile, &object)), None);
}

#[test]
fn struct_name_alignment_preserves_reordered_domains_and_left_order() {
    let left = DataType::Struct(
        vec![
            Arc::new(logical(
                "document",
                DataType::LargeBinary,
                false,
                LogicalType::Json,
            )),
            Arc::new(logical(
                "sketch",
                DataType::Binary,
                false,
                LogicalType::Object,
            )),
        ]
        .into(),
    );
    let right = DataType::Struct(
        vec![
            Arc::new(logical(
                "sketch",
                DataType::Binary,
                true,
                LogicalType::Object,
            )),
            Arc::new(Field::new("document", DataType::Null, true)),
        ]
        .into(),
    );
    let merged = wider_type(&left, &right);
    let actual = fields(&merged);
    assert_eq!(actual[0].name(), "document");
    assert_eq!(actual[1].name(), "sketch");
    assert_domain(&actual[0], Some(LogicalType::Json));
    assert_domain(&actual[1], Some(LogicalType::Object));
    assert!(actual.iter().all(|field| field.is_nullable()));
    let reversed = wider_type(&right, &left);
    assert_eq!(fields(&reversed)[0].name(), "sketch");
    assert_domain(&fields(&reversed)[0], Some(LogicalType::Object));
    assert_domain(&fields(&reversed)[1], Some(LogicalType::Json));
}

#[test]
fn struct_positional_merge_preserves_left_names_and_exact_domains() {
    let left = DataType::Struct(
        vec![
            Arc::new(logical(
                "left_json",
                DataType::LargeBinary,
                false,
                LogicalType::Json,
            )),
            Arc::new(logical(
                "left_sketch",
                DataType::Binary,
                false,
                LogicalType::Percentile,
            )),
        ]
        .into(),
    );
    let right = DataType::Struct(
        vec![
            Arc::new(logical(
                "right_json",
                DataType::LargeBinary,
                true,
                LogicalType::Json,
            )),
            Arc::new(Field::new("right_sketch", DataType::Binary, true)),
        ]
        .into(),
    );
    let merged = wider_type(&left, &right);
    let actual = fields(&merged);
    assert_eq!(actual[0].name(), "left_json");
    assert_eq!(actual[1].name(), "left_sketch");
    assert_domain(&actual[0], Some(LogicalType::Json));
    assert_domain(&actual[1], None);
    assert!(actual.iter().all(|field| field.is_nullable()));
}

#[test]
fn map_key_and_value_merge_domains_independently_without_changing_flags() {
    let left = map(
        Field::new("old_key", DataType::Null, false),
        logical("old_value", DataType::Binary, false, LogicalType::Object),
        true,
        true,
    );
    let right = map(
        logical("new_key", DataType::LargeBinary, false, LogicalType::Json),
        logical("new_value", DataType::Binary, true, LogicalType::Object),
        false,
        false,
    );
    let merged = wider_type(&left, &right);
    let actual = map_fields(&merged);
    assert_eq!(actual[0].name(), "key");
    assert_eq!(actual[1].name(), "value");
    assert_eq!(actual[0].data_type(), &DataType::LargeBinary);
    assert!(!actual[0].is_nullable());
    assert!(actual[1].is_nullable());
    assert_domain(&actual[0], Some(LogicalType::Json));
    assert_domain(&actual[1], Some(LogicalType::Object));
}

#[test]
fn map_conflicting_value_does_not_clear_the_unrelated_key_domain() {
    let left = map(
        logical("key", DataType::LargeBinary, false, LogicalType::Json),
        logical("value", DataType::Binary, false, LogicalType::Object),
        false,
        false,
    );
    let right = map(
        logical("key", DataType::LargeBinary, true, LogicalType::Json),
        logical("value", DataType::Binary, true, LogicalType::Percentile),
        false,
        true,
    );
    let merged = wider_type(&left, &right);
    let actual = map_fields(&merged);
    assert_domain(&actual[0], Some(LogicalType::Json));
    assert_domain(&actual[1], None);
}

#[test]
fn recursive_list_struct_map_keeps_only_the_surviving_leaf_domain() {
    let make = |nullable| {
        list(Field::new(
            "item",
            DataType::Struct(
                vec![Arc::new(Field::new(
                    "nested",
                    map(
                        Field::new("key", DataType::Int32, false),
                        logical("value", DataType::LargeBinary, nullable, LogicalType::Json),
                        false,
                        false,
                    ),
                    nullable,
                ))]
                .into(),
            ),
            nullable,
        ))
    };
    let merged = wider_type(&make(false), &make(true));
    assert!(item(&merged).is_nullable());
    assert_domain(item(&merged), None);
    let nested = &fields(item(&merged).data_type())[0];
    assert!(nested.is_nullable());
    assert_domain(nested, None);
    let entries = map_fields(nested.data_type());
    assert_eq!(entries[0].data_type(), &DataType::Int32);
    assert_domain(&entries[0], None);
    assert_domain(&entries[1], Some(LogicalType::Json));
}

#[test]
fn rebuilt_fields_drop_connector_decoration_but_equal_type_fast_path_is_unchanged() {
    let decorated = logical("item", DataType::LargeBinary, false, LogicalType::Json).with_metadata(
        std::collections::HashMap::<String, String>::from([
            (NR_LOGICAL_TYPE_KEY.to_owned(), "json".to_owned()),
            ("PARQUET:field_id".to_owned(), "71".to_owned()),
        ]),
    );
    let left = list(decorated);
    assert_eq!(wider_type(&left, &left), left);
    assert_eq!(
        item(&wider_type(&left, &left)).metadata()["PARQUET:field_id"],
        "71"
    );
    let right = list(logical(
        "item",
        DataType::LargeBinary,
        true,
        LogicalType::Json,
    ));
    assert_domain(item(&wider_type(&left, &right)), Some(LogicalType::Json));
    assert_domain(
        item(&undecorated_nested_type(&left)),
        Some(LogicalType::Json),
    );
    let plain = list(Field::new("item", DataType::Int32, false).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            "PARQUET:field_id".to_owned(),
            "72".to_owned(),
        )]),
    ));
    let widened = wider_type(&plain, &list(Field::new("item", DataType::Int64, true)));
    assert_eq!(item(&widened).data_type(), &DataType::Int64);
    assert_domain(item(&widened), None);
}

#[test]
fn recognized_markers_use_existing_normalization_but_invalid_storage_is_not_propagated() {
    let canonical = list(logical(
        "item",
        DataType::LargeBinary,
        false,
        LogicalType::Json,
    ));
    let normalized = list(
        Field::new("item", DataType::LargeBinary, true).with_metadata(std::collections::HashMap::<
            String,
            String,
        >::from([(
            NR_LOGICAL_TYPE_KEY.to_owned(),
            " JSON ".to_owned(),
        )])),
    );
    assert_domain(
        item(&wider_type(&canonical, &normalized)),
        Some(LogicalType::Json),
    );
    for marker in ["unknown", "uuid"] {
        let invalid = list(
            Field::new("item", DataType::LargeBinary, true).with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    NR_LOGICAL_TYPE_KEY.to_owned(),
                    marker.to_owned(),
                )]),
            ),
        );
        let widened = wider_type(&canonical, &invalid);
        assert_eq!(item(&widened).metadata()[NR_LOGICAL_TYPE_KEY], "invalid");
    }
    let invalid_left = list(logical("item", DataType::Int32, false, LogicalType::Json));
    let invalid_right = list(logical("item", DataType::Int64, true, LogicalType::Json));
    // A compatible output alone cannot legitimize an incompatible input tag.
    assert_eq!(
        item(&wider_type(&canonical, &invalid_right)).metadata()[NR_LOGICAL_TYPE_KEY],
        "invalid"
    );
    assert_eq!(
        item(&wider_type(&invalid_right, &canonical)).metadata()[NR_LOGICAL_TYPE_KEY],
        "invalid"
    );
    let merged = wider_type(&invalid_left, &invalid_right);
    assert_eq!(item(&merged).data_type(), &DataType::Int64);
    assert_eq!(item(&merged).metadata()[NR_LOGICAL_TYPE_KEY], "invalid");
}

/// The same type with a connector's own decoration taken off its nested fields.
///
/// A plan's value type is a logical SQL type: a list of a type, a map of two,
/// a struct of named types. Which Parquet field a nested column came from is
/// the connector's fact about its read -- Iceberg hands it over on its column
/// handle, and Trino likewise keeps field ids out of `io.trino.spi.type.Type`
/// -- and a plan that repeated it would make the same value two different
/// types depending on where it was read, disagreeing with every function
/// signature it is fed to.
///
/// So a nested field keeps only what the type says: a list's element is
/// `item`, a map's entries are `entries` of `key` and `value`, struct fields
/// keep the names the statement gave them, and only logical identity metadata
/// survives.
/// What each field admits is left exactly as it was: nullability is a fact
/// about the values, not decoration.
fn undecorated_nested_type(data_type: &DataType) -> DataType {
    fn field(name: &str, source: &Field) -> Arc<Field> {
        let field = Field::new(
            name,
            undecorated_nested_type(source.data_type()),
            source.is_nullable(),
        );
        // A field's logical type says what it is -- a JSON string is not a
        // string -- so it survives; everything else in the metadata is the
        // connector's bookkeeping about where the column came from.
        match source.metadata().get(NR_LOGICAL_TYPE_KEY) {
            Some(logical) => Arc::new(field.with_metadata(std::collections::HashMap::from([(
                NR_LOGICAL_TYPE_KEY.to_string(),
                logical.clone(),
            )]))),
            None => Arc::new(field),
        }
    }
    match data_type {
        DataType::List(element) => DataType::List(field("item", element)),
        DataType::LargeList(element) => DataType::LargeList(field("item", element)),
        DataType::FixedSizeList(element, len) => {
            DataType::FixedSizeList(field("item", element), *len)
        }
        DataType::Struct(fields) => DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|nested| field(nested.name(), nested))
                .collect::<Vec<_>>(),
        )),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return data_type.clone();
            };
            if fields.len() != 2 {
                return data_type.clone();
            }
            DataType::Map(
                Arc::new(with_invalid_container_marker(
                    Field::new(
                        "entries",
                        DataType::Struct(Fields::from(vec![
                            field("key", &fields[0]),
                            field("value", &fields[1]),
                        ])),
                        entries.is_nullable(),
                    ),
                    entries.metadata().contains_key(NR_LOGICAL_TYPE_KEY),
                )),
                *sorted,
            )
        }
        other => other.clone(),
    }
}

fn with_invalid_container_marker(field: Field, has_marker: bool) -> Field {
    // The Map entries container cannot own any scalar logical domain. Keep a
    // bounded rejection witness through normalization instead of erasing it.
    if has_marker {
        field.with_metadata(std::collections::HashMap::from([(
            NR_LOGICAL_TYPE_KEY.to_owned(),
            "invalid".to_owned(),
        )]))
    } else {
        field
    }
}

#[test]
fn membership_unifies_rows_by_position_even_under_arrays_and_maps() {
    use novarocks_scalar_types::{
        FunctionValueType, JoinKeyMatch, PartitionHashAlgorithm, ValueTypeStorageLifetime,
        trino_common_type_with_construction,
    };
    let domain = |first, second, names: [&str; 2]| {
        let row = DataType::Struct(
            vec![
                Field::new(names[0], first, false),
                Field::new(names[1], second, true),
            ]
            .into(),
        );
        FunctionValueType::new(
            map(
                Field::new("key", DataType::Int64, false),
                Field::new("value", list(Field::new("item", row, true)), true),
                false,
                false,
            ),
            false,
        )
    };
    let common = |left: &FunctionValueType, right: &FunctionValueType| {
        trino_common_type_with_construction::<std::convert::Infallible>(
            left,
            right,
            ValueTypeStorageLifetime::pure(),
            None,
        )
        .unwrap()
    };
    let left = domain(DataType::Int32, DataType::Null, ["x", "y"]);
    let right = domain(DataType::Int64, DataType::Boolean, ["y", "x"]);
    let result = common(&left, &right).unwrap();
    let children = fields(item(map_fields(result.data_type())[1].data_type()).data_type());
    assert_eq!(children[0].data_type(), &DataType::Int64);
    assert_eq!(children[1].data_type(), &DataType::Boolean);
    assert!(children[1].is_nullable());
    assert!(JoinKeyMatch::Grouping.supports_hash_mark(&result));
    assert_eq!(
        PartitionHashAlgorithm::for_grouping_value_types([&result]),
        PartitionHashAlgorithm::ExchangeV2
    );
    assert_eq!(common(&result, &result).unwrap(), result);
    assert!(
        common(
            &left,
            &domain(DataType::Boolean, DataType::Int64, ["y", "x"])
        )
        .is_none()
    );
}
