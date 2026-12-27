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

use super::*;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{Field, Schema};
use novarocks_local_program::arrow_metadata_owner::{
    ArrowMetadataOwner, MetadataOwnedField, MetadataOwnerLimits,
};

fn metadata(entries: Vec<(String, String)>) -> ArrowMetadataOwner {
    ArrowMetadataOwner::try_new(
        entries,
        MetadataOwnerLimits {
            entries: 4096,
            construction_bytes: 1024 * 1024,
        },
    )
    .unwrap()
}

fn field(name: String, data_type: DataType) -> MetadataOwnedField {
    metadata(vec![]).into_field(name, data_type, true)
}

fn inspection<'a>() -> RootSchemaInspection<'a> {
    RootSchemaInspection::new(2 * RootProfileV1::SCHEMA_TYPE_NODES, 64)
}

#[test]
fn equal_unknown_field_and_schema_never_reuse_origin() {
    let known = field("x".into(), DataType::Int32);
    let origins = FieldMetadataOrigins::try_new(vec![known.clone()], 1).unwrap();
    let unknown = Arc::new(known.field().as_ref().clone());
    assert_eq!(
        inspection().inspect_field(&unknown, &origins),
        Err(RootSchemaBackingError::UnknownFieldMetadataOwner)
    );
    let schema = metadata(vec![]).into_schema(vec![known.field().clone()].into());
    let unknown_schema = Arc::new(schema.schema().as_ref().clone());
    assert_eq!(
        inspection().inspect_schema(&unknown_schema, &schema, &origins),
        Err(RootSchemaBackingError::UnknownSchemaMetadataOwner)
    );
    // Even an empty unknown map cannot be accepted by inspecting its len.
    let empty_unknown = Arc::new(Field::new("x", DataType::Int32, true));
    assert_eq!(
        inspection().inspect_field(&empty_unknown, &origins),
        Err(RootSchemaBackingError::UnknownFieldMetadataOwner)
    );
}

#[test]
fn origin_index_covers_unreachable_owner_and_requires_complete_closure() {
    let known = field("x".into(), DataType::Int32);
    let unreachable = metadata(vec![("large".into(), "a".repeat(8192))]).into_field(
        "cached".into(),
        DataType::Utf8,
        true,
    );
    let origins =
        FieldMetadataOrigins::try_new(vec![known.clone(), unreachable.clone()], 2).unwrap();
    let mut state = inspection();
    state.inspect_origin_index(&origins).unwrap();
    let missing_child = field("list".into(), DataType::List(known.field().clone()));
    let incomplete = FieldMetadataOrigins::try_new(vec![missing_child], 1).unwrap();
    assert_eq!(
        inspection().inspect_origin_index(&incomplete),
        Err(RootSchemaBackingError::UnknownFieldMetadataOwner)
    );
}

#[test]
fn canonical_schema_and_actual_child_accept_cleared_staging_and_reject_owned_metadata() {
    let mut spare = HashMap::with_capacity(256);
    spare.insert("discarded".to_owned(), "source attribute".to_owned());
    spare.clear();
    assert!(spare.is_empty() && spare.capacity() > 0);
    let mut child_spare = HashMap::with_capacity(256);
    child_spare.insert("discarded".to_owned(), "source attribute".to_owned());
    child_spare.clear();
    assert!(child_spare.is_empty() && child_spare.capacity() > 0);
    let child = Arc::new(Field::new("item", DataType::Int32, true).with_metadata(child_spare));
    assert!(child.metadata().as_arc().is_none());
    let mut state = inspection();
    state
        .inspect_data_type_source(&DataType::List(child), RootFieldSource::CanonicalExecution)
        .unwrap();
    let child = Arc::new(
        Field::new("item", DataType::Int32, true).with_metadata(HashMap::from([(
            "source".to_owned(),
            "attribute".to_owned(),
        )])),
    );
    assert!(child.metadata().as_arc().is_some());
    assert_eq!(
        state.inspect_data_type_source(&DataType::List(child), RootFieldSource::CanonicalExecution),
        Err(RootSchemaBackingError::UnknownFieldMetadataOwner)
    );
    let schema = Arc::new(
        Schema::new(vec![Field::new("value", DataType::Int32, true)]).with_metadata(spare),
    );
    assert!(schema.metadata().as_arc().is_none());
    state
        .inspect_schema_source(
            &schema,
            RootSchemaSource::CanonicalExecution,
            RootFieldSource::CanonicalExecution,
        )
        .unwrap();
    let schema = Arc::new(schema.as_ref().clone().with_metadata(HashMap::from([(
        "source".to_owned(),
        "attribute".to_owned(),
    )])));
    assert!(schema.metadata().as_arc().is_some());
    assert_eq!(
        state.inspect_schema_source(
            &schema,
            RootSchemaSource::CanonicalExecution,
            RootFieldSource::CanonicalExecution
        ),
        Err(RootSchemaBackingError::UnknownSchemaMetadataOwner)
    );
}

#[test]
fn actual_type_extras_require_the_prechecked_exact_index() {
    let leaf = field("x".into(), DataType::Utf8);
    let origins = FieldMetadataOrigins::try_new(vec![leaf.clone()], 1).unwrap();
    let other = FieldMetadataOrigins::try_new(vec![leaf.clone()], 1).unwrap();
    let actual = DataType::Struct(vec![leaf.field().clone()].into());
    let mut state = inspection();
    assert_eq!(
        state.inspect_data_type(&actual, &origins),
        Err(RootSchemaBackingError::UninspectedOriginIndex)
    );
    state.inspect_origin_index(&origins).unwrap();
    state.inspect_data_type(&actual, &origins).unwrap();
    assert_eq!(
        state.inspect_data_type(&actual, &other),
        Err(RootSchemaBackingError::UninspectedOriginIndex)
    );
    // Arc clones of the compact index are the same backing proof.
    state.inspect_data_type(&actual, &origins.clone()).unwrap();
}

#[test]
fn dictionary_keys_require_the_expected_integer_type() {
    let origins = FieldMetadataOrigins::try_new(vec![], 0).unwrap();
    let mut state = inspection();
    state.inspect_origin_index(&origins).unwrap();
    state
        .inspect_data_type(
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            &origins,
        )
        .unwrap();
    let zone: Arc<str> = Arc::from("a".repeat(8192));
    state
        .inspect_data_type(
            &DataType::Timestamp(TimeUnit::Microsecond, Some(zone.clone())),
            &origins,
        )
        .unwrap();
    assert_eq!(
        state.inspect_data_type(
            &DataType::Dictionary(Box::new(DataType::Int64), Box::new(DataType::Utf8)),
            &origins,
        ),
        Err(RootSchemaBackingError::UnsupportedType)
    );
}

#[test]
fn fields_preflight_refuses_before_unknown_field_lookup() {
    let origins = FieldMetadataOrigins::try_new(vec![], 0).unwrap();
    let fields: Fields = vec![
        Arc::new(Field::new("a", DataType::Int32, true)),
        Arc::new(Field::new("b", DataType::Int32, true)),
    ]
    .into();
    let schema = metadata(vec![]).into_schema(fields);
    let mut state = RootSchemaInspection::new(1, 64);
    assert_eq!(
        state.inspect_schema(schema.schema(), &schema, &origins),
        Err(RootSchemaBackingError::WorkExceeded)
    );
    let oversized: Fields =
        std::iter::repeat_with(|| Arc::new(Field::new("x", DataType::Int32, true)))
            .take(RootProfileV1::MAX_COLUMNS + 1)
            .collect::<Vec<_>>()
            .into();
    let schema = metadata(vec![]).into_schema(oversized);
    assert_eq!(
        inspection().inspect_schema(schema.schema(), &schema, &origins),
        Err(RootSchemaBackingError::WorkExceeded)
    );
}

#[test]
fn semantic_depth_64_is_accepted_and_65_is_rejected() {
    let leaf = field("leaf".into(), DataType::Int32);
    let mut owners = vec![leaf.clone()];
    let mut root = leaf;
    for _ in 0..64 {
        root = field("list".into(), DataType::List(root.field().clone()));
        owners.push(root.clone());
    }
    let origins = FieldMetadataOrigins::try_new(owners.clone(), 128).unwrap();
    let mut state = inspection();
    state.inspect_field(root.field(), &origins).unwrap();
    assert_eq!(state.nodes, 65);
    root = field("list".into(), DataType::List(root.field().clone()));
    owners.push(root.clone());
    let origins = FieldMetadataOrigins::try_new(owners, 128).unwrap();
    assert_eq!(
        inspection().inspect_field(root.field(), &origins),
        Err(RootSchemaBackingError::WorkExceeded)
    );
}

#[test]
fn flat_4096_columns_fit_separate_tree_and_auxiliary_work_budgets() {
    let owners: Vec<_> = (0..4096)
        .map(|n| field(n.to_string(), DataType::Int32))
        .collect();
    let fields: Fields = owners.iter().map(|owner| owner.field().clone()).collect();
    let schema = metadata(vec![]).into_schema(fields);
    let origins = FieldMetadataOrigins::try_new(owners, 4096).unwrap();
    let mut state = inspection();
    state.inspect_origin_index(&origins).unwrap();
    state
        .inspect_schema(schema.schema(), &schema, &origins)
        .unwrap();
    for field in &schema.schema().fields {
        state
            .inspect_data_type(field.data_type(), &origins)
            .unwrap();
    }
    assert_eq!(state.nodes, 4096);
    assert_eq!(state.auxiliary_nodes, 16_384);
}

#[test]
fn flat_4096_dictionaries_allow_physical_key_value_nodes() {
    let owners: Vec<_> = (0..4096)
        .map(|n| {
            field(
                n.to_string(),
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            )
        })
        .collect();
    let fields: Fields = owners.iter().map(|owner| owner.field().clone()).collect();
    let schema = metadata(vec![]).into_schema(fields);
    let origins = FieldMetadataOrigins::try_new(owners, 4096).unwrap();
    let mut state = inspection();
    state.inspect_origin_index(&origins).unwrap();
    state
        .inspect_schema(schema.schema(), &schema, &origins)
        .unwrap();
    for field in &schema.schema().fields {
        state
            .inspect_data_type(field.data_type(), &origins)
            .unwrap();
    }
    assert_eq!(state.nodes, 12_288);
    assert_eq!(state.auxiliary_nodes, 16_384);
}

#[test]
fn nested_struct_width_uses_type_work_budget_not_root_column_limit() {
    let mut owners: Vec<_> = (0..5000)
        .map(|n| field(n.to_string(), DataType::Int32))
        .collect();
    let fields: Fields = owners.iter().map(|owner| owner.field().clone()).collect();
    let root = field("struct".into(), DataType::Struct(fields));
    owners.push(root.clone());
    let schema = metadata(vec![]).into_schema(vec![root.field().clone()].into());
    let origins = FieldMetadataOrigins::try_new(owners, 8192).unwrap();
    let mut state = inspection();
    state.inspect_origin_index(&origins).unwrap();
    state
        .inspect_schema(schema.schema(), &schema, &origins)
        .unwrap();
    assert_eq!(state.nodes, 5001);
}

#[test]
fn auxiliary_work_is_finite() {
    let mut state = inspection();
    for _ in 0..MAX_AUXILIARY_NODES {
        state.enter_auxiliary_node(0).unwrap();
    }
    assert_eq!(
        state.enter_auxiliary_node(0),
        Err(RootSchemaBackingError::WorkExceeded)
    );
}

#[test]
fn unknown_schema_with_owned_metadata_is_rejected() {
    let mut state = inspection();
    // Unknown schema map/table history is irrelevant: identity refuses it.
    let known = metadata(vec![]).into_schema(Fields::empty());
    let mut unknown_map = HashMap::with_capacity(4096);
    unknown_map.insert("k".into(), "v".into());
    let unknown = Arc::new(Schema::new_with_metadata(Fields::empty(), unknown_map));
    let origins = FieldMetadataOrigins::try_new(vec![], 0).unwrap();
    assert_eq!(
        state.inspect_schema(&unknown, &known, &origins),
        Err(RootSchemaBackingError::UnknownSchemaMetadataOwner)
    );
}

#[test]
fn internal_width_is_independent_of_client_work_but_retains_depth_and_origin_checks() {
    let count = 2 * RootProfileV1::SCHEMA_TYPE_NODES + 1;
    let owners: Vec<_> = (0..count)
        .map(|i| field(i.to_string(), DataType::Binary))
        .collect();
    let schema =
        metadata(vec![]).into_schema(owners.iter().map(|owner| owner.field().clone()).collect());
    let origins = FieldMetadataOrigins::try_new(owners, count).unwrap();
    let mut state = RootSchemaInspection::for_root(false);
    state.inspect_origin_index(&origins).unwrap();
    state
        .inspect_schema(schema.schema(), &schema, &origins)
        .unwrap();
    assert_eq!(state.nodes, count);
    for _ in 0..MAX_AUXILIARY_NODES {
        state.enter_auxiliary_node(0).unwrap();
    }
    assert_eq!(
        state.enter_auxiliary_node(RootProfileV1::MAX_DEPTH + 1),
        Err(RootSchemaBackingError::WorkExceeded)
    );
    let empty = FieldMetadataOrigins::try_new(vec![], 0).unwrap();
    let mut unknown = RootSchemaInspection::for_root(false);
    unknown.inspect_origin_index(&empty).unwrap();
    assert_eq!(
        unknown.inspect_schema(schema.schema(), &schema, &empty),
        Err(RootSchemaBackingError::UnknownFieldMetadataOwner)
    );
}
