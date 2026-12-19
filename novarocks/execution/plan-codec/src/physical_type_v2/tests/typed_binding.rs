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

use super::super::*;
use crate::physical_type_v2::testkit::typed_binding::*;
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_proto::physical_package_v2 as package;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::FunctionValueType;
use novarocks_scalar_types::ValueLogicalType;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::collections::HashMap;

#[test]
fn typed_semantic_complete_recursive_binding_and_physical_only_map_wrapper_round_trip() {
    let expected = fixture();
    let table = encode(&[(u32::MAX, expected.clone())], &[]);
    assert!(!table.logical_types.is_empty());
    assert!(table.value_types[0].logical_type_id.is_some());
    for field in &table.fields {
        assert!(field.value_binding_id.is_none());
        if field.name == "entries" {
            assert!(field.logical_type_id.is_none());
        } else {
            assert!(field.logical_type_id.is_some());
        }
    }
    let decoded = decode_type_table_pure(&table, limits(), &Control).unwrap();
    for field in decoded.fields.values() {
        assert!(field.metadata().as_arc().is_none());
        #[allow(deprecated)]
        {
            assert_eq!(field.dict_id(), None);
            assert_eq!(field.dict_is_ordered(), None);
        }
    }
    assert_eq!(decoded.value_type(u32::MAX), Some(&expected));
    let mut wrong = table.clone();
    let item = wrong
        .fields
        .iter_mut()
        .find(|field| field.name == "item")
        .unwrap();
    item.logical_type_id = table.value_types[0].logical_type_id;
    assert!(decode_type_table_pure(&wrong, limits(), &Control).is_err());
}

#[test]
fn typed_semantic_writer_pairs_its_explicit_binding_while_preserving_source_metadata() {
    use novarocks_connector_types as c;
    let expected = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let source =
        Field::new("input", DataType::LargeBinary, false).with_metadata(HashMap::from([(
            novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.into(),
            "external-fact".into(),
        )]));
    let binding = c::ConnectorWriteFieldBinding::try_new_typed(
        c::ConnectorWriteFieldToken::from_bytes([3; 32]),
        source.clone(),
        expected.clone(),
    )
    .unwrap();
    let recipe = super::sender::draft(c::ConnectorWriteInputShape::Data {
        fields: vec![binding],
    });
    let ids = [u32::MAX];
    let value_ids = [0];
    let roots = [WriterTypeSource::new_with_value_ids(
        &recipe, &ids, &value_ids,
    )];
    let values = [(0, &expected)];
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Encode).unwrap();
    let encoded = encode_borrowed_type_namespaces_sources_in(
        &values,
        &[],
        &[],
        &roots,
        65536,
        package_limits(),
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    let (table, source_table) = encoded.into_namespaces();
    let source_table = source_table.unwrap();
    work.finish().unwrap();
    let field = source_table
        .shape
        .as_ref()
        .unwrap()
        .fields
        .iter()
        .find(|field| field.id == u32::MAX)
        .unwrap();
    assert!(field.logical_type_id.is_none() && field.value_binding_id.is_none());
    assert_eq!(
        source_table
            .field_facts
            .iter()
            .find(|facts| facts.field_id == Some(u32::MAX))
            .unwrap()
            .metadata[0]
            .value,
        "external-fact"
    );
    let dto = package::FragmentPackage {
        types: Some(table),
        source_fields: Some(source_table),
        writes: vec![package::FrozenWriterRecipe {
            input: Some(package::ConnectorWriteInputShape {
                kind: Some(package::connector_write_input_shape::Kind::Data(
                    package::ConnectorWriteDataInput {
                        fields: vec![package::ConnectorWriteFieldBinding {
                            storage_value_type_id: None,
                            source_field_id: Some(u32::MAX),
                            value_type_id: Some(0),
                            field_token: vec![3; 32],
                        }],
                    },
                )),
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    let decoded = decode_package_type_table_with_storage_observed(
        &dto,
        65536,
        ValueTypeStorageLifetime::default(),
        package_limits(),
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    assert_eq!(decoded.value_type(0), Some(&expected));
    assert!(decoded.field_execution_type(u32::MAX).is_none());
    assert!(novarocks_scalar_types::arrow_fields_exact(
        decoded.source_field(u32::MAX).unwrap(),
        &source
    ));
}
