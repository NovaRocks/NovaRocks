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
use crate::physical_type_v2::testkit::source_fields::*;
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::CompilePhase;
use prost::Message;
use std::sync::Arc;

#[test]
fn execution_field_association_preserves_nested_domain_and_source_separation() {
    let ty = associated_value();
    let execution = Arc::new(Field::new("output", ty.data_type().clone(), ty.nullable()));
    let source = Arc::new(Field::new("source", DataType::Utf8, true));
    let values = [(u32::MAX, &ty)];
    let fields = [
        BorrowedFieldTypeRoot {
            id: 0,
            field: &execution,
            value_type_id: Some(u32::MAX),
        },
        BorrowedFieldTypeRoot {
            id: u32::MAX,
            field: &source,
            value_type_id: None,
        },
    ];
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Encode).unwrap();
    let encoded = encode_borrowed_type_table_associated_sources_pure_in(
        &values,
        &fields,
        TypeProjectionLimits {
            max_definitions: 32,
            max_expanded_nodes: 256,
            max_string_bytes: 4096,
        },
        &mut work,
    )
    .unwrap();
    let wire = encoded.as_wire();
    let output = wire.fields.iter().find(|field| field.id == 0).unwrap();
    assert_eq!(output.value_binding_id, Some(u32::MAX));
    assert_eq!(output.logical_type_id, Some(u32::MAX));
    let source_shape_field = wire
        .fields
        .iter()
        .find(|field| field.id == u32::MAX)
        .unwrap();
    assert_eq!(
        (
            source_shape_field.value_binding_id,
            source_shape_field.logical_type_id
        ),
        (None, None)
    );
    let source_fields = [(u32::MAX, &source)];
    let source_wire = encode_source_field_table_pure_in(
        &source_fields,
        TypeProjectionLimits {
            max_definitions: 32,
            max_expanded_nodes: 256,
            max_string_bytes: 4096,
        },
        &mut work,
    )
    .unwrap();
    assert!(
        source_wire
            .shape
            .as_ref()
            .unwrap()
            .fields
            .iter()
            .all(|field| field.logical_type_id.is_none() && field.value_binding_id.is_none())
    );
    assert!(std::ptr::eq(
        encoded
            .field_execution_type_observed(0, &mut work)
            .unwrap()
            .unwrap(),
        &ty
    ));
    assert!(
        encoded
            .field_execution_type_observed(u32::MAX, &mut work)
            .unwrap()
            .is_none()
    );
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    let decoded = decode::decode(
        wire,
        TypeProjectionLimits {
            max_definitions: 32,
            max_expanded_nodes: 256,
            max_string_bytes: 4096,
        },
        &mut work,
    );
    // A generic pure TypeTable owner validates the same explicit semantic refs.
    let decoded = decoded.unwrap();
    assert_eq!(decoded.value_type(u32::MAX), Some(&ty));
    assert_eq!(decoded.field_execution_type(0), Some(&ty));
    decoded
        .validate_source_field_root_observed(u32::MAX, &mut work)
        .unwrap();
    assert!(
        decoded
            .validate_source_field_root_observed(0, &mut work)
            .is_err()
    );
}

#[test]
fn source_role_refuses_nested_execution_ref_below_unpaired_root() {
    let ty = associated_value();
    let field = Arc::new(Field::new("output", ty.data_type().clone(), true));
    let values = [(u32::MAX, &ty)];
    let fields = [BorrowedFieldTypeRoot {
        id: 0,
        field: &field,
        value_type_id: Some(u32::MAX),
    }];
    let limits = TypeProjectionLimits {
        max_definitions: 32,
        max_expanded_nodes: 256,
        max_string_bytes: 4096,
    };
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Encode).unwrap();
    let mut table =
        encode_borrowed_type_table_associated_sources_pure_in(&values, &fields, limits, &mut work)
            .unwrap()
            .into_wire();
    let root = table.fields.iter_mut().find(|field| field.id == 0).unwrap();
    root.logical_type_id = None;
    root.value_binding_id = None;
    // The actual child reference remains legitimate in this mixed namespace;
    // this root cannot lend that graph as independent source-shape facts.
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    let decoded = decode::decode(&table, limits, &mut work).unwrap();
    assert!(decoded.field_execution_type(0).is_none());
    assert!(matches!(
        decoded.validate_source_field_root_observed(0, &mut work),
        Err(TypeCodecError::InvalidShape(
            "source-only field graph contains execution references"
        ))
    ));
}
