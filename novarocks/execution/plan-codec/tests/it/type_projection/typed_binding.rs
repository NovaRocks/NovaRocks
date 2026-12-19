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

use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_plan_codec::host_projection_v2::AdmissionRefusal;
use novarocks_plan_codec::host_projection_v2::ProjectionFailure;
use novarocks_plan_codec::physical_type_v2::testkit::typed_binding::*;
use novarocks_plan_codec::physical_type_v2::*;
use novarocks_proto::physical_package_v2 as package;
use novarocks_proto::physical_type_v2 as wire;
use novarocks_proto::plan;
use novarocks_proto::value_type as logical;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::FunctionValueType;
use novarocks_scalar_types::ValueKind;
use novarocks_scalar_types::ValueLogicalType;
use novarocks_scalar_types::ValueTypeStorageHold;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

#[test]
fn typed_semantic_complete_mixed_row_names_and_nullability_round_trip() {
    let expected = FunctionValueType::new(
        DataType::Struct(
            vec![
                Field::new("ID", DataType::Int32, false),
                Field::new("", DataType::Utf8, true),
                Field::new("Note", DataType::Null, true),
            ]
            .into(),
        ),
        false,
    );
    let table = encode(&[(7, expected.clone())], &[]);
    let decoded = decode_type_table_pure(&table, limits(), &Control).unwrap();
    let result = decoded.value_type(7).unwrap();
    assert_eq!(result, &expected);
    let ValueKind::Struct(fields) = result.value_type().kind() else {
        panic!("ROW declaration");
    };
    assert_eq!(
        fields
            .iter()
            .map(|field| field.row_name())
            .collect::<Vec<_>>(),
        vec![Some("ID"), None, Some("Note")],
    );
    assert!(!fields[0].value_type().nullable());
    assert!(fields[1].value_type().nullable());
    let mut contradictory = table;
    let anonymous = contradictory
        .fields
        .iter_mut()
        .find(|field| field.name.is_empty())
        .unwrap();
    anonymous.name = "guessed_name".into();
    assert!(decode_type_table_pure(&contradictory, limits(), &Control).is_err());
}

#[test]
#[allow(deprecated)]
fn typed_semantic_external_metadata_and_dictionary_descriptors_remain_independent_facts() {
    let source = Arc::new(
        Field::new_dict(
            "source",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
            -29,
            true,
        )
        .with_metadata(HashMap::from([(
            novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.into(),
            "unknown-source-attribute".into(),
        )])),
    );
    let expected = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let table = encode(&[(0, expected.clone())], &[]);
    let decoded = decode_type_table_pure(&table, limits(), &Control).unwrap();
    assert_eq!(decoded.value_type(0), Some(&expected));
    assert!(decoded.field(u32::MAX).is_none());
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Encode).unwrap();
    let source_wire =
        encode_source_field_table_pure_in(&[(u32::MAX, &source)], limits(), &mut work).unwrap();
    work.finish().unwrap();
    let wire_source = source_wire
        .shape
        .as_ref()
        .unwrap()
        .fields
        .iter()
        .find(|field| field.id == u32::MAX)
        .unwrap();
    assert!(wire_source.logical_type_id.is_none());
    assert!(wire_source.value_binding_id.is_none());
    assert_eq!(source_wire.field_facts[0].dictionary_id, Some(-29));
    assert_eq!(source_wire.field_facts[0].dictionary_is_ordered, Some(true));
    assert_eq!(
        source_wire.field_facts[0].metadata[0].value,
        "unknown-source-attribute"
    );
    let mut request = |_: std::alloc::Layout| Ok::<(), CompileControlError>(());
    let mut opaque = |_: usize| Ok::<(), CompileControlError>(());
    let mut creation = novarocks_scalar_types::ValueSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    let source_decoded = decode_source_field_table_with_creator(
        &source_wire,
        65536,
        package_limits(),
        &mut creation,
        &mut work,
    )
    .unwrap();
    assert!(novarocks_scalar_types::arrow_fields_exact(
        source_decoded
            .field_observed(u32::MAX, &mut work)
            .unwrap()
            .unwrap(),
        &source
    ));
    work.finish().unwrap();
    assert!(decoded.field_execution_type(u32::MAX).is_none());
}

#[test]
fn typed_semantic_one_logical_definition_allows_multiple_exact_binding_layouts() {
    let small = FunctionValueType::new(DataType::Utf8, false);
    let large = FunctionValueType::new(DataType::LargeUtf8, false);
    let mut table = encode(
        &[(0, small.clone()), (1, large.clone())],
        &[
            (
                90,
                Arc::new(Field::new("large", DataType::LargeUtf8, false)),
            ),
            (91, Arc::new(Field::new("small", DataType::Utf8, false))),
        ],
    );
    let shared = table.value_types[0].logical_type_id;
    table.value_types[1].logical_type_id = shared;
    for field in &mut table.fields {
        field.logical_type_id = shared;
        field.value_binding_id = Some(if field.id == 90 { 1 } else { 0 });
    }
    let decoded = decode_type_table_pure(&table, limits(), &Control).unwrap();
    assert_eq!(decoded.field_execution_type(90), Some(&large));
    assert_eq!(decoded.field_execution_type(91), Some(&small));
    table
        .fields
        .iter_mut()
        .find(|field| field.id == 90)
        .unwrap()
        .value_binding_id = Some(0);
    assert!(decode_type_table_pure(&table, limits(), &Control).is_err());
}

#[test]
fn typed_semantic_unused_definitions_and_unbound_field_parameters_are_validated() {
    let table = encode(&[(0, FunctionValueType::new(DataType::Int64, false))], &[]);
    let mut bad = table.clone();
    bad.logical_types.push(logical::LogicalTypeDefinition {
        id: Some(u32::MAX),
        nullable: false,
        kind: Some(logical::logical_type_definition::Kind::ListItemTypeId(
            u32::MAX,
        )),
    });
    assert!(decode_type_table_pure(&bad, limits(), &Control).is_err());
    let mut bad = table.clone();
    bad.carriers.push(wire::CarrierTypeDefinition {
        id: 77,
        kind: Some(wire::carrier_type_definition::Kind::Primitive(
            plan::ArrowPrimitiveType::Int32 as i32,
        )),
    });
    bad.fields.push(wire::FieldDefinition {
        id: 77,
        name: "unused".into(),
        nullable: false,
        carrier_type_id: Some(77),
        logical_type_id: table.value_types[0].logical_type_id,
        ..Default::default()
    });
    assert!(decode_type_table_pure(&bad, limits(), &Control).is_err());
}

#[test]
fn typed_semantic_production_decode_holds_the_actual_creator_until_last_child_or_layout_exit() {
    struct Hold(Arc<AtomicUsize>);
    impl ValueTypeStorageHold for Hold {}
    impl Drop for Hold {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(AtomicUsize::new(0));
    let table = encode(&[(0, fixture())], &[]);
    let dto = package::FragmentPackage {
        types: Some(table),
        source_fields: Some(wire::SourceFieldTable {
            shape: Some(wire::TypeTable::default()),
            field_facts: vec![],
        }),
        ..Default::default()
    };
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Decode).unwrap();
    let decoded = decode_package_type_table_with_storage_observed(
        &dto,
        65536,
        ValueTypeStorageLifetime::held(Arc::new(Hold(dropped.clone()))),
        package_limits(),
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    let binding = decoded.value_type(0).unwrap().clone();
    let child = binding.value_type().child_type_at(0).unwrap().clone();
    let layout = binding.typed_binding().layout().clone();
    drop(decoded);
    drop(binding);
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    drop(child);
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    drop(layout);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn typed_semantic_shared_requests_preserve_every_original_host_refusal_without_publishing() {
    let value = fixture();
    let roots = [(0, &value)];
    let mut seen = Vec::new();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Encode).unwrap();
    encode_borrowed_type_table_writer_sources_with_host_in(
        &roots,
        &[],
        &[],
        65536,
        package_limits(),
        &mut |facts| {
            seen.push(*facts);
            Ok::<_, AdmissionRefusal<usize>>(())
        },
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    for stop in 0..seen.len() {
        let mut actual = Vec::new();
        let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Encode).unwrap();
        let result = encode_borrowed_type_table_writer_sources_with_host_in(
            &roots,
            &[],
            &[],
            65536,
            package_limits(),
            &mut |facts| {
                let at = actual.len();
                actual.push(*facts);
                if at == stop {
                    Err(AdmissionRefusal::Host(stop))
                } else {
                    Ok(())
                }
            },
            &mut work,
        );
        assert!(matches!(result,Err(ProjectionFailure::Host(at)) if at==stop));
        assert_eq!(actual, &seen[..=stop]);
    }
}
