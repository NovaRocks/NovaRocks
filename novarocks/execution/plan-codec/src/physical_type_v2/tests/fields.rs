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
use crate::physical_type_v2::testkit::fields::*;
use arrow::datatypes::DataType;
use arrow::datatypes::Field;
use novarocks_proto::physical_type_v2 as wire;
use novarocks_scalar_types::CompileCheckpoints;
use novarocks_scalar_types::CompilePhase;
use novarocks_scalar_types::FunctionValueType;
use novarocks_scalar_types::ValueLogicalType;
use novarocks_scalar_types::ValueSchemaCreation;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

fn source_encode(
    fields: &[(u32, Arc<Field>)],
    limits: TypeProjectionLimits,
    scope: &Scope,
) -> Result<wire::SourceFieldTable, TypeCodecError> {
    let roots: Vec<_> = fields.iter().map(|(id, field)| (*id, field)).collect();
    let mut work = CompileCheckpoints::try_new(scope, CompilePhase::Encode)?;
    let result = encode_source_field_table_pure_in(&roots, limits, &mut work);
    finish(work, result)
}

fn source_decode(table: &wire::SourceFieldTable, scope: &Scope) -> DecodedSourceFieldTable {
    use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
    let mut exact = |_: std::alloc::Layout| Ok::<(), ()>(());
    let mut opaque = |_: usize| Ok::<(), ()>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut exact, &mut opaque);
    let mut work = CompileCheckpoints::try_new(scope, CompilePhase::Decode).unwrap();
    let decoded = decode_source_field_table_input_derived_with_creator(
        table,
        crate::physical_type_v2::testkit::source_fields::source_bytes(table),
        &mut creation,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    decoded
}

#[test]
fn authored_root_field_keeps_complete_identity_without_inferred_logical_metadata() {
    let original = Arc::new(
        Field::new("真实根", DataType::Utf8, true)
            .with_metadata(HashMap::from([("source".into(), "原样".into())])),
    );
    let value = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let table = encode_type_table(&[(7, value)], envelope(), &Scope::default()).unwrap();
    let decoded = decode_type_table(&table, envelope(), &Scope::default()).unwrap();
    let source = source_encode(
        &[(u32::MAX, original.clone())],
        envelope(),
        &Scope::default(),
    )
    .unwrap();
    let scope = Scope::default();
    let fields = source_decode(&source, &scope);
    let mut work = CompileCheckpoints::try_new(&scope, CompilePhase::Decode).unwrap();
    let field = fields.field_observed(u32::MAX, &mut work).unwrap().unwrap();
    assert!(novarocks_scalar_types::arrow_fields_exact(&original, field));
    assert_eq!(
        decoded.value_type(7).unwrap().logical_type(),
        ValueLogicalType::Json
    );
    assert_eq!(field.metadata(), original.metadata());
}

#[test]
#[allow(deprecated)]
fn sparse_authored_ids_reserve_zero_max_and_nested_occurrences_preserve_dictionary_facts() {
    let dictionary = Arc::new(
        Field::new_dict(
            "dictionary",
            DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
            false,
            -99,
            true,
        )
        .with_metadata(HashMap::from([("k".into(), "v".into())])),
    );
    let nested = field(
        "root",
        DataType::Struct(
            vec![
                dictionary.clone(),
                field("list", DataType::List(field("item", DataType::Int32))),
            ]
            .into(),
        ),
    );
    let roots = [
        (0, nested.clone()),
        (1, dictionary.clone()),
        (u32::MAX, field("last", DataType::Null)),
    ];
    let values = [(0, FunctionValueType::new(DataType::Int64, false))];
    let table = source_encode(&roots, envelope(), &Scope::default()).unwrap();
    let shape = table.shape.as_ref().unwrap();
    let ids: BTreeSet<_> = shape.fields.iter().map(|f| f.id).collect();
    assert_eq!(ids.len(), shape.fields.len());
    assert!(ids.contains(&0) && ids.contains(&1) && ids.contains(&u32::MAX) && ids.contains(&2));
    assert!(shape.fields.len() < 16);
    let scope = Scope::default();
    let decoded = source_decode(&table, &scope);
    let mut work = CompileCheckpoints::try_new(&scope, CompilePhase::Decode).unwrap();
    for (id, original) in roots {
        assert!(novarocks_scalar_types::arrow_fields_exact(
            &original,
            decoded.field_observed(id, &mut work).unwrap().unwrap()
        ));
    }
    assert_eq!(
        decoded
            .field_observed(1, &mut work)
            .unwrap()
            .unwrap()
            .dict_id(),
        Some(-99)
    );
    assert_eq!(
        decoded
            .field_observed(1, &mut work)
            .unwrap()
            .unwrap()
            .dict_is_ordered(),
        Some(true)
    );
    let value_table = encode_type_table(&values, envelope(), &Scope::default()).unwrap();
    let value_decoded = decode_type_table(&value_table, envelope(), &Scope::default()).unwrap();
    assert_eq!(
        value_decoded.value_type(0).unwrap().data_type(),
        &DataType::Int64
    );
}

#[test]
fn explicit_root_counts_and_utf8_bytes_have_exact_independent_envelopes() {
    let fields = [(
        u32::MAX,
        Arc::new(
            Field::new("名", DataType::Utf8, false)
                .with_metadata(HashMap::from([("a".into(), "雪".into())])),
        ),
    )];
    let exact = TypeProjectionLimits {
        max_definitions: 2,
        max_expanded_nodes: 2,
        max_string_bytes: 7,
    };
    let table = source_encode(&fields, exact, &Scope::default()).unwrap();
    assert_eq!(
        (
            table.shape.as_ref().unwrap().carriers.len(),
            table.shape.as_ref().unwrap().fields.len(),
            table.shape.as_ref().unwrap().value_types.len()
        ),
        (1, 1, 0)
    );
    for limits in [
        TypeProjectionLimits {
            max_definitions: 1,
            ..exact
        },
        TypeProjectionLimits {
            max_expanded_nodes: 1,
            ..exact
        },
        TypeProjectionLimits {
            max_string_bytes: 6,
            ..exact
        },
    ] {
        assert!(matches!(
            source_encode(&fields, limits, &Scope::default()),
            Err(TypeCodecError::InvalidShape(_))
        ));
    }
}
