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
use novarocks_plan_codec::physical_type_v2::testkit::fields::*;
use novarocks_plan_codec::physical_type_v2::*;
use novarocks_scalar_types::CompileControlError;
use novarocks_scalar_types::FunctionValueType;

#[test]
fn duplicate_authored_field_ids_refuse_but_value_and_field_namespaces_remain_independent() {
    let fields = [
        (7, field("a", DataType::Int32)),
        (7, field("b", DataType::Int64)),
    ];
    assert!(matches!(
        encode_type_table_with_fields(&[], &fields, envelope(), &Scope::default()),
        Err(TypeCodecError::InvalidShape(_))
    ));
    let table = encode_type_table_with_fields(
        &[(7, FunctionValueType::new(DataType::Int64, false))],
        &fields[..1],
        envelope(),
        &Scope::default(),
    )
    .unwrap();
    let decoded = decode_type_table(&table, envelope(), &Scope::default()).unwrap();
    assert_eq!(decoded.field(7).unwrap().data_type(), &DataType::Int32);
    assert_eq!(decoded.value_type(7).unwrap().data_type(), &DataType::Int64);
}

#[test]
fn long_root_name_is_preserved_and_logical_depth_is_checked() {
    let long_name = field(&"x".repeat(1024 + 1), DataType::Utf8);
    assert!(
        encode_type_table_with_fields(&[], &[(0, long_name)], envelope(), &Scope::default())
            .is_ok()
    );
    let mut ty = DataType::Int32;
    for _ in 0..64 {
        ty = DataType::List(field("item", ty));
    }
    assert!(
        encode_type_table_with_fields(
            &[],
            &[(0, field("root", ty))],
            envelope(),
            &Scope::default()
        )
        .is_err()
    );
}

#[test]
fn authored_field_control_refusals_preserve_entry_quantum_tail_and_ordinary_error_category() {
    let fields: Vec<_> = (0..321).map(|i| (i, field("f", DataType::Int64))).collect();
    let original = Scope::default();
    encode_type_table_with_fields(&[], &fields, envelope(), &original).unwrap();
    let events = original.events.into_inner().unwrap();
    assert_eq!(events[0], 0);
    assert!(events.contains(&256));
    assert!(events.iter().any(|n| *n > 0 && *n < 256));
    for error in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 0..events.len() {
            let scope = Scope {
                fail: Some((at, error.clone())),
                ..Scope::default()
            };
            assert!(
                matches!(encode_type_table_with_fields(&[], &fields, envelope(), &scope), Err(TypeCodecError::Control(actual)) if actual==error)
            );
        }
        let duplicate = [
            (0, field("a", DataType::Int32)),
            (0, field("b", DataType::Int64)),
        ];
        let baseline = Scope::default();
        assert!(encode_type_table_with_fields(&[], &duplicate, envelope(), &baseline).is_err());
        let count = baseline.events.into_inner().unwrap().len();
        let tail = Scope {
            fail: Some((count - 1, error.clone())),
            ..Scope::default()
        };
        assert!(
            matches!(encode_type_table_with_fields(&[], &duplicate, envelope(), &tail), Err(TypeCodecError::Control(actual)) if actual==error)
        );
    }
}

#[test]
fn empty_authored_fields_keep_existing_value_type_projection_unchanged() {
    let values = [(
        u32::MAX,
        FunctionValueType::new(DataType::List(field("item", DataType::Int64)), true),
    )];
    let previous = encode_type_table(&values, envelope(), &Scope::default()).unwrap();
    let explicit =
        encode_type_table_with_fields(&values, &[], envelope(), &Scope::default()).unwrap();
    assert_eq!(previous, explicit);
}
