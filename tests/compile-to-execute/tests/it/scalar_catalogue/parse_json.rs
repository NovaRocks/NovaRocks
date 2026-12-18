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
//! Actual original corpus call subtree with folding disabled.
//! The corpus outer Json -> Struct conversion already fails in Original and is a separate gate.
use arrow::datatypes::DataType;
use novarocks_expression_types::ExprKind;
use novarocks_physical_plan::StaticFunctionArgument;

use novarocks_scalar_types::{
    CharacterKind, CharacterType, FunctionArgumentType, FunctionValueType, ValueKind, ValueLayout,
    ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
const SQL: &str = "SELECT json_parse('[1,2,3]') AS parsed";
fn check() {
    let source = novarocks_sql_testkit::sql_source_with_declared_fields_in(
        crate::fixtures::product_functions(),
        SQL,
        &[],
    );
    let mut count = 0;
    for fragment in source.plan().fragments().values() {
        for (_source_node, unit, id, node) in novarocks_sql_testkit::unit_definitions(fragment) {
            let ExprKind::FunctionCall { function, args } = &node.kind else {
                continue;
            };
            if function.function_id.as_str() != "builtin.scalar/json_parse/v1" {
                continue;
            }
            let request = unit.requests().get(id).unwrap();
            assert_eq!(request.logical_argument_count, 1);
            assert_eq!(request.arguments.len(), 1);
            assert_eq!(args.len(), 1);
            let StaticFunctionArgument::Value { value_type, .. } = &request.arguments[0] else {
                panic!("original Value channel")
            };
            let storage = ValueTypeStorageLifetime::pure();
            let literal = ValueTypeRef::try_new(
                ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 7).unwrap()),
                false,
                storage.clone(),
            )
            .unwrap();
            let layout = ValueLayout::try_new(&DataType::Utf8View, storage).unwrap();
            assert_eq!(
                value_type,
                &FunctionValueType::try_from_value(literal, layout).unwrap()
            );
            assert_eq!(
                function.argument_types.as_ref(),
                [FunctionArgumentType::Value(value_type.clone())]
            );
            assert_eq!(&unit.definition(args[0]).unwrap().ty, value_type);
            let result = FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                false,
                ValueLogicalType::Json,
            )
            .unwrap();
            assert_eq!(function.result_type, result);
            assert_eq!(node.ty, result);
            eprintln!(
                "PARSE_JSON actual kept call mode=compiled fragment={:?} definition={id:?} selected={function:?} request={request:?} children={args:?}",
                fragment.id()
            );
            count += 1;
        }
    }
    assert_eq!(
        count, 1,
        "same original corpus call subtree survives with folding disabled"
    );
}

#[test]
fn parse_json_actual_candidate_sql_kept_call_source() {
    check()
}
