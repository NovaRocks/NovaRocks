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
use novarocks_physical_plan::NodeKind;
use novarocks_scalar_types::{JSON_GROUP_REPRESENTATIVE_ID, ValueLogicalType};
use novarocks_sql_testkit::sql_source_in;

#[test]
fn json_grouping_freezes_identity_keys_and_publishes_original_value_types() {
    let source = sql_source_in(
        installed![Collection, Json, Aggregate],
        "WITH input AS (SELECT json_parse(k) AS j FROM fixture)
         SELECT j, count(*) AS n FROM input GROUP BY j",
        DataType::Utf8,
    );
    let plan = source.plan();
    let mut representative_calls = 0;
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let NodeKind::Aggregate {
                group_by, calls, ..
            } = &node.kind
            else {
                continue;
            };
            for call in calls {
                if call.binding.function.function_id.as_str() != JSON_GROUP_REPRESENTATIVE_ID {
                    continue;
                }
                representative_calls += 1;
                assert_eq!(group_by.len(), 1);
                let identity = fragment
                    .root_expression(node.id, group_by[0].0)
                    .expect("original grouping input root");
                assert_eq!(identity.ty.logical_type(), ValueLogicalType::Physical);
                assert_eq!(identity.ty.data_type(), &DataType::BinaryView);
                assert!(!call.binding.function.result_type.nullable());
                assert_eq!(
                    call.binding
                        .function
                        .result_type
                        .value_type()
                        .child_type_at(0)
                        .unwrap()
                        .domain(),
                    Some(ValueLogicalType::Json),
                );
            }
        }
    }
    assert!(representative_calls > 0);
    let fields = &plan.result_port().expect("grouping result").fields;
    assert_eq!(fields.len(), 2);
    assert_eq!(fields[0].ty.logical_type(), ValueLogicalType::Json);
    assert_eq!(fields[0].ty.data_type(), &DataType::LargeBinary);
    assert_eq!(fields[1].ty.data_type(), &DataType::Int64);
}

#[test]
fn json_grouping_uses_a_single_representative_with_two_same_type_fields() {
    let source = sql_source_in(installed![Text, Collection, Json, Aggregate],
        "WITH input AS (SELECT json_parse(k) AS a, json_parse(concat('[', k, ']')) AS b FROM fixture)
         SELECT b, a FROM input GROUP BY a, b",
        DataType::Utf8,
    );
    let plan = source.plan();
    let mut found = false;
    for fragment in plan.fragments().values() {
        for node in fragment.nodes().values() {
            let NodeKind::Aggregate {
                group_by, calls, ..
            } = &node.kind
            else {
                continue;
            };
            for call in calls {
                if call.binding.function.function_id.as_str() != JSON_GROUP_REPRESENTATIVE_ID {
                    continue;
                }
                found = true;
                assert_eq!(group_by.len(), 2);
                let row = &call.binding.function.result_type;
                assert!(!row.nullable());
                for ordinal in [0, 1] {
                    assert_eq!(
                        row.value_type().child_type_at(ordinal).unwrap().domain(),
                        Some(ValueLogicalType::Json)
                    );
                }
                assert!(row.value_type().child_type_at(2).is_none());
            }
        }
    }
    assert!(found);
    let fields = &plan.result_port().unwrap().fields;
    assert_eq!(fields.len(), 2);
    for field in fields.iter() {
        assert_eq!(field.ty.logical_type(), ValueLogicalType::Json);
    }
}
