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
use novarocks_plan_codec::physical_type_v2::testkit::sources::*;
use novarocks_plan_codec::physical_type_v2::*;
use novarocks_scalar_types::FunctionValueType;
use std::sync::Arc;

#[test]
fn source_token_wrappers_use_exact_same_dto_and_single_phase_work() {
    let values = [(
        u32::MAX,
        FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
    )];
    let root = Arc::new(Field::new("original", DataType::Int32, true));
    let fields = [(0, Arc::clone(&root)), (u32::MAX, root)];
    let token_control = Control::default();
    let token = encode_type_table_sources(&values, &fields, limits(), &token_control).unwrap();
    let original_control = Control::default();
    let original =
        encode_type_table_with_fields(&values, &fields, limits(), &original_control).unwrap();
    assert_eq!(token.as_wire(), &original);
    assert_eq!(
        *token_control.trace.lock().unwrap(),
        *original_control.trace.lock().unwrap()
    );
    assert_eq!(token.into_wire(), original);
    let source_control = Control::default();
    let source = encode_type_table_sources(&values, &[], limits(), &source_control).unwrap();
    let old_control = Control::default();
    assert_eq!(
        source.into_wire(),
        encode_type_table(&values, limits(), &old_control).unwrap()
    );
    assert_eq!(
        *source_control.trace.lock().unwrap(),
        *old_control.trace.lock().unwrap()
    );
}
