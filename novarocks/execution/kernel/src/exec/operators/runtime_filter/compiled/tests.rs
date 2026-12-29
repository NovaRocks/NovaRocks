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

use super::super::tests::membership_application_fixture;
use super::*;
use crate::runtime::runtime_state::RuntimeState;
use arrow::array::Int32Array;

#[test]
fn compiled_membership_keeps_empty_and_all_hit_chunks_and_filters_in_input_order() {
    let state = RuntimeState::default();
    for (values, expected) in [
        (vec![], Some(vec![])),
        (vec![2; 65], Some(vec![2; 65])),
        (vec![1; 65], None),
        (vec![2, 1, 2, 3], Some(vec![2, 2])),
    ] {
        let (mut keys, input, snapshot) = membership_application_fixture(&state, &values);
        let original = Arc::clone(&input.columns()[0]);
        let array = keys.evaluate_key(0, &input).unwrap();
        let RuntimeFilterApplication::Evaluated { output, effect } =
            keys.apply_snapshot(input, &array, &snapshot).unwrap()
        else {
            panic!("a published membership snapshot must be evaluated")
        };
        assert_eq!(effect.binding_id(), snapshot.binding_id());
        assert_eq!(effect.logical_version(), snapshot.logical_version());
        assert_eq!(effect.input_rows(), values.len() as u64);
        assert_eq!(
            effect.output_rows(),
            expected.as_ref().map_or(0, Vec::len) as u64
        );
        match expected {
            None => assert!(output.is_none()),
            Some(rows) => {
                let output = output.unwrap();
                let column = &output.columns()[0];
                if values.len() == rows.len() {
                    assert!(Arc::ptr_eq(&original, column));
                }
                let actual = column.as_any().downcast_ref::<Int32Array>().unwrap();
                assert_eq!(actual.values().as_ref(), rows.as_slice());
            }
        }
    }
}
