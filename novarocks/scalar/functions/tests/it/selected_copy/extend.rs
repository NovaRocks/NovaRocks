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

use arrow_array::{Array, ArrayRef, FixedSizeListArray, Int64Array, UnionArray};
use arrow_schema::{DataType, Field, UnionFields};
use novarocks_functions::selected_copy::{CopyError, preflight_extend};
use std::sync::Arc;

#[test]
fn dense_union_extend_bounds_first_child_null_padding_and_nested_fixed_list() {
    let fields = UnionFields::try_new(
        [7, 3],
        [
            Arc::new(Field::new("first", DataType::Int64, true)),
            Arc::new(Field::new("second", DataType::Int64, true)),
        ],
    )
    .unwrap();
    let source = UnionArray::try_new(
        fields,
        vec![7_i8, 3].into(),
        Some(vec![0_i32, 0].into()),
        vec![
            Arc::new(Int64Array::from(vec![Some(11)])) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(22)])) as ArrayRef,
        ],
    )
    .unwrap();
    let maximum = i32::MAX as usize;
    // No large output is allocated: these exercise the numeric preflight
    // against two actual source rows and the library's declared child order.
    preflight_extend(&source, 0, 1, maximum - 1, maximum, |_| Ok(())).unwrap();
    assert!(matches!(
        preflight_extend(&source, 0, 1, maximum, maximum + 1, |_| Ok(())),
        Err(CopyError::Extent(_))
    ));
    preflight_extend(&source, 1, 1, maximum, maximum + 1, |_| Ok(())).unwrap();
    let nested = FixedSizeListArray::try_new(
        Arc::new(Field::new("item", source.data_type().clone(), true)),
        2,
        Arc::new(source),
        None,
    )
    .unwrap();
    let exact = (maximum - 1) / 2;
    preflight_extend(&nested, 0, 1, exact, exact + 1, |_| Ok(())).unwrap();
    assert!(matches!(
        preflight_extend(&nested, 0, 1, exact + 1, exact + 2, |_| Ok(())),
        Err(CopyError::Extent(_))
    ));
    for cause in super::fixtures::failures() {
        let mut calls = 0;
        assert!(matches!(
            preflight_extend(&nested, 0, 1, exact + 1, exact + 2, |_| {
                calls += 1;
                Err(cause.clone())
            }),
            Err(CopyError::Control(actual)) if actual == cause
        ));
        assert_eq!(calls, 1);
    }
}
