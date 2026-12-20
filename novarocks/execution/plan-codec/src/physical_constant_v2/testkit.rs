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

//! Identical Arrow inputs for record decoding and host-controlled encoding.

use arrow::array::{
    ArrayRef, DictionaryArray, FixedSizeListArray, Int8Array, Int32Array, StringArray,
};
use arrow::datatypes::{DataType, Field, Int8Type};
use std::sync::Arc;

pub fn dictionary_and_fixed_list() -> [ArrayRef; 2] {
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![0i8, 1]),
            Arc::new(StringArray::from(vec!["a", "b"])),
        )
        .unwrap(),
    );
    let fixed: ArrayRef = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        1,
        Arc::new(Int32Array::from(vec![1, 2])),
        None,
    ));
    [dictionary, fixed]
}
