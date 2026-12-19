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

//! Measure actual allocations with the library request recorder during preflight.
use super::*;
use arrow_array::types::Int32Type;
use arrow_array::{
    BinaryArray, DictionaryArray, Int32Array, Int64Array, StringArray, StringViewArray,
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::sync::Arc;

#[test]
fn flat_concat_preflight_scratch_covers_original_allocations() {
    use crate::fixtures::requests::measured;

    let packed: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&b"first"[..]), None]));
    let view: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("a value in the original external buffer"),
        None,
    ]));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), None]),
            Arc::new(StringArray::from(vec![Some("the original value"), None])),
        )
        .unwrap(),
    );
    let number: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
    for array in [&packed, &view, &dictionary, &number] {
        for count in [2, 9, 33, 65] {
            let sources = std::iter::repeat_n(array, count).collect::<Vec<_>>();
            let mut request = |_| Ok::<_, &'static str>(());
            let mut opaque = |_| Ok::<_, &'static str>(());
            let mut temporary = ValueSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut opaque,
            );
            let mut request = |_| Ok::<_, &'static str>(());
            let mut opaque = |_| Ok::<_, &'static str>(());
            let mut retained = ValueSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut opaque,
            );
            let (bound, quote) = measured(|| {
                flat_concat_preflight_scratch_upper(array.data_type(), count, 0)
                    .unwrap()
                    .unwrap()
            });
            assert_eq!(quote, (0, 0, 0, 0));
            let (facts, actual) = measured(|| {
                preflight_concat_structure_construction(
                    &sources,
                    &mut temporary,
                    &mut retained,
                    &mut |_| Ok(()),
                )
            });
            facts.unwrap();
            assert!(
                actual.2 <= bound,
                "{:?}: {} > {bound}",
                array.data_type(),
                actual.2
            );
            assert_eq!(actual.3, 0, "preflight returned only its numeric facts");
        }
    }
    assert_eq!(
        flat_concat_preflight_scratch_upper(&DataType::Int64, 2, 512).unwrap(),
        Some(0)
    );
    assert_eq!(
        flat_concat_preflight_scratch_upper(&DataType::FixedSizeBinary(4), 2, 0).unwrap(),
        None
    );
    assert!(flat_concat_preflight_scratch_upper(&DataType::Utf8View, usize::MAX, 0).is_err());
}
