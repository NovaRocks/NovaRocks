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
use crate::runtime::layout_probe::LayoutProbe;
use arrow::array::{Int32Builder, Int64Array, MapBuilder, MapFieldNames, NullArray, StringBuilder};
use arrow::datatypes::{Field, Fields};
use arrow_buffer::{NullBuffer, OffsetBuffer};

fn assert_canonical_round_trip(array: ArrayRef) {
    let tracker = LayoutProbe::new("canonical-key-test");
    let allocator = AggregateAllocator::new(Arc::clone(&tracker));
    let encoded = (0..array.len())
        .map(|row| encode_group_key_row_tracked(&array, row, allocator.clone()))
        .collect::<Result<Vec<_>, _>>()
        .expect("encode canonical keys");
    let borrowed = encoded
        .iter()
        .map(|value| value.as_ref().map(|value| value.as_slice()))
        .collect::<Vec<_>>();
    let decoded = decode_group_key_rows(array.data_type(), &borrowed).expect("decode keys");
    assert_eq!(decoded.as_ref(), array.as_ref());
    for (row, encoded) in borrowed.iter().copied().enumerate() {
        if let Some(encoded) = encoded {
            assert!(
                canonical_group_key_equals(&array, row, encoded).expect("compare canonical key")
            );
        }
    }
    drop(encoded);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn canonical_complex_keys_round_trip_list_struct_and_map() {
    let null_list = Arc::new(ListArray::new(
        Arc::new(Field::new("item", DataType::Null, true)),
        OffsetBuffer::new(vec![0, 0, 1, 1].into()),
        Arc::new(NullArray::new(1)),
        Some(NullBuffer::from(vec![true, true, false])),
    )) as ArrayRef;
    assert_canonical_round_trip(null_list);

    let list = Arc::new(ListArray::new(
        Arc::new(Field::new("item", DataType::Int64, true)),
        OffsetBuffer::new(vec![0, 2, 4, 4].into()),
        Arc::new(Int64Array::from(vec![Some(1), None, Some(1), None])),
        Some(NullBuffer::from(vec![true, true, false])),
    )) as ArrayRef;
    assert_canonical_round_trip(list);

    let fields = Fields::from(vec![
        Arc::new(Field::new("id", DataType::Int32, true)),
        Arc::new(Field::new("name", DataType::Utf8, true)),
    ]);
    let struct_array = Arc::new(StructArray::new(
        fields,
        vec![
            Arc::new(Int32Array::from(vec![Some(7), Some(7), None])),
            Arc::new(StringArray::from(vec![Some("x"), Some("x"), None])),
        ],
        Some(NullBuffer::from(vec![true, true, false])),
    )) as ArrayRef;
    assert_canonical_round_trip(struct_array);

    let mut builder = MapBuilder::new(
        Some(MapFieldNames {
            entry: "entries".to_string(),
            key: "key".to_string(),
            value: "value".to_string(),
        }),
        Int32Builder::new(),
        StringBuilder::new(),
    );
    for row in [Some(&[(1, "a")][..]), Some(&[(1, "a")][..]), None] {
        if let Some(entries) = row {
            for (key, value) in entries {
                builder.keys().append_value(*key);
                builder.values().append_value(*value);
            }
            builder.append(true).expect("append map row");
        } else {
            builder.append(false).expect("append null map row");
        }
    }
    assert_canonical_round_trip(Arc::new(builder.finish()));
}
