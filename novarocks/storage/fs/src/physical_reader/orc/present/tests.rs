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

use bytes::Bytes;

use super::*;

fn stream(data: &'static [u8]) -> Packets {
    Packets {
        source: Decompressor::new(Bytes::from_static(data), None, vec![]),
        remaining: 0,
    }
}

#[test]
fn packet_bits_survive_batch_and_packet_boundaries() {
    let mut bits = stream(&[0xfe, 0xcf, 0xf0, 0x00, 0xff]);
    bits.consume(7).unwrap();
    bits.consume(0).unwrap();
    bits.consume(11).unwrap();
    bits.consume(22).unwrap();
    assert_eq!(bits.consume(1).unwrap_err().kind(), FileErrorKind::Corrupt);
}

#[test]
fn present_requires_the_entire_repetition_or_literal_packet() {
    for input in [&[][..], &[0x00], &[0xfe, 0xff]] {
        let mut bits = stream(input);
        assert_eq!(bits.consume(1).unwrap_err().kind(), FileErrorKind::Corrupt);
    }
}

#[test]
fn struct_children_consume_only_valid_parents_but_lists_use_child_counts() {
    use arrow::array::{Int32Array, ListArray, StructArray};
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::{Field, Int32Type};
    use std::sync::Arc;

    let child = Arc::new(Int32Array::from(vec![1; 9]));
    let parent = StructArray::new(
        vec![Arc::new(Field::new("x", DataType::Int32, true))].into(),
        vec![child],
        Some(NullBuffer::from(vec![
            true, true, false, true, true, true, true, true, true,
        ])),
    );
    let mut present = Present {
        nodes: vec![None, Some(stream(&[0xff, 0xff]))],
    };
    present.check(&[Arc::new(parent)]).unwrap();
    assert_eq!(present.nodes[1].as_ref().unwrap().remaining, 0);

    let list = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1); 9])]);
    let mut present = Present {
        nodes: vec![None, Some(stream(&[0xff, 0xff]))],
    };
    assert_eq!(
        present.check(&[Arc::new(list)]).unwrap_err().kind(),
        FileErrorKind::Corrupt
    );
}
