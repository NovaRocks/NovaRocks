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

use prost::Message;

use novarocks_proto::novarocks;

fn encoded_field_numbers<M: Message>(message: &M) -> Vec<u32> {
    let bytes = message.encode_to_vec();
    let mut fields = Vec::new();
    let mut offset = 0usize;
    while offset < bytes.len() {
        let key = read_varint(&bytes, &mut offset);
        let field_number = (key >> 3) as u32;
        let wire_type = (key & 0x7) as u8;
        fields.push(field_number);
        match wire_type {
            0 => {
                let _ = read_varint(&bytes, &mut offset);
            }
            1 => offset += 8,
            2 => {
                let len = read_varint(&bytes, &mut offset) as usize;
                offset += len;
            }
            5 => offset += 4,
            other => panic!("unsupported wire type {other} in encoded proto"),
        }
    }
    fields
}

fn read_varint(bytes: &[u8], offset: &mut usize) -> u64 {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes
            .get(*offset)
            .unwrap_or_else(|| panic!("truncated varint at offset {}", *offset));
        *offset += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
        assert!(shift < 64, "varint overflow");
    }
}

#[test]
fn final_node_execution_info_is_a_separate_unary_method() {
    use novarocks_proto::novarocks::get_final_node_execution_info_response::Result;
    let request = novarocks::GetFinalNodeExecutionInfoRequest {
        node_execution: Some(Default::default()),
        max_wait_millis: 5000,
        response_max_bytes: 65536,
    };
    assert_eq!(encoded_field_numbers(&request), [1, 2, 3]);
    for (result, tag) in [
        (Result::RuntimeFilter(Default::default()), 2),
        (
            Result::Unavailable(novarocks::TaskOperationOutcome::Gone as i32),
            3,
        ),
    ] {
        let response = novarocks::GetFinalNodeExecutionInfoResponse {
            node_execution: request.node_execution.clone(),
            result: Some(result),
        };
        assert_eq!(encoded_field_numbers(&response), [1, tag]);
        assert_eq!(
            novarocks::GetFinalNodeExecutionInfoResponse::decode(&*response.encode_to_vec())
                .unwrap(),
            response
        );
    }
}
