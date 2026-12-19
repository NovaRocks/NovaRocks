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

#[test]
fn signed_continuation_limit_is_checked_after_padding_without_allocation() {
    let maximum = (i32::MAX as usize) & !7;
    assert_eq!(metadata_capacity(maximum).unwrap(), maximum);
    assert_eq!(metadata_capacity(maximum - 7).unwrap(), maximum);
    for length in [maximum + 1, i32::MAX as usize, 1usize << 31, usize::MAX] {
        assert!(metadata_capacity(length).is_err());
    }
}

#[test]
fn descriptor_backing_arithmetic_refuses_before_builder_vector_multiplication() {
    let geometry = Geometry {
        rows: 0,
        buffers: usize::MAX,
        variadic: 0,
        views: false,
        body_bytes: 0,
        payload_bytes: 0,
        values_start: 0,
        values_bytes: 0,
        offset_base: 0,
    };
    assert!(header::backing(&geometry).is_err());
    assert!(aligned(usize::MAX).is_err());
    assert!(geometry::native_offset(&[0; 8], usize::MAX, 8).is_err());
}
