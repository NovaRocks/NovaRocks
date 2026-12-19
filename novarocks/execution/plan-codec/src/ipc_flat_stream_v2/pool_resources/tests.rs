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

//! Check layout arithmetic before allocating opaque payloads.

use super::*;
#[test]
fn payload_layout_and_rounding_refuse_before_opaque_allocation() {
    assert_eq!(rounded_capacity(0).unwrap(), 0);
    assert_eq!(rounded_capacity(1).unwrap(), 64);
    assert_eq!(rounded_capacity(64).unwrap(), 64);
    assert_eq!(rounded_capacity(65).unwrap(), 128);
    let largest = (isize::MAX as usize) & !(arrow_buffer::alloc::ALIGNMENT - 1);
    assert_eq!(rounded_capacity(largest).unwrap(), largest);
    for bytes in [
        largest + 1,
        isize::MAX as usize,
        usize::MAX - 62,
        usize::MAX,
    ] {
        assert!(matches!(
            rounded_capacity(bytes),
            Err(FlatPoolResourceError::Shape(_))
        ));
    }
    assert!(matches!(
        add(usize::MAX, 1),
        Err(FlatPoolResourceError::Shape(_))
    ));
    assert!(payload_layout(4).is_ok());
    assert!(payload_layout(8).is_ok());
}
