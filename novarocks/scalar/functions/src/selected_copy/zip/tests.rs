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

//! Check the private byte capacity model and flat layout at exact boundaries.
use super::*;
use crate::testkit::selected_copy::{bytes, zip as copy};

#[test]
fn zip_actual_mask_runs_match_independent_mutable_buffer_growth_oracles() {
    let a = vec![b'a'; 80];
    let b = vec![b'b'; 65];
    let truthy = bytes(&DataType::Utf8, &[&a, &b], &[true; 2]);
    let falsy = bytes(&DataType::Utf8, &[b"", &b], &[true; 2]);
    // Initial rows hint 2 rounds to 64. The 80-byte first run grows to128;
    // the second run requests145 bytes and doubles to256, not just round192.
    let output = copy(&BooleanArray::from(vec![true, false]), &truthy, &falsy);
    assert_eq!(
        output.to_data().buffers()[1].as_slice(),
        [a.as_slice(), b.as_slice()].concat()
    );
    assert_eq!(output.to_data().buffers()[1].capacity(), 256);
    let output = copy(&BooleanArray::from(vec![true, true]), &truthy, &falsy);
    assert_eq!(output.to_data().buffers()[1].capacity(), 192);
    let mut extent = ByteBufferExtent::new(2, false).unwrap();
    extent.extend(80, false).unwrap();
    extent.extend(65, false).unwrap();
    assert_eq!((extent.len, extent.capacity), (145, 256));
}

#[test]
fn zip_static_layout_offset_and_growth_exact_boundaries_need_no_giant_allocations() {
    let maximum_aligned = (isize::MAX as usize / 64) * 64;
    assert_eq!(rounded_capacity(maximum_aligned).unwrap(), maximum_aligned);
    assert!(matches!(
        rounded_capacity(maximum_aligned + 1),
        Err(CopyError::Extent(_))
    ));
    assert!(matches!(
        rounded_capacity(usize::MAX),
        Err(CopyError::Extent(_))
    ));
    flat_extent(&DataType::Int64, maximum_aligned / 8).unwrap();
    assert!(matches!(
        flat_extent(&DataType::Int64, maximum_aligned / 8 + 1),
        Err(CopyError::Extent(_))
    ));
    flat_extent(&DataType::FixedSizeBinary(16), maximum_aligned / 16).unwrap();
    assert!(matches!(
        flat_extent(&DataType::FixedSizeBinary(16), maximum_aligned / 16 + 1),
        Err(CopyError::Extent(_))
    ));
    let invalid_width = flat_extent(&DataType::FixedSizeBinary(-1), 0).unwrap_err();
    assert!(matches!(invalid_width, CopyError::Invalid(_)));
    assert_eq!(
        novarocks_failure_types::FailureProjection::failure_fact(&invalid_width).class(),
        novarocks_failure_types::FailureClass::Invariant,
    );
    assert!(matches!(
        flat_extent(&DataType::LargeUtf8, usize::MAX),
        Err(CopyError::Extent(_))
    ));
    let mut extent = ByteBufferExtent::new(0, false).unwrap();
    if usize::BITS > 32 {
        extent.extend(i32::MAX as usize, false).unwrap();
        assert_eq!(extent.len, i32::MAX as usize);
        assert!(matches!(extent.extend(1, false), Err(CopyError::Extent(_))));
    } else {
        // The offset is legal, but its 64-byte-rounded allocation exceeds the
        // 32-bit Rust Layout limit before that offset can be materialized.
        assert!(matches!(
            extent.extend(i32::MAX as usize, false),
            Err(CopyError::Extent(_))
        ));
    }
    let mut extent = ByteBufferExtent::new(0, false).unwrap();
    extent.extend(maximum_aligned, true).unwrap();
    assert!(matches!(extent.extend(1, true), Err(CopyError::Extent(_))));
    // Required final bytes fit, but the real old-capacity doubling does not.
    let half = (isize::MAX as usize).div_ceil(2);
    let mut extent = ByteBufferExtent::new(half, false).unwrap();
    assert!(matches!(
        extent.extend(half + 1, true),
        Err(CopyError::Extent(_))
    ));
}
