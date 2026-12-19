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

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use novarocks_functions::datasketches_hll::{HllAccumulator, HllTargetType, hll_estimate};

#[test]
fn java_coupon_union_preserves_both_hashes_in_either_order_and_on_replay() {
    // Independent Java DataSketches 6.2.0 coupons for the two inputs.
    let reference = STANDARD.decode("AgEHEQMIAQQ9nPUc").unwrap();
    assert_eq!(&reference[8..12], &0x1cf5_9c3d_u32.to_le_bytes());
    let mut single = HllAccumulator::new_unreserved(10, HllTargetType::Hll6).unwrap();
    single
        .update_hash_unreserved(0xd68c_fa33_ac86_5d67)
        .unwrap();
    let payload = single.serialize().unwrap();
    assert_eq!(payload[6], 1);
    assert_eq!(&payload[8..12], &0x0695_86f8_u32.to_le_bytes());
    assert_eq!(single.estimate().unwrap(), 1);
    for (first, second) in [(&payload, &reference), (&reference, &payload)] {
        let mut merged = HllAccumulator::from_payload_unreserved(first).unwrap();
        merged.merge_payload_unreserved(second).unwrap();
        merged.merge_payload_unreserved(first).unwrap();
        merged.merge_payload_unreserved(second).unwrap();
        assert_eq!(merged.estimate().unwrap(), 2);
        let payload = merged.serialize().unwrap();
        assert_eq!(payload[6], 2);
        let mut coupons: Vec<_> = payload[8..16]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|bytes| u32::from_le_bytes(*bytes))
            .collect();
        coupons.sort_unstable();
        assert_eq!(coupons, vec![0x0695_86f8, 0x1cf5_9c3d]);
        assert_eq!(hll_estimate(&payload).unwrap(), 2);
    }
}
