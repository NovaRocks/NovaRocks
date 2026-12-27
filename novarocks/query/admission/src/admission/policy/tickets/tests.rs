// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Check the private subtree aggregates and maintained balance as well as
//! every ticket interval after insertion, replacement, and arbitrary removal.
use super::*;
use std::collections::BTreeMap;

fn verify(link: &Link<u128>) -> (i32, u128) {
    let Some(node) = link else { return (0, 0) };
    let (lh, lt) = verify(&node.left);
    let (rh, rt) = verify(&node.right);
    assert!((lh - rh).abs() <= 1);
    assert_eq!(node.height, 1 + lh.max(rh));
    assert_eq!(node.total, lt + node.weight + rt);
    (node.height, node.total)
}

#[test]
fn ordered_intervals_survive_rotations_reweighting_and_removal() {
    let mut tickets = Tickets::new();
    let mut expected = BTreeMap::new();
    // First insert in increasing order, then revisit every key in two
    // permutations. Compare to a direct expansion of the expected intervals.
    for pass in 0..3 {
        for i in 0..97_u128 {
            let (key, weight) = match pass {
                0 => (i, 2),
                1 => (i * 13 % 97, i % 7 + 1),
                _ => (i * 41 % 97, 0),
            };
            if weight == 0 {
                tickets.remove(key);
                expected.remove(&key);
            } else {
                tickets.put(key, key, weight);
                expected.insert(key, weight);
            }
            verify(&tickets.0);
            let mut offset = 0;
            for (&entry, &width) in &expected {
                for n in offset..offset + width {
                    assert_eq!(tickets.select(n), entry);
                }
                offset += width;
            }
            assert_eq!(tickets.total(), offset);
        }
    }
}
