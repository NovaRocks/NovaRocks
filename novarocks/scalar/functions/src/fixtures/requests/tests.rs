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

//! Only the recorder can expose the original slot across reallocations.
use super::Measured;

#[test]
fn source_custody_resources_observer_in_place_realloc_preserves_exact_old_slot() {
    let first = 0x10usize as *mut u8;
    let old = 0x20usize as *mut u8;
    let moved = 0x30usize as *mut u8;
    let mut requests = Measured::new();
    requests.allocate(first, 8);
    requests.allocate(old, 16);
    requests.release(first);
    requests.reallocate(old, old, 64);
    assert_eq!(
        (
            requests.cumulative,
            requests.requests,
            requests.live,
            requests.peak
        ),
        (88, 3, 64, 80)
    );
    assert_eq!(
        requests
            .slots
            .iter()
            .filter(|slot| slot.0 == old.addr())
            .count(),
        1
    );
    requests.reallocate(old, std::ptr::null_mut(), 256);
    assert_eq!(
        (
            requests.cumulative,
            requests.requests,
            requests.live,
            requests.peak
        ),
        (88, 3, 64, 80)
    );
    requests.reallocate(old, moved, 32);
    assert_eq!(
        (
            requests.cumulative,
            requests.requests,
            requests.live,
            requests.peak
        ),
        (120, 4, 32, 96)
    );
    requests.release(moved);
    assert_eq!(requests.live, 0);
}
