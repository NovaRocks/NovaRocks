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

use super::*;
use std::{sync::Barrier, thread};

#[test]
fn delayed_ingress_cannot_shorten_a_concurrent_access() {
    let access = LastAccess::default();
    assert_eq!(access.load(), MonotonicInstant::ORIGIN);
    let start = Barrier::new(4);
    thread::scope(|scope| {
        for offset in [0, 1, 2, 3] {
            let start = &start;
            let access = &access;
            scope.spawn(move || {
                start.wait();
                for ms in (0..256).rev() {
                    let arrival =
                        MonotonicInstant::from_origin(Duration::from_millis(ms * 4 + offset));
                    let before = access.load();
                    access.record(arrival);
                    assert!(access.load() >= before.max(arrival));
                }
            });
        }
    });
    assert_eq!(access.load().since_origin(), Duration::from_millis(1023));
}

#[test]
fn the_clock_stores_whole_milliseconds_without_wrapping() {
    let access = LastAccess::default();
    access.record(MonotonicInstant::from_origin(Duration::from_micros(3_999)));
    assert_eq!(access.load().since_origin(), Duration::from_millis(3));
    access.record(MonotonicInstant::from_origin(Duration::MAX));
    assert_eq!(
        access.load().since_origin(),
        Duration::from_millis(u64::MAX)
    );
}
