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

use super::{Group, GroupId, Queue, SoftMemoryLimit};

/// Actual groups are appended once. The prefix that existed at the latest
/// notification has received a limit update, even when capacity was unchanged.
#[derive(Clone, Copy, Default)]
pub(super) struct Capacity {
    pub(super) bytes: u128,
    notified_groups: usize,
}

impl Capacity {
    pub(super) fn limit(self, id: GroupId, limit: SoftMemoryLimit) -> Option<u128> {
        match limit {
            SoftMemoryLimit::Disabled => None,
            SoftMemoryLimit::Bytes(bytes) => Some(u128::from(bytes)),
            SoftMemoryLimit::Fraction(fraction) => {
                // Trino 484 truncates at configuration and uses Math.round
                // for later pool notifications. Fractions are nonnegative.
                let bytes = self.bytes as f64 * fraction;
                Some(if id.0 < self.notified_groups {
                    bytes.round() as u128
                } else {
                    bytes as u128
                })
            }
        }
    }
}

impl Group {
    pub(super) fn memory_blocked(&self, id: GroupId, capacity: Capacity) -> bool {
        capacity
            .limit(id, self.soft_memory_limit)
            .is_some_and(|limit| self.memory_bytes > limit)
    }
}

impl Queue {
    pub(super) fn notify_capacity(&mut self, bytes: u128) {
        self.capacity = Capacity {
            bytes,
            notified_groups: self.groups.len(),
        };
    }

    pub(super) fn memory_limit(&self, id: GroupId) -> Option<u128> {
        self.capacity.limit(id, self.groups[id.0].soft_memory_limit)
    }
}
