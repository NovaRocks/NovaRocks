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

use crate::SchedulingPolicy;
use std::{cmp::Reverse, collections::BTreeMap};

mod tickets;
use tickets::Tickets;

#[derive(Clone, Copy)]
pub(super) struct Slot {
    pub order: u128,
    pub priority: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Usage {
    pub running: u32,
    pub weight: u32,
    pub soft_limit: u32,
}

impl Usage {
    fn tickets(self) -> u128 {
        let weight = u128::from(self.weight);
        if self.running < self.soft_limit {
            (i32::MAX as u128) * weight
        } else {
            weight
        }
    }
}

pub(super) struct Candidates<T>(Index<T>);

enum Index<T> {
    Fair(BTreeMap<u128, T>),
    Weighted(Tickets<T>),
    WeightedFair(BTreeMap<u128, (T, Usage)>),
    Priority(BTreeMap<(Reverse<u32>, u128), T>),
}

impl<T: Copy> Candidates<T> {
    pub fn new(policy: SchedulingPolicy) -> Self {
        Self(match policy {
            SchedulingPolicy::Fair => Index::Fair(BTreeMap::new()),
            SchedulingPolicy::Weighted => Index::Weighted(Tickets::new()),
            SchedulingPolicy::WeightedFair => Index::WeightedFair(BTreeMap::new()),
            SchedulingPolicy::QueryPriority => Index::Priority(BTreeMap::new()),
        })
    }

    pub fn is_empty(&self) -> bool {
        match &self.0 {
            Index::Fair(index) => index.is_empty(),
            Index::Weighted(index) => index.total() == 0,
            Index::WeightedFair(index) => index.is_empty(),
            Index::Priority(index) => index.is_empty(),
        }
    }

    pub fn highest_priority(&self) -> u32 {
        match &self.0 {
            Index::Priority(index) => index.first_key_value().map_or(0, |((Reverse(p), _), _)| *p),
            _ => 0,
        }
    }

    pub fn put(&mut self, slot: Slot, value: T, usage: Option<Usage>) {
        match &mut self.0 {
            Index::Fair(index) => {
                index.insert(slot.order, value);
            }
            Index::Weighted(index) => {
                let weight = usage.map_or_else(|| u128::from(slot.priority), Usage::tickets);
                index.put(slot.order, value, weight);
            }
            Index::WeightedFair(index) => {
                index.insert(
                    slot.order,
                    (value, usage.expect("weighted fair compares children")),
                );
            }
            Index::Priority(index) => {
                index.insert((Reverse(slot.priority), slot.order), value);
            }
        }
    }

    pub fn remove(&mut self, slot: Slot) {
        match &mut self.0 {
            Index::Fair(index) => {
                index.remove(&slot.order);
            }
            Index::Weighted(index) => index.remove(slot.order),
            Index::WeightedFair(index) => {
                index.remove(&slot.order);
            }
            Index::Priority(index) => {
                index.remove(&(Reverse(slot.priority), slot.order));
            }
        }
    }

    pub fn choose(&self, draw: &mut impl FnMut(u128) -> u128) -> T {
        match &self.0 {
            Index::Fair(index) => *index.first_key_value().unwrap().1,
            Index::Weighted(index) => index.select(draw(index.total())),
            Index::Priority(index) => *index.first_key_value().unwrap().1,
            Index::WeightedFair(index) => {
                let mut running = 1_u128;
                let mut weight = 0_u128;
                for (_, usage) in index.values() {
                    running += u128::from(usage.running);
                    weight += u128::from(usage.weight);
                }
                // Preserve the two divisions and their rounding in Trino 484.
                // min_by keeps the first entry in eligibility order on a tie.
                let share = |usage: Usage| {
                    (f64::from(usage.running) / running as f64)
                        / (f64::from(usage.weight) / weight as f64)
                };
                index
                    .values()
                    .min_by(|(_, a), (_, b)| share(*a).total_cmp(&share(*b)))
                    .unwrap()
                    .0
            }
        }
    }
}
