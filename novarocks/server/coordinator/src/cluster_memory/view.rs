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

//! Last complete observations, scoped to one continuous topology membership.

use super::{MemoryInfo, MemoryInfoError, MemoryMember, QueryId, WorkerProcessId};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};

#[derive(Clone, Debug)]
pub(crate) struct Sample {
    #[cfg_attr(
        not(any(test, novarocks_dev_controls)),
        allow(
            dead_code,
            reason = "Timestamp retained for subscribers of the last successful sample"
        )
    )]
    pub(crate) at: Instant,
    pub(crate) reading: Arc<MemoryInfo>,
}

#[derive(Clone, Debug)]
pub(crate) struct Node {
    pub(crate) member: MemoryMember,
    pub(crate) last_result: Option<Result<Instant, (Instant, MemoryInfoError)>>,
    pub(crate) last_success: Option<Sample>,
}

impl Node {
    fn new(member: MemoryMember) -> Self {
        Self {
            member,
            last_result: None,
            last_success: None,
        }
    }

    pub(super) fn record(&mut self, at: Instant, result: Result<MemoryInfo, MemoryInfoError>) {
        self.last_result = Some(match result {
            Ok(reading) => {
                self.last_success = Some(Sample {
                    at,
                    reading: Arc::new(reading),
                });
                Ok(at)
            }
            Err(error) => Err((at, error)),
        });
    }

    pub(super) fn usable(&self) -> Option<&MemoryInfo> {
        self.last_result.as_ref()?.as_ref().ok()?;
        Some(&self.last_success.as_ref()?.reading)
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ClusterMemoryView {
    pub(crate) version: u64,
    pub(crate) nodes: BTreeMap<WorkerProcessId, Node>,
}

impl ClusterMemoryView {
    /// Reconciliation is also used on a same-version topology notification.
    /// Neither a reused endpoint nor a rejoined process inherits a sample.
    pub(super) fn reconcile(&mut self, members: &BTreeMap<WorkerProcessId, MemoryMember>) -> bool {
        let before = self.nodes.len();
        self.nodes.retain(|id, node| {
            members
                .get(id)
                .is_some_and(|m| m.membership == node.member.membership)
        });
        let mut changed = self.nodes.len() != before;
        for (id, member) in members {
            match self.nodes.entry(*id) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(Node::new(member.clone()));
                    changed = true;
                }
                std::collections::btree_map::Entry::Occupied(mut slot)
                    if slot.get().member != *member =>
                {
                    slot.get_mut().member = member.clone();
                    changed = true;
                }
                _ => {}
            }
        }
        changed
    }

    pub(super) fn positive_last_balance(&self, query: QueryId) -> bool {
        self.nodes.values().any(|node| {
            node.last_success
                .as_ref()
                .and_then(|sample| sample.reading.balances.get(&query))
                .is_some_and(|balance| *balance > 0)
        })
    }

    pub(super) fn scores(&self, fresh: &BTreeSet<WorkerProcessId>) -> Scores {
        let mut scores = Scores::default();
        for (id, node) in &self.nodes {
            let Some(reading) = node.usable() else {
                continue;
            };
            scores.include(reading, fresh.contains(id));
        }
        scores
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct Balance {
    pub(super) total: u128,
    pub(super) blocked: u128,
    pub(super) fresh_pressure: bool,
}

#[derive(Default)]
pub(super) struct Scores {
    pub(super) queries: BTreeMap<QueryId, Balance>,
    pub(super) usable: usize,
    pub(super) full: usize,
}

impl Scores {
    pub(super) fn include(&mut self, reading: &MemoryInfo, fresh: bool) {
        let full = i128::from(reading.accounted_bytes) >= i128::from(reading.capacity_bytes);
        self.usable += 1;
        self.full += usize::from(full);
        for (&query, &bytes) in &reading.balances {
            if bytes <= 0 {
                continue;
            }
            // A process contributes at most i64::MAX and there are at most
            // usize::MAX processes. Widen before adding, independently per BE.
            let balance = self.queries.entry(query).or_default();
            balance.total += bytes as u128;
            if full {
                balance.blocked += bytes as u128;
                balance.fresh_pressure |= fresh;
            }
        }
    }
}

#[cfg(test)]
mod tests;
