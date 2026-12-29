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

//! Build one lookup per effective cluster view, outside the admission lock.

use novarocks_cluster_types::WorkerProcessId;
pub(crate) use novarocks_coordination::cluster_memory::Change;
use novarocks_coordination::cluster_memory::{ClusterMemoryView, Subscription};
use novarocks_execution_types::QueryId;
use novarocks_query_admission::MemorySummary;
use std::{collections::HashMap, sync::Arc, time::Instant};

pub(crate) struct Source {
    subscription: Subscription,
    previous: Option<Coverage>,
}

impl Source {
    pub(crate) fn new(subscription: Subscription) -> Self {
        Self {
            subscription,
            previous: None,
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.subscription.is_closed()
    }

    pub(crate) async fn changed(&mut self) -> Result<Change, tokio::sync::watch::error::RecvError> {
        self.subscription.changed_kind().await
    }

    /// Take the reconciled view before comparing versions. The serial job
    /// applies this input before taking another one, including at startup.
    pub(crate) fn current(&mut self) -> Option<MemoryInput> {
        let view = self.subscription.current();
        MemoryInput::take(&mut self.previous, &view)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Member {
    pub(crate) process_id: WorkerProcessId,
    pub(crate) membership: (u64, u64),
    pub(crate) last_success: Option<Instant>,
    pub(crate) retained: bool,
}

#[derive(Clone)]
struct Coverage {
    version: u64,
    members: Arc<[Member]>,
}

impl Coverage {
    fn matches(&self, view: &ClusterMemoryView) -> bool {
        // Draining preserves the same continuous membership. Expiry and
        // rejoin can change it even when both address and process repeat.
        self.version == view.version
            && self
                .members
                .iter()
                .map(|m| (m.process_id, m.membership))
                .eq(view.nodes.iter().map(|(&id, n)| (id, n.member.membership)))
    }
}

pub(crate) struct MemoryInput {
    coverage: Coverage,
    capacity: u128,
    balances: HashMap<QueryId, u128>,
}

impl MemoryInput {
    // Design: ADR-0446 (docs/adr/ADR-0446-apply-current-worker-memory-at-statement-admission.md)
    fn take(previous: &mut Option<Coverage>, view: &ClusterMemoryView) -> Option<Self> {
        if previous.as_ref().is_some_and(|old| old.matches(view)) {
            return None;
        }
        let mut capacity = 0;
        let mut balances = HashMap::new();
        let mut members = Vec::with_capacity(view.nodes.len());
        for (&process_id, node) in &view.nodes {
            // Admission retains the last complete report on failure. The
            // stricter Node::usable check belongs to new interventions.
            let last_success = node.last_success.as_ref().map(|sample| {
                capacity += u128::from(sample.reading.capacity_bytes);
                for (&query, &bytes) in &sample.reading.balances {
                    if bytes > 0 {
                        *balances.entry(query).or_default() += bytes as u128;
                    }
                }
                sample.at
            });
            members.push(Member {
                process_id,
                membership: node.member.membership,
                last_success,
                retained: last_success.is_some() && matches!(node.last_result, Some(Err(_))),
            });
        }
        let coverage = Coverage {
            version: view.version,
            members: members.into(),
        };
        *previous = Some(coverage.clone());
        Some(Self {
            coverage,
            capacity,
            balances,
        })
    }

    pub(crate) fn bytes(&self, high: i64, low: i64) -> u128 {
        self.balances
            .get(&QueryId::new(high, low))
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn coverage(&self) -> Arc<[Member]> {
        Arc::clone(&self.coverage.members)
    }

    pub(crate) fn summary(&self) -> MemorySummary {
        let members = &self.coverage.members;
        MemorySummary {
            version: self.coverage.version,
            capacity: self.capacity,
            members: members.len(),
            sampled: members.iter().filter(|m| m.last_success.is_some()).count(),
            retained: members.iter().filter(|m| m.retained).count(),
        }
    }
}

#[cfg(test)]
mod tests;
