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

//! Rank the scan's frozen worker processes independently of window progress.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use novarocks_cluster_types::{InstallationNodeId, WorkerProcessId};
use xxhash_rust::xxh3::xxh3_64;

/// The coordinator's effective node scheduler settings.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SplitAffinityPolicy {
    pub optimized: bool,
    /// Validated as a positive signed 32-bit count at configuration time.
    pub preferred_count: usize,
}

impl Default for SplitAffinityPolicy {
    fn default() -> Self {
        Self {
            optimized: true,
            preferred_count: 2,
        }
    }
}

/// The two identities from one frozen backend descriptor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerRankInput {
    pub worker_process_id: WorkerProcessId,
    pub node_id: InstallationNodeId,
}

pub(super) struct ScanAffinity {
    workers: Vec<WorkerRankInput>,
    worker_by_target: Vec<usize>,
    ranking: Option<Ranking>,
    input: Vec<u8>,
}

impl ScanAffinity {
    pub(super) fn new(
        policy: SplitAffinityPolicy,
        targets: impl IntoIterator<Item = WorkerRankInput>,
    ) -> Self {
        // Sort once so the worker index breaks score ties by installation
        // identity, then by process identity. Preserve the original Task order.
        let mut ordered: Vec<_> = targets.into_iter().enumerate().collect();
        ordered.sort_unstable_by(|(_, a), (_, b)| {
            a.node_id
                .as_str()
                .cmp(b.node_id.as_str())
                .then_with(|| a.worker_process_id.cmp(&b.worker_process_id))
        });
        let mut workers: Vec<WorkerRankInput> = Vec::new();
        let mut worker_by_target = vec![0; ordered.len()];
        for (target, worker) in ordered {
            if workers
                .last()
                .is_none_or(|last| last.worker_process_id != worker.worker_process_id)
            {
                workers.push(worker);
            }
            worker_by_target[target] = workers.len() - 1;
        }
        let count = policy.preferred_count.min(workers.len());
        let ranking =
            (policy.optimized && count < workers.len()).then(|| Ranking::new(count, workers.len()));
        Self {
            workers,
            worker_by_target,
            ranking,
            input: Vec::new(),
        }
    }

    /// Return the position in the current list of (weight, target index)
    /// candidates. A blocked preferred worker still occupies its rank.
    pub(super) fn select(
        &mut self,
        key: Option<&str>,
        candidates: &[(u64, usize)],
        next: usize,
    ) -> Option<usize> {
        if candidates.is_empty() {
            return None;
        }
        if let Some(ranking) = &mut self.ranking {
            ranking.clear();
            if let Some(key) = key {
                ranking.retain_best(scores(&self.workers, key, &mut self.input));
            }
        }
        candidates
            .iter()
            .enumerate()
            .min_by_key(|(_, (weight, index))| {
                (!self.is_preferred(*index), *weight, *index < next, *index)
            })
            .map(|(position, _)| position)
    }

    /// Membership for the last successful choice, including blocked targets.
    /// An unrestricted choice gives every target the same priority.
    pub(super) fn is_preferred(&self, target: usize) -> bool {
        self.ranking.as_ref().is_none_or(|ranking| {
            ranking.best.is_empty() || ranking.selected[self.worker_by_target[target]]
        })
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn worker(&self, target: usize) -> &WorkerRankInput {
        &self.workers[self.worker_by_target[target]]
    }
}

/// Hash the length-delimited UTF-8 pair, reusing the range prefix and the
/// allocation. Process restarts leave the score unchanged.
fn scores<'a>(
    workers: &'a [WorkerRankInput],
    key: &str,
    input: &'a mut Vec<u8>,
) -> impl Iterator<Item = u64> + 'a {
    input.clear();
    input.extend_from_slice(&(key.len() as u64).to_be_bytes());
    input.extend_from_slice(key.as_bytes());
    let prefix = input.len();
    workers.iter().map(move |worker| {
        let node = worker.node_id.as_str();
        input.truncate(prefix);
        input.extend_from_slice(&(node.len() as u64).to_be_bytes());
        input.extend_from_slice(node.as_bytes());
        xxh3_64(input)
    })
}

struct Ranking {
    count: usize,
    // The worst retained entry is at the root. Smaller rank tuples win.
    best: BinaryHeap<(Reverse<u64>, usize)>,
    selected: Vec<bool>,
}

impl Ranking {
    fn new(count: usize, workers: usize) -> Self {
        Self {
            count,
            best: BinaryHeap::with_capacity(count),
            selected: vec![false; workers],
        }
    }

    fn clear(&mut self) {
        for (_, worker) in self.best.drain() {
            self.selected[worker] = false;
        }
    }

    fn retain_best(&mut self, scores: impl Iterator<Item = u64>) {
        for (index, score) in scores.enumerate() {
            let rank = (Reverse(score), index);
            if self.best.len() < self.count {
                self.best.push(rank);
            } else {
                let mut worst = self.best.peek_mut().expect("positive preferred host count");
                if rank < *worst {
                    *worst = rank;
                }
            }
        }
        for &(_, worker) in &self.best {
            self.selected[worker] = true;
        }
    }
}

// These tests inspect private hash inputs, exact tie breaks and heap reuse.
#[cfg(test)]
mod tests;
