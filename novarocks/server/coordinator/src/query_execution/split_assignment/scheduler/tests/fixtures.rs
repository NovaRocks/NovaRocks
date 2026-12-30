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

//! Scans 1 and 2 over several targets. Each test decides which verdicts and
//! which queue snapshots the scheduler sees.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::super::*;
pub(super) use crate::fixtures::splits::*;
use crate::query_execution::split_assignment::installed_test_progress;
use novarocks_attempt::split_delivery::AcceptedPlanNode;
use novarocks_execution_types::{AttemptId, SplitProgress, TaskId, TaskIdentity};

pub(super) fn scan(node: i32) -> ScanNodeKey {
    ScanNodeKey::new(FragmentId::from(1u32), node)
}

pub(super) fn target(index: usize) -> AssignmentTarget {
    AssignmentTarget {
        worker_index: index,
        task_key: UniqueId::new(8, 9 + index as i64),
    }
}

pub(super) fn query(low: i64) -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(1, low), AttemptId::new(1).unwrap()).unwrap()
}

pub(super) enum Answer {
    NoDemand,
    Reject,
    Malformed,
    Finished,
}

/// What the backends hold and what they were sent.
#[derive(Default)]
pub(super) struct Targets {
    sent: Vec<(usize, Sent)>,
    unanswered: BTreeMap<usize, Sent>,
    held: BTreeSet<usize>,
    answers: BTreeMap<usize, Answer>,
    progress: BTreeMap<usize, TaskSplitSnapshot>,
}

impl Targets {
    /// Installed targets with empty queues for these scans.
    fn installed(targets: usize, scans: &[i32], operation_limit: usize) -> Self {
        let mut all = Self::default();
        for target in 0..targets {
            let mut progress = installed_test_progress(scans[0]);
            let mut id = progress.task.worker_process_id().to_bytes();
            id[12..].copy_from_slice(&(target as u32).to_be_bytes());
            progress.task = TaskIdentity::new(
                progress.task.query_execution_id(),
                progress.task.stage_id(),
                TaskId::new(target as u32 + 1).unwrap(),
                novarocks_cluster_types::WorkerProcessId::try_from_bytes(id).unwrap(),
            );
            progress.operation_limit = operation_limit;
            progress.queues = scans
                .iter()
                .map(|node| installed_test_progress(*node).queues[0])
                .collect();
            all.install(target, progress);
        }
        all
    }

    /// Withholds this target's verdicts.
    pub(super) fn hold(&mut self, target: usize) {
        self.held.insert(target);
    }

    pub(super) fn release(&mut self, target: usize) {
        self.held.remove(&target);
    }

    pub(super) fn answer(&mut self, target: usize, answer: Answer) {
        self.answers.insert(target, answer);
    }

    pub(super) fn uninstall(&mut self, target: usize) -> TaskSplitSnapshot {
        self.progress.remove(&target).expect("installed target")
    }

    pub(super) fn install(&mut self, target: usize, progress: TaskSplitSnapshot) {
        self.progress.insert(target, progress);
    }

    pub(super) fn change(&mut self, target: usize, f: impl FnOnce(&mut TaskSplitSnapshot)) {
        f(self.progress.get_mut(&target).expect("installed target"));
    }

    pub(super) fn queue(&mut self, target: usize, node: i32, f: impl FnOnce(&mut SplitProgress)) {
        self.change(target, |progress| {
            let queue = Arc::make_mut(&mut progress.queues)
                .iter_mut()
                .find(|queue| queue.plan_node_id.get() == node)
                .unwrap();
            f(queue);
        });
    }

    /// The target reports everything through `sequence` received and dequeued.
    pub(super) fn dequeue(&mut self, target: usize, node: i32, sequence: u64) {
        self.queue(target, node, |queue| {
            queue.received_through = queue.received_through.max(Some(sequence));
            queue.dequeued_through = Some(sequence);
        });
    }

    pub(super) fn sent(&self, target: usize) -> Vec<Sent> {
        self.sent
            .iter()
            .filter(|(to, _)| *to == target)
            .map(|(_, sent)| sent.clone())
            .collect()
    }

    /// The sizes this target received for one scan, in order.
    pub(super) fn received(&self, target: usize, node: i32) -> Vec<u64> {
        self.sent(target)
            .into_iter()
            .filter(|sent| sent.node == node)
            .flat_map(|sent| sent.sizes)
            .collect()
    }

    fn verdict(&mut self, target: usize, sent: &Sent) -> SplitDeliverySettlement {
        let answer = self.answers.remove(&target);
        match answer {
            None | Some(Answer::NoDemand) => SplitDeliverySettlement::Accepted(AcceptedPlanNode {
                plan_node_id: sent.node,
                accepted_through_sequence: sent.sequences.last().copied().unwrap_or(0),
                no_more_splits: sent.sealed,
                no_demand: answer.is_some(),
            }),
            Some(Answer::Reject) => SplitDeliverySettlement::Rejected {
                reason: "split_sequence_gap".into(),
                detail: "expected 1, received 2".into(),
            },
            Some(Answer::Malformed) => {
                SplitDeliverySettlement::Local("malformed original acknowledgement".into())
            }
            Some(Answer::Finished) => {
                SplitDeliverySettlement::DestinationFinished("task already finished".into())
            }
        }
    }
}

/// Scans 1 and 2 read on every target. All targets are installed with empty
/// queues unless a test says otherwise.
pub(super) struct Bench {
    pub(super) scheduler: SplitAssignmentScheduler,
    pub(super) targets: Targets,
    pub(super) splits: Splits,
}

impl Bench {
    pub(super) fn new(targets: usize) -> Self {
        let mut bench = Self::with(query(2), targets, 8, 64 << 20);
        // Cases list targets from the first one. The seeded start has its own.
        bench.scheduler.start_at_first_target();
        bench
    }

    pub(super) fn with(
        execution: QueryExecutionId,
        targets: usize,
        body: usize,
        operation_limit: usize,
    ) -> Self {
        Self::configured(
            execution,
            targets,
            body,
            operation_limit,
            Default::default(),
        )
    }

    pub(super) fn preferred(preferred_count: usize) -> Self {
        Self::configured(
            query(2),
            3,
            8,
            64 << 20,
            novarocks_coordination::split::SplitAffinityPolicy {
                optimized: true,
                preferred_count,
            },
        )
    }

    fn configured(
        execution: QueryExecutionId,
        targets: usize,
        body: usize,
        operation_limit: usize,
        policy: novarocks_coordination::split::SplitAffinityPolicy,
    ) -> Self {
        let splits = Splits::new(body);
        let all: Vec<_> = (0..targets).map(target).collect();
        let encoder = splits.encoder();
        let installed = Targets::installed(targets, &[1, 2], operation_limit);
        let workers = all
            .iter()
            .map(|target| {
                let index = target.worker_index;
                (
                    target.task_key,
                    novarocks_coordination::split::SplitDestination {
                        task: installed.progress[&index].task,
                        node_id: novarocks_cluster_types::InstallationNodeId::try_new(
                            &match index {
                                0 => "A".to_owned(),
                                1 => "B".to_owned(),
                                2 => "C".to_owned(),
                                _ => format!("be-{index}"),
                            },
                        )
                        .unwrap(),
                    },
                )
            })
            .collect();
        let scheduler = SplitAssignmentScheduler::new(
            &novarocks_coordinator_rpc::split::SplitEncoding,
            execution,
            BTreeMap::from([(scan(1), all.clone()), (scan(2), all)]),
            BTreeMap::from([(scan(1), encoder.clone()), (scan(2), encoder)]),
            policy,
            &workers,
        );
        Self {
            scheduler,
            targets: installed,
            splits,
        }
    }

    /// Hands over one batch of `(weight, bytes)` splits.
    pub(super) fn give(&mut self, node: i32, splits: &[(u64, u64)], ended: bool) {
        let splits = splits
            .iter()
            .map(|&(weight, bytes)| self.splits.measured(weight, bytes))
            .collect();
        self.scheduler
            .accept_batch(scan(node), splits, ended)
            .unwrap();
    }

    /// Passes on every verdict and snapshot that is not withheld, then places
    /// and sends. Returns whether a verdict arrived or an update left.
    pub(super) fn drive(&mut self) -> Result<bool, SplitAssignmentSchedulerError> {
        let mut moved = false;
        let answered: Vec<_> = self
            .targets
            .unanswered
            .keys()
            .copied()
            .filter(|index| !self.targets.held.contains(index))
            .collect();
        for index in answered {
            let sent = self.targets.unanswered.remove(&index).unwrap();
            let verdict = self.targets.verdict(index, &sent);
            self.scheduler.settle(&target(index), verdict)?;
            moved = true;
        }
        for (index, progress) in &self.targets.progress {
            self.scheduler.adopt(&target(*index), progress)?;
        }
        for update in self.scheduler.advance()? {
            let index = update.task().task_id().get() as usize - 1;
            let sent = Sent::of(&update);
            let earlier = self.targets.unanswered.insert(index, sent.clone());
            assert!(earlier.is_none(), "one unsettled update for each task");
            self.targets.sent.push((index, sent));
            moved = true;
        }
        Ok(moved)
    }

    /// Runs rounds until one moves nothing.
    pub(super) fn settle(&mut self) {
        for _ in 0..64 {
            if !self.drive().unwrap() {
                return;
            }
        }
        panic!("the scheduler never came to rest")
    }

    /// Whether some task still has an unsettled update.
    pub(super) fn is_waiting(&self) -> bool {
        self.scheduler.has_unsettled_update()
    }

    pub(super) fn suffix(&self, node: i32) -> usize {
        self.scheduler.pending_count(scan(node))
    }
}
