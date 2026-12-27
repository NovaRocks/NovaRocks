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

use super::{api::WorkerTaskControl, execution_job::Control, writer::Route};
use novarocks_execution_types::NodeExecutionRef;
/// Diagnostics for the actual local decision. These values carry no port,
/// execution borrow, accounting reference or new authority to submit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessMemoryTarget {
    pub node_execution: NodeExecutionRef,
    pub task: novarocks_execution_types::TaskIdentity,
    pub payload: novarocks_worker_decisions::creation::PayloadId,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessMemoryAttempt {
    pub node_execution: NodeExecutionRef,
    /// First eligible original Task in this attempt, if any.
    pub target: Option<ProcessMemoryTarget>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcessMemoryCandidate {
    pub query: novarocks_execution_types::QueryId,
    pub accounted_bytes: i64,
    pub outstanding_growth_bytes: u64,
    pub estimated_bytes: u64,
    pub attempts: Vec<ProcessMemoryAttempt>,
}

/// A transferred proposal can also have a discarded source. The original
/// Task publication alone proves which conclusion won.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessMemorySubmission {
    pub at: std::time::Instant,
    pub transferred: bool,
    pub discarded: bool,
    pub error: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessMemoryOutcome {
    ProcessChanged,
    Stopping,
    BalancesUnavailable,
    BelowLimit,
    NoTarget,
    Stale,
    Submitted,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProcessMemoryProtection {
    pub candidates: Vec<ProcessMemoryCandidate>,
    pub selected: Option<ProcessMemoryTarget>,
    pub outcome: ProcessMemoryOutcome,
    pub submission: Option<ProcessMemorySubmission>,
}

impl ProcessMemoryProtection {
    pub(crate) fn skipped(outcome: ProcessMemoryOutcome) -> Self {
        Self {
            candidates: Vec::new(),
            selected: None,
            outcome,
            submission: None,
        }
    }
}

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution::runtime::{task::ExecutionFailure, task_control::TaskExecutionPort};
use novarocks_execution_types::{
    QueryId, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase, TaskState,
};
use novarocks_memory::{ExternalRef, LocalMemoryManager};
use std::{cmp::Reverse, sync::Arc};
/// The directory returns attempts in ordinal order. Keep the first
/// eligible original address per query, even if more attempts are live.
fn select<A>(
    process: WorkerProcessId,
    balances: Vec<(ExternalRef, i64, u64)>,
    mut visit: impl FnMut(QueryId) -> Vec<(A, ProcessMemoryAttempt)>,
) -> (ProcessMemoryProtection, Option<A>) {
    let mut report = ProcessMemoryProtection::skipped(ProcessMemoryOutcome::NoTarget);
    let mut winner = None;
    let mut best = None;
    for (id, accounted_bytes, outstanding_growth_bytes) in balances {
        let Some(estimated_bytes) = u64::try_from(accounted_bytes)
            .ok()
            .and_then(|q| q.checked_sub(outstanding_growth_bytes))
            .filter(|&n| n > 0)
        else {
            continue;
        };
        let query = QueryId::new(id.high() as i64, id.low() as i64);
        let rank = (estimated_bytes, Reverse(query));
        let mut attempts = Vec::new();
        for (address, mut attempt) in visit(query) {
            attempt.target = attempt.target.filter(|target| {
                target.node_execution == attempt.node_execution
                    && target.node_execution.worker_process_id() == process
                    && target.node_execution.query_execution_id().query_id() == query
                    && target
                        .task
                        .verify_node_execution(target.node_execution)
                        .is_ok()
            });
            if let Some(target) = attempt.target
                && best.is_none_or(|previous| rank > previous)
            {
                best = Some(rank);
                report.selected = Some(target);
                winner = Some(address);
            }
            attempts.push(attempt);
        }
        report.candidates.push(ProcessMemoryCandidate {
            query,
            accounted_bytes,
            outstanding_growth_bytes,
            estimated_bytes,
            attempts,
        });
    }
    (report, winner)
}

fn active_port(
    address: &Route,
    expected: Option<ProcessMemoryTarget>,
) -> Option<(ProcessMemoryTarget, Arc<Control>, TaskFailurePhase)> {
    let node_execution = address.identity;
    if address.published.closed.get().is_some() {
        return None;
    }
    let candidates = address
        .published
        .controls
        .read()
        .expect("execution controls")
        .clone();
    candidates.into_iter().find_map(|(task, (payload, weak))| {
        let target = ProcessMemoryTarget {
            task,
            payload,
            node_execution,
        };
        if expected.is_some_and(|original| original != target) {
            return None;
        }
        let port = weak.upgrade()?;
        let row = address.published.binding(task)?.snapshot().ok()?;
        if port.is_stopped()
            || port.accepted().is_some()
            || port.local.cleanup_started()
            || !matches!(row.status.state(), TaskState::Planned | TaskState::Running)
        {
            return None;
        }
        Some((
            target,
            port,
            if row.status.installed() {
                TaskFailurePhase::Execution
            } else {
                TaskFailurePhase::Preparation
            },
        ))
    })
}
impl WorkerTaskControl {
    /// Check live destinations only. No Task ports or execution rights
    /// are retained by the physical pressure fixture.
    #[cfg(novarocks_dev_controls)]
    pub fn active_memory_participants(&self) -> Vec<novarocks_execution_types::QueryExecutionId> {
        self.front
            .routes
            .addresses()
            .into_iter()
            .filter(|address| active_port(address, None).is_some())
            .map(|address| address.identity.query_execution_id())
            .collect()
    }

    pub fn protect_process_memory(
        &self,
        process: WorkerProcessId,
        memory: &LocalMemoryManager,
        limit_bytes: u64,
        resident_after_purge_bytes: u64,
        still_open: impl FnOnce() -> bool,
    ) -> ProcessMemoryProtection {
        use ProcessMemoryOutcome::*;
        if process != self.front.backend {
            return ProcessMemoryProtection::skipped(ProcessChanged);
        }
        if !self.front.serving.snapshot().accepts_work() {
            return ProcessMemoryProtection::skipped(Stopping);
        }
        let Some(cause) =
            ExecutionFailure::process_memory_limit(limit_bytes, resident_after_purge_bytes)
        else {
            return ProcessMemoryProtection::skipped(BelowLimit);
        };
        let Some(balances) = memory.query_growth_balances() else {
            return ProcessMemoryProtection::skipped(BalancesUnavailable);
        };
        let addresses = self.front.routes.addresses();
        let (report, winner) = select(process, balances, |query| {
            addresses
                .iter()
                .filter(|a| a.identity.query_execution_id().query_id() == query)
                .map(|a| {
                    let target = active_port(a, None).map(|(target, ..)| target);
                    (
                        a.clone(),
                        ProcessMemoryAttempt {
                            node_execution: a.identity,
                            target,
                        },
                    )
                })
                .collect()
        });
        let Some(address) = winner else { return report };
        submit(report, &address, cause, || {
            still_open() && self.front.serving.snapshot().accepts_work()
        })
    }
}

// Recheck the exact selected registration immediately before proposing.
// A transfer receipt says nothing about what the original writer chose.
fn submit(
    mut report: ProcessMemoryProtection,
    address: &Route,
    cause: ExecutionFailure,
    still_open: impl FnOnce() -> bool,
) -> ProcessMemoryProtection {
    use ProcessMemoryOutcome::*;
    let Some((_, control, phase)) = active_port(address, report.selected) else {
        report.outcome = Stale;
        return report;
    };
    if !still_open() {
        report.outcome = Stopping;
        return report;
    }
    let at = std::time::Instant::now();
    let (transferred, discarded) = control.propose(TaskConclusionProposal::Failed { cause, phase });
    report.submission = Some(ProcessMemorySubmission {
        at,
        transferred,
        discarded,
        error: false,
    });
    report.outcome = Submitted;
    report
}
#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_cluster_types::testkit::{coordinator_process_id, worker_process_id};
    use novarocks_execution_types::{
        AttemptId, NodeExecutionRef, QueryExecutionId, StageId, TaskId, TaskIdentity,
    };
    use novarocks_worker_decisions::creation::PayloadId;

    fn attempt(process: WorkerProcessId, query: QueryId, n: u64) -> ProcessMemoryAttempt {
        let execution = QueryExecutionId::new(query, AttemptId::new(n).unwrap()).unwrap();
        let node_execution = NodeExecutionRef::new(execution, coordinator_process_id(), process);
        ProcessMemoryAttempt {
            node_execution,
            target: Some(ProcessMemoryTarget {
                node_execution,
                task: TaskIdentity::new(
                    execution,
                    StageId::new(1).unwrap(),
                    TaskId::new(1).unwrap(),
                    process,
                ),
                payload: PayloadId(n),
            }),
        }
    }

    #[test]
    fn process_memory_ranks_posted_minus_pending_once_per_query_on_each_round() {
        let process = worker_process_id();
        const G: i64 = 1 << 30;
        let balances = vec![
            (ExternalRef::new(1, 7), 4 * G, (3 * G) as u64),
            (ExternalRef::new(2, 7), 7 * G / 2, 0),
            (ExternalRef::new(3, 7), 2 * G, 0),
            (ExternalRef::new(4, 7), 8 * G, 0),
            (ExternalRef::new(5, 7), 1, 2),
            (ExternalRef::new(6, 7), -1, 0),
            (ExternalRef::new(7, 7), 2, 2),
        ];
        let q2 = QueryId::new(2, 7);
        let first = attempt(process, q2, 1);
        let second = attempt(process, q2, 2);
        // At the next permitted round the original account can still
        // hold all 3.5 GiB. Recheck each attempt without crediting a stop.
        for (live, expected) in [(2, (2, 1)), (1, (2, 2)), (0, (3, 1))] {
            let mut visits = Vec::new();
            let (report, address) = select(process, balances.clone(), |query| {
                visits.push(query.high());
                let key = query.high();
                if query == q2 {
                    return vec![
                        (
                            (key, 1),
                            ProcessMemoryAttempt {
                                target: first.target.filter(|_| live == 2),
                                ..first
                            },
                        ),
                        (
                            (key, 2),
                            ProcessMemoryAttempt {
                                target: second.target.filter(|_| live > 0),
                                ..second
                            },
                        ),
                    ];
                }
                let mut one = attempt(process, query, 1);
                if key == 4 {
                    one.target = None;
                }
                vec![((key, 1), one)]
            });
            assert_eq!(visits, [1, 2, 3, 4]);
            assert_eq!(address, Some(expected));
            assert_eq!(report.candidates.len(), 4);
            assert_eq!(report.candidates[1].attempts.len(), 2);
            assert_eq!(report.candidates[1].estimated_bytes, (7 * G / 2) as u64);
            if live > 0 {
                assert_eq!(
                    report.selected,
                    if live == 2 {
                        first.target
                    } else {
                        second.target
                    }
                );
            }
        }
    }

    #[test]
    fn process_memory_tie_uses_both_query_halves_and_rejects_replacement_processes() {
        let process = worker_process_id();
        let balances = vec![
            (ExternalRef::new(1, 3), 5, 0),
            (ExternalRef::new(u64::MAX, 4), 5, 0),
            (ExternalRef::new(u64::MAX, 3), 7, 2),
        ];
        let (report, address) = select(process, balances.clone(), |q| {
            vec![(q, attempt(process, q, 1))]
        });
        assert_eq!(address, Some(QueryId::new(-1, 3)));
        assert_eq!(report.selected.unwrap().task.worker_process_id(), process);
        let replacement = worker_process_id();
        let (report, address) =
            select(process, balances, |q| vec![(q, attempt(replacement, q, 1))]);
        assert!(address.is_none() && report.selected.is_none() && report.submission.is_none());
        assert_eq!(report.outcome, ProcessMemoryOutcome::NoTarget);
    }

    #[tokio::test(start_paused = true)]
    async fn process_memory_proposal_competes_in_the_original_task_writer() {
        use crate::coordination::writer::tests::{Fixture, task};
        use novarocks_execution_types::{TerminationDetail, failure::FailureProjection};

        for abort_first in [false, true] {
            let mut fixture = Fixture::active(false).await;
            fixture.running().await;
            let route = fixture.writer.route.clone();
            let process = task(1).worker_process_id();
            let query = task(1).query_execution_id().query_id();
            let balance = (
                ExternalRef::new(query.high() as u64, query.low() as u64),
                2048,
                0,
            );
            let choose = || {
                select(process, vec![balance], |_| {
                    vec![(
                        (),
                        ProcessMemoryAttempt {
                            node_execution: route.identity,
                            target: active_port(&route, None).map(|(target, ..)| target),
                        },
                    )]
                })
            };
            let (report, choice) = choose();
            assert!(choice.is_some());
            assert_eq!(report.selected.unwrap().task, task(1));
            let cause = || ExecutionFailure::process_memory_limit(1024, 2048).unwrap();
            let abort = abort_first.then(|| fixture.abort());
            let sent = submit(report.clone(), &route, cause(), || true);
            assert_eq!(sent.outcome, ProcessMemoryOutcome::Submitted);
            assert!(sent.submission.unwrap().transferred);
            let abort = abort.unwrap_or_else(|| fixture.abort());
            fixture.host.finish();
            fixture.until(|w| w.business.is_empty()).await;
            assert!(abort.await.is_ok());
            let snapshot = route
                .published
                .binding(task(1))
                .unwrap()
                .snapshot()
                .unwrap();
            if abort_first {
                assert_eq!(snapshot.status.state(), TaskState::Aborted);
            } else {
                let Some(TerminationDetail::Failed(failure)) = snapshot.status.termination() else {
                    panic!("expected process failure")
                };
                assert_eq!(failure.fact(), cause().failure_fact());
            }
            assert!(snapshot.convergence.actual_stopped());
            let stale = submit(report, &route, cause(), || true);
            assert_eq!(stale.outcome, ProcessMemoryOutcome::Stale);
            assert!(stale.submission.is_none());
            let (retry, choice) = choose();
            assert!(choice.is_none());
            assert_eq!(retry.candidates[0].estimated_bytes, 2048);
            assert!(retry.selected.is_none());
            fixture.shutdown().await;
        }
    }
}
