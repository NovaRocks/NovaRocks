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

use super::node_support::*;
use novarocks_execution_types::{
    FINAL_TASK_INFO_MAX_OPERATORS, OperatorStats, PlanNodeId, SafeDetail, SplitProgress,
    TaskExecutionCounters, TaskFinalCounters, TaskResourceFacts, TaskStopVersion, TaskWriterFacts,
};
use novarocks_worker_decisions::node_execution::Statistics;

fn sample(statistics: Statistics) -> Input {
    Input::Snapshot {
        task: task(1),
        statistics: Box::new(statistics),
    }
}
fn operators(rows: u64) -> TerminalStatistics {
    TerminalStatistics {
        statistics: vec![
            OperatorStats::new(1, SafeDetail::truncating("scan")).with_output_rows(rows),
        ],
        truncated: false,
    }
}
fn final_outcome(rows: u64) -> Input {
    let mut input = outcome(true);
    if let Input::ExecutionOutcome { outcome, .. } = &mut input {
        outcome.final_statistics = Some(operators(rows));
    }
    input
}
fn counters(effects: &[Effect]) -> TaskFinalCounters {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::PublishFinalCounters(counters) => Some(*counters),
            _ => None,
        })
        .unwrap()
}
fn read(stop_version: TaskStopVersion) -> Command {
    Command::GetFinalInfo {
        task: task(1),
        stop_version,
    }
}
fn progress() -> SplitProgress {
    SplitProgress {
        plan_node_id: PlanNodeId::new(3).unwrap(),
        received_through: None,
        dequeued_through: None,
        queued_items: 0,
        queued_bytes: 0,
        window_bytes: 64,
        closed: false,
    }
}

#[test]
fn periodic_publication_coalesces_memory_progress_counters_and_writer_facts() {
    let mut m = Model::running();
    let writer = TaskWriterFacts::empty().with_prepared_write_entries(3);
    m.send(sample(Statistics {
        writer: Some(writer),
        memory: Some(TaskResourceFacts::empty().with_memory_reservation_bytes(3)),
        ..Default::default()
    }));
    let before = m.core.status(task(1)).unwrap().clone();
    let counters = TaskExecutionCounters {
        running_drivers: Some(2),
        blocked_drivers: Some(1),
        waiting_for_memory: Some(true),
        physical_input_bytes: Some(0),
        ..Default::default()
    };
    let pending = m.send(sample(Statistics {
        counters: Some(counters),
        memory: Some(
            TaskResourceFacts::empty()
                .with_memory_reservation_bytes(5)
                .with_peak_memory_reservation_bytes(9),
        ),
        ..Default::default()
    }));
    assert!(pending.is_empty());
    assert_eq!(m.core.status(task(1)), Some(&before));
    let deadline = MonotonicInstant::from_origin(Duration::from_millis(100));
    assert_eq!(m.core.next_due(at(0)), Some(deadline));
    m.now = deadline;
    let due = m.send(Input::Due {
        last_access: at(0),
        check_abandonment: false,
    });
    let [Effect::PublishMetrics { snapshot, .. }] = due.as_slice() else {
        panic!()
    };
    assert_eq!(snapshot.writer(), Some(writer));
    assert_eq!(snapshot.execution_counters(), Some(counters));
    assert_eq!(snapshot.resources().memory_reservation_bytes(), Some(5));
    assert_eq!(
        snapshot.resources().peak_memory_reservation_bytes(),
        Some(9)
    );
    assert!(snapshot.version() > before.version());
    assert_eq!(m.core.next_due(at(0)), Some(at(30)));

    // The same memory, or a sample without memory, changes nothing.
    let current = m.core.status(task(1)).unwrap().clone();
    for memory in [Some(current.resources()), None] {
        let repeated = m.send(sample(Statistics {
            counters: Some(counters),
            memory,
            ..Default::default()
        }));
        assert!(repeated.is_empty());
        assert_eq!(m.core.next_due(at(0)), Some(at(30)));
        assert_eq!(m.core.status(task(1)), Some(&current));
    }
}

fn usage(value: u64) -> TaskExecutionCounters {
    TaskExecutionCounters {
        total_drivers: Some(1),
        cpu_time_nanos: Some(value),
        physical_input_bytes: Some(value),
        completed_drivers: Some(1),
        ..TaskExecutionCounters::no_work()
    }
}

fn outcome_with_counters(value: u64) -> Input {
    let mut input = final_outcome(value);
    let Input::ExecutionOutcome { outcome, .. } = &mut input else {
        unreachable!()
    };
    outcome.counters = Some(usage(value));
    input
}

#[test]
fn logical_status_refreshes_the_whole_sample_and_only_exit_reports_final_counters() {
    let running = TaskExecutionCounters {
        running_drivers: Some(1),
        completed_drivers: Some(0),
        ..usage(2)
    };
    let earlier = || {
        sample(Statistics {
            counters: Some(running),
            ..Default::default()
        })
    };
    for previous in [None, Some(running)] {
        for stopped in [Some(usage(9)), Some(usage(12)), None] {
            let mut m = Model::running();
            if previous.is_some() {
                m.send(earlier());
            }
            assert_eq!(
                m.core.status(task(1)).unwrap().execution_counters(),
                previous
            );
            m.send(Input::DriversStopped { task: task(1) });
            let published = m.send(outcome_with_counters(9));
            let status = m.core.status(task(1)).unwrap().clone();
            assert_eq!(status.state(), TaskState::Finished);
            assert_eq!(status.execution_counters(), Some(usage(9)));
            assert!(published.iter().any(|effect| matches!(effect,
                Effect::PublishTask {snapshot, convergence, ..}
                    if snapshot == &status && !convergence.actual_stopped() && convergence.final_counters().is_none()
            )));
            assert!(
                !published
                    .iter()
                    .any(|effect| matches!(effect, Effect::PublishFinalCounters(_)))
            );
            assert!(m.send(earlier()).is_empty());
            assert_eq!(m.core.status(task(1)), Some(&status));

            let joined = m.send(Input::ExecutionExited {
                task: task(1),
                counters: stopped,
            });
            let receipt = counters(&joined);
            assert_eq!(receipt.final_counters(), stopped.unwrap_or_default());
            let actual = m.core.decided_task(task(1)).unwrap().convergence();
            assert!(actual.actual_stopped());
            assert_eq!(actual.final_counters(), Some(receipt.final_counters()));
            assert!(m.send(earlier()).is_empty());
            assert_eq!(m.core.status(task(1)), Some(&status));
        }
    }
}

#[test]
fn the_exact_stop_version_precedes_later_convergence_and_compaction() {
    let mut m = Model::running();
    let stopped = m.send(Input::DriversStopped { task: task(1) });
    assert!(matches!(&stopped[..], [Effect::AcknowledgeStopped { .. }]));
    let terminal = m.send(final_outcome(4));
    assert!(
        !terminal
            .iter()
            .any(|e| matches!(e, Effect::PublishFinalCounters(_)))
    );
    expect(
        &m.command(read(TaskStopVersion::FIRST)),
        OperationOutcome::InvalidStateOrRequest,
    );
    let actual = TaskExecutionCounters {
        physical_written_bytes: Some(4096),
        committed_write_rows: Some(2),
        unknown_write_rows: Some(1),
        ..TaskExecutionCounters::no_work()
    };
    let joined = m.send(Input::ExecutionExited {
        task: task(1),
        counters: Some(actual),
    });
    let frozen = counters(&joined);
    assert_eq!(frozen.final_counters(), actual);
    assert!(joined.iter().any(|e| matches!(e, Effect::LocalTaskProgress { first_actual_stop: true, snapshot, .. }
        if snapshot.actual_stopped() && snapshot.version() == frozen.version().get() && snapshot.final_counters() == Some(actual))));
    let early = m.command(read(frozen.version()));
    assert!(
        matches!(reply(&early).body.as_ref(), Body::FinalInfo(info) if info.key()==frozen.final_info_key())
    );
    let convergence = m.core.decided_task(task(1)).unwrap().convergence();
    assert!(
        convergence.retired()
            && convergence.resources_converged()
            && convergence.conclusion_stable()
    );
    assert!(convergence.version() > frozen.version().get());
    let late = m.command(read(frozen.version()));
    assert_eq!(reply(&early).body, reply(&late).body);
    expect(
        &m.command(read(TaskStopVersion::new(convergence.version()).unwrap())),
        OperationOutcome::InvalidStateOrRequest,
    );
}

#[test]
fn missing_final_counters_never_inherit_a_running_sample_or_imply_zero() {
    let mut m = Model::running();
    m.send(sample(Statistics {
        counters: Some(TaskExecutionCounters::no_work()),
        ..Default::default()
    }));
    m.finish(true);
    assert_eq!(
        m.core.status(task(1)).unwrap().execution_counters(),
        Some(TaskExecutionCounters::no_work())
    );
    let final_counters = counters(&m.send(exited(1)));
    assert_eq!(
        final_counters.final_counters(),
        TaskExecutionCounters::default()
    );
    assert_eq!(final_counters.final_counters().running_drivers, None);
    expect(
        &m.command(read(final_counters.version())),
        OperationOutcome::Idempotent,
    );
}

#[test]
fn final_operator_facts_are_exact_and_survive_late_samples_until_their_own_expiry() {
    let mut m = Model::running();
    let mut initial = operators(3);
    initial.truncated = true;
    m.send(sample(Statistics {
        operators: Some(initial),
        ..Default::default()
    }));
    m.send(Input::DriversStopped { task: task(1) });
    m.send(final_outcome(7));
    let late = || {
        sample(Statistics {
            operators: Some(operators(200)),
            ..Default::default()
        })
    };
    assert!(m.send(late()).is_empty());
    let final_counters = counters(&m.send(exited(1)));
    assert!(m.send(late()).is_empty());
    let answer = m.command(read(final_counters.version()));
    assert!(matches!(reply(&answer).body.as_ref(), Body::FinalInfo(info)
        if info.operator_stats() == operators(7).statistics && !info.operator_stats_truncated()));
    m.now = at(120);
    expect(
        &m.command(read(final_counters.version())),
        OperationOutcome::Idempotent,
    );
    assert_eq!(m.core.state(), NodeExecutionState::Active);
}

#[test]
fn a_second_outcome_cannot_replace_a_sealed_sample() {
    let mut m = Model::running();
    m.send(Input::DriversStopped { task: task(1) });
    m.send(outcome_with_counters(9));
    let status = m.core.status(task(1)).unwrap().clone();
    m.reject(outcome_with_counters(12));
    assert_eq!(status.state(), TaskState::Finished);
    assert_eq!(status.execution_counters(), Some(usage(9)));
    assert_eq!(m.core.status(task(1)), Some(&status));
}

#[test]
fn oversized_final_statistics_never_publish_the_terminal_snapshot() {
    let mut m = Model::running();
    m.send(Input::DriversStopped { task: task(1) });
    let mut input = outcome(true);
    if let Input::ExecutionOutcome { outcome, .. } = &mut input {
        outcome.final_statistics = Some(TerminalStatistics {
            statistics: vec![
                OperatorStats::new(1, SafeDetail::truncating("scan"));
                FINAL_TASK_INFO_MAX_OPERATORS + 1
            ],
            truncated: true,
        });
    }
    m.reject(input);
    assert_eq!(m.state(1), TaskState::Running);
}

#[test]
fn dequeue_and_close_alone_publish_complete_versions() {
    let mut m = Model::running();
    let mut p = SplitProgress {
        received_through: Some(1),
        queued_items: 1,
        queued_bytes: 100,
        ..progress()
    };
    for tick in 0..3 {
        let before = m.core.status(task(1)).unwrap().version();
        m.now = MonotonicInstant::from_origin(Duration::from_millis(tick * 100));
        m.send(sample(Statistics {
            split_progress: vec![p].into(),
            ..Default::default()
        }));
        let after = m.core.status(task(1)).unwrap();
        assert!(after.version() > before);
        assert_eq!(&**after.split_progress(), &[p]);
        p.dequeued_through = Some(1);
        p.queued_items = 0;
        p.queued_bytes = 0;
        p.closed = tick == 1;
    }
}

#[test]
fn first_installed_version_carries_the_initial_queues_or_a_newer_sample() {
    for newer in [false, true] {
        let mut m = Model::active();
        m.command(create(1));
        let mut initial = progress();
        if newer {
            initial.received_through = Some(1);
            m.send(sample(Statistics {
                split_progress: vec![initial].into(),
                ..Default::default()
            }));
            assert!(m.core.status(task(1)).unwrap().split_progress().is_empty());
        }
        let installed = m.send(Input::Installed {
            task: task(1),
            withdrawable_edges: Default::default(),
            split_progress: vec![progress()].into(),
        });
        assert!(
            matches!(&installed[..], [Effect::PublishTask { snapshot, .. }]
            if snapshot.installed() && **snapshot.split_progress() == [initial])
        );
    }
}

#[test]
fn final_progress_and_memory_are_published_with_the_terminal_state() {
    let mut m = Model::running();
    m.send(Input::DriversStopped { task: task(1) });
    let final_progress = SplitProgress {
        closed: true,
        ..progress()
    };
    let mut input = outcome(true);
    if let Input::ExecutionOutcome { outcome, .. } = &mut input {
        outcome.final_split_progress = vec![final_progress].into();
        outcome.final_memory =
            Some(TaskResourceFacts::empty().with_peak_memory_reservation_bytes(61));
    }
    m.send(input);
    let status = m.core.status(task(1)).unwrap();
    assert_eq!(status.state(), TaskState::Finished);
    assert_eq!(&**status.split_progress(), &[final_progress]);
    assert_eq!(status.resources().peak_memory_reservation_bytes(), Some(61));
}

#[test]
fn filter_advertisements_and_reads_survive_retirement() {
    let mut m = Model::running();
    let version = DomainVersion::FIRST;
    m.send(Input::FilterPublished {
        task: task(1),
        version,
        payload: PayloadId(17),
        domain_count: 3,
    });
    let status = m.core.status(task(1)).unwrap();
    assert_eq!(status.dynamic_filters().unwrap().domain_count(), 3);
    let read = |acknowledged| Command::GetDynamicFilters {
        task: task(1),
        acknowledged,
    };
    let result = m.command(read(None));
    assert!(
        matches!(reply(&result).body.as_ref(), Body::ReadPayload { version: v, payload: PayloadId(17), outcome: OperationOutcome::Accepted } if *v == version)
    );
    expect(
        &m.command(read(Some(DomainVersion::new(2).unwrap()))),
        OperationOutcome::InvalidStateOrRequest,
    );
    m.finish(true);
    m.send(exited(1));
    for _ in 0..2 {
        let after = m.command(read(None));
        assert!(
            matches!(reply(&after).body.as_ref(), Body::ReadPayload { version: v, payload: PayloadId(17), outcome: OperationOutcome::Accepted } if *v == version)
        );
    }
    expect(
        &m.command(read(Some(version))),
        OperationOutcome::Idempotent,
    );
}
