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
use novarocks_execution_contract::TaskExecutionCounters;

#[test]
fn metric_deadline_coalesces_facts_without_expiring_the_application_lease_or_erasing_writer_facts()
{
    use novarocks_execution_contract::{TaskResourceFacts, TaskWriterFacts};
    let mut core = core(8, 2);
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    let writer = TaskWriterFacts::empty().with_written(3, 99);
    core.handle(
        at(0),
        ParticipationInput::Metrics {
            task: task(1),
            facts: TaskResourceFacts::empty().with_running_drivers(1),
            writer: Some(writer),
        },
        &mut port,
    )
    .unwrap();
    let pending = core
        .handle(
            at(0),
            ParticipationInput::Metrics {
                task: task(1),
                facts: TaskResourceFacts::empty().with_running_drivers(2),
                writer: None,
            },
            &mut port,
        )
        .unwrap();
    assert!(pending.effects.is_empty());
    let before = core.task(task(1)).unwrap().published.clone();
    let counters = TaskExecutionCounters {
        running_drivers: Some(2),
        physical_input_bytes: Some(0),
        ..TaskExecutionCounters::default()
    };
    let pending = core
        .handle(
            at(0),
            ParticipationInput::ExecutionCounters {
                task: task(1),
                counters,
                operators: None,
                memory: Some(
                    TaskResourceFacts::empty()
                        .with_memory_reservation_bytes(5)
                        .with_peak_memory_reservation_bytes(9),
                ),
            },
            &mut port,
        )
        .unwrap();
    assert!(pending.effects.is_empty());
    assert_eq!(core.task(task(1)).unwrap().published, before);
    let metric_deadline = MonotonicInstant::from_origin(Duration::from_millis(100));
    assert_eq!(core.next_deadline(), Some(metric_deadline));
    let tick = core
        .handle(metric_deadline, ParticipationInput::Tick, &mut port)
        .unwrap();
    assert_eq!(core.state(), ParticipationState::Active);
    assert!(tick.effects.iter().any(|effect| matches!(effect,
        ParticipationEffect::PublishMetrics { facts, writer: Some(value), snapshot, .. }
            if facts.running_drivers() == Some(2) && *value == writer
            && facts.memory_reservation_bytes() == Some(5)
            && facts.peak_memory_reservation_bytes() == Some(9)
            && snapshot.version() > before.version()
            && snapshot.execution_counters() == Some(counters)
    )));
}

#[test]
fn actual_publications_carry_each_convergence_field_and_their_exact_versions() {
    use novarocks_execution_contract::{OperatorStatistics, SafeDetail, TaskConvergenceVersion};
    use novarocks_worker_decisions::participation::{PreparationExitOwner, TerminalStatistics};
    let (mut core, mut port) = completion_fixture();
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::PreparationExitHold {
            task: task(1),
            preparation_exit_owner: PreparationExitOwner::Preparation,
            held: true,
        },
    );
    let released = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::OutputReleased,
        },
    );
    let released_snapshot = released
        .effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::PublishTaskConvergence {
                version, snapshot, ..
            } => {
                assert_eq!(*version, snapshot.version());
                Some(*snapshot)
            }
            _ => None,
        })
        .expect("an independent output release publishes even under a preparation hold");
    assert!(released_snapshot.output_released());
    assert!(!released_snapshot.actual_stopped());
    assert_eq!(
        released
            .effects
            .iter()
            .filter(|e| matches!(e, ParticipationEffect::PublishTaskConvergence { .. }))
            .count(),
        1
    );
    completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionIntent {
            task: task(1),
            completed_output: Some(TaskOutputFacts::new(true)),
        },
    );
    let measured = OperatorStatistics::new(1, SafeDetail::new("scan").unwrap()).with_output_rows(0);
    let deferred_exit = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::CompletionExited {
            task: task(1),
            operators: Some(TerminalStatistics {
                statistics: vec![measured.clone()],
                truncated: false,
            }),
            counters: TaskExecutionCounters {
                physical_written_bytes: Some(4096),
                ..TaskExecutionCounters::no_work()
            },
        },
    );
    assert!(
        !deferred_exit
            .effects
            .iter()
            .any(|e| matches!(e, ParticipationEffect::PublishTaskConvergence { .. }))
    );
    let predicted_version = TaskConvergenceVersion::new(released_snapshot.version() + 2).unwrap();
    let pending = completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(9),
            ParticipationCommand::GetFinalInfo {
                task: task(1),
                stop_version: predicted_version,
            },
        ),
    );
    assert_eq!(
        pending.requests[0].result,
        RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
    );
    let terminal = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::PreparationExitHold {
            task: task(1),
            preparation_exit_owner: PreparationExitOwner::Preparation,
            held: false,
        },
    );
    let actual_exit = terminal
        .effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::PublishTaskConvergence {
                version,
                snapshot,
                first_actual_stop: true,
                ..
            } => {
                assert_eq!(*version, snapshot.version());
                Some(*snapshot)
            }
            _ => None,
        })
        .expect("the real exit publishes the applied receipts");
    assert!(
        actual_exit.actual_stopped()
            && actual_exit.resources_converged()
            && actual_exit.output_released()
    );
    assert!(!actual_exit.conclusion_stable());
    assert_eq!(
        actual_exit.final_counters().unwrap().physical_written_bytes,
        Some(4096)
    );
    assert_eq!(
        actual_exit.final_counters().unwrap().physical_input_bytes,
        Some(0)
    );
    assert!(actual_exit.version() > released_snapshot.version());
    let stop_version = TaskConvergenceVersion::new(actual_exit.version()).unwrap();
    assert_eq!(stop_version, predicted_version);
    let final_info = completion_step(
        &mut core,
        &mut port,
        rpc(
            operation(10),
            ParticipationCommand::GetFinalInfo {
                task: task(1),
                stop_version,
            },
        ),
    );
    let info = final_info_reply(&final_info, port.request_token(operation(10)));
    assert_eq!(info.key().stop_version(), stop_version);
    assert_eq!(info.operator_statistics(), &[measured]);
    let stable = terminal
        .effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::PublishTask {
                state: TaskState::Finished,
                convergence,
                ..
            } => Some(*convergence),
            _ => None,
        })
        .expect("the actual terminal publication carries its final neutral convergence");
    assert!(stable.conclusion_stable() && stable.retirement_ready());
    assert!(stable.version() > actual_exit.version());
    assert_eq!(stable.final_counters(), actual_exit.final_counters());
    for fact in [
        PhysicalFact::LoaderExited,
        PhysicalFact::PreparationBodyExited,
        PhysicalFact::PreparationExited,
    ] {
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::Physical {
                task: task(1),
                fact,
            },
        );
    }
    let retired = completion_step(
        &mut core,
        &mut port,
        ParticipationInput::Physical {
            task: task(1),
            fact: PhysicalFact::RootIdle,
        },
    );
    let final_snapshot = retired
        .effects
        .iter()
        .find_map(|effect| match effect {
            ParticipationEffect::RetireTask { convergence, .. } => Some(*convergence),
            _ => None,
        })
        .expect("actual retirement publishes the final monotonic view");
    assert!(final_snapshot.retired());
    assert!(!final_snapshot.retirement_ready());
    assert!(final_snapshot.version() > stable.version());
    assert_eq!(
        final_snapshot,
        core.task(task(1)).unwrap().convergence.snapshot()
    );
}
