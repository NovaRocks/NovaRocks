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

use super::fixtures::*;
use novarocks_execution_types::TaskExecutionCounters;
use novarocks_execution_types::{OperationOutcome, ParticipationState, TaskOutputFacts, TaskState};
use novarocks_worker_decisions::{
    participation::{
        ParticipationCommand, ParticipationEffect, ParticipationInput, PhysicalFact, RequestResult,
    },
    retention::MonotonicInstant,
};
use std::time::Duration;

#[test]
fn metric_deadline_coalesces_facts_without_expiring_the_application_lease_or_erasing_writer_facts()
{
    use novarocks_execution_types::{TaskResourceFacts, TaskWriterFacts};
    let mut core = core();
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
                split_progress: Default::default(),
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
    use novarocks_execution_types::{OperatorStatistics, SafeDetail, TaskStopVersion};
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
            ParticipationEffect::LocalTaskProgress {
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
            .filter(|e| matches!(e, ParticipationEffect::LocalTaskProgress { .. }))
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
            .any(|e| matches!(e, ParticipationEffect::LocalTaskProgress { .. }))
    );
    let predicted_version = TaskStopVersion::new(released_snapshot.version() + 2).unwrap();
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
            ParticipationEffect::LocalTaskProgress {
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
    let stop_version = TaskStopVersion::new(actual_exit.version()).unwrap();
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

mod terminal_observation {
    use crate::fixtures::terminal::*;
    #[test]
    fn pending_terminal_samples_cannot_replace_the_actual_stop_measurements() {
        let mut model = Model::new();
        model.apply(ParticipationInput::OperatorStatistics {
            task: task(),
            statistics: statistics(3),
            truncated: true,
        });
        model.observe(success(true));
        assert_eq!(model.core.task(task()).unwrap().state, TaskState::Running);
        assert!(model.core.task(task()).unwrap().statistics_sealed);
        model.apply(ParticipationInput::OperatorStatistics {
            task: task(),
            statistics: statistics(99),
            truncated: false,
        });
        assert_eq!(
            model.core.task(task()).unwrap().operator_statistics,
            statistics(7)
        );
        model.complete(success(true).final_statistics);
        let info = model.final_info(10);
        assert_eq!(info.operator_statistics(), statistics(7));
        assert!(!info.operator_statistics_truncated());
        model.apply(ParticipationInput::OperatorStatistics {
            task: task(),
            statistics: statistics(123),
            truncated: false,
        });
        assert_eq!(model.final_info(11), info);
    }
    #[test]
    fn incomplete_positive_output_and_finish_without_a_prior_termination_are_rejected() {
        for intent in [
            TerminalIntent::SuccessfulProduction {
                completed_output: Some(TaskOutputFacts::new(false)),
            },
            TerminalIntent::FinishExistingTermination {
                output: Some(TaskOutputFacts::new(false)),
            },
            TerminalIntent::FinishExistingTermination { output: None },
        ] {
            let mut model = Model::new();
            let refused = model.core.handle(
                at(0),
                ParticipationInput::TerminalObservation {
                    task: task(),
                    observation: TerminalObservation {
                        intent,
                        normal_close_validated: false,
                        output_released: true,
                        final_memory: None,
                        final_split_progress: Default::default(),
                        final_statistics: None,
                    },
                },
                &mut model.port,
            );
            assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
            let record = model.core.task(task()).unwrap();
            assert!(!record.terminal_observation_received);
            assert!(!record.statistics_sealed);
            assert!(!record.output_released && !record.actual_stopped);
        }
    }
    #[test]
    fn an_original_terminal_observation_cannot_be_registered_twice() {
        let mut model = Model::new();
        model.observe(success(true));
        let refused = model.core.handle(
            at(0),
            ParticipationInput::TerminalObservation {
                task: task(),
                observation: success(true),
            },
            &mut model.port,
        );
        assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
        assert_eq!(model.core.task(task()).unwrap().state, TaskState::Running);
        assert!(
            model
                .core
                .task(task())
                .unwrap()
                .conclusion
                .accepted
                .is_none()
        );
    }
    #[test]
    fn oversized_final_statistics_are_rejected_before_observation_or_output_release() {
        let mut model = Model::new();
        let mut observation = success(true);
        observation.final_statistics = Some(TerminalStatistics {
            statistics: vec![
                OperatorStatistics::new(1, SafeDetail::truncating("scan"));
                novarocks_execution_types::FINAL_TASK_INFO_MAX_OPERATORS + 1
            ],
            truncated: true,
        });
        let refused = model.core.handle(
            at(0),
            ParticipationInput::TerminalObservation {
                task: task(),
                observation,
            },
            &mut model.port,
        );
        assert_eq!(refused.unwrap_err(), CoreError::IllegalFact);
        let record = model.core.task(task()).unwrap();
        assert!(!record.terminal_observation_received && !record.statistics_sealed);
        assert!(!record.output_released && !record.actual_stopped);
        assert!(record.conclusion.accepted.is_none());
    }
}

mod sequences {
    use crate::fixtures::*;

    use novarocks_execution_types::{CancelReason, OperationOutcome, TaskOutputFacts};
    use novarocks_worker_decisions::{
        creation::PayloadId,
        observation::SubscriptionId,
        participation::{ParticipationCommand, ParticipationInput, PhysicalFact, RequestResult},
    };
    use std::time::Duration;
    #[test]
    fn final_info_requires_the_actual_stop_and_freezes_original_operator_facts() {
        use novarocks_execution_types::{
            OperatorStatistics, SafeDetail, TaskResourceFacts, TaskWriterFacts,
        };
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        loaded(&mut core, &mut port, 1);
        let writer = TaskWriterFacts::empty().with_written(7, 1234);
        core.handle(
            at(0),
            ParticipationInput::Metrics {
                task: task(1),
                facts: TaskResourceFacts::empty().with_cpu_time(Duration::from_millis(5)),
                writer: Some(writer),
            },
            &mut port,
        )
        .unwrap();
        let statistics =
            vec![OperatorStatistics::new(1, SafeDetail::truncating("scan")).with_output_rows(7)];
        core.handle(
            at(0),
            ParticipationInput::OperatorStatistics {
                task: task(1),
                statistics: statistics.clone(),
                truncated: true,
            },
            &mut port,
        )
        .unwrap();
        core.apply_fixture(
            at(0),
            rpc(
                operation(2),
                ParticipationCommand::Cancel {
                    task: task(1),
                    reason: CancelReason::UpstreamNoLongerNeeded,
                },
            ),
            &mut port,
        )
        .unwrap();
        core.handle(
            at(0),
            ParticipationInput::Finish { task: task(1) },
            &mut port,
        )
        .unwrap();
        assert_eq!(core.task(task(1)).unwrap().published.writer(), Some(writer));
        assert!(!core.task(task(1)).unwrap().actual_stopped);
        let premature = completion_step(
            &mut core,
            &mut port,
            rpc(
                operation(3),
                ParticipationCommand::GetFinalInfo {
                    task: task(1),
                    stop_version: novarocks_execution_types::TaskStopVersion::FIRST,
                },
            ),
        );
        assert_eq!(
            premature.requests[0].result,
            RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest)
        );
        let completion = completion_step(
            &mut core,
            &mut port,
            ParticipationInput::CompletionExited {
                task: task(1),
                counters: novarocks_execution_types::TaskExecutionCounters::no_work(),
                operators: Some(
                    novarocks_worker_decisions::participation::TerminalStatistics {
                        statistics: statistics.clone(),
                        truncated: true,
                    },
                ),
            },
        );
        let stop_version = actual_stop_version(&completion);
        let final_step = completion_step(
            &mut core,
            &mut port,
            rpc(
                operation(4),
                ParticipationCommand::GetFinalInfo {
                    task: task(1),
                    stop_version,
                },
            ),
        );
        let info = final_info_reply(&final_step, port.request_token(operation(4)));
        assert_eq!(
            info.key(),
            novarocks_execution_types::FinalTaskInfoKey::new(task(1), stop_version)
        );
        assert_eq!(info.operator_statistics(), statistics);
        assert!(info.operator_statistics_truncated());
    }
    #[test]
    fn the_exact_stop_snapshot_survives_later_convergence_and_compaction() {
        use novarocks_execution_types::{OperatorStatistics, SafeDetail};
        let (mut core, mut port) = completion_fixture();
        let statistics = |rows| {
            vec![OperatorStatistics::new(1, SafeDetail::truncating("scan")).with_output_rows(rows)]
        };
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::OperatorStatistics {
                task: task(1),
                statistics: statistics(10),
                truncated: true,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::OperatorStatistics {
                task: task(1),
                statistics: statistics(2),
                truncated: false,
            },
        );
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::CompletionIntent {
                task: task(1),
                completed_output: Some(TaskOutputFacts::new(true)),
            },
        );
        let stopped = completion_step(
            &mut core,
            &mut port,
            ParticipationInput::CompletionExited {
                task: task(1),
                operators: Some(
                    novarocks_worker_decisions::participation::TerminalStatistics {
                        statistics: statistics(7),
                        truncated: false,
                    },
                ),
                counters: novarocks_execution_types::TaskExecutionCounters::default(),
            },
        );
        let stop_version = actual_stop_version(&stopped);
        let read = completion_step(
            &mut core,
            &mut port,
            rpc(
                operation(11),
                ParticipationCommand::GetFinalInfo {
                    task: task(1),
                    stop_version,
                },
            ),
        );
        let info = final_info_reply(&read, port.request_token(operation(11)));
        assert_eq!(info.operator_statistics(), statistics(7));
        assert!(!info.operator_statistics_truncated());
        // Late producer observations cannot rewrite the immutable final export.
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::OperatorStatistics {
                task: task(1),
                statistics: statistics(99),
                truncated: false,
            },
        );
        for fact in [
            PhysicalFact::LoaderExited,
            PhysicalFact::PreparationBodyExited,
            PhysicalFact::PreparationExited,
            PhysicalFact::OutputReleased,
            PhysicalFact::RootIdle,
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
        let task_record = core.task(task(1)).unwrap();
        let advanced = task_record.convergence.snapshot();
        assert!(advanced.retired() && advanced.version() > stop_version.get());
        let wrong_version =
            novarocks_execution_types::TaskStopVersion::new(advanced.version()).unwrap();
        let payload = task_record.payload;
        let close_epoch = task_record.applied_close_generation;
        completion_step(
            &mut core,
            &mut port,
            ParticipationInput::TaskExecutionCustodyRetired {
                task: task(1),
                payload,
                close_epoch,
            },
        );
        assert!(core.task(task(1)).is_none());
        assert!(core.decided_task(task(1)).is_some());
        let mismatched = completion_step(
            &mut core,
            &mut port,
            rpc(
                operation(13),
                ParticipationCommand::GetFinalInfo {
                    task: task(1),
                    stop_version: wrong_version,
                },
            ),
        );
        assert_eq!(
            mismatched.requests[0].result,
            RequestResult::Outcome(OperationOutcome::InvalidStateOrRequest),
        );
        let reread = completion_step(
            &mut core,
            &mut port,
            rpc(
                operation(12),
                ParticipationCommand::GetFinalInfo {
                    task: task(1),
                    stop_version,
                },
            ),
        );
        let later = final_info_reply(&reread, port.request_token(operation(12)));
        assert!(std::sync::Arc::ptr_eq(&later, &info));
        core.handle(
            at(1),
            ParticipationInput::SubscriptionOpened {
                participation: participation(),
                id: SubscriptionId(1),
                generation: 1,
            },
            &mut port,
        )
        .unwrap();
        core.handle(at(120), ParticipationInput::Tick, &mut port)
            .unwrap();
        assert!(core.decided_task(task(1)).unwrap().final_info().is_none());
        let attempts = port.calls.len();
        let replay = core
            .apply_fixture(
                at(130),
                rpc(
                    operation(1),
                    ParticipationCommand::Create {
                        task: task(1),
                        payload: PayloadId(999),
                    },
                ),
                &mut port,
            )
            .unwrap();
        assert_eq!(
            replay.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Idempotent)
        );
        assert!(replay.effects.is_empty());
        assert_eq!(attempts, port.calls.len());
        let current = core
            .apply_fixture(
                at(131),
                rpc(
                    operation(14),
                    ParticipationCommand::GetFinalInfo {
                        task: task(1),
                        stop_version,
                    },
                ),
                &mut port,
            )
            .unwrap();
        assert_eq!(
            current.requests[0].result,
            RequestResult::Outcome(OperationOutcome::Idempotent)
        );
        assert!(core.decided_task(task(1)).is_some());
    }
}

#[test]
fn dequeue_and_close_alone_publish_complete_versions() {
    use novarocks_execution_types::{PlanNodeId, SplitProgress};
    let mut core = core();
    let mut port = Port::default();
    activate(&mut core, &mut port);
    create(&mut core, &mut port, 1);
    loaded(&mut core, &mut port, 1);
    core.handle(
        at(0),
        ParticipationInput::Installed { task: task(1) },
        &mut port,
    )
    .unwrap();
    let mut progress = SplitProgress {
        plan_node_id: PlanNodeId::new(3).unwrap(),
        received_through: Some(0),
        dequeued_through: None,
        queued_items: 1,
        queued_bytes: 100,
        window_bytes: 64,
        closed: false,
    };
    for tick in 0..3 {
        let before = core.task(task(1)).unwrap().published.clone();
        core.handle(
            MonotonicInstant::from_origin(Duration::from_millis(tick * 100)),
            ParticipationInput::ExecutionCounters {
                task: task(1),
                counters: TaskExecutionCounters::default(),
                memory: None,
                operators: None,
                split_progress: vec![progress].into(),
            },
            &mut port,
        )
        .unwrap();
        let after = &core.task(task(1)).unwrap().published;
        assert!(after.version() > before.version());
        assert_eq!(&**after.split_progress(), &[progress]);
        progress.dequeued_through = Some(0);
        progress.queued_items = 0;
        progress.queued_bytes = 0;
        progress.closed = tick == 1;
    }
}

#[test]
fn first_installed_version_carries_the_real_initial_queue_set() {
    use novarocks_execution_types::{PlanNodeId, SplitOffer, SplitProgress, SplitSequence};
    use novarocks_worker_decisions::{domain::TaskDomainInput, participation::TaskShape};
    for (received_through, dequeued_through, queued_items) in
        [(None, None, 0), (Some(1), None, 1), (Some(1), Some(1), 0)]
    {
        let mut core = core();
        let mut port = Port::default();
        activate(&mut core, &mut port);
        create(&mut core, &mut port, 1);
        let node = PlanNodeId::new(4).unwrap();
        let initial_domains = received_through
            .iter()
            .map(|_| TaskDomainInput::Split {
                node,
                offer: SplitOffer::batch(SplitSequence::FIRST, SplitSequence::FIRST, false)
                    .unwrap(),
            })
            .collect();
        let step = core
            .handle(
                at(0),
                ParticipationInput::LoadedTask {
                    task: task(1),
                    result: Ok(cost()),
                    shape: TaskShape {
                        split_nodes: [node].into(),
                        ..Default::default()
                    },
                    initial_domains,
                },
                &mut port,
            )
            .unwrap();
        assert!(step.effects.iter().any(|effect| matches!(
            effect,
            ParticipationEffect::InitialPreparationReady { refusal: None, .. }
        )));
        let initial = SplitProgress {
            plan_node_id: node,
            received_through,
            dequeued_through,
            queued_items,
            queued_bytes: queued_items * 15,
            window_bytes: 64,
            closed: false,
        };
        assert!(!core.task(task(1)).unwrap().published.installed());
        let step = core
            .handle(
                at(0),
                ParticipationInput::InstalledTask {
                    task: task(1),
                    initial_queued: received_through.iter().map(|_| Some(1)).collect(),
                    split_progress: vec![initial].into(),
                },
                &mut port,
            )
            .unwrap();
        let published = &core.task(task(1)).unwrap().published;
        assert_eq!(&**published.split_progress(), &[initial]);
        assert!(step.effects.iter().any(|effect| matches!(effect,
            ParticipationEffect::PublishTask { installed: true, snapshot, .. } if snapshot == published
        )));
    }
}
