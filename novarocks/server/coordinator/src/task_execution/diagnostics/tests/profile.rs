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

//! A held Task read does not delay publication of the immutable deadline cut.

use super::*;
use crate::task_execution::{
    manifest_projection::price_task,
    profile_diagnostics::{ProfileDiagnosticMissing, ProfileTaskDiagnostic},
    publish::Publications,
};
use fixtures::{Graph, info};
use novarocks_attempt::{
    AttemptCore, Core,
    effect::{AttemptEffect, EffectBody, OperationIntent, Publication, TaskDomainIntent},
    input::{
        AckPayload, AttemptInput, ObservationBatch, ObservationEvent, ObservationFact,
        ObservationOpening, OperationObservation, OperationReply, OperationReplyResult,
        ReceivedObservation,
    },
    port_output::AttemptToLogicalBody,
};
use novarocks_coordination_types::{
    AttemptConvergenceMode, LogicalToAttempt, LogicalToAttemptBody,
};
use novarocks_execution_types::{
    CreateTaskReceipt, NodeExecutionReceipt, NodeExecutionState, TaskDomainReceipt,
    TaskExecutionCounters, TaskFinalCounters, TaskOutputFacts, TaskState, TaskStatus,
    TaskStatusVersion, UpdateTaskReceipt, operation::OperationResult,
};
use std::collections::VecDeque;
use tokio::sync::{Notify, oneshot};

struct HeldRead {
    polled: Notify,
    release: Mutex<Option<oneshot::Receiver<Arc<FinalTaskInfo>>>>,
}

impl TaskResultTransport for HeldRead {
    fn final_node_execution_info(
        &self,
        _: NodeExecutionRef,
        _: tokio::time::Instant,
    ) -> futures::future::BoxFuture<'_, Result<FinalNodeExecutionInfoRead, String>> {
        panic!("no node information requested by the Task fixture")
    }

    fn final_task_info(
        &self,
        _: FinalTaskInfoKey,
    ) -> futures::future::BoxFuture<'_, Result<FinalTaskInfoRead, String>> {
        let release = self.release.lock().unwrap().take().unwrap();
        Box::pin(async move {
            self.polled.notify_one();
            Ok(FinalTaskInfoRead::Available(release.await.unwrap()))
        })
    }
}

fn accepted(op: &OperationIntent) -> OperationReply {
    let acknowledgement = match op {
        OperationIntent::CreationHeader { node_execution, .. } => AckPayload::NodeExecution(
            NodeExecutionReceipt::new(*node_execution, NodeExecutionState::Active),
        ),
        OperationIntent::CreateTask { identity, .. } => AckPayload::Create(Box::new(
            CreateTaskReceipt::new(*identity, TaskStatus::created(*identity)),
        )),
        OperationIntent::UpdateTask {
            identity, domain, ..
        } => {
            let receipt = match domain.as_ref() {
                TaskDomainIntent::OpenExchangeEdges { edges } => {
                    TaskDomainReceipt::OpenExchangeEdges {
                        opened: edges.clone(),
                    }
                }
                TaskDomainIntent::CloseExchangeDestination { destinations } => {
                    TaskDomainReceipt::CloseExchangeDestination {
                        destinations: destinations.clone(),
                    }
                }
                other => panic!(
                    "no split or dynamic input exists in the frozen preinstalled prefix: {other:?}"
                ),
            };
            AckPayload::Update(UpdateTaskReceipt::new(*identity, receipt))
        }
        other => panic!("unexpected operation during initial subscriptions: {other:?}"),
    };

    OperationReply {
        operation_id: op.operation_id(),
        kind: op.kind(),
        result: OperationReplyResult::Worker(OperationResult::Verdict {
            outcome: OperationOutcome::Accepted,
            detail: None,
            acknowledgement: Some(acknowledgement),
        }),
    }
}

// Acknowledge the real Core's sends and in-place publications. Diagnostic
// work and the subscription generation are returned to the caller.
fn apply(
    core: &mut Core,
    publications: &mut Publications,
    now: MonotonicInstant,
    input: AttemptInput,
) -> Vec<AttemptEffect> {
    let mut queue = VecDeque::from([input]);
    let mut out = Vec::new();
    while let Some(input) = queue.pop_front() {
        core.apply(now, input).unwrap();
        let step = core.drive(now).unwrap();
        assert!(
            step.round_result.as_ref().is_none_or(Result::is_ok),
            "{step:?}"
        );
        assert!(step.diagnostic_failure.is_none(), "{step:?}");
        for effect in step.effects {
            match &effect.body {
                EffectBody::SendBatch { batch }
                    if batch.operations.iter().all(|op| {
                        matches!(
                            op,
                            OperationIntent::CreationHeader { .. }
                                | OperationIntent::CreateTask { .. }
                                | OperationIntent::UpdateTask { .. }
                        )
                    }) =>
                {
                    queue.push_back(AttemptInput::Executor(ExecutorFact::SendStarted {
                        effect: effect.id,
                        started_at: now,
                    }));
                    for op in batch.operations.iter() {
                        queue.push_back(AttemptInput::Executor(ExecutorFact::Operation(
                            OperationObservation {
                                generation: effect.id,
                                reply_contract_violation: false,
                                reply: accepted(op),
                            },
                        )));
                    }
                }
                EffectBody::Publish(Publication::Diagnostics(_)) => out.push(effect),
                EffectBody::Publish(value) => {
                    let published = publications.publish(effect.id, value);
                    assert!(published.cause.is_none(), "{:?}", published.cause);
                    queue.push_front(AttemptInput::Executor(published.fact));
                }
                EffectBody::Port(port)
                    if matches!(port.body, AttemptToLogicalBody::RootStatus(_)) =>
                {
                    queue.push_front(AttemptInput::Executor(ExecutorFact::PublicationApplied {
                        effect: effect.id,
                        result: Ok(PublicationApplied::RootStatus),
                    }));
                }
                _ => out.push(effect),
            }
        }
    }
    out
}

#[tokio::test]
async fn deadline_freezes_pending_unread_and_unstopped_tasks_while_the_first_read_is_held() {
    let (send, receive) = oneshot::channel();
    let transport = Arc::new(HeldRead {
        polled: Notify::new(),
        release: Mutex::new(Some(receive)),
    });
    let Graph {
        start,
        cut,
        clock,
        mut publications,
        reads,
        observer,
        ..
    } = Graph::new(transport.clone(), true);
    let observer = observer.unwrap();
    let root = cut.root;
    let siblings = start
        .plan
        .graph
        .tasks
        .values()
        .map(|task| task.identity)
        .filter(|task| *task != root)
        .collect::<Vec<_>>();
    let [stopped, unstopped] = siblings[..] else {
        panic!("expected two siblings")
    };
    let statuses = [root, stopped, unstopped]
        .into_iter()
        .map(|task| {
            let progress = start.plan.graph.tasks[&task.task_id()]
                .split_plan_nodes
                .iter()
                .map(|&plan_node_id| novarocks_execution_types::SplitProgress {
                    plan_node_id,
                    received_through: None,
                    dequeued_through: None,
                    queued_items: 0,
                    queued_bytes: 0,
                    window_bytes: 0,
                    closed: true,
                })
                .collect();
            ObservationFact::Status(
                TaskStatus::try_new(
                    task,
                    TaskStatusVersion::new(3).unwrap(),
                    TaskState::Finished,
                    None,
                    TaskOutputFacts::new(true),
                )
                .unwrap()
                .with_split_progress(progress),
            )
        })
        .collect::<Vec<_>>();
    let mut core = Core::new(start, price_task).unwrap();
    let started = apply(
        &mut core,
        &mut publications,
        clock.now(),
        AttemptInput::StartProtocol,
    );
    let stream = started
        .iter()
        .find_map(|effect| match &effect.body {
            EffectBody::OpenSubscription(stream) => Some(stream),
            _ => None,
        })
        .unwrap();
    let ready = ComputationReadyToken::from_runtime_cut(cut);
    publications.register_computation_cut(ready).unwrap();
    let facts = statuses
        .into_iter()
        .chain([root, stopped].into_iter().map(|task| {
            ObservationFact::FinalCounters(TaskFinalCounters::actual_stopped(
                task,
                TaskStopVersion::FIRST,
                TaskExecutionCounters::no_work(),
            ))
        }))
        .map(|fact| ReceivedObservation {
            node_execution: stream.node_execution,
            generation: stream.generation,
            received_at: clock.now(),
            opening: ObservationOpening {
                started_at: clock.now(),
                opened_at: Some(clock.now()),
            },
            event: ObservationEvent::Fact {
                source_revision: None,
                fact,
            },
        })
        .collect();
    let observed = apply(
        &mut core,
        &mut publications,
        clock.now(),
        AttemptInput::Executor(ExecutorFact::Observations(
            ObservationBatch::new(facts).unwrap(),
        )),
    );
    assert!(
        !observed
            .iter()
            .any(|e| matches!(e.body, EffectBody::CollectDiagnostics { .. }))
    );
    let converge = |remote_deadline| {
        AttemptInput::Port(LogicalToAttempt {
            activation: cut.activation,
            body: LogicalToAttemptBody::BeginConvergence {
                mode: AttemptConvergenceMode::Normal,
                remote_deadline,
                computation_ready: Some(cut),
                retain_diagnostics: true,
            },
        })
    };
    let effects = apply(
        &mut core,
        &mut publications,
        clock.now(),
        converge(cut.convergence_deadline),
    );
    let (id, request, task, stop_version, deadline) = effects
        .into_iter()
        .find_map(|e| match e.body {
            EffectBody::CollectDiagnostics {
                request,
                task,
                stop_version,
                deadline,
            } => Some((e.id, request, task, stop_version, deadline)),
            _ => None,
        })
        .expect("read after the original cut");
    assert_eq!(task, root);
    assert_eq!(deadline, Some(cut.diagnostic_deadline));
    let reader = reads.clone();
    let job = tokio::spawn(async move {
        reader
            .read_task(id, request, task, stop_version, deadline)
            .await
    });
    transport.polled.notified().await;
    clock.advance(Duration::from_secs(1) - Duration::from_nanos(1));
    let before = apply(
        &mut core,
        &mut publications,
        clock.now(),
        converge(
            cut.convergence_deadline
                .saturating_add(Duration::from_secs(300)),
        ),
    );
    assert!(!before.iter().any(|e| matches!(
        e.body,
        EffectBody::CollectDiagnostics { .. } | EffectBody::Publish(Publication::Diagnostics(_))
    )));
    assert!(observer.current(ready).unwrap().is_none());
    assert_eq!(core.next_deadline(), Some(cut.diagnostic_deadline));
    clock.advance(Duration::from_nanos(1));
    let selected = apply(
        &mut core,
        &mut publications,
        clock.now(),
        AttemptInput::Timer,
    );
    let (effect, profile) = selected
        .into_iter()
        .find_map(|e| match e.body {
            EffectBody::Publish(Publication::Diagnostics(profile)) => Some((e.id, profile)),
            _ => None,
        })
        .expect("Core should publish on its original deadline");
    let profile = publications.prepare_profile(effect, profile);
    let result = tokio::spawn(async move { profile.run() }).await.unwrap();
    assert!(result.cause.is_none(), "{:?}", result.cause);
    apply(
        &mut core,
        &mut publications,
        clock.now(),
        AttemptInput::Executor(result.fact),
    );
    let snapshot = observer.current(ready).unwrap().unwrap();
    assert_eq!(
        snapshot.closure,
        ProfileDiagnosticClosure::ObservationDeadline
    );
    for (identity, missing) in [
        (root, ProfileDiagnosticMissing::ReadPending),
        (stopped, ProfileDiagnosticMissing::NotRead),
        (unstopped, ProfileDiagnosticMissing::TaskNotTerminal),
    ] {
        assert!(snapshot.tasks.iter().any(|(task, row)| *task == identity
            && matches!(row,ProfileTaskDiagnostic::Missing(value) if *value==missing)));
    }
    assert!(!job.is_finished());
    let original = info(task);
    send.send(original.clone()).unwrap();
    let result = job.await.unwrap();
    let late = apply(
        &mut core,
        &mut publications,
        clock.now(),
        AttemptInput::Executor(result),
    );
    assert!(
        !late
            .iter()
            .any(|e| matches!(e.body, EffectBody::CollectDiagnostics { .. }))
    );
    let reference = late
        .iter()
        .find_map(|e| match e.body {
            EffectBody::DisposeDiagnosticInfo { information, .. } => Some(information),
            _ => None,
        })
        .expect("late information must be disposed");
    assert_eq!(reference, FinalTaskInfoRef::new(request, task));
    apply(
        &mut core,
        &mut publications,
        clock.now(),
        AttemptInput::Executor(ExecutorFact::ActualExit { effect: id }),
    );
    assert!(Arc::ptr_eq(
        &original,
        &reads.discard_information(reference).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &snapshot,
        &observer.current(ready).unwrap().unwrap()
    ));
}
