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

//! Explicit original generations over real H2; Backend owns no retry policy.
use super::*;
use crate::{
    query_execution::backend_execution_adapter::child_tests as wc,
    rpc::{
        data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback, transport::Client,
    },
    task_execution::host::{
        custody::{OriginalTransportJoinObligation, tests::original_transport_join_id},
        subscriptions::{
            SubscriptionEnd, SubscriptionFailureRecord, SubscriptionPhasePublisher,
            SubscriptionSource,
        },
    },
};
use novarocks_attempt::{input::ReceivedObservation, observation::SubscriptionRequest};
use novarocks_control_runtime::{
    completion::ReportSlot,
    exit_work::{PanicSink, run_future},
    history::HistoryCapture,
    obligation::WorkRetirementObserver,
    reported_work::ReportedWork,
};
use novarocks_control_runtime_core::{completion::ConsumerKind, identity::ConsumerId};
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{
    TaskFinalCounters, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion, TaskStopVersion,
};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::operation::{
    CoveredCatchUpComplete, CoveredObservationBookmark, CoveredStatusStreamEvent,
    CoveredStatusStreamFact, decode_revision_status_subscription, encode_revision_status_event,
};
use novarocks_workload_control::{ResultWindowClass, WorkClass, WorkRequest};
use std::{future::poll_fn, time::Duration};
use tokio::runtime::Handle;

pub(super) struct OriginalGeneration {
    pub(super) role: OriginalTransportJoinObligation,
    pub(super) phase: Arc<SubscriptionPhasePublisher<Recorder>>,
    header: WorkRetirementObserver,
    work: novarocks_control_runtime_core::identity::WorkId,
    pub(super) result: Arc<Mutex<Option<SubscriptionEnd>>>,
    pub(super) failure: Arc<SubscriptionFailureRecord>,
    panic: PanicSink,
}
pub(super) fn start_generation(
    f: &Fixture,
    source: &Arc<SubscriptionSource<Recorder>>,
    request: Arc<SubscriptionRequest>,
    client: Client,
) -> OriginalGeneration {
    start_generation_on(
        f,
        source,
        request,
        client,
        &crate::task_execution::host::transport::ActorTransportExecutor::for_test(Handle::current()),
    )
}

pub(super) fn start_generation_on(
    f: &Fixture,
    source: &Arc<SubscriptionSource<Recorder>>,
    request: Arc<SubscriptionRequest>,
    client: Client,
    executors: &crate::task_execution::host::transport::ActorTransportExecutor,
) -> OriginalGeneration {
    let phase = f.phase(request.generation.get());
    let (work, mut payer) = f
        .scope
        .reserve_next(
            Generation::new(1).unwrap(),
            ReservationResources::new(
                ResourceVector::default(),
                OwnedSlotNeed {
                    work_headers: 1,
                    completions: 1,
                    captures: 1,
                    ..Default::default()
                },
            ),
            WorkKind::Cleanup,
            WorkAdmission::Derived(f.work.id()),
        )
        .unwrap()
        .bind(WorkKind::Cleanup)
        .unwrap();
    let header = work.retirement_observer();
    let work_id = work.id();
    let observer = ConsumerId::new(1).unwrap();
    let report = ReportSlot::reserve_next(
        &mut payer,
        Generation::new(1).unwrap(),
        1,
        [(observer, ConsumerKind::Observer)],
    )
    .unwrap();
    let generation = source.prepare(request.clone(), &phase).unwrap();
    let panic = PanicSink::new();
    let panic_in = panic.clone();
    let (role, exit, handoff) = OriginalTransportJoinObligation::prepare(
        ReportedWork::try_new(work, payer, report).unwrap(),
        observer,
        panic.clone(),
    )
    .unwrap_or_else(|e| panic!("same original backend generation work: {}", e.error));
    assert!(handoff.owns_exit(&exit));
    let failure = SubscriptionFailureRecord::new(
        AttemptActionId::new(request.generation),
        StreamKey {
            node_execution: request.node_execution,
            generation: request.generation,
        },
    );
    let failure_in = failure.clone();
    let result = Arc::new(Mutex::new(None));
    let result_out = result.clone();
    handoff
        .spawn_transport(
            executors.subscription_executor(),
            exit,
            move |exit, _registration| {
                let running =
                    run_future(exit, generation.run_backend(client, failure_in), panic_in);
                async move {
                    let Ok(Ok(end)) = running.await else {
                        panic!("same original backend subscription generation");
                    };
                    *result_out.lock().unwrap() = Some(end);
                }
            },
        )
        .unwrap();
    OriginalGeneration {
        role,
        phase,
        header,
        work: work_id,
        result,
        failure,
        panic,
    }
}
pub(super) fn consume_actual_inputs(
    f: &Fixture,
    capture: &BatchCapture,
    phases: &[&SubscriptionPhasePublisher<Recorder>],
    observed: &mut Vec<ReceivedObservation>,
) {
    consume_with(f, capture, phases, observed, |_, _| {});
}

pub(super) fn consume_with(
    f: &Fixture,
    capture: &BatchCapture,
    phases: &[&SubscriptionPhasePublisher<Recorder>],
    observed: &mut Vec<ReceivedObservation>,
    mut apply: impl FnMut(InputEnvelope, &AttemptInput),
) {
    loop {
        let ran = f.runtime.poll_one(Tick(1)).unwrap();
        loop {
            let next = {
                let mut original = capture.lock().unwrap();
                if original.is_empty() {
                    None
                } else {
                    Some(original.remove(0))
                }
            };
            let Some((envelope, input)) = next else {
                break;
            };
            #[derive(Clone, Copy)]
            enum Returned {
                Phase(usize),
                Frame(StreamKey, usize),
                Progress,
            }
            let returned = match &input {
                AttemptInput::Executor(ExecutorFact::Observations(batch)) => {
                    assert_eq!(
                        (envelope.source, envelope.class),
                        (ActorId::new(2).unwrap(), InputClass::Lifecycle)
                    );
                    let original = batch.clone().into_items().into_vec();
                    let count = original.len();
                    let key = StreamKey {
                        node_execution: original[0].node_execution,
                        generation: original[0].generation,
                    };
                    assert!(
                        original
                            .iter()
                            .all(|row| (row.node_execution, row.generation)
                                == (key.node_execution, key.generation))
                    );
                    observed.extend(original);
                    Returned::Frame(key, count)
                }
                AttemptInput::Executor(ExecutorFact::SubscriptionProgress(snapshot)) => {
                    assert_eq!(
                        (envelope.source, envelope.class),
                        (ActorId::new(4).unwrap(), InputClass::Lifecycle)
                    );
                    let index = phases
                        .iter()
                        .position(|phase| phase.current_input().unwrap() == Some(envelope.input))
                        .unwrap();
                    assert!(
                        snapshot
                            .opened_at
                            .is_none_or(|opened| opened >= snapshot.opening_started_at)
                    );
                    Returned::Phase(index)
                }
                AttemptInput::Executor(ExecutorFact::ReadProgress(_)) => {
                    assert_eq!(
                        (envelope.source, envelope.class),
                        (ActorId::new(3).unwrap(), InputClass::Ordinary)
                    );
                    Returned::Progress
                }
                _ => panic!("no unrelated input or synthetic Root control"),
            };
            // The original captured input and its Arc payloads remain held
            // through the real ordinary-credit checks and retirement callback.
            if let Returned::Frame(key, count) = returned {
                let bank = f.bank.state.lock().unwrap();
                assert!(
                    bank.claims
                        .values()
                        .filter(|original| **original == Some(key))
                        .count()
                        >= count,
                    "even a zero-byte EOF keeps its original ordinary position until real retirement"
                );
            }
            apply(envelope, &input);
            f.runtime.retire_input(actor(), envelope.input).unwrap();
            match returned {
                Returned::Phase(index) => phases[index].input_retired(envelope.input).unwrap(),
                Returned::Frame(_, _) => f.input.input_retired(envelope.input).unwrap(),
                Returned::Progress => {
                    f.bank
                        .progress
                        .lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .after_retire()
                        .unwrap();
                }
            }
            drop(input);
        }
        if !ran {
            break;
        }
    }
}
pub(super) fn retire_actual_work(f: &Fixture, generation: &OriginalGeneration) {
    assert!(!generation.panic.has_panic());
    assert!(generation.role.take_join_failure().is_none());
    assert!(
        generation
            .failure
            .take(generation.failure.reference())
            .is_none()
    );
    assert!(generation.role.try_retire().unwrap());
    assert!(f.scope.reap_observed_header(&generation.header).unwrap());
    assert!(f.scope.work_lifecycle(generation.work).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn covered_stream_preserves_every_frame_without_advancing_unapplied_resume() {
    let capture: BatchCapture = Arc::new(Mutex::new(Vec::with_capacity(8)));
    let original_key = key();
    let history = HistoryCapture::new(4096);
    let f = Fixture::make_with_captures(
        16,
        32,
        true,
        Some(liveness::Trace {
            key: original_key,
            history: history.clone(),
            capture: liveness::Capture::default(),
        }),
        Some(capture.clone()),
    );
    let mut peer = Loopback::start().await;
    let task = f.input.root_binding().root();
    let node_execution = f.key.node_execution;
    let status = TaskStatus::try_new(
        task,
        TaskStatusVersion::FIRST,
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    let flushing = TaskStatus::try_new(
        task,
        TaskStatusVersion::FIRST.next().unwrap(),
        TaskState::Flushing,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap();
    let finished = TaskStatus::try_new(
        task,
        TaskStatusVersion::FIRST.next().unwrap().next().unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    let task_receipt = TaskFinalCounters::actual_stopped(
        task,
        TaskStopVersion::FIRST,
        novarocks_execution_types::TaskExecutionCounters::default(),
    );
    let frames = [
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(status.clone()),
            source_revision: Some(1),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(flushing.clone()),
            source_revision: Some(2),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(finished.clone()),
            source_revision: Some(3),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::FinalCounters(task_receipt),
            source_revision: Some(4),
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                generation: 7,
                initial_cut: 4,
            }),
            source_revision: None,
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation: 7,
                sequence: 1,
                covered_prefix: 4,
                source_cut: 5,
            }),
            source_revision: None,
        },
    ];
    let expected = vec![
        ObservationEvent::Fact {
            fact: ObservationFact::Status(status),
            source_revision: Some(1),
        },
        ObservationEvent::Fact {
            fact: ObservationFact::Status(flushing),
            source_revision: Some(2),
        },
        ObservationEvent::Fact {
            fact: ObservationFact::Status(finished),
            source_revision: Some(3),
        },
        ObservationEvent::Fact {
            fact: ObservationFact::FinalCounters(task_receipt),
            source_revision: Some(4),
        },
        ObservationEvent::Fact {
            fact: ObservationFact::CatchUpComplete {
                generation: 7,
                initial_cut: 4,
            },
            source_revision: None,
        },
        ObservationEvent::Fact {
            fact: ObservationFact::Bookmark {
                generation: 7,
                sequence: 1,
                covered_prefix: 4,
                source_cut: 5,
            },
            source_revision: None,
        },
    ];
    peer.expect_covered_frames_then_close(
        frames
            .iter()
            .map(|frame| encode_revision_status_event(frame).unwrap())
            .collect(),
    );
    peer.expect_covered_frames_then_hold(Vec::new());
    let (control, capacity) = wc::fixture();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    let grant = capacity
        .try_acquire(&scope, ResultWindowClass::Client)
        .unwrap();
    let source = SubscriptionSource::from_parent(node_execution, &scope, f.input.clone()).unwrap();
    let source_scope = source.scope().unwrap();
    let mut data_runtime = CoordinatorDataRuntime::new(Handle::current());
    let client = Client::for_backend_in(
        Arc::from([peer.descriptor(node_execution.worker_process_id())]),
        0,
        data_runtime.clone(),
    );
    let first_request = Arc::new(SubscriptionRequest {
        node_execution,
        generation: NonZeroU64::new(7).unwrap(),
        resume: 0,
    });
    let mut first = start_generation(&f, &source, first_request.clone(), client.clone());
    let first_join = original_transport_join_id(&first.role).unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        poll_fn(|cx| first.role.poll_shared_completion(cx)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        *first.result.lock().unwrap(),
        Some(SubscriptionEnd::RemoteClosed)
    );
    assert_eq!(original_transport_join_id(&first.role), Some(first_join));
    assert!(
        capture.lock().unwrap().is_empty(),
        "no entity input has been consumed by the actual actor"
    );
    assert!(
        source.reap_generation(first_request.generation).is_err(),
        "actual RPC/Join cannot retire held original frames/phase"
    );
    assert_eq!(
        peer.subscription_requests().len(),
        1,
        "backend Source has no automatic retry policy"
    );
    let applied = source.opening_request(first_request.generation).unwrap();
    assert!(Arc::ptr_eq(&applied, &first_request));
    // The caller supplies the next explicit AP generation from its original
    // applied snapshot. Receiving the Bookmark cannot mutate that revision.
    let second_request = Arc::new(SubscriptionRequest {
        generation: NonZeroU64::new(8).unwrap(),
        ..*applied
    });
    let mut second = start_generation(&f, &source, second_request.clone(), client);
    let second_join = original_transport_join_id(&second.role).unwrap();
    assert_ne!(first_join, second_join);
    tokio::time::timeout(Duration::from_secs(3), async {
        while peer.subscription_requests().len() != 2 || peer.open_covered_subscriptions() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let physical = peer.subscription_requests();
    let first_wire = decode_revision_status_subscription(
        &physical[0],
        FieldPath::root("first_original_request"),
    )
    .unwrap();
    let second_wire = decode_revision_status_subscription(
        &physical[1],
        FieldPath::root("second_original_request"),
    )
    .unwrap();
    assert_eq!(first_wire.generation.get(), 7);
    assert_eq!(second_wire.generation.get(), 8);
    assert_eq!(first_wire.resume_revision, 0);
    assert_eq!(second_wire.resume_revision, 0);
    assert!(
        capture.lock().unwrap().is_empty(),
        "all original frames still precede actual receiver consumption"
    );
    assert!(source.reap_generation(first_request.generation).is_err());
    let mut observed = Vec::new();
    consume_actual_inputs(&f, &capture, &[&first.phase, &second.phase], &mut observed);
    let actual = observed
        .iter()
        .filter(|row| row.generation == first_request.generation)
        .collect::<Vec<_>>();
    assert_eq!(
        actual.len(),
        expected.len() + 1,
        "all original frames and their original EOF"
    );
    for (row, expected) in actual[..expected.len()].iter().zip(&expected) {
        assert_eq!(row.node_execution, node_execution);
        assert_eq!(row.generation.get(), 7);
        assert!(row.opening.opened_at.is_some());
        assert_eq!(&row.event, expected);
    }
    assert_eq!(actual[expected.len()].event, ObservationEvent::Closed);
    f.drain_progress();
    retire_actual_work(&f, &first);
    let same = source.reap_generation(first_request.generation).unwrap();
    assert!(Arc::ptr_eq(&same, &first_request));
    drop(same);
    source.close_generation(second_request.generation).unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        poll_fn(|cx| second.role.poll_shared_completion(cx)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        *second.result.lock().unwrap(),
        Some(SubscriptionEnd::CoreClosed)
    );
    consume_actual_inputs(&f, &capture, &[&first.phase, &second.phase], &mut observed);
    f.drain_progress();
    retire_actual_work(&f, &second);
    let same = source.reap_generation(second_request.generation).unwrap();
    assert!(Arc::ptr_eq(&same, &second_request));
    drop(same);
    drop(observed);
    source.close_new_jobs();
    source.close_after_jobs().unwrap();
    tokio::time::timeout(Duration::from_secs(2), source_scope.wait_released())
        .await
        .unwrap();
    drop((
        first,
        second,
        applied,
        first_request,
        second_request,
        source,
        source_scope,
        grant,
        capacity,
        scope,
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    data_runtime
        .drain_original_apply_until(deadline)
        .await
        .unwrap();
    data_runtime
        .drain_rpc_outgoing_until(deadline)
        .await
        .unwrap();
    assert!(peer.settle().await);
    wc::finish(control, root);
    f.finish();
    let history = history.drain(4096);
    assert!(
        history.complete && history.remaining == 0,
        "actual retained history must be complete: {:?}",
        history.error
    );
}
