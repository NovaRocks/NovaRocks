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

//! Actual immutable RPCs follow explicit current-AP generation decisions.
use super::backend_all_frames::{consume_actual_inputs, retire_actual_work, start_generation};
use super::*;
use crate::{
    query_execution::backend_execution_adapter::source_cohort::tests as wc,
    rpc::{
        data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback, transport::Client,
    },
    task_execution::host::{
        custody::tests::original_transport_join_id,
        subscriptions::{SubscriptionEnd, SubscriptionSource},
    },
};
use novarocks_attempt::{
    ids::IdSeed,
    input::ReceivedObservation,
    observation::{
        SubscriptionRequest,
        controller::{
            CoveredSubscription, ObservationDisposition, SubscriptionDirective, SubscriptionStatus,
        },
    },
};
use novarocks_control_runtime::history::HistoryCapture;
use novarocks_execution_contract::{
    ParticipationConvergenceReceipt, ParticipationConvergenceState,
    ParticipationConvergenceVersion, TaskStatus,
};
use novarocks_proto_codec::FieldPath;
use novarocks_task_codec::operation::{
    CoveredCatchUpComplete, CoveredObservationBookmark, CoveredStatusStreamEvent,
    CoveredStatusStreamFact, decode_revision_status_subscription, encode_revision_status_event,
};
use novarocks_workload_control::{ResultWindowClass, WorkClass, WorkRequest};
use std::{future::poll_fn, time::Duration};
use tokio::runtime::Handle;

#[derive(Clone, Copy)]
enum Case {
    LatestApplied,
    ParticipationFact,
    TaskReconciliation,
    DroppedStatus,
}
async fn actual_revision_reopen(case: Case) {
    let capture: BatchCapture = Arc::new(Mutex::new(Vec::with_capacity(8)));
    let original_key = key();
    let f = Fixture::make_with_captures(
        8,
        8,
        true,
        Some(liveness::Trace {
            key: original_key,
            history: HistoryCapture::new(4096),
            capture: liveness::Capture::default(),
        }),
        Some(capture.clone()),
    );
    let mut peer = Loopback::start().await;
    let participation = f.key.participation;
    let task = f.input.root_binding().root();
    let has_status = !matches!(case, Case::ParticipationFact);
    let has_participation = matches!(case, Case::ParticipationFact | Case::TaskReconciliation);
    let eof = matches!(case, Case::ParticipationFact | Case::DroppedStatus);
    let original_status = TaskStatus::created(task);
    let original_receipt = ParticipationConvergenceReceipt::new(
        participation,
        ParticipationConvergenceVersion::FIRST,
        ParticipationConvergenceState::WorkerStoppedAndParticipationFenced,
    );
    let first_generation = NonZeroU64::new(3).unwrap();
    let initial_cut = if has_participation { 2 } else { 1 };
    let mut events = Vec::new();
    if has_status {
        events.push(CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Status(original_status.clone()),
            source_revision: None,
        });
    }
    if has_participation {
        events.push(CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::ParticipationConvergence(original_receipt),
            source_revision: None,
        });
    }
    events.extend([
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                generation: first_generation.get(),
                initial_cut,
            }),
            source_revision: None,
        },
        CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation: first_generation.get(),
                sequence: 1,
                covered_prefix: initial_cut,
                source_cut: initial_cut,
            }),
            source_revision: None,
        },
    ]);
    let wire = events
        .iter()
        .map(|event| encode_revision_status_event(event).unwrap())
        .collect();
    if eof {
        peer.expect_covered_frames_then_close(wire);
    } else {
        peer.expect_covered_frames_then_hold(wire);
    }
    peer.expect_covered_frames_then_hold(Vec::new());
    let (control, mut driver, capacity) = wc::fixture();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    wc::bind(&scope, &mut driver);
    let grant = capacity
        .try_acquire(&scope, ResultWindowClass::Client)
        .unwrap();
    let cohort = wc::cohort(&scope, 1, &mut driver);
    let source =
        SubscriptionSource::from_cohort(participation, &scope, &cohort, f.input.clone()).unwrap();
    let source_scope = source.scope().unwrap();
    let request = Arc::new(SubscriptionRequest {
        participation,
        generation: first_generation,
        resume: 0,
    });
    let mut policy = CoveredSubscription::new(participation, IdSeed::new(32, 1), 4).unwrap();
    policy.activate();
    assert_eq!(
        policy
            .drive(MonotonicInstant::ORIGIN, first_generation, None)
            .unwrap(),
        Some(SubscriptionDirective::Open {
            generation: first_generation
        })
    );
    let mut data_runtime = CoordinatorDataRuntime::new(Handle::current());
    let client = Client::for_backend_in(
        Arc::from([peer.descriptor(participation.worker_process_id())]),
        0,
        data_runtime.clone(),
    );
    let mut first = start_generation(&f, &source, request.clone(), client.clone());
    let first_join = original_transport_join_id(&first.role).unwrap();
    let mut observed: Vec<ReceivedObservation> = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            consume_actual_inputs(&f, &capture, &[&first.phase], &mut observed);
            if observed.len() == events.len() + usize::from(eof)
                && peer.subscription_requests().len() == 1
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let physical = decode_revision_status_subscription(
        &peer.subscription_requests()[0],
        FieldPath::root("first_original_subscription"),
    )
    .unwrap();
    assert_eq!(physical.participation, participation);
    assert_eq!(physical.generation, first_generation);
    assert_eq!(physical.resume_revision, 0);
    assert_eq!(observed.len(), events.len() + usize::from(eof));
    let mut applied_resume = 0;
    for (row, expected) in observed.iter().zip(events.iter()) {
        assert_eq!(row.participation, participation);
        assert_eq!(row.generation, first_generation);
        match (&row.event, &expected.fact) {
            (
                ObservationEvent::Fact {
                    fact: ObservationFact::Status(actual),
                    source_revision,
                },
                CoveredStatusStreamFact::Status(expected),
            ) => {
                assert_eq!(actual, expected);
                assert_eq!(*source_revision, None);
            }
            (
                ObservationEvent::Fact {
                    fact: ObservationFact::ParticipationConvergence(actual),
                    source_revision,
                },
                CoveredStatusStreamFact::ParticipationConvergence(expected),
            ) => {
                assert_eq!(actual, expected);
                assert_eq!(*source_revision, None);
            }
            (
                ObservationEvent::Fact {
                    fact:
                        ObservationFact::CatchUpComplete {
                            generation,
                            initial_cut,
                        },
                    source_revision: None,
                },
                CoveredStatusStreamFact::CatchUpComplete(expected),
            ) => assert_eq!(
                (*generation, *initial_cut),
                (expected.generation, expected.initial_cut)
            ),
            (
                ObservationEvent::Fact {
                    fact: ObservationFact::Bookmark { covered_prefix, .. },
                    source_revision: None,
                },
                CoveredStatusStreamFact::Bookmark(expected),
            ) => {
                assert_eq!(*covered_prefix, expected.covered_prefix);
                applied_resume = *covered_prefix;
            }
            _ => panic!("the exact original real RPC facts must reach their one ordered route"),
        }
        assert!(matches!(
            policy.observe(row.clone()).unwrap(),
            ObservationDisposition::ApplyEntity(_)
        ));
    }
    // The executor retains the initial wire request even when the policy
    // reads the complete revision boundary for the next generation.
    assert!(Arc::ptr_eq(
        &source.opening_request(first_generation).unwrap(),
        &request
    ));
    assert_eq!(applied_resume, initial_cut);
    assert_eq!(peer.subscription_requests().len(), 1);
    if eof {
        let closed = observed.last().unwrap();
        assert_eq!(closed.event, ObservationEvent::Closed);
        assert_eq!(
            policy.observe(closed.clone()).unwrap(),
            ObservationDisposition::Ignore
        );
        assert!(
            matches!(policy.status(), SubscriptionStatus::Backoff { .. }),
            "a lost observation channel is not an entity failure"
        );
    } else {
        assert_eq!(policy.status(), SubscriptionStatus::Live);
        policy.reconcile(MonotonicInstant::ORIGIN);
    }
    assert_eq!(
        policy
            .drive(MonotonicInstant::ORIGIN, first_generation, None)
            .unwrap(),
        Some(SubscriptionDirective::Close {
            generation: first_generation
        })
    );
    assert_eq!(
        policy.next_deadline(MonotonicInstant::ORIGIN),
        None,
        "no expired backoff poll while original job exit is outstanding"
    );
    assert_eq!(
        policy
            .drive(
                MonotonicInstant::from_origin(Duration::from_secs(100)),
                first_generation,
                None
            )
            .unwrap(),
        None
    );
    assert_eq!(peer.subscription_requests().len(), 1);
    source.close_generation(first_generation).unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(3),
            poll_fn(|cx| first.role.poll_shared_completion(cx))
        )
        .await
        .unwrap()
        .unwrap()
        .is_none()
    );
    assert_eq!(original_transport_join_id(&first.role), Some(first_join));
    assert_eq!(
        *first.result.lock().unwrap(),
        Some(if eof {
            SubscriptionEnd::RemoteClosed
        } else {
            SubscriptionEnd::CoreClosed
        })
    );
    consume_actual_inputs(&f, &capture, &[&first.phase], &mut observed);
    f.clear_progress_debts_after_publishers_exit();
    retire_actual_work(&f, &first);
    assert!(Arc::ptr_eq(
        &source.reap_generation(first_generation).unwrap(),
        &applied
    ));
    policy.observe_actual_exit(first_generation).unwrap();
    let at = policy.next_deadline(MonotonicInstant::ORIGIN).unwrap();
    *f.clock.0.lock().unwrap() = at.since_origin();
    let Some(SubscriptionDirective::Open {
        generation: second_generation,
    }) = policy.drive(at, first_generation, None).unwrap()
    else {
        panic!("the current AP selects one successor only after original actual exit");
    };
    assert_eq!(second_generation.get(), 4);
    let replay = Arc::new(SubscriptionRequest {
        generation: second_generation,
        resume: applied_resume,
        ..*request
    });
    let mut second = start_generation(&f, &source, replay.clone(), client);
    let second_join = original_transport_join_id(&second.role).unwrap();
    assert_ne!(first_join, second_join);
    tokio::time::timeout(Duration::from_secs(3), async {
        while peer.subscription_requests().len() != 2
            || peer.open_covered_subscriptions() != 1
            || f.input
                .read_state(
                    StreamKey {
                        participation,
                        generation: second_generation,
                    },
                    token(8),
                    at,
                )
                .unwrap()
                .opened_at
                .is_none()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let second_physical = decode_revision_status_subscription(
        &peer.subscription_requests()[1],
        FieldPath::root("same_applied_cursor_successor"),
    )
    .unwrap();
    assert_eq!(second_physical.participation, participation);
    assert_eq!(second_physical.generation, second_generation);
    assert_eq!(second_physical.resume_revision, applied_resume);
    assert!(Arc::ptr_eq(
        &source.opening_request(second_generation).unwrap(),
        &replay
    ));
    assert_eq!(peer.subscription_requests().len(), 2);
    assert!(
        peer.applied_requests().is_empty() && peer.control_requests() == 0,
        "receive only publishes observations; it cannot settle, Abort or renew"
    );
    source.close_generation(second_generation).unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(3),
            poll_fn(|cx| second.role.poll_shared_completion(cx))
        )
        .await
        .unwrap()
        .unwrap()
        .is_none()
    );
    assert_eq!(original_transport_join_id(&second.role), Some(second_join));
    assert_eq!(
        *second.result.lock().unwrap(),
        Some(SubscriptionEnd::CoreClosed)
    );
    consume_actual_inputs(&f, &capture, &[&second.phase], &mut observed);
    f.clear_progress_debts_after_publishers_exit();
    assert_eq!(
        observed
            .iter()
            .filter(|row| matches!(row.event, ObservationEvent::Fact { .. }))
            .count(),
        events.len(),
        "reopen does not duplicate any already applied entity"
    );
    drop(observed);
    retire_actual_work(&f, &second);
    assert!(Arc::ptr_eq(
        &source.reap_generation(second_generation).unwrap(),
        &replay
    ));
    source.close_new_jobs();
    source.close_after_jobs().unwrap();
    tokio::time::timeout(Duration::from_secs(2), source_scope.wait_released())
        .await
        .unwrap();
    drop((
        first,
        second,
        request,
        applied,
        replay,
        source,
        source_scope,
        cohort,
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
    assert_eq!(peer.subscription_requests().len(), 2);
    assert!(peer.settle().await);
    wc::finish(control, root, driver);
    f.finish();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn covered_automatic_reconnect_uses_the_applied_revision_without_restarting_early() {
    actual_revision_reopen(Case::LatestApplied).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_participation_aware_stream_retains_convergence_and_reconnects_from_its_revision() {
    actual_revision_reopen(Case::ParticipationFact).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_reconciliation_reopens_one_stream_and_uses_the_applied_participation_revision() {
    actual_revision_reopen(Case::TaskReconciliation).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_status_stream_resubscribes_from_its_revisions() {
    actual_revision_reopen(Case::DroppedStatus).await;
}
