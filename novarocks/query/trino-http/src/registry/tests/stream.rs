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

//! Pause the real reader outside the pipeline lock. Check actual delivery
//! receipts, statement decisions, permits and immutable replay independently.
use super::*;
use novarocks_query::{
    api::QueryExecutionError,
    cancellation::{StatementDecision, StatementFailure},
    test_support::GovernedStreamProducer,
};
use std::sync::atomic::AtomicBool;
use tokio::sync::oneshot;

#[derive(Default)]
pub(crate) struct ReaderControl {
    pub(crate) before_schema: Pause,
    pub(crate) with_segment: Pause,
    pub(crate) before_end: Pause,
    pub(crate) after_end: Pause,
    pub(crate) deny_columns: AtomicBool,
    publish: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl ReaderControl {
    pub(crate) fn before_publication(&self) {
        let event = self.publish.lock().unwrap().take();
        if let Some(event) = event {
            event();
        }
    }
}

#[derive(Default)]
pub(crate) struct Pause {
    parked: Notify,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}
impl Pause {
    fn arm(&self) -> oneshot::Sender<()> {
        let (tx, rx) = oneshot::channel();
        *self.release.lock().unwrap() = Some(rx);
        tx
    }
    pub(crate) async fn wait(&self) {
        let release = self.release.lock().unwrap().take();
        if let Some(release) = release {
            self.parked.notify_one();
            // Assertion unwinding drops the sender and releases the reader too.
            let _ = release.await;
        }
    }
}

fn fixture(limit: usize) -> Fixture {
    Fixture::configured_with_history(
        false,
        false,
        OutputMode::Streaming,
        Duration::from_secs(120),
        None,
        ClientQueryHistoryConfig::default(),
        limit,
    )
}

async fn start(f: &Fixture, entry: &Arc<QueryEntry>) -> GovernedStreamProducer {
    let (tx, mut rx) = oneshot::channel();
    *f.state.stream.lock().unwrap() = Some(tx);
    tokio::select! {
        producer = &mut rx => producer.unwrap(),
        // A pre-installation failure can also make the first page ready.
        _ = f.registry.get(entry, 0) => rx.try_recv().expect("producer precedes its result"),
    }
}

fn body(value: &str) -> Vec<u8> {
    let row = serde_json::to_vec(&[value]).unwrap();
    [(row.len() as u32).to_le_bytes().as_slice(), &row].concat()
}

fn failure() -> QueryExecutionError {
    QueryExecutionError::from_execution(
        crate::fixtures::originating_error(QueryFailureReason::ResultProtocol)
            .execution_failure()
            .unwrap()
            .clone(),
    )
}

fn decision(entry: &QueryEntry) -> Arc<StatementDecision> {
    entry.registration().decision().unwrap()
}

async fn check_failure(f: &Fixture, entry: &Arc<QueryEntry>, token: u64, code: &str) -> Value {
    let page = get(&f.registry, entry, token).await;
    let json = json(&page);
    assert!(
        json.get("data").is_none() && json.get("nextUri").is_none(),
        "{json}"
    );
    assert_eq!(json["error"]["errorName"], code, "{json}");
    let observed = f.observe(entry.id.as_str(), false).unwrap();
    assert_eq!(observed.error.unwrap().name, code);
    let detail = crate::query_detail::response(
        &f.state.control,
        &crate::fixtures::access("root"),
        entry.id.as_str(),
        false,
    )
    .await;
    let bytes = axum::body::to_bytes(detail.into_body(), usize::MAX)
        .await
        .unwrap();
    let history: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(history["failureInfo"]["message"], json["error"]["message"]);
    assert_eq!(history["errorCode"]["code"], json["error"]["errorCode"]);
    assert!(Arc::ptr_eq(&page, &get(&f.registry, entry, token).await));
    json
}

async fn first_row(
    f: &Fixture,
    entry: &Arc<QueryEntry>,
    stream: &mut GovernedStreamProducer,
) -> Arc<QueryResultsResponse> {
    stream.schema().await.unwrap();
    stream.send(body("1")).await.unwrap();
    let page = get(&f.registry, entry, 0).await;
    assert_eq!(json(&page)["data"], serde_json::json!([["1"]]));
    page
}

#[tokio::test(start_paused = true)]
async fn failed_query_admits_waiter_while_reader_still_holds_next_segment() {
    let f = fixture(1);
    let (entry, _) = f.register();
    let mut stream = start(&f, &entry).await;
    let page = first_row(&f, &entry, &mut stream).await;
    let release = entry.reader_test.with_segment.arm();
    let mut pending = Box::pin(stream.send(body("2")));
    assert!(futures::poll!(&mut pending).is_pending());
    entry.reader_test.with_segment.parked.notified().await;
    drop(pending);
    let control = &f.state.control;
    let second = control
        .register_session(SessionIdentity::client_statement(
            control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let admission = f.state.host.clone();
    let waiter =
        control.begin_queued_governed_query_statement(second.token(), &admission, None, None, None);
    tokio::pin!(waiter);
    assert!(futures::poll!(&mut waiter).is_pending());
    assert_eq!(f.state.host.admission.snapshot().queued_queries, 1);
    let now = tokio::time::Instant::now();
    stream.fail(failure()).await;
    let second_owner = waiter.await.unwrap();
    assert_eq!(tokio::time::Instant::now(), now);
    assert_eq!(f.state.completed.load(Ordering::Acquire), 1);
    assert_eq!(f.state.host.admission.snapshot().admitted_queries, 1);
    let again = get(&f.registry, &entry, 0).await;
    assert_eq!(bytes(&page), bytes(&again));
    check_failure(&f, &entry, next(&page), "GENERIC_INTERNAL_ERROR").await;
    drop((page, again, stream));
    assert_ne!(f.state.capacity.snapshot().held_positions, [0; 4]);
    release.send(()).unwrap();
    f.registry.finalize().await;
    assert_eq!(f.state.host.admission.snapshot().admitted_queries, 1);
    second_owner.finish();
    f.assert_released().await;
}

async fn ack(f: &Fixture, entry: &Arc<QueryEntry>) {
    let mut poll = Box::pin(f.registry.get(entry, 1));
    assert!(futures::poll!(&mut poll).is_pending());
}

#[tokio::test(start_paused = true)]
async fn complete_and_partial_rows_are_discarded_after_a_failure() {
    for partial in [false, true] {
        let f = fixture(1);
        let (entry, _) = f.register();
        let mut stream = start(&f, &entry).await;
        drop(first_row(&f, &entry, &mut stream).await);
        ack(&f, &entry).await;
        let mut row = body("second");
        if partial {
            row.pop();
        }
        stream.send(row).await.unwrap();
        assert_eq!(
            entry
                .production
                .lock()
                .unwrap()
                .pipeline
                .as_ref()
                .unwrap()
                .at_row_boundary(),
            !partial
        );
        stream.fail(failure()).await;
        check_failure(&f, &entry, 1, "GENERIC_INTERNAL_ERROR").await;
        assert_eq!(
            f.registry.get(&entry, 0).await.err(),
            Some(crate::delivery::GetError::Status(StatusCode::GONE))
        );
        drop(stream);
        f.registry.finalize().await;
        f.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn failure_and_cancellation_on_each_side_of_the_publication_decision() {
    for cancel in [false, true] {
        for before in [false, true] {
            let f = fixture(1);
            let (entry, _) = f.register();
            let mut stream = start(&f, &entry).await;
            drop(first_row(&f, &entry, &mut stream).await);
            ack(&f, &entry).await;
            stream.send(body("second")).await.unwrap();
            let decision = decision(&entry);
            let control = f.state.control.clone();
            let session = f.captured().session;
            let fail = move || {
                if cancel {
                    assert_eq!(
                        control.cancel_session_statement(
                            session,
                            QueryCancellationReason::ClientCancelRequested
                        ),
                        novarocks_query::session_control::QueryCancelOutcome::Requested
                    );
                } else {
                    assert!(decision.fail(crate::fixtures::originating_error(
                        QueryFailureReason::ResultProtocol
                    )));
                }
            };
            let code = if cancel {
                "USER_CANCELED"
            } else {
                "GENERIC_INTERNAL_ERROR"
            };
            if before {
                *entry.reader_test.publish.lock().unwrap() = Some(Box::new(fail));
                check_failure(&f, &entry, 1, code).await;
                assert_eq!(entry.state.lock().await.next_token, 1);
            } else {
                let page = get(&f.registry, &entry, 1).await;
                assert_eq!(json(&page)["data"], serde_json::json!([["second"]]));
                fail();
                assert!(Arc::ptr_eq(&page, &get(&f.registry, &entry, 1).await));
                check_failure(&f, &entry, 2, code).await;
            }
            assert_eq!(
                f.registry.get(&entry, 0).await.err(),
                Some(crate::delivery::GetError::Status(StatusCode::GONE))
            );
            drop(stream);
            f.registry.finalize().await;
            f.assert_released().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn original_failure_survives_installation_and_reader_unwind() {
    for location in [
        "before install",
        "before schema",
        "panic",
        "failure then panic",
        "cancel then panic",
    ] {
        let f = fixture(1);
        let (entry, _) = f.register();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let pause = if location == "before install" {
            *f.state.before_install.lock().unwrap() = Some(failure());
            None
        } else if location == "before schema" {
            Some(entry.reader_test.before_schema.arm())
        } else {
            *entry.delivery_panic.lock().unwrap() = Some((entered.clone(), release.clone()));
            None
        };
        let stream = start(&f, &entry).await;
        if let Some(resume) = pause {
            entry.reader_test.before_schema.parked.notified().await;
            stream.fail(failure()).await;
            f.outcome(&entry).await;
            resume.send(()).unwrap();
        } else if location.ends_with("panic") {
            entered.wait().await;
            if location.starts_with("failure") {
                stream.fail(failure()).await;
            } else if location.starts_with("cancel") {
                assert!(f.registry.cancel(&entry).await);
            }
            release.wait().await;
        }
        let code = if location.starts_with("cancel") {
            "USER_CANCELED"
        } else {
            "GENERIC_INTERNAL_ERROR"
        };
        let page = check_failure(&f, &entry, 0, code).await;
        assert!(page.get("columns").is_none(), "{page}");
        if location == "panic" {
            assert!(
                page["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("panicked")
            );
        } else if code != "USER_CANCELED" {
            assert!(
                page["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("original selected write outcome")
            );
        }
        drop(stream);
        f.registry.finalize().await;
        f.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn last_sender_exits_with_end_and_success_waits_only_for_publication() {
    for order in [
        "empty",
        "end first",
        "page first",
        "missing end",
        "late failure",
    ] {
        let f = fixture(1);
        let (entry, _) = f.register();
        let mut stream = start(&f, &entry).await;
        stream.schema().await.unwrap();
        if order == "missing end" {
            drop(stream);
            check_failure(&f, &entry, 0, "GENERIC_INTERNAL_ERROR").await;
        } else {
            let rows = order != "empty";
            if rows {
                stream.send(body("last")).await.unwrap();
            }
            let mut page = None;
            if order == "page first" {
                page = Some(get(&f.registry, &entry, 0).await);
                assert_eq!(f.state.host.admission.snapshot().admitted_queries, 1);
            }
            let decision = decision(&entry);
            let end = stream.enqueue_end().await;
            if order == "late failure" {
                stream.fail(failure()).await;
            }
            drop(stream);
            assert!(end.await);
            if rows && page.is_none() {
                assert_eq!(f.state.host.admission.snapshot().admitted_queries, 1);
                page = Some(get(&f.registry, &entry, 0).await);
            }
            f.outcome(&entry).await;
            f.assert_decided();
            assert!(decision.first().is_none());
            if let Some(data) = page {
                assert_eq!(json(&data)["data"], serde_json::json!([["last"]]));
            }
            let terminal = get(&f.registry, &entry, u64::from(rows)).await;
            assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
            drop((terminal, decision));
        }
        f.registry.finalize().await;
        f.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn consumer_and_management_share_one_decision_before_http_notification() {
    for kill_first in [true, false] {
        let f = fixture(2);
        let (entry, _) = f.register();
        let mut stream = start(&f, &entry).await;
        let page = first_row(&f, &entry, &mut stream).await;
        let (requester, owner) = f.management_requester();
        let decision = decision(&entry);
        let guard = entry.state.lock().await;
        if !kill_first {
            stream.fail(failure()).await;
        }
        let receipt = crate::fixtures::kill(
            &f.state.control,
            requester.token(),
            entry.id.as_str(),
            Some("test kill"),
        )
        .await;
        let first = decision.first().unwrap();
        if kill_first {
            receipt.unwrap();
            stream.fail(failure()).await;
        } else {
            assert!(matches!(receipt, Err(KillClientQueryError::NotRunning)));
            let StatementFailure::Error(reason) = &first.cause else {
                panic!("expected original failure")
            };
            assert_eq!(reason.execution_failure(), failure().execution_failure());
        }
        assert_eq!(decision.first(), Some(first));
        assert_eq!(f.state.completed.load(Ordering::Acquire), 0);
        drop((guard, owner, requester));
        assert!(Arc::ptr_eq(&page, &get(&f.registry, &entry, 0).await));
        let name = if kill_first {
            ADMINISTRATIVELY_KILLED.name
        } else {
            "GENERIC_INTERNAL_ERROR"
        };
        let wire = check_failure(&f, &entry, 1, name).await;
        assert!(
            wire["error"]["message"]
                .as_str()
                .unwrap()
                .contains(if kill_first {
                    "test kill"
                } else {
                    "original selected write outcome"
                })
        );
        assert!(wire["error"].get("errorLocation").is_none());
        drop((stream, page, decision));
        f.registry.finalize().await;
        f.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn competing_get_waits_for_the_same_last_row_and_token() {
    use futures::FutureExt;
    for end_first in [true, false] {
        let f = fixture(1);
        let (entry, _) = f.register();
        let mut stream = start(&f, &entry).await;
        stream.schema().await.unwrap();
        stream.send(body("last")).await.unwrap();
        let (release, receipt) = if end_first {
            assert!(stream.enqueue_end().await.await);
            (None, None)
        } else {
            let release = entry.reader_test.before_end.arm();
            let receipt = stream.enqueue_end().await;
            entry.reader_test.before_end.parked.notified().await;
            (Some(release), Some(receipt))
        };
        let (tx, rx) = oneshot::channel();
        let registry = f.registry.clone();
        let other = entry.clone();
        *entry.reader_test.publish.lock().unwrap() = Some(Box::new(move || {
            assert!(other.state.try_lock().is_err());
            let mut second = Box::pin(async move { registry.get(&other, 0).await.unwrap() });
            assert!(second.as_mut().now_or_never().is_none());
            if let Some(release) = release {
                release.send(()).unwrap();
            }
            assert!(tx.send(second).is_ok());
        }));
        let first = f.registry.get(&entry, 0).await.unwrap();
        let second = rx.await.unwrap().await;
        if let Some(receipt) = receipt {
            assert!(receipt.await);
        }
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(json(&first)["data"], serde_json::json!([["last"]]));
        assert_eq!(next(&first), 1);
        assert_eq!(entry.state.lock().await.next_token, 1);
        f.outcome(&entry).await;
        f.assert_decided();
        assert_eq!(
            json(get(&f.registry, &entry, 1).await.as_ref())["stats"]["state"],
            "FINISHED"
        );
        drop((first, second, stream));
        f.registry.finalize().await;
        f.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn reader_reports_typed_allocation_error_before_original_delivery_is_dropped() {
    for schema in [true, false] {
        for winner in ["reader", "worker", "management"] {
            let f = fixture(2);
            let (entry, _) = f.register();
            let release = if schema {
                entry
                    .reader_test
                    .deny_columns
                    .store(true, Ordering::Release);
                Some(entry.reader_test.before_schema.arm())
            } else {
                None
            };
            let mut stream = start(&f, &entry).await;
            if schema {
                entry.reader_test.before_schema.parked.notified().await;
            } else {
                stream.schema().await.unwrap();
                entry
                    .production
                    .lock()
                    .unwrap()
                    .pipeline
                    .as_mut()
                    .unwrap()
                    .deny_row_allocation = true;
            }
            let decision = decision(&entry);
            let guard = entry.state.lock().await;
            let name = match winner {
                "management" => {
                    let (requester, owner) = f.management_requester();
                    crate::fixtures::kill(
                        &f.state.control,
                        requester.token(),
                        entry.id.as_str(),
                        Some("test kill"),
                    )
                    .await
                    .unwrap();
                    drop((requester, owner));
                    ADMINISTRATIVELY_KILLED.name
                }
                "worker" => {
                    stream.fail(failure()).await;
                    "GENERIC_INTERNAL_ERROR"
                }
                _ => "GENERIC_INSUFFICIENT_RESOURCES",
            };
            let receipt = if let Some(release) = release {
                release.send(()).unwrap();
                stream.schema().await.unwrap_err()
            } else {
                stream.send(body("row")).await.unwrap_err()
            };
            let first = decision.first().expect("failure precedes receipt");
            let message = if schema {
                "Column metadata allocation failed"
            } else {
                "Trino page allocation failed"
            };
            if winner == "reader" {
                let StatementFailure::Error(error) = &first.cause else {
                    panic!("expected a delivery failure")
                };
                assert!(error.message().contains(message));
                assert!(error.user_error().is_some());
            }
            stream.fail(receipt).await;
            assert_eq!(decision.first(), Some(first));
            assert_eq!(f.state.completed.load(Ordering::Acquire), 0);
            drop(guard);
            let wire = check_failure(&f, &entry, 0, name).await;
            if winner == "reader" {
                assert!(wire["error"]["message"].as_str().unwrap().contains(message));
            }
            drop((decision, stream));
            f.registry.finalize().await;
            f.assert_released().await;
        }
    }
}

fn with_reclaimer() -> (Fixture, Arc<Observer>) {
    let mut f = fixture(1);
    // Let the first long poll return, then expire both clocks before the reader cut.
    f.idle_timeout = Duration::from_secs(2);
    let observer = Arc::new(Observer::default());
    f.registry = TrinoQueryRegistry::new(
        tokio::runtime::Handle::current(),
        Arc::new(Factory(f.state.clone())),
        f.state.control.clone().with_reclaimer(observer.clone()),
        f.idle_timeout,
        crate::QueryInfoPage::Details,
    );
    (f, observer)
}

#[tokio::test(start_paused = true)]
async fn page_expiry_leaves_the_original_reader_supervised_until_exit_or_cut() {
    for timing in ["before", "after", "shutdown"] {
        let (f, observer) = with_reclaimer();
        let (entry, _) = f.register();
        let mut stream = start(&f, &entry).await;
        let page = first_row(&f, &entry, &mut stream).await;
        let retained = Arc::downgrade(&page);
        drop(page);
        let release = entry.reader_test.with_segment.arm();
        let mut pending = Box::pin(stream.send(body("next")));
        assert!(futures::poll!(&mut pending).is_pending());
        entry.reader_test.with_segment.parked.notified().await;
        drop(pending);
        let decision = decision(&entry);
        stream.fail(failure()).await;
        let deadline = decision.cleanup_deadline().unwrap();
        f.outcome(&entry).await;
        f.assert_decided();
        drop(stream);
        assert_eq!(f.registry.observation.pending_terminal_deliveries(), 1);
        tokio::time::advance(2 * f.idle_timeout).await;
        while !matches!(entry.state.lock().await.phase, Phase::Expired) {
            tokio::task::yield_now().await;
        }
        assert_eq!(f.registry.observation.pending_terminal_deliveries(), 0);
        assert!(retained.upgrade().is_none());
        assert_eq!(
            f.registry.get(&entry, 0).await.err(),
            Some(crate::delivery::GetError::Status(StatusCode::NOT_FOUND))
        );
        assert!(observer.0.lock().unwrap().is_empty());
        assert!(deadline > tokio::time::Instant::now());
        if timing == "before" {
            release.send(()).unwrap();
            f.registry.finalize_at(deadline).await;
            assert!(observer.0.lock().unwrap().is_empty());
        } else {
            if timing == "after" {
                tokio::time::sleep_until(deadline).await;
            }
            let now = tokio::time::Instant::now();
            f.registry.finalize_at(now).await;
            assert_eq!(now, tokio::time::Instant::now());
            let mut work = std::mem::take(&mut *observer.0.lock().unwrap());
            assert_eq!(work.len(), 1);
            let (record, mut exit) = work.pop().unwrap();
            assert_eq!(&record.query_id, decision.query_id());
            assert!(futures::poll!(&mut exit).is_pending());
            release.send(()).unwrap();
            assert!(matches!(exit.await, Ok("returned")));
            f.registry.finalize().await;
            assert!(observer.0.lock().unwrap().is_empty());
        }
        drop(decision);
        f.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_takes_an_unreturned_reader_after_success_or_during_schema() {
    for success in [true, false] {
        let (f, observer) = with_reclaimer();
        let (entry, _) = f.register();
        let pause = if success {
            &entry.reader_test.after_end
        } else {
            &entry.reader_test.before_schema
        };
        let release = pause.arm();
        let stream = start(&f, &entry).await;
        let decision = decision(&entry);
        if success {
            stream.schema().await.unwrap();
            assert!(stream.enqueue_end().await.await);
            f.outcome(&entry).await;
        }
        pause.parked.notified().await;
        f.registry.finalize().await;
        assert_eq!(decision.first().is_none(), success);
        assert_eq!(f.state.completed.load(Ordering::Acquire), 1);
        let mut work = std::mem::take(&mut *observer.0.lock().unwrap());
        assert_eq!(work.len(), 1);
        release.send(()).unwrap();
        assert!(work.pop().unwrap().1.await.is_ok());
        drop((stream, decision));
        f.assert_released().await;
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_between_driver_registration_and_stream_installation_accounts_for_its_join() {
    let (f, observer) = with_reclaimer();
    let (entry, _) = f.register();
    f.state.held.store(true, Ordering::Release);
    let (tx, rx) = oneshot::channel();
    *f.state.stream.lock().unwrap() = Some(tx);
    let mut first = Box::pin(f.registry.get(&entry, 0));
    assert!(futures::poll!(&mut first).is_pending());
    drop(first);
    f.started().await;
    let decision = decision(&entry);
    let mut shutdown = Box::pin(f.registry.finalize_at(tokio::time::Instant::now()));
    assert!(futures::poll!(&mut shutdown).is_pending());
    assert!(decision.first().is_some());
    f.release_execute();
    let stream = rx.await.unwrap();
    shutdown.await;
    let work = std::mem::take(&mut *observer.0.lock().unwrap());
    assert!(work.len() <= 1);
    for (record, exit) in work {
        assert_eq!(&record.query_id, decision.query_id());
        assert!(exit.await.is_ok());
    }
    assert!(entry.timer.lock().unwrap().is_none());
    assert!(entry.driver.lock().unwrap().is_none());
    drop((stream, decision));
    f.assert_released().await;
}
