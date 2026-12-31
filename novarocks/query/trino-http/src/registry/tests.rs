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

//! Component tests retain the real Query Application statement and workload window.
//! These cases inspect private page identity, settlement state and original ownership.
use crate::{
    body::{self, WriteDeadlines},
    entry::{Phase, QueryEntry, QueryResultsResponse},
    fixtures::{Factory, Fixture, OutputMode, bytes, get, json, next},
    paging::PagePipeline,
    registry::TrinoQueryRegistry,
    request::ParsedStatementRequest,
    settlement::Disposition,
};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use futures::future::poll_fn;
use hyper::body::Body as HttpBody;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_query::cancellation::deadlines::StatementService;
use novarocks_query::{
    api::StatementExternalEffectDisposition,
    cancellation::QueryCancellationReason,
    execution_error::QueryFailureReason,
    protocol_delivery::GovernedCompletionStatementResult,
    query_control::{
        ABANDONED_QUERY, ADMINISTRATIVELY_KILLED, ClientQueryHistoryConfig, ClientQueryState,
        KillClientQueryError, QueryApplicationControl,
    },
    session_control::{QueryControlService, SessionIdentity},
    session_effects::{AuthorizationChange, SessionEffects},
};
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::ResultWindowClass;
use novarocks_result_types::BorrowedPayloadSpan;
use serde_json::Value;
use std::{
    num::NonZeroU32,
    pin::Pin,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::sync::{Barrier, Notify};

#[tokio::test]
async fn empty_long_poll_retains_its_token_and_does_not_fabricate_completion() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    let (entry, _) = fixture.register();
    let empty = get(&fixture.registry, &entry, 0).await;
    fixture.started().await;
    assert!(json(&empty).get("data").is_none());
    assert!(json(&empty).get("columns").is_none());
    assert_eq!(json(&empty)["stats"]["state"], "RUNNING");
    fixture.assert_live_original();
    assert_eq!(
        bytes(get(&fixture.registry, &entry, 0).await.as_ref()),
        bytes(&empty)
    );
    let token = next(&empty);
    drop(empty);
    fixture.state.held.store(false, Ordering::Release);
    fixture.state.release.notify_waiters();
    let data = get(&fixture.registry, &entry, token).await;
    assert_eq!(
        json(&data)["data"],
        serde_json::json!([["row-one"], ["row-two"]])
    );
    let final_token = next(&data);
    drop(data);
    drop(get(&fixture.registry, &entry, final_token).await);
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

/// A new page reads the stage it is encoded in. A replayed page never does.
#[tokio::test]
async fn new_pages_follow_the_statement_while_replayed_pages_keep_their_state() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    fixture.state.preparing.store(true, Ordering::Release);
    let (entry, _) = fixture.register();
    let waiting = get(&fixture.registry, &entry, 0).await;
    fixture.started().await;
    let stats = &json(&waiting)["stats"];
    assert_eq!(stats["state"], "WAITING_FOR_RESOURCES");
    assert_eq!(stats["queued"], false);
    let decision = entry.registration().decision().unwrap();
    decision.begin_execution();
    let replay = get(&fixture.registry, &entry, 0).await;
    assert_eq!(bytes(&replay), bytes(&waiting));
    let running = get(&fixture.registry, &entry, next(&waiting)).await;
    assert_eq!(json(&running)["stats"]["state"], "RUNNING");
    let token = next(&running);
    fixture.registry.cancel(&entry).await;
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["stats"]["state"], "FAILED");
    drop((waiting, replay, running, terminal, decision));
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn delete_before_success_seal_cancels_the_real_original_scope_once() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    let (entry, _) = fixture.register();
    let empty = get(&fixture.registry, &entry, 0).await;
    fixture.assert_live_original();
    let cancellation = fixture.captured().cancellation;
    assert_eq!(cancellation.reason(), None);
    let token = next(&empty);
    drop(empty);
    fixture.registry.cancel(&entry).await;
    assert_eq!(
        cancellation.reason(),
        Some(QueryCancellationReason::ClientCancelRequested)
    );
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["error"]["errorName"], "USER_CANCELED");
    assert_eq!(json(&terminal)["stats"]["state"], "FAILED");
    assert_eq!(json(&terminal)["stats"]["queued"], false);
    fixture.assert_released().await;
    fixture.registry.cancel(&entry).await;
    assert_eq!(fixture.settlement_count("client_cancel"), 1);
    assert_eq!(fixture.settlement_count("failed"), 0);
    assert_eq!(fixture.protocol_metrics(), (0, 1));
    fixture.registry.finalize().await;
}

fn register_private_request(fixture: &Fixture) -> Arc<QueryEntry> {
    use crate::request::{QueryTextLimit, StatementBody};
    let mut identity = novarocks_query::identity::StatementIdentity::declared("root").unwrap();
    Arc::make_mut(&mut identity).secure = true;
    let mut headers = HeaderMap::new();
    headers.insert("x-trino-user", HeaderValue::from_static("root"));
    headers.insert(
        "x-trino-extra-credential",
        HeaderValue::from_static("token=private-catalog-input"),
    );
    let request = ParsedStatementRequest::parse_with_identity(
        &headers,
        StatementBody::Complete("SELECT fixture".into()),
        None,
        identity,
        Arc::new(novarocks_access_control_rules::DefaultSystemAccessControl),
        QueryTextLimit::default(),
    )
    .unwrap();
    assert!(!format!("{request:?}").contains("private-catalog-input"));
    let page = json(
        &fixture
            .registry
            .register(request, "https://localhost:8443".into()),
    );
    assert!(!page.to_string().contains("private-catalog-input"));
    let mut parts = page["nextUri"].as_str().unwrap().rsplit('/');
    assert_eq!(parts.next(), Some("0"));
    let slug = parts.next().unwrap();
    fixture
        .registry
        .lookup(parts.next().unwrap(), slug, 0)
        .unwrap()
}

#[tokio::test]
async fn cancel_before_claim_discards_the_private_request_before_replay() {
    let fixture = Fixture::standard();
    let entry = register_private_request(&fixture);
    assert!(entry.request.lock().unwrap().is_some());
    assert!(fixture.registry.cancel(&entry).await);
    assert!(entry.request.lock().unwrap().is_none());
    let page = get(&fixture.registry, &entry, 0).await;
    assert_eq!(json(&page)["error"]["errorName"], "USER_CANCELED");
    let replay = get(&fixture.registry, &entry, 0).await;
    assert_eq!(bytes(&page), bytes(&replay));
    assert!(!json(&replay).to_string().contains("private-catalog-input"));
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn draining_rejects_registered_and_new_submissions_without_creating_work() {
    let fixture = Fixture::standard();
    let (entry, _) = fixture.register();
    fixture.registry.begin_drain();
    let terminal = get(&fixture.registry, &entry, 0).await;
    assert_eq!(
        json(&terminal)["error"]["errorName"],
        "SERVER_SHUTTING_DOWN"
    );
    assert_eq!(json(&terminal)["stats"]["scheduled"], false);
    assert_eq!(json(&terminal)["stats"]["nodes"], 0);
    assert_eq!(json(&terminal)["stats"]["totalSplits"], 0);
    let headers = HeaderMap::from_iter([(
        axum::http::HeaderName::from_static("x-trino-user"),
        HeaderValue::from_static("root"),
    )]);
    let request = ParsedStatementRequest::parse(&headers, "SELECT 1".into(), "root").unwrap();
    let page = fixture
        .registry
        .register(request, "http://localhost:8080".into());
    assert_eq!(json(&page)["error"]["errorName"], "SERVER_SHUTTING_DOWN");
    assert_eq!(json(&page)["stats"]["scheduled"], false);
    assert_eq!(json(&page)["stats"]["nodes"], 0);
    assert_eq!(json(&page)["stats"]["totalSplits"], 0);
    assert!(json(&page)["stats"].get("rootStage").is_none());
    assert!(json(&page).get("nextUri").is_none());
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn terminal_session_headers_come_from_executor_effects_not_input_name_differences() {
    let fixture = Fixture::new(false, true, Duration::from_secs(60));
    let (entry, _) = fixture.register();
    let terminal = get(&fixture.registry, &entry, 0).await;
    assert_eq!(terminal.headers["x-trino-set-catalog"], "resolved_lake");
    assert_eq!(terminal.headers["x-trino-set-schema"], "resolved_schema");
    assert!(!terminal.headers.contains_key("x-trino-set-session"));
    assert_eq!(json(&terminal)["updateType"], "USE");
    assert_eq!(json(&terminal)["stats"]["scheduled"], false);
    let captured = fixture.captured();
    assert_eq!(captured.input_catalog.as_deref(), Some("input_lake"));
    assert!(!captured.session_authorization);
    assert_eq!(captured.input_schema, "input_schema");
    assert_eq!(
        fixture
            .state
            .control
            .begin_statement(captured.session)
            .err(),
        Some(novarocks_query::session_control::QueryControlError::UnknownSession)
    );
    fixture.assert_released().await;
    assert_eq!(
        bytes(&terminal),
        bytes(get(&fixture.registry, &entry, 0).await.as_ref())
    );
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn prepared_effects_are_frozen_on_the_successful_terminal_page() {
    let fixture = Fixture::new(false, true, Duration::from_secs(60));
    // Combine effects in the fake executor to check that projection and replay
    // retain both kinds of headers independently of the SQL text.
    for (sql, header, effect, kind, authorization) in [
        (
            "PREPARE p FROM SELECT 17",
            "x-trino-added-prepare",
            "p=SELECT+17",
            "PREPARE",
            AuthorizationChange::Set("a+b%20".into()),
        ),
        (
            "DEALLOCATE PREPARE p",
            "x-trino-deallocated-prepare",
            "p",
            "DEALLOCATE",
            AuthorizationChange::Reset,
        ),
    ] {
        *fixture.state.authorization_change.lock().unwrap() = Some(authorization.clone());
        let mut input = HeaderMap::new();
        input.insert("x-trino-user", HeaderValue::from_static("root"));
        input.insert(
            "x-trino-client-capabilities",
            HeaderValue::from_static("SESSION_AUTHORIZATION"),
        );
        let request = ParsedStatementRequest::parse(&input, sql.into(), "root").unwrap();
        let submitted = fixture
            .registry
            .register(request, "http://localhost:8080".into());
        assert!(submitted.headers.is_empty());
        let uri = json(&submitted)["nextUri"].as_str().unwrap().to_owned();
        let mut parts = uri.rsplit('/');
        assert_eq!(parts.next(), Some("0"));
        let slug = parts.next().unwrap();
        let id = parts.next().unwrap();
        let entry = fixture.registry.lookup(id, slug, 0).unwrap();
        let terminal = get(&fixture.registry, &entry, 0).await;
        assert_eq!(terminal.headers[header], effect);
        assert!(fixture.captured().session_authorization);
        match authorization {
            AuthorizationChange::Set(user) => {
                assert_eq!(
                    terminal.headers["x-trino-set-authorization-user"],
                    user.as_str()
                );
                assert_eq!(terminal.headers["x-trino-set-original-roles"], "NONE");
            }
            AuthorizationChange::Reset => {
                assert_eq!(terminal.headers["x-trino-reset-authorization-user"], "true");
            }
        }
        assert_eq!(json(&terminal)["updateType"], kind);
        assert_eq!(json(&terminal)["columns"], serde_json::json!([]));
        assert!(json(&terminal).get("updateCount").is_none());
        let replay = get(&fixture.registry, &entry, 0).await;
        assert_eq!(replay.headers, terminal.headers);
        assert_eq!(bytes(&replay), bytes(&terminal));
    }
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn seven_mib_row_is_delivered_intact_and_protocol_limit_plus_one_is_refused() {
    let fixture = Fixture::standard();
    let lease = fixture
        .state
        .control
        .register_session(SessionIdentity::client_statement(
            fixture.state.control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let mut owner = futures::FutureExt::now_or_never(
        fixture
            .state
            .control
            .begin_queued_governed_query_statement_with_result(
                lease.token(),
                &fixture.state.host,
                None,
                None,
                None,
                ResultWindowClass::Client,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            ),
    )
    .expect("available statement slot")
    .unwrap();
    let window = owner.result_window_alias().unwrap();
    let row_limit = novarocks_result_types::RootProfileV1::ROW_PAYLOAD_BYTES as usize;
    let mut pipeline = PagePipeline::new(window, Arc::new(Notify::new()));
    let mut expected = vec![b'x'; 7 * 1024 * 1024];
    expected[..2].copy_from_slice(b"[\"");
    let last = expected.len() - 2;
    expected[last..].copy_from_slice(b"\"]");
    for i in 1..7 {
        expected[i * 1024 * 1024] = b'0' + i as u8;
    }
    let mut encoded = (expected.len() as u32).to_le_bytes().to_vec();
    encoded.extend_from_slice(&expected);
    let mut cursor = novarocks_result_types::ClientRowStreamCursor::new();
    let profile =
        novarocks_result_types::ClientRowProfile::try_new(1024 * 1024, row_limit as u32).unwrap();
    for chunk in encoded.chunks(1024 * 1024) {
        let body = cursor.validate_body(profile, chunk).unwrap();
        for span in body.payload_spans() {
            assert_eq!(
                pipeline.append(span).unwrap(),
                crate::paging::AppendOutcome::Appended
            );
            if !span.completes_row {
                assert!(pipeline.take_rows().is_none())
            }
        }
        cursor = body.after();
    }
    cursor.validate_end().unwrap();
    assert_eq!(pipeline.take_rows().unwrap().rows.as_ref(), expected);
    let row = NonZeroU32::new((row_limit + 1).try_into().unwrap()).unwrap();
    let error = pipeline
        .append(BorrowedPayloadSpan {
            starts_row: Some(row),
            bytes: b"",
            completes_row: false,
        })
        .unwrap_err();
    assert!(matches!(error, crate::paging::PageAppendError::Capacity));
    assert!(!pipeline.has_rows());
    assert!(pipeline.at_row_boundary());
    drop(pipeline);
    assert!(matches!(
        owner.seal_success_visibility(),
        novarocks_query::session_control::GovernedStatementVisibilitySealOutcome::Sealed
    ));
    owner.finish();
    drop(lease);
    assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    fixture.registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn registered_touch_preserves_entry_and_expiry_never_instantiates_a_statement() {
    let timeout = Duration::from_millis(100);
    let fixture = Fixture::new(false, false, timeout);
    let entry = register_private_request(&fixture);
    let id = entry.id.to_string();
    let slug = entry.uris.slug(0);
    assert_eq!(
        fixture.registry.observation.pending_terminal_deliveries(),
        0
    );
    tokio::time::advance(timeout / 2).await;
    assert!(fixture.registry.heartbeat(&entry, 0).await);
    tokio::task::yield_now().await;
    tokio::time::advance(timeout / 2).await;
    assert!(
        fixture.registry.lookup(&id, &slug, 0).is_some(),
        "a valid request refreshes the entry"
    );
    tokio::time::advance(timeout).await;
    let weak = Arc::downgrade(&entry);
    drop(entry);
    tokio::time::timeout(Duration::from_secs(5), async {
        while weak.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("registered expiry releases its sole registry entry");
    assert!(fixture.registry.lookup(&id, &slug, 0).is_none());
    let history = fixture.observe(&id, false).unwrap();
    assert_eq!(history.state, ClientQueryState::Failed);
    assert_eq!(history.error, Some(ABANDONED_QUERY));
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    fixture.registry.finalize().await;
}

#[derive(Clone, Copy, Debug)]
enum LateCommand {
    Delete,
    IdleAbandon,
}
async fn begin_late_command(
    fixture: &Fixture,
    entry: &Arc<QueryEntry>,
    command: LateCommand,
) -> Option<tokio::task::JoinHandle<()>> {
    let join = match command {
        LateCommand::Delete => {
            let registry = fixture.registry.clone();
            let entry = entry.clone();
            Some(tokio::spawn(async move {
                registry.cancel(&entry).await;
            }))
        }
        LateCommand::IdleAbandon => {
            // Wake the actual registry timer with an actually stale entry clock.
            entry.delivery.lock().unwrap().activity =
                tokio::time::Instant::now() - 2 * fixture.idle_timeout;
            entry.requests.notify_one();
            None
        }
    };
    let mut commands = entry.command.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if commands.borrow().is_some() {
                break;
            }
            commands.changed().await.unwrap();
        }
    })
    .await
    .expect("late request must reach the same original entry");
    assert_eq!(
        *commands.borrow(),
        Some(match command {
            LateCommand::Delete => Disposition::ClientCancel,
            LateCommand::IdleAbandon => Disposition::Abandon,
        })
    );
    join
}
async fn wait_settled(entry: &Arc<QueryEntry>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let progress = entry.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            if matches!(entry.state.lock().await.phase, Phase::Settled { .. }) {
                return;
            }
            progress.await;
        }
    })
    .await
    .expect("the original protocol owner must settle");
}

#[tokio::test]
async fn statement_error_survives_both_delivery_and_the_original_stop_wake() {
    for mode in [
        OutputMode::Rows,
        OutputMode::Failure(QueryFailureReason::ResultProtocol),
    ] {
        let fixture = Fixture::configured(true, true, mode, Duration::from_secs(60), None);
        let (entry, _) = fixture.register();
        let initial = get(&fixture.registry, &entry, 0).await;
        let token = next(&initial);
        drop(initial);
        let decision = entry.registration().decision().unwrap();
        let error = crate::fixtures::originating_error(QueryFailureReason::ResultProtocol);
        assert!(decision.fail(error));
        assert_eq!(
            fixture.captured().cancellation.reason(),
            Some(QueryCancellationReason::ExecutionCancellationRequested)
        );
        fixture.release_execute();
        let terminal = get(&fixture.registry, &entry, token).await;
        let wire = json(&terminal);
        assert_eq!(wire["error"]["errorCode"], 65536, "{wire}");
        assert!(
            wire["error"]["message"]
                .as_str()
                .unwrap()
                .contains("original selected write outcome"),
            "{wire}"
        );
        let replay = get(&fixture.registry, &entry, token).await;
        assert!(Arc::ptr_eq(&terminal, &replay));
        assert_eq!(fixture.settlement_count("failed"), 1);
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

#[tokio::test]
async fn original_deadline_or_shutdown_wins_before_late_delete_or_idle_abandon() {
    for shutdown in [false, true] {
        for command in [LateCommand::Delete, LateCommand::IdleAbandon] {
            let fixture = Fixture::configured(
                true,
                true,
                OutputMode::Rows,
                Duration::from_secs(3600),
                if shutdown { None } else { Some(60) },
            );
            let (entry, _) = fixture.register();
            let empty = get(&fixture.registry, &entry, 0).await;
            let token = next(&empty);
            drop(empty);
            fixture.assert_retained_original();
            let captured = fixture.captured();
            let (expected_reason, expected_name, expected_code, expected_message) = if shutdown {
                assert_eq!(
                    fixture.state.host.cancel_at(
                        novarocks_query_admission::CancellationReason::ServerShutdown,
                        tokio::time::Instant::now()
                    ),
                    1
                );
                (
                    QueryCancellationReason::ServerShutdown,
                    "SERVER_SHUTTING_DOWN",
                    65545,
                    "[query.execution.cancelled] Query execution was interrupted because the server is shutting down",
                )
            } else {
                // Exercise the original owner's admitted deadline and real
                // expiration author, rather than injecting a timeout message.
                tokio::time::sleep(Duration::from_millis(80)).await;
                fixture.state.host.expire_deadlines();
                (
                    QueryCancellationReason::DeadlineExceeded { timeout_ms: 60 },
                    "EXCEEDED_TIME_LIMIT",
                    131075,
                    "[query.execution.deadline_exceeded] query timed out after 60 ms",
                )
            };
            assert_eq!(
                captured.cancellation.reason(),
                Some(expected_reason.clone())
            );
            let join = begin_late_command(&fixture, &entry, command).await;
            // Cancellation does not prove the original executor has exited.
            assert_eq!(fixture.state.host.admission.snapshot().admitted_queries, 1);
            assert_eq!(
                fixture.state.capacity.snapshot().held_positions,
                [0, 1, 0, 0]
            );
            assert_eq!(fixture.state.completed.load(Ordering::Acquire), 0);
            assert_eq!(
                captured.cancellation.reason(),
                Some(expected_reason.clone())
            );
            fixture.release_execute();
            if let Some(join) = join {
                join.await.unwrap();
            }
            wait_settled(&entry).await;
            let terminal = get(&fixture.registry, &entry, token).await;
            let error = &json(&terminal)["error"];
            assert_eq!(error["errorName"], expected_name, "{command:?}");
            assert_eq!(error["errorCode"], expected_code, "{command:?}");
            assert_eq!(error["message"], expected_message, "{command:?}");
            assert_eq!(captured.cancellation.reason(), Some(expected_reason));
            assert!(
                !matches!(
                    entry.state.lock().await.phase,
                    Phase::Settled {
                        abandoned: true,
                        ..
                    }
                ),
                "a prior non-client cause is not an abandonment tombstone"
            );
            assert_eq!(fixture.settlement_count("failed"), 1);
            assert_eq!(fixture.settlement_count("client_cancel"), 0);
            assert_eq!(fixture.settlement_count("abandoned"), 0);
            assert_eq!(fixture.protocol_metrics(), (0, 1));
            assert_eq!(
                bytes(&terminal),
                bytes(get(&fixture.registry, &entry, token).await.as_ref())
            );
            fixture.assert_released().await;
            fixture.registry.finalize().await;
        }
    }
}

#[tokio::test]
async fn publish_complete_prefix_before_a_split_row_and_resume_after_actual_replay_exit() {
    use novarocks_result_types::{ClientRowProfile, ClientRowStreamCursor};
    let fixture = Fixture::standard();
    let lease = fixture
        .state
        .control
        .register_session(SessionIdentity::client_statement(
            fixture.state.control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let owner = futures::FutureExt::now_or_never(
        fixture
            .state
            .control
            .begin_queued_governed_query_statement_with_result(
                lease.token(),
                &fixture.state.host,
                None,
                None,
                None,
                ResultWindowClass::Client,
                novarocks_query_admission::StatementScheduling::for_default_group(),
            ),
    )
    .expect("available statement slot")
    .unwrap();
    let mut pipeline = PagePipeline::new(
        owner.result_window_alias().unwrap(),
        Arc::new(Notify::new()),
    );
    // The first RPC body ends inside the second JSON row. Expectations do
    // not use a JSON parser or the adapter's page serialization helper.
    let mut first = Vec::from(3u32.to_le_bytes());
    first.extend_from_slice(b"[1]");
    first.extend_from_slice(&5u32.to_le_bytes());
    first.push(b'[');
    let profile = ClientRowProfile::try_new(first.len(), 64).unwrap();
    let first_body = ClientRowStreamCursor::new()
        .validate_body(profile, &first)
        .unwrap();
    use crate::paging::AppendOutcome::*;
    let mut spans = first_body.payload_spans();
    assert_eq!(pipeline.append(spans.next().unwrap()).unwrap(), Appended);
    let pending = spans.next().unwrap();
    assert_eq!(pipeline.append(pending).unwrap(), PublishPrefix);
    let page = pipeline.take_rows().unwrap();
    assert_eq!(page.rows.as_ref(), b"[1]");
    let in_flight_body = page.rows.clone();
    drop(page);
    assert_eq!(pipeline.append(pending).unwrap(), WaitForPublished);
    drop(in_flight_body);
    assert_eq!(pipeline.append(pending).unwrap(), Appended);
    assert!(!pipeline.at_row_boundary());
    let next_body = first_body.after().validate_body(profile, b"2,3]").unwrap();
    for span in next_body.payload_spans() {
        assert_eq!(
            pipeline.append(span).unwrap(),
            crate::paging::AppendOutcome::Appended
        );
    }
    next_body.after().validate_end().unwrap();
    let next_page = pipeline.take_rows().unwrap();
    assert_eq!(next_page.rows.as_ref(), b"[2,3]");
    assert!(pipeline.at_row_boundary());
    drop(next_page);
    drop(pipeline);
    GovernedCompletionStatementResult::new(
        novarocks_query::session_control::StatementCommandCompletion::new(0),
        owner,
    )
    .into_parts()
    .1
    .complete();
    drop(lease);
    assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn invalid_session_effect_header_fails_delivery_and_never_counts_as_protocol_complete() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::InvalidHeaders,
        Duration::from_secs(60),
        None,
    );
    *fixture.state.authorization_change.lock().unwrap() =
        Some(AuthorizationChange::Set("reporter".into()));
    let (entry, _) = fixture.register();
    let terminal = get(&fixture.registry, &entry, 0).await;
    assert!(terminal.headers.is_empty());
    let replay = get(&fixture.registry, &entry, 0).await;
    assert!(replay.headers.is_empty());
    assert_eq!(bytes(&terminal), bytes(&replay));
    assert_eq!(
        json(&terminal)["error"]["errorName"],
        "GENERIC_INTERNAL_ERROR"
    );
    assert!(terminal.headers.get("x-trino-set-schema").is_none());
    assert_eq!(
        fixture.captured().cancellation.reason(),
        None,
        "sealed business success is not reclassified"
    );
    fixture.assert_released().await;
    assert_eq!(fixture.settlement_count("complete"), 0);
    assert_eq!(fixture.settlement_count("failed"), 1);
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn malformed_or_overflowing_tokens_are_not_found_without_starting_the_statement() {
    use tower::ServiceExt;
    let fixture = Fixture::standard();
    let (entry, _) = fixture.register();
    let access = novarocks_http_access::HttpAccess::primary(
        novarocks_http_access::HttpRole::Coordinator,
        novarocks_http_access::ForwardedPolicy::Reject,
    );
    let router = access.finish(crate::routes::routes(
        fixture.registry.clone(),
        crate::QueryTextLimit::default(),
        access,
    ));
    for token in ["-1", "not-a-token", "18446744073709551616"] {
        for method in ["GET", "HEAD", "DELETE"] {
            let uri = format!(
                "/v1/statement/executing/{}/{}/{}",
                entry.id,
                entry.uris.slug(0),
                token
            );
            let response = router
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("host", "localhost")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {token}");
        }
    }
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    assert_eq!(fixture.protocol_metrics(), (0, 0));
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn internal_root_local_rows_publish_metadata_and_preserve_original_delivery_owner() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::InternalRows,
        Duration::from_secs(60),
        None,
    );
    let (entry, _) = fixture.register();
    let data = get(&fixture.registry, &entry, 0).await;
    assert_eq!(json(&data)["columns"][0]["name"], "value");
    assert_eq!(
        json(&data)["data"],
        serde_json::json!([["row-one"], ["row-two"]])
    );
    assert!(json(&data).get("error").is_none());
    // The statement has original Root retention, not a newly acquired Window.
    let window = data
        ._window
        .as_ref()
        .expect("data retains its original author");
    assert_eq!(window.class(), ResultWindowClass::Internal);
    assert!(window.is_preparation());
    fixture.outcome(&entry).await;
    fixture.assert_decided();
    assert!(!fixture.captured().scope.place().is_granted());
    assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    assert_eq!(fixture.state.completed.load(Ordering::Acquire), 1);
    let token = next(&data);
    let replay = get(&fixture.registry, &entry, 0).await;
    assert!(Arc::ptr_eq(&data, &replay));
    assert_eq!(bytes(&data), bytes(&replay));
    drop(replay);
    drop(data);
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
    assert!(json(&terminal).get("error").is_none());
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn internal_root_tracks_source_and_published_rows_separately() {
    let host = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    let capacity = host.results.clone();
    host.admission.open();
    let control = QueryControlService::new(Arc::new(QueryApplicationControl::new(
        novarocks_cluster_types::testkit::coordinator_process_id(),
    )));
    let lease = control
        .register_session(SessionIdentity::client_statement(
            control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let mut owner = control
        .begin_queued_governed_query_statement_with_result(
            lease.token(),
            &host.clone(),
            None,
            None,
            None,
            ResultWindowClass::Internal,
            novarocks_query_admission::StatementScheduling::for_default_group(),
        )
        .await
        .unwrap();
    let window = owner.result_window_alias().unwrap();
    assert!(window.is_preparation());
    let source = window.track_payload_bytes(17).unwrap();
    let mut pipeline = PagePipeline::new(window, Arc::new(Notify::new()));
    assert_eq!(capacity.snapshot().retained_bytes, 17);
    pipeline
        .append(BorrowedPayloadSpan {
            starts_row: NonZeroU32::new(3),
            bytes: b"[7]",
            completes_row: true,
        })
        .unwrap();
    let rows = pipeline.take_rows().unwrap();
    assert_eq!(rows.rows.as_ref(), b"[7]");
    drop(pipeline);
    assert!(capacity.snapshot().retained_bytes > 17);
    drop(rows);
    assert_eq!(capacity.snapshot().retained_bytes, 17);
    drop(source);
    assert_eq!(capacity.snapshot().retained_bytes, 0);
    assert!(matches!(
        owner.seal_success_visibility(),
        novarocks_query::session_control::GovernedStatementVisibilitySealOutcome::Sealed
    ));
    owner.finish();
    drop(lease);
    assert_eq!(capacity.snapshot().held_positions, [0; 4]);
}

#[tokio::test]
async fn admitted_empty_command_has_columns_on_running_and_terminal_pages() {
    let fixture = Fixture::new(true, true, Duration::from_secs(60));
    let (entry, _) = fixture.register();
    let pending = get(&fixture.registry, &entry, 0).await;
    assert_eq!(json(&pending)["columns"], serde_json::json!([]));
    assert_eq!(json(&pending)["updateType"], "USE");
    assert!(json(&pending).get("data").is_none());
    let token = next(&pending);
    drop(pending);
    fixture.state.held.store(false, Ordering::Release);
    fixture.state.release.notify_waiters();
    let terminal = get(&fixture.registry, &entry, token).await;
    assert_eq!(json(&terminal)["columns"], serde_json::json!([]));
    assert_eq!(json(&terminal)["updateType"], "USE");
    assert!(json(&terminal).get("updateCount").is_none());
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn call_output_refines_from_the_original_carrier_without_losing_result_rows() {
    for mode in [OutputMode::CallRows, OutputMode::CallEmpty] {
        let fixture = Fixture::configured(true, false, mode, Duration::from_secs(60), None);
        let (entry, _) = fixture.register();
        let pending = get(&fixture.registry, &entry, 0).await;
        let wire = json(&pending);
        assert!(wire.get("columns").is_none());
        assert!(wire.get("updateType").is_none());
        assert!(wire.get("updateCount").is_none());
        assert!(wire.get("data").is_none());
        let token = next(&pending);
        drop(pending);
        fixture.state.held.store(false, Ordering::Release);
        fixture.state.release.notify_waiters();
        let resolved = get(&fixture.registry, &entry, token).await;
        let wire = json(&resolved);
        assert!(wire.get("updateCount").is_none());
        let terminal = if matches!(mode, OutputMode::CallRows) {
            assert_eq!(wire["data"], serde_json::json!([["row-one"], ["row-two"]]));
            assert_eq!(wire["columns"][0]["name"], "value");
            assert!(wire.get("updateType").is_none());
            fixture.assert_decided();
            let repeated = get(&fixture.registry, &entry, token).await;
            assert!(Arc::ptr_eq(&resolved, &repeated));
            assert_eq!(bytes(&resolved), bytes(&repeated));
            let token = next(&resolved);
            drop(resolved);
            drop(repeated);
            get(&fixture.registry, &entry, token).await
        } else {
            assert_eq!(wire["columns"], serde_json::json!([]));
            assert_eq!(wire["updateType"], "CALL");
            assert!(wire.get("data").is_none());
            resolved
        };
        let wire = json(&terminal);
        assert_eq!(wire["stats"]["state"], "FINISHED");
        assert!(wire.get("nextUri").is_none());
        assert!(wire.get("data").is_none());
        assert!(wire.get("updateCount").is_none());
        if matches!(mode, OutputMode::CallRows) {
            assert!(wire.get("updateType").is_none());
            assert_eq!(wire["columns"][0]["name"], "value");
        } else {
            assert_eq!(wire["updateType"], "CALL");
            assert_eq!(wire["columns"], serde_json::json!([]));
        }
        let token = entry.state.lock().await;
        let Phase::Settled {
            token: terminal_token,
            ..
        } = &token.phase
        else {
            panic!("resolved CALL must settle on its original terminal request");
        };
        let terminal_token = *terminal_token;
        drop(token);
        let repeated = get(&fixture.registry, &entry, terminal_token).await;
        assert!(Arc::ptr_eq(&terminal, &repeated));
        assert_eq!(bytes(&terminal), bytes(&repeated));
        fixture.assert_released().await;
        fixture.registry.finalize().await;
    }
}

#[test]
fn cancel_and_abandon_receipts_keep_original_effect_without_count_or_cause_inference() {
    use novarocks_query::session_control::GovernedStatementFinishOutcome as Finish;
    use novarocks_query_admission::CancellationReason;
    for (requested, reason, actual, expected) in [
        (
            Disposition::ClientCancel,
            QueryCancellationReason::ClientCancelRequested,
            CancellationReason::ClientCancelRequested,
            (3, "USER_CANCELED"),
        ),
        (
            Disposition::Abandon,
            QueryCancellationReason::ClientDisconnected,
            CancellationReason::ClientDisconnected,
            (2, "ABANDONED_QUERY"),
        ),
    ] {
        for effect in [
            StatementExternalEffectDisposition::KnownCommitted,
            StatementExternalEffectDisposition::CommitUnknown,
        ] {
            let (disposition, error) = crate::driver::command_receipt(
                "original-query",
                requested,
                Finish::Cancelled(actual.clone()),
                Some(reason.clone()),
                Some(effect),
            );
            assert_eq!(disposition, requested);
            assert_eq!((error.error_code, error.error_name), expected);
            assert!(
                error
                    .message
                    .contains(&format!("external effect disposition={effect:?}"))
            );
            assert!(error.message.contains("do_not_retry=true"));
            assert_eq!(
                error
                    .message
                    .matches(" (external effect disposition=")
                    .count(),
                1
            );
            let (_, without) = crate::driver::command_receipt(
                "original-query",
                requested,
                Finish::Cancelled(actual.clone()),
                Some(reason.clone()),
                None,
            );
            assert_eq!(
                (
                    without.error_code,
                    without.error_name,
                    without.error_location
                ),
                (error.error_code, error.error_name, error.error_location)
            );
            assert!(!without.message.contains("external effect disposition="));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn delivery_deadline_releases_original_permit_and_replays_before_late_driver_panic() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::FailureWithEffect(
            QueryFailureReason::ResultProtocol,
            StatementExternalEffectDisposition::KnownCommitted,
        ),
        Duration::from_secs(120),
        None,
    );
    let (entry, _) = fixture.register();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    *entry.delivery_panic.lock().unwrap() = Some((entered.clone(), release.clone()));
    let registry = fixture.registry.clone();
    let original = entry.clone();
    let first_get = tokio::spawn(async move { get(&registry, &original, 0).await });
    entered.wait().await;
    {
        let production = entry.production.lock().unwrap();
        assert!(production.delivering && !production.closed && production.outcome.is_none());
    }
    let decision = entry.registration().decision().unwrap();
    assert!(decision.protocol_fail(fixture.captured().selected_error.unwrap()));
    decision.shorten_cleanup(tokio::time::Instant::now() + Duration::from_millis(20));
    tokio::time::advance(Duration::from_millis(19)).await;
    fixture.assert_retained_original();
    assert!(!decision.is_frozen());
    assert!(!first_get.is_finished());
    tokio::time::advance(Duration::from_millis(1)).await;
    let terminal = first_get.await.unwrap();
    let wire = json(&terminal);
    assert!(wire.get("nextUri").is_none(), "{wire}");
    assert!(
        wire["error"]["message"]
            .as_str()
            .unwrap()
            .contains("KnownCommitted"),
        "{wire}"
    );
    assert!(decision.is_frozen());
    let snapshot = fixture.state.host.admission.snapshot();
    assert_eq!(snapshot.admitted_queries, 0);
    let replay = get(&fixture.registry, &entry, 0).await;
    assert!(Arc::ptr_eq(&terminal, &replay));
    release.wait().await;
    fixture.wait_for_terminal_drop().await;
    assert!(Arc::ptr_eq(
        &terminal,
        &get(&fixture.registry, &entry, 0).await
    ));
    assert_eq!(json(&terminal), wire);
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn caught_post_handoff_panic_keeps_original_error_effect_and_actual_resource_exit() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::FailureWithEffect(
            QueryFailureReason::ResultProtocol,
            StatementExternalEffectDisposition::KnownCommitted,
        ),
        Duration::from_secs(60),
        None,
    );
    let (entry, _) = fixture.register();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    *entry.delivery_panic.lock().unwrap() = Some((entered.clone(), release.clone()));
    let registry = fixture.registry.clone();
    let original_entry = entry.clone();
    let get_join = tokio::spawn(async move { get(&registry, &original_entry, 0).await });
    tokio::time::timeout(Duration::from_secs(5), entered.wait())
        .await
        .expect("original output reached post-handoff delivery gate");
    fixture.assert_live_original();
    let original = fixture.captured();
    assert_eq!(
        original
            .selected_error
            .as_ref()
            .unwrap()
            .external_effect_disposition(),
        Some(StatementExternalEffectDisposition::KnownCommitted)
    );
    assert_eq!(
        entry.external_effect_disposition(),
        Some(StatementExternalEffectDisposition::KnownCommitted)
    );
    release.wait().await;
    let terminal = tokio::time::timeout(Duration::from_secs(5), get_join)
        .await
        .unwrap()
        .unwrap();
    let wire = json(&terminal);
    assert_eq!(wire["error"]["errorCode"], 65536);
    assert_eq!(wire["error"]["errorName"], "GENERIC_INTERNAL_ERROR");
    assert_eq!(wire["error"]["errorType"], "INTERNAL_ERROR");
    let message = wire["error"]["message"].as_str().unwrap();
    assert!(message.starts_with("Trino query driver panicked"));
    assert!(message.contains("external effect disposition=KnownCommitted do_not_retry=true"));
    assert_eq!(message.matches(" (external effect disposition=").count(), 1);
    assert!(wire.get("updateType").is_none());
    assert!(wire.get("updateCount").is_none());
    assert!(wire.get("columns").is_none());
    assert!(wire.get("data").is_none());
    assert!(wire.get("nextUri").is_none());
    tokio::time::timeout(Duration::from_secs(5), fixture.wait_for_terminal_drop())
        .await
        .unwrap();
    assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    assert!(!original.scope.place().is_granted());
    // The existing unwind path drops the terminal; it does not invent a
    // successful completion or run another settlement owner.
    assert_eq!(fixture.state.completed.load(Ordering::Acquire), 0);
    assert_eq!(fixture.state.terminal_drops.load(Ordering::Acquire), 1);
    assert_eq!(
        entry.external_effect_disposition(),
        Some(StatementExternalEffectDisposition::KnownCommitted),
        "diagnostic knowledge retains no capacity after actual exit"
    );
    let replay = get(&fixture.registry, &entry, 0).await;
    assert!(Arc::ptr_eq(&terminal, &replay));
    assert_eq!(bytes(&terminal), bytes(&replay));
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn header_property_catalog_admission_preserves_ready_absent_unavailable_and_system_first() {
    for (properties, number, name, kind, catalogs) in [
        (
            "trc_nocatalog.unknown=1",
            44,
            "CATALOG_NOT_FOUND",
            "USER_ERROR",
            vec!["trc_nocatalog"],
        ),
        (
            "input_lake.unknown=1",
            14,
            "INVALID_SESSION_PROPERTY",
            "USER_ERROR",
            vec!["input_lake"],
        ),
        (
            "unavailable_lake.unknown=1",
            65548,
            "SERVER_STARTING_UP",
            "INTERNAL_ERROR",
            vec!["unavailable_lake"],
        ),
        (
            "trc_nocatalog.unknown=1,trc_unknown_property=1",
            14,
            "INVALID_SESSION_PROPERTY",
            "USER_ERROR",
            vec![],
        ),
    ] {
        let fixture = Fixture::standard();
        let (entry, _) = fixture.register_with_properties(Some(properties));
        let terminal = get(&fixture.registry, &entry, 0).await;
        let body = json(&terminal);
        assert_eq!(body["error"]["errorCode"], number, "{properties}");
        assert_eq!(body["error"]["errorName"], name, "{properties}");
        assert_eq!(body["error"]["errorType"], kind, "{properties}");
        assert_eq!(*fixture.state.catalogs.requested.lock().unwrap(), catalogs);
        assert_eq!(
            fixture.state.catalogs.ready.identity().unwrap().generation,
            7
        );
        assert!(
            fixture
                .state
                .catalogs
                .ready
                .lookup("query_partition_filter_required_schemas")
                .is_ok()
        );
        assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
        assert!(fixture.state.captured.lock().unwrap().is_empty());
        assert!(!terminal.headers.contains_key("x-trino-set-session"));
        assert!(!terminal.headers.contains_key("x-trino-clear-session"));
        assert!(!terminal.headers.contains_key("x-trino-set-catalog"));
        assert!(!terminal.headers.contains_key("x-trino-set-schema"));
        if name == "SERVER_STARTING_UP" {
            assert_eq!(
                body["error"]["message"],
                fixture.state.catalogs.unavailable.message()
            );
        }
        fixture.registry.finalize().await;
        assert_eq!(fixture.state.capacity.snapshot().held_positions, [0; 4]);
    }
}

#[tokio::test]
async fn optimize_result_set_keeps_rows_and_table_execute_update_type() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::OptimizeRows,
        Duration::from_secs(60),
        None,
    );
    let (entry, _) = fixture.register();
    let page = get(&fixture.registry, &entry, 0).await;
    let wire = json(&page);
    assert_eq!(wire["data"], serde_json::json!([["row-one"], ["row-two"]]));
    assert_eq!(wire["updateType"], "ALTER TABLE EXECUTE");
    assert!(wire.get("updateCount").is_none());
    let terminal = get(&fixture.registry, &entry, next(&page)).await;
    assert_eq!(json(&terminal)["stats"]["state"], "FINISHED");
    assert!(json(&terminal).get("nextUri").is_none());
}

#[tokio::test]
async fn registered_management_kill_keeps_one_query_backing_and_replays_original_receipt() {
    let fixture = Fixture::standard();
    let (entry, first) = fixture.register();
    let (other, _) = fixture.register_sql("SELECT a_longer_original_fixture".into(), None);
    let queued = fixture.observe(entry.id.as_str(), true).unwrap();
    let original = queued.query.unwrap();
    assert_eq!(queued.state, ClientQueryState::Queued);
    assert!(queued.claimed.is_none());
    assert_eq!(first["stats"]["state"], "QUEUED");
    assert_eq!(
        original.as_str().as_ptr(),
        entry
            .request
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .request
            .sql()
            .as_ptr(),
    );
    assert_ne!(
        original.as_str().as_ptr(),
        other
            .request
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .request
            .sql()
            .as_ptr(),
    );
    let (requester, owner) = fixture.management_requester();
    crate::fixtures::kill(
        &fixture.state.control,
        requester.token(),
        entry.id.as_str(),
        Some("stop from management"),
    )
    .await
    .unwrap();
    drop(owner);
    drop(requester);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fixture.observe(entry.id.as_str(), false).unwrap().state == ClientQueryState::Failed
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queued management failure settles before the first GET");
    assert!(entry.request.lock().unwrap().is_none());
    assert!(entry.original_text.lock().unwrap().is_none());
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    let page = get(&fixture.registry, &entry, 0).await;
    assert_eq!(
        json(&page)["error"]["message"],
        "Query killed by user 'root'. Message: stop from management"
    );
    assert_eq!(
        json(&page)["error"]["errorName"],
        ADMINISTRATIVELY_KILLED.name
    );
    let history = fixture.observe(entry.id.as_str(), true).unwrap();
    assert_eq!(history.error, Some(ADMINISTRATIVELY_KILLED));
    assert_eq!(
        history.query.unwrap().as_str().as_ptr(),
        original.as_str().as_ptr()
    );
    fixture.registry.cancel(&entry).await;
    assert_eq!(
        bytes(get(&fixture.registry, &entry, 0).await.as_ref()),
        bytes(&page)
    );
    assert_eq!(
        fixture.observe(other.id.as_str(), false).unwrap().state,
        ClientQueryState::Queued
    );
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn simultaneous_first_get_keeps_one_session_and_one_terminal_history() {
    let fixture = Fixture::standard();
    let (entry, _) = fixture.register();
    let (first, retry) = tokio::join!(
        get(&fixture.registry, &entry, 0),
        get(&fixture.registry, &entry, 0),
    );
    assert_eq!(bytes(&first), bytes(&retry));
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 1);
    let following = next(&first);
    drop(first);
    drop(retry);
    let terminal = get(&fixture.registry, &entry, following).await;
    assert!(json(&terminal).get("nextUri").is_none());
    let history = fixture.observe(entry.id.as_str(), false).unwrap();
    assert!(history.claimed.is_some());
    assert_eq!(history.state, ClientQueryState::Finished);
    assert!(history.error.is_none());
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn management_kill_accepted_during_work_wins_late_delete() {
    let fixture = Fixture::new(true, false, Duration::from_secs(60));
    let (entry, _) = fixture.register();
    let page = get(&fixture.registry, &entry, 0).await;
    let next = next(&page);
    let (requester, owner) = fixture.management_requester();
    crate::fixtures::kill(
        &fixture.state.control,
        requester.token(),
        entry.id.as_str(),
        None,
    )
    .await
    .unwrap();
    drop(owner);
    drop(requester);
    fixture.registry.cancel(&entry).await;
    let terminal = get(&fixture.registry, &entry, next).await;
    let wire = json(&terminal);
    assert_eq!(wire["error"]["errorName"], ADMINISTRATIVELY_KILLED.name);
    assert!(
        wire["error"]["message"]
            .as_str()
            .unwrap()
            .starts_with("Query killed by user 'root'. No message provided.")
    );
    let history = fixture.observe(entry.id.as_str(), false).unwrap();
    assert_eq!(history.state, ClientQueryState::Failed);
    assert_eq!(history.error, Some(ADMINISTRATIVELY_KILLED));
    drop(page);
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn invalid_get_does_not_refresh_original_client_heartbeat_or_claim() {
    let fixture = Fixture::standard();
    let (entry, _) = fixture.register();
    let heartbeat = fixture
        .observe(entry.id.as_str(), false)
        .unwrap()
        .last_heartbeat;
    assert!(matches!(
        fixture.registry.get(&entry, 1).await,
        Err(crate::delivery::GetError::Status(StatusCode::NOT_FOUND))
    ));
    assert!(!fixture.registry.heartbeat(&entry, 1).await);
    let unchanged = fixture.observe(entry.id.as_str(), false).unwrap();
    assert_eq!(unchanged.last_heartbeat, heartbeat);
    assert!(unchanged.claimed.is_none());
    assert_eq!(fixture.state.opened.load(Ordering::Acquire), 0);
    assert!(fixture.registry.heartbeat(&entry, 0).await);
    assert!(
        fixture
            .observe(entry.id.as_str(), false)
            .unwrap()
            .last_heartbeat
            >= heartbeat
    );
    fixture.registry.finalize().await;
}

mod replay;

mod settlement;
pub(crate) mod stream;

use novarocks_query::reclaim::{DetachedQuery, QueryReclaimer, RemainingQueryWork};
#[derive(Default)]
struct Observer(Mutex<Vec<(DetachedQuery, RemainingQueryWork)>>);
impl QueryReclaimer for Observer {
    fn continue_cleanup(&self, query: DetachedQuery, work: RemainingQueryWork) {
        self.0.lock().unwrap().push((query, work));
    }
    fn hold(&self, _: DetachedQuery, _: Box<dyn Send>) {
        panic!("unexpected terminal inventory")
    }
    fn retain(&self, _: DetachedQuery, _: Box<dyn Send>) {
        panic!("both delivery jobs must have a join")
    }
}

/// Real delivery owns a live protocol window after the application has
/// handed it over. Neither one nor two blocked joins can extend drain.
#[tokio::test(start_paused = true)]
async fn drain_cut_retires_both_deliveries_before_either_driver_is_released() {
    let observer = Arc::new(Observer::default());
    let mut fixture = Fixture::configured(
        false,
        false,
        OutputMode::FailureWithEffect(
            QueryFailureReason::ResultProtocol,
            StatementExternalEffectDisposition::KnownCommitted,
        ),
        Duration::from_secs(120),
        None,
    );
    fixture.registry = TrinoQueryRegistry::new(
        tokio::runtime::Handle::current(),
        Arc::new(Factory(fixture.state.clone())),
        fixture
            .state
            .control
            .clone()
            .with_reclaimer(observer.clone()),
        fixture.idle_timeout,
        crate::QueryInfoPage::Details,
    );
    let release = Arc::new(Barrier::new(3));
    let mut pending = Vec::new();
    for _ in 0..2 {
        let (entry, _) = fixture.register();
        let entered = Arc::new(Barrier::new(2));
        *entry.delivery_panic.lock().unwrap() = Some((entered.clone(), release.clone()));
        let registry = fixture.registry.clone();
        let get = tokio::spawn(async move {
            let _ = registry.get(&entry, 0).await;
        });
        entered.wait().await;
        pending.push(get);
    }
    let host = fixture.state.host.clone();
    assert_eq!(host.admission.snapshot().admitted_queries, 2);
    let cut = tokio::time::Instant::now();
    fixture.registry.finalize_at(cut).await;
    assert_eq!(tokio::time::Instant::now(), cut);
    assert_eq!(host.admission.snapshot().admitted_queries, 0);
    let work = std::mem::take(&mut *observer.0.lock().unwrap());
    assert_eq!(work.len(), 2);
    assert_ne!(work[0].0.query_id, work[1].0.query_id);
    // The registry can close again while only detached jobs remain.
    fixture.registry.finalize_at(cut).await;
    assert!(observer.0.lock().unwrap().is_empty());
    release.wait().await;
    for (_, exit) in work {
        assert!(exit.await.is_ok());
    }
    for job in pending {
        job.await.unwrap();
    }
    assert_eq!(fixture.state.terminal_drops.load(Ordering::Acquire), 2);
}

// Pause time at the registry boundary to observe the outstanding reader before unmount.
#[tokio::test(start_paused = true)]
async fn drain_returns_the_original_error_to_a_long_poll_before_unmounting() {
    let fixture = Fixture::configured(
        false,
        false,
        OutputMode::FailureWithEffect(
            QueryFailureReason::ResultProtocol,
            StatementExternalEffectDisposition::KnownCommitted,
        ),
        Duration::from_secs(120),
        None,
    );
    let (entry, _) = fixture.register();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    *entry.delivery_panic.lock().unwrap() = Some((entered.clone(), release.clone()));
    let registry = fixture.registry.clone();
    let original = entry.clone();
    let first_get = tokio::spawn(async move { get(&registry, &original, 0).await });
    entered.wait().await;
    assert_eq!(entry.waiting_gets(), 1);
    fixture.registry.begin_drain();
    let decision = entry.registration().decision().unwrap();
    assert!(decision.protocol_fail(fixture.captured().selected_error.unwrap()));
    let cut = tokio::time::Instant::now();
    fixture.registry.drain_readers(cut).await;
    assert_eq!(tokio::time::Instant::now(), cut);
    assert_eq!(entry.waiting_gets(), 0);
    assert!(decision.is_frozen());
    let terminal = first_get.await.unwrap();
    let wire = json(&terminal);
    assert!(
        wire["error"]["message"]
            .as_str()
            .unwrap()
            .contains("KnownCommitted"),
        "{wire}"
    );
    release.wait().await;
    fixture.wait_for_terminal_drop().await;
    fixture.registry.finalize().await;
}

#[tokio::test]
async fn declared_submission_moves_selection_inputs_once_without_an_authenticated_user() {
    use crate::routes::tests::{ObserveSubmissionFactory, submission_registry};

    let observer = Arc::new(ObserveSubmissionFactory::default());
    let registry = submission_registry(observer.clone());
    let mut headers = HeaderMap::new();
    headers.insert("x-trino-source", HeaderValue::from_static("cli"));
    headers.insert("x-trino-client-tags", HeaderValue::from_static("B,A,B"));
    headers.insert(
        "x-trino-resource-estimate",
        HeaderValue::from_static("CPU_TIME=2s"),
    );
    let request = ParsedStatementRequest::parse(&headers, "SELECT 1".into(), "declared").unwrap();
    let original = request.identity();
    let submitted = registry.register(request, "http://localhost:8080".into());
    let page = json(&submitted);
    let mut parts = page["nextUri"].as_str().unwrap().rsplit('/');
    assert_eq!(parts.next(), Some("0"));
    let slug = parts.next().unwrap();
    let id = parts.next().unwrap();
    let entry = registry.lookup(id, slug, 0).unwrap();
    assert!(entry.request.lock().unwrap().is_some());
    let first = get(&registry, &entry, 0).await;
    assert!(entry.request.lock().unwrap().is_none());
    let captured = observer.take();
    assert!(Arc::ptr_eq(&original, &captured.identity));
    assert_eq!(captured.identity.user().as_ref(), "declared");
    assert!(captured.inputs.authenticated_user.is_none());
    assert_eq!(captured.inputs.source.as_deref(), Some("cli"));
    assert_eq!(
        captured.inputs.client_tags.into_iter().collect::<Vec<_>>(),
        ["B", "A"]
    );
    assert_eq!(captured.inputs.estimates.cpu_millis, Some(2_000));
    assert!(captured.inputs.estimates.execution_millis.is_none());
    assert!(captured.inputs.estimates.peak_bytes.is_none());
    let replay = get(&registry, &entry, 0).await;
    assert_eq!(bytes(&first), bytes(&replay));
    registry.finalize().await;
}

#[tokio::test(start_paused = true)]
async fn waiting_page_survives_grant_until_claim_and_replays_its_own_clock() {
    use novarocks_query_admission::StatementScheduling;
    use tokio::time::{Instant, advance};

    let fixture = Fixture::configured_with_history(
        true,
        false,
        OutputMode::Rows,
        Duration::from_secs(60),
        None,
        ClientQueryHistoryConfig::default(),
        1,
    );
    let holder = fixture.state.host.statement(None);
    holder
        .submit(
            StatementScheduling::for_default_group(),
            None,
            novarocks_query::statement_usage::StatementUsageWriter::new().reader(),
        )
        .unwrap()
        .await
        .unwrap();
    let (entry, _) = fixture.register();
    advance(Duration::from_secs(2)).await;
    let waiting = get(&fixture.registry, &entry, 0).await;
    let first = json(&waiting);
    assert_eq!(first["stats"]["state"], "QUEUED");
    assert_eq!(first["stats"]["queued"], true);
    assert!(first.get("data").is_none());
    let submission = entry
        .registration()
        .admission()
        .unwrap()
        .admission
        .queued_at()
        .unwrap();
    // Transfer the place synchronously, then read the same page projection
    // before the woken statement can poll its claim.
    assert!(holder.settle());
    let now = Instant::now();
    let granted = super::timed_envelope(
        &entry,
        Some(1),
        entry.registration().state().as_str(),
        None,
        None,
        now.into_std(),
    );
    let stats = serde_json::to_value(granted.stats).unwrap();
    assert_eq!(stats["state"], "QUEUED");
    assert_eq!(stats["queued"], true);
    assert_eq!(
        stats["queuedTimeMillis"],
        now.duration_since(submission).as_millis() as u64
    );
    fixture.started().await;
    let claimed = entry
        .registration()
        .admission()
        .unwrap()
        .admission
        .snapshot();
    let dispatch = claimed.claimed_at().unwrap().duration_since(submission);
    assert!(dispatch >= Duration::from_secs(1));
    let replay = get(&fixture.registry, &entry, 0).await;
    assert_eq!(bytes(&replay), bytes(&waiting));
    let running = get(&fixture.registry, &entry, next(&waiting)).await;
    let stats = &json(&running)["stats"];
    assert_eq!(stats["state"], "RUNNING");
    assert_eq!(stats["queued"], false);
    assert_eq!(stats["queuedTimeMillis"], dispatch.as_millis() as u64);
    fixture.release_execute();
    let data = get(&fixture.registry, &entry, next(&running)).await;
    let terminal = get(&fixture.registry, &entry, next(&data)).await;
    assert_eq!(
        json(&terminal)["stats"]["queuedTimeMillis"],
        stats["queuedTimeMillis"]
    );
    drop((replay, waiting, running, data, terminal));
    fixture.assert_released().await;
    fixture.registry.finalize().await;
}
