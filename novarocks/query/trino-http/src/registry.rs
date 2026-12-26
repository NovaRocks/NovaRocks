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

//! Design: docs/adr/ADR-0203-client-result-presentation-and-trino-paged-delivery.md
//! Request serialization decides protocol ownership; socket writes never settle statements.
use crate::{
    entry::{
        EntryState, Outcome, Phase, Production, QueryEntry, QueryResultsResponse,
        RegisteredQueryRequest,
    },
    envelope::{PageEnvelopeStorage, PageUris, encode_root_stage, envelope, page_chunks},
    error_mapping::{
        TrinoErrorSource, TrinoQueryError, query_error_for_query, query_error_for_query_with_effect,
    },
    json_bytes::BoundedJsonBytes,
    paging::DataPage,
    request::{ParsedStatementRequest, session_effect_headers},
    settlement::Disposition,
    update_type::update_type,
};
use axum::http::{HeaderMap, StatusCode};
use bytes::Bytes;
use futures::FutureExt;
use novarocks_query::{
    cancellation::QueryCancellationReason,
    query_control::{
        ClientQueryCancellation, ClientQueryConclusion, ClientQueryStart, ClientQueryTime,
        StatementExecutionSnapshot,
    },
    session::QuerySessionFactory,
    session_control::QueryControlService,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_workload_control::{ResultReplayUsage, ResultWindowAlias};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Notify, watch};

mod observer;

struct LongPoll<'a>(&'a QueryEntry);
impl Drop for LongPoll<'_> {
    fn drop(&mut self) {
        if self.0.long_polls.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.progress.notify_waiters();
            self.0.requests.notify_one();
        }
    }
}

pub(crate) struct TrinoQueryRegistry {
    runtime: tokio::runtime::Handle,
    entries: Mutex<HashMap<String, Arc<QueryEntry>>>,
    sessions: Arc<dyn QuerySessionFactory>,
    control: QueryControlService,
    pub(crate) draining: AtomicBool,
    pending_terminals: watch::Sender<usize>,
    timeout: Duration,

    pub(crate) observation: crate::observation::TrinoProtocolObservation,
}
impl TrinoQueryRegistry {
    pub(crate) fn new(
        runtime: tokio::runtime::Handle,
        sessions: Arc<dyn QuerySessionFactory>,
        control: QueryControlService,
        timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            runtime,
            entries: Mutex::new(HashMap::new()),
            sessions,
            control,
            draining: AtomicBool::new(false),
            pending_terminals: watch::channel(0).0,
            timeout,

            observation: crate::observation::TrinoProtocolObservation::new()
                .expect("fixed protocol metric descriptors"),
        })
    }
    /// Identity refusal is a QueryResults response with no query lifecycle.
    pub(crate) fn denied(&self, base: &str) -> Arc<QueryResultsResponse> {
        let id = self.control.mint_client_query_id();
        let error = query_error_for_query(id.as_str(), TrinoErrorSource::ImpersonationDenied);
        let info = PageUris::info(base, id.as_str());
        let mut rejected = envelope(id.as_str(), &info, None, "FAILED", Some(&error), None);
        rejected
            .stats
            .apply_execution(&StatementExecutionSnapshot::no_work());
        Arc::new(QueryResultsResponse {
            wire: None,
            chunks: page_chunks(rejected, None, None, None, PageEnvelopeStorage::Control),
            headers: HeaderMap::new(),
            status: StatusCode::OK,
            _window: None,
        })
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        request: ParsedStatementRequest,
        base: String,
    ) -> Arc<QueryResultsResponse> {
        let id = self.control.mint_client_query_id();
        let uris = PageUris::new(&base, id.as_str());
        let (command, _) = watch::channel(None);
        let mut entries = self.entries.lock().expect("query registry");
        let (registration, rejection) = if self.draining.load(Ordering::Acquire) {
            (
                None,
                Some(query_error_for_query(
                    id.as_str(),
                    TrinoErrorSource::CoordinatorDraining,
                )),
            )
        } else if let Err(error) = self.sessions.check_client_registration() {
            (
                None,
                Some(query_error_for_query(
                    id.as_str(),
                    TrinoErrorSource::Service {
                        error: &error,
                        sql: "",
                    },
                )),
            )
        } else if entries.contains_key(id.as_str()) {
            (
                None,
                Some(registration_error(
                    id.as_str(),
                    "client query ID is already registered",
                )),
            )
        } else {
            match self.control.register_client_query(
                id.clone(),
                request.identity(),
                request.observation().source.as_deref().map(Arc::from),
                request.original_text(),
                ClientQueryTime::now(),
            ) {
                Ok(registration) => (Some(registration), None),
                Err(error) => (
                    None,
                    Some(registration_error(
                        id.as_str(),
                        &format!("register client query: {error:?}"),
                    )),
                ),
            }
        };
        if registration.is_some() {
            tracing::debug!(query_id = %id, observation = ?request.observation(), "Trino query registered");
        }
        let original_text = registration
            .as_ref()
            .and_then(|_| request.original_text().cloned());
        if let Some(text) = &original_text {
            self.observation.observe_original_text(text);
        }
        let request = registration.as_ref().map(|_| RegisteredQueryRequest {
            request,
            unclaimed: self.observation.unclaimed(),
        });
        let entry = Arc::new(QueryEntry {
            runtime: self.runtime.clone(),
            id,
            uris,
            request: Mutex::new(request),
            registration,
            original_text: Mutex::new(original_text),
            state: tokio::sync::Mutex::new(EntryState {
                first_terminal: Default::default(),
                cached_at: None,
                phase: Phase::Registered,
                next_token: 0,
                retained: None,
            }),
            production: Mutex::new(Production::default()),
            external_effect: Mutex::new(None),
            #[cfg(test)]
            reader_test: Default::default(),
            #[cfg(test)]
            delivery_panic: Mutex::new(None),
            progress: Arc::new(Notify::new()),
            touched: Mutex::new(Instant::now()),
            pending_terminals: self.pending_terminals.clone(),
            long_polls: Default::default(),
            created: Instant::now(),
            started: Mutex::new(None),
            command,
            reader_stop: Default::default(),
            driver: Mutex::new(None),
            finisher: Mutex::new(None),
            terminal_envelope: Mutex::new(None),
            observation: self.observation.clone(),
            requests: Notify::new(),
            timer: Mutex::new(None),
        });
        if let Some(error) = rejection {
            return terminal_error_page(&entry, error, None);
        }
        let page = ordinary_page(&entry, Some(0), "QUEUED", None, None, None, None, None);
        let registry = Arc::downgrade(self);
        let timer = self
            .runtime
            .spawn(observer::observe(registry, entry.clone()));
        *entry.timer.lock().expect("query timer") = Some(timer);
        entries.insert(entry.id.to_string(), Arc::clone(&entry));
        page
    }
    pub(crate) fn lookup(&self, id: &str, slug: &str, token: u64) -> Option<Arc<QueryEntry>> {
        let entry = self
            .entries
            .lock()
            .expect("query registry")
            .get(id)
            .cloned()?;
        if !entry.uris.matches(slug, token) {
            return None;
        }
        Some(entry)
    }

    pub(crate) fn control(&self) -> &QueryControlService {
        &self.control
    }

    fn client_activity(&self, entry: &QueryEntry) {
        entry.touch();
        self.control
            .touch_client_query(entry.registration(), ClientQueryTime::now());
    }

    pub(crate) async fn heartbeat(&self, entry: &QueryEntry, token: u64) -> bool {
        let state = entry.state.lock().await;
        if matches!(state.phase, Phase::Expired)
            || (token != state.next_token
                && state
                    .retained
                    .as_ref()
                    .is_none_or(|(last, _)| *last != token))
        {
            return false;
        }
        self.client_activity(entry);
        true
    }

    // Design: ADR-0406 (docs/adr/ADR-0406-settle-http-results-on-the-original-statement-and-drive-commands-independently.md)
    pub(crate) async fn get(
        self: &Arc<Self>,
        entry: &Arc<QueryEntry>,
        token: u64,
    ) -> Result<Arc<QueryResultsResponse>, StatusCode> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let mut long_poll = None;
        let mut received = || {
            long_poll.get_or_insert_with(|| {
                self.client_activity(entry);
                entry.long_polls.fetch_add(1, Ordering::AcqRel);
                LongPoll(entry)
            });
        };
        loop {
            let mut state = entry.state.lock().await;
            if matches!(state.phase, Phase::Expired) {
                return Err(StatusCode::NOT_FOUND);
            }
            reconcile(&self.control, entry, &mut state);
            if let Some((last, page)) = &state.retained {
                if token == *last {
                    received();
                    return Ok(Arc::clone(page));
                }
                if token < *last {
                    return Err(StatusCode::GONE);
                }
            }
            if let Phase::Finishing {
                token: terminal_token,
            } = state.phase
            {
                validate_terminal_token(terminal_token, token)?;
                received();
                state.retained.take();
                drop(state);
                return wait_for_terminal_page(entry).await;
            }
            if let Phase::Settled {
                token: terminal_token,
                page,
                abandoned,
            } = &state.phase
            {
                if token == *terminal_token || *abandoned {
                    received();
                    let page = Arc::clone(page);
                    state.end_terminal_wait(entry);
                    state.retained.take();
                    return Ok(page);
                }
                return validate_terminal_token(*terminal_token, token).map(|()| Arc::clone(page));
            }
            if token != state.next_token {
                return Err(StatusCode::NOT_FOUND);
            }
            received();
            // ACK changes logical retention. In-flight bodies keep their own original backing/window.
            state.retained.take();
            entry.production.lock().expect("query pipeline").retained = false;
            entry.progress.notify_waiters();
            if matches!(state.phase, Phase::Registered) {
                let claim = {
                    let _entries = self.entries.lock().expect("query registry");
                    (!self.draining.load(Ordering::Acquire)).then(|| {
                        self.control
                            .claim_client_query(entry.registration(), ClientQueryTime::now())
                    })
                };
                let Some(claim) = claim else {
                    let error = query_error_for_query(
                        entry.id.as_str(),
                        TrinoErrorSource::CoordinatorDraining,
                    );
                    return Ok(registered_terminal(&self.control, entry, &mut state, error));
                };
                let claim = match claim {
                    ClientQueryStart::Claimed(claim) => claim,
                    ClientQueryStart::Cancelled => {
                        let error = original_cancellation_error(&self.control, entry)
                            .unwrap_or_else(|| {
                                registration_error(
                                    entry.id.as_str(),
                                    "client query lost its original cancellation",
                                )
                            });
                        return Ok(registered_terminal(&self.control, entry, &mut state, error));
                    }
                    ClientQueryStart::Unavailable => {
                        let error = registration_error(
                            entry.id.as_str(),
                            "registered client query could not be claimed",
                        );
                        return Ok(registered_terminal(&self.control, entry, &mut state, error));
                    }
                };
                let RegisteredQueryRequest { request, unclaimed } = entry
                    .request
                    .lock()
                    .expect("registered request")
                    .take()
                    .expect("first GET owns the original request");
                drop(unclaimed);
                state.phase = Phase::Executing;
                entry.observation.start();
                *entry.started.lock().expect("query start clock") = Some(Instant::now());
                let task_entry = Arc::clone(entry);
                let sessions = Arc::clone(&self.sessions);
                let control = self.control.clone();
                let join = self.runtime.spawn(async move {
                    let guard_entry = Arc::clone(&task_entry);
                    if std::panic::AssertUnwindSafe(crate::driver::run(
                        task_entry, sessions, request, claim,
                    ))
                    .catch_unwind()
                    .await
                    .is_err()
                    {
                        tracing::error!(query_id = %guard_entry.id, "Trino query driver panicked");
                        crate::driver::publish_panic(&guard_entry);
                    }
                    // The producer has already published and notified the long poll
                    // before competing for its request lock. An interrupted GET
                    // therefore cannot suppress settlement or hold up a command.
                    if guard_entry
                        .production
                        .lock()
                        .expect("query pipeline")
                        .stream
                        .is_none()
                    {
                        reconcile_after_production(&control, &guard_entry).await;
                    }
                });
                *entry.driver.lock().expect("query driver") = Some(join);
                entry.requests.notify_one();
            }
            let progress = entry.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            let wait = {
                let production = entry.production.lock().expect("query pipeline");
                production.producing()
                    && !production.stream_failed()
                    && !production.pipeline.as_ref().is_some_and(|p| p.ready())
            };
            if wait && tokio::time::Instant::now() < deadline {
                // Release the request lock. Recheck the token and immutable
                // replay page on every wake, including concurrent DELETE.
                // Retain this original poll across the wake and reconciliation.
                // A wake alone does not mean its terminal page was obtained.
                drop(state);
                let _ = tokio::time::timeout_at(deadline, progress).await;
                continue;
            }
            let published = {
                let mut production = entry.production.lock().expect("query pipeline");
                if production.terminal_ready() {
                    None
                } else {
                    let next = token.checked_add(1).ok_or(StatusCode::NOT_FOUND)?;
                    let rows = production
                        .pipeline
                        .as_mut()
                        .and_then(|pipeline| pipeline.take_rows());
                    let count = if rows.is_some() {
                        production.selected_count.or(production.update_count)
                    } else {
                        production.update_count
                    };
                    let window = production.pipeline.as_ref().map(|p| p.window.clone());
                    let page = ordinary_page(
                        entry,
                        Some(next),
                        "RUNNING",
                        production.columns.as_ref(),
                        rows,
                        window,
                        production.admission.and_then(command_update_type),
                        count,
                    );
                    #[cfg(test)]
                    entry.reader_test.before_publication();
                    // The final original-decision read is the ordering point.
                    // From here through the cache and token update nothing yields.
                    if production.stream_failed() {
                        drop(production);
                        drop(page);
                        None
                    } else {
                        if count.is_some() {
                            production.selected_count = None;
                            production.update_count = count;
                        }
                        state.publish_page(&mut production, next, Arc::clone(&page));
                        Some(page)
                    }
                }
            };
            // The token and immutable page are now reachable together. Observe
            // the remaining rows only after that publication, never at ACK.
            reconcile(&self.control, entry, &mut state);
            if let Some(page) = published {
                return Ok(page);
            }
            drop(state);
            return wait_for_terminal_page(entry).await;
        }
    }
    pub(crate) async fn cancel(&self, entry: &Arc<QueryEntry>) -> bool {
        let mut state = entry.state.lock().await;
        if matches!(state.phase, Phase::Expired) {
            return false;
        }
        self.client_activity(entry);
        state.end_terminal_wait(entry);
        reconcile(&self.control, entry, &mut state);
        if matches!(state.phase, Phase::Registered | Phase::Executing) {
            cancel_locked(&self.control, entry, &mut state, Disposition::ClientCancel);
            drop(state);
            wait_for_cancellation(&self.control, entry).await;
            tracing::debug!(query_id = %entry.id, "Trino query canceled by DELETE");
        }
        true
    }

    pub(crate) async fn expire_query_history(&self) {
        if let Some(mut expiry) = self.control.subscribe_client_query_history() {
            loop {
                let deadline = *expiry.borrow_and_update();
                tokio::select! {
                    _ = async {
                        match deadline {
                            Some(deadline) => tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await,
                            None => std::future::pending().await,
                        }
                    } => {
                        self.control.evict_client_query_history(Instant::now());
                    }
                    changed = expiry.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                }
            }
        }
        std::future::pending().await
    }

    pub(crate) fn begin_drain(&self) {
        let _entries = self.entries.lock().expect("query registry");
        self.draining.store(true, Ordering::Release);
    }
    // Design: ADR-0414 (docs/adr/ADR-0414-separate-coordination-from-statements-and-worker-execution.md)
    /// Admission has closed. Observe both sides before inspecting either.
    /// Settlement makes the terminal visible before removing the claim.
    pub(crate) async fn wait_for_drain(&self) -> Result<(), String> {
        let mut business = self
            .control
            .subscribe_unsettled_clients()
            .map_err(|e| format!("observe unsettled statements: {e:?}"))?;
        let mut pending = self.pending_terminals.subscribe();
        loop {
            let active = *business.borrow_and_update();
            let waiting = *pending.borrow_and_update();
            if active == 0 && waiting == 0 {
                return Ok(());
            }
            tokio::select! {
                result = business.changed() => result,
                result = pending.changed() => result,
            }
            .map_err(|_| "statement drain observation closed".to_owned())?;
        }
    }

    /// Cancellation is already decided on the original roots. Shorten every
    /// wait before waiting for any reader. Only in-flight requests can delay
    /// unmounting the router, never an absent client's next GET.
    pub(crate) async fn drain_readers(&self, cut: tokio::time::Instant) {
        let entries = self
            .entries
            .lock()
            .expect("query registry")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for entry in &entries {
            observer::shorten(entry, cut, false);
        }
        for entry in entries {
            loop {
                let progress = entry.progress.notified();
                tokio::pin!(progress);
                progress.as_mut().enable();
                // A sealed success may wait only for final statistics.
                // Its HTTP wait ends with the router, without changing the result.
                if entry.long_polls.load(Ordering::Acquire) == 0
                    || matches!(entry.state.lock().await.phase, Phase::Finishing { .. })
                {
                    break;
                }
                progress.await;
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn finalize(&self) {
        self.finalize_at(tokio::time::Instant::now()).await;
    }
    pub(crate) async fn finalize_at(&self, cut: tokio::time::Instant) {
        use futures::StreamExt;
        self.begin_drain();
        let entries = self
            .entries
            .lock()
            .expect("query registry")
            .drain()
            .map(|(_, entry)| entry)
            .collect::<Vec<_>>();
        futures::stream::iter(entries)
            .for_each_concurrent(None, |entry| async move {
                let abort_finisher = {
                    let mut state = entry.state.lock().await;
                    state.end_terminal_wait(&entry);
                    observer::shorten(&entry, cut, true);
                    reconcile(&self.control, &entry, &mut state);
                    if matches!(state.phase, Phase::Registered | Phase::Executing) {
                        cancel_locked(&self.control, &entry, &mut state, Disposition::Abandon);
                    }
                    let abort = matches!(state.phase, Phase::Finishing { .. });
                    state.retained.take();
                    if abort {
                        state.phase = Phase::Expired;
                        entry.progress.notify_waiters();
                    }
                    abort
                };
                wait_for_cancellation(&self.control, &entry).await;
                let finisher = entry.finisher.lock().expect("terminal finisher").take();
                if let Some(finisher) = finisher {
                    if abort_finisher {
                        finisher.abort();
                    }
                    let _ = finisher.await;
                }
                if abort_finisher {
                    // Drain has withdrawn the page. Release the original
                    // counter observers even when no terminal GET arrived.
                    entry.registration().release_execution_delivery();
                }
                let timer = entry.timer.lock().expect("query timer").take();
                if let Some(timer) = timer {
                    let _ = timer.await;
                }
            })
            .await;
    }
}
/// Delivery may be blocked in the protocol reader after the application
/// handed over its result. Never let a late append reopen a settled entry.
fn end_delivery(
    control: &QueryControlService,
    entry: &Arc<QueryEntry>,
    state: &mut EntryState,
    decision: &Arc<novarocks_query::cancellation::StatementDecision>,
) {
    if decision
        .cleanup_deadline()
        .is_none_or(|at| at > tokio::time::Instant::now())
    {
        return;
    }
    let pipeline = {
        let mut production = entry.production.lock().expect("query pipeline");
        if production.closed || !production.delivering || production.outcome.is_some() {
            return;
        }
        production.closed = true;
        production.retained = false;
        production.columns.take();
        production.pipeline.take()
    };
    let replay = pipeline.as_ref().map(|pipe| pipe.window.replay_usage());
    let _ = control.cut_statement(decision, None);
    let facts = decision.facts();
    if let Some(effect) = facts.disposition {
        *entry
            .external_effect
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(effect);
    }
    let reason = decision.terminal_error();
    let error = query_error_for_query_with_effect(
        entry.id.as_str(),
        TrinoErrorSource::Service {
            error: &reason,
            sql: "",
        },
        entry.external_effect_disposition(),
    );
    state.offer_terminal(entry);
    let (error, disposition) = settle_client_result(control, entry, Some(error), Disposition::Fail);
    let error = error.expect("delivery deadline requires a failure");
    let abandoned = disposition == Disposition::Abandon;
    entry.prepare_terminal_envelope();
    let page = terminal_error_page(entry, error, replay);
    entry.observation.settle(true, disposition);
    install_terminal(entry, state, state.next_token, page, abandoned);
    entry.progress.notify_waiters();
    drop(pipeline);
}

async fn wait_for_cancellation(control: &QueryControlService, entry: &Arc<QueryEntry>) {
    loop {
        let progress = entry.progress.notified();
        tokio::pin!(progress);
        progress.as_mut().enable();
        {
            let mut state = entry.state.lock().await;
            reconcile(control, entry, &mut state);
            if !matches!(state.phase, Phase::Executing) {
                return;
            }
        }
        progress.await;
    }
}

async fn reconcile_after_production(control: &QueryControlService, entry: &Arc<QueryEntry>) {
    loop {
        let progress = entry.progress.notified();
        tokio::pin!(progress);
        progress.as_mut().enable();
        let stop = {
            let mut state = entry.state.lock().await;
            reconcile(control, entry, &mut state);
            if !matches!(state.phase, Phase::Executing) {
                return;
            }
            let production = entry.production.lock().expect("query pipeline");
            production
                .outcome
                .as_ref()
                .and_then(|outcome| outcome.settlement.as_ref())
                .and_then(|settlement| settlement.owner.cancellation_view())
        };
        // End arrived before the last page. GET can publish and settle it,
        // but a deadline or original cancellation must also make progress.
        let Some(stop) = stop else {
            return;
        };
        tokio::select! {
            () = &mut progress => {}
            _ = stop.cancelled() => {}
        }
    }
}

// Design: ADR-0335 (docs/adr/ADR-0335-admit-statements-once-and-release-on-consumption.md)
fn reconcile(control: &QueryControlService, entry: &Arc<QueryEntry>, state: &mut EntryState) {
    if !matches!(state.phase, Phase::Executing) {
        return;
    }
    let mut production = entry.production.lock().expect("query pipeline");
    let requested = *entry.command.borrow();
    if let Some(requested) = requested
        && production.stream.is_none()
    {
        let ready = production.outcome.is_some();
        drop(production);
        if ready {
            cancel_locked(control, entry, state, requested);
        }
        return;
    }
    let Some((columns, mut outcome, pipeline)) = production.take_terminal() else {
        return;
    };
    let stream = production
        .stream
        .as_ref()
        .map(|stream| stream.decision.clone());
    drop(production);
    drop(pipeline);
    if let Some(decision) = stream {
        // A failure racing with seal is resolved by the same cancellation cell.
        // A real delivery error already has its original wire projection.
        let delivery_error = outcome.error.is_some();
        if decision.first().is_none() {
            crate::driver::seal_outcome(entry, &mut outcome);
        }
        if let Some(first) = decision.first() {
            use novarocks_query::cancellation::StatementFailure;
            use novarocks_workload_control::CancellationReason;
            let client = match first.cause {
                StatementFailure::Cancellation(CancellationReason::ClientCancelRequested) => {
                    Some(Disposition::ClientCancel)
                }
                StatementFailure::Cancellation(CancellationReason::ClientDisconnected) => {
                    Some(Disposition::Abandon)
                }
                _ => None,
            };
            if let Some(client) = client {
                outcome.disposition = client;
                let reason = if client == Disposition::ClientCancel {
                    QueryCancellationReason::ClientCancelRequested
                } else {
                    QueryCancellationReason::ClientDisconnected
                };
                outcome.error = Some(protocol_cancellation_error(entry, reason));
                if requested == Some(client) {
                    state.retained.take();
                }
            } else if !delivery_error {
                outcome.error = Some(crate::driver::delivery_error(
                    entry,
                    &decision.terminal_error(),
                ));
                outcome.disposition = Disposition::Fail;
            }
        }
    } else {
        crate::driver::seal_outcome(entry, &mut outcome);
    }
    state.offer_terminal(entry);
    let delivery = settle_outcome(control, entry, columns, outcome);
    let token = state.next_token;
    let ready = if delivery.error.is_some() {
        Some(execution_snapshot(entry))
    } else {
        entry
            .registration()
            .finished_execution_snapshot()
            .now_or_never()
            .flatten()
    };
    if let Some(snapshot) = ready {
        let abandoned = delivery.error.as_ref().is_some_and(|error| {
            error.failure() == novarocks_query::query_control::ABANDONED_QUERY
        });
        let page = delivery.encode(entry, &snapshot);
        install_terminal(entry, state, token, page, abandoned);
    } else {
        state.phase = Phase::Finishing { token };
        entry.progress.notify_waiters();
        finish_success_page(&entry.runtime, entry, token, delivery);
    }
}

fn settle_outcome(
    control: &QueryControlService,
    entry: &QueryEntry,
    columns: Option<Bytes>,
    mut outcome: Outcome,
) -> TerminalPage {
    entry.prepare_terminal_envelope();
    let headers = if outcome.error.is_none() {
        session_effect_headers(&outcome.effects).unwrap_or_else(|error| {
            outcome.disposition = Disposition::Fail;
            let effect = outcome
                .settlement
                .as_ref()
                .and_then(|settlement| settlement.owner.external_effect_disposition());
            outcome.error = Some(crate::error_mapping::query_error_for_query_with_effect(
                entry.id.as_str(),
                TrinoErrorSource::Service {
                    error: &novarocks_query::session_error::QueryServiceError::new(
                        novarocks_query::session_error::QueryServiceErrorKind::Internal,
                        format!("invalid application session effect header: {error}"),
                    ),
                    sql: "",
                },
                effect,
            ));
            HeaderMap::new()
        })
    } else {
        HeaderMap::new()
    };
    if let Some(settlement) = outcome.settlement.take() {
        settlement.finish(outcome.disposition);
    }
    let (error, disposition) =
        settle_client_result(control, entry, outcome.error, outcome.disposition);
    entry.observation.settle(true, disposition);
    let production = entry.production.lock().expect("query pipeline");
    let update = if error.is_none() {
        production.admission.and_then(command_update_type)
    } else {
        None
    };
    let count = if error.is_none() {
        production.update_count
    } else {
        None
    };
    drop(production);
    let columns = if error.is_some() {
        None
    } else if columns.is_none() && update.is_some() {
        Some(Bytes::from_static(b"[]"))
    } else {
        columns
    };
    let headers = if error.is_some() {
        HeaderMap::new()
    } else {
        headers
    };
    TerminalPage {
        columns,
        error,
        headers,
        update,
        count,
        replay_usage: outcome.replay_usage,
        minimum: Some(entry.take_terminal_envelope()),
        settled_at: Instant::now(),
    }
}
fn cancel_locked(
    control: &QueryControlService,
    entry: &Arc<QueryEntry>,
    state: &mut EntryState,
    requested: Disposition,
) {
    entry.prepare_terminal_envelope();
    let reason = if requested == Disposition::ClientCancel {
        QueryCancellationReason::ClientCancelRequested
    } else {
        QueryCancellationReason::ClientDisconnected
    };
    if !control.request_unstarted_client_cancel(entry.registration(), reason.clone()) {
        let reason = if requested == Disposition::ClientCancel {
            novarocks_workload_control::CancellationReason::ClientCancelRequested
        } else {
            novarocks_workload_control::CancellationReason::ClientDisconnected
        };
        control.interrupt_client_statement(entry.registration(), reason);
    }
    entry.request.lock().expect("registered request").take();
    let executing = matches!(state.phase, Phase::Executing);
    let mut effective = requested;
    let mut selected_error = None;
    let mut replay_usage = None;
    if executing {
        entry.command.send_if_modified(|current| {
            if current.is_none() {
                *current = Some(requested);
                true
            } else {
                false
            }
        });
        entry.progress.notify_waiters();
        let outcome = {
            let mut production = entry.production.lock().expect("query pipeline");
            if production.stream.is_some() {
                drop(production);
                reconcile(control, entry, state);
                return;
            }
            if production.outcome.is_none() {
                return;
            }
            state.retained.take();
            production.retained = false;
            production.closed = true;
            production.outcome.take()
        };
        if let Some(mut outcome) = outcome {
            let mut production = entry.production.lock().expect("query pipeline");
            let pipeline = production.pipeline.take();
            replay_usage = outcome.replay_usage.take().or_else(|| {
                pipeline
                    .as_ref()
                    .map(|pipeline| pipeline.window.replay_usage())
            });
            production.columns.take();
            drop(production);
            drop(pipeline);
            if outcome.error.is_some() {
                // Keep the original typed failure or already reconciled command receipt.
                effective = outcome.disposition;
                selected_error = outcome.error.take();
                if let Some(settlement) = outcome.settlement.take() {
                    settlement.finish(effective);
                }
            } else if let Some(settlement) = outcome.settlement.take() {
                let effect = settlement.owner.external_effect_disposition();
                let (finish, reason) = settlement.finish(requested);
                let (disposition, error) = crate::driver::command_receipt(
                    entry.id.as_str(),
                    requested,
                    finish,
                    reason,
                    effect,
                );
                effective = disposition;
                selected_error = Some(error);
            }
        }
    }
    let error = selected_error.unwrap_or_else(|| protocol_cancellation_error(entry, reason));
    state.offer_terminal(entry);
    let (error, effective) = settle_client_result(control, entry, Some(error), effective);
    let error = error.expect("cancel settles as a failure");
    let page = terminal_error_page(entry, error, replay_usage);
    if executing {
        entry.observation.settle(true, effective);
    }
    let token = state.next_token;
    install_terminal(entry, state, token, page, effective == Disposition::Abandon);
}
fn registration_error(id: &str, message: &str) -> TrinoQueryError {
    query_error_for_query(
        id,
        TrinoErrorSource::Service {
            error: &QueryServiceError::new(QueryServiceErrorKind::Internal, message),
            sql: "",
        },
    )
}

fn protocol_cancellation_error(
    entry: &QueryEntry,
    reason: QueryCancellationReason,
) -> TrinoQueryError {
    query_error_for_query_with_effect(
        entry.id.as_str(),
        TrinoErrorSource::Cancellation {
            reason: &reason,
            message: if reason == QueryCancellationReason::ClientCancelRequested {
                "Query canceled by client"
            } else {
                "Query abandoned by client"
            },
        },
        entry.external_effect_disposition(),
    )
}

fn original_cancellation_error(
    control: &QueryControlService,
    entry: &QueryEntry,
) -> Option<TrinoQueryError> {
    match control.client_query_cancellation(entry.registration())? {
        ClientQueryCancellation::Management(receipt) => Some(query_error_for_query_with_effect(
            entry.id.as_str(),
            TrinoErrorSource::ManagementCancellation(&receipt),
            entry.external_effect_disposition(),
        )),
        ClientQueryCancellation::Protocol(reason) => {
            Some(protocol_cancellation_error(entry, reason))
        }
    }
}

fn settle_client_result(
    control: &QueryControlService,
    entry: &QueryEntry,
    original_error: Option<TrinoQueryError>,
    disposition: Disposition,
) -> (Option<TrinoQueryError>, Disposition) {
    use novarocks_query::cancellation::StatementFailure;
    use novarocks_query::query_control::{ABANDONED_QUERY, USER_CANCELED};
    use novarocks_workload_control::CancellationReason;

    // Settlement freezes the winning cause and releases the live registration's
    // strong reference. Keep it through classification, including late delivery.
    let decision = entry.registration().decision();
    // The execution layer can only report a generic interruption. The
    // original disconnect still owns its distinct protocol identity.
    let original_error = if original_error
        .as_ref()
        .is_some_and(|error| error.failure() == USER_CANCELED)
        && matches!(
            decision
                .as_ref()
                .and_then(|decision| decision.first())
                .map(|first| first.cause),
            Some(StatementFailure::Cancellation(
                CancellationReason::ClientDisconnected
            ))
        ) {
        Some(protocol_cancellation_error(
            entry,
            QueryCancellationReason::ClientDisconnected,
        ))
    } else {
        original_error
    };
    let proposed = original_error
        .as_ref()
        .map_or(ClientQueryConclusion::Finished, |error| {
            ClientQueryConclusion::Failed(error.failure())
        });
    let settled =
        control.settle_client_query(entry.registration(), proposed, ClientQueryTime::now());
    entry
        .original_text
        .lock()
        .expect("client query text custody")
        .take();
    let management = matches!(
        settled,
        Some(ClientQueryConclusion::ManagementCancellation(_))
    );
    let error = match settled {
        Some(ClientQueryConclusion::Finished) => None,
        Some(ClientQueryConclusion::Failed(identity))
            if original_error
                .as_ref()
                .is_some_and(|error| error.failure() == identity) =>
        {
            original_error
        }
        Some(ClientQueryConclusion::ManagementCancellation(receipt)) => {
            Some(query_error_for_query_with_effect(
                entry.id.as_str(),
                TrinoErrorSource::ManagementCancellation(&receipt),
                entry.external_effect_disposition(),
            ))
        }
        Some(ClientQueryConclusion::Failed(identity)) => {
            original_cancellation_error(control, entry)
                .filter(|error| error.failure() == identity)
                .or_else(|| {
                    Some(registration_error(
                        entry.id.as_str(),
                        "client query conclusion differs from its original protocol error",
                    ))
                })
        }
        None => Some(registration_error(
            entry.id.as_str(),
            "client query lost its original protocol registration",
        )),
    };
    if let Some(error) = &error {
        entry
            .registration()
            .retain_public_failure(error.failure(), &error.message);
    }
    // A management DELETE and a statement DELETE share the wire identity.
    // Only a winning protocol cancellation counts as a client cancellation.
    let disposition = match error.as_ref().map(TrinoQueryError::failure) {
        None => Disposition::Complete,
        Some(_) if management => Disposition::Cancelled,
        Some(ABANDONED_QUERY) => Disposition::Abandon,
        Some(USER_CANCELED) => {
            match decision
                .and_then(|decision| decision.first())
                .map(|first| first.cause)
            {
                Some(StatementFailure::Cancellation(CancellationReason::ClientCancelRequested)) => {
                    Disposition::ClientCancel
                }
                Some(_) => Disposition::Fail,
                None => disposition,
            }
        }
        Some(_) => Disposition::Fail,
    };
    (error, disposition)
}

fn registered_terminal(
    control: &QueryControlService,
    entry: &QueryEntry,
    state: &mut EntryState,
    error: TrinoQueryError,
) -> Arc<QueryResultsResponse> {
    entry.prepare_terminal_envelope();
    entry.request.lock().expect("registered request").take();
    let (error, disposition) = settle_client_result(control, entry, Some(error), Disposition::Fail);
    let error = error.expect("registered terminal failure");
    let abandoned = disposition == Disposition::Abandon;
    let page = terminal_error_page(entry, error, None);
    let token = state.next_token;
    install_terminal(entry, state, token, Arc::clone(&page), abandoned);
    page
}

fn timed_envelope<'a>(
    entry: &'a QueryEntry,
    next: Option<u64>,
    state: &'a str,
    error: Option<&'a crate::error_mapping::TrinoQueryError>,
    update: Option<&'a str>,
    now: Instant,
) -> crate::envelope::QueryResultsMetadata<'a> {
    let admission = entry.registration.as_ref().and_then(|r| r.admission());
    // Keep the protocol clock from POST to first GET. The group queue
    // duration is independent and available from the original query detail.
    let start = *entry.started.lock().expect("query start clock");
    let queued = start
        .unwrap_or(now)
        .saturating_duration_since(entry.created);
    let state = if state == "RUNNING"
        && admission.is_some_and(|a| a.queued_at().is_some() && a.dequeued_at().is_none())
    {
        "QUEUED"
    } else {
        state
    };
    let mut value = envelope(
        entry.id.as_str(),
        &entry.uris.info,
        next.map(|token| (&entry.uris, token)),
        state,
        error,
        update,
    );
    value.stats.elapsed_time_millis = now
        .duration_since(entry.created)
        .as_millis()
        .min(u64::MAX as u128) as u64;
    value.stats.queued_time_millis = queued.as_millis().min(u64::MAX as u128) as u64;
    value
}

fn execution_snapshot(entry: &QueryEntry) -> StatementExecutionSnapshot {
    entry
        .registration
        .as_ref()
        .map_or_else(StatementExecutionSnapshot::no_work, |registration| {
            registration.execution_snapshot()
        })
}

fn root_stage(
    entry: &QueryEntry,
    snapshot: &StatementExecutionSnapshot,
    replay: Option<&ResultReplayUsage>,
) -> Option<Bytes> {
    let graph = snapshot.output_stage.as_ref()?;
    let Some(budget) = replay else {
        tracing::debug!(query_id = %entry.id, "Trino stage tree has no original result window");
        return None;
    };
    match encode_root_stage(graph, budget) {
        Ok(bytes) => Some(bytes),
        Err(reason) => {
            tracing::debug!(query_id = %entry.id, ?reason, "Trino stage tree omitted");
            None
        }
    }
}

fn ordinary_page(
    entry: &QueryEntry,
    next: Option<u64>,
    state: &str,
    columns: Option<&Bytes>,
    data: Option<DataPage>,
    window: Option<ResultWindowAlias>,
    update: Option<&str>,
    count: Option<u64>,
) -> Arc<QueryResultsResponse> {
    let snapshot = execution_snapshot(entry);
    let mut envelope = timed_envelope(entry, next, state, None, update, Instant::now());
    envelope.stats.apply_execution(&snapshot);
    envelope.update_count = count;
    let replay = window.as_ref().map(ResultWindowAlias::replay_usage);
    let tree = root_stage(entry, &snapshot, replay.as_ref());
    // Status-only frames have no live result row or envelope backing in
    // the original window. Their optional stage tree owns its replay bytes.
    let window = window.filter(|_| data.is_some());
    let (rows, storage) = match data {
        Some(data) => (Some(data.rows), PageEnvelopeStorage::Data(data.envelope)),
        None => (None, PageEnvelopeStorage::Control),
    };
    let chunks = page_chunks(envelope, columns, rows, tree, storage);
    Arc::new(QueryResultsResponse {
        wire: replay.map(|usage| usage.page(chunks.iter().map(|chunk| chunk.len() as u64).sum())),
        chunks,
        headers: HeaderMap::new(),
        status: StatusCode::OK,
        _window: window,
    })
}

fn terminal_error_page(
    entry: &QueryEntry,
    error: TrinoQueryError,
    replay_usage: Option<ResultReplayUsage>,
) -> Arc<QueryResultsResponse> {
    TerminalPage {
        columns: None,
        error: Some(error),
        headers: HeaderMap::new(),
        update: None,
        count: None,
        replay_usage,
        minimum: entry
            .registration
            .as_ref()
            .map(|_| entry.take_terminal_envelope()),
        settled_at: Instant::now(),
    }
    .encode(entry, &execution_snapshot(entry))
}

struct TerminalPage {
    columns: Option<Bytes>,
    error: Option<TrinoQueryError>,
    headers: HeaderMap,
    update: Option<&'static str>,
    count: Option<u64>,
    replay_usage: Option<ResultReplayUsage>,
    minimum: Option<BoundedJsonBytes>,
    settled_at: Instant,
}

impl TerminalPage {
    fn encode(
        self,
        entry: &QueryEntry,
        snapshot: &StatementExecutionSnapshot,
    ) -> Arc<QueryResultsResponse> {
        let state = if self.error.is_some() {
            "FAILED"
        } else {
            "FINISHED"
        };
        let mut envelope = timed_envelope(
            entry,
            None,
            state,
            self.error.as_ref(),
            self.update,
            self.settled_at,
        );
        envelope.update_count = self.count;
        envelope.stats.apply_execution(snapshot);
        let tree = root_stage(entry, snapshot, self.replay_usage.as_ref());
        let storage = self
            .minimum
            .map_or(PageEnvelopeStorage::Control, PageEnvelopeStorage::Terminal);
        let chunks = page_chunks(envelope, self.columns.as_ref(), None, tree, storage);
        Arc::new(QueryResultsResponse {
            wire: self
                .replay_usage
                .map(|usage| usage.page(chunks.iter().map(|chunk| chunk.len() as u64).sum())),
            chunks,
            headers: self.headers,
            status: StatusCode::OK,
            _window: None,
        })
    }
}

fn validate_terminal_token(terminal: u64, requested: u64) -> Result<(), StatusCode> {
    match requested.cmp(&terminal) {
        std::cmp::Ordering::Equal => Ok(()),
        std::cmp::Ordering::Less => Err(StatusCode::GONE),
        std::cmp::Ordering::Greater => Err(StatusCode::NOT_FOUND),
    }
}

async fn wait_for_terminal_page(
    entry: &QueryEntry,
) -> Result<Arc<QueryResultsResponse>, StatusCode> {
    loop {
        let progress = entry.progress.notified();
        tokio::pin!(progress);
        progress.as_mut().enable();
        {
            let mut state = entry.state.lock().await;
            match &state.phase {
                Phase::Finishing { .. } => {}
                Phase::Settled { page, .. } => {
                    let page = Arc::clone(page);
                    state.end_terminal_wait(entry);
                    return Ok(page);
                }
                _ => return Err(StatusCode::NOT_FOUND),
            }
        }
        progress.await;
    }
}

fn finish_success_page(
    runtime: &tokio::runtime::Handle,
    entry: &Arc<QueryEntry>,
    token: u64,
    delivery: TerminalPage,
) {
    let query = Arc::clone(entry);
    let finish = runtime.spawn(async move {
        let snapshot = query
            .registration()
            .finished_execution_snapshot()
            .await
            .expect("terminal statistics wait starts after original success");
        let page = delivery.encode(&query, &snapshot);
        let mut state = query.state.lock().await;
        if matches!(state.phase, Phase::Finishing { token: pending } if pending == token) {
            // The cache lifetime is independent of the last client request.
            state.cached_at = Some(Instant::now());
            install_terminal(&query, &mut state, token, page, false);
        }
    });
    *entry.finisher.lock().expect("terminal finisher") = Some(finish);
}

fn install_terminal(
    entry: &QueryEntry,
    state: &mut EntryState,
    token: u64,
    page: Arc<QueryResultsResponse>,
    abandoned: bool,
) {
    state.phase = Phase::Settled {
        token,
        page,
        abandoned,
    };
    if let Some(registration) = entry.registration.as_ref() {
        registration.release_execution_delivery();
    }
    entry.progress.notify_waiters();
    entry.requests.notify_one();
}

fn command_update_type(
    admission: novarocks_query::session::StatementAdmission,
) -> Option<&'static str> {
    use novarocks_query::session::StatementOutputShape;
    use novarocks_query::statement_kind::StatementKind;
    match admission.shape {
        StatementOutputShape::Rows | StatementOutputShape::Empty => update_type(admission.kind),
        StatementOutputShape::ResultSet
            if matches!(
                admission.kind,
                StatementKind::AddFiles
                    | StatementKind::Optimize
                    | StatementKind::RewriteManifests
                    | StatementKind::ExpireSnapshots
                    | StatementKind::RemoveOrphanFiles
            ) =>
        {
            update_type(admission.kind)
        }
        StatementOutputShape::ResultSet | StatementOutputShape::UndeterminedCall => None,
    }
}

#[cfg(test)]
mod command_update_type_tests {
    use super::*;
    use novarocks_query::{
        session::{StatementAdmission, StatementOutputShape},
        statement_kind::StatementKind,
    };

    #[test]
    fn table_execute_metrics_keep_update_type_with_result_set() {
        for kind in [
            StatementKind::AddFiles,
            StatementKind::Optimize,
            StatementKind::RewriteManifests,
            StatementKind::ExpireSnapshots,
            StatementKind::RemoveOrphanFiles,
        ] {
            assert_eq!(
                command_update_type(StatementAdmission {
                    kind,
                    shape: StatementOutputShape::ResultSet
                }),
                Some("ALTER TABLE EXECUTE")
            );
        }
        assert_eq!(
            command_update_type(StatementAdmission {
                kind: StatementKind::CreateTable,
                shape: StatementOutputShape::ResultSet
            }),
            None
        );
    }
}

#[cfg(test)]
pub(crate) mod tests;
