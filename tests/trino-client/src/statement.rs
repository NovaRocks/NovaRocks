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

use crate::{
    ClientSession, Column, SessionEffects, StatementFailure, StatementResult, StatementTrace,
    StatementTraceState, TerminalStatementStats, TrinoError, decode_value,
    session::insert,
    trace::{TraceProgress, observation_monotonic_nanos},
};
use reqwest::{Method, Url, blocking::Client, header::HeaderMap};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub source: String,
}
#[derive(Clone)]
pub struct TrinoClient {
    client: Client,
    base: Url,
    config: ClientConfig,
    request_timeout_cap: Option<Duration>,
}
impl TrinoClient {
    pub fn new(config: ClientConfig) -> Result<Self, StatementFailure> {
        Self::with_request_timeout_cap(config, None)
    }

    /// Cap each complete HTTP request while retaining the caller's absolute deadline.
    /// This bounds a request, not a whole statement, session, or socket idle interval.
    pub fn new_with_request_timeout_cap(
        config: ClientConfig,
        cap: Duration,
    ) -> Result<Self, StatementFailure> {
        if cap.is_zero() {
            return Err(StatementFailure::protocol(
                "HTTP request timeout cap must be positive",
            ));
        }
        Self::with_request_timeout_cap(config, Some(cap))
    }

    fn with_request_timeout_cap(
        config: ClientConfig,
        request_timeout_cap: Option<Duration>,
    ) -> Result<Self, StatementFailure> {
        let mut base = Url::parse("http://localhost")
            .map_err(|e| StatementFailure::protocol(e.to_string()))?;
        base.set_host(Some(&config.host))
            .map_err(|e| StatementFailure::protocol(e.to_string()))?;
        base.set_port(Some(config.port))
            .map_err(|_| StatementFailure::protocol("invalid Trino port"))?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(transport)?;
        Ok(Self {
            client,
            base,
            config,
            request_timeout_cap,
        })
    }

    fn request_timeout(&self, deadline: Instant) -> Result<Duration, StatementFailure> {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or(StatementFailure::Deadline)?;
        Ok(self
            .request_timeout_cap
            .map_or(remaining, |cap| cap.min(remaining)))
    }

    pub fn submit(
        &self,
        session: &ClientSession,
        sql: &str,
        deadline: Instant,
    ) -> Result<PendingStatement, StatementFailure> {
        self.submit_observed(session, sql, deadline, |_| {})
    }
    pub fn submit_observed(
        &self,
        session: &ClientSession,
        sql: &str,
        deadline: Instant,
        observe: impl FnOnce(StatementTrace<'_>),
    ) -> Result<PendingStatement, StatementFailure> {
        let mut progress = TraceProgress::default();
        let result = self.submit_inner(session, sql, deadline, &mut progress);
        observe(progress.observation(
            if result.is_ok() {
                StatementTraceState::Submitted
            } else {
                StatementTraceState::Failed
            },
            result.as_ref().err(),
        ));
        result
    }
    fn submit_inner(
        &self,
        session: &ClientSession,
        sql: &str,
        deadline: Instant,
        progress: &mut TraceProgress,
    ) -> Result<PendingStatement, StatementFailure> {
        let mut headers = session.request_headers()?;
        insert(&mut headers, "x-trino-user", &self.config.user)?;
        insert(&mut headers, "x-trino-source", &self.config.source)?;
        insert(&mut headers, "accept-encoding", "identity")?;
        let uri = self
            .base
            .join("/v1/statement")
            .map_err(|e| StatementFailure::protocol(e.to_string()))?;
        let submitted_at = observation_monotonic_nanos();
        progress.submitted_monotonic_nanos = Some(submitted_at);
        let response = self.request(Method::POST, uri, &headers, Some(sql), deadline)?;
        // Prepared definitions belong to this POST's request snapshot. Later
        // GET and DELETE address the registered statement by its exact URI.
        headers.remove("x-trino-prepared-statement");
        let mut page = parse_page(&response.body)?;
        let detail = page.info_uri.take().map(|uri| StatementDetailHandle {
            request: Arc::new(DetailRequest {
                query_id: page.id.clone(),
                uri,
                client: self.clone(),
                headers: headers.clone(),
                deadline,
                submitted_at,
            }),
        });
        *progress = TraceProgress {
            query_id: Some(page.id.clone()),
            initial_continuation: page.next_uri.is_some(),
            pages: 1,
            update_type: page.update_type.clone(),
            update_count: page.update_count,
            detail,
            submitted_monotonic_nanos: Some(submitted_at),
            terminal_monotonic_nanos: page.next_uri.is_none().then(observation_monotonic_nanos),
        };
        if let Some(mut error) = page.error.take() {
            error.terminal_stats = page.take_terminal_stats().map(Box::new);
            return Err(StatementFailure::Trino(error));
        }
        let cancel = CancelHandle {
            client: self.clone(),
            headers: headers.clone(),
            next: Arc::new(Mutex::new(None)),
        };
        cancel.set_next(page.next_uri.as_deref())?;
        Ok(PendingStatement {
            query_id: page.id.clone(),
            initial_next_uri: page.next_uri.clone(),
            client: self.clone(),
            headers,
            initial: Some((page, response.headers)),
            progress: progress.clone(),
            cancel,
            deadline,
        })
    }
    pub fn execute(
        &self,
        session: &mut ClientSession,
        sql: &str,
        deadline: Instant,
    ) -> Result<StatementResult, StatementFailure> {
        let (result, effects) = self.submit(session, sql, deadline)?.run(deadline)?;
        session.apply(&effects);
        Ok(result)
    }
    fn continuation(&self, uri: &str) -> Result<Url, StatementFailure> {
        let target = Url::parse(uri)
            .map_err(|e| StatementFailure::protocol(format!("invalid continuation URI: {e}")))?;
        if target.scheme() != self.base.scheme()
            || target.host_str() != self.base.host_str()
            || target.port_or_known_default() != self.base.port_or_known_default()
            || !target.username().is_empty()
            || target.password().is_some()
            || target.fragment().is_some()
        {
            return Err(StatementFailure::protocol(
                "refused foreign continuation URI",
            ));
        }
        Ok(target)
    }
    fn request(
        &self,
        method: Method,
        uri: Url,
        headers: &HeaderMap,
        sql: Option<&str>,
        deadline: Instant,
    ) -> Result<Response, StatementFailure> {
        let timeout = self.request_timeout(deadline)?;
        let mut request = self
            .client
            .request(method, uri)
            .headers(headers.clone())
            .timeout(timeout);
        if let Some(sql) = sql {
            request = request.body(sql.to_owned());
        }
        let response = request.send().map_err(|e| request_error(e, deadline))?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = response
            .bytes()
            .map_err(|e| request_error(e, deadline))?
            .to_vec();
        if status != 200 {
            return Err(StatementFailure::Http {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(Response { headers, body })
    }
}
fn transport(error: reqwest::Error) -> StatementFailure {
    StatementFailure::Transport(error.to_string())
}
fn request_error(error: reqwest::Error, deadline: Instant) -> StatementFailure {
    if error.is_timeout() || Instant::now() >= deadline {
        StatementFailure::Deadline
    } else {
        transport(error.without_url())
    }
}
struct Response {
    headers: HeaderMap,
    body: Vec<u8>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    id: String,
    info_uri: Option<String>,
    next_uri: Option<String>,
    columns: Option<Vec<Column>>,
    data: Option<Vec<Vec<Box<RawValue>>>>,
    error: Option<TrinoError>,
    update_type: Option<String>,
    update_count: Option<u64>,
    #[serde(default, deserialize_with = "present_raw_value")]
    stats: Option<Box<RawValue>>,
}

impl Page {
    fn take_terminal_stats(&mut self) -> Option<TerminalStatementStats> {
        self.next_uri.is_none().then(|| TerminalStatementStats {
            query_id: self.id.clone(),
            raw_stats: self.stats.take(),
        })
    }
}

fn present_raw_value<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<RawValue>>, D::Error> {
    Box::<RawValue>::deserialize(deserializer).map(Some)
}

fn parse_page(bytes: &[u8]) -> Result<Page, StatementFailure> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    // A nested Trino type signature uses several JSON containers per SQL level.
    deserializer.disable_recursion_limit();
    let mut page = Page::deserialize(&mut deserializer)?;
    deserializer.end()?;
    if page.next_uri.is_some() {
        page.stats = None;
    }
    Ok(page)
}

/// The statement is registered but not yet executed by NovaRocks. The caller
/// may arm observations using query_id before run sends the first GET.
pub struct PendingStatement {
    pub query_id: String,
    pub initial_next_uri: Option<String>,
    client: TrinoClient,
    headers: HeaderMap,
    initial: Option<(Page, HeaderMap)>,
    progress: TraceProgress,
    cancel: CancelHandle,
    deadline: Instant,
}
impl PendingStatement {
    /// Returns only the protocol facts already received during submission.
    pub fn submission_observation(&self) -> StatementTrace<'_> {
        self.progress
            .observation(StatementTraceState::Submitted, None)
    }
    pub fn cancel_handle(&self) -> CancelHandle {
        self.cancel.clone()
    }
    pub fn run(
        self,
        deadline: Instant,
    ) -> Result<(StatementResult, SessionEffects), StatementFailure> {
        self.run_observed(deadline, |_| {})
    }
    pub fn run_observed(
        self,
        deadline: Instant,
        observe: impl FnOnce(StatementTrace<'_>),
    ) -> Result<(StatementResult, SessionEffects), StatementFailure> {
        self.run_with_page_observer(deadline, |_, _| {}, observe)
    }

    /// A slow reader may pause before a continuation, after normal page
    /// validation. It retains the same cancellation handle and deadline.
    pub fn run_with_page_observer(
        mut self,
        deadline: Instant,
        mut before_get: impl FnMut(usize, usize),
        observe: impl FnOnce(StatementTrace<'_>),
    ) -> Result<(StatementResult, SessionEffects), StatementFailure> {
        let deadline = deadline.min(self.deadline);
        let result = self.run_inner(deadline, &mut before_get);
        match &result {
            Err(StatementFailure::Deadline) => {
                // The original request deadline has expired. A bounded cancellation
                // request is best effort and never extends the statement's verdict.
                let _ = self.cancel.delete(Instant::now() + Duration::from_secs(1));
            }
            Err(StatementFailure::UnsupportedSessionHeader(_) | StatementFailure::Protocol(_)) => {
                // A local refusal is not server completion. Retire the known
                // continuation while preserving the original error and deadline.
                let _ = self.cancel.delete(deadline);
            }
            _ => {}
        }
        observe(self.progress.observation(
            if result.is_ok() {
                StatementTraceState::Finished
            } else {
                StatementTraceState::Failed
            },
            result.as_ref().err(),
        ));
        result
    }
    fn run_inner(
        &mut self,
        deadline: Instant,
        before_get: &mut impl FnMut(usize, usize),
    ) -> Result<(StatementResult, SessionEffects), StatementFailure> {
        let mut effects = SessionEffects::default();
        let mut columns: Option<Vec<Column>> = None;
        let mut rows = Vec::new();
        let mut pages = 0;
        let mut update_type = None;
        let mut update_count = None;
        let (mut page, mut headers) = self
            .initial
            .take()
            .ok_or_else(|| StatementFailure::protocol("statement already consumed"))?;
        loop {
            if Instant::now() >= deadline {
                return Err(StatementFailure::Deadline);
            }
            if page.id != self.query_id {
                return Err(StatementFailure::protocol(
                    "query identity changed between pages",
                ));
            }
            // Publish only a validated continuation before interpreting local
            // state. A decode/header refusal can then cancel this exact query;
            // a foreign URI leaves the previous known local URI in custody.
            self.cancel.set_next(page.next_uri.as_deref())?;
            if page.next_uri.is_none() {
                self.progress
                    .terminal_monotonic_nanos
                    .get_or_insert_with(observation_monotonic_nanos);
            }
            effects.absorb(&headers)?;
            let terminal_stats = page.take_terminal_stats();
            pages += 1;
            if let Some(new) = page.columns {
                for col in &new {
                    col.type_signature.validate()?;
                }
                if columns.as_ref().is_some_and(|old| old != &new) {
                    return Err(StatementFailure::protocol(
                        "columns changed between Trino pages",
                    ));
                }
                columns = Some(new);
            }
            if let Some(data) = page.data.filter(|data| !data.is_empty()) {
                let cols = columns.as_ref().ok_or_else(|| {
                    StatementFailure::protocol("Trino data arrived before columns")
                })?;
                for row in data {
                    if row.len() != cols.len() {
                        return Err(StatementFailure::protocol(
                            "Trino data width differs from columns",
                        ));
                    }
                    rows.push(
                        row.iter()
                            .zip(cols)
                            .map(|(cell, col)| decode_value(&col.type_signature, cell))
                            .collect::<Result<_, _>>()?,
                    );
                }
            }
            if let Some(mut error) = page.error {
                error.terminal_stats = terminal_stats.map(Box::new);
                return Err(StatementFailure::Trino(error));
            }
            if let Some(count) = page.update_count {
                if update_count.is_some_and(|previous| previous != count) {
                    return Err(StatementFailure::protocol(
                        "updateCount changed between Trino pages",
                    ));
                }
                update_count = Some(count);
            }
            if let Some(update) = page.update_type {
                update_type = Some(update);
            }
            let Some(next) = page.next_uri else {
                return Ok((
                    StatementResult {
                        columns: columns.unwrap_or_default(),
                        rows,
                        query_id: self.query_id.clone(),
                        pages,
                        update_type,
                        update_count,
                        terminal_stats,
                    },
                    effects,
                ));
            };
            let target = self.client.continuation(&next)?;
            before_get(pages, rows.len());
            let response =
                self.client
                    .request(Method::GET, target, &self.headers, None, deadline)?;
            page = parse_page(&response.body)?;
            self.progress.pages += 1;
            if page.update_type.is_some() {
                self.progress.update_type = page.update_type.clone();
            }
            if page.update_count.is_some() {
                self.progress.update_count = page.update_count;
            }
            headers = response.headers;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementDetailView {
    Full,
    Pruned,
}

struct DetailRequest {
    query_id: String,
    uri: String,
    client: TrinoClient,
    headers: HeaderMap,
    deadline: Instant,
    submitted_at: u64,
}

/// Read-only lookup authority minted by the original POST. It retains the
/// submitting FE and request headers even if the mutable session changes.
#[derive(Clone)]
pub struct StatementDetailHandle {
    request: Arc<DetailRequest>,
}

impl std::fmt::Debug for StatementDetailHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementDetailHandle")
            .field("query_id", &self.query_id())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum StatementDetailFailure {
    Request(StatementFailure),
    InvalidResponse { reason: String, body: Vec<u8> },
}

impl StatementDetailHandle {
    pub fn query_id(&self) -> &str {
        &self.request.query_id
    }

    /// The link of the original response, which can open a browser page.
    pub fn info_uri(&self) -> &str {
        &self.request.uri
    }

    pub fn submitted_at(&self) -> u64 {
        self.request.submitted_at
    }

    pub fn deadline(&self) -> Instant {
        self.request.deadline
    }

    /// Fetch the native details from the submitting coordinator. The link must
    /// name the original query there, but a browser page is never requested.
    /// No redirect is followed. A successful response has the original id.
    pub fn get(
        &self,
        view: StatementDetailView,
        deadline: Instant,
    ) -> Result<Vec<u8>, StatementDetailFailure> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Identity {
            query_id: String,
        }
        let client = &self.request.client;
        let mut uri = client.base.clone();
        uri.set_path(&format!("/v1/query/{}", self.query_id()));
        let mut page = client.base.clone();
        page.set_path("/ui");
        page.set_fragment(Some(&format!("/queries/{}", self.query_id())));
        let link = Url::parse(&self.request.uri).ok();
        if link != Some(uri.clone()) && link != Some(page) {
            return Err(StatementDetailFailure::Request(StatementFailure::protocol(
                "Trino infoUri does not identify the original query",
            )));
        }
        if view == StatementDetailView::Pruned {
            uri.query_pairs_mut().append_pair("pruned", "true");
        }
        let response = self
            .request
            .client
            .request(
                Method::GET,
                uri,
                &self.request.headers,
                None,
                deadline.min(self.deadline()),
            )
            .map_err(StatementDetailFailure::Request)?;
        let reason = match serde_json::from_slice::<Identity>(&response.body) {
            Ok(identity) if identity.query_id == self.query_id() => return Ok(response.body),
            Ok(identity) => format!(
                "Trino query detail identity changed to {:?}",
                identity.query_id
            ),
            Err(error) => format!("invalid Trino query detail identity: {error}"),
        };
        Err(StatementDetailFailure::InvalidResponse {
            reason,
            body: response.body,
        })
    }
}

#[derive(Clone)]
pub struct CancelHandle {
    client: TrinoClient,
    headers: HeaderMap,
    next: Arc<Mutex<Option<Url>>>,
}
impl CancelHandle {
    fn set_next(&self, uri: Option<&str>) -> Result<(), StatementFailure> {
        let next = uri.map(|u| self.client.continuation(u)).transpose()?;
        *self
            .next
            .lock()
            .map_err(|_| StatementFailure::protocol("Trino cancel state poisoned"))? = next;
        Ok(())
    }
    /// Cancel the current continuation. Clones may be used on another thread.
    pub fn delete(&self, deadline: Instant) -> Result<(), StatementFailure> {
        let uri = self
            .next
            .lock()
            .map_err(|_| StatementFailure::protocol("Trino cancel state poisoned"))?
            .clone();
        let Some(uri) = uri else {
            return Ok(());
        };
        let timeout = self.client.request_timeout(deadline)?;
        let response = self
            .client
            .client
            .delete(uri)
            .headers(self.headers.clone())
            .timeout(timeout)
            .send()
            .map_err(|e| request_error(e, deadline))?;
        let status = response.status().as_u16();
        let body = response.bytes().map_err(|e| request_error(e, deadline))?;
        if !matches!(status, 200 | 204) {
            return Err(StatementFailure::Http {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }
        Ok(())
    }
}
