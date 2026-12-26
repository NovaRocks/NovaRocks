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
    envelope::PageUris,
    error_mapping::TrinoQueryError,
    json_bytes::BoundedJsonBytes,
    paging::{PAGE_ENVELOPE_RESERVE_BYTES, PagePipeline},
    request::ParsedStatementRequest,
    settlement::{Disposition, Settlement},
};
use axum::http::{HeaderMap, StatusCode};
use bytes::Bytes;
use novarocks_query::{
    query_control::{ClientQueryRegistration, ClientQueryText},
    session_effects::SessionEffects,
};
use novarocks_workload_control::{ResultReplayUsage, ResultWindowAlias};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::{Notify, watch};

pub(crate) struct QueryResultsResponse {
    pub(crate) chunks: Vec<Bytes>,
    pub(crate) headers: HeaderMap,
    pub(crate) status: StatusCode,
    // A response body may outlive acknowledgement and must retain the original window.
    pub(crate) _window: Option<ResultWindowAlias>,
    pub(crate) wire: Option<novarocks_workload_control::ResponseBytes>,
}
pub(crate) struct StreamProgress {
    pub(crate) decision: Arc<novarocks_query::cancellation::StatementDecision>,
    pub(crate) seen_end: bool,
    pub(crate) finished: bool,
}

#[derive(Default)]
pub(crate) struct Production {
    pub(crate) closed: bool,
    pub(crate) delivering: bool,
    pub(crate) stream: Option<StreamProgress>,
    pub(crate) pipeline: Option<PagePipeline>,
    pub(crate) columns: Option<Bytes>,
    pub(crate) outcome: Option<Outcome>,
    pub(crate) retained: bool,
    pub(crate) admission: Option<novarocks_query::session::StatementAdmission>,
    // Selected domain fact becomes visible only on its original data page.
    pub(crate) selected_count: Option<u64>,
    pub(crate) update_count: Option<u64>,
}
impl Production {
    pub(crate) fn stream_failed(&self) -> bool {
        self.stream
            .as_ref()
            .is_some_and(|stream| stream.decision.first().is_some())
    }

    pub(crate) fn producing(&self) -> bool {
        self.outcome.is_none() || self.stream.as_ref().is_some_and(|stream| !stream.finished)
    }

    // Streaming settlement is installed before schema delivery. Only a completed
    // End and the last published page permit success. Failure needs neither.
    pub(crate) fn terminal_ready(&self) -> bool {
        let Some(outcome) = &self.outcome else {
            return false;
        };
        let consumed = !self.pipeline.as_ref().is_some_and(PagePipeline::has_rows);
        if let Some(stream) = &self.stream {
            return stream.decision.first().is_some() || (stream.finished && consumed);
        }
        outcome.error.is_some()
            || consumed
            || outcome
                .settlement
                .as_ref()
                .is_some_and(|s| s.owner.cancellation_reason().is_some())
    }

    pub(crate) fn take_terminal(
        &mut self,
    ) -> Option<(Option<Bytes>, Outcome, Option<PagePipeline>)> {
        if !self.terminal_ready() {
            return None;
        }
        let mut outcome = self.outcome.take().expect("original terminal outcome");
        self.closed = true;
        let pipeline = self.pipeline.take();
        if let Some(pipeline) = &pipeline {
            outcome.replay_usage = Some(pipeline.window.replay_usage());
        }
        self.retained = false;
        Some((self.columns.take(), outcome, pipeline))
    }
}

pub(crate) struct Outcome {
    pub(crate) settlement: Option<Settlement>,
    /// Count immutable response data even after statement settlement.
    pub(crate) replay_usage: Option<ResultReplayUsage>,
    pub(crate) error: Option<TrinoQueryError>,
    pub(crate) disposition: Disposition,
    pub(crate) effects: SessionEffects,
}
pub(crate) enum Phase {
    Expired,
    Registered,
    Executing,
    Finishing {
        token: u64,
    },
    Settled {
        token: u64,
        page: Arc<QueryResultsResponse>,
        abandoned: bool,
    },
}
/// Access is serialized with the original token and page state. Once the
/// client leaves, late completion cannot create a new delivery requirement.
#[derive(Default, PartialEq, Eq)]
pub(crate) enum FirstTerminal {
    #[default]
    Open,
    Pending,
    Done,
}

pub(crate) struct EntryState {
    pub(crate) first_terminal: FirstTerminal,
    pub(crate) cached_at: Option<Instant>,
    pub(crate) phase: Phase,
    pub(crate) next_token: u64,
    pub(crate) retained: Option<(u64, Arc<QueryResultsResponse>)>,
}
impl EntryState {
    pub(crate) fn offer_terminal(&mut self, entry: &QueryEntry) {
        if self.first_terminal == FirstTerminal::Open && matches!(self.phase, Phase::Executing) {
            self.first_terminal = FirstTerminal::Pending;
            entry.pending_terminals.send_modify(|count| *count += 1);
            #[cfg(test)]
            if let Some(hook) = entry.reader_test.terminal_offered.lock().unwrap().take() {
                hook();
            }
        }
    }

    pub(crate) fn end_terminal_wait(&mut self, entry: &QueryEntry) {
        if std::mem::replace(&mut self.first_terminal, FirstTerminal::Done)
            == FirstTerminal::Pending
        {
            entry.pending_terminals.send_modify(|count| *count -= 1);
        }
    }

    /// Publish under the request lock before testing the production frontier.
    pub(crate) fn publish_page(
        &mut self,
        production: &mut Production,
        next: u64,
        page: Arc<QueryResultsResponse>,
    ) {
        production.retained = true;
        self.retained = Some((self.next_token, page));
        self.next_token = next;
    }
}

pub(crate) struct RegisteredQueryRequest {
    pub(crate) request: ParsedStatementRequest,
    pub(crate) unclaimed: crate::observation::UnclaimedQueryObservation,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ReaderStop {
    pub(crate) deadline: Option<tokio::time::Instant>,
    pub(crate) stopping: bool,
}

pub(crate) struct QueryEntry {
    pub(crate) runtime: tokio::runtime::Handle,
    pub(crate) id: novarocks_query::session_control::ClientQueryId,
    pub(crate) uris: PageUris,
    pub(crate) request: Mutex<Option<RegisteredQueryRequest>>,
    pub(crate) registration: Option<ClientQueryRegistration>,
    // The full request moves to the driver. This alias alone survives until
    // the terminal protocol decision has attempted the history handoff.
    pub(crate) original_text: Mutex<Option<ClientQueryText>>,
    pub(crate) state: tokio::sync::Mutex<EntryState>,
    pub(crate) production: Mutex<Production>,
    // Bounded diagnostic knowledge from this original output; not an owner,
    // publication proof, result capacity, or second lifecycle authority.
    pub(crate) external_effect:
        Mutex<Option<novarocks_query::api::StatementExternalEffectDisposition>>,
    #[cfg(test)]
    pub(crate) reader_test: crate::registry::tests::stream::ReaderControl,
    #[cfg(test)]
    pub(crate) delivery_panic:
        Mutex<Option<(Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>)>>,
    pub(crate) progress: Arc<Notify>,
    pub(crate) touched: Mutex<Instant>,
    pub(crate) pending_terminals: watch::Sender<usize>,
    pub(crate) long_polls: std::sync::atomic::AtomicUsize,
    pub(crate) created: Instant,
    pub(crate) started: Mutex<Option<Instant>>,
    pub(crate) command: watch::Sender<Option<Disposition>>,
    pub(crate) reader_stop: Mutex<ReaderStop>,
    pub(crate) driver: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) finisher: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) terminal_envelope: Mutex<Option<BoundedJsonBytes>>,
    pub(crate) observation: crate::observation::TrinoProtocolObservation,
    pub(crate) requests: Notify,
    pub(crate) timer: Mutex<Option<tokio::task::JoinHandle<()>>>,
}
impl QueryEntry {
    pub(crate) fn registration(&self) -> &ClientQueryRegistration {
        self.registration
            .as_ref()
            .expect("a published URI has an original query registration")
    }

    /// Establish the fixed minimum response before the original settlement
    /// can win. The info URI backing already belongs to this registration.
    /// Optional stage bytes use a separate reservation.
    pub(crate) fn prepare_terminal_envelope(&self) {
        let mut envelope = self.terminal_envelope.lock().expect("terminal envelope");
        envelope.get_or_insert_with(|| {
            BoundedJsonBytes::new(PAGE_ENVELOPE_RESERVE_BYTES)
                .expect("the fixed terminal envelope can be prepared")
        });
    }

    pub(crate) fn take_terminal_envelope(&self) -> BoundedJsonBytes {
        self.terminal_envelope
            .lock()
            .expect("terminal envelope")
            .take()
            .expect("the fixed envelope was prepared before settlement")
    }

    pub(crate) fn retain_external_effect(
        &self,
        effect: Option<novarocks_query::api::StatementExternalEffectDisposition>,
    ) {
        let production = self.production.lock().expect("query pipeline");
        if production.closed {
            return;
        }
        let mut retained = self
            .external_effect
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        *retained =
            novarocks_query::api::StatementExternalEffectDisposition::combine(*retained, effect);
    }
    pub(crate) fn external_effect_disposition(
        &self,
    ) -> Option<novarocks_query::api::StatementExternalEffectDisposition> {
        *self
            .external_effect
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn touch(&self) {
        *self.touched.lock().expect("query request clock") = Instant::now();
        self.requests.notify_one();
    }
}
