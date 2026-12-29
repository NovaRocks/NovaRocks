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

//! Carrier-free root read boundary. Every decoded reply retains the complete
//! pre-admitted window; logical ACK and timeouts do not free it.

use novarocks_execution_types::{
    TaskIdentity,
    root_result::{
        RootReadDeferral, RootReadOutcome, RootReadRefusal, RootReadResponse, RootResultData,
        RootResultEnd, RootResultRead, RootResultReply,
    },
};
use novarocks_query_results::{ResultWindowAlias, ResultWindowClass};
use novarocks_result_types::{
    CheckedClientBody, ClientBodyHolder, ClientRowProfile, ClientRowStreamCursor, RootOutputKind,
    ValidatedClientBody,
};
use novarocks_statement_context::statement_error::StatementError;
use std::{future::Future, num::NonZeroU64, pin::Pin, sync::Arc};

use super::root_relay::RootRelayError;

/// RPC adapters implement the wire call, while the application retains
/// one exact read owner and serializes both fetch and optional ACK-only calls.
/// The physical guard follows the body/codec/connection until actual exit.
pub trait BoundedRootReadPort: Send + Sync + 'static {
    /// Only successful consumer receipts advance the original relay frontier.
    #[cfg(novarocks_dev_controls)]
    fn observe_delivery_receipt(&self, _root: TaskIdentity, _sequence: u64) {}

    /// A failure carries its recovery class and topology requirement exactly
    /// as the transport classified it.
    fn read(
        &self,
        request: RootResultRead,
        physical_guard: ResultWindowAlias,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<RetainedRootReply, super::RootResultFetchFailure>>
                + Send
                + 'static,
        >,
    >;
}

/// A bounded reply cannot expose an independently clonable Bytes backing.
/// Backend decoding transfers the response and its actual physical guard here;
/// protocol adapters receive only borrowed payload slices with exact sequence.
pub struct RetainedRootReply {
    response: RootReadResponse,
    physical_guard: ResultWindowAlias,
    _data: novarocks_query_results::ResultReplayBytes,
}
impl RetainedRootReply {
    pub fn try_new(
        response: RootReadResponse,
        physical_guard: ResultWindowAlias,
        simultaneously_live_backing_bytes: u64,
    ) -> Result<Self, StatementError> {
        let valid_class = match response.kind() {
            novarocks_result_types::RootOutputKind::ClientRows => matches!(
                physical_guard.class(),
                ResultWindowClass::Client | ResultWindowClass::Local
            ),
            novarocks_result_types::RootOutputKind::InternalFacts(_) => {
                physical_guard.class() == ResultWindowClass::Internal
            }
            novarocks_result_types::RootOutputKind::CountOnly => {
                physical_guard.class() != ResultWindowClass::Closing
            }
        };
        let covers_visible_body = match &response {
            RootReadResponse::Reply(RootResultReply {
                outcome: RootReadOutcome::Data(data),
                ..
            }) => simultaneously_live_backing_bytes >= data.body().len() as u64,
            _ => true,
        };
        let checked = if !valid_class || response.validate().is_err() || !covers_visible_body {
            Err(StatementError::Conflict)
        } else {
            physical_guard
                .replay_usage()
                .track(simultaneously_live_backing_bytes)
                .map_err(StatementError::from)
        };
        let data = match checked {
            Ok(data) => data,
            Err(error) => {
                drop(response);
                drop(physical_guard);
                return Err(error);
            }
        };
        Ok(Self {
            _data: data,
            response,
            physical_guard,
        })
    }
    pub fn root_task(&self) -> TaskIdentity {
        self.response.root_task()
    }
    /// Every response retains its original admitted physical window.
    pub fn response(&self) -> &RootReadResponse {
        &self.response
    }
    pub fn profile(&self) -> novarocks_result_types::RootProfileId {
        self.response.profile()
    }
    pub fn kind(&self) -> novarocks_result_types::RootOutputKind {
        self.response.kind()
    }
    pub fn outcome(&self) -> RootReplyView<'_> {
        match &self.response {
            RootReadResponse::Deferred(deferred) => RootReplyView::Deferred(deferred.reason()),
            RootReadResponse::Refused(refused) => RootReplyView::Refused(refused.as_ref()),
            RootReadResponse::Reply(reply) => match &reply.outcome {
                RootReadOutcome::AckOnly => RootReplyView::AckOnly,
                RootReadOutcome::NotReady => RootReplyView::NotReady,
                RootReadOutcome::Retired => RootReplyView::Retired,
                RootReadOutcome::AwaitTerminalControl => RootReplyView::AwaitTerminalControl,
                RootReadOutcome::End(end) => RootReplyView::End(*end),
                RootReadOutcome::Data(data) => RootReplyView::Data {
                    sequence: data.sequence(),
                    body: data.body().as_ref(),
                    end_after_data: data.end_after_data(),
                },
            },
        }
    }

    pub fn retain_physical_guard(&self) -> ResultWindowAlias {
        self.physical_guard.clone()
    }
}

#[derive(Clone, Copy, Debug)]
pub enum RootReplyView<'a> {
    Deferred(RootReadDeferral),
    Refused(&'a RootReadRefusal),
    AckOnly,
    NotReady,
    Retired,
    AwaitTerminalControl,
    Data {
        sequence: NonZeroU64,
        body: &'a [u8],
        end_after_data: Option<RootResultEnd>,
    },
    End(RootResultEnd),
}

/// Owns or shares one immutable root response. A clone answers with the same
/// response.
pub trait RootResponseHolder: Clone {
    fn response(&self) -> &RootReadResponse;
}
impl RootResponseHolder for Arc<RetainedRootReply> {
    fn response(&self) -> &RootReadResponse {
        RetainedRootReply::response(self)
    }
}

/// A response already known to answer with one data item.
#[derive(Clone, Debug, Eq, PartialEq)]
struct DataResponse<H>(H);
impl<H: RootResponseHolder> DataResponse<H> {
    fn data(&self) -> &RootResultData {
        match self.0.response() {
            RootReadResponse::Reply(RootResultReply {
                outcome: RootReadOutcome::Data(data),
                ..
            }) => data,
            _ => unreachable!("a root segment holds a data item"),
        }
    }
}
impl<H: RootResponseHolder> ClientBodyHolder for DataResponse<H> {
    fn client_body(&self) -> &[u8] {
        self.data().body()
    }
}

/// One completely checked root data item and the original response that holds
/// its bytes. The relay window, the delivery and its consumer share it without
/// walking the body again. It has no delivery receipt of its own.
#[derive(Debug, Eq, PartialEq)]
pub struct RootSegment<H = Arc<RetainedRootReply>>(SegmentBody<H>);

#[derive(Debug, Eq, PartialEq)]
enum SegmentBody<H> {
    ClientRows(CheckedClientBody<DataResponse<H>>),
    /// The Internal decoder checks these bytes, so no row facts exist here.
    InternalFacts(DataResponse<H>),
}

impl<H: RootResponseHolder> RootSegment<H> {
    /// Check one response as the item that continues `client_rows`. ClientRows
    /// carries its frozen profile and the row cursor before this body.
    pub(crate) fn admit(
        holder: H,
        client_rows: Option<(ClientRowProfile, ClientRowStreamCursor)>,
    ) -> Result<Self, RootRelayError> {
        let is_data = matches!(
            holder.response(),
            RootReadResponse::Reply(RootResultReply {
                outcome: RootReadOutcome::Data(_),
                ..
            })
        );
        let is_client_rows = holder.response().kind() == RootOutputKind::ClientRows;
        if !is_data || client_rows.is_some() != is_client_rows {
            return Err(RootRelayError::UnexpectedOutcome);
        }
        let item = DataResponse(holder);
        Ok(Self(match client_rows {
            Some((profile, before)) => SegmentBody::ClientRows(
                before
                    .check_body(profile, item)
                    .map_err(RootRelayError::Body)?,
            ),
            None => SegmentBody::InternalFacts(item),
        }))
    }
    fn item(&self) -> &DataResponse<H> {
        match &self.0 {
            SegmentBody::ClientRows(checked) => checked.holder(),
            SegmentBody::InternalFacts(item) => item,
        }
    }
    pub fn sequence(&self) -> NonZeroU64 {
        self.item().data().sequence()
    }
    pub fn kind(&self) -> RootOutputKind {
        self.item().data().kind()
    }
    /// The item's exact body bytes.
    pub fn body(&self) -> &[u8] {
        self.item().client_body()
    }
    /// Completed client rows. Internal domains validate their own counts and
    /// report zero here.
    pub fn rows(&self) -> u64 {
        match &self.0 {
            SegmentBody::ClientRows(checked) => checked.rows(),
            SegmentBody::InternalFacts(_) => 0,
        }
    }
    /// ClientRows payload spans, from the row cursor before this body.
    pub fn client_rows(&self) -> Option<ValidatedClientBody<'_>> {
        match &self.0 {
            SegmentBody::ClientRows(checked) => Some(checked.client_rows()),
            SegmentBody::InternalFacts(_) => None,
        }
    }
    /// The row cursor after this body.
    pub(crate) fn cursor(&self) -> Option<ClientRowStreamCursor> {
        match &self.0 {
            SegmentBody::ClientRows(checked) => Some(checked.after()),
            SegmentBody::InternalFacts(_) => None,
        }
    }
    pub(crate) fn into_holder(self) -> H {
        match self.0 {
            SegmentBody::ClientRows(checked) => checked.into_holder().0,
            SegmentBody::InternalFacts(item) => item.0,
        }
    }
    fn share(&self) -> Self {
        Self(match &self.0 {
            SegmentBody::ClientRows(checked) => SegmentBody::ClientRows(checked.clone()),
            SegmentBody::InternalFacts(item) => SegmentBody::InternalFacts(item.clone()),
        })
    }
}

/// Shared ownership of the two already validated window items. A closing
/// transfer always abandons a prefetch, never ACKs it. The
/// cancellation cut and publisher serialize on this lock; no read capability
/// or independently clonable payload escapes it.
#[derive(Clone, Default)]
pub struct RootRelayResidentWindow(Arc<std::sync::Mutex<ResidentState>>);
#[derive(Default)]
struct ResidentState {
    frozen: bool,
    ready: Option<RootSegment>,
    delivering: Option<RootSegment>,
}
impl RootRelayResidentWindow {
    pub(crate) fn publish(&self, segment: RootSegment) -> bool {
        let mut state = self.0.lock().expect("resident window poisoned");
        if state.frozen || state.ready.is_some() {
            return false;
        }
        state.ready = Some(segment);
        true
    }
    pub(crate) fn take(&self) -> Option<RootSegment> {
        let mut state = self.0.lock().expect("resident window poisoned");
        if state.frozen {
            None
        } else {
            let segment = state.ready.take()?;
            assert!(
                state.delivering.is_none(),
                "only one root delivery is in flight"
            );
            state.delivering = Some(segment.share());
            Some(segment)
        }
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.0
            .lock()
            .expect("resident window poisoned")
            .ready
            .is_none()
    }
    pub(crate) fn retire(&self, sequence: NonZeroU64) {
        let mut state = self.0.lock().expect("resident window poisoned");
        if state
            .delivering
            .as_ref()
            .is_some_and(|item| item.sequence() == sequence)
        {
            state.delivering = None;
        }
    }
    /// Freeze the two already validated items, including actor handoff phases.
    /// No fetch, delivery receipt or ACK is generated by this transfer.
    pub fn freeze(&self) -> [Option<RootSegment>; 2] {
        let mut state = self.0.lock().expect("resident window poisoned");
        state.frozen = true;
        [state.delivering.take(), state.ready.take()]
    }
}
