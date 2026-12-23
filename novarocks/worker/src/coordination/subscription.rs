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

//! One generation reads the covered status source. Only ordered transport
//! acceptance advances coverage, including when a frame outlives its stream.

use super::{
    message::{NodeMessage, Sender, StreamEvent},
    reply::ReplyWait,
};
use crate::WorkerNodeExecutionReplyBody;
use futures::task::AtomicWaker;
use novarocks_execution_types::NodeExecutionRef;
use novarocks_worker_decisions::observation::{
    CoveredObservationBookmark, CoveredObservationFact, CoveredSubscriptionError,
    ObservationSource, SelectedCoveredObservation, SubscriptionId,
};
use std::{
    fmt,
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, ready},
};

/// The same projection used by the RPC encoder, applied before publication.
#[derive(Clone, Copy, Debug)]
pub struct ObservationProjection {
    pub fact_bytes: fn(&CoveredObservationFact) -> Result<usize, ObservationProjectionError>,
    pub max_frame_bytes: NonZeroUsize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservationProjectionError {
    InvalidFact,
}

impl fmt::Display for ObservationProjectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Observation projection fact is invalid")
    }
}

impl std::error::Error for ObservationProjectionError {}

#[derive(Debug)]
pub(crate) enum PublicationError {
    Projection(ObservationProjectionError),
    Source(CoveredSubscriptionError),
}

impl fmt::Display for PublicationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Projection(error) => error.fmt(formatter),
            Self::Source(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for PublicationError {}

struct State {
    source: ObservationSource,
    active: Option<(SubscriptionId, Arc<AtomicWaker>)>,
    failed: bool,
}

pub(crate) struct Subscriptions {
    projection: ObservationProjection,
    state: Arc<Mutex<State>>,
    sender: Arc<Sender>,
}

pub(crate) type OpenResult = Result<WorkerObservationStream, WorkerObservationError>;

impl Subscriptions {
    pub fn new(
        node: NodeExecutionRef,
        projection: ObservationProjection,
        sender: Arc<Sender>,
    ) -> Self {
        Self {
            projection,
            state: Arc::new(Mutex::new(State {
                source: ObservationSource::new(node, projection.max_frame_bytes.get()),
                active: None,
                failed: false,
            })),
            sender,
        }
    }

    /// Validate the bookmark before replacing the old generation. A failed
    /// open leaves its subscription and wakeup intact.
    pub fn open(&mut self, generation: u64, resume_revision: u64) -> OpenResult {
        let id = SubscriptionId(generation);
        let wake = Arc::new(AtomicWaker::new());
        let previous = {
            let mut state = self.state.lock().expect("covered observation");
            if state.failed {
                return Err(WorkerObservationError::OwnerFailed);
            }
            state
                .source
                .begin_covered_subscription(id, generation, resume_revision)
                .map_err(WorkerObservationError::SourceRejected)?;
            state.active.replace((id, wake.clone()))
        };
        if let Some((_, previous)) = previous {
            previous.wake();
        }
        Ok(WorkerObservationStream {
            opening: None,
            active: Some(Arc::new(Connection {
                id,
                wake,
                state: Arc::downgrade(&self.state),
                sender: Arc::downgrade(&self.sender),
                outstanding: AtomicBool::new(false),
            })),
        })
    }

    pub fn publish(&mut self, fact: CoveredObservationFact) -> Result<u64, PublicationError> {
        let bytes = (self.projection.fact_bytes)(&fact).map_err(PublicationError::Projection)?;
        let (revision, wake) = {
            let mut state = self.state.lock().expect("covered observation");
            let previous = state.source.revision();
            let revision = state
                .source
                .publish(fact, bytes)
                .map_err(PublicationError::Source)?;
            if revision <= previous {
                return Ok(revision);
            }
            (
                revision,
                state.active.as_ref().map(|(_, wake)| wake.clone()),
            )
        };
        if let Some(wake) = wake {
            wake.wake();
        }
        Ok(revision)
    }

    pub fn end(&mut self, id: SubscriptionId) -> bool {
        let old = {
            let mut state = self.state.lock().expect("covered observation");
            if !state.source.unsubscribe(id) {
                return false;
            }
            state.active.take()
        };
        drop(old);
        true
    }

    pub fn owner_failed(&mut self) {
        let wake = {
            let mut state = self.state.lock().expect("covered observation");
            state.failed = true;
            state.active.take()
        };
        if let Some((_, wake)) = wake {
            wake.wake();
        }
    }
}

impl Drop for Subscriptions {
    fn drop(&mut self) {
        let last = self
            .state
            .lock()
            .expect("covered observation")
            .active
            .take();
        if let Some((_, wake)) = last {
            wake.wake();
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerObservationErrorKind {
    NodeExecutionRemoved,
    OwnerFailed,
    FrameOutstanding,
    IntakeRejected,
    SourceRejected,
}

#[derive(Debug)]
pub enum WorkerObservationError {
    NodeExecutionRemoved,
    OwnerFailed,
    FrameOutstanding,
    IntakeRejected(Arc<WorkerNodeExecutionReplyBody>),
    SourceRejected(CoveredSubscriptionError),
}

impl WorkerObservationError {
    pub fn kind(&self) -> WorkerObservationErrorKind {
        match self {
            Self::NodeExecutionRemoved => WorkerObservationErrorKind::NodeExecutionRemoved,
            Self::OwnerFailed => WorkerObservationErrorKind::OwnerFailed,
            Self::FrameOutstanding => WorkerObservationErrorKind::FrameOutstanding,
            Self::IntakeRejected(_) => WorkerObservationErrorKind::IntakeRejected,
            Self::SourceRejected(_) => WorkerObservationErrorKind::SourceRejected,
        }
    }

    pub fn source_refusal(&self) -> Option<&CoveredSubscriptionError> {
        match self {
            Self::SourceRejected(error) => Some(error),
            _ => None,
        }
    }

    pub fn intake_reply(&self) -> Option<&WorkerNodeExecutionReplyBody> {
        match self {
            Self::IntakeRejected(body) => Some(body),
            _ => None,
        }
    }
}

impl fmt::Display for WorkerObservationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "original covered observation {:?}", self.kind())
    }
}

impl std::error::Error for WorkerObservationError {}

struct Connection {
    id: SubscriptionId,
    state: Weak<Mutex<State>>,
    sender: Weak<Sender>,
    wake: Arc<AtomicWaker>,
    outstanding: AtomicBool,
}

impl Connection {
    fn source<T>(
        &self,
        apply: impl FnOnce(&mut ObservationSource) -> Result<T, CoveredSubscriptionError>,
    ) -> Result<T, WorkerObservationError> {
        let owner = self
            .state
            .upgrade()
            .ok_or(WorkerObservationError::NodeExecutionRemoved)?;
        let mut state = owner.lock().expect("covered observation");
        if state.failed {
            return Err(WorkerObservationError::OwnerFailed);
        }
        match state.active {
            None => return Err(WorkerObservationError::NodeExecutionRemoved),
            Some((id, _)) if id != self.id => {
                return Err(WorkerObservationError::SourceRejected(
                    CoveredSubscriptionError::WrongDelivery,
                ));
            }
            Some(_) => {}
        }
        apply(&mut state.source).map_err(WorkerObservationError::SourceRejected)
    }
}

pub struct WorkerObservationStream {
    opening: Option<ReplyWait<OpenResult>>,
    active: Option<Arc<Connection>>,
}

impl WorkerObservationStream {
    /// The RPC can return its body synchronously. Admission is resolved
    /// in the first poll under the original request deadline.
    pub(crate) fn pending(wait: ReplyWait<OpenResult>) -> Self {
        Self {
            opening: Some(wait),
            active: None,
        }
    }

    pub(crate) fn id(&self) -> SubscriptionId {
        self.active
            .as_ref()
            .expect("installed observation stream")
            .id
    }

    pub fn end(&mut self) {
        self.opening.take();
        if let Some(connection) = self.active.take()
            && let Some(sender) = connection.sender.upgrade()
        {
            let _ = sender.send(NodeMessage::Subscription(StreamEvent::End(connection.id)));
        }
    }

    pub fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<WorkerObservationFrameDelivery, WorkerObservationError>> {
        if let Some(opening) = &mut self.opening {
            let result = ready!(Pin::new(opening).poll(cx));
            self.opening = None;
            self.active = result?.active.take();
        }
        let active = self
            .active
            .as_ref()
            .ok_or(WorkerObservationError::NodeExecutionRemoved)?;
        if active.outstanding.load(Ordering::Acquire) {
            return Poll::Ready(Err(WorkerObservationError::FrameOutstanding));
        }
        // Register before checking the source. Publication takes the same
        // source lock, so a concurrent update is either selected or wakes us.
        active.wake.register(cx.waker());
        let Some(selected) = active.source(|source| source.select_next(active.id))? else {
            return Poll::Pending;
        };
        active.outstanding.store(true, Ordering::Release);
        Poll::Ready(Ok(WorkerObservationFrameDelivery {
            active: active.clone(),
            selected,
        }))
    }

    pub async fn next(&mut self) -> Result<WorkerObservationFrameDelivery, WorkerObservationError> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }

    pub fn bookmark(&self) -> Result<CoveredObservationBookmark, WorkerObservationError> {
        let active = self
            .active
            .as_ref()
            .ok_or(WorkerObservationError::NodeExecutionRemoved)?;
        active.source(|source| {
            source
                .bookmark(active.id)
                .ok_or(CoveredSubscriptionError::RevisionExhausted)
        })
    }
}

impl Drop for WorkerObservationStream {
    fn drop(&mut self) {
        self.end();
    }
}

#[must_use = "A selected frame is acknowledged only after actual ordered transport acceptance"]
pub struct WorkerObservationFrameDelivery {
    active: Arc<Connection>,
    selected: SelectedCoveredObservation,
}

impl WorkerObservationFrameDelivery {
    pub fn selected(&self) -> &SelectedCoveredObservation {
        &self.selected
    }

    pub fn delivered(self) -> Result<CoveredObservationBookmark, (WorkerObservationError, Self)> {
        match self
            .active
            .source(|source| source.note_delivered(self.active.id, self.selected.delivery_id))
        {
            Ok(bookmark) => Ok(bookmark),
            Err(error) => Err((error, self)),
        }
    }
}

impl Drop for WorkerObservationFrameDelivery {
    fn drop(&mut self) {
        self.active.outstanding.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests;
