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

//! One execution orders received frames and root requests at the end of a
//! network poll. The reader never holds the ordering lock across a poll.

use super::{
    failure::{OriginalSubscriptionFailure, reader_failure},
    reader::Reader,
};
use novarocks_attempt::{
    failure::HostProjectedFailure,
    input::{
        ExecutorFact, ObservationEvent, ObservationOpening, ReceivedObservation,
        SubscriptionPhaseSnapshot,
    },
    observation::SubscriptionRequest,
};
use novarocks_coordination_types::{
    AttemptActionId, ExecutionFailureInput, LogicalToAttempt, MonotonicClock, MonotonicInstant,
};
use novarocks_execution_types::NodeExecutionRef;
use novarocks_resource_api::stop::StopSource;
use parking_lot::Mutex;
use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, task::Poll};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct StreamKey {
    pub(crate) node_execution: NodeExecutionRef,
    pub(crate) generation: NonZeroU64,
}

pub(crate) enum SubscriptionEvent {
    Position(StreamKey),
    Content(Box<FrameContent>),
    RootControl(LogicalToAttempt),
    Progress(SubscriptionPhaseSnapshot),
}

#[expect(
    clippy::large_enum_variant,
    reason = "The queue already boxes the complete frame, including its move-only permit."
)]
pub(crate) enum FrameContent {
    Observation {
        observation: ReceivedObservation,
        original: Option<Box<OriginalSubscriptionFailure>>,
        permit: Option<ReadPermit>,
    },
    /// Local reader failures have no RPC opening or frame timestamp.
    ReaderFailed {
        key: StreamKey,
        cause: HostProjectedFailure,
        original: ExecutionFailureInput,
    },
}
impl FrameContent {
    pub(crate) fn key(&self) -> StreamKey {
        match self {
            Self::Observation { observation, .. } => StreamKey {
                node_execution: observation.node_execution,
                generation: observation.generation,
            },
            Self::ReaderFailed { key, .. } => *key,
        }
    }
}

pub(crate) struct ReadPermit(oneshot::Sender<()>);
impl ReadPermit {
    /// A stopped reader may already have exited. The writer still settles its frame.
    pub(crate) fn release(self) {
        let _ = self.0.send(());
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReaderExit {
    Ready,
    FailureQueued,
    FailedAfterResult,
}

struct ReadRecord {
    effect: AttemptActionId,
    stop: StopSource,
    started_at: Option<MonotonicInstant>,
    opened_at: Option<MonotonicInstant>,
    closed: bool,
    polling: bool,
    position: Option<MonotonicInstant>,
}

impl ReadRecord {
    fn new(effect: AttemptActionId) -> Self {
        Self {
            effect,
            stop: StopSource::new(),
            started_at: None,
            opened_at: None,
            closed: false,
            polling: false,
            position: None,
        }
    }
}

#[derive(Default)]
struct State {
    streams: BTreeMap<StreamKey, ReadRecord>,
    polling: usize,
    deferred: Vec<LogicalToAttempt>,
}

impl State {
    fn stream(&mut self, key: StreamKey) -> &mut ReadRecord {
        self.streams
            .get_mut(&key)
            .expect("reader belongs to a live subscription generation")
    }
}

/// The emitter may only enqueue. In particular, Position and RootControl
/// must enter the same queue before another reader can begin its next poll.
pub(crate) struct Reception {
    state: Mutex<State>,
    clock: Arc<dyn MonotonicClock>,
    emit: Box<dyn Fn(SubscriptionEvent) + Send + Sync>,
}

impl Reception {
    pub(crate) fn new(
        clock: Arc<dyn MonotonicClock>,
        emit: impl Fn(SubscriptionEvent) + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::default(),
            clock,
            emit: Box::new(emit),
        })
    }

    pub(crate) fn prepare(
        self: &Arc<Self>,
        effect: AttemptActionId,
        request: &SubscriptionRequest,
    ) -> Reader {
        let key = StreamKey {
            node_execution: request.node_execution,
            generation: request.generation,
        };
        let mut state = self.state.lock();
        let record = ReadRecord::new(effect);
        let stop = record.stop.view();
        state.streams.insert(key, record);
        Reader::new(self.clone(), effect, key, request.resume, stop)
    }

    pub(crate) fn root_control(&self, control: LogicalToAttempt) {
        let mut state = self.state.lock();
        if state.polling == 0 {
            (self.emit)(SubscriptionEvent::RootControl(control));
        } else {
            state.deferred.push(control);
        }
    }

    fn begin_poll(&self, key: StreamKey, opening: bool) -> bool {
        let mut state = self.state.lock();
        state.polling += 1;
        let record = state.stream(key);
        record.polling = true;
        if opening && record.started_at.is_none() {
            record.started_at = Some(self.clock.now());
            return true;
        }
        false
    }

    fn reserve(&self, record: &mut ReadRecord, key: StreamKey, at: MonotonicInstant) {
        record.position = Some(at);
        (self.emit)(SubscriptionEvent::Position(key));
    }

    fn end_poll(&self, state: &mut State, key: StreamKey) {
        let record = state.stream(key);
        record.polling = false;
        state.polling -= 1;
        if state.polling == 0 {
            for control in state.deferred.drain(..) {
                (self.emit)(SubscriptionEvent::RootControl(control));
            }
        }
    }

    pub(super) fn poll_open<T, E>(
        &self,
        key: StreamKey,
        poll: impl FnOnce() -> Poll<Result<T, E>>,
    ) -> Poll<Result<T, E>> {
        let first = self.begin_poll(key, true);
        let result = poll();
        let at = self.clock.now();
        let phase = {
            let mut state = self.state.lock();
            let record = state.stream(key);
            match &result {
                Poll::Ready(Ok(_)) => {
                    record.opened_at = Some(at);
                }
                Poll::Ready(Err(_)) => self.reserve(record, key, at),
                Poll::Pending => {}
            }
            let phase = (first || record.opened_at.is_some()).then(|| SubscriptionPhaseSnapshot {
                node_execution: key.node_execution,
                generation: key.generation,
                opening_started_at: record.started_at.expect("first opening poll"),
                opened_at: record.opened_at,
            });
            self.end_poll(&mut state, key);
            phase
        };
        if let Some(phase) = phase {
            (self.emit)(SubscriptionEvent::Progress(phase));
        }
        result
    }

    pub(super) fn poll_frame<T>(&self, key: StreamKey, poll: impl FnOnce() -> Poll<T>) -> Poll<T> {
        self.begin_poll(key, false);
        let result = poll();
        let at = self.clock.now();
        {
            let mut state = self.state.lock();
            if result.is_ready() {
                self.reserve(state.stream(key), key, at);
            }
            self.end_poll(&mut state, key)
        };
        result
    }

    /// The pause starts only once the decoded frame is available to the writer.
    /// An EOF or typed error is final and needs no next-read permission.
    pub(super) fn finish(
        &self,
        key: StreamKey,
        event: ObservationEvent,
        original: Option<Box<OriginalSubscriptionFailure>>,
    ) -> Option<oneshot::Receiver<()>> {
        let (permit, wait) = if matches!(event, ObservationEvent::Fact { .. }) {
            let (tx, rx) = oneshot::channel();
            (Some(ReadPermit(tx)), Some(rx))
        } else {
            (None, None)
        };
        let (opening, received_at) = {
            let mut state = self.state.lock();
            let record = state.stream(key);
            let opening = ObservationOpening {
                started_at: record.started_at.expect("first opening poll"),
                opened_at: record.opened_at,
            };
            let received_at = record
                .position
                .take()
                .expect("position precedes decoded content");
            record.closed = permit.is_none();
            (opening, received_at)
        };
        (self.emit)(SubscriptionEvent::Content(Box::new(
            FrameContent::Observation {
                observation: ReceivedObservation {
                    node_execution: key.node_execution,
                    generation: key.generation,
                    received_at,
                    opening,
                    event,
                },
                original,
                permit,
            },
        )));
        wait
    }

    pub(super) fn stopped(&self, key: StreamKey) {
        self.state.lock().stream(key).closed = true;
    }

    pub(crate) fn close(&self, key: StreamKey) {
        let stop = self
            .state
            .lock()
            .streams
            .get(&key)
            .map(|record| record.stop.clone());
        if let Some(stop) = stop {
            stop.request_stop();
        }
    }

    pub(crate) fn close_all(&self) {
        let stops: Vec<_> = self
            .state
            .lock()
            .streams
            .values()
            .map(|record| record.stop.clone())
            .collect();
        for stop in stops {
            stop.request_stop();
        }
    }

    /// Called once by the writer after the real join. A panicking poll keeps
    /// its gate until the failure has a position. A panicking decoder already
    /// has that position. Neither path authorizes an ordinary reconnect.
    pub(crate) fn settle(&self, key: StreamKey, panicked: bool) -> ReaderExit {
        let effect = {
            let mut state = self.state.lock();
            let record = state.stream(key);
            if record.closed {
                return if panicked {
                    ReaderExit::FailedAfterResult
                } else {
                    ReaderExit::Ready
                };
            }
            if record.position.is_none() {
                self.reserve(record, key, self.clock.now());
            }
            let effect = record.effect;
            record.closed = true;
            record.position = None;
            if record.polling {
                self.end_poll(&mut state, key);
            }
            effect
        };
        let (cause, original) = reader_failure(effect, panicked);
        (self.emit)(SubscriptionEvent::Content(Box::new(
            FrameContent::ReaderFailed {
                key,
                cause,
                original,
            },
        )));
        ReaderExit::FailureQueued
    }

    pub(crate) fn exit_fact(&self, key: StreamKey) -> ExecutorFact {
        ExecutorFact::SubscriptionExited {
            effect: self.state.lock().stream(key).effect,
            node_execution: key.node_execution,
            generation: key.generation,
        }
    }

    /// Called after applying SubscriptionExited and settling the stream's last permit.
    pub(crate) fn retire(&self, key: StreamKey) {
        self.state.lock().streams.remove(&key);
    }
}
