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
        ExecutorFact, ObservationEvent, ObservationFact, ObservationOpening, ReadPauseCoverage,
        ReadProgressSnapshot, ReadStateSnapshot, ReceivedObservation, ReceptionCoverage,
        SubscriptionPhaseSnapshot,
    },
    observation::SubscriptionRequest,
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptRequestToken, ExecutionFailureInput, LogicalToAttempt, MonotonicClock,
    MonotonicInstant,
};
use novarocks_execution_types::NodeExecutionRef;
use novarocks_resource_api::stop::StopSource;
use parking_lot::Mutex;
use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, task::Poll, time::Duration};
use tokio::sync::{Notify, oneshot};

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
    last_liveness: MonotonicInstant,
    catch_up: bool,
    bookmark: u64,
    paused_since: Option<MonotonicInstant>,
    paused: Duration,
    resume_revision: u64,
    closed: bool,
    polling: bool,
    position: Option<MonotonicInstant>,
    awaiting_snapshot: bool,
}

impl ReadRecord {
    fn new(effect: AttemptActionId, at: MonotonicInstant) -> Self {
        Self {
            effect,
            stop: StopSource::new(),
            started_at: None,
            opened_at: None,
            last_liveness: at,
            catch_up: false,
            bookmark: 0,
            paused_since: None,
            paused: Duration::ZERO,
            resume_revision: 0,
            closed: false,
            polling: false,
            position: None,
            awaiting_snapshot: false,
        }
    }

    fn receive(&mut self, key: StreamKey, received_at: MonotonicInstant, event: &ObservationEvent) {
        match event {
            ObservationEvent::Fact {
                fact: ObservationFact::CatchUpComplete { generation, .. },
                ..
            } if *generation == key.generation.get() && !self.catch_up => self.catch_up = true,
            ObservationEvent::Fact {
                fact:
                    ObservationFact::Bookmark {
                        generation,
                        sequence,
                        ..
                    },
                ..
            } if *generation == key.generation.get() && *sequence > self.bookmark => {
                self.bookmark = *sequence
            }
            ObservationEvent::Fact { .. } => return,
            ObservationEvent::Closed | ObservationEvent::Failed(_) => {
                self.closed = true;
                return;
            }
        }
        self.last_liveness = received_at;
        self.paused = Duration::ZERO;
    }

    fn snapshot(
        &self,
        key: StreamKey,
        request: AttemptRequestToken,
        at: MonotonicInstant,
    ) -> ReadStateSnapshot {
        let current = self
            .paused_since
            .map_or(Duration::ZERO, |from| at.saturating_duration_since(from));
        ReadStateSnapshot {
            request,
            node_execution: key.node_execution,
            generation: key.generation,
            snapshot_at: at,
            opening_started_at: self.started_at,
            opened_at: self.opened_at,
            had_liveness: self.catch_up || self.bookmark != 0,
            last_liveness_at: self.last_liveness,
            pauses: ReadPauseCoverage {
                from: self.last_liveness,
                through: at,
                paused: self.paused.saturating_add(current),
            },
            reading_paused: self.paused_since.is_some(),
            resume_revision: self.resume_revision,
            closed: self.closed,
            received_through_snapshot: ReceptionCoverage::Complete,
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
    changed: Notify,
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
            changed: Notify::new(),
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
        let record = ReadRecord::new(effect, self.clock.now());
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

    fn end_poll(&self, state: &mut State, key: StreamKey) -> bool {
        let record = state.stream(key);
        record.polling = false;
        let wake = std::mem::take(&mut record.awaiting_snapshot);
        state.polling -= 1;
        if state.polling == 0 {
            for control in state.deferred.drain(..) {
                (self.emit)(SubscriptionEvent::RootControl(control));
            }
        }
        wake
    }

    pub(super) fn poll_open<T, E>(
        &self,
        key: StreamKey,
        poll: impl FnOnce() -> Poll<Result<T, E>>,
    ) -> Poll<Result<T, E>> {
        let first = self.begin_poll(key, true);
        let result = poll();
        let at = self.clock.now();
        let (phase, wake) = {
            let mut state = self.state.lock();
            let record = state.stream(key);
            match &result {
                Poll::Ready(Ok(_)) => {
                    record.opened_at = Some(at);
                    record.last_liveness = at;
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
            (phase, self.end_poll(&mut state, key))
        };
        if wake {
            self.changed.notify_one();
        }
        if let Some(phase) = phase {
            (self.emit)(SubscriptionEvent::Progress(phase));
        }
        result
    }

    pub(super) fn poll_frame<T>(&self, key: StreamKey, poll: impl FnOnce() -> Poll<T>) -> Poll<T> {
        self.begin_poll(key, false);
        let result = poll();
        let at = self.clock.now();
        let wake = {
            let mut state = self.state.lock();
            if result.is_ready() {
                self.reserve(state.stream(key), key, at);
            }
            self.end_poll(&mut state, key)
        };
        if wake {
            self.changed.notify_one();
        }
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
        let (opening, received_at, wake) = {
            let mut state = self.state.lock();
            let record = state.stream(key);
            let opening = ObservationOpening {
                started_at: record.started_at.expect("first opening poll"),
                opened_at: record.opened_at,
            };
            let paused_since = permit.as_ref().map(|_| self.clock.now());
            let received_at = record
                .position
                .take()
                .expect("position precedes decoded content");
            record.receive(key, received_at, &event);
            record.paused_since = paused_since;
            (
                opening,
                received_at,
                std::mem::take(&mut record.awaiting_snapshot),
            )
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
        if wake {
            self.changed.notify_one();
        }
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

    /// The writer retains the original request token until it gets a complete
    /// answer. One wake suffices to resample every deferred confirmation.
    pub(crate) fn confirm(
        &self,
        key: StreamKey,
        request: AttemptRequestToken,
    ) -> Option<ReadStateSnapshot> {
        let mut state = self.state.lock();
        let record = state.stream(key);
        if record.polling || record.position.is_some() {
            record.awaiting_snapshot = true;
            return None;
        }
        Some(record.snapshot(key, request, self.clock.now()))
    }

    pub(crate) async fn changed(&self) {
        self.changed.notified().await;
    }

    /// The writer applies this fact before handing the permit back to the reader.
    pub(crate) fn resume(&self, key: StreamKey) -> ReadProgressSnapshot {
        let mut state = self.state.lock();
        let record = state.stream(key);
        let resumed_at = self.clock.now();
        let from = record
            .paused_since
            .take()
            .expect("each read permit ends one pause");
        record.paused = record
            .paused
            .saturating_add(resumed_at.saturating_duration_since(from));
        record.resume_revision = record
            .resume_revision
            .checked_add(1)
            .expect("read resume revision exhausted");
        ReadProgressSnapshot {
            node_execution: key.node_execution,
            generation: key.generation,
            resumed_at,
            resume_revision: NonZeroU64::new(record.resume_revision)
                .expect("positive resume revision"),
        }
    }

    /// Called once by the writer after the real join. A panicking poll keeps
    /// its gate until the failure has a position. A panicking decoder already
    /// has that position. Neither path authorizes an ordinary reconnect.
    pub(crate) fn settle(&self, key: StreamKey, panicked: bool) -> ReaderExit {
        let (effect, wake) = {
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
            let wake = if record.polling {
                self.end_poll(&mut state, key)
            } else {
                std::mem::take(&mut record.awaiting_snapshot)
            };
            (effect, wake)
        };
        let (cause, original) = reader_failure(effect, panicked);
        (self.emit)(SubscriptionEvent::Content(Box::new(
            FrameContent::ReaderFailed {
                key,
                cause,
                original,
            },
        )));
        if wake {
            self.changed.notify_one();
        }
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
