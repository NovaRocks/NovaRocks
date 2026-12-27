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

//! Shared capture for reception, transport and writer tests.
use super::{
    read_record::{FrameContent, Reception, StreamKey, SubscriptionEvent},
    reader::Reader,
};
use novarocks_attempt::{
    error::NodeExecutionObservationFailure,
    input::{ObservationEvent, ObservationFailureKind, SubscriptionPhaseSnapshot},
    observation::SubscriptionRequest,
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivationIdentity, LogicalToAttempt, LogicalToAttemptBody,
    MonotonicClock, MonotonicInstant,
};
use novarocks_execution_types::{
    AttemptId, NodeExecutionRef, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
};
use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};
use tokio::sync::mpsc;

/// A clock that only moves when a caller moves it.
///
/// Tests move retry and observation deadlines to an exact reading.
#[derive(Debug, Default)]
pub struct ManualClock {
    elapsed: Mutex<Duration>,
}

impl ManualClock {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn advance(&self, delta: Duration) {
        let mut elapsed = self.elapsed.lock().expect("manual clock");
        *elapsed = elapsed.saturating_add(delta);
    }
}

impl MonotonicClock for ManualClock {
    fn now(&self) -> MonotonicInstant {
        MonotonicInstant::from_origin(*self.elapsed.lock().expect("manual clock"))
    }
}
pub fn id(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}

pub fn node() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

pub fn task(node: NodeExecutionRef) -> TaskIdentity {
    TaskIdentity::new(
        node.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        node.worker_process_id(),
    )
}

pub fn request(node_execution: NodeExecutionRef, generation: u64) -> SubscriptionRequest {
    SubscriptionRequest {
        node_execution,
        generation: id(generation),
        resume: 0,
    }
}

pub fn control(node: NodeExecutionRef, terminal: bool) -> LogicalToAttempt {
    LogicalToAttempt {
        activation: AttemptActivationIdentity::from_parts(91, node.query_execution_id(), 1),
        body: if terminal {
            LogicalToAttemptBody::TerminalControlDemand { root: task(node) }
        } else {
            LogicalToAttemptBody::SealRequest
        },
    }
}

pub struct Capture {
    pub clock: Arc<ManualClock>,
    pub reception: Arc<Reception>,
    pub events: mpsc::UnboundedReceiver<SubscriptionEvent>,
}

impl Capture {
    pub fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let (sender, events) = mpsc::unbounded_channel();
        let reception = Reception::new(clock.clone(), move |event| sender.send(event).unwrap());
        Self {
            clock,
            reception,
            events,
        }
    }

    pub fn prepare(&self, request: &SubscriptionRequest) -> Reader {
        self.reception
            .prepare(AttemptActionId::new(request.generation), request)
    }

    pub fn open(&mut self, node: NodeExecutionRef) -> StreamKey {
        let reader = self.prepare(&request(node, 1));
        let key = reader.key();
        assert!(
            self.reception
                .poll_open(key, || std::task::Poll::Ready(Ok::<_, ()>(())))
                .is_ready()
        );
        assert!(
            matches!(self.take(), SubscriptionEvent::Progress(phase) if phase.opened_at.is_some())
        );
        key
    }

    pub fn take(&mut self) -> SubscriptionEvent {
        self.events.try_recv().unwrap()
    }

    pub fn position(&mut self, key: StreamKey) {
        assert!(matches!(self.take(), SubscriptionEvent::Position(k) if k == key));
    }

    pub fn control(&mut self, terminal: bool) {
        let SubscriptionEvent::RootControl(control) = self.take() else {
            panic!("expected root control")
        };
        match control.body {
            LogicalToAttemptBody::SealRequest if !terminal => {}
            LogicalToAttemptBody::TerminalControlDemand { .. } if terminal => {}
            other => panic!("wrong control {other:?}"),
        }
    }

    pub fn content(&mut self, key: StreamKey) -> FrameContent {
        let SubscriptionEvent::Content(content) = self.take() else {
            panic!("expected frame content")
        };
        assert_eq!(content.key(), key);
        *content
    }
}

impl Capture {
    pub async fn phase(&mut self, key: StreamKey) -> SubscriptionPhaseSnapshot {
        let SubscriptionEvent::Progress(phase) = self.events.recv().await.unwrap() else {
            panic!("expected opening phase")
        };
        assert_eq!(phase.node_execution, key.node_execution);
        assert_eq!(phase.generation, key.generation);
        phase
    }

    pub async fn opened(&mut self, key: StreamKey) {
        let first = self.phase(key).await;
        if first.opened_at.is_none() {
            let opened = self.phase(key).await;
            assert_eq!(opened.opening_started_at, first.opening_started_at);
            assert!(opened.opened_at.is_some());
        }
    }

    pub async fn frame(&mut self, key: StreamKey) -> FrameContent {
        assert!(
            matches!(self.events.recv().await, Some(SubscriptionEvent::Position(k)) if k == key)
        );
        let SubscriptionEvent::Content(content) = self.events.recv().await.unwrap() else {
            panic!("expected decoded content")
        };
        assert_eq!(content.key(), key);
        *content
    }
}

impl Default for Capture {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
pub(super) struct Failure(pub ObservationFailureKind);
impl super::failure::SubscriptionCause for Failure {
    fn kind(&self) -> ObservationFailureKind {
        self.0
    }
    fn observation_state(&self) -> NodeExecutionObservationFailure {
        match self.0 {
            ObservationFailureKind::ProcessMismatch => {
                NodeExecutionObservationFailure::IdentityViolation("process_mismatch")
            }
            _ => NodeExecutionObservationFailure::Transport("failed"),
        }
    }
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        None
    }
}
impl Reception {
    pub fn open_for_test(self: &Arc<Self>, key: StreamKey) {
        let request = request(key.node_execution, key.generation.get());
        let reader = self.prepare(
            novarocks_coordination_types::AttemptActionId::new(key.generation),
            &request,
        );
        assert_eq!(reader.key(), key);
        assert!(
            self.poll_open(key, || Poll::Ready(Ok::<_, ()>(())))
                .is_ready()
        );
    }

    pub fn poll_for_test(&self, key: StreamKey, poll: impl FnOnce() -> Poll<()>) -> Poll<()> {
        self.poll_frame(key, poll)
    }

    pub fn silence_for_test(&self, key: StreamKey) {
        let original = Box::new(super::failure::OriginalSubscriptionFailure::new(
            novarocks_coordination_types::AttemptActionId::new(key.generation),
            key,
            Failure(ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: false,
            }),
        ));
        assert!(
            self.finish(
                key,
                ObservationEvent::Failed(original.projection()),
                Some(original)
            )
            .is_none()
        );
    }

    pub fn fill_for_test(
        &self,
        key: StreamKey,
        event: ObservationEvent,
    ) -> Option<tokio::sync::oneshot::Receiver<()>> {
        self.finish(key, event, None)
    }
}
