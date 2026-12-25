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

//! A batch is a prefix, retained by the execution owner until each input is applied.

use super::jobs::SplitJobId;
use crate::query_execution::split_assignment::{ScanNodeKey, source::SplitJobResult};
use crate::task_execution::{
    filters::FilterResult,
    publish::PublicationResult,
    send::report::SendReport,
    subscription::read_record::{FrameContent, StreamKey, SubscriptionEvent},
};
use novarocks_attempt::input::ExecutorFact;
use novarocks_coordination_types::{AttemptActionId, LogicalToAttempt};
use novarocks_logical_execution::{
    LogicalActionId,
    input::{ActionResult, LogicalInput},
};
use novarocks_query::api::logical_runtime::{LogicalJoinReadiness, LogicalSourceClosed};
use parking_lot::Mutex;
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{Notify, oneshot};

pub(super) type Applied = oneshot::Sender<Result<(), LogicalSourceClosed>>;
pub(super) type Readiness = oneshot::Sender<Result<LogicalJoinReadiness, LogicalSourceClosed>>;

pub(super) enum Message {
    Membership(novarocks_attempt::input::MembershipView),
    CounterClosed,
    Statement(LogicalInput, Applied),
    Registry(LogicalInput, Readiness),
    Activated(LogicalActionId),
    Result(LogicalActionId, ActionResult),
    Send(SendReport),
    Subscription(SubscriptionEvent),
    /// May carry an open source, which its receiver has to close.
    Split(SplitJobId, Box<SplitJobResult>),
    SplitWake(ScanNodeKey, SplitJobId),
    Released(Box<crate::task_execution::activation::release::ReleaseReport>),
    Filter(AttemptActionId, Box<FilterResult>),
    Diagnostic(AttemptActionId, Box<ExecutorFact>),
    Profile(AttemptActionId, Box<PublicationResult>),
}

#[derive(Default)]
struct Queue {
    closed: bool,
    sources_closed: bool,
    items: VecDeque<Message>,
}

#[derive(Default)]
pub(super) struct Sender {
    queue: Mutex<Queue>,
    ready: Notify,
}

impl Sender {
    pub(super) fn enqueue(&self, message: Message) -> Result<(), LogicalSourceClosed> {
        let mut queue = self.queue.lock();
        if queue.closed
            || (queue.sources_closed
                && matches!(message, Message::Statement(..) | Message::Registry(..)))
        {
            return Err(LogicalSourceClosed);
        }
        queue.items.push_back(message);
        drop(queue);
        self.ready.notify_one();
        Ok(())
    }

    pub(super) fn emit(&self, message: Message) {
        // An owner falling out of supervision can close ingress with jobs outstanding.
        let _ = self.enqueue(message);
    }

    pub(super) fn stop_sources(&self) {
        self.queue.lock().sources_closed = true;
    }
    pub(super) fn accepting_sources(&self) -> bool {
        let queue = self.queue.lock();
        !queue.sources_closed && !queue.closed
    }

    pub(super) fn close(&self) {
        self.queue.lock().closed = true;
    }
}

#[derive(Default)]
pub(super) struct Inbox {
    pub(super) sender: Arc<Sender>,
    remaining: usize,
    ordered: VecDeque<Position>,
}

enum Position {
    Waiting(StreamKey),
    Filled(Box<FrameContent>),
    Control(Box<LogicalToAttempt>),
}

pub(super) enum Received {
    Frame(Box<FrameContent>),
    Control(Box<LogicalToAttempt>),
}

impl Inbox {
    pub(super) async fn ready(&self) {
        while self.sender.queue.lock().items.is_empty() {
            self.sender.ready.notified().await;
        }
    }

    pub(super) fn mark_batch(&mut self) {
        self.remaining = self.sender.queue.lock().items.len();
    }

    pub(super) fn next_in_batch(&mut self) -> Option<Message> {
        self.remaining = self.remaining.checked_sub(1)?;
        self.sender.queue.lock().items.pop_front()
    }

    pub(super) fn position(&mut self, key: StreamKey) {
        self.ordered.push_back(Position::Waiting(key));
    }

    pub(super) fn fill(&mut self, frame: Box<FrameContent>) {
        let key = frame.key();
        // The reader cannot receive its next frame until the writer returns this permit.
        let slot = self
            .ordered
            .iter_mut()
            .find(|p| matches!(p, Position::Waiting(k) if *k == key))
            .expect("received content has an original frame position");
        *slot = Position::Filled(frame);
    }

    pub(super) fn control(&mut self, request: LogicalToAttempt) {
        self.ordered.push_back(Position::Control(Box::new(request)));
    }

    pub(super) fn contains(&self, key: StreamKey) -> bool {
        self.ordered.iter().any(|p| match p {
            Position::Waiting(k) => *k == key,
            Position::Filled(frame) => frame.key() == key,
            Position::Control(_) => false,
        })
    }

    pub(super) fn next_received(&mut self) -> Option<Received> {
        if matches!(self.ordered.front(), Some(Position::Waiting(_))) {
            return None;
        }
        match self.ordered.pop_front()? {
            Position::Filled(frame) => Some(Received::Frame(frame)),
            Position::Control(control) => Some(Received::Control(control)),
            Position::Waiting(_) => unreachable!(),
        }
    }
}

impl Inbox {
    pub(super) fn discard_positions(&mut self) {
        for position in self.ordered.drain(..) {
            if let Position::Filled(frame) = position {
                release_frame(*frame);
            }
        }
    }
}

pub(super) fn release_frame(frame: FrameContent) {
    if let FrameContent::Observation {
        permit: Some(permit),
        ..
    } = frame
    {
        permit.release();
    }
}
