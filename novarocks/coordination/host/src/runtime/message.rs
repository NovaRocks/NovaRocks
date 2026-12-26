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
use crate::execution::logical_runtime::LogicalJoinReadiness;
use crate::filters::FilterResult;
use crate::logical_source::LogicalSourceClosed;
use crate::runtime::ports::*;
use crate::send::report::SendReport;
use crate::split::ScanNodeKey;
use crate::split::supply::SplitJobResult;
use crate::subscription::read_record::{FrameContent, StreamKey, SubscriptionEvent};
use novarocks_coordination_types::{AttemptActionId, LogicalToAttempt};
use novarocks_logical_execution::{
    LogicalActionId,
    input::{ActionResult, LogicalInput},
};
use parking_lot::Mutex;
use std::{collections::VecDeque, sync::Arc};
use tokio::sync::{Notify, oneshot};

pub type Applied = oneshot::Sender<Result<(), LogicalSourceClosed>>;
pub type Readiness = oneshot::Sender<Result<LogicalJoinReadiness, LogicalSourceClosed>>;

pub enum Message<A: Bindings> {
    Membership(novarocks_attempt::input::MembershipView),
    CounterClosed,
    Statement(LogicalInput, Applied),
    Registry(LogicalInput, Readiness),
    Activated(LogicalActionId),
    Result(LogicalActionId, ActionResult),
    Send(SendReport),
    Subscription(SubscriptionEvent),
    /// May carry an open source, which its receiver has to close.
    Split(SplitJobId, Box<SplitJobResult<A::Sources>>),
    SplitWake(ScanNodeKey, SplitJobId),
    Released(Box<crate::runtime::release::ReleaseReport>),
    Filter(
        AttemptActionId,
        Box<FilterResult<crate::error::TaskExecutionError>>,
    ),
}

#[derive(Default)]
struct Queue<A: Bindings> {
    closed: bool,
    sources_closed: bool,
    items: VecDeque<Message<A>>,
}

#[derive(Default)]
pub struct Sender<A: Bindings> {
    queue: Mutex<Queue<A>>,
    ready: Notify,
}

impl<A: Bindings> Sender<A> {
    pub fn enqueue(&self, message: Message<A>) -> Result<(), LogicalSourceClosed> {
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

    pub fn emit(&self, message: Message<A>) {
        // An owner falling out of supervision can close ingress with jobs outstanding.
        let _ = self.enqueue(message);
    }

    pub fn stop_sources(&self) {
        self.queue.lock().sources_closed = true;
    }
    pub fn accepting_sources(&self) -> bool {
        let queue = self.queue.lock();
        !queue.sources_closed && !queue.closed
    }

    pub fn close(&self) {
        self.queue.lock().closed = true;
    }
}

#[derive(Default)]
pub struct Inbox<A: Bindings> {
    pub sender: Arc<Sender<A>>,
    remaining: usize,
    ordered: VecDeque<Position>,
}

enum Position {
    Waiting(StreamKey),
    Filled(Box<FrameContent>),
    Control(Box<LogicalToAttempt>),
}

pub enum Received {
    Frame(Box<FrameContent>),
    Control(Box<LogicalToAttempt>),
}

impl<A: Bindings> Inbox<A> {
    pub async fn ready(&self) {
        while self.sender.queue.lock().items.is_empty() {
            self.sender.ready.notified().await;
        }
    }

    pub fn mark_batch(&mut self) {
        self.remaining = self.sender.queue.lock().items.len();
    }

    pub fn next_in_batch(&mut self) -> Option<Message<A>> {
        self.remaining = self.remaining.checked_sub(1)?;
        self.sender.queue.lock().items.pop_front()
    }

    pub fn position(&mut self, key: StreamKey) {
        self.ordered.push_back(Position::Waiting(key));
    }

    pub fn fill(&mut self, frame: Box<FrameContent>) {
        let key = frame.key();
        // The reader cannot receive its next frame until the writer returns this permit.
        let slot = self
            .ordered
            .iter_mut()
            .find(|p| matches!(p, Position::Waiting(k) if *k == key))
            .expect("received content has an original frame position");
        *slot = Position::Filled(frame);
    }

    pub fn control(&mut self, request: LogicalToAttempt) {
        self.ordered.push_back(Position::Control(Box::new(request)));
    }

    pub fn contains(&self, key: StreamKey) -> bool {
        self.ordered.iter().any(|p| match p {
            Position::Waiting(k) => *k == key,
            Position::Filled(frame) => frame.key() == key,
            Position::Control(_) => false,
        })
    }

    pub fn next_received(&mut self) -> Option<Received> {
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

impl<A: Bindings> Inbox<A> {
    pub fn discard_positions(&mut self) {
        for position in self.ordered.drain(..) {
            if let Position::Filled(frame) = position {
                release_frame(*frame);
            }
        }
    }
}

pub fn release_frame(frame: FrameContent) {
    if let FrameContent::Observation {
        permit: Some(permit),
        ..
    } = frame
    {
        permit.release();
    }
}
