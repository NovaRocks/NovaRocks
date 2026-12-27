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

//! One reader owns the reservation, completion and stop of one generation.
use super::{
    failure::{OriginalSubscriptionFailure, SubscriptionCause},
    read_record::{Reception, StreamKey},
};
use novarocks_attempt::input::ObservationEvent;
use novarocks_coordination_types::AttemptActionId;
use novarocks_resource_api::stop::StopToken;
use std::{pin::Pin, sync::Arc, task::Poll};
use tokio::sync::oneshot;

pub struct Reader {
    reception: Arc<Reception>,
    effect: AttemptActionId,
    key: StreamKey,
    resume: u64,
    stop: StopToken,
}

impl Reader {
    pub(super) fn new(
        reception: Arc<Reception>,
        effect: AttemptActionId,
        key: StreamKey,
        resume: u64,
        stop: StopToken,
    ) -> Self {
        Self {
            reception,
            effect,
            key,
            resume,
            stop,
        }
    }

    pub fn key(&self) -> StreamKey {
        self.key
    }

    /// The writer stopped business before starting this job.
    pub fn skip(self) {
        self.reception.stopped(self.key);
    }

    pub fn resume(&self) -> u64 {
        self.resume
    }

    pub fn stopped(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        self.stop.stopped()
    }

    /// Poll without holding the ordering lock. A failed open reserves its position here.
    pub fn poll_open<T, E>(&self, poll: impl FnOnce() -> Poll<Result<T, E>>) -> Poll<Result<T, E>> {
        self.reception.poll_open(self.key, poll)
    }

    /// A ready poll must be followed by exactly one decoded frame, EOF or failure.
    pub fn poll_frame<T>(&self, poll: impl FnOnce() -> Poll<T>) -> Poll<T> {
        self.reception.poll_frame(self.key, poll)
    }

    pub fn finish(&self, event: ObservationEvent) -> Option<oneshot::Receiver<()>> {
        self.reception.finish(self.key, event, None)
    }

    pub fn fail(&self, error: impl SubscriptionCause) {
        let original = Box::new(OriginalSubscriptionFailure::new(
            self.effect,
            self.key,
            error,
        ));
        self.reception.finish(
            self.key,
            ObservationEvent::Failed(original.projection()),
            Some(original),
        );
    }
}
