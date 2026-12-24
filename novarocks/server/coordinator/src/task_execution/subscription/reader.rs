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

//! One immutable open and its reads. Only the writer can return permission
//! to poll for another frame or select a replacement generation.

use super::{
    failure::{OriginalSubscriptionFailure, SubscriptionError},
    read_record::{Reception, StreamKey},
};
use crate::rpc::{task_transport::wire, transport::Client};
use novarocks_attempt::{
    input::{ObservationEvent, ObservationFact},
    observation::opening::COVERED_OPENING_BUDGET,
};
use novarocks_coordination_types::AttemptActionId;
use novarocks_coordinator_rpc::subscription::{StatusStream, SubscriptionFailure};
use novarocks_proto::novarocks::TaskStatusStreamEvent;
use novarocks_resource_api::stop::StopToken;
use novarocks_rpc_codec::{
    FieldPath,
    operation::{CoveredStatusStreamEvent, CoveredStatusStreamFact, RevisionStatusSubscription},
};
use std::{future::poll_fn, pin::pin, sync::Arc, task::Poll};
use tokio::time::Instant;

const SILENCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

// Reserve the position in the same poll that observes a frame or silence.
// A frame ready at the deadline wins. The permit wait runs outside this timer.
pub(super) async fn next_frame<T>(
    reception: &Reception,
    key: StreamKey,
    read: impl Future<Output = Result<T, SubscriptionFailure>>,
) -> Result<T, SubscriptionError> {
    let mut read = pin!(read);
    let mut timer = pin!(tokio::time::sleep(SILENCE_TIMEOUT));
    poll_fn(|cx| {
        reception.poll_frame(key, || {
            if let Poll::Ready(frame) = read.as_mut().poll(cx) {
                return Poll::Ready(frame.map_err(SubscriptionError::Rpc));
            }
            timer
                .as_mut()
                .poll(cx)
                .map(|_| Err(SubscriptionError::Silence))
        })
    })
    .await
}

pub(crate) struct Reader {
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

    pub(crate) fn key(&self) -> StreamKey {
        self.key
    }

    /// The writer stopped business before starting this job.
    pub(crate) fn skip(self) {
        self.reception.stopped(self.key);
    }

    pub(crate) async fn run(self, client: Client) {
        self.run_with(
            async |request, deadline| client.subscribe(request, deadline).await,
            StatusStream::message,
        )
        .await
    }
    pub(super) async fn run_with<S>(
        self,
        open: impl AsyncFnOnce(RevisionStatusSubscription, Instant) -> Result<S, SubscriptionFailure>,
        mut read: impl AsyncFnMut(&mut S) -> Result<Option<TaskStatusStreamEvent>, SubscriptionFailure>,
    ) {
        let key = self.key();
        let request = RevisionStatusSubscription {
            node_execution: key.node_execution,
            generation: key.generation,
            resume_revision: self.resume,
        };
        let mut stopped = self.stop.stopped();
        let mut stream = {
            // The deadline starts in the very first open poll, even if the
            // writer prepared this generation long before the job ran.
            let mut opening = pin!(async {
                let deadline = Instant::now() + COVERED_OPENING_BUDGET;
                open(request, deadline).await
            });
            let opened = tokio::select! {
                biased;
                _ = &mut stopped => return self.reception.stopped(key),
                result = poll_fn(|cx| {
                    self.reception.poll_open(key, || opening.as_mut().poll(cx))
                }) => result,
            };
            match opened {
                Ok(stream) => stream,
                Err(error) => return self.fail(SubscriptionError::Rpc(error)),
            }
        };
        loop {
            let next = tokio::select! {
                biased;
                _ = &mut stopped => return self.reception.stopped(key),
                message = next_frame(&self.reception,key,read(&mut stream)) => message,
            };
            let wire = match next {
                Ok(Some(wire)) => wire,
                Ok(None) => {
                    self.reception.finish(key, ObservationEvent::Closed, None);
                    return;
                }
                Err(error) => return self.fail(error),
            };
            let event = match decode(&request, wire) {
                Ok(event) => event,
                Err(error) => return self.fail(error),
            };
            let permit = self
                .reception
                .finish(key, event, None)
                .expect("a decoded frame pauses reading");
            tokio::select! {
                biased;
                _ = &mut stopped => return self.reception.stopped(key),
                // A missing permit without a stop is a missing result. The
                // writer reports that failure when it joins this reader.
                result = permit => if result.is_err() { return },
            }
        }
    }

    fn fail(&self, error: SubscriptionError) {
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

fn decode(
    request: &RevisionStatusSubscription,
    wire: TaskStatusStreamEvent,
) -> Result<ObservationEvent, SubscriptionError> {
    let event =
        wire::decode_covered_status_event(&wire, FieldPath::root("covered_status_stream_event"))
            .map_err(SubscriptionError::Decode)?;
    wire::validate_covered_event_node_execution(request, &event)
        .map_err(SubscriptionError::Validate)?;
    Ok(project_event(event))
}

fn project_event(event: CoveredStatusStreamEvent) -> ObservationEvent {
    let fact = match event.fact {
        CoveredStatusStreamFact::Status(value) => ObservationFact::Status(value),
        CoveredStatusStreamFact::FinalCounters(value) => ObservationFact::FinalCounters(value),
        CoveredStatusStreamFact::CatchUpComplete(value) => ObservationFact::CatchUpComplete {
            generation: value.generation,
            initial_cut: value.initial_cut,
        },
        CoveredStatusStreamFact::Bookmark(value) => ObservationFact::Bookmark {
            generation: value.generation,
            sequence: value.sequence,
            covered_prefix: value.covered_prefix,
            source_cut: value.source_cut,
        },
    };
    ObservationEvent::Fact {
        source_revision: event.source_revision,
        fact,
    }
}
