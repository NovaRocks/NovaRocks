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

//! Drive one subscription. Reserve each raw result before application decode.
use crate::transport::Client;
use novarocks_attempt::{
    input::{ObservationEvent, ObservationFact},
    observation::opening::COVERED_OPENING_BUDGET,
};
use novarocks_coordination::subscription::reader::Reader;

use super::{
    StatusStream, SubscriptionError, SubscriptionFailure, validate_covered_event_node_execution,
};
use novarocks_proto::novarocks::TaskStatusStreamEvent;

use novarocks_rpc_codec::{
    FieldPath,
    operation::{CoveredStatusStreamEvent, CoveredStatusStreamFact, RevisionStatusSubscription},
};
use std::{future::poll_fn, pin::pin, task::Poll};
use tokio::time::Instant;

const SILENCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

// Reserve the position in the same poll that observes a frame or silence.
// A frame ready at the deadline wins. The permit wait runs outside this timer.
async fn next_frame<T>(
    reader: &Reader,
    read: impl Future<Output = Result<T, SubscriptionFailure>>,
) -> Result<T, SubscriptionError> {
    let mut read = pin!(read);
    let mut timer = pin!(tokio::time::sleep(SILENCE_TIMEOUT));
    poll_fn(|cx| {
        reader.poll_frame(|| {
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

pub async fn run(reader: Reader, client: Client) {
    run_with(
        reader,
        async |request, deadline| client.subscribe(request, deadline).await,
        StatusStream::message,
    )
    .await
}
async fn run_with<S>(
    reader: Reader,
    open: impl AsyncFnOnce(RevisionStatusSubscription, Instant) -> Result<S, SubscriptionFailure>,
    mut read: impl AsyncFnMut(&mut S) -> Result<Option<TaskStatusStreamEvent>, SubscriptionFailure>,
) {
    let key = reader.key();
    let request = RevisionStatusSubscription {
        node_execution: key.node_execution,
        generation: key.generation,
        resume_revision: reader.resume(),
    };
    let mut stopped = reader.stopped();
    let mut stream = {
        // The deadline starts in the very first open poll, even if the
        // writer prepared this generation long before the job ran.
        let mut opening = pin!(async {
            let deadline = Instant::now() + COVERED_OPENING_BUDGET;
            open(request, deadline).await
        });
        let opened = tokio::select! {
            biased;
            _ = &mut stopped => return reader.skip(),
            result = poll_fn(|cx| {
                reader.poll_open(|| opening.as_mut().poll(cx))
            }) => result,
        };
        match opened {
            Ok(stream) => stream,
            Err(error) => return reader.fail(SubscriptionError::Rpc(error)),
        }
    };
    loop {
        let next = tokio::select! {
            biased;
            _ = &mut stopped => return reader.skip(),
            message = next_frame(&reader,read(&mut stream)) => message,
        };
        let wire = match next {
            Ok(Some(wire)) => wire,
            Ok(None) => {
                reader.finish(ObservationEvent::Closed);
                return;
            }
            Err(error) => return reader.fail(error),
        };
        let event = match decode(&request, wire) {
            Ok(event) => event,
            Err(error) => return reader.fail(error),
        };
        let permit = reader
            .finish(event)
            .expect("a decoded frame pauses reading");
        tokio::select! {
            biased;
            _ = &mut stopped => return reader.skip(),
            // A missing permit without a stop is a missing result. The
            // writer reports that failure when it joins this reader.
            result = permit => if result.is_err() { return },
        }
    }
}

fn decode(
    request: &RevisionStatusSubscription,
    wire: TaskStatusStreamEvent,
) -> Result<ObservationEvent, SubscriptionError> {
    let event = novarocks_rpc_codec::operation::decode_revision_status_event(
        &wire,
        FieldPath::root("covered_status_stream_event"),
    )
    .map_err(SubscriptionError::Decode)?;
    validate_covered_event_node_execution(request, &event).map_err(SubscriptionError::Validate)?;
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

#[cfg(test)]
mod tests;
