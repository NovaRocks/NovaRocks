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
//! What a failed Root read does to the relay that owns it. Tokio's paused
//! clock advances only when the relay has nothing left but its own timer.

use super::*;
use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_execution_types::{SafeDetail, failure::FailureClass};
use novarocks_logical_execution::input::FailureReport;
use tokio::time::Instant;

type Pumped = Result<Option<(RootResultEnd, Option<FinalAck>, DeliverySummary)>, FailureReport>;

const KIND: RootOutputKind = RootOutputKind::ClientRows;
const FIRST: &[u8] = &[1, 0, 0, 0, b'a'];
const SECOND: &[u8] = &[1, 0, 0, 0, b'b'];

fn failure(reason: QueryFailureReason, detail: &str) -> ExecutionFailureInput {
    ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    )
}
fn lost() -> Scripted {
    Scripted::Fail(RootResultFetchFailure::transient(failure(
        QueryFailureReason::BackendLost,
        "connection lost",
    )))
}
fn two_segments() -> Vec<RootReadOutcome> {
    vec![rows(1, FIRST, None), rows(2, SECOND, Some((3, 2)))]
}
fn wanted(port: &Port) -> Vec<u64> {
    let requests = port.requests();
    requests.iter().filter_map(|(wanted, _)| *wanted).collect()
}

struct Relay {
    window: OriginalWindow,
    consumer: ConsumerExecutor,
    stream: QueryResultStream,
    port: Arc<Port>,
    kind: RootOutputKind,
    error_window: Duration,
}
impl Relay {
    async fn new(kind: RootOutputKind, outcomes: Vec<RootReadOutcome>) -> Self {
        let (consumer, stream) = original_consumer(kind).await;
        Self {
            window: original_window(kind),
            consumer,
            stream,
            port: Port::new(outcomes),
            kind,
            error_window: Duration::from_secs(60),
        }
    }

    /// Run the real pump while its consumer settles every segment at once.
    async fn run(mut self) -> (Pumped, Vec<Vec<u8>>, Arc<Port>) {
        let (state, mut source) = state_and_source();
        let (_stop, mut stopped) = watch::channel(false);
        let mut binding = binding(&self.window, self.port.clone(), self.kind);
        binding.error_window = self.error_window;
        let mut delivered = Vec::new();
        let pump = RelayExecutor::pump_data(
            &state,
            &self.consumer,
            activation(1),
            &mut source,
            &mut stopped,
            binding,
        );
        tokio::pin!(pump);
        let pumped = loop {
            tokio::select! {
                biased;
                pumped = &mut pump => break pumped,
                item = self.stream.next() => {
                    let ResultDelivery::Segment(segment) = item.unwrap().unwrap() else {
                        panic!("only segments are delivered here");
                    };
                    delivered.push(segment.body().to_vec());
                    segment.complete();
                }
            }
        };
        (pumped, delivered, self.port)
    }

    async fn succeed(self) -> (Vec<u64>, u64) {
        let (pumped, delivered, port) = self.run().await;
        let (end, _, summary) = pumped.ok().unwrap().unwrap();
        assert_eq!(delivered, [FIRST, SECOND], "each segment arrives once");
        assert_eq!(summary.accepted_packets, 2);
        assert_eq!(summary.delivered_through, Some(1));
        (wanted(&port), end.output_rows)
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_read_asks_for_the_same_segment_and_delivers_it_once() {
    // Before the first row is visible, and after it.
    for (script, expected) in [
        (vec![lost()], [1, 1, 2]),
        (vec![Scripted::Outcome, lost()], [1, 2, 2]),
    ] {
        let relay = Relay::new(KIND, two_segments()).await;
        relay.port.script(script);
        assert_eq!(relay.succeed().await, (expected.to_vec(), 2));
    }
}

#[tokio::test(start_paused = true)]
async fn an_internal_result_survives_a_lost_read() {
    use novarocks_result_types::{DeleteVerificationCounts, InternalResultDomain};
    let kind = RootOutputKind::InternalFacts(InternalResultDomain::DeleteVerificationV1);
    let body = DeleteVerificationCounts::try_new(37, 35, 2, 0x1234)
        .unwrap()
        .encode_receipt();
    let end = RootResultEnd {
        sequence: id(2),
        output_rows: 1,
    };
    let body = bytes::Bytes::copy_from_slice(&body);
    let data = RootResultData::try_new(kind, id(1), body.clone(), Some(end)).unwrap();
    let relay = Relay::new(kind, vec![RootReadOutcome::Data(data)]).await;
    relay.port.script([lost()]);
    let (pumped, delivered, port) = relay.run().await;
    let (actual, _, summary) = pumped.ok().unwrap().unwrap();
    assert_eq!(actual, end);
    assert_eq!(delivered, [body]);
    assert_eq!(summary.accepted_packets, 1);
    assert_eq!(wanted(&port), [1, 1]);
}

#[tokio::test(start_paused = true)]
async fn a_lasting_outage_ends_with_the_first_failure_past_the_window() {
    let window = Duration::from_secs(5);
    let mut relay = Relay::new(KIND, two_segments()).await;
    relay.error_window = window;
    let reported = |n: usize| {
        let reason = if n.is_multiple_of(2) {
            QueryFailureReason::TransportDeadline
        } else {
            QueryFailureReason::BackendLost
        };
        failure(reason, &format!("failure {n}"))
    };
    relay
        .port
        .script((1..100).map(|n| Scripted::Fail(RootResultFetchFailure::transient(reported(n)))));
    let began = Instant::now();
    let (pumped, delivered, port) = relay.run().await;
    let error = pumped.err().expect("the outage outlasts the window");
    // The longest backoff is 1.2 s, so the previous failure was inside it.
    let elapsed = began.elapsed();
    assert!(elapsed >= window && elapsed < window + Duration::from_millis(1200));
    let last = reported(port.requests().len());
    assert_eq!(error.error.execution_failure(), Some(&last));
    assert_eq!(error.original_attempt_failure.as_deref(), Some(&last));
    assert!(delivered.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_short_window_still_tolerates_two_failures() {
    let mut relay = Relay::new(KIND, two_segments()).await;
    relay.error_window = Duration::from_millis(1);
    relay.port.script([lost(), lost()]);
    assert_eq!(relay.succeed().await, (vec![1, 1, 1, 2], 2));

    let mut relay = Relay::new(KIND, two_segments()).await;
    relay.error_window = Duration::from_millis(1);
    relay.port.script([lost(), lost(), lost()]);
    let (pumped, _, port) = relay.run().await;
    assert!(pumped.is_err());
    assert_eq!(wanted(&port), [1, 1, 1]);
}

#[tokio::test(start_paused = true)]
async fn an_answer_without_data_restarts_the_window() {
    let mut outcomes = two_segments();
    outcomes.insert(0, RootReadOutcome::NotReady);
    let mut relay = Relay::new(KIND, outcomes).await;
    // Three failures in a row would give up here.
    relay.error_window = Duration::from_millis(1);
    relay
        .port
        .script([lost(), lost(), Scripted::Outcome, lost(), lost()]);
    assert_eq!(relay.succeed().await, (vec![1, 1, 1, 1, 1, 1, 2], 2));
}

#[tokio::test(start_paused = true)]
async fn a_deferral_is_not_a_failure() {
    let mut relay = Relay::new(KIND, two_segments()).await;
    relay.error_window = Duration::from_millis(1);
    relay
        .port
        .script([lost(), lost(), Scripted::Defer, lost(), lost()]);
    assert_eq!(relay.succeed().await, (vec![1, 1, 1, 1, 1, 1, 2], 2));
}

#[tokio::test(start_paused = true)]
async fn backoff_neither_blocks_the_previous_delivery_nor_ends_with_its_receipt() {
    let relay = Relay::new(KIND, two_segments()).await;
    relay.port.script([Scripted::Outcome, lost()]);
    let Relay {
        window,
        consumer,
        mut stream,
        port,
        ..
    } = relay;
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), KIND),
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    let ResultDelivery::Segment(first) = stream.next().await.unwrap().unwrap() else {
        panic!("first original segment expected");
    };
    assert_eq!(port.requests(), [(Some(1), 0), (Some(2), 0)]);
    first.complete();
    assert!(poll_once(pump.as_mut()).await.is_pending());
    assert_eq!(
        port.requests().len(),
        2,
        "the receipt does not end the wait"
    );
    // The next read carries that receipt once the backoff is over.
    tokio::time::advance(Duration::from_millis(121)).await;
    assert!(poll_once(pump.as_mut()).await.is_pending());
    assert_eq!(port.requests()[2..], [(Some(2), 1)]);
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_backoff_returns_without_another_read() {
    let relay = Relay::new(KIND, two_segments()).await;
    relay.port.script([lost()]);
    let (state, mut source) = state_and_source();
    let (stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &relay.consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&relay.window, relay.port.clone(), KIND),
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    stop.send_replace(true);
    assert!(matches!(
        poll_once(pump.as_mut()).await,
        Poll::Ready(Ok(None))
    ));
    drop(pump);
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(wanted(&relay.port), [1]);
}

#[tokio::test(start_paused = true)]
async fn a_failure_that_cannot_heal_is_reported_after_one_read() {
    for reason in [
        QueryFailureReason::TransportRefused,
        QueryFailureReason::ResultProtocol,
        QueryFailureReason::TransportCapacity,
        QueryFailureReason::BackendLost,
    ] {
        let relay = Relay::new(KIND, two_segments()).await;
        let input = failure(reason, "cannot heal");
        relay
            .port
            .script([Scripted::Fail(RootResultFetchFailure::fatal(input.clone()))]);
        let (pumped, _, port) = relay.run().await;
        let error = pumped.err().expect("a fatal failure ends the relay");
        assert_eq!(error.error.execution_failure(), Some(&input));
        assert_eq!(wanted(&port), [1]);
    }
    // The Worker's own refusal arrives as a valid reply and keeps its cause.
    let relay = Relay::new(KIND, two_segments()).await;
    let fact = novarocks_execution_types::failure::FailureFact::new(
        FailureClass::Invariant,
        QueryFailureReason::ResultProtocol.failure_fact().reason(),
    );
    relay.port.script([Scripted::Refuse(fact)]);
    let (pumped, _, port) = relay.run().await;
    let error = pumped.err().expect("a refusal ends the relay");
    assert_eq!(error.error.execution_failure().unwrap().fact(), fact);
    assert_eq!(wanted(&port), [1]);
}

#[tokio::test(start_paused = true)]
async fn losing_the_third_reply_retries_only_that_segment_after_the_second_receipt() {
    const THIRD: &[u8] = &[1, 0, 0, 0, b'c'];
    let relay = Relay::new(
        KIND,
        vec![
            rows(1, FIRST, None),
            rows(2, SECOND, None),
            rows(3, THIRD, Some((4, 3))),
        ],
    )
    .await;
    relay
        .port
        .script([Scripted::Outcome, Scripted::Outcome, lost()]);
    let (pumped, delivered, port) = relay.run().await;
    let (end, ack, summary) = pumped.unwrap().unwrap();
    assert_eq!(
        port.requests(),
        [(Some(1), 0), (Some(2), 0), (Some(3), 1), (Some(3), 2)]
    );
    assert_eq!(delivered, [FIRST, SECOND, THIRD]);
    assert_eq!(summary.accepted_packets, 3);
    assert_eq!(summary.delivered_through, Some(2));
    assert_eq!(end.sequence, id(4));
    assert_eq!(end.output_rows, 3);
    assert!(ack.is_some());
}
