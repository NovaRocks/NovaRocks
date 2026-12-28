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

mod carrier_kind;
mod read_retry;

use super::*;
use crate::PlanSeal;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use std::{future::Future, pin::Pin, task::Poll};

fn activation(n: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(
        17,
        QueryExecutionId::new(QueryId::new(19, 23), AttemptId::new(n).unwrap()).unwrap(),
        n + 1,
    )
}
fn id(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}
fn pending() -> (State, oneshot::Receiver<RelayResponse>) {
    let (reply, receiver) = oneshot::channel();
    let mut state = State {
        next: 2,
        attempt: None,
        pending: BTreeMap::new(),
        stopped: false,
        supervision: None,
    };
    state.pending.insert(
        LogicalRequestToken::new(id(1)),
        Pending {
            source: LogicalSourceId::new(id(7)),
            activation: activation(1),
            reply,
        },
    );
    (state, receiver)
}
async fn poll_once<F: Future + ?Sized>(mut f: Pin<&mut F>) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(f.as_mut().poll(cx))).await
}
#[tokio::test]
async fn reply_checks_source_token_and_activation_before_consuming_original_position() {
    let (mut state, mut receiver) = pending();
    for (source, token, activation) in [
        (
            LogicalSourceId::new(id(8)),
            LogicalRequestToken::new(id(1)),
            activation(1),
        ),
        (
            LogicalSourceId::new(id(7)),
            LogicalRequestToken::new(id(2)),
            activation(1),
        ),
        (
            LogicalSourceId::new(id(7)),
            LogicalRequestToken::new(id(1)),
            activation(2),
        ),
    ] {
        assert!(
            consume_reply(&mut state, source, token, activation, RelayResponse::Opened).is_err()
        );
        assert!(poll_once(Pin::new(&mut receiver)).await.is_pending());
        assert_eq!(state.pending.len(), 1);
    }
    consume_reply(
        &mut state,
        LogicalSourceId::new(id(7)),
        LogicalRequestToken::new(id(1)),
        activation(1),
        RelayResponse::Opened,
    )
    .unwrap();
    assert!(matches!(receiver.await.unwrap(), RelayResponse::Opened));
    assert!(state.pending.is_empty());
}
#[test]
fn late_reply_after_stopped_wait_still_consumes_exact_original_position() {
    let (mut state, receiver) = pending();
    drop(receiver);
    consume_reply(
        &mut state,
        LogicalSourceId::new(id(7)),
        LogicalRequestToken::new(id(1)),
        activation(1),
        RelayResponse::Applied,
    )
    .unwrap();
    assert!(state.pending.is_empty());
    assert!(
        consume_reply(
            &mut state,
            LogicalSourceId::new(id(7)),
            LogicalRequestToken::new(id(1)),
            activation(1),
            RelayResponse::Applied
        )
        .is_err()
    );
}
#[tokio::test]
async fn stop_latch_is_level_triggered_before_and_after_subscription() {
    let (sender, mut receiver) = watch::channel(false);
    let mut waiting = Box::pin(stopped(&mut receiver));
    assert!(poll_once(waiting.as_mut()).await.is_pending());
    sender.send_replace(true);
    waiting.await;
    let mut late = sender.subscribe();
    stopped(&mut late).await;
}
#[test]
fn typed_fetch_failure_preserves_original_attempt_failure() {
    let original = protocol("original root transport failure");
    let input = original.execution_failure().unwrap().clone();
    let projected = fetch_report(RootResultFetchFailure::fatal(input.clone()));
    assert_eq!(projected.error, original);
    assert_eq!(projected.original_attempt_failure.as_deref(), Some(&input));
}

use novarocks_execution_types::{StageId, TaskId};
use novarocks_execution_types::{
    TaskIdentity,
    root_result::{
        RootReadOutcome, RootReadRefusal, RootReadResponse, RootResultData, RootResultReply,
    },
};
use novarocks_query_admission::AdmissionConfig;
use novarocks_query_results::ResultWindowGrant;
use novarocks_result_types::{ClientRowProfile, RootOutputKind, RootProfileId, RootProfileV1};
use novarocks_statement_context::deadlines::AdmittedQuery;
use novarocks_statement_context::deadlines::StatementService;
use std::{collections::VecDeque, time::Duration};

struct OriginalWindow {
    _control: StatementService,
    _work: AdmittedQuery,
    window: ResultWindowGrant,
}
fn original_window(kind: RootOutputKind) -> OriginalWindow {
    let control =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    control.admission.open();
    let class = if kind == RootOutputKind::ClientRows {
        ResultWindowClass::Client
    } else {
        ResultWindowClass::Internal
    };
    let (work, window) = control.test_window(class);
    OriginalWindow {
        _control: control,
        _work: work,
        window,
    }
}
fn original_root() -> TaskIdentity {
    TaskIdentity::new(
        activation(1).execution(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
fn profile() -> ClientRowProfile {
    ClientRowProfile::try_new(RootProfileV1::SEGMENT_BYTES, 1 << 20).unwrap()
}
fn carrier(kind: RootOutputKind) -> novarocks_logical_execution::start::RootCarrier {
    novarocks_logical_execution::start::RootCarrier {
        kind,
        client_rows: (kind == RootOutputKind::ClientRows).then(profile),
    }
}
async fn original_consumer(kind: RootOutputKind) -> (ConsumerExecutor, QueryResultStream) {
    let plan =
        PlanSeal::Version(novarocks_physical_plan::PlanVersionId::try_new([37; 16]).unwrap());
    let owner = ConsumerExecutor::new_client(
        activation(1),
        ResultSchema::new(Vec::<ResultField>::new()),
        carrier(kind),
        plan,
        std::num::NonZeroUsize::MIN,
        None,
    )
    .unwrap();
    owner
        .execute(
            novarocks_logical_execution::effect::ConsumerEffect::ExposeOutput {
                activation: activation(1),
            },
        )
        .await;
    let mut stream = owner.take_exposed_output().unwrap();
    stream.begin_schema().unwrap().complete();
    (owner, stream)
}
/// What one read gets instead of the next outcome.
enum Scripted {
    Outcome,
    Defer,
    Fail(RootResultFetchFailure),
    Refuse(novarocks_execution_types::failure::FailureFact),
}
struct Port {
    /// Consumed one per read. Reads past its end take the next outcome.
    script: Mutex<VecDeque<Scripted>>,
    hold_second: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    requests: Mutex<Vec<(Option<u64>, u64)>>,
    outcomes: Mutex<VecDeque<RootReadOutcome>>,
}
impl Port {
    fn new(outcomes: Vec<RootReadOutcome>) -> Arc<Self> {
        Arc::new(Self {
            script: Mutex::new(VecDeque::new()),
            hold_second: Mutex::new(None),
            requests: Mutex::new(Vec::new()),
            outcomes: Mutex::new(outcomes.into()),
        })
    }
    fn script(&self, answers: impl IntoIterator<Item = Scripted>) {
        self.script.lock().unwrap().extend(answers);
    }
    fn requests(&self) -> Vec<(Option<u64>, u64)> {
        self.requests.lock().unwrap().clone()
    }
}
impl BoundedRootReadPort for Port {
    fn read(
        &self,
        request: RootResultRead,
        physical_guard: novarocks_query_results::ResultWindowAlias,
    ) -> LogicalFuture<'static, Result<RetainedRootReply, RootResultFetchFailure>> {
        self.requests
            .lock()
            .unwrap()
            .push((request.wanted().map(|n| n.get()), request.consumed()));
        let scripted = self.script.lock().unwrap().pop_front();
        let outcome = || {
            self.outcomes
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(RootReadOutcome::NotReady)
        };
        let gate = if request.wanted() == NonZeroU64::new(2) {
            self.hold_second.lock().unwrap().take()
        } else {
            None
        };
        let response = match scripted {
            Some(Scripted::Fail(failure)) => return Box::pin(std::future::ready(Err(failure))),
            Some(Scripted::Defer) => {
                use novarocks_execution_types::root_result::{RootReadDeferral, RootReadDeferred};
                RootReadResponse::Deferred(RootReadDeferred::for_request(
                    &request,
                    RootReadDeferral::Preparing,
                ))
            }
            Some(Scripted::Refuse(fact)) => {
                RootReadResponse::Refused(Box::new(RootReadRefusal::for_request(
                    &request,
                    fact,
                    novarocks_execution_types::SafeDetail::truncating("the Worker's own refusal"),
                )))
            }
            Some(Scripted::Outcome) | None => RootReadResponse::Reply(RootResultReply {
                root_task: request.root_task(),
                profile: request.profile(),
                kind: request.kind(),
                accepted_consumed: request.consumed(),
                outcome: outcome(),
            }),
        };
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.await.unwrap();
            }
            RetainedRootReply::try_new(response, physical_guard, 64 * 1024).map_err(|_| {
                RootResultFetchFailure::fatal(
                    protocol("test reply retention failed")
                        .execution_failure()
                        .unwrap()
                        .clone(),
                )
            })
        })
    }
}
struct Source {
    state: Arc<Mutex<State>>,
    requests: Arc<Mutex<Vec<RelayRequest>>>,
}
impl LogicalFactSource for Source {
    fn id(&self) -> LogicalSourceId {
        LogicalSourceId::new(id(7))
    }
    fn send(
        &mut self,
        fact: LogicalHostFact,
    ) -> LogicalFuture<'_, Result<(), LogicalSourceClosed>> {
        Box::pin(async move {
            let LogicalHostFact::Relay {
                token,
                activation,
                request,
            } = fact
            else {
                panic!("relay fact expected");
            };
            let reply = matches!(request, RelayRequest::RequestVisibility)
                .then_some(RelayResponse::VisibilityGranted);
            self.requests.lock().unwrap().push(request);
            if let Some(response) = reply {
                consume_reply(
                    &mut self.state.lock().unwrap(),
                    self.id(),
                    token,
                    activation,
                    response,
                )
                .unwrap();
            }
            Ok(())
        })
    }
}
fn state_and_source() -> (Arc<Mutex<State>>, Source) {
    let state = Arc::new(Mutex::new(State {
        next: 1,
        attempt: None,
        pending: BTreeMap::new(),
        stopped: false,
        supervision: None,
    }));
    let source = Source {
        state: Arc::clone(&state),
        requests: Arc::new(Mutex::new(Vec::new())),
    };
    (state, source)
}
fn binding(window: &OriginalWindow, port: Arc<Port>, kind: RootOutputKind) -> RootRelayBinding {
    RootRelayBinding {
        port,
        frontier: crate::delivery::RootRelayFrontier::new(
            original_root(),
            RootProfileId::V1,
            kind,
            carrier(kind).client_rows,
        )
        .unwrap(),
        window: window.window.retain_alias(),
        max_wait: Duration::from_millis(1),
        error_window: Duration::from_secs(60),
    }
}
fn rows(sequence: u64, body: &'static [u8], end: Option<(u64, u64)>) -> RootReadOutcome {
    RootReadOutcome::Data(
        RootResultData::try_new(
            RootOutputKind::ClientRows,
            id(sequence),
            bytes::Bytes::from_static(body),
            end.map(|(sequence, output_rows)| RootResultEnd {
                sequence: id(sequence),
                output_rows,
            }),
        )
        .unwrap(),
    )
}
#[tokio::test]
async fn relay_prefetches_one_segment_and_waits_for_original_receipts_before_end() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![
        rows(1, &[5, 0, 0, 0, b'a', b'b'], None),
        rows(2, &[b'c', b'd', b'e', 1, 0, 0, 0, b'f'], Some((3, 2))),
    ]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    let ResultDelivery::Segment(first) = stream.next().await.unwrap().unwrap() else {
        panic!("first original segment expected");
    };
    assert_eq!(first.rows(), 0);
    assert_eq!(port.requests(), vec![(Some(1), 0), (Some(2), 0)]);
    assert!(poll_once(pump.as_mut()).await.is_pending());
    assert_eq!(port.requests().len(), 2);
    first.complete();
    assert!(poll_once(pump.as_mut()).await.is_pending());
    let ResultDelivery::Segment(second) = stream.next().await.unwrap().unwrap() else {
        panic!("second original segment expected");
    };
    assert_eq!(second.rows(), 2);
    assert!(poll_once(pump.as_mut()).await.is_pending());
    second.complete();
    let (end, ack, summary) = pump.await.unwrap().unwrap();
    assert_eq!(end.output_rows, 2);
    assert_eq!(summary.accepted_packets, 2);
    assert_eq!(summary.delivered_through, Some(1));
    assert!(ack.is_some());
    assert_eq!(
        port.requests(),
        vec![(Some(1), 0), (Some(2), 0)],
        "optional ACK factory waits for core success"
    );
}
#[tokio::test]
async fn not_ready_prefetch_retries_only_after_an_actual_receipt_before_deadline() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![
        rows(1, &[5, 0, 0, 0, b'a', b'b'], None),
        RootReadOutcome::NotReady,
        rows(2, &[b'c', b'd', b'e', 1, 0, 0, 0, b'f'], Some((3, 2))),
    ]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let mut original = binding(&window, port.clone(), kind);
    original.max_wait = Duration::from_secs(1);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        original,
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    let ResultDelivery::Segment(first) = stream.next().await.unwrap().unwrap() else {
        panic!("first original segment expected");
    };
    assert_eq!(first.rows(), 0);
    assert_eq!(port.requests(), vec![(Some(1), 0), (Some(2), 0)]);
    assert!(poll_once(pump.as_mut()).await.is_pending());
    assert_eq!(port.requests().len(), 2);
    first.complete();
    assert!(poll_once(pump.as_mut()).await.is_pending());
    assert_eq!(
        port.requests(),
        vec![(Some(1), 0), (Some(2), 0), (Some(2), 1)]
    );
    let ResultDelivery::Segment(second) = stream.next().await.unwrap().unwrap() else {
        panic!("second original segment expected");
    };
    assert_eq!(second.rows(), 2);
    assert!(poll_once(pump.as_mut()).await.is_pending());
    second.complete();
    let (end, ack, summary) = pump.await.unwrap().unwrap();
    assert_eq!(end.output_rows, 2);
    assert_eq!(summary.accepted_packets, 2);
    assert_eq!(summary.delivered_through, Some(1));
    assert!(ack.is_some());
    assert_eq!(
        port.requests(),
        vec![(Some(1), 0), (Some(2), 0), (Some(2), 1)],
        "optional ACK factory waits for core success"
    );
}
#[test]
fn only_progress_after_not_ready_shortens_a_read_wait() {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let wait = ReadRetry {
        deadline,
        advance_after: Some(4),
    };
    assert!(!wait.ready(4));
    assert!(wait.ready(5));
    assert!(
        !ReadRetry {
            deadline,
            advance_after: None
        }
        .ready(5)
    );
    assert!(
        ReadRetry {
            deadline: tokio::time::Instant::now(),
            advance_after: None
        }
        .ready(4)
    );
}

#[tokio::test]
async fn root_withdrawal_requests_exact_control_and_stops_all_read_and_ack() {
    let kind = RootOutputKind::CountOnly;
    let window = original_window(kind);
    let (consumer, _stream) = original_consumer(kind).await;
    let port = Port::new(vec![RootReadOutcome::AwaitTerminalControl]);
    let (state, mut source) = state_and_source();
    let observed = source.requests.clone();
    let (stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    assert!(
        matches!(observed.lock().unwrap().as_slice(), [RelayRequest::RootWithdrawn { root }] if root.query_execution_id() == activation(1).execution())
    );
    assert!(poll_once(pump.as_mut()).await.is_pending());
    assert_eq!(port.requests(), vec![(Some(1), 0)]);
    stop.send_replace(true);
    assert!(pump.await.unwrap().is_none());
    assert_eq!(port.requests(), vec![(Some(1), 0)]);
}
#[tokio::test]
async fn stop_retains_actual_delivery_and_validated_prefetch_without_ack() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![
        rows(1, &[1, 0, 0, 0, b'a'], None),
        rows(2, &[1, 0, 0, 0, b'b'], Some((3, 2))),
    ]);
    let (state, mut source) = state_and_source();
    let (stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    let ResultDelivery::Segment(held) = stream.next().await.unwrap().unwrap() else {
        panic!("held original segment expected");
    };
    state.lock().unwrap().stopped = true;
    stop.send_replace(true);
    assert!(
        poll_once(pump.as_mut()).await.is_pending(),
        "Stop must retain the original delivered receipt"
    );
    assert_eq!(port.requests(), vec![(Some(1), 0), (Some(2), 0)]);
    held.complete();
    assert!(pump.await.unwrap().is_none());
    assert_eq!(port.requests(), vec![(Some(1), 0), (Some(2), 0)]);
}
#[tokio::test]
async fn malformed_rows_and_end_mismatch_are_refused_before_delivery_or_ack() {
    for outcome in [
        rows(1, &[1, 0, 0, 0], None),
        rows(1, &[1, 0, 0, 0, b'a', 1, 0, 0, 0], None),
        rows(1, &[2, 0, 0, 0, b'a'], Some((2, 1))),
        rows(1, &[1, 0, 0, 0, b'a'], Some((2, 2))),
    ] {
        let kind = RootOutputKind::ClientRows;
        let window = original_window(kind);
        let (consumer, mut stream) = original_consumer(kind).await;
        let port = Port::new(vec![outcome]);
        let (state, mut source) = state_and_source();
        let (_stop, mut stopped) = watch::channel(false);
        let failure = RelayExecutor::pump_data(
            &state,
            &consumer,
            activation(1),
            &mut source,
            &mut stopped,
            binding(&window, port.clone(), kind),
        )
        .await
        .err()
        .unwrap();
        assert!(failure.error.execution_failure().is_some());
        assert_eq!(port.requests(), vec![(Some(1), 0)]);
        let mut next = Box::pin(stream.next());
        assert!(poll_once(next.as_mut()).await.is_pending());
    }
}
#[tokio::test]
async fn a_damaged_later_segment_exposes_no_prefix_and_acknowledges_nothing() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![
        rows(1, &[3, 0, 0, 0, b'a'], None),
        // The continuation completes a row before the damaged prefix.
        rows(2, &[b'b', b'c', 0, 0, 0, 0, b'd'], None),
    ]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let failure = RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    )
    .await
    .err()
    .unwrap();
    assert_eq!(
        failure.error.execution_failure().unwrap().fact(),
        novarocks_result_types::ClientBodyError::InvalidRowLength.failure_fact()
    );
    assert_eq!(port.requests(), vec![(Some(1), 0), (Some(2), 0)]);
    let ResultDelivery::Segment(first) = stream.next().await.unwrap().unwrap() else {
        panic!("the complete first segment was already queued");
    };
    assert_eq!(first.rows(), 0);
    let [Some(delivering), None] = first.resident_window().unwrap().freeze() else {
        panic!("the damaged segment must not enter the resident window");
    };
    assert_eq!(delivering.sequence(), id(1));
    let mut next = Box::pin(stream.next());
    assert!(poll_once(next.as_mut()).await.is_pending());
}
#[tokio::test]
async fn original_delivery_failure_never_advances_ack_frontier() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![rows(1, &[1, 0, 0, 0, b'a'], Some((2, 1)))]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    let ResultDelivery::Segment(original) = stream.next().await.unwrap().unwrap() else {
        panic!("original segment expected");
    };
    let error = protocol("original writer failure");
    original.fail(error.clone());
    assert_eq!(pump.await.err().unwrap().error, error);
    assert_eq!(port.requests(), vec![(Some(1), 0)]);
}
#[tokio::test]
async fn count_only_preserves_original_end_rows_without_data_or_optional_ack() {
    let kind = RootOutputKind::CountOnly;
    let window = original_window(kind);
    let (consumer, _stream) = original_consumer(kind).await;
    let original = RootResultEnd {
        sequence: id(1),
        output_rows: 42,
    };
    let port = Port::new(vec![RootReadOutcome::End(original)]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let (end, ack, summary) = RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(end, original);
    assert_eq!(summary.accepted_packets, 0);
    assert_eq!(summary.delivered_through, None);
    assert!(ack.is_some());
    assert_eq!(port.requests(), vec![(Some(1), 0)]);
}
#[tokio::test]
async fn forged_end_sequence_cannot_fill_its_own_delivery_summary() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![
        rows(1, &[1, 0, 0, 0, b'a'], None),
        RootReadOutcome::End(RootResultEnd {
            sequence: id(3),
            output_rows: 1,
        }),
    ]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    ));
    // The independent frontier has accepted one packet; an End claiming two
    // packets is refused before any End summary can be emitted to the core.
    assert!(matches!(
        poll_once(pump.as_mut()).await,
        Poll::Ready(Err(_))
    ));
    let mut queued = Box::pin(stream.next());
    if let Poll::Ready(Ok(Some(ResultDelivery::Segment(original)))) =
        poll_once(queued.as_mut()).await
    {
        original.complete();
    }
    assert!(port.requests().iter().all(|(_, consumed)| *consumed == 0));
}
#[tokio::test]
async fn foreign_scope_and_wrong_window_class_are_refused_before_first_read() {
    let kind = RootOutputKind::ClientRows;
    let first = original_window(kind);
    let foreign = original_window(kind);
    let (consumer, _stream) = original_consumer(kind).await;
    let port = Port::new(Vec::new());
    let scope = first._work.statement.clone();
    let mut original = binding(&foreign, port.clone(), kind);
    assert!(validate_binding(&scope, &consumer, activation(1), &original).is_err());
    let wrong = scope.results().local();
    original.window = wrong.retain_alias();
    assert!(validate_binding(&scope, &consumer, activation(1), &original).is_err());
    assert!(port.requests().is_empty());
}
#[tokio::test]
async fn delete_verification_preserves_actual_end_count_after_receipt() {
    use novarocks_result_types::{DeleteVerificationCounts, InternalResultDomain};
    let kind = RootOutputKind::InternalFacts(InternalResultDomain::DeleteVerificationV1);
    let body = DeleteVerificationCounts::try_new(37, 35, 2, 0x1234)
        .unwrap()
        .encode_receipt();
    let outcome = RootReadOutcome::Data(
        RootResultData::try_new(
            kind,
            id(1),
            bytes::Bytes::copy_from_slice(&body),
            Some(RootResultEnd {
                sequence: id(2),
                output_rows: 1,
            }),
        )
        .unwrap(),
    );
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![outcome]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let mut pump = Box::pin(RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    ));
    assert!(poll_once(pump.as_mut()).await.is_pending());
    let ResultDelivery::Segment(original) = stream.next().await.unwrap().unwrap() else {
        panic!("original verification segment expected");
    };
    assert_eq!(original.rows(), 0);
    original.complete();
    let (end, _, summary) = pump.await.unwrap().unwrap();
    assert_eq!(end.output_rows, 1);
    assert_eq!(summary.accepted_packets, 1);
    assert_eq!(summary.delivered_through, Some(0));
    assert_eq!(port.requests(), vec![(Some(1), 0)]);
}
#[tokio::test]
async fn a_gapped_packet_is_refused_without_delivery_or_ack() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, _stream) = original_consumer(kind).await;
    let port = Port::new(vec![rows(2, &[1, 0, 0, 0, b'a'], None)]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    assert!(
        RelayExecutor::pump_data(
            &state,
            &consumer,
            activation(1),
            &mut source,
            &mut stopped,
            binding(&window, port.clone(), kind)
        )
        .await
        .is_err()
    );
    assert_eq!(port.requests(), vec![(Some(1), 0)]);
}

struct BlockingRead {
    original: Option<novarocks_query_results::ResultWindowAlias>,
    entered: Option<std::sync::mpsc::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}
impl Future for BlockingRead {
    type Output = Result<RetainedRootReply, RootResultFetchFailure>;
    fn poll(self: Pin<&mut Self>, _: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        Poll::Pending
    }
}
impl Drop for BlockingRead {
    fn drop(&mut self) {
        let _ = self.entered.take().unwrap().send(());
        self.release.recv_timeout(Duration::from_secs(5)).unwrap();
        self.original.take();
    }
}
#[tokio::test]
async fn cancelled_ordinary_read_keeps_original_window_until_future_drop_exits() {
    let OriginalWindow {
        _control,
        _work,
        window,
    } = original_window(RootOutputKind::ClientRows);
    let capacity = _work.statement.observation().results;
    let (entered, observed) = std::sync::mpsc::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let original = BlockingRead {
        original: Some(window.retain_alias()),
        entered: Some(entered),
        release: gate,
    };
    drop(window);
    #[expect(
        clippy::disallowed_methods,
        reason = "This test retains and joins the original blocking destructor so its response-window alias is checked through actual Drop exit."
    )]
    let drop_job = tokio::task::spawn_blocking(move || drop(original));
    observed.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(capacity.snapshot().held_positions.iter().sum::<usize>(), 1);
    release.send(()).unwrap();
    drop_job.await.unwrap();
    assert_eq!(capacity.snapshot().held_positions.iter().sum::<usize>(), 0);
    drop((_control, _work));
}
fn first_segment(reply: Arc<RetainedRootReply>) -> RootSegment {
    RootSegment::admit(
        reply,
        Some((
            profile(),
            novarocks_result_types::ClientRowStreamCursor::new(),
        )),
    )
    .unwrap()
}
async fn original_segment(
    window: &OriginalWindow,
    sequence: u64,
) -> (RootSegmentDelivery, ResultDeliveryReceipt) {
    let kind = RootOutputKind::ClientRows;
    let port = Port::new(vec![rows(sequence, &[1, 0, 0, 0, b'a'], None)]);
    let request = RootResultRead::try_new(
        original_root(),
        RootProfileId::V1,
        kind,
        Some(id(sequence)),
        sequence - 1,
        Duration::from_millis(1),
    )
    .unwrap();
    let reply = port
        .read(request, window.window.retain_alias())
        .await
        .unwrap();
    RootSegmentDelivery::new(
        activation(1).execution(),
        ResultPacketSequence::new(sequence - 1),
        first_segment(Arc::new(reply)),
    )
}
#[tokio::test]
async fn cancelled_delivery_waiter_recovers_same_receipt_and_durable_watermark() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let (delivery, receipt) = original_segment(&window, 1).await;
    let slot = consumer.reserve_segment(activation(1)).await.unwrap();
    let mut waiter = consumer.deliver_segment(activation(1), slot, delivery, receipt);
    assert!(poll_once(waiter.as_mut()).await.is_pending());
    drop(waiter);
    assert_eq!(consumer.delivered_through(activation(1)), None);
    let ResultDelivery::Segment(original) = stream.next().await.unwrap().unwrap() else {
        panic!("same original segment expected");
    };
    original.complete();
    consumer.settle_segment(activation(1)).await.unwrap();
    assert_eq!(consumer.delivered_through(activation(1)), Some(0));
    consumer.settle_segment(activation(1)).await.unwrap();
    assert_eq!(consumer.delivered_through(activation(1)), Some(0));
}
#[tokio::test]
async fn accepted_failure_beats_queued_segment_and_window_exits_with_actual_payload() {
    let kind = RootOutputKind::ClientRows;
    let OriginalWindow {
        _control,
        _work,
        window,
    } = original_window(kind);
    let capacity = _work.statement.observation().results;
    let fixture = OriginalWindow {
        _control,
        _work,
        window,
    };
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![rows(1, &[1, 0, 0, 0, b'a'], None)]);
    let request = RootResultRead::try_new(
        original_root(),
        RootProfileId::V1,
        kind,
        Some(id(1)),
        0,
        Duration::from_millis(1),
    )
    .unwrap();
    // Retain an actual alias of the same original payload, not another grant.
    // QueryResultStream::next rejects and destroys queued deliveries on failure;
    // that destruction cannot release a still-live alias of these same bytes.
    let physical_reply = Arc::new(
        port.read(request, fixture.window.retain_alias())
            .await
            .unwrap(),
    );
    let (delivery, receipt) = RootSegmentDelivery::new(
        activation(1).execution(),
        ResultPacketSequence::new(0),
        first_segment(Arc::clone(&physical_reply)),
    );
    let slot = consumer.reserve_segment(activation(1)).await.unwrap();
    let waiter = consumer.deliver_segment(activation(1), slot, delivery, receipt);
    drop(waiter);
    drop(fixture.window);
    let original = protocol("original accepted governed cancellation");
    consumer
        .execute(
            novarocks_logical_execution::effect::ConsumerEffect::PublishFailure(original.clone()),
        )
        .await;
    assert_eq!(capacity.snapshot().held_positions.iter().sum::<usize>(), 1);
    assert_eq!(stream.next().await.err(), Some(original));
    assert_eq!(
        capacity.snapshot().held_positions.iter().sum::<usize>(),
        1,
        "the rejected queue cannot release a live alias of the original payload"
    );
    drop(stream);
    assert_eq!(
        consumer.settle_segment(activation(1)).await.unwrap_err(),
        novarocks_logical_execution::failure::result_delivery_failed(),
    );
    assert_eq!(capacity.snapshot().held_positions.iter().sum::<usize>(), 1);
    assert_eq!(port.requests(), vec![(Some(1), 0)]);
    drop(physical_reply);
    assert_eq!(capacity.snapshot().held_positions.iter().sum::<usize>(), 0);
}
#[test]
fn failure_wrapper_preserves_unsupported_task_site_and_stop_observation() {
    use novarocks_coordination_types::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_execution_types::TaskFailurePhase;
    use novarocks_execution_types::failure::{
        FailureClass, FailureEvidence, FailureFact, FailureReason, domain,
    };
    use std::num::NonZeroU16;
    let reason = FailureReason::new(domain::LOCAL_COMPILER, NonZeroU16::MIN);
    let original = ExecutionFailureInput::new(
        FailureFact::new(FailureClass::Unsupported, reason),
        novarocks_execution_types::SafeDetail::truncating("original unsupported compiled shape"),
        ExecutionFailureSite::Task {
            identity: original_root(),
            phase: TaskFailurePhase::Preparation,
        },
    );
    let projected = fetch_report(RootResultFetchFailure::fatal(original.clone()));
    assert_eq!(
        projected.original_attempt_failure.as_deref(),
        Some(&original)
    );
    assert_eq!(projected.error.execution_failure(), Some(&original));
    let observed = ExecutionFailureInput::new(
        FailureFact::stop_observation(reason),
        novarocks_execution_types::SafeDetail::truncating("original authority stopped"),
        ExecutionFailureSite::Coordinator,
    );
    let projected = fetch_report(RootResultFetchFailure::fatal(observed.clone()));
    assert_eq!(projected.error.execution_failure(), Some(&observed));
    assert_eq!(
        projected
            .error
            .execution_failure()
            .unwrap()
            .fact()
            .evidence(),
        FailureEvidence::StopObservation
    );
}
#[tokio::test]
async fn failed_prefetch_keeps_held_delivery_unsettled_until_independent_stop_cleanup() {
    let kind = RootOutputKind::ClientRows;
    let window = original_window(kind);
    let (consumer, mut stream) = original_consumer(kind).await;
    let port = Port::new(vec![
        rows(1, &[1, 0, 0, 0, b'a'], None),
        RootReadOutcome::End(RootResultEnd {
            sequence: id(3),
            output_rows: 1,
        }),
    ]);
    let (state, mut source) = state_and_source();
    let (_stop, mut stopped) = watch::channel(false);
    let failed = RelayExecutor::pump_data(
        &state,
        &consumer,
        activation(1),
        &mut source,
        &mut stopped,
        binding(&window, port.clone(), kind),
    )
    .await;
    assert!(failed.is_err());
    assert!(
        !consumer.deliveries_settled(activation(1)),
        "a failed Start cannot certify the held original delivery"
    );
    let ResultDelivery::Segment(original) = stream.next().await.unwrap().unwrap() else {
        panic!("held original segment expected");
    };
    let mut cleanup = Box::pin(consumer.settle_deliveries(activation(1)));
    assert!(
        poll_once(cleanup.as_mut()).await.is_pending(),
        "cleanup must independently await the exact stable receipt"
    );
    assert_eq!(port.requests(), vec![(Some(1), 0), (Some(2), 0)]);
    original.complete();
    cleanup.await.unwrap();
    assert!(consumer.deliveries_settled(activation(1)));
    assert_eq!(consumer.delivered_through(activation(1)), Some(0));
    assert_eq!(
        port.requests(),
        vec![(Some(1), 0), (Some(2), 0)],
        "cleanup cannot issue a fresh data read or ACK"
    );
}

#[tokio::test]
async fn supervised_failure_drains_original_relay_reply_once_and_rejects_late_request() {
    let (state, mut source) = state_and_source();
    let held = Arc::new(Mutex::new(Vec::new()));
    struct HoldingSource(Arc<Mutex<Vec<LogicalHostFact>>>);
    impl LogicalFactSource for HoldingSource {
        fn id(&self) -> LogicalSourceId {
            LogicalSourceId::new(id(7))
        }
        fn send(
            &mut self,
            fact: LogicalHostFact,
        ) -> LogicalFuture<'_, Result<(), LogicalSourceClosed>> {
            Box::pin(async move {
                self.0.lock().unwrap().push(fact);
                Ok(())
            })
        }
    }
    let mut original = HoldingSource(held.clone());
    let mut request = Box::pin(relay_request(
        &state,
        &mut original,
        activation(1),
        RelayRequest::RequestVisibility,
    ));
    assert!(poll_once(request.as_mut()).await.is_pending());
    assert_eq!(held.lock().unwrap().len(), 1);
    let error = protocol("original relay owner failure");
    begin_supervised_failure(&state, error.clone());
    begin_supervised_failure(&state, protocol("secondary relay failure"));
    assert!(fail_one_supervised_request(&state));
    assert!(!fail_one_supervised_request(&state));
    assert!(matches!(request.await, Err(actual) if actual == error));
    assert!(
        matches!(relay_request(&state, &mut source, activation(1), RelayRequest::RequestVisibility).await,
        Err(actual) if actual == error)
    );
    assert!(state.lock().unwrap().pending.is_empty());
    assert!(
        source.requests.lock().unwrap().is_empty(),
        "no fresh source send after failure latch"
    );
}

#[tokio::test(start_paused = true)]
async fn timer_only_retry_obeys_deadline_and_stop_for_not_ready_and_deferred() {
    for deferred in [false, true] {
        let kind = RootOutputKind::ClientRows;
        let window = original_window(kind);
        let (consumer, _stream) = original_consumer(kind).await;
        let port = Port::new(vec![]);
        if deferred {
            port.script([Scripted::Defer]);
        }
        let (state, mut source) = state_and_source();
        let (stop, mut stopped) = watch::channel(false);
        let mut original = binding(&window, port.clone(), kind);
        original.max_wait = Duration::from_millis(100);
        let mut pump = Box::pin(RelayExecutor::pump_data(
            &state,
            &consumer,
            activation(1),
            &mut source,
            &mut stopped,
            original,
        ));
        assert!(poll_once(pump.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(99)).await;
        assert!(poll_once(pump.as_mut()).await.is_pending());
        assert_eq!(port.requests(), vec![(Some(1), 0)]);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(poll_once(pump.as_mut()).await.is_pending());
        assert_eq!(port.requests(), vec![(Some(1), 0); 2]);
        stop.send_replace(true);
        assert!(pump.await.unwrap().is_none());
        assert_eq!(port.requests().len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn receipt_before_or_simultaneous_with_prefetch_reply_retries_once_with_progress() {
    for simultaneous in [false, true] {
        let kind = RootOutputKind::ClientRows;
        let window = original_window(kind);
        let (consumer, mut stream) = original_consumer(kind).await;
        let port = Port::new(vec![
            rows(1, &[1, 0, 0, 0, b'a'], None),
            RootReadOutcome::NotReady,
        ]);
        let (release, gate) = tokio::sync::oneshot::channel();
        *port.hold_second.lock().unwrap() = Some(gate);
        let (state, mut source) = state_and_source();
        let (stop, mut stopped) = watch::channel(false);
        let mut pump = Box::pin(RelayExecutor::pump_data(
            &state,
            &consumer,
            activation(1),
            &mut source,
            &mut stopped,
            binding(&window, port.clone(), kind),
        ));
        assert!(poll_once(pump.as_mut()).await.is_pending());
        let ResultDelivery::Segment(first) = stream.next().await.unwrap().unwrap() else {
            panic!("first segment expected")
        };
        first.complete();
        if !simultaneous {
            assert!(poll_once(pump.as_mut()).await.is_pending());
            assert_eq!(port.requests(), vec![(Some(1), 0), (Some(2), 0)]);
        }
        release.send(()).unwrap();
        assert!(poll_once(pump.as_mut()).await.is_pending());
        assert_eq!(
            port.requests(),
            vec![(Some(1), 0), (Some(2), 0), (Some(2), 1)]
        );
        stop.send_replace(true);
        assert!(pump.await.unwrap().is_none());
    }
}

#[test]
fn stop_signal_is_visible_before_any_delivery_join() {
    let (mut state, _reply) = pending();
    let (stop, seen) = watch::channel(false);
    state.attempt = Some(Attempt {
        source: None,
        stop,
        started: true,
        cut: None,
        rejected_ack: None,
        rejected_consumer: None,
    });
    state.signal_stop();
    assert!(state.stopped && *seen.borrow());
    assert_eq!(state.pending.len(), 1);
}
