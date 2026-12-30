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

//! Inspect private publication cursors, concurrent pending facts and subscription generations.

use super::*;
use crate::exchange_data_plane::{RpcExchangeDataPlane, tests::Inputs};
use crate::rpc_ingress::RpcIngressOwnership;
#[cfg(novarocks_dev_controls)]
use novarocks_execution::runtime::exchange::{
    EXCHANGE_ROUTE_NOT_HELD, EndpointClose, ExchangeReceiveEndpoint, TestEventObserver,
};
use novarocks_execution_types::exchange_stream::{
    ExchangeBacklog, ExchangeBatchRange, ExchangeEnd, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_execution_types::{ExchangeSource, FragmentNodeId, TaskIdentity};
use tokio_stream::StreamExt;
const CONTROL_REPLY: usize = crate::TransportMessageLimits::DEFAULT.control_response_max_bytes;

/// Scripted stream states behind a real publisher. It holds no endpoint.
#[derive(Default)]
struct ScriptedStreams {
    states: Mutex<BTreeMap<ExchangeStreamIdentity, ExchangeStreamFacts>>,
    listener: Mutex<Option<PublisherListener>>,
}

#[derive(Default)]
struct DeliveryHold {
    entered: Notify,
    released: Mutex<bool>,
    changed: std::sync::Condvar,
}
impl DeliveryHold {
    fn block(&self) {
        self.entered.notify_one();
        let (released, _) = self
            .changed
            .wait_timeout_while(
                self.released.lock().unwrap(),
                Duration::from_secs(8),
                |released| !*released,
            )
            .unwrap();
        assert!(*released, "test decoder hold exceeded its failure watchdog");
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

impl ScriptedStreams {
    fn install(self: &Arc<Self>, observation: Option<&LaneShards>) -> Arc<ExchangeGrantPublisher> {
        let factory = ExchangeEndpointFactory::default();
        let publisher =
            ExchangeGrantPublisher::install(self.clone(), &factory, observation).unwrap();
        self.report_to(&publisher);
        publisher
    }
    fn report_to(&self, publisher: &Arc<ExchangeGrantPublisher>) {
        *self.listener.lock().unwrap() = Some(PublisherListener(Arc::downgrade(publisher)));
    }
    fn publish(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        self.states.lock().unwrap().insert(stream, facts);
        self.observe(stream, facts);
    }
    fn observe(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        if let Some(listener) = &*self.listener.lock().unwrap() {
            listener.changed(ExchangeStreamObservation { stream, facts });
        }
    }
    fn retire(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        self.states.lock().unwrap().remove(&stream);
        self.observe(stream, facts);
    }
}

impl ExchangeEndpoints for ScriptedStreams {
    fn find(
        &self,
        _: TaskIdentity,
        _: FragmentNodeId,
    ) -> Option<Arc<novarocks_execution::runtime::exchange::ExchangeReceiveEndpoint>> {
        None
    }
    fn open_streams(
        &self,
        source: WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation> {
        self.states
            .lock()
            .unwrap()
            .iter()
            .filter(|(stream, _)| {
                stream.source().task().worker_process_id() == source
                    && after.is_none_or(|after| **stream > after)
            })
            .take(limit)
            .map(|(&stream, &facts)| ExchangeStreamObservation { stream, facts })
            .collect()
    }
}

/// One real input that reads only `stream`.
#[cfg(novarocks_dev_controls)]
fn input_of(
    factory: &ExchangeEndpointFactory,
    stream: ExchangeStreamIdentity,
    observer: Option<Arc<dyn TestEventObserver>>,
) -> Arc<ExchangeReceiveEndpoint> {
    novarocks_execution_testkit::exchange::endpoint_from(
        factory,
        stream.destination(),
        stream.destination_node(),
        vec![stream.source()],
        observer,
    )
}

/// The facts of the one stream that an open input reads.
#[cfg(novarocks_dev_controls)]
fn live_facts(endpoint: &ExchangeReceiveEndpoint) -> ExchangeStreamFacts {
    let source = endpoint.sources()[0].task().worker_process_id();
    let mut open = Vec::new();
    endpoint.visit_open_streams(source, None, |observation| open.push(observation.facts));
    assert_eq!(open.len(), 1);
    open[0]
}

fn base_stream() -> ExchangeStreamIdentity {
    crate::exchange_transmitter::tests::unit_frame()
        .receiver
        .stream
}
fn sibling(base: ExchangeStreamIdentity, node: usize) -> ExchangeStreamIdentity {
    ExchangeStreamIdentity::try_new(
        ExchangeSource::new(base.source().task(), base.source().sender_ordinal()),
        base.destination(),
        FragmentNodeId::new(node as i32),
    )
    .unwrap()
}
pub(crate) fn facts(c: u64, g: u64) -> ExchangeStreamFacts {
    ExchangeStreamFacts {
        custody_through: c,
        credit_end_offset: g,
        ..Default::default()
    }
}
fn consumed_facts(final_sequence: u64, credit_end_offset: u64) -> ExchangeStreamFacts {
    let final_sequence = ExchangeUnitSequence::try_new(final_sequence).unwrap();
    ExchangeStreamFacts {
        observed_end_sequence: Some(final_sequence),
        receiver_closed: Some(ExchangeUnitCloseDisposition::Consumed { final_sequence }),
        ..facts(final_sequence.get(), credit_end_offset)
    }
}
pub(crate) fn unit_range(sequence: u64, start_offset: u64, wire_bytes: u64) -> ExchangeUnitRange {
    ExchangeUnitRange {
        sequence: ExchangeUnitSequence::try_new(sequence).unwrap(),
        start_offset,
        wire_bytes,
    }
}
pub(crate) fn backlog(range: ExchangeUnitRange) -> ExchangeBacklog {
    ExchangeBacklog {
        next_sequence: range.sequence,
        start_offset: range.start_offset,
        pending_wire_bytes: range.wire_bytes,
        head_wire_bytes: range.wire_bytes,
        following_wire_lengths: vec![],
    }
}
fn terminal_end(range: ExchangeUnitRange) -> ExchangeEnd {
    ExchangeEnd {
        sequence: range.sequence.checked_next().unwrap(),
        end_offset: range.end_offset().unwrap(),
    }
}
pub(crate) fn single_batch(range: ExchangeUnitRange) -> ExchangeBatchRange {
    ExchangeBatchRange {
        first: range.sequence,
        last: range.sequence,
    }
}
pub(crate) fn delivery(
    stream: ExchangeStreamIdentity,
    range: ExchangeUnitRange,
    payload: Bytes,
) -> codec::DecodedExchangeUnitFrame {
    codec::DecodedExchangeUnitFrame {
        stream,
        sender_count: 1,
        units: vec![codec::DecodedExchangeUnit { range, payload }],
        terminal_end: None,
        backlog: None,
    }
}
pub(crate) fn subscription(
    stream: ExchangeStreamIdentity,
    generation: u64,
) -> codec::DecodedExchangeGrantSubscription {
    codec::DecodedExchangeGrantSubscription {
        pair: ExchangeProcessPair::for_stream(stream),
        generation: NonZeroU64::new(generation).unwrap(),
    }
}
fn peer(stream: ExchangeStreamIdentity) -> Arc<ClientPeer> {
    Arc::new(ClientPeer {
        interrupt: Notify::new(),
        destination: RuntimeEndpoint::new("127.0.0.1", 9090).unwrap(),
        pair: ExchangeProcessPair::for_stream(stream),
        watches: Mutex::default(),
        generation: AtomicU64::new(2),
        stop: StopSource::new(),
    })
}

fn tagged_allocation_origin() -> novarocks_memory::lane::RecordRef {
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};

    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(1024, 8).unwrap();
    // SAFETY: this nonzero allocation is released below with this exact layout.
    let block = unsafe { allocator.alloc(layout) };
    assert!(!block.is_null());
    // SAFETY: the allocator initialized the tag after the requested bytes.
    let origin = unsafe { novarocks_memory::lane::RecordRef::read(block.add(layout.size())) };
    // SAFETY: release this one original block through the same allocator.
    unsafe { allocator.dealloc(block, layout) };
    origin
}

#[test]
fn feed_publication_uses_the_service_origin_inside_task_memory() {
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer, lane::RecordRef};
    use std::sync::OnceLock;
    use std::task::{Wake, Waker};
    use tokio_stream::Stream;

    #[derive(Default)]
    struct FeedWake(OnceLock<RecordRef>);
    impl Wake for FeedWake {
        fn wake(self: Arc<Self>) {
            self.0.set(tagged_allocation_origin()).unwrap();
        }
    }

    let manager = novarocks_worker_execution::execution_test_support::test_local_memory();
    let owner = manager.create_service_observation();
    let expected = owner.explicit_owner().reference().unwrap();
    let query = manager.open_query(ExternalRef::new(33, 54), None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let base = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    let publisher = port.install(Some(&owner));
    let mut stream = publisher
        .subscribe(subscription(base, 1), CONTROL_REPLY)
        .unwrap();
    let wake = Arc::new(FeedWake::default());
    let waker = Waker::from(wake.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(
        Pin::new(&mut stream).poll_next(&mut cx),
        Poll::Ready(Some(Ok(batch))) if batch.snapshot_complete
    ));
    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());

    task.run(|| {
        let caller = tagged_allocation_origin();
        assert_ne!(caller, expected);
        port.observe(base, facts(1, 1));
        assert_eq!(wake.0.get().copied(), Some(expected));
        assert_eq!(tagged_allocation_origin(), caller);
    })
    .unwrap();
    assert_eq!(query.accounted_bytes(), 0);
    let Poll::Ready(Some(Ok(delta))) = Pin::new(&mut stream).poll_next(&mut cx) else {
        panic!("the original peer feed did not receive the update");
    };
    let decoded =
        codec::decode_grant_batch(&delta, subscription(base, 1), FieldPath::root("test")).unwrap();
    assert_eq!(decoded.states[0].stream, base);
    assert_eq!(decoded.states[0].facts, facts(1, 1));
}

#[tokio::test]
async fn snapshot_pages_complete_before_retirement_and_coalesced_live_deltas() {
    let base = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    for node in 0..PAGE + 3 {
        port.states
            .lock()
            .unwrap()
            .insert(sibling(base, node), facts(0, 1));
    }
    let publisher = port.install(None);
    let mut stream = publisher
        .subscribe(subscription(base, 1), CONTROL_REPLY)
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert!(first.snapshot && !first.snapshot_complete);
    assert_eq!(first.states.len(), PAGE);
    let retired = sibling(base, 0);
    let terminal = ExchangeStreamFacts {
        receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
        ..facts(1, 1)
    };
    port.retire(retired, terminal);
    port.observe(retired, facts(0, 1));
    let second = stream.next().await.unwrap().unwrap();
    assert!(second.snapshot && !second.snapshot_complete);
    assert_eq!(second.states.len(), 3);
    let complete = stream.next().await.unwrap().unwrap();
    assert!(complete.snapshot && complete.snapshot_complete && complete.states.is_empty());
    let delta = stream.next().await.unwrap().unwrap();
    assert!(!delta.snapshot && !delta.snapshot_complete);
    let decoded =
        codec::decode_grant_batch(&delta, subscription(base, 1), FieldPath::root("test")).unwrap();
    assert_eq!(decoded.states.len(), 1);
    assert_eq!(decoded.states[0].stream, retired);
    assert_eq!(decoded.states[0].facts, terminal);
}

fn snapshot_size(
    request: codec::DecodedExchangeGrantSubscription,
    states: Vec<codec::DecodedExchangeStreamState>,
) -> usize {
    codec::encode_grant_batch(
        &codec::DecodedExchangeGrantBatch {
            generation: request.generation,
            snapshot: true,
            snapshot_complete: states.is_empty(),
            states,
        },
        request.pair,
        FieldPath::root("test"),
    )
    .unwrap()
    .encoded_len()
}

#[tokio::test]
async fn control_limit_splits_snapshots_and_deltas_without_losing_a_concurrent_update() {
    let base = base_stream();
    let streams = [sibling(base, 1), sibling(base, 2), sibling(base, 3)];
    let request = subscription(base, 1);
    let port = Arc::new(ScriptedStreams::default());
    let states = streams.map(|stream| {
        port.publish(stream, facts(1, 3));
        codec::DecodedExchangeStreamState {
            stream,
            facts: facts(1, 3),
        }
    });
    let limit = snapshot_size(request, vec![states[0]]);
    assert!(snapshot_size(request, states.to_vec()) > limit);
    let publisher = port.install(None);
    let mut stream = publisher.subscribe(request, limit).unwrap();
    for expected in states {
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.encoded_len(), limit);
        let decoded = codec::decode_grant_batch(&batch, request, FieldPath::root("test")).unwrap();
        assert!(decoded.snapshot && !decoded.snapshot_complete);
        assert_eq!(decoded.states, vec![expected]);
    }
    assert!(stream.next().await.unwrap().unwrap().snapshot_complete);
    for key in streams {
        port.publish(key, facts(2, 4));
    }
    let selected = stream.delta_page();
    port.publish(streams[0], facts(3, 5));
    let first = stream.publish(false, &selected).unwrap();
    assert!(first.encoded_len() <= limit);
    let decoded = codec::decode_grant_batch(&first, request, FieldPath::root("test")).unwrap();
    assert_eq!(decoded.states, vec![selected[0]]);
    for index in [1, 2, 0] {
        let batch = stream.next().await.unwrap().unwrap();
        assert!(!batch.snapshot && batch.encoded_len() <= limit);
        let decoded = codec::decode_grant_batch(&batch, request, FieldPath::root("test")).unwrap();
        assert_eq!(decoded.states.len(), 1);
        assert_eq!(decoded.states[0].stream, streams[index]);
        assert_eq!(
            decoded.states[0].facts,
            if index == 0 { facts(3, 5) } else { facts(2, 4) }
        );
    }
    assert!(stream.delta_page().is_empty());
    let request = subscription(base, 2);
    let mut next = publisher.subscribe(request, limit).unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code(),
        Code::Cancelled
    );
    for key in streams {
        let batch = next.next().await.unwrap().unwrap();
        let decoded = codec::decode_grant_batch(&batch, request, FieldPath::root("test")).unwrap();
        assert_eq!(decoded.states[0].stream, key);
        assert_eq!(decoded.states[0].facts, port.states.lock().unwrap()[&key]);
    }
    assert!(next.next().await.unwrap().unwrap().snapshot_complete);
}

#[tokio::test]
async fn impossible_grant_frames_end_once_without_cursor_or_reconnect() {
    let base = base_stream();
    for empty in [false, true] {
        let request = subscription(base, 1);
        let port = Arc::new(ScriptedStreams::default());
        let mut states = Vec::new();
        if !empty {
            port.publish(base, facts(1, 3));
            states.push(codec::DecodedExchangeStreamState {
                stream: base,
                facts: facts(1, 3),
            });
        }
        let size = snapshot_size(request, states);
        let publisher = port.install(None);
        let mut stream = publisher.subscribe(request, size - 1).unwrap();
        let err = stream.next().await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::OutOfRange);
        assert!(status_failure(&err).is_some());
        assert!(!stream.snapshot_done && stream.after.is_none());
        assert!(stream.next().await.is_none());
    }
    for code in [
        Code::OutOfRange,
        Code::ResourceExhausted,
        Code::InvalidArgument,
        Code::PermissionDenied,
    ] {
        assert!(status_failure(&Status::new(code, "same")).is_some());
    }
    assert!(status_failure(&Status::unavailable("same")).is_none());
}

#[tokio::test]
async fn higher_generation_stops_old_stream_and_delayed_lower_cannot_replace_it() {
    let base = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    port.states.lock().unwrap().insert(base, facts(0, 1));
    let publisher = port.install(None);
    let mut old = publisher
        .subscribe(subscription(base, 4), CONTROL_REPLY)
        .unwrap();
    let mut current = publisher
        .subscribe(subscription(base, 6), CONTROL_REPLY)
        .unwrap();
    for generation in [4, 5, 6] {
        assert!(
            publisher
                .subscribe(subscription(base, generation), CONTROL_REPLY)
                .is_err()
        );
    }
    assert_eq!(
        old.next().await.unwrap().unwrap_err().code(),
        Code::Cancelled
    );
    assert!(old.next().await.is_none());
    port.publish(base, facts(1, 2));
    assert_eq!(current.next().await.unwrap().unwrap().generation, 6);
    drop(current);
    assert!(
        publisher
            .subscribe(subscription(base, 5), CONTROL_REPLY)
            .is_err()
    );
    assert!(
        publisher
            .subscribe(subscription(base, 7), CONTROL_REPLY)
            .is_ok()
    );
}

#[tokio::test]
async fn pending_facts_survive_a_slow_subscriber_and_retirement_without_rebuild() {
    let base = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    let publisher = port.install(None);
    let mut stream = publisher
        .subscribe(subscription(base, 1), CONTROL_REPLY)
        .unwrap();
    // Cross the former 8192-entry quota with one coalesced fact per stream.
    let stream_count = 8193;
    for node in 0..stream_count {
        port.observe(sibling(base, node), facts(0, 1));
    }
    let retired = sibling(base, stream_count - 1);
    let terminal = consumed_facts(2, 64);
    port.retire(retired, terminal);
    port.observe(retired, facts(0, 1));
    {
        let pending = stream.feed.pending.lock().unwrap();
        assert_eq!(pending.facts.len(), stream_count);
        assert!(pending.closed.is_none());
    }
    let snapshot = stream.next().await.unwrap().unwrap();
    assert!(snapshot.snapshot && snapshot.snapshot_complete && snapshot.states.is_empty());
    let mut delivered = BTreeMap::new();
    while delivered.len() < stream_count {
        let delta = stream.next().await.unwrap().unwrap();
        assert!(!delta.snapshot && !delta.snapshot_complete);
        assert!(delta.states.len() <= PAGE);
        let decoded =
            codec::decode_grant_batch(&delta, subscription(base, 1), FieldPath::root("test"))
                .unwrap();
        for state in decoded.states {
            assert!(delivered.insert(state.stream, state.facts).is_none());
        }
    }
    assert_eq!(delivered[&retired], terminal);
    assert!(stream.feed.pending.lock().unwrap().facts.is_empty());
}

#[tokio::test]
async fn delta_pages_rotate_past_continuously_refreshed_lower_streams() {
    let base = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    let publisher = port.install(None);
    let mut stream = publisher
        .subscribe(subscription(base, 1), CONTROL_REPLY)
        .unwrap();
    let retired = sibling(base, PAGE);
    let terminal = consumed_facts(2, 64);
    port.retire(retired, terminal);
    let snapshot = stream.next().await.unwrap().unwrap();
    assert!(snapshot.snapshot && snapshot.snapshot_complete);
    let mut delivered_terminal = false;
    for round in 0..4 {
        // Refill a whole page before every poll. Starting from the smallest
        // key each time would leave the retired higher-key stream forever.
        for node in 0..PAGE {
            port.observe(sibling(base, node), facts(round, round + 1));
        }
        let delta = stream.next().await.unwrap().unwrap();
        assert!(!delta.snapshot);
        let decoded =
            codec::decode_grant_batch(&delta, subscription(base, 1), FieldPath::root("test"))
                .unwrap();
        if let Some(state) = decoded.states.iter().find(|state| state.stream == retired) {
            assert_eq!(state.facts, terminal);
            delivered_terminal = true;
        }
        if round == 1 {
            assert!(delivered_terminal);
        }
    }
    assert!(delivered_terminal);
    assert!(stream.feed.pending.lock().unwrap().closed.is_none());
}

#[test]
fn observation_peer_metadata_uses_lifecycles_without_a_second_peer_quota() {
    let base = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    let publisher = port.install(None);
    // More than the former observation-layer limit; physical connection
    // admission belongs to the existing RPC transport owner.
    let feeds = (0..33)
        .map(|_| {
            let mut request = subscription(base, 1);
            request.pair.sender = novarocks_cluster_types::testkit::worker_process_id();
            publisher.subscribe(request, CONTROL_REPLY).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(publisher.peers.lock().unwrap().len(), feeds.len());
    drop(feeds);
    publisher.reclaim_inactive_peers();
    assert!(publisher.peers.lock().unwrap().is_empty());
}

#[test]
fn out_of_order_full_observations_merge_watermarks_and_sticky_termination() {
    let terminal = consumed_facts(4, 64);
    assert_eq!(merge_facts(terminal, facts(2, 64)).unwrap(), terminal);
    assert_eq!(
        merge_facts(facts(2, 32), facts(1, 64)).unwrap(),
        facts(2, 64)
    );
    assert_eq!(
        merge_facts(terminal, facts(3, 96)).unwrap(),
        consumed_facts(4, 96)
    );
    assert!(merge_facts(terminal, facts(5, 64)).is_err());
    assert!(
        merge_facts(
            terminal,
            ExchangeStreamFacts {
                receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
                ..facts(4, 64)
            }
        )
        .is_err()
    );
    assert!(
        merge_facts(
            facts(0, 0),
            ExchangeStreamFacts {
                receiver_closed: Some(ExchangeUnitCloseDisposition::Consumed {
                    final_sequence: ExchangeUnitSequence::try_new(4).unwrap()
                }),
                ..facts(4, 64)
            }
        )
        .is_err()
    );
}

#[tokio::test]
async fn contradictory_final_change_is_typed_refusal_not_reconnect() {
    let base = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    let publisher = port.install(None);
    let mut stream = publisher
        .subscribe(subscription(base, 1), CONTROL_REPLY)
        .unwrap();
    port.observe(base, consumed_facts(2, 32));
    port.observe(base, consumed_facts(3, 64));
    let error = stream.next().await.unwrap().unwrap_err();
    assert_eq!(
        status_failure(&error),
        Some(subscription_contract_failure())
    );
}

#[test]
fn a_failed_callback_uses_its_own_exit_and_other_streams_still_receive_notices() {
    let stream = base_stream();
    let other = stream_of_another_query(stream);
    let peer = peer(stream);
    let generation = NonZeroU64::new(2).unwrap();
    let failures = Arc::new(Mutex::new(Vec::new()));
    let failed = failures.clone();
    let broken = ExchangeGrantWake::new(
        |_| panic!("grant callback failed"),
        move |failure| failed.lock().unwrap().push(failure),
    );
    let (healthy, mut notices) = notice_queue();
    for (stream, wake) in [(stream, broken), (other, healthy)] {
        peer.watches.lock().unwrap().entries.insert(
            stream,
            Watcher {
                wake: Arc::new(wake),
                last: None,
                refused: None,
            },
        );
    }
    for credit in [1, 2] {
        let facts = facts(0, credit);
        peer.apply(
            generation,
            [stream, other]
                .into_iter()
                .map(|stream| codec::DecodedExchangeStreamState { stream, facts })
                .collect(),
        );
        assert_eq!(
            notices.try_recv().unwrap(),
            ExchangeGrantNotice::Facts(facts)
        );
    }
    peer.resynchronize_missing(generation, &BTreeSet::new());
    assert_eq!(
        notices.try_recv().unwrap(),
        ExchangeGrantNotice::Resynchronize
    );
    let refusal = subscription_contract_failure();
    peer.refuse_all(refusal);
    assert_eq!(
        notices.try_recv().unwrap(),
        ExchangeGrantNotice::Refused(refusal)
    );
    assert_eq!(failures.lock().unwrap().len(), 4);
}

#[test]
fn snapshot_absence_resynchronizes_without_synthesizing_facts_and_callbacks_are_unlocked() {
    let base = base_stream();
    let peer = peer(base);
    let notices = Arc::new(Mutex::new(Vec::new()));
    let weak = Arc::downgrade(&peer);
    let captured = notices.clone();
    let wake = ExchangeGrantWake::new(
        move |notice| {
            assert!(weak.upgrade().unwrap().watches.try_lock().is_ok());
            captured.lock().unwrap().push(notice);
        },
        |_| panic!("unexpected watch failure"),
    );
    peer.watches.lock().unwrap().entries.insert(
        base,
        Watcher {
            wake: Arc::new(wake),
            last: Some(facts(1, 2)),
            refused: None,
        },
    );
    peer.resynchronize_missing(NonZeroU64::new(2).unwrap(), &BTreeSet::new());
    assert!(matches!(
        notices.lock().unwrap().as_slice(),
        [ExchangeGrantNotice::Resynchronize]
    ));
    assert_eq!(
        peer.watches.lock().unwrap().entries[&base].last,
        Some(facts(1, 2))
    );
    peer.apply(
        NonZeroU64::new(1).unwrap(),
        vec![codec::DecodedExchangeStreamState {
            stream: base,
            facts: facts(2, 3),
        }],
    );
    assert_eq!(notices.lock().unwrap().len(), 1);
    peer.apply(
        NonZeroU64::new(2).unwrap(),
        vec![codec::DecodedExchangeStreamState {
            stream: base,
            facts: facts(2, 3),
        }],
    );
    assert_eq!(notices.lock().unwrap().len(), 2);
    peer.stop.request_stop();
    peer.apply(
        NonZeroU64::new(2).unwrap(),
        vec![codec::DecodedExchangeStreamState {
            stream: base,
            facts: facts(3, 4),
        }],
    );
    peer.resynchronize_missing(NonZeroU64::new(2).unwrap(), &BTreeSet::new());
    assert_eq!(notices.lock().unwrap().len(), 2);
}

#[test]
fn well_formed_dataloss_details_preserve_remote_failure_without_a_second_byte_limit() {
    let fact = exchange_failure(FailureClass::Unsupported, 461);
    assert_eq!(status_failure(&failure_status(fact)), Some(fact));
    assert!(
        status_failure(&Status::with_details(
            Code::Unavailable,
            "network",
            Bytes::from_static(b"invalid")
        ))
        .is_none()
    );
    assert_eq!(
        status_failure(&Status::with_details(
            Code::DataLoss,
            "truncated",
            Bytes::from_static(b"invalid")
        )),
        Some(subscription_contract_failure())
    );
    let mut details = novarocks_rpc_codec::status::encode_failure_fact(fact).encode_to_vec();
    // Unknown protobuf fields remain governed by the existing RPC metadata
    // limit, rather than an additional observation-layer 4096-byte quota.
    prost::encoding::encode_key(
        127,
        prost::encoding::WireType::LengthDelimited,
        &mut details,
    );
    prost::encoding::encode_varint(4097, &mut details);
    details.resize(details.len() + 4097, 0);
    assert_eq!(
        status_failure(&Status::with_details(
            Code::DataLoss,
            "remote failure",
            Bytes::from(details)
        )),
        Some(fact)
    );
}

#[cfg(novarocks_dev_controls)]
#[test]
fn worker_exact_route_authorizes_unit_and_piggyback_demand_roundtrips() {
    let base = base_stream();
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(base.source().task(), 0),
        base.destination(),
        base.destination_node(),
    )
    .unwrap();
    let factory = ExchangeEndpointFactory::default();
    let endpoint = input_of(&factory, stream, None);
    let plane = RpcExchangeDataPlane::new(
        Arc::new(Inputs(vec![endpoint.clone()])),
        factory,
        stream.destination().worker_process_id(),
    );
    let sender = stream.source().task().worker_process_id();
    let first = unit_range(1, 0, 3);
    let next = unit_range(2, 3, 5);
    let registration = codec::DecodedExchangeDemandEntry {
        stream,
        operation: codec::ExchangeDemandOperation::Backlog(backlog(first)),
    };
    let mut repeated =
        codec::encode_demand_request(std::slice::from_ref(&registration), FieldPath::root("test"))
            .unwrap();
    repeated.entries.push(repeated.entries[0].clone());
    let error = plane.register_unit_demands(repeated, sender).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(live_facts(&endpoint), facts(0, 0));
    let response = plane
        .register_unit_demands(
            codec::encode_demand_request(
                std::slice::from_ref(&registration),
                FieldPath::root("test"),
            )
            .unwrap(),
            sender,
        )
        .unwrap();
    assert_eq!(
        codec::decode_demand_response(&response, &[stream], FieldPath::root("test"))
            .unwrap()
            .results[0]
            .outcome,
        Ok(facts(0, 3))
    );
    let mut frame = delivery(stream, first, Bytes::from_static(b"abc"));
    frame.backlog = Some(backlog(next));
    let response = plane
        .deliver_unit(codec::encode_delivery_request(frame), sender)
        .unwrap();
    assert!(
        matches!(codec::decode_delivery_response(&response, stream, single_batch(first), FieldPath::root("test")).unwrap(), codec::DecodedExchangeDeliveryOutcome::Observed { facts: observed, .. } if observed == facts(1, 8))
    );
    // No node execution holds another destination node of the same Task.
    let absent = sibling(stream, 99);
    let entry = codec::DecodedExchangeDemandEntry {
        stream: absent,
        operation: registration.operation,
    };
    let response = plane
        .register_unit_demands(
            codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(),
            sender,
        )
        .unwrap();
    assert_eq!(
        codec::decode_demand_response(&response, &[absent], FieldPath::root("test"))
            .unwrap()
            .results[0]
            .outcome,
        Err(EXCHANGE_ROUTE_NOT_HELD)
    );
}

#[test]
fn subscription_validates_authenticated_pair_zero_generation_and_a_taken_listener() {
    let base = base_stream();
    let sender = base.source().task().worker_process_id();
    let factory = ExchangeEndpointFactory::default();
    let plane = RpcExchangeDataPlane::new(
        Arc::new(Inputs::default()),
        factory.clone(),
        base.destination().worker_process_id(),
    );
    let request = codec::encode_grant_subscription(subscription(base, 1));
    let deadline = crate::task_protocol::TaskIngressTiming::test_deadline();
    assert_eq!(
        plane
            .subscribe_unit_grants(
                request.clone(),
                sender,
                CONTROL_REPLY,
                std::time::Instant::now()
            )
            .err()
            .unwrap()
            .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(
        plane
            .subscribe_unit_grants(
                request.clone(),
                novarocks_cluster_types::testkit::worker_process_id(),
                CONTROL_REPLY,
                deadline,
            )
            .err()
            .unwrap()
            .code(),
        Code::PermissionDenied
    );
    let mut zero = request.clone();
    zero.generation = 0;
    assert_eq!(
        plane
            .subscribe_unit_grants(zero, sender, CONTROL_REPLY, deadline)
            .err()
            .unwrap()
            .code(),
        Code::InvalidArgument
    );
    // One factory reports to one feed. A second feed would miss its changes.
    let taken = Arc::new(PublisherListener(Weak::new()));
    factory.set_listener(taken.clone()).unwrap();
    let refusal = factory.set_listener(taken).unwrap_err().failure_fact();
    let error = plane
        .subscribe_unit_grants(request, sender, CONTROL_REPLY, deadline)
        .err()
        .unwrap();
    assert_eq!(status_failure(&error), Some(refusal));
}

#[test]
fn caller_projection_requires_verified_backend_extension() {
    use novarocks_rpc_trust::{
        DeploymentId, RpcCallerSubject, RpcProcessIdentity, RpcServerAdmission, RpcTransportMode,
        RpcTrust, ValidatedSharedSecret,
    };
    let process = novarocks_cluster_types::testkit::worker_process_id();
    let trust = RpcTrust::new(
        DeploymentId::parse("unit-test").unwrap(),
        ValidatedSharedSecret::new(novarocks_secret::SecretValue::new(
            "0123456789abcdef0123456789abcdef",
        ))
        .unwrap(),
        RpcCallerSubject::parse("be@127.0.0.1:9090").unwrap(),
        RpcTransportMode::Disabled,
    );
    trust
        .bind_process_identity(RpcProcessIdentity::Worker(process))
        .unwrap();
    let mut request = tonic::Request::new(());
    assert_eq!(
        crate::exchange_data_plane::authenticated_unit_sender(&request)
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    trust
        .apply_client_authorization(request.metadata_mut())
        .unwrap();
    let caller = RpcServerAdmission::new(trust)
        .admit_metadata(request.metadata())
        .unwrap();
    request.extensions_mut().insert(caller);
    assert_eq!(
        crate::exchange_data_plane::authenticated_unit_sender(&request).unwrap(),
        process
    );
}

pub(crate) struct UnusedIngress;
#[tonic::async_trait]
impl crate::task_protocol::TaskExecutionIngress for UnusedIngress {
    #[cfg(novarocks_dev_controls)]
    fn with_registry_lock_for_test(
        &self,
        _: &mut dyn FnMut() -> Result<(), Status>,
    ) -> Result<(), Status> {
        unreachable!()
    }
    async fn apply_task_operations(
        &self,
        _: wire::ApplyTaskOperationsRequest,
    ) -> Result<wire::ApplyTaskOperationsResponse, Status> {
        unreachable!()
    }
    async fn apply_task_operations_at(
        &self,
        _: wire::ApplyTaskOperationsRequest,
        _: crate::task_protocol::TaskIngressTiming,
        _: Arc<RpcIngressOwnership>,
    ) -> Result<wire::ApplyTaskOperationsResponse, Status> {
        unreachable!()
    }
    async fn apply_task_control_operations(
        &self,
        _: wire::ApplyTaskControlOperationsRequest,
    ) -> Result<wire::ApplyTaskOperationsResponse, Status> {
        unreachable!()
    }
    async fn apply_task_control_operations_at(
        &self,
        _: wire::ApplyTaskControlOperationsRequest,
        _: crate::task_protocol::TaskIngressTiming,
        _: Arc<RpcIngressOwnership>,
    ) -> Result<wire::ApplyTaskOperationsResponse, Status> {
        unreachable!()
    }
    fn subscribe_task_status(
        &self,
        _: wire::SubscribeTaskStatusRequest,
        _: std::time::Instant,
        _: Arc<RpcIngressOwnership>,
    ) -> Result<crate::task_protocol::TaskStatusEventStream, Status> {
        unreachable!()
    }
    async fn fetch_task_dynamic_filters(
        &self,
        _: wire::FetchTaskDynamicFiltersRequest,
        _: std::time::Instant,
    ) -> Result<wire::FetchTaskDynamicFiltersResponse, Status> {
        unreachable!()
    }
    async fn get_final_node_execution_info(
        &self,
        _: wire::GetFinalNodeExecutionInfoRequest,
        _: crate::task_protocol::TaskIngressTiming,
        _: usize,
    ) -> Result<wire::GetFinalNodeExecutionInfoResponse, Status> {
        unreachable!()
    }
    async fn get_final_task_info(
        &self,
        _: wire::GetFinalTaskInfoRequest,
        _: std::time::Instant,
        _: usize,
    ) -> Result<wire::GetFinalTaskInfoResponse, Status> {
        unreachable!()
    }
    fn get_task_info(
        &self,
        _: wire::GetTaskInfoRequest,
        _: usize,
    ) -> Result<wire::GetTaskInfoResponse, Status> {
        unreachable!()
    }
}
impl novarocks_worker_execution::worker_task_execution::CatalogReachabilityAuthority
    for UnusedIngress
{
    fn prune_unreachable_catalogs(
        &self,
        _: BTreeSet<novarocks_connector_types::CatalogHandle>,
    ) -> novarocks_worker::CatalogPruneResult {
        unreachable!()
    }
}
impl novarocks_worker_execution::runtime_filter_envelope::WorkerRuntimeFilterEnvelopeIngress
    for UnusedIngress
{
    fn accept(
        &self,
        _: novarocks_worker_execution::runtime_filter_envelope::WorkerRuntimeFilterEnvelope,
    ) -> novarocks_worker_execution::runtime_filter::domain::BackendIngressResult {
        unreachable!()
    }
}

/// The same two processes and destination node, in another query.
fn stream_of_another_query(base: ExchangeStreamIdentity) -> ExchangeStreamIdentity {
    let execution = novarocks_execution_types::QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(9_001, 9_002),
        novarocks_execution_types::AttemptId::new(1).unwrap(),
    )
    .unwrap();
    let task = |original: novarocks_execution_types::TaskIdentity| {
        novarocks_execution_types::TaskIdentity::new(
            execution,
            original.stage_id(),
            original.task_id(),
            original.worker_process_id(),
        )
    };
    ExchangeStreamIdentity::try_new(
        ExchangeSource::new(task(base.source().task()), base.source().sender_ordinal()),
        task(base.destination()),
        base.destination_node(),
    )
    .unwrap()
}

type NoticeQueue = tokio::sync::mpsc::UnboundedReceiver<ExchangeGrantNotice>;

fn notice_queue() -> (ExchangeGrantWake, NoticeQueue) {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    let wake = ExchangeGrantWake::new(
        move |notice| {
            let _ = sender.send(notice);
        },
        |_| panic!("unexpected watch failure"),
    );
    (wake, receiver)
}

async fn next_notice(queue: &mut NoticeQueue) -> ExchangeGrantNotice {
    tokio::time::timeout(Duration::from_secs(8), queue.recv())
        .await
        .expect("the subscription delivers within the watchdog")
        .expect("the watch is live")
}

async fn expect_facts(queue: &mut NoticeQueue, expected: ExchangeStreamFacts) {
    match next_notice(queue).await {
        ExchangeGrantNotice::Facts(facts) => assert_eq!(facts, expected),
        other => panic!("expected {expected:?}, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_querys_streams_come_and_go_without_interrupting_grants() {
    let stream = base_stream();
    let other = stream_of_another_query(stream);
    let port = Arc::new(ScriptedStreams::default());
    port.publish(stream, facts(0, 1));
    let (mut server, runtime, publisher) =
        start_unit_service(stream, port.clone(), ExchangeEndpointFactory::default());
    port.report_to(&publisher);
    let destination = RuntimeEndpoint::from_socket_addr(server.bound_addr());
    let supervisor = ExchangeGrantSupervisor::for_test();
    let clients = ExchangeGrantClients::new(runtime, Duration::from_secs(2), supervisor.launcher());
    let (wake, mut notices) = notice_queue();
    let original = clients.watch(destination.clone(), stream, wake).unwrap();
    expect_facts(&mut notices, facts(0, 1)).await;
    // A late withdrawal may not erase a replacement on the same instance.
    let (wake, mut notices) = notice_queue();
    let _registration = clients.watch(destination.clone(), stream, wake).unwrap();
    drop(original);
    // Leave the snapshot behind, so that every later notice is a live push.
    port.publish(stream, facts(0, 2));
    expect_facts(&mut notices, facts(0, 2)).await;

    for round in 0..4 {
        let (wake, mut other_notices) = notice_queue();
        let other_registration = clients.watch(destination.clone(), other, wake).unwrap();
        port.publish(stream, facts(0, 3 + 2 * round));
        expect_facts(&mut notices, facts(0, 3 + 2 * round)).await;
        port.publish(other, facts(0, 1 + round));
        expect_facts(&mut other_notices, facts(0, 1 + round)).await;
        drop(other_registration);
        port.publish(stream, facts(0, 4 + 2 * round));
        expect_facts(&mut notices, facts(0, 4 + 2 * round)).await;
        assert_eq!(
            clients.generations.load(Ordering::Acquire),
            1,
            "the original subscription stays open"
        );
    }
    drop(clients);
    supervisor.finish().await;
    server.stop().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_watched_during_a_snapshot_is_told_to_register_again_once() {
    let stream = base_stream();
    let joining = stream_of_another_query(stream);
    let port = Arc::new(ScriptedStreams::default());
    port.publish(stream, facts(0, 1));
    let (mut server, runtime, publisher) =
        start_unit_service(stream, port.clone(), ExchangeEndpointFactory::default());
    port.report_to(&publisher);
    let destination = RuntimeEndpoint::from_socket_addr(server.bound_addr());
    let supervisor = ExchangeGrantSupervisor::for_test();
    let clients = ExchangeGrantClients::new(runtime, Duration::from_secs(2), supervisor.launcher());
    // The first page wakes this watch before the snapshot completes.
    let (joining_wake, mut joining_notices) = notice_queue();
    let joining_wake = Mutex::new(Some(joining_wake));
    let (joined_tx, joined_rx) = tokio::sync::oneshot::channel();
    let joined_tx = Mutex::new(Some(joined_tx));
    let weak = Arc::downgrade(&clients);
    let joining_destination = destination.clone();
    let _registration = clients
        .watch(
            destination,
            stream,
            ExchangeGrantWake::new(
                move |_| {
                    if let Some(wake) = joining_wake.lock().unwrap().take() {
                        let watched = weak.upgrade().expect("the clients are live").watch(
                            joining_destination.clone(),
                            joining,
                            wake,
                        );
                        let _ = joined_tx.lock().unwrap().take().unwrap().send(watched);
                    }
                },
                |_| panic!("unexpected watch failure"),
            ),
        )
        .unwrap();
    let _joined = joined_rx.await.unwrap().unwrap();
    assert!(matches!(
        next_notice(&mut joining_notices).await,
        ExchangeGrantNotice::Resynchronize
    ));
    // The receiver answers the repeated registration, and pushes it once.
    port.publish(joining, facts(0, 4));
    expect_facts(&mut joining_notices, facts(0, 4)).await;
    assert!(joining_notices.try_recv().is_err());
    assert_eq!(clients.generations.load(Ordering::Acquire), 1);
    drop(clients);
    supervisor.finish().await;
    server.stop().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_watched_after_the_last_one_ended_uses_a_newer_generation() {
    let stream = base_stream();
    let port = Arc::new(ScriptedStreams::default());
    port.publish(stream, facts(0, 1));
    let (mut server, runtime, publisher) =
        start_unit_service(stream, port.clone(), ExchangeEndpointFactory::default());
    port.report_to(&publisher);
    let destination = RuntimeEndpoint::from_socket_addr(server.bound_addr());
    let supervisor = ExchangeGrantSupervisor::for_test();
    let clients = ExchangeGrantClients::new(runtime, Duration::from_secs(2), supervisor.launcher());
    let live_peer = || clients.peers.lock().unwrap().values().next().cloned();
    let (wake, mut notices) = notice_queue();
    let registration = clients.watch(destination.clone(), stream, wake).unwrap();
    expect_facts(&mut notices, facts(0, 1)).await;
    let first = live_peer().unwrap();
    drop(registration);
    assert!(live_peer().is_none());
    assert!(first.stop.is_stopped());

    let next = stream_of_another_query(stream);
    port.publish(next, facts(0, 7));
    let (wake, mut notices) = notice_queue();
    let _next = clients.watch(destination, next, wake).unwrap();
    expect_facts(&mut notices, facts(0, 7)).await;
    let second = live_peer().unwrap();
    let generation = second.generation.load(Ordering::Acquire);
    assert!(generation > first.generation.load(Ordering::Acquire));
    // A late message of the first subscription changes nothing.
    second.apply(
        NonZeroU64::new(first.generation.load(Ordering::Acquire)).unwrap(),
        vec![codec::DecodedExchangeStreamState {
            stream: next,
            facts: facts(0, 9),
        }],
    );
    assert!(notices.try_recv().is_err());
    drop(clients);
    supervisor.finish().await;
    server.stop().unwrap();
}

/// One real data listener for the receiving process, and the sending process'
/// runtime that can reach it.
fn start_unit_service(
    stream: ExchangeStreamIdentity,
    endpoints: Arc<dyn ExchangeEndpoints>,
    factory: ExchangeEndpointFactory,
) -> (
    crate::RpcListener,
    WorkerDataRuntime,
    Arc<ExchangeGrantPublisher>,
) {
    use novarocks_rpc_codec::rpc::RpcEndpointDomain;
    use novarocks_rpc_transport::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
    use novarocks_rpc_trust::{RpcIncomingAdapter, RpcProcessIdentity};

    let trust = crate::worker_test_support::test_backend_rpc_trust();
    trust
        .bind_process_identity(RpcProcessIdentity::Worker(
            stream.source().task().worker_process_id(),
        ))
        .unwrap();
    let receiver_trust = crate::worker_test_support::test_backend_rpc_trust();
    receiver_trust
        .bind_process_identity(RpcProcessIdentity::Worker(
            stream.destination().worker_process_id(),
        ))
        .unwrap();
    let descriptor = novarocks_execution_types::WorkerProcessDescriptor::try_new(
        stream.destination().worker_process_id(),
        RuntimeEndpoint::new("127.0.0.1", 9090).unwrap(),
        RuntimeEndpoint::new("127.0.0.1", 9091).unwrap(),
        "test",
        "test",
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
    )
    .unwrap();
    let service = crate::worker_rpc_service::WorkerRpcService::new(
        Arc::new(UnusedIngress),
        Arc::new(UnusedIngress),
        Arc::new(UnusedIngress),
        endpoints,
        factory,
        crate::worker_heartbeat::WorkerHeartbeatResponder::new(
            descriptor,
            Arc::new(novarocks_worker::WorkerDrainState::new()),
        ),
    )
    .with_exchange_demand_runtime(tokio::runtime::Handle::current());
    let publisher = crate::worker_rpc_service::tests::grant_publisher(&service);
    let server = crate::RpcListener::start_with_admission(
        "127.0.0.1",
        0,
        service,
        receiver_trust,
        RpcIncomingAdapter::plaintext(),
        "exchange-unit-test",
        RpcEndpointDomain::WorkerData,
        "exchange-unit-test",
        || {},
        || {},
        crate::rpc_server::RpcIngressConfig {
            worker_threads: 2,
            max_blocking_threads: 1,
            ..Default::default()
        },
        RpcTransportAdmission::new().unwrap(),
        TransportClass::Data,
        None,
    )
    .unwrap();
    let runtime = WorkerDataRuntime::new(
        tokio::runtime::Handle::current(),
        trust,
        crate::WorkerRpcTransport::Plaintext,
        crate::TransportMessageLimits::DEFAULT,
    );
    (server, runtime, publisher)
}

/// Holds the delivery that just took custody of the second Unit.
#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct HoldSecondUnit(DeliveryHold);
#[cfg(novarocks_dev_controls)]
impl std::fmt::Debug for HoldSecondUnit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HoldSecondUnit")
    }
}
#[cfg(novarocks_dev_controls)]
impl TestEventObserver for HoldSecondUnit {
    fn is_active(&self) -> bool {
        true
    }
    fn observe(&self, event: &str) {
        let custody = novarocks_observation_markers::EXCHANGE_CUSTODY_COMMITTED;
        let has = |field: &str| event.split_ascii_whitespace().any(|word| word == field);
        if has(&format!("event={custody}")) && has("sequence=2") {
            self.0.block();
        }
    }
}

#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn authenticated_tonic_ingress_backend_service_roundtrips_all_three_unit_methods() {
    let peer_observation = novarocks_worker_execution::execution_test_support::test_local_memory()
        .create_service_observation();
    let expected_origin = peer_observation.explicit_owner().reference().unwrap();
    let base = base_stream();
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(base.source().task(), 0),
        base.destination(),
        base.destination_node(),
    )
    .unwrap();
    // Inputs that already closed keep answering beside the live one.
    let closed = |task| {
        let destination = stream.destination();
        let destination = TaskIdentity::new(
            destination.query_execution_id(),
            destination.stage_id(),
            novarocks_execution_types::TaskId::new(task).unwrap(),
            destination.worker_process_id(),
        );
        let node = stream.destination_node();
        ExchangeStreamIdentity::try_new(stream.source(), destination, node).unwrap()
    };
    let factory = ExchangeEndpointFactory::default();
    let consumed = input_of(&factory, closed(41), None);
    consumed
        .register(
            novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry::test_end(
                closed(41),
                1,
                0,
            ),
        )
        .unwrap();
    let consumer = consumed.consumer().unwrap();
    assert!(matches!(
        consumer.consume_unit_for_fixture().unwrap(),
        Some(novarocks_execution::runtime::exchange::ExchangePopResult::Finished(_))
    ));
    consumer.complete_input_consumption().unwrap();
    drop(consumer);
    consumed.shut(EndpointClose::Normal);
    let withdrawn = input_of(&factory, closed(42), None);
    withdrawn.shut(EndpointClose::Normal);
    let hold = Arc::new(HoldSecondUnit::default());
    let live_input = input_of(&factory, stream, Some(hold.clone()));
    let inputs = Inputs(vec![live_input, consumed, withdrawn]);
    let (mut server, runtime, _) = start_unit_service(stream, Arc::new(inputs), factory);
    let runtime = runtime.with_transport_memory_observation(peer_observation);
    let client = RpcClient::new_backend_endpoint(
        runtime.clone(),
        RuntimeEndpoint::from_socket_addr(server.bound_addr())
            .rpc_endpoint()
            .clone(),
        stream.destination().worker_process_id(),
    );
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let first = unit_range(1, 0, 3 );
        let entry = codec::DecodedExchangeDemandEntry { stream, operation: codec::ExchangeDemandOperation::Backlog(backlog(first)) };
        let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(), Duration::from_secs(2), StopSource::new().view()).await.unwrap();
        assert_eq!(codec::decode_demand_response(&reply, &[stream], FieldPath::root("test")).unwrap().results[0].outcome, Ok(facts(0, 3)));
        let reply = client.deliver_exchange_unit_async(codec::encode_delivery_request(delivery(stream, first, Bytes::from_static(b"abc"))), Duration::from_secs(2), StopSource::new().view()).await.unwrap();
        assert!(matches!(codec::decode_delivery_response(&reply, stream, single_batch(first), FieldPath::root("test")).unwrap(), codec::DecodedExchangeDeliveryOutcome::Observed { facts: state, .. } if state == facts(1, 3)));
        let subscription = subscription(stream, 1);
        let mut live = client.subscribe_exchange_grants_async(codec::encode_grant_subscription(subscription), Duration::from_secs(2), StopSource::new().view()).await.unwrap();
        let page = live.message().await.unwrap().unwrap();
        assert_eq!(codec::decode_grant_batch(&page, subscription, FieldPath::root("test")).unwrap().states[0].facts, facts(1, 3));
        assert!(live.message().await.unwrap().unwrap().snapshot_complete);
        // A further registration grants more, and the open subscription tells it.
        let second = unit_range(2, 3, 5);
        let grown = facts(1, 8);
        let entry = codec::DecodedExchangeDemandEntry { stream, operation: codec::ExchangeDemandOperation::Backlog(backlog(second)) };
        let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(), Duration::from_secs(2), StopSource::new().view()).await.unwrap();
        assert_eq!(reply.target_bytes, 16 << 20);
        assert_eq!(codec::decode_demand_response(&reply, &[stream], FieldPath::root("test")).unwrap().results[0].outcome, Ok(grown));
        let delta = live.message().await.unwrap().unwrap();
        assert_eq!(codec::decode_grant_batch(&delta, subscription, FieldPath::root("test")).unwrap().states[0].facts, grown);
        drop(live);
        // The owner counter survives removing the last watch. Each reopened
        // observation begins with an authoritative snapshot on the same peer.
        let supervisor = ExchangeGrantSupervisor::for_test();
        let clients = ExchangeGrantClients::new(runtime.clone(), Duration::from_secs(2), supervisor.launcher());
        // The manual subscription already used generation one on this sender.
        // Reopening must continue the same process counter.
        let mut prior = subscription.generation.get();
        clients.generations.store(prior, Ordering::Release);
        for _ in 0..2 {
            let (notice_tx, notice_rx) = tokio::sync::oneshot::channel();
            let notice_tx = Mutex::new(Some(notice_tx));
            let registration = clients.watch(RuntimeEndpoint::from_socket_addr(server.bound_addr()), stream, ExchangeGrantWake::new(move |notice| {
                if let Some(sender) = notice_tx.lock().unwrap().take() {
                    let _ = sender.send((notice, tagged_allocation_origin()));
                }
            }, |_| panic!("unexpected watch failure"))).unwrap();
            let (notice, source) = notice_rx.await.unwrap();
            let ExchangeGrantNotice::Facts(facts) = notice else {
                panic!("expected authoritative facts on reopen");
            };
            assert_eq!(facts, grown);
            assert_eq!(source, expected_origin, "the original shared peer task observes its own work");
            let generation = clients.generations.load(Ordering::Acquire);
            assert!(generation > prior); prior = generation;
            drop(registration);
            assert!(clients.peers.lock().unwrap().is_empty());
        }
        drop(clients);
        // A pre-dispatch cancellation proves no request was processed.
        let cancelled = StopSource::new(); cancelled.request_stop();
        assert!(matches!(client.deliver_exchange_unit_async(codec::encode_delivery_request(delivery(stream, first, Bytes::from_static(b"abc"))), Duration::from_secs(2), cancelled.view()).await, Err(crate::rpc_client::PeerRpcFailure::NotProcessed(_))));
        // The remote handler is definitely executing before the local deadline.
        // Its blocking owner survives the caller's Unknown notification.
        let transmitter = crate::exchange_transmitter::grpc_exchange_transmitter(supervisor.launcher(), runtime.clone(), Duration::from_millis(500), #[cfg(novarocks_dev_controls)] None);
        let exited = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let exit_flag = exited.clone();
        let (exit_tx, exit_rx) = tokio::sync::oneshot::channel();
        let activity = novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallActivity::for_test(move || {
            exit_flag.store(true, Ordering::Release); let _ = exit_tx.send(());
        });
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        transmitter.deliver_unit(novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitFrame {
            destination: RuntimeEndpoint::from_socket_addr(server.bound_addr()),
            receiver: novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame {
                stream, sender_count: 1,
                units: vec![novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitPayload {
                    range: second,
                    payload: Bytes::from_static(b"defgh"),
                }],
                terminal_end: Some(terminal_end(second)), backlog: None,
            },
        }, StopSource::new().view(), activity, Box::new(move |outcome| { let _ = done_tx.send((outcome, exited.load(Ordering::Acquire))); }));
        hold.0.entered.notified().await;
        // The sole ordinary body and blocking positions remain occupied. A
        // new subscription and short control use the original connection.
        let next_generation = super::tests::subscription(stream, prior + 1);
        let mut replacement = client.subscribe_exchange_grants_async(
            codec::encode_grant_subscription(next_generation),
            Duration::from_secs(2),
            StopSource::new().view(),
        ).await.unwrap();
        assert!(replacement.message().await.unwrap().is_some());
        let end = terminal_end(second);
        let ended = ExchangeStreamFacts {
            observed_end_sequence: Some(end.sequence),
            ..facts(3, 8)
        };
        let state = client.register_exchange_demand_async(
            codec::encode_demand_request(&[codec::DecodedExchangeDemandEntry {
                stream,
                operation: codec::ExchangeDemandOperation::TerminalEnd(end),
            }], FieldPath::root("saturated")).unwrap(),
            Duration::from_secs(2), StopSource::new().view(),
        ).await.unwrap();
        assert_eq!(codec::decode_demand_response(&state, &[stream], FieldPath::root("saturated"))
            .unwrap().results[0].outcome, Ok(ended));
        drop(replacement);
        let (outcome, released_at_notification) = done_rx.await.unwrap();
        hold.0.release();
        assert!(matches!(outcome, novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallOutcome::Unknown(_)));
        assert!(!released_at_notification);
        exit_rx.await.unwrap();

        supervisor.finish().await;
        // A closed input answers late data, End and demand with its final
        // facts on the real authenticated RPC service.
        let final_sequence = ExchangeUnitSequence::FIRST;
        let consumed = consumed_facts(final_sequence.get(), 0);
        let withdrawn = ExchangeStreamFacts {
            receiver_closed: Some(ExchangeUnitCloseDisposition::Withdrawn),
            ..Default::default()
        };
        for (closed, expected) in [(closed(41), consumed), (closed(42), withdrawn)] {
            let frame = self::delivery(closed, first, Bytes::from_static(b"abc"));
            // The caller's exit does not wait for the released handler to give
            // back the only data job slot, so a busy refusal is retried.
            let reply = loop {
                match client.deliver_exchange_unit_async(codec::encode_delivery_request(frame.clone()),
                    Duration::from_secs(2), StopSource::new().view()).await {
                    Err(crate::rpc_client::PeerRpcFailure::Busy(
                        novarocks_rpc_transport::ingress::IngressRejection::DataJobsFull,
                    )) => tokio::time::sleep(Duration::from_millis(1)).await,
                    reply => break reply.unwrap(),
                }
            };
            assert!(matches!(codec::decode_delivery_response(&reply, closed, single_batch(first), FieldPath::root("test")).unwrap(),
                codec::DecodedExchangeDeliveryOutcome::Observed { verdict: novarocks_execution_types::exchange_stream::ExchangeAdmissionVerdict::Idempotent, facts } if facts == expected));
            for operation in [
                codec::ExchangeDemandOperation::Backlog(backlog(first)),
                codec::ExchangeDemandOperation::TerminalEnd(terminal_end(first)),
            ] {
                let entry = codec::DecodedExchangeDemandEntry { stream: closed, operation };
                let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(),
                    Duration::from_secs(2), StopSource::new().view()).await.unwrap();
                assert_eq!(codec::decode_demand_response(&reply, &[closed], FieldPath::root("test")).unwrap().results[0].outcome, Ok(expected));
            }
            let mut frame = frame;
            frame.sender_count = 2;
            let reply = client.deliver_exchange_unit_async(codec::encode_delivery_request(frame),
                Duration::from_secs(2), StopSource::new().view()).await.unwrap();
            assert!(matches!(codec::decode_delivery_response(&reply, closed, single_batch(first), FieldPath::root("test")).unwrap(),
                codec::DecodedExchangeDeliveryOutcome::Refused(_)));
            let absent = sibling(closed, closed.destination_node().get() as usize + 1);
            let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[
                codec::DecodedExchangeDemandEntry { stream: absent, operation: codec::ExchangeDemandOperation::Backlog(backlog(first)) },
            ], FieldPath::root("test")).unwrap(), Duration::from_secs(2), StopSource::new().view()).await.unwrap();
            assert!(codec::decode_demand_response(&reply, &[absent], FieldPath::root("test")).unwrap().results[0].outcome.is_err());
        }
    }).await;
    server.stop().unwrap();
    result.expect("unit fixture exceeded its failure watchdog");
}

#[test]
fn all_three_unit_methods_share_one_exchange_connection_identity() {
    use novarocks_rpc_codec::rpc::RpcMethod;
    use novarocks_rpc_transport::rpc_channel_identity::InlineRpcChannelIdentity;
    let peer = novarocks_cluster_types::testkit::worker_process_id();
    let endpoint = RuntimeEndpoint::new("127.0.0.1", 9090).unwrap();
    let identity = |method| {
        InlineRpcChannelIdentity::from_parts(Some(peer), endpoint.rpc_endpoint(), method).unwrap()
    };
    let deliver = identity(RpcMethod::DeliverExchangeUnit);
    let register = identity(RpcMethod::RegisterExchangeDemand);
    let subscribe = identity(RpcMethod::SubscribeExchangeGrants);
    assert_eq!(deliver, register);
    assert_eq!(register, subscribe);
}

/// The two rendezvous observe custody before the RPC reply and driver decode
/// after a consumer actually claims the retained Unit.
#[cfg(novarocks_dev_controls)]
#[derive(Default)]
struct RealUnitDecodeObservation {
    custody: Arc<DeliveryHold>,
    hold: Arc<DeliveryHold>,
    starts: AtomicU64,
    exits: AtomicU64,
    exited: Notify,
}
#[cfg(novarocks_dev_controls)]
impl std::fmt::Debug for RealUnitDecodeObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RealUnitDecodeObservation")
            .finish_non_exhaustive()
    }
}
#[cfg(novarocks_dev_controls)]
impl novarocks_execution::runtime::exchange::TestEventObserver for RealUnitDecodeObservation {
    fn is_active(&self) -> bool {
        true
    }
    fn observe(&self, event: &str) {
        use novarocks_observation_markers::{
            EXCHANGE_CUSTODY_COMMITTED, EXCHANGE_DECODE_BEGIN, EXCHANGE_DECODE_EXITED,
        };
        let named = |kind: &str| {
            event
                .split_ascii_whitespace()
                .any(|field| field.strip_prefix("event=") == Some(kind))
        };
        if named(EXCHANGE_CUSTODY_COMMITTED) {
            self.custody.block();
        } else if named(EXCHANGE_DECODE_BEGIN) {
            let previous = self.starts.fetch_add(1, Ordering::AcqRel);
            assert_eq!(previous, 0, "replay must not enter a second decoder");
            self.hold.block();
        } else if named(EXCHANGE_DECODE_EXITED) {
            self.exits.fetch_add(1, Ordering::AcqRel);
            self.exited.notify_one();
        }
    }
}

#[cfg(novarocks_dev_controls)]
struct RealUnitCompileControl;
#[cfg(novarocks_dev_controls)]
impl novarocks_scalar_types::PureCompileControl for RealUnitCompileControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        Ok(())
    }
}
#[cfg(novarocks_dev_controls)]
pub(crate) fn real_unit_schema(
    factory: &dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory,
    ty: arrow::datatypes::DataType,
) -> novarocks_execution::exec::chunk::ChunkSchemaRef {
    let binding = novarocks_scalar_types::FunctionValueType::new(ty.clone(), false);
    let declaration = novarocks_local_program::StaticLayout::try_new_typed_for_compile(
        Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("v", ty, false),
        ])),
        Arc::from([novarocks_local_program::SlotId::new(1)]),
        vec![(binding.typed_binding().clone(), None)],
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &RealUnitCompileControl,
    )
    .unwrap();
    factory.create_compiled_chunk_schema(&declaration).unwrap()
}

#[cfg(novarocks_dev_controls)]
pub(crate) struct RealUnitReceiverFixture {
    pub(crate) stream: ExchangeStreamIdentity,
    pub(crate) execution: Arc<novarocks_execution::runtime::execution_runtime::ExecutionRuntime>,
    owner: Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>,
    failure: Arc<novarocks_execution::runtime::runtime_state::RuntimeErrorState>,
    pub(crate) factory:
        Arc<dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory>,
    pub(crate) endpoint: Arc<ExchangeReceiveEndpoint>,
    _preparation:
        novarocks_worker_execution::worker_task_execution::node_test_support::RpcNodePreparation,
}

#[cfg(novarocks_dev_controls)]
pub(crate) fn real_unit_receiver_fixture(
    delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
) -> RealUnitReceiverFixture {
    receiver_with_limit(delivery, None).0
}

#[cfg(novarocks_dev_controls)]
struct ReceiverMemory {
    context: novarocks_memory::MemoryTrackingContext,
    _pump: novarocks_execution::runtime::node_memory::PoolNotificationPump,
}

#[cfg(novarocks_dev_controls)]
fn receiver_with_limit(
    delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    limit: Option<u64>,
) -> (RealUnitReceiverFixture, Option<ReceiverMemory>) {
    configured_receiver(
        delivery,
        limit,
        crate::TransportMessageLimits::DEFAULT
            .exchange
            .content_length,
        None,
    )
}

#[cfg(novarocks_dev_controls)]
fn configured_receiver(
    delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    limit: Option<u64>,
    content_length: usize,
    observer: Option<Arc<RealUnitDecodeObservation>>,
) -> (RealUnitReceiverFixture, Option<ReceiverMemory>) {
    use novarocks_execution::runtime::exchange::{ExchangeEndpointInput, ExchangeEndpointObserver};
    use novarocks_execution::runtime::execution_runtime::{
        ExecutionRuntime, ExecutionRuntimeConfig,
    };
    use novarocks_execution::runtime::runtime_state::RuntimeErrorState;
    use novarocks_execution_types::{ExchangeInbound, ExchangeTopology, TaskFailurePhase};
    let base = base_stream();
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(base.source().task(), 0),
        base.destination(),
        base.destination_node(),
    )
    .unwrap();
    use novarocks_execution::runtime::execution_runtime::ExchangeFlowLimits;
    let manager = match limit {
        None => novarocks_worker_execution::execution_test_support::test_local_memory(),
        Some(bytes) => Arc::new(
            novarocks_memory::LocalMemoryManager::for_worker(64 << 20, 16 << 20, bytes).unwrap(),
        ),
    };
    let defaults = ExchangeFlowLimits::default();
    let limits = ExchangeFlowLimits::try_new(
        if limit.is_some() {
            96 * 1024
        } else {
            defaults.receive_window_bytes()
        },
        defaults.transport_timeout(),
        codec::grantable_delivery_payload_bytes(content_length).unwrap(),
    )
    .unwrap();
    let execution = Arc::new(
        ExecutionRuntime::new_worker(
            ExecutionRuntimeConfig {
                driver_threads: 1,
                task_concurrency: None,
                max_drivers_per_task: i32::MAX,
                driver_time_slice:
                    novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                exchange_send_buffer_bytes: 1,
                cpu_timers: Default::default(),
                partitioning_buffer_bytes: novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                local_exchange_buffer_bytes: 1,
                runtime_filter_scan_wait_time_ms_override: None,
                runtime_filter_wait_timeout_ms_override: None,
                sink_io_worker_threads: 1,
                sink_io_max_blocking_threads: 1,
            },
            novarocks_execution_testkit::execution_function_set(),
            manager.clone(), limits,
        )
        .unwrap(),
    );
    let preparation = novarocks_worker_execution::worker_task_execution::node_test_support::RpcNodePreparation::new(
        stream.destination(),
    );
    let owner = Arc::new(
        preparation
            .execution_control()
            .in_phase(TaskFailurePhase::Execution),
    );
    let failure = Arc::new(RuntimeErrorState::for_task(owner.clone()));
    let factory = novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        novarocks_execution::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        novarocks_execution::runtime::layout_probe::LayoutProbe::new("real receiver decoder"), failure.clone(),
    ).unwrap();
    let (memory, binding) = if let Some(limit) = limit {
        use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
        use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer};
        let pump = execution
            .node_memory()
            .attach_pool(manager.pool_handle().unwrap())
            .unwrap();
        let original = stream.destination();
        let id = original.query_execution_id().query_id();
        let query = manager
            .open_query(ExternalRef::new(id.high() as u64, id.low() as u64), None)
            .unwrap();
        assert_eq!(query.limit_bytes(), limit);
        let context = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(original.stage_id().get()),
            )
            .unwrap();
        // The adapter target installs the real allocation hook. Check the
        // aligned request and trailer are visible before exercising ingress.
        let block = context
            .run(|| std::hint::black_box(vec![1u8; 1024]))
            .unwrap();
        assert_eq!(context.accounted_bytes(), 1032);
        drop(block);
        assert_eq!(context.accounted_bytes(), 0);
        let binding = QueryMemoryBinding::for_worker_context(
            original.query_execution_id(),
            &manager,
            context.clone(),
        )
        .unwrap();
        binding
            .validate_task_runtime(owner.identity(), &execution)
            .unwrap();
        owner
            .execution_measurements()
            .unwrap()
            .bind_memory(context.observe());
        (
            Some(ReceiverMemory {
                context,
                _pump: pump,
            }),
            Some(binding),
        )
    } else {
        (None, None)
    };
    let inbound =
        ExchangeInbound::try_new(stream.destination_node(), vec![stream.source()], delivery)
            .unwrap();
    let topology = ExchangeTopology::try_new(Vec::new(), vec![inbound]).unwrap();
    let schema = real_unit_schema(factory.as_ref(), arrow::datatypes::DataType::Int64);
    let endpoint = execution
        .exchange_endpoint_factory()
        .create(ExchangeEndpointInput {
            key: novarocks_execution::runtime::exchange::ExchangeKey {
                task: stream.destination(),
                node_id: stream.destination_node().get(),
            },
            inbound: Arc::clone(topology.inbound_index()),
            order: novarocks_execution_types::ExchangeInputOrder::Unordered,
            wire_schema: schema.clone(),
            local_schema: schema,
            creation_factory: factory.clone(),
            control: failure.clone(),
            memory: binding,
            observer: observer.map(|observer| ExchangeEndpointObserver {
                observer,
                origin: std::time::Instant::now(),
            }),
        })
        .unwrap();
    (
        RealUnitReceiverFixture {
            stream,
            execution,
            owner,
            failure,
            factory,
            endpoint,
            _preparation: preparation,
        },
        memory,
    )
}

#[cfg(novarocks_dev_controls)]
#[test]
fn exchange_grant_window_precedes_two_real_copies_and_only_the_first_enters_custody() {
    use novarocks_execution::runtime::task::io::exchange_unit::{
        EXCHANGE_ROUTE_FAILURE_STOP, ExchangeDemandEntry, ExchangeDemandOperation,
        ExchangeUnitReceiverFrame,
    };
    use novarocks_execution_types::ExchangeDeliveryRequirement;
    use novarocks_execution_types::failure::FailureProjection;
    use novarocks_execution_types::local_memory::LocalMemoryLimitFacts;
    const UNIT: u64 = 40 * 1024;
    // One column has a 36-byte header plus one tag. The 27-byte alignment
    // prefix rounds the 40 KiB copy to one additional line plus its trailer.
    const PHYSICAL: i64 = 40 * 1024 + 64 + 8;
    let (f, memory) = receiver_with_limit(ExchangeDeliveryRequirement::MustDrain, Some(64 * 1024));
    let memory = memory.unwrap();
    let context = &memory.context;
    let factory = f.execution.exchange_endpoint_factory();
    let snapshot = || factory.try_flow_snapshot().unwrap();
    let backlog = ExchangeBacklog {
        next_sequence: ExchangeUnitSequence::try_new(1).unwrap(),
        start_offset: 0,
        pending_wire_bytes: UNIT * 2,
        head_wire_bytes: UNIT,
        following_wire_lengths: vec![UNIT],
    };
    let grant = f
        .endpoint
        .register(ExchangeDemandEntry {
            stream: f.stream,
            operation: ExchangeDemandOperation::Register(backlog),
        })
        .unwrap();
    assert_eq!(grant.facts.credit_end_offset, UNIT * 2);
    assert_eq!(snapshot().window_bytes_per_receiver, 96 * 1024);
    assert_eq!(snapshot().granted_not_received_bytes, UNIT * 2);
    assert_eq!(snapshot().received_not_claimed_bytes, 0);
    assert_eq!(context.query().outstanding_growth_bytes(), 0);
    let metadata = context.accounted_bytes();
    assert!((0..PHYSICAL).contains(&metadata));
    let deliver = |sequence| {
        f.endpoint
            .deliver(ExchangeUnitReceiverFrame::test_single_unit(
                f.stream,
                1,
                sequence,
                (sequence - 1) * UNIT,
                Bytes::from(vec![7; UNIT as usize]),
                false,
            ))
            .map_err(|refusal| refusal.failure_fact())
    };
    assert_eq!(deliver(1).unwrap().facts.custody_through, 1);
    assert_eq!(context.accounted_bytes(), metadata + PHYSICAL);
    assert_eq!(snapshot().granted_not_received_bytes, UNIT);
    assert_eq!(snapshot().received_not_claimed_bytes, UNIT);
    assert_eq!(deliver(1).unwrap().facts.custody_through, 1);
    assert_eq!(context.accounted_bytes(), metadata + PHYSICAL);
    assert_eq!(deliver(2).unwrap_err(), EXCHANGE_ROUTE_FAILURE_STOP);
    assert!(f.owner.wait_until_stopped(Duration::from_secs(2)));
    let accepted = f.owner.accepted().unwrap();
    let original = accepted.originating_failure().unwrap();
    assert!(std::ptr::eq(
        original.cause(),
        f.failure.error().unwrap().cause()
    ));
    let facts = LocalMemoryLimitFacts::from_failure(
        original.failure_fact(),
        original.safe_detail().as_str(),
    )
    .unwrap();
    assert_eq!(facts.limit_bytes, 64 * 1024);
    assert_eq!(facts.allocated_bytes, metadata + PHYSICAL);
    assert_eq!(facts.delta_bytes, PHYSICAL as u64);
    assert_eq!(live_facts(&f.endpoint).custody_through, 1);
    assert_eq!(snapshot().granted_not_received_bytes, 0);
    assert_eq!(snapshot().received_not_claimed_bytes, UNIT);
    assert_eq!(context.accounted_bytes(), metadata + PHYSICAL);
    f.endpoint.shut(EndpointClose::FailureStop);
    assert_eq!(snapshot().received_not_claimed_bytes, 0);
    drop(f);
    assert_eq!(context.accounted_bytes(), 0);
}

#[cfg(novarocks_dev_controls)]
#[test]
fn exchange_grant_claim_returns_window_before_the_last_arrow_alias_refunds_the_wire() {
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_execution::runtime::exchange::ExchangePopResult;
    use novarocks_execution::runtime::task::io::exchange_unit::{
        ExchangeDemandEntry, ExchangeUnitReceiverFrame,
    };
    use novarocks_execution_types::ExchangeDeliveryRequirement;
    use novarocks_worker_execution::execution_fixture::encode_declared_exchange_unit;
    let (f, memory) = receiver_with_limit(ExchangeDeliveryRequirement::MustDrain, Some(4 << 20));
    let memory = memory.unwrap();
    let context = &memory.context;
    let factory = f.execution.exchange_endpoint_factory();
    let receiver = f.endpoint.consumer().unwrap();
    let chunk = Chunk::try_new_with_columns(
        real_unit_schema(f.factory.as_ref(), arrow::datatypes::DataType::Int64),
        vec![Arc::new(arrow::array::Int64Array::from_iter_values(
            0..4096,
        ))],
    )
    .unwrap();
    let payload = Bytes::from(encode_declared_exchange_unit(&chunk));
    let wire = payload.len() as u64;
    let physical = (payload.len() + 27).next_multiple_of(64) as i64 + 8;
    f.endpoint
        .register(ExchangeDemandEntry::test_backlog(f.stream, 1, 0, wire))
        .unwrap();
    let before = context.accounted_bytes();
    f.endpoint
        .deliver(ExchangeUnitReceiverFrame::test_single_unit(
            f.stream, 1, 1, 0, payload, true,
        ))
        .unwrap();
    assert_eq!(context.accounted_bytes(), before + physical);
    assert_eq!(
        factory
            .try_flow_snapshot()
            .unwrap()
            .received_not_claimed_bytes,
        wire
    );
    let Some(ExchangePopResult::Chunk(decoded)) = receiver.consume_unit_for_fixture().unwrap()
    else {
        panic!("expected a decoded unit")
    };
    assert_eq!(decoded.record_batch(), chunk.record_batch());
    let alias = decoded.columns()[0].slice(123, 1);
    drop(decoded);
    assert_eq!(
        factory
            .try_flow_snapshot()
            .unwrap()
            .received_not_claimed_bytes,
        0
    );
    assert_eq!(
        factory
            .try_flow_snapshot()
            .unwrap()
            .granted_not_received_bytes,
        0
    );
    assert!(context.accounted_bytes() >= physical);
    drop(receiver);
    f.endpoint.shut(EndpointClose::Normal);
    assert_eq!(
        alias
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0),
        123
    );
    assert_eq!(context.accounted_bytes(), physical);
    drop(alias);
    assert_eq!(context.accounted_bytes(), 0);
}

#[cfg(novarocks_dev_controls)]
pub(crate) fn start_real_unit_receiver_service(
    stream: ExchangeStreamIdentity,
    execution: &novarocks_execution::runtime::execution_runtime::ExecutionRuntime,
    endpoint: Arc<ExchangeReceiveEndpoint>,
    max_blocking_threads: usize,
) -> (crate::RpcListener, crate::RpcListener, Arc<RpcClient>) {
    start_configured_receiver(
        stream,
        execution,
        endpoint,
        crate::rpc_server::RpcIngressConfig {
            worker_threads: 2,
            max_blocking_threads,
            ..Default::default()
        },
    )
}

#[cfg(novarocks_dev_controls)]
fn start_configured_receiver(
    stream: ExchangeStreamIdentity,
    execution: &novarocks_execution::runtime::execution_runtime::ExecutionRuntime,
    endpoint: Arc<ExchangeReceiveEndpoint>,
    config: crate::rpc_server::RpcIngressConfig,
) -> (crate::RpcListener, crate::RpcListener, Arc<RpcClient>) {
    use novarocks_rpc_codec::rpc::RpcEndpointDomain;
    use novarocks_rpc_transport::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
    use novarocks_rpc_trust::{RpcIncomingAdapter, RpcProcessIdentity};
    let trust = crate::worker_test_support::test_backend_rpc_trust();
    trust
        .bind_process_identity(RpcProcessIdentity::Worker(
            stream.source().task().worker_process_id(),
        ))
        .unwrap();
    let receiver_trust = crate::worker_test_support::test_backend_rpc_trust();
    receiver_trust
        .bind_process_identity(RpcProcessIdentity::Worker(
            stream.destination().worker_process_id(),
        ))
        .unwrap();
    let backend = novarocks_execution_types::WorkerProcessDescriptor::try_new(
        stream.destination().worker_process_id(),
        RuntimeEndpoint::new("127.0.0.1", 9090).unwrap(),
        RuntimeEndpoint::new("127.0.0.1", 9091).unwrap(),
        "test",
        "test",
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
    )
    .unwrap();
    let manifest =
        Arc::new(novarocks_execution_types::CatalogManifest::try_from_handles([]).unwrap());
    let backend = backend
        .with_catalog_manifest(novarocks_execution_types::CatalogManifestCommitment::new(
            novarocks_execution_types::CatalogManagementMode::Static,
            manifest.root(),
        ))
        .unwrap();
    let service = crate::worker_rpc_service::WorkerRpcService::new(
        Arc::new(UnusedIngress),
        Arc::new(UnusedIngress),
        Arc::new(UnusedIngress),
        Arc::new(Inputs(vec![endpoint])),
        execution.exchange_endpoint_factory().clone(),
        crate::worker_heartbeat::WorkerHeartbeatResponder::new(
            backend,
            Arc::new(novarocks_worker::WorkerDrainState::new()),
        ),
    )
    .with_catalog_manifest(manifest)
    .unwrap();
    let admission = RpcTransportAdmission::new().unwrap();
    let control = crate::RpcListener::start_with_admission(
        "127.0.0.1",
        0,
        service.clone(),
        receiver_trust.clone(),
        RpcIncomingAdapter::plaintext(),
        "real-exchange-control",
        RpcEndpointDomain::WorkerControl,
        "real-exchange-control",
        || {},
        || {},
        config,
        admission.clone(),
        TransportClass::Control,
        None,
    )
    .unwrap();
    let server = crate::RpcListener::start_with_admission(
        "127.0.0.1",
        0,
        service.with_exchange_demand_runtime(control.runtime_handle()),
        receiver_trust,
        RpcIncomingAdapter::plaintext(),
        "real-exchange-unit-test",
        RpcEndpointDomain::WorkerData,
        "real-exchange-unit-test",
        || {},
        || {},
        config,
        admission,
        TransportClass::Data,
        None,
    )
    .unwrap();
    let runtime = WorkerDataRuntime::new(
        tokio::runtime::Handle::current(),
        trust,
        crate::WorkerRpcTransport::Plaintext,
        crate::TransportMessageLimits::DEFAULT,
    );
    let client = Arc::new(RpcClient::new_backend_endpoint(
        runtime,
        RuntimeEndpoint::from_socket_addr(server.bound_addr())
            .rpc_endpoint()
            .clone(),
        stream.destination().worker_process_id(),
    ));
    (server, control, client)
}

#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn authenticated_tonic_unknown_reply_preserves_custody_and_consumer_decoder_failure() {
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_execution_types::exchange_stream::ExchangeAdmissionVerdict;
    use novarocks_execution_types::{ExchangeCloseDisposition, ExchangeDeliveryRequirement};
    use novarocks_worker_execution::execution_fixture::{
        declared_exchange_recipe, encode_declared_exchange_unit,
    };

    // If an assertion unwinds, release the actual blocking handler before the
    // RPC server's own Drop joins it. This does not author receiver closure.
    struct ReleaseDecode(Arc<DeliveryHold>);
    impl Drop for ReleaseDecode {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    let observation = Arc::new(RealUnitDecodeObservation::default());
    let RealUnitReceiverFixture {
        stream,
        execution,
        owner,
        failure,
        factory,
        endpoint,
        _preparation,
    } = configured_receiver(
        ExchangeDeliveryRequirement::MustDrain,
        None,
        crate::TransportMessageLimits::DEFAULT
            .exchange
            .content_length,
        Some(observation.clone()),
    )
    .0;
    let receiver = endpoint.consumer().unwrap();
    // Keep the receiver's valid NRU1 header and recipe digest, but give its
    // Int64 decoder an actual Int32 batch body. With no Schema message, the
    // four-byte values buffer must fail the receiver's eight-byte geometry
    // check after the first RPC's outcome has become unknown.
    let chunk = Chunk::try_new_with_columns(
        real_unit_schema(factory.as_ref(), arrow::datatypes::DataType::Int32),
        vec![Arc::new(arrow::array::Int32Array::from(vec![7]))],
    )
    .unwrap();
    let mut payload = encode_declared_exchange_unit(&chunk);
    let receiver_recipe = declared_exchange_recipe(&real_unit_schema(
        factory.as_ref(),
        arrow::datatypes::DataType::Int64,
    ));
    assert_eq!(&payload[..4], b"NRU1");
    payload[4..36].copy_from_slice(receiver_recipe.digest());
    assert_eq!(&payload[4..36], receiver_recipe.digest());
    let payload = Bytes::from(payload);
    let demand = unit_range(1, 0, payload.len() as u64);
    let frame = codec::encode_delivery_request(delivery(stream, demand, payload));
    let (mut server, mut control, client) =
        start_real_unit_receiver_service(stream, &execution, endpoint.clone(), 2);
    let release_on_exit = ReleaseDecode(observation.hold.clone());
    let release_custody_on_exit = ReleaseDecode(observation.custody.clone());
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[
            codec::DecodedExchangeDemandEntry { stream, operation: codec::ExchangeDemandOperation::Backlog(backlog(demand)) },
        ], FieldPath::root("real_test")).unwrap(), Duration::from_secs(2), StopSource::new().view()).await.unwrap();
        assert_eq!(codec::decode_demand_response(&reply, &[stream], FieldPath::root("real_test")).unwrap().results[0].outcome, Ok(facts(0, demand.wire_bytes)));
        let first_client = client.clone();
        let first_frame = frame.clone();
        let first = tokio::spawn(async move {
            first_client.deliver_exchange_unit_async(first_frame, Duration::from_millis(150), StopSource::new().view()).await
        });
        observation.custody.entered.notified().await;
        assert!(matches!(first.await.unwrap(), Err(crate::rpc_client::PeerRpcFailure::Unknown(_))));
        assert_eq!(observation.starts.load(Ordering::Acquire), 0);
        assert!(owner.accepted().is_none());

        let replay = client.deliver_exchange_unit_async(frame.clone(), Duration::from_secs(2), StopSource::new().view()).await.unwrap();
        assert!(matches!(codec::decode_delivery_response(&replay, stream, single_batch(demand), FieldPath::root("real_test")).unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Observed { verdict: ExchangeAdmissionVerdict::Idempotent, facts: state } if state == facts(1, demand.wire_bytes)));
        assert_eq!(observation.starts.load(Ordering::Acquire), 0);
        observation.custody.release();

        let consumer = tokio::task::spawn_blocking(move || receiver.consume_unit_for_fixture());
        observation.hold.entered.notified().await;
        let replay = client.deliver_exchange_unit_async(frame, Duration::from_secs(2), StopSource::new().view()).await.unwrap();
        assert!(matches!(codec::decode_delivery_response(&replay, stream, single_batch(demand), FieldPath::root("real_test")).unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Observed { verdict: ExchangeAdmissionVerdict::Idempotent, facts: state } if state == facts(1, demand.wire_bytes)));
        assert_eq!(observation.starts.load(Ordering::Acquire), 1);
        assert_eq!(observation.exits.load(Ordering::Acquire), 0);
        assert!(owner.accepted().is_none());
        observation.hold.release();
        observation.exited.notified().await;
        assert!(consumer.await.unwrap().is_err());
        // The decoder submits to the real Context core. Its physical exit and
        // that core's acceptance are separate facts, so observe the original
        // stop publication before borrowing the accepted originating source.
        assert!(owner.wait_until_stopped(Duration::from_secs(2)));
        let accepted = owner.accepted().expect("real decoder failure must reach the original Task owner despite Unknown");
        let original = accepted.originating_failure().expect("an originating decoder failure");
        let projected = failure.error().unwrap();
        assert!(std::ptr::eq(projected.cause(), original.cause()));
        assert!(original.detail().contains("IPC fixed-width values are too short"), "the original unit body geometry guard must author the failure: {original}");
        assert!(!original.detail().contains("recipe digest or version differs"), "the valid receiver header must reach body validation: {original}");
        assert_eq!(observation.exits.load(Ordering::Acquire), 1);
        assert_eq!(live_facts(&endpoint).custody_through, 1);
        assert_eq!(endpoint.stream_closes()[0].disposition, ExchangeCloseDisposition::Withdrawn);
    }).await;
    drop(release_on_exit);
    drop(release_custody_on_exit);
    endpoint.shut(EndpointClose::FailureStop);
    server.stop().unwrap();
    control.stop().unwrap();
    result.expect("real decoder regression exceeded its failure watchdog");
}

#[cfg(novarocks_dev_controls)]
mod delivery_limits {
    use super::*;
    use crate::rpc_server::RpcIngressConfig;
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_execution::runtime::exchange::ExchangePopResult;
    use novarocks_execution::runtime::observable::Observable;
    use novarocks_execution::runtime::task::io::exchange_stream_sender::{
        ExchangeStreamSender, ExchangeStreamSenderConfig, ExchangeStreamSenderStatus,
        ExchangeUnitSendScheduler,
    };
    use novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;
    use novarocks_execution_types::exchange_stream::ExchangeReceiptError;
    use novarocks_execution_types::failure::FailureProjection;
    use novarocks_rpc_codec::budget::ExchangeReceiveLimits;
    use novarocks_worker_execution::execution_fixture::encode_declared_exchange_unit;
    use prost::Message;

    const MIB: usize = 1 << 20;
    const TIMEOUT: Duration = Duration::from_secs(20);

    struct Receiver {
        fixture: RealUnitReceiverFixture,
        server: crate::RpcListener,
        control: crate::RpcListener,
        client: Arc<RpcClient>,
    }

    impl Receiver {
        fn new(config: RpcIngressConfig) -> Self {
            let fixture =
                configured_receiver(MustDrain, None, config.exchange.content_length, None).0;
            let (server, control, client) = start_configured_receiver(
                fixture.stream,
                &fixture.execution,
                fixture.endpoint.clone(),
                config,
            );
            Self {
                fixture,
                server,
                control,
                client,
            }
        }

        fn chunk(&self, rows: usize, value: i64) -> Chunk {
            Chunk::try_new_with_columns(
                real_unit_schema(
                    self.fixture.factory.as_ref(),
                    arrow::datatypes::DataType::Int64,
                ),
                vec![Arc::new(arrow::array::Int64Array::from(vec![value; rows]))],
            )
            .unwrap()
        }

        fn sender(
            &self,
            launcher: ExchangeGrantLauncher,
        ) -> (Arc<ExchangeStreamSender>, Arc<ExchangeUnitSendScheduler>) {
            let stream = self.fixture.stream;
            let trust = crate::worker_test_support::test_backend_rpc_trust();
            trust
                .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Worker(
                    stream.source().task().worker_process_id(),
                ))
                .unwrap();
            let runtime = WorkerDataRuntime::new(
                tokio::runtime::Handle::current(),
                trust,
                crate::WorkerRpcTransport::Plaintext,
                crate::TransportMessageLimits {
                    ordinary_request_max_bytes: MIB,
                    exchange: ExchangeReceiveLimits {
                        response_size: MIB,
                        content_length: MIB,
                    },
                    ..crate::TransportMessageLimits::DEFAULT
                },
            );
            let transmitter = crate::exchange_transmitter::grpc_exchange_transmitter(
                launcher, runtime, TIMEOUT, None,
            );
            let scheduler = ExchangeUnitSendScheduler::try_new(1, None).unwrap();
            let sender = ExchangeStreamSender::try_new(
                ExchangeStreamSenderConfig {
                    stream,
                    destination: RuntimeEndpoint::from_socket_addr(self.server.bound_addr()),
                    sender_count: 1,
                    delivery: MustDrain,
                    retry_delay: Duration::from_millis(1),
                },
                transmitter,
                scheduler.clone(),
                Arc::new(Observable::new()),
                None,
            )
            .unwrap();
            (sender, scheduler)
        }

        async fn register(
            &self,
            demand: ExchangeBacklog,
        ) -> Result<wire::RegisterExchangeDemandResponse, crate::rpc_client::PeerRpcFailure>
        {
            self.client
                .register_exchange_demand_async(
                    codec::encode_demand_request(
                        &[codec::DecodedExchangeDemandEntry {
                            stream: self.fixture.stream,
                            operation: codec::ExchangeDemandOperation::Backlog(demand),
                        }],
                        FieldPath::root("test"),
                    )
                    .unwrap(),
                    TIMEOUT,
                    StopSource::new().view(),
                )
                .await
        }

        fn stop(mut self) {
            self.fixture.endpoint.shut(EndpointClose::FailureStop);
            self.server.stop().unwrap();
            self.control.stop().unwrap();
        }
    }

    async fn settled(sender: &ExchangeStreamSender, through: u64) -> ExchangeStreamSenderStatus {
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let state = sender.snapshot();
                if state.active_control_calls == 0
                    && state.active_calls == 0
                    && (state.retention.consumed_through >= through
                        || state.status != ExchangeStreamSenderStatus::Open)
                {
                    return state.status;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("sender did not settle")
    }

    #[tokio::test]
    async fn only_receiver_content_length_bounds_a_wide_grant_and_delivery() {
        for (hard, ordinary) in [(96, 64), (64, 96)] {
            let receiver = Receiver::new(RpcIngressConfig {
                exchange: ExchangeReceiveLimits {
                    content_length: hard * MIB,
                    ..ExchangeReceiveLimits::DEFAULT
                },
                ordinary_request_max_bytes: ordinary * MIB,
                ..Default::default()
            });
            let pin = receiver.fixture.endpoint.consumer().unwrap();
            let supervisor = ExchangeGrantSupervisor::for_test();
            let (sender, scheduler) = receiver.sender(supervisor.launcher());
            let chunk = receiver.chunk(65 * MIB / 8, 7);
            let payload = Bytes::from(encode_declared_exchange_unit(&chunk));
            assert!(payload.len() > 64 * MIB);
            assert_eq!(
                sender.publish(&payload, false).unwrap().data_sequence,
                Some(1)
            );
            let status = settled(&sender, 1).await;
            if hard == 96 {
                assert_eq!(status, ExchangeStreamSenderStatus::Open);
                assert_eq!(scheduler.snapshot().counters.data_rpcs, 1);
                let Some(ExchangePopResult::Chunk(decoded)) =
                    pin.consume_unit_for_fixture().unwrap()
                else {
                    panic!("missing wide unit")
                };
                assert_eq!(decoded.record_batch(), chunk.record_batch());
            } else {
                assert_eq!(
                    status,
                    ExchangeStreamSenderStatus::Failed(
                        ExchangeReceiptError::UnitTooLarge {
                            requested: payload.len() as u64,
                            limit: codec::grantable_delivery_payload_bytes(hard * MIB)
                                .unwrap()
                                .get() as u64,
                        }
                        .failure_fact()
                    )
                );
                assert_eq!(scheduler.snapshot().counters.data_rpcs, 0);
                assert_eq!(scheduler.snapshot().counters.standalone_backlogs, 1);
            }
            sender.stop();
            settled(&sender, 1).await;
            supervisor.finish().await;
            drop(pin);
            receiver.stop();
        }
    }

    #[tokio::test]
    async fn receiver_target_packs_two_credited_units_by_complete_protobuf_size() {
        for (soft, hard, packets) in [(16, 64, 1), (8, 64, 2), (16, 8, 2)] {
            let receiver = Receiver::new(RpcIngressConfig {
                exchange: ExchangeReceiveLimits {
                    response_size: soft * MIB,
                    content_length: hard * MIB,
                },
                ..Default::default()
            });
            let stream = receiver.fixture.stream;
            let pin = receiver.fixture.endpoint.consumer().unwrap();
            let supervisor = ExchangeGrantSupervisor::for_test();
            let (sender, scheduler) = receiver.sender(supervisor.launcher());
            let small = receiver.chunk(1, 42);
            let seed = Bytes::from(encode_declared_exchange_unit(&small));
            sender.publish(&seed, false).unwrap();
            assert_eq!(settled(&sender, 1).await, ExchangeStreamSenderStatus::Open);
            let chunks = [
                receiver.chunk(5 * MIB / 8, 11),
                receiver.chunk(5 * MIB / 8, 22),
            ];
            let [one, two] = chunks
                .each_ref()
                .map(|chunk| Bytes::from(encode_declared_exchange_unit(chunk)));
            let first = unit_range(3, 2 * seed.len() as u64, one.len() as u64);
            let second = unit_range(4, first.end_offset().unwrap(), two.len() as u64);
            let mut batch = delivery(stream, first, one.clone());
            batch.units.push(codec::DecodedExchangeUnit {
                range: second,
                payload: two.clone(),
            });
            let full = codec::encode_delivery_request(batch).encode_to_vec().len();
            assert_eq!(full <= soft.min(hard) * MIB, packets == 1);
            // No yield on the current-thread runtime. The second seed's demand
            // is in flight while both following Units become available together.
            for payload in [&seed, &one, &two] {
                sender.publish(payload, false).unwrap();
            }
            assert_eq!(settled(&sender, 4).await, ExchangeStreamSenderStatus::Open);
            assert_eq!(scheduler.snapshot().counters.data_rpcs, 2 + packets);
            for expected in [&small, &small, &chunks[0], &chunks[1]] {
                let Some(ExchangePopResult::Chunk(decoded)) =
                    pin.consume_unit_for_fixture().unwrap()
                else {
                    panic!("missing credited unit")
                };
                assert_eq!(decoded.record_batch(), expected.record_batch());
            }
            sender.stop();
            settled(&sender, 4).await;
            supervisor.finish().await;
            drop(pin);
            receiver.stop();
        }
    }

    #[tokio::test]
    async fn receiver_checks_every_unit_before_grant_or_attached_custody() {
        let config = RpcIngressConfig {
            exchange: ExchangeReceiveLimits {
                content_length: MIB,
                ..ExchangeReceiveLimits::DEFAULT
            },
            ..Default::default()
        };
        let limit = codec::grantable_delivery_payload_bytes(MIB).unwrap().get() as u64;
        let oversized =
            |requested| ExchangeReceiptError::UnitTooLarge { requested, limit }.failure_fact();
        let receiver = Receiver::new(config);
        let stream = receiver.fixture.stream;
        let registered = |reply| {
            let decoded =
                codec::decode_demand_response(&reply, &[stream], FieldPath::root("test")).unwrap();
            assert_eq!(decoded.target_bytes.get(), MIB);
            decoded.results[0].outcome
        };
        let mut prefix = backlog(unit_range(1, 0, 3));
        prefix.pending_wire_bytes += limit + 1;
        prefix.following_wire_lengths.push(limit + 1);
        assert_eq!(
            registered(receiver.register(prefix).await.unwrap()),
            Err(oversized(limit + 1))
        );
        assert_eq!(
            registered(
                receiver
                    .register(backlog(unit_range(1, 0, limit + 1)))
                    .await
                    .unwrap()
            ),
            Err(oversized(limit + 1))
        );
        assert_eq!(
            registered(
                receiver
                    .register(backlog(unit_range(1, 0, limit)))
                    .await
                    .unwrap()
            ),
            Ok(facts(0, limit))
        );
        receiver.stop();

        let receiver = Receiver::new(config);
        let stream = receiver.fixture.stream;
        let small = unit_range(1, 0, 3);
        let reply = receiver.register(backlog(small)).await.unwrap();
        assert_eq!(
            codec::decode_demand_response(&reply, &[stream], FieldPath::root("test"))
                .unwrap()
                .results[0]
                .outcome,
            Ok(facts(0, 3))
        );
        let mut packet = delivery(stream, small, Bytes::from_static(b"abc"));
        packet.backlog = Some(backlog(unit_range(2, 3, limit + 1)));
        let reply = receiver
            .client
            .deliver_exchange_unit_async(
                codec::encode_delivery_request(packet),
                TIMEOUT,
                StopSource::new().view(),
            )
            .await
            .unwrap();
        assert_eq!(
            codec::decode_delivery_response(
                &reply,
                stream,
                single_batch(small),
                FieldPath::root("test")
            )
            .unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Refused(oversized(limit + 1))
        );
        assert_eq!(live_facts(&receiver.fixture.endpoint).custody_through, 0);
        receiver.stop();

        let receiver = Receiver::new(config);
        let values = [vec![1u8; 700 * 1024], vec![2u8; 700 * 1024]];
        let chunk = Chunk::try_new_with_columns(
            real_unit_schema(
                receiver.fixture.factory.as_ref(),
                arrow::datatypes::DataType::Binary,
            ),
            vec![Arc::new(arrow::array::BinaryArray::from_iter_values(
                &values,
            ))],
        )
        .unwrap();
        let payload = Bytes::from(encode_declared_exchange_unit(&chunk));
        assert!(payload.len() > MIB && payload.len() < 2 * MIB);
        let supervisor = ExchangeGrantSupervisor::for_test();
        let (sender, scheduler) = receiver.sender(supervisor.launcher());
        sender.publish(&payload, false).unwrap();
        assert_eq!(
            settled(&sender, 1).await,
            ExchangeStreamSenderStatus::Failed(oversized(payload.len() as u64))
        );
        assert_eq!(scheduler.snapshot().counters.data_rpcs, 0);
        assert_eq!(scheduler.snapshot().counters.standalone_backlogs, 1);
        supervisor.finish().await;
        receiver.stop();
    }

    #[tokio::test]
    async fn register_response_target_counts_against_control_encoding_limit() {
        for excess in [0, 1] {
            let config = RpcIngressConfig::default();
            let fixture =
                configured_receiver(MustDrain, None, config.exchange.content_length, None).0;
            let stream = fixture.stream;
            let expected = codec::encode_demand_response(
                config.exchange.target_bytes(),
                &[codec::DecodedExchangeDemandResult {
                    stream,
                    outcome: Ok(facts(0, 3)),
                }],
            );
            let (server, control, client) = start_configured_receiver(
                stream,
                &fixture.execution,
                fixture.endpoint.clone(),
                RpcIngressConfig {
                    control_response_max_bytes: expected.encode_to_vec().len() - excess,
                    ..config
                },
            );
            let receiver = Receiver {
                server,
                control,
                client,
                fixture,
            };
            let reply = receiver.register(backlog(unit_range(1, 0, 3))).await;
            if excess == 0 {
                assert_eq!(reply.unwrap(), expected);
            } else {
                assert!(
                    matches!(
                        reply,
                        Err(crate::rpc_client::PeerRpcFailure::Refused {
                            submitted: true,
                            ..
                        })
                    ),
                    "{reply:?}"
                );
            }
            assert_eq!(live_facts(&receiver.fixture.endpoint).credit_end_offset, 3);
            receiver.stop();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_subscription_only_retires_its_original_waiters_and_is_collected() {
    let stream = base_stream();
    let other = stream_of_another_query(stream);
    let withdrawn = sibling(stream, 13);
    let port = Arc::new(ScriptedStreams::default());
    port.publish(stream, facts(0, 1));
    let (mut server, runtime, publisher) =
        start_unit_service(stream, port.clone(), ExchangeEndpointFactory::default());
    port.report_to(&publisher);
    let destination = RuntimeEndpoint::from_socket_addr(server.bound_addr());
    let supervisor = ExchangeGrantSupervisor::for_test();
    let clients = ExchangeGrantClients::new(runtime, Duration::from_secs(2), supervisor.launcher());
    let (failed, mut failures) = tokio::sync::mpsc::unbounded_channel();
    let register = |key: ExchangeStreamIdentity, panic_after: bool| {
        let failed = failed.clone();
        clients
            .watch(
                destination.clone(),
                key,
                ExchangeGrantWake::new(
                    |_| {},
                    move |_| {
                        failed.send(key).unwrap();
                        assert!(!panic_after, "injected failure notification panic");
                    },
                ),
            )
            .unwrap()
    };
    let first = register(stream, true);
    let second = register(other, false);
    let departed = register(withdrawn, false);
    drop(departed);
    let receiver = stream.destination().worker_process_id();
    let original = clients.peers.lock().unwrap()[&receiver].clone();
    assert_eq!(original.watches.lock().unwrap().entries.len(), 2);

    // Leave another process pair attached to the same supervisor.
    let destination_task = stream.destination();
    let unrelated = ExchangeStreamIdentity::try_new(
        stream.source(),
        novarocks_execution_types::TaskIdentity::new(
            destination_task.query_execution_id(),
            destination_task.stage_id(),
            destination_task.task_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        stream.destination_node(),
    )
    .unwrap();
    let healthy_port = Arc::new(ScriptedStreams::default());
    healthy_port.publish(unrelated, facts(0, 1));
    let (mut healthy_server, _, healthy_publisher) = start_unit_service(
        unrelated,
        healthy_port.clone(),
        ExchangeEndpointFactory::default(),
    );
    healthy_port.report_to(&healthy_publisher);
    let (wake, mut healthy) = notice_queue();
    let healthy_registration = clients
        .watch(
            RuntimeEndpoint::from_socket_addr(healthy_server.bound_addr()),
            unrelated,
            wake,
        )
        .unwrap();
    expect_facts(&mut healthy, facts(0, 1)).await;
    original.interrupt.notify_one();
    let mut seen = BTreeSet::new();
    for _ in 0..2 {
        seen.insert(
            tokio::time::timeout(Duration::from_secs(8), failures.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(seen, BTreeSet::from([stream, other]));
    assert!(failures.try_recv().is_err());
    assert!(original.watches.lock().unwrap().entries.is_empty());
    assert!(!clients.peers.lock().unwrap().contains_key(&receiver));
    healthy_port.publish(unrelated, facts(0, 2));
    expect_facts(&mut healthy, facts(0, 2)).await;

    let (wake, mut notices) = notice_queue();
    let replacement = clients.watch(destination.clone(), stream, wake).unwrap();
    drop((first, second));
    assert!(!Arc::ptr_eq(
        &original,
        &clients.peers.lock().unwrap()[&receiver]
    ));
    expect_facts(&mut notices, facts(0, 1)).await;
    port.publish(stream, facts(0, 2));
    expect_facts(&mut notices, facts(0, 2)).await;
    drop((replacement, healthy_registration));
    supervisor.finish().await;
    assert!(clients.peers.lock().unwrap().is_empty());
    assert!(
        clients
            .watch(destination, stream, notice_queue().0)
            .is_err()
    );
    server.stop().unwrap();
    healthy_server.stop().unwrap();
}
