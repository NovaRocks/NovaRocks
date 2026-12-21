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
use crate::rpc_ingress::RpcIngressOwnership;
use novarocks_cluster_types::UniqueId;
use novarocks_execution::runtime::exchange::{
    ExchangeFailure, ExchangeReceiverPin, ExchangeReceiverSnapshot,
};
use novarocks_execution::runtime::layout_probe::LayoutProbe;
use novarocks_execution::runtime::task::io::{
    ExchangeReceiverKey, ExchangeReceiverRegistration, UnavailableExchangeReceiverPort,
};
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeBacklog, ExchangeBatchRange, ExchangeEnd, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_execution_types::{ExchangeSource, FragmentNodeId};
use tokio_stream::StreamExt;
const CONTROL_REPLY: usize = crate::TransportMessageLimits::DEFAULT.control_response_max_bytes;

#[derive(Default)]
struct TestPort {
    states: Mutex<BTreeMap<ExchangeStreamIdentity, ExchangeStreamFacts>>,
    listener: Mutex<Option<Arc<dyn ExchangeUnitStateListener>>>,
    deliveries: AtomicU64,
    delivery_hold: Mutex<Option<Arc<DeliveryHold>>>,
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

impl TestPort {
    fn publish(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        self.states.lock().unwrap().insert(stream, facts);
        self.observe(stream, facts);
    }
    fn observe(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        let listener = self.listener.lock().unwrap().clone();
        if let Some(listener) = listener {
            listener.changed(ExchangeStreamObservation { stream, facts });
        }
    }
    fn retire(&self, stream: ExchangeStreamIdentity, facts: ExchangeStreamFacts) {
        self.states.lock().unwrap().remove(&stream);
        self.observe(stream, facts);
    }
}

impl ExchangeReceiverPort for TestPort {
    fn bind_unit_receiver(
        &self,
        key: ExchangeReceiverKey,
        streams: Vec<ExchangeStreamIdentity>,
        control: Arc<novarocks_execution::runtime::runtime_state::RuntimeErrorState>,
        grantable: u64,
        observation: Option<novarocks_memory::lane::LaneShards>,
    ) -> Result<(), ExchangeFailure> {
        UnavailableExchangeReceiverPort.bind_unit_receiver(
            key,
            streams,
            control,
            grantable,
            observation,
        )
    }

    fn register_unit_demand(
        &self,
        _: ExchangeReceiverKey,
        entry: novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandEntry,
    ) -> Result<ExchangeStreamObservation, FailureFact> {
        use novarocks_execution::runtime::task::io::exchange_unit::ExchangeDemandOperation;
        let facts = {
            let mut states = self.states.lock().unwrap();
            let facts = states.entry(entry.stream).or_default();
            match entry.operation {
                ExchangeDemandOperation::Register(demand) if !facts.sender_stopped => {
                    facts.credit_end_offset = facts
                        .credit_end_offset
                        .max(demand.start_offset + demand.pending_wire_bytes)
                }
                ExchangeDemandOperation::TerminalEnd(end) if !facts.sender_stopped => {
                    facts.observed_end_sequence = Some(end.sequence);
                    facts.custody_through = end.sequence.get();
                }
                ExchangeDemandOperation::Register(_) | ExchangeDemandOperation::TerminalEnd(_) => {}
                ExchangeDemandOperation::StopSender => facts.sender_stopped = true,
            }
            *facts
        };
        self.observe(entry.stream, facts);
        Ok(ExchangeStreamObservation {
            stream: entry.stream,
            facts,
        })
    }
    fn receive_unit(
        &self,
        key: ExchangeReceiverKey,
        mut frame: novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceiverFrame,
    ) -> Result<
        novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceipt,
        FailureFact,
    > {
        use novarocks_execution::runtime::task::io::exchange_unit::{
            ExchangeDemandEntry, ExchangeDemandOperation,
        };
        if let Some(backlog) = frame.backlog.take() {
            self.register_unit_demand(
                key,
                ExchangeDemandEntry {
                    stream: frame.stream,
                    operation: ExchangeDemandOperation::Register(backlog),
                },
            )?;
        }
        self.deliveries.fetch_add(1, Ordering::Relaxed);
        let request_range = ExchangeBatchRange {
            first: frame.units.first().unwrap().range.sequence,
            last: frame.units.last().unwrap().range.sequence,
        };
        let hold = self.delivery_hold.lock().unwrap().clone();
        if let Some(hold) = hold {
            hold.block();
        }
        let facts = {
            let mut states = self.states.lock().unwrap();
            let facts = states.entry(frame.stream).or_default();
            facts.custody_through = facts.custody_through.max(request_range.last.get());
            if let Some(end) = frame.terminal_end {
                facts.observed_end_sequence = Some(end.sequence);
                facts.custody_through = end.sequence.get();
            }
            *facts
        };
        Ok(novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitReceipt {
            request_range,
            verdict: novarocks_execution_types::ordered_retained_stream::exchange::ExchangeAdmissionVerdict::Applied, facts,
        })
    }
    fn unit_sender_states(
        &self,
        sender: WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Result<Vec<ExchangeStreamObservation>, FailureFact> {
        Ok(self
            .states
            .lock()
            .unwrap()
            .iter()
            .filter(|(stream, _)| {
                stream.source().task().worker_process_id() == sender
                    && after.is_none_or(|after| **stream > after)
            })
            .take(limit)
            .map(|(stream, facts)| ExchangeStreamObservation {
                stream: *stream,
                facts: *facts,
            })
            .collect())
    }
    fn set_unit_state_listener(
        &self,
        listener: Arc<dyn ExchangeUnitStateListener>,
    ) -> Result<(), FailureFact> {
        *self.listener.lock().unwrap() = Some(listener);
        Ok(())
    }
    fn register(&self, registration: ExchangeReceiverRegistration) -> Result<(), ExchangeFailure> {
        UnavailableExchangeReceiverPort.register(registration)
    }

    fn cancel(&self, _: ExchangeReceiverKey) {}
    fn cancel_failed(&self, _: ExchangeReceiverKey) {}
    fn remove(&self, _: ExchangeReceiverKey) {}
    fn cancel_task(&self, _: UniqueId) {}
    fn receiver_pin(
        &self,
        key: ExchangeReceiverKey,
        count: usize,
    ) -> Result<ExchangeReceiverPin, ExchangeFailure> {
        UnavailableExchangeReceiverPort.receiver_pin(key, count)
    }
    fn stream_close_facts(
        &self,
        key: ExchangeReceiverKey,
        streams: &[ExchangeStreamIdentity],
    ) -> Result<Vec<novarocks_execution_types::ExchangeStreamClose>, ExchangeFailure> {
        // This subscription script has no actual consuming input and therefore
        // cannot author a close disposition from its observation-only states.
        UnavailableExchangeReceiverPort.stream_close_facts(key, streams)
    }

    fn snapshot(&self, _: ExchangeReceiverKey) -> Option<ExchangeReceiverSnapshot> {
        None
    }
}

fn base_stream() -> ExchangeStreamIdentity {
    crate::exchange_transmitter::tests::unit_frame()
        .receiver
        .stream
}
fn sibling(base: ExchangeStreamIdentity, node: usize) -> ExchangeStreamIdentity {
    ExchangeStreamIdentity::try_new(
        ExchangeSource::new(
            base.source().task(),
            base.source().task_key(),
            base.source().sender_ordinal(),
        ),
        base.destination(),
        base.destination_task_key(),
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
        sender_stopped: true,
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
        sender_id: 0,
        backend_number: 0,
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
        destination: RuntimeEndpoint::new("127.0.0.1", 9090).unwrap(),
        pair: ExchangeProcessPair::for_stream(stream),
        watches: Mutex::default(),
        revision: AtomicU64::new(0),
        generation: AtomicU64::new(2),
        changed: Notify::new(),
        stop: CancellationToken::new(),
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
    let port = Arc::new(TestPort::default());
    let publisher = ExchangeGrantPublisher::install(port.clone(), Some(&owner)).unwrap();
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
    let port = Arc::new(TestPort::default());
    for node in 0..PAGE + 3 {
        port.states
            .lock()
            .unwrap()
            .insert(sibling(base, node), facts(0, 1));
    }
    let publisher = ExchangeGrantPublisher::install(port.clone(), None).unwrap();
    let mut stream = publisher
        .subscribe(subscription(base, 1), CONTROL_REPLY)
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert!(first.snapshot && !first.snapshot_complete);
    assert_eq!(first.states.len(), PAGE);
    let retired = sibling(base, 0);
    let terminal = ExchangeStreamFacts {
        sender_stopped: true,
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
    let port = Arc::new(TestPort::default());
    let states = streams.map(|stream| {
        port.publish(stream, facts(1, 3));
        codec::DecodedExchangeStreamState {
            stream,
            facts: facts(1, 3),
        }
    });
    let limit = snapshot_size(request, vec![states[0]]);
    assert!(snapshot_size(request, states.to_vec()) > limit);
    let publisher = ExchangeGrantPublisher::install(port.clone(), None).unwrap();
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
        let port = Arc::new(TestPort::default());
        let mut states = Vec::new();
        if !empty {
            port.publish(base, facts(1, 3));
            states.push(codec::DecodedExchangeStreamState {
                stream: base,
                facts: facts(1, 3),
            });
        }
        let size = snapshot_size(request, states);
        let publisher = ExchangeGrantPublisher::install(port, None).unwrap();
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
    let port = Arc::new(TestPort::default());
    port.states.lock().unwrap().insert(base, facts(0, 1));
    let publisher = ExchangeGrantPublisher::install(port.clone(), None).unwrap();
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
    let port = Arc::new(TestPort::default());
    let publisher = ExchangeGrantPublisher::install(port.clone(), None).unwrap();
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
    let port = Arc::new(TestPort::default());
    let publisher = ExchangeGrantPublisher::install(port.clone(), None).unwrap();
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
    let port = Arc::new(TestPort::default());
    let publisher = ExchangeGrantPublisher::install(port, None).unwrap();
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
    let port = Arc::new(TestPort::default());
    let publisher = ExchangeGrantPublisher::install(port.clone(), None).unwrap();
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
fn snapshot_absence_resynchronizes_without_synthesizing_facts_and_callbacks_are_unlocked() {
    let base = base_stream();
    let peer = peer(base);
    let notices = Arc::new(Mutex::new(Vec::new()));
    let weak = Arc::downgrade(&peer);
    let captured = notices.clone();
    let wake: ExchangeGrantWake = Arc::new(move |notice| {
        assert!(weak.upgrade().unwrap().watches.try_lock().is_ok());
        captured.lock().unwrap().push(notice);
    });
    peer.watches.lock().unwrap().entries.insert(
        base,
        Watcher {
            wake,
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
    peer.stop.cancel();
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

fn installed_plane(
    stream: ExchangeStreamIdentity,
    port: Arc<TestPort>,
) -> (
    crate::exchange_data_plane::RpcExchangeDataPlane,
    Arc<novarocks_worker::TaskInboundCapabilities>,
) {
    use novarocks_execution_types::{
        ExchangeDeliveryRequirement, ExchangeInbound, ExchangeTopology, TaskDescriptor,
    };
    let topology = ExchangeTopology::try_new(
        Vec::new(),
        vec![
            ExchangeInbound::try_new(
                stream.destination_node(),
                vec![stream.source()],
                ExchangeDeliveryRequirement::DemandDriven,
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let descriptor = TaskDescriptor::try_new(
        stream.destination(),
        stream.destination_task_key(),
        std::num::NonZeroUsize::new(1).unwrap(),
        Vec::new(),
        topology,
    )
    .unwrap();
    let capabilities = novarocks_worker::TaskInboundCapabilities::new();
    capabilities.install(Arc::new(descriptor)).unwrap();
    (
        crate::exchange_data_plane::RpcExchangeDataPlane::new(
            port,
            capabilities.clone(),
            stream.destination().worker_process_id(),
        ),
        capabilities,
    )
}

#[test]
fn worker_exact_route_authorizes_unit_piggyback_demand_and_stop_roundtrips() {
    let base = base_stream();
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(base.source().task(), base.source().task_key(), 0),
        base.destination(),
        base.destination_task_key(),
        base.destination_node(),
    )
    .unwrap();
    let port = Arc::new(TestPort::default());
    let (plane, _capabilities) = installed_plane(stream, port.clone());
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
    assert!(port.states.lock().unwrap().is_empty());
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
    assert_eq!(port.deliveries.load(Ordering::Relaxed), 1);
    let stop = codec::DecodedExchangeDemandEntry {
        stream,
        operation: codec::ExchangeDemandOperation::StopSender,
    };
    plane
        .register_unit_demands(
            codec::encode_demand_request(&[stop], FieldPath::root("test")).unwrap(),
            sender,
        )
        .unwrap();
    plane
        .register_unit_demands(
            codec::encode_demand_request(&[registration], FieldPath::root("test")).unwrap(),
            sender,
        )
        .unwrap();
    assert!(port.states.lock().unwrap()[&stream].sender_stopped);
    // Another destination node is not in the Worker's frozen inbound roster.
    let absent = sibling(stream, 99);
    let entry = codec::DecodedExchangeDemandEntry {
        stream: absent,
        operation: codec::ExchangeDemandOperation::StopSender,
    };
    let response = plane
        .register_unit_demands(
            codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(),
            sender,
        )
        .unwrap();
    assert!(
        codec::decode_demand_response(&response, &[absent], FieldPath::root("test"))
            .unwrap()
            .results[0]
            .outcome
            .is_err()
    );
    assert!(!port.states.lock().unwrap().contains_key(&absent));
}

#[test]
fn subscription_validates_authenticated_pair_zero_generation_and_missing_receiver_owner() {
    let base = base_stream();
    let sender = base.source().task().worker_process_id();
    let port = Arc::new(TestPort::default());
    let plane = crate::exchange_data_plane::RpcExchangeDataPlane::new(
        port,
        novarocks_worker::TaskInboundCapabilities::new(),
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
    let unavailable = crate::exchange_data_plane::RpcExchangeDataPlane::new(
        Arc::new(UnavailableExchangeReceiverPort),
        novarocks_worker::TaskInboundCapabilities::new(),
        base.destination().worker_process_id(),
    );
    let error = unavailable
        .subscribe_unit_grants(request, sender, CONTROL_REPLY, deadline)
        .err()
        .unwrap();
    let expected = UnavailableExchangeReceiverPort
        .unit_sender_states(sender, None, 1)
        .unwrap_err();
    assert_eq!(status_failure(&error), Some(expected));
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
    ) -> Result<wire::GetFinalTaskInfoResponse, Status> {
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
    ) -> novarocks_worker::runtime_filter::domain::BackendIngressResult {
        unreachable!()
    }
}

#[tokio::test]
async fn authenticated_tonic_ingress_backend_service_roundtrips_all_three_unit_methods() {
    use novarocks_rpc_codec::rpc::RpcEndpointDomain;
    use novarocks_rpc_transport::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
    use novarocks_rpc_trust::{RpcIncomingAdapter, RpcProcessIdentity};

    let peer_observation = novarocks_worker_execution::execution_test_support::test_local_memory()
        .create_service_observation();
    let expected_origin = peer_observation.explicit_owner().reference().unwrap();
    let base = base_stream();
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(base.source().task(), base.source().task_key(), 0),
        base.destination(),
        base.destination_task_key(),
        base.destination_node(),
    )
    .unwrap();
    let port = Arc::new(TestPort::default());
    let (_, capabilities) = installed_plane(stream, port.clone());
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
        port.clone(),
        capabilities.clone(),
        crate::worker_heartbeat::WorkerHeartbeatResponder::new(
            descriptor,
            Arc::new(novarocks_worker::WorkerDrainState::new()),
        ),
    )
    .with_exchange_demand_runtime(tokio::runtime::Handle::current());
    let mut server = crate::RpcListener::start_with_admission(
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
    )
    .with_transport_memory_observation(peer_observation);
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
        let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(), Duration::from_secs(2), CancellationToken::new()).await.unwrap();
        assert_eq!(codec::decode_demand_response(&reply, &[stream], FieldPath::root("test")).unwrap().results[0].outcome, Ok(facts(0, 3)));
        let reply = client.deliver_exchange_unit_async(codec::encode_delivery_request(delivery(stream, first, Bytes::from_static(b"abc"))), Duration::from_secs(2), CancellationToken::new()).await.unwrap();
        assert!(matches!(codec::decode_delivery_response(&reply, stream, single_batch(first), FieldPath::root("test")).unwrap(), codec::DecodedExchangeDeliveryOutcome::Observed { facts: state, .. } if state == facts(1, 3)));
        let end = terminal_end(first);
        let entry = codec::DecodedExchangeDemandEntry {
            stream,
            operation: codec::ExchangeDemandOperation::TerminalEnd(end),
        };
        let end_reply = client.register_exchange_demand_async(
            codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(),
            Duration::from_secs(2), CancellationToken::new(),
        ).await.unwrap();
        let ended = ExchangeStreamFacts {
            observed_end_sequence: Some(end.sequence),
            ..facts(2, 3)
        };
        assert_eq!(end_reply.target_bytes, 16 << 20);
        assert_eq!(codec::decode_demand_response(&end_reply, &[stream], FieldPath::root("test"))
            .unwrap().results[0].outcome, Ok(ended));
        let subscription = subscription(stream, 1);
        let mut live = client.subscribe_exchange_grants_async(codec::encode_grant_subscription(subscription), Duration::from_secs(2), CancellationToken::new()).await.unwrap();
        let page = live.message().await.unwrap().unwrap();
        assert_eq!(codec::decode_grant_batch(&page, subscription, FieldPath::root("test")).unwrap().states[0].facts, ended);
        assert!(live.message().await.unwrap().unwrap().snapshot_complete);
        port.publish(stream, ExchangeStreamFacts { sender_stopped: true, ..ended });
        let delta = live.message().await.unwrap().unwrap();
        assert!(codec::decode_grant_batch(&delta, subscription, FieldPath::root("test")).unwrap().states[0].facts.sender_stopped);
        drop(live);
        // The owner counter survives removing the last watch. Each reopened
        // observation begins with an authoritative snapshot on the same peer.
        let clients = ExchangeGrantClients::new(runtime.clone(), Duration::from_secs(2));
        // The manual subscription already used generation one on this sender.
        // Reopening must continue the same process counter.
        let mut prior = subscription.generation.get();
        clients.generations.store(prior, Ordering::Release);
        for _ in 0..2 {
            let (notice_tx, notice_rx) = tokio::sync::oneshot::channel();
            let notice_tx = Mutex::new(Some(notice_tx));
            clients.watch(RuntimeEndpoint::from_socket_addr(server.bound_addr()), stream, Arc::new(move |notice| {
                if let Some(sender) = notice_tx.lock().unwrap().take() {
                    let _ = sender.send((notice, tagged_allocation_origin()));
                }
            })).unwrap();
            let (notice, source) = notice_rx.await.unwrap();
            let ExchangeGrantNotice::Facts(facts) = notice else {
                panic!("expected authoritative facts on reopen");
            };
            assert!(facts.sender_stopped);
            assert_eq!(source, expected_origin, "the original shared peer task observes its own work");
            let generation = clients.generations.load(Ordering::Acquire);
            assert!(generation > prior); prior = generation;
            clients.forget(stream);
            assert!(clients.peers.lock().unwrap().is_empty());
        }
        drop(clients);
        // A pre-dispatch cancellation proves no request was processed.
        let cancelled = CancellationToken::new(); cancelled.cancel();
        assert!(matches!(client.deliver_exchange_unit_async(codec::encode_delivery_request(delivery(stream, first, Bytes::from_static(b"abc"))), Duration::from_secs(2), cancelled).await, Err(crate::rpc_client::PeerRpcFailure::NotProcessed(_))));
        // The remote handler is definitely executing before the local deadline.
        // Its blocking owner survives the caller's Unknown notification.
        let hold = Arc::new(DeliveryHold::default());
        *port.delivery_hold.lock().unwrap() = Some(hold.clone());
        let transmitter = crate::exchange_transmitter::grpc_exchange_transmitter(runtime.clone(), Duration::from_millis(500), novarocks_worker::TaskInboundCapabilities::new(), #[cfg(novarocks_dev_controls)] None);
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
                stream, sender_count: 1, sender_id: 0, backend_number: 0,
                units: vec![novarocks_execution::runtime::task::io::exchange_unit::ExchangeUnitPayload {
                    range: first,
                    payload: Bytes::from_static(b"abc"),
                }],
                terminal_end: Some(terminal_end(first)), backlog: None,
            },
        }, CancellationToken::new(), activity, Box::new(move |outcome| { let _ = done_tx.send((outcome, exited.load(Ordering::Acquire))); }));
        hold.entered.notified().await;
        // The sole ordinary body and blocking positions remain occupied. A
        // new subscription and short control use the original connection.
        let next_generation = super::tests::subscription(stream, prior + 1);
        let mut replacement = client.subscribe_exchange_grants_async(
            codec::encode_grant_subscription(next_generation),
            Duration::from_secs(2),
            CancellationToken::new(),
        ).await.unwrap();
        assert!(replacement.message().await.unwrap().is_some());
        let state = client.register_exchange_demand_async(
            codec::encode_demand_request(&[codec::DecodedExchangeDemandEntry {
                stream,
                operation: codec::ExchangeDemandOperation::StopSender,
            }], FieldPath::root("saturated")).unwrap(),
            Duration::from_secs(2), CancellationToken::new(),
        ).await.unwrap();
        assert!(codec::decode_demand_response(&state, &[stream], FieldPath::root("saturated"))
            .unwrap().results[0].outcome.unwrap().sender_stopped);
        drop(replacement);
        let (outcome, released_at_notification) = done_rx.await.unwrap();
        hold.release();
        assert!(matches!(outcome, novarocks_execution::runtime::task::io::exchange_unit::ExchangeCallOutcome::Unknown(_)));
        assert!(!released_at_notification);
        exit_rx.await.unwrap();

        // Retained Worker close facts answer late data, End and demand on the
        // real authenticated RPC service without reentering the live port.
        use novarocks_execution_types::{
            ExchangeCloseDisposition, ExchangeDeliveryRequirement, ExchangeInbound,
            ExchangeStreamClose, ExchangeTopology, TaskDescriptor, TaskIdentity,
        };
        let deliveries = port.deliveries.load(Ordering::Relaxed);
        for (ordinal, delivery, disposition) in [
            (41, ExchangeDeliveryRequirement::MustDrain,
                ExchangeCloseDisposition::Consumed { final_sequence: ExchangeUnitSequence::try_new(2).unwrap() }),
            (42, ExchangeDeliveryRequirement::DemandDriven, ExchangeCloseDisposition::Withdrawn),
        ] {
            let destination = TaskIdentity::new(
                stream.destination().query_execution_id(), stream.destination().stage_id(),
                novarocks_execution_types::TaskId::new(ordinal).unwrap(), stream.destination().worker_process_id(),
            );
            let closed = ExchangeStreamIdentity::try_new(
                stream.source(), destination, UniqueId::new(91844, i64::from(ordinal)), stream.destination_node(),
            ).unwrap();
            let descriptor = TaskDescriptor::try_new(
                destination, closed.destination_task_key(), std::num::NonZeroUsize::new(1).unwrap(),
                Vec::new(), ExchangeTopology::try_new(Vec::new(), vec![ExchangeInbound::try_new(
                    closed.destination_node(), vec![closed.source()], delivery,
                ).unwrap()]).unwrap(),
            ).unwrap();
            capabilities.install(Arc::new(descriptor.clone())).unwrap();
            if delivery == ExchangeDeliveryRequirement::MustDrain {
                assert!(capabilities.close_normally_with_facts(&descriptor, vec![ExchangeStreamClose {
                    stream: closed, disposition: ExchangeCloseDisposition::Withdrawn,
                }], || panic!("strict withdrawal must not retire the receiver")).is_err());
            }
            capabilities.close_normally_with_facts(&descriptor, vec![ExchangeStreamClose {
                stream: closed, disposition,
            }], || {}).unwrap();
            let expected = match disposition {
                ExchangeCloseDisposition::Consumed { final_sequence } => ExchangeStreamFacts {
                    custody_through: final_sequence.get(),
                    observed_end_sequence: Some(final_sequence),
                    receiver_closed: Some(disposition),
                    ..Default::default()
                },
                ExchangeCloseDisposition::Withdrawn => ExchangeStreamFacts {
                    receiver_closed: Some(disposition),
                    ..Default::default()
                },
            };
            let frame = self::delivery(closed, first, Bytes::from_static(b"abc"));
            let reply = client.deliver_exchange_unit_async(codec::encode_delivery_request(frame.clone()),
                Duration::from_secs(2), CancellationToken::new()).await.unwrap();
            assert!(matches!(codec::decode_delivery_response(&reply, closed, single_batch(first), FieldPath::root("test")).unwrap(),
                codec::DecodedExchangeDeliveryOutcome::Observed { verdict: novarocks_execution_types::ordered_retained_stream::exchange::ExchangeAdmissionVerdict::Idempotent, facts } if facts == expected));
            for operation in [
                codec::ExchangeDemandOperation::Backlog(backlog(first)),
                codec::ExchangeDemandOperation::TerminalEnd(terminal_end(first)),
                codec::ExchangeDemandOperation::StopSender,
            ] {
                let entry = codec::DecodedExchangeDemandEntry { stream: closed, operation };
                let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[entry], FieldPath::root("test")).unwrap(),
                    Duration::from_secs(2), CancellationToken::new()).await.unwrap();
                assert_eq!(codec::decode_demand_response(&reply, &[closed], FieldPath::root("test")).unwrap().results[0].outcome, Ok(expected));
            }
            let mut frame = frame;
            frame.sender_count = 2;
            let reply = client.deliver_exchange_unit_async(codec::encode_delivery_request(frame),
                Duration::from_secs(2), CancellationToken::new()).await.unwrap();
            assert!(matches!(codec::decode_delivery_response(&reply, closed, single_batch(first), FieldPath::root("test")).unwrap(),
                codec::DecodedExchangeDeliveryOutcome::Refused(_)));
            let absent = sibling(closed, closed.destination_node().get() as usize + 1);
            let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[
                codec::DecodedExchangeDemandEntry { stream: absent, operation: codec::ExchangeDemandOperation::Backlog(backlog(first)) },
            ], FieldPath::root("test")).unwrap(), Duration::from_secs(2), CancellationToken::new()).await.unwrap();
            assert!(codec::decode_demand_response(&reply, &[absent], FieldPath::root("test")).unwrap().results[0].outcome.is_err());
            assert!(!port.states.lock().unwrap().contains_key(&closed));
        }
        assert_eq!(port.deliveries.load(Ordering::Relaxed), deliveries);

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
    pub(crate) factory: Arc<dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory>,
    pub(crate) port: Arc<novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort>,
    pub(crate) key: ExchangeReceiverKey,
    registry_key: novarocks_execution::runtime::exchange::ExchangeKey,
    pub(crate) descriptor: Arc<novarocks_execution_types::TaskDescriptor>,
    _preparation: novarocks_worker_execution::worker_task_execution::node_test_support::RpcNodePreparation,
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
    )
}

#[cfg(novarocks_dev_controls)]
fn configured_receiver(
    delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    limit: Option<u64>,
    content_length: usize,
) -> (RealUnitReceiverFixture, Option<ReceiverMemory>) {
    use novarocks_execution::runtime::exchange::{ExchangeColumnBinding, ExchangeKey};
    use novarocks_execution::runtime::execution_runtime::{
        ExecutionRuntime, ExecutionRuntimeConfig,
    };
    use novarocks_execution::runtime::runtime_state::RuntimeErrorState;
    use novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort;
    use novarocks_execution_types::{
        ExchangeInbound, ExchangeTopology, TaskDescriptor, TaskFailurePhase,
    };
    let base = base_stream();
    let stream = ExchangeStreamIdentity::try_new(
        ExchangeSource::new(base.source().task(), base.source().task_key(), 0),
        base.destination(),
        base.destination_task_key(),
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
                driver_time_slice:
                    novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                exchange_send_buffer_bytes: 1,
                partitioning_buffer_bytes: novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                operator_buffer_chunks: 1,
                local_exchange_buffer_mem_limit_per_driver: 1,
                local_exchange_max_buffered_rows: 1,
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
        LayoutProbe::new("real receiver decoder"), failure.clone(),
    ).unwrap();
    let port = Arc::new(ExecutionRuntimeExchangeReceiverPort::new(execution.clone()));
    let key = ExchangeReceiverKey {
        task_key: stream.destination_task_key(),
        node_id: stream.destination_node().get(),
    };
    port.register({
        let expected_chunk_schema =
            real_unit_schema(factory.as_ref(), arrow::datatypes::DataType::Int64);
        ExchangeReceiverRegistration {
            key,
            expected_senders: 1,
            wire_chunk_schema: expected_chunk_schema.clone(),
            expected_chunk_schema,
            column_binding: ExchangeColumnBinding::Positional,
            creation_factory: factory.clone(),
        }
    })
    .unwrap();
    let memory = if let Some(limit) = limit {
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
        port.bind_unit_receiver_with_memory(
            key,
            vec![stream],
            failure.clone(),
            limits.max_unit_payload_bytes() as u64,
            binding,
            novarocks_execution_types::ExchangeInputOrder::Unordered,
        )
        .unwrap();
        Some(ReceiverMemory {
            context,
            _pump: pump,
        })
    } else {
        port.bind_unit_receiver(
            key,
            vec![stream],
            failure.clone(),
            limits.max_unit_payload_bytes() as u64,
            None,
        )
        .unwrap();
        None
    };
    let registry_key = ExchangeKey {
        task_key_hi: key.task_key.high(),
        task_key_lo: key.task_key.low(),
        node_id: key.node_id,
    };
    let descriptor = TaskDescriptor::try_new(
        stream.destination(),
        key.task_key,
        std::num::NonZeroUsize::new(1).unwrap(),
        Vec::new(),
        ExchangeTopology::try_new(
            Vec::new(),
            vec![
                ExchangeInbound::try_new(
                    stream.destination_node(),
                    vec![stream.source()],
                    delivery,
                )
                .unwrap(),
            ],
        )
        .unwrap(),
    )
    .unwrap();
    (
        RealUnitReceiverFixture {
            stream,
            execution,
            owner,
            failure,
            factory,
            port,
            key,
            registry_key,
            descriptor: Arc::new(descriptor),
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
    let registry = f.execution.exchange_registry();
    let snapshot = || registry.try_flow_snapshot().unwrap();
    let backlog = ExchangeBacklog {
        next_sequence: ExchangeUnitSequence::try_new(1).unwrap(),
        start_offset: 0,
        pending_wire_bytes: UNIT * 2,
        head_wire_bytes: UNIT,
        following_wire_lengths: vec![UNIT],
    };
    let grant = f
        .port
        .register_unit_demand(
            f.key,
            ExchangeDemandEntry {
                stream: f.stream,
                operation: ExchangeDemandOperation::Register(backlog),
            },
        )
        .unwrap();
    assert_eq!(grant.facts.credit_end_offset, UNIT * 2);
    assert_eq!(snapshot().window_bytes_per_receiver, 96 * 1024);
    assert_eq!(snapshot().granted_not_received_bytes, UNIT * 2);
    assert_eq!(snapshot().received_not_claimed_bytes, 0);
    assert_eq!(context.query().outstanding_growth_bytes(), 0);
    let metadata = context.accounted_bytes();
    assert!((0..PHYSICAL).contains(&metadata));
    let deliver = |sequence| {
        f.port.receive_unit(
            f.key,
            ExchangeUnitReceiverFrame::test_single_unit(
                f.stream,
                1,
                sequence,
                (sequence - 1) * UNIT,
                Bytes::from(vec![7; UNIT as usize]),
                false,
            ),
        )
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
    let page = registry.unit_sender_states(f.stream.source().task().worker_process_id(), None, 1);
    assert_eq!(page[0].facts.custody_through, 1);
    assert_eq!(snapshot().granted_not_received_bytes, 0);
    assert_eq!(snapshot().received_not_claimed_bytes, UNIT);
    assert_eq!(context.accounted_bytes(), metadata + PHYSICAL);
    f.port.cancel_failed(f.key);
    f.port.remove(f.key);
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
    let registry = f.execution.exchange_registry();
    let receiver = f.port.receiver_pin(f.key, 1).unwrap();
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
    f.port
        .register_unit_demand(
            f.key,
            ExchangeDemandEntry::test_backlog(f.stream, 1, 0, wire),
        )
        .unwrap();
    let before = context.accounted_bytes();
    f.port
        .receive_unit(
            f.key,
            ExchangeUnitReceiverFrame::test_single_unit(f.stream, 1, 1, 0, payload, true),
        )
        .unwrap();
    assert_eq!(context.accounted_bytes(), before + physical);
    assert_eq!(
        registry
            .try_flow_snapshot()
            .unwrap()
            .received_not_claimed_bytes,
        wire
    );
    let Some(ExchangePopResult::Chunk(decoded)) = receiver.consume_unit_for_fixture(1).unwrap()
    else {
        panic!("expected a decoded unit")
    };
    assert_eq!(decoded.record_batch(), chunk.record_batch());
    let alias = decoded.columns()[0].slice(123, 1);
    drop(decoded);
    assert_eq!(
        registry
            .try_flow_snapshot()
            .unwrap()
            .received_not_claimed_bytes,
        0
    );
    assert_eq!(
        registry
            .try_flow_snapshot()
            .unwrap()
            .granted_not_received_bytes,
        0
    );
    assert!(context.accounted_bytes() >= physical);
    drop(receiver);
    f.port.remove(f.key);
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
    port: Arc<novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort>,
    descriptor: Arc<novarocks_execution_types::TaskDescriptor>,
    max_blocking_threads: usize,
) -> (
    crate::RpcListener,
    crate::RpcListener,
    Arc<RpcClient>,
    Arc<novarocks_worker::TaskInboundCapabilities>,
) {
    start_configured_receiver(
        stream,
        port,
        descriptor,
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
    port: Arc<novarocks_execution::runtime::task::io::exchange_receiver::ExecutionRuntimeExchangeReceiverPort>,
    descriptor: Arc<novarocks_execution_types::TaskDescriptor>,
    config: crate::rpc_server::RpcIngressConfig,
) -> (
    crate::RpcListener,
    crate::RpcListener,
    Arc<RpcClient>,
    Arc<novarocks_worker::TaskInboundCapabilities>,
) {
    use novarocks_rpc_codec::rpc::RpcEndpointDomain;
    use novarocks_rpc_transport::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
    use novarocks_rpc_trust::{RpcIncomingAdapter, RpcProcessIdentity};
    let capabilities = novarocks_worker::TaskInboundCapabilities::new();
    capabilities.install(descriptor).unwrap();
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
        port.clone(),
        capabilities.clone(),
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
    (server, control, client, capabilities)
}

#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn authenticated_tonic_unknown_reply_preserves_custody_and_consumer_decoder_failure() {
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeAdmissionVerdict;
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

    let RealUnitReceiverFixture {
        stream,
        execution,
        owner,
        failure,
        factory,
        port,
        key,
        registry_key,
        descriptor,
        _preparation,
    } = real_unit_receiver_fixture(ExchangeDeliveryRequirement::MustDrain);
    let registry = execution.exchange_registry();
    let observation = Arc::new(RealUnitDecodeObservation::default());
    registry
        .install_test_observer(registry_key, observation.clone())
        .unwrap();
    let receiver = port.receiver_pin(key, 1).unwrap();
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
    let (mut server, mut control, client, _capabilities) =
        start_real_unit_receiver_service(stream, port.clone(), descriptor, 2);
    let release_on_exit = ReleaseDecode(observation.hold.clone());
    let release_custody_on_exit = ReleaseDecode(observation.custody.clone());
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let reply = client.register_exchange_demand_async(codec::encode_demand_request(&[
            codec::DecodedExchangeDemandEntry { stream, operation: codec::ExchangeDemandOperation::Backlog(backlog(demand)) },
        ], FieldPath::root("real_test")).unwrap(), Duration::from_secs(2), CancellationToken::new()).await.unwrap();
        assert_eq!(codec::decode_demand_response(&reply, &[stream], FieldPath::root("real_test")).unwrap().results[0].outcome, Ok(facts(0, demand.wire_bytes)));
        let first_client = client.clone();
        let first_frame = frame.clone();
        let first = tokio::spawn(async move {
            first_client.deliver_exchange_unit_async(first_frame, Duration::from_millis(150), CancellationToken::new()).await
        });
        observation.custody.entered.notified().await;
        assert!(matches!(first.await.unwrap(), Err(crate::rpc_client::PeerRpcFailure::Unknown(_))));
        assert_eq!(observation.starts.load(Ordering::Acquire), 0);
        assert!(owner.accepted().is_none());

        let replay = client.deliver_exchange_unit_async(frame.clone(), Duration::from_secs(2), CancellationToken::new()).await.unwrap();
        assert!(matches!(codec::decode_delivery_response(&replay, stream, single_batch(demand), FieldPath::root("real_test")).unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Observed { verdict: ExchangeAdmissionVerdict::Idempotent, facts: state } if state == facts(1, demand.wire_bytes)));
        assert_eq!(observation.starts.load(Ordering::Acquire), 0);
        observation.custody.release();

        let consumer = tokio::task::spawn_blocking(move || receiver.consume_unit_for_fixture(1));
        observation.hold.entered.notified().await;
        let replay = client.deliver_exchange_unit_async(frame, Duration::from_secs(2), CancellationToken::new()).await.unwrap();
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
        assert_eq!(registry.unit_sender_states(stream.source().task().worker_process_id(), None, 1)[0].facts.custody_through, 1);
        assert_eq!(port.stream_close_facts(key, &[stream]).unwrap()[0].disposition, ExchangeCloseDisposition::Withdrawn);
    }).await;
    drop(release_on_exit);
    drop(release_custody_on_exit);
    port.cancel(key);
    server.stop().unwrap();
    control.stop().unwrap();
    result.expect("real decoder regression exceeded its failure watchdog");
}

#[cfg(novarocks_dev_controls)]
#[tokio::test]
async fn authenticated_tonic_stop_before_first_demand_fences_the_real_frozen_receiver() {
    use novarocks_execution::exec::chunk::Chunk;
    use novarocks_execution::runtime::exchange::encode_chunks;
    use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeAdmissionVerdict;
    use novarocks_execution_types::{
        ExchangeCloseDisposition, ExchangeDeliveryRequirement, TaskIdentity,
    };

    async fn demand(
        client: &RpcClient,
        stream: ExchangeStreamIdentity,
        operation: codec::ExchangeDemandOperation,
    ) -> Result<ExchangeStreamFacts, FailureFact> {
        let entry = codec::DecodedExchangeDemandEntry { stream, operation };
        let response = client
            .register_exchange_demand_async(
                codec::encode_demand_request(&[entry], FieldPath::root("real_stop_test")).unwrap(),
                Duration::from_secs(2),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(response.target_bytes, 16 << 20);
        codec::decode_demand_response(&response, &[stream], FieldPath::root("real_stop_test"))
            .unwrap()
            .results[0]
            .outcome
    }

    let fixture = real_unit_receiver_fixture(ExchangeDeliveryRequirement::DemandDriven);
    let stream = fixture.stream;
    let registry = fixture.execution.exchange_registry();
    let receiver = fixture.port.receiver_pin(fixture.key, 1).unwrap();
    let (mut server, mut control, client, capabilities) = start_real_unit_receiver_service(
        stream,
        fixture.port.clone(),
        fixture.descriptor.clone(),
        2,
    );
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let initial = registry.unit_sender_states(stream.source().task().worker_process_id(), None, 2);
        assert_eq!(initial.len(), 1);
        assert_eq!(initial[0].stream, stream);
        assert_eq!(initial[0].facts, facts(0, 0));

        // This authenticated call is the first operation on the exact stream:
        // registration froze its receipt, but no demand or unit has existed.
        let stopped = demand(&client, stream, codec::ExchangeDemandOperation::StopSender).await.unwrap();
        assert_eq!(stopped, ExchangeStreamFacts { sender_stopped: true, ..facts(0, 0) });
        let chunk = Chunk::try_new_with_columns(
            real_unit_schema(fixture.factory.as_ref(), arrow::datatypes::DataType::Int64),
            vec![Arc::new(arrow::array::Int64Array::from(vec![7]))],
        ).unwrap();
        let payload = Bytes::from(encode_chunks(&[chunk], true).unwrap());
        let first = unit_range(1, 0, payload.len() as u64 );
        assert_eq!(demand(&client, stream, codec::ExchangeDemandOperation::Backlog(backlog(first))).await.unwrap(), stopped);
        // A real valid IPC payload, and then an End, must not decode, publish
        // rows, mint custody or pretend that this receiver consumed input.
        let response = client.deliver_exchange_unit_async(
            codec::encode_delivery_request(delivery(stream, first, payload)),
            Duration::from_secs(2), CancellationToken::new(),
        ).await.unwrap();
        assert!(matches!(codec::decode_delivery_response(&response, stream, single_batch(first), FieldPath::root("real_stop_test")).unwrap(),
            codec::DecodedExchangeDeliveryOutcome::Observed { verdict: ExchangeAdmissionVerdict::Idempotent, facts } if facts == stopped));
        let end = codec::ExchangeDemandOperation::TerminalEnd(terminal_end(first));
        assert_eq!(demand(&client, stream, end).await.unwrap(), stopped);
        assert_eq!(demand(&client, stream, codec::ExchangeDemandOperation::StopSender).await.unwrap(), stopped);

        // Authentication of a BE process does not grant another Task or node
        // access to this receipt, even after its sender has stopped.
        let original = stream.source().task();
        let foreign_task = TaskIdentity::new(
            original.query_execution_id(), original.stage_id(),
            novarocks_execution_types::TaskId::new(original.task_id().get().checked_add(1).unwrap()).unwrap(),
            original.worker_process_id(),
        );
        let foreign = ExchangeStreamIdentity::try_new(
            ExchangeSource::new(foreign_task, stream.source().task_key(), stream.source().sender_ordinal()),
            stream.destination(), stream.destination_task_key(), stream.destination_node(),
        ).unwrap();
        for absent in [foreign, sibling(stream, stream.destination_node().get() as usize + 1)] {
            assert!(demand(&client, absent, codec::ExchangeDemandOperation::StopSender).await.is_err());
        }
        assert_eq!(registry.unit_sender_states(original.worker_process_id(), None, 2), vec![ExchangeStreamObservation { stream, facts: stopped }]);
        let flow = registry.try_flow_snapshot().expect("original receive window is observable");
        assert_eq!(flow.live_instances, 1);
        assert_eq!(
            (flow.granted_not_received_bytes, flow.received_not_claimed_bytes,
             flow.max_instance_window_used_bytes, flow.decoding, flow.preparing, flow.pending_demands),
            (0, 0, 0, 0, 0, 0),
        );
        let queue = fixture.port.snapshot(fixture.key).unwrap();
        assert_eq!((queue.queued_units, queue.queued_rows, queue.finished_senders), (0, Some(0), 0));
        assert!(!queue.canceled);
        assert!(receiver.consume_unit_for_fixture(1).unwrap().is_none());
        assert!(receiver.complete_input_consumption(1).is_err());
        assert_eq!(fixture.port.stream_close_facts(fixture.key, &[stream]).unwrap()[0].disposition, ExchangeCloseDisposition::Withdrawn);
        assert!(fixture.owner.accepted().is_none());
        assert!(fixture.failure.error().is_none());

        // The same real Worker retirement now wins before late requests.
        // Its retained Withdrawn proof, rather than an absent queue, answers
        // both Stop and Demand without inventing a Consumed prefix.
        capabilities.close_normally_with_facts(
            &fixture.descriptor,
            fixture.port.stream_close_facts(fixture.key, &[stream]).unwrap(),
            || fixture.port.remove(fixture.key),
        ).unwrap();
        for operation in [codec::ExchangeDemandOperation::StopSender, codec::ExchangeDemandOperation::Backlog(backlog(first))] {
            let closed = demand(&client, stream, operation).await.unwrap();
            assert_eq!(closed.receiver_closed, Some(ExchangeCloseDisposition::Withdrawn));
            assert_eq!((closed.custody_through, closed.credit_end_offset), (0, 0));
        }
        let retired = registry.try_flow_snapshot().unwrap();
        // The original receiver handle still pins the retired ledger. An
        // empty receive window does not mean that this actual holder exited.
        assert_eq!((retired.live_instances, retired.closed_instances), (1, 1));
        assert_eq!(
            (retired.granted_not_received_bytes, retired.received_not_claimed_bytes,
             retired.decoding, retired.preparing, retired.pending_demands),
            (0, 0, 0, 0, 0),
        );
        drop(receiver);
        assert_eq!(registry.try_flow_snapshot().unwrap().live_instances, 0);
    }).await;
    fixture.port.cancel(fixture.key);
    server.stop().unwrap();
    control.stop().unwrap();
    result.expect("real stop-before-demand regression exceeded its failure watchdog");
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
    use novarocks_execution_types::failure::FailureProjection;
    use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeReceiptError;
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
            let fixture = configured_receiver(MustDrain, None, config.exchange.content_length).0;
            let (server, control, client, _) = start_configured_receiver(
                fixture.stream,
                fixture.port.clone(),
                fixture.descriptor.clone(),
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

        fn sender(&self) -> (Arc<ExchangeStreamSender>, Arc<ExchangeUnitSendScheduler>) {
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
                runtime,
                TIMEOUT,
                novarocks_worker::TaskInboundCapabilities::new(),
                None,
            );
            let scheduler = ExchangeUnitSendScheduler::try_new(1, None).unwrap();
            let sender = ExchangeStreamSender::try_new(
                ExchangeStreamSenderConfig {
                    stream,
                    destination: RuntimeEndpoint::from_socket_addr(self.server.bound_addr()),
                    sender_count: 1,
                    sender_id: 0,
                    backend_number: 0,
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
                    CancellationToken::new(),
                )
                .await
        }

        fn stop(mut self) {
            self.fixture.port.cancel(self.fixture.key);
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
            let pin = receiver
                .fixture
                .port
                .receiver_pin(receiver.fixture.key, 1)
                .unwrap();
            let (sender, scheduler) = receiver.sender();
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
                    pin.consume_unit_for_fixture(1).unwrap()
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
            let pin = receiver
                .fixture
                .port
                .receiver_pin(receiver.fixture.key, 1)
                .unwrap();
            let (sender, scheduler) = receiver.sender();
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
                    pin.consume_unit_for_fixture(1).unwrap()
                else {
                    panic!("missing credited unit")
                };
                assert_eq!(decoded.record_batch(), expected.record_batch());
            }
            sender.stop();
            settled(&sender, 4).await;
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
                CancellationToken::new(),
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
        let states = receiver
            .fixture
            .execution
            .exchange_registry()
            .unit_sender_states(stream.source().task().worker_process_id(), None, 1);
        assert_eq!(states[0].facts.custody_through, 0);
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
        let (sender, scheduler) = receiver.sender();
        sender.publish(&payload, false).unwrap();
        assert_eq!(
            settled(&sender, 1).await,
            ExchangeStreamSenderStatus::Failed(oversized(payload.len() as u64))
        );
        assert_eq!(scheduler.snapshot().counters.data_rpcs, 0);
        assert_eq!(scheduler.snapshot().counters.standalone_backlogs, 1);
        receiver.stop();
    }

    #[tokio::test]
    async fn register_response_target_counts_against_control_encoding_limit() {
        for excess in [0, 1] {
            let config = RpcIngressConfig::default();
            let fixture = configured_receiver(MustDrain, None, config.exchange.content_length).0;
            let stream = fixture.stream;
            let expected = codec::encode_demand_response(
                config.exchange.target_bytes(),
                &[codec::DecodedExchangeDemandResult {
                    stream,
                    outcome: Ok(facts(0, 3)),
                }],
            );
            let (server, control, client, _) = start_configured_receiver(
                stream,
                fixture.port.clone(),
                fixture.descriptor.clone(),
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
            let states = receiver
                .fixture
                .execution
                .exchange_registry()
                .unit_sender_states(stream.source().task().worker_process_id(), None, 1);
            assert_eq!(states[0].facts.credit_end_offset, 3);
            receiver.stop();
        }
    }
}
