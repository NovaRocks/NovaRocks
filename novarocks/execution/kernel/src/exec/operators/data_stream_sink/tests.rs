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

use super::*;
use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
use crate::exec::pipeline::operator_exit::test_support::ExitProbe;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use arrow::array::{
    Array, ArrayRef, BinaryArray, DictionaryArray, Int32Array, LargeStringArray, StringArray,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::runtime::endpoint::RuntimeEndpoint;

#[path = "test_support.rs"]
mod test_support;
use test_support::*;

mod gather;
pub(super) mod pressure;

#[test]
fn variant_instance_shuffle_spreads_only_complete_grouping_occurrences() {
    use crate::exec::pipeline::driver_step::DriverTurn;
    use novarocks_scalar_types::PartitionHashAlgorithm;
    use novarocks_value_arrays::decode::ValueConversionContext;
    let (array, ty) = crate::exec::hash_table::partition_keys::variant_partition_fixture();
    let source = crate::exec::chunk::typed_fixture::columns(
        &["key"],
        &[SlotId::new(1)],
        std::slice::from_ref(&ty),
        vec![array.clone()],
        6,
    );
    let runtime = RuntimeState::default();
    let control = runtime.error_state();
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("Variant instance partition fixture"),
        control.clone(),
    ).unwrap();
    let mut budget = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = ValueConversionContext::default();
    let mut step = DriverStep::new(&control, &mut budget, &mut conversions);
    let mut cursor = 0;
    for algorithm in [
        PartitionHashAlgorithm::VariantV1,
        PartitionHashAlgorithm::VariantGroupingV1,
        PartitionHashAlgorithm::VariantGroupingV1,
    ] {
        let keys = CompiledPartitionBatch {
            arrays: vec![array.clone()],
            types: vec![ty.clone()],
            selected_rows: None,
            route: CompiledPartitionRoute::OrdinaryHash(algorithm),
            owner: factory.begin_input_construction(&source).unwrap(),
        };
        let start = cursor;
        let parts = instance_partition_rows(&keys, &source, 6, 3, &mut cursor, &mut step).unwrap();
        let mut routes = [None; 6];
        for (destination, rows) in parts.iter().enumerate() {
            for &row in rows {
                assert!(routes[row as usize].replace(destination).is_none());
            }
        }
        assert!(routes.iter().all(Option::is_some));
        assert_eq!(routes[0], routes[1]);
        if algorithm == PartitionHashAlgorithm::VariantV1 {
            assert_eq!(routes[2], routes[3]);
            assert_eq!(cursor, 0);
        } else {
            assert_eq!(routes[2], Some(start));
            assert_eq!(routes[3], Some((start + 1) % 3));
            assert_eq!(cursor, (start + 2) % 3);
        }
    }
}

fn make_test_operator(fixture: &Fixture) -> DataStreamSinkOperator {
    let send_group = ExchangeSenderGroup::new();
    DataStreamSinkOperator {
        name: "DataStreamSink(test)".to_string(),
        input: DataStreamSinkOperatorFactoryInput::try_new(
            1,
            DataStreamPartitionType::Unpartitioned,
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            Vec::new(),
            Vec::new(),
        )
        .expect("test sink input"),
        transmitter: fixture.transport(),
        task_key: UniqueId::new(1, 2),
        init_error: None,
        driver_id: 0,
        send_group: send_group.clone(),
        random_next: 0,
        output_policy: StreamOutputPolicy {
            eager: true,
            ..StreamOutputPolicy::TEST
        },
        output_groups: Arc::new(OnceLock::new()),
        private_builders: Vec::new(),
        held: VecDeque::new(),
        inflight: None,
        next_tail: 0,
        finished: AtomicBool::new(false),
        aborting: AtomicBool::new(false),
        finishing: AtomicBool::new(false),
        finish_counted: AtomicBool::new(false),
        finish_completed_set: AtomicBool::new(false),
        end_of_stream_sent: AtomicBool::new(false),
        send_observable: send_group.observable().clone(),
        error_state: Some(fixture.state().error_state()),
        #[cfg(novarocks_dev_controls)]
        writer_diagnostics: None,
        #[cfg(novarocks_dev_controls)]
        observe_writer_results: false,
        #[cfg(novarocks_dev_controls)]
        multicast_enqueue_observer: None,
        finish_state: Arc::new(DataStreamSinkFinishState::default()),
        profile_initialized: false,
        profile_identity: None,
        profiles: None,

        memory_context: None,
        send_buffer: fixture
            .state()
            .execution_runtime()
            .expect("original execution runtime")
            .new_exchange_send_buffer(),
        edge_gates: None,
        compiled_partition: None,
        construction_factory: None,
        frozen_output: Some(frozen_test_output(typed_int64_chunk(0).chunk_schema())),
        multicast_branch: false,
        multicast_measurement: None,
        retained_input: None,
        retained_wire_schema: None,
        empty_projection: None,
        recipe: None,
        prepared: false,
        exiting: false,
        exit_wait: ExitWait::default(),
        compiled_control: None,
    }
}

fn frozen_test_output(schema: &ChunkSchema) -> novarocks_local_program::StaticLayout {
    struct Control;
    impl novarocks_scalar_types::PureCompileControl for Control {
        fn checkpoint(
            &self,
            _: novarocks_scalar_types::CompilePhase,
            _: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }
    }
    // Static output is the canonical projection of the frozen complete
    // binding. Runtime Field carriers (for example Dictionary) stay on the
    // actual input Chunk and cannot become ValueLayout projection authority.
    let fields = schema
        .slots()
        .iter()
        .map(|slot| {
            let binding = slot.typed_binding();
            Arc::new(Field::new(
                slot.name(),
                binding.layout().data_type().clone(),
                binding.nullable(),
            ))
        })
        .collect::<Vec<_>>();
    let frozen_schema = Arc::new(Schema::new(fields));
    novarocks_local_program::StaticLayout::try_new_typed_for_compile(
        frozen_schema,
        schema
            .slots()
            .iter()
            .map(|slot| slot.slot_id())
            .collect::<Vec<_>>()
            .into(),
        schema
            .slots()
            .iter()
            .map(|slot| (slot.typed_binding().clone(), None))
            .collect(),
        schema.storage_lifetime(),
        |_| Ok(()),
        &Control,
    )
    .unwrap()
}

fn prepare_test_operator(fixture: &Fixture, op: &mut DataStreamSinkOperator) {
    bind_test_operator(fixture, op);
    let error = op
        .error_state
        .as_ref()
        .expect("original Task control")
        .clone();
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        crate::runtime::layout_probe::LayoutProbe::new("prepared exchange sink fixture"),
        error,
    ).expect("actual sink creator");
    let mut control = RuntimeKernelControl::new(op.error_state.as_ref().unwrap().clone());
    control.bind_runtime_memory(&fixture.state());
    op.compiled_control = Some(control);
    op.set_construction_factory(factory);
    op.prepare().expect("actual sink preparation");
}

fn prepare_driver_pair(
    fixture: &Fixture,
    mut first: DataStreamSinkOperator,
) -> (DataStreamSinkOperator, DataStreamSinkOperator) {
    let mut second = make_test_operator(fixture);
    second.driver_id = 1;
    second.output_policy = first.output_policy;
    second.input = first.input.clone();
    second.frozen_output = first.frozen_output.clone();
    prepare_test_operator(fixture, &mut first);
    share_factory_binding(&first, &mut second);
    prepare_test_operator(fixture, &mut second);
    (first, second)
}

fn typed_int64_chunk(rows: usize) -> Chunk {
    typed_int64_chunk_from(0, rows)
}

fn typed_int64_chunk_from(start: i64, rows: usize) -> Chunk {
    use novarocks_scalar_types::{
        TypedValueBinding, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let pure = ValueTypeStorageLifetime::pure();
    let value =
        ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int64), false, pure.clone()).unwrap();
    let binding = TypedValueBinding::try_new(
        value,
        ValueLayout::try_new(&DataType::Int64, pure.clone()).unwrap(),
    )
    .unwrap();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(Field::new("v", DataType::Int64, false)),
        binding,
        None,
        pure.clone(),
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], pure).unwrap());
    // Explicit pure frozen source author; the runtime sender derives new
    // headers only through its genuinely installed creator above.
    Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema,
        vec![Arc::new(arrow::array::Int64Array::from_iter_values(
            start..start + rows as i64,
        ))],
        rows,
        |_| Ok(()),
    )
    .unwrap()
}

#[test]
fn hash_placement_refuses_missing_destination_and_misaligned_key_rows() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let chunk = typed_int64_chunk(2);
    for crc32 in [false, true] {
        let error = partition_chunk_by_hash_arrays(&chunk, &[], 0, crc32).unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(error.failure_fact().reason().code(), 358);
        let key: arrow::array::ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![1]));
        let error = partition_chunk_by_hash_arrays(&chunk, &[key], 2, crc32).unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(error.failure_fact().reason().code(), 358);
        assert!(
            error
                .detail()
                .contains("key rows 1 differ from input rows 2")
        );
    }
}

fn blocked_eos_sink(
    fixture: &Fixture,
) -> (
    DataStreamSinkOperator,
    Arc<BlockingEosTransmitter>,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
) {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let transmitter = Arc::new(BlockingEosTransmitter {
        entered: entered_tx,
        release: Arc::new(Mutex::new(release_rx)),
        transport: fixture.transport(),
        calls: AtomicUsize::new(0),
    });
    let mut sink = make_test_operator(fixture);
    sink.transmitter = Arc::clone(&transmitter) as Arc<dyn ExchangeFrameTransmitter>;
    sink.input.destinations = vec![make_test_destination(fixture)];
    prepare_test_operator(fixture, &mut sink);
    (sink, transmitter, entered_rx, release_tx)
}

/// Polls only after a wake, as a parked runner does.
fn wait_for_exit<T>(probe: &ExitProbe, mut poll: impl FnMut(&mut Context<'_>) -> Poll<T>) -> T {
    loop {
        let wakes = probe.wakes();
        if let Poll::Ready(exit) = poll(&mut probe.context()) {
            return exit;
        }
        wait_for_wake(probe, wakes);
    }
}

fn wait_for_wake(probe: &ExitProbe, seen: u64) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while probe.wakes() == seen {
        assert!(Instant::now() < deadline, "the exit was never woken");
        std::thread::yield_now();
    }
}

#[test]
fn normal_eos_does_not_finish_until_blocked_transmit_returns() {
    let fixture = Fixture::new();
    let (mut sink, transmitter, entered, release) = blocked_eos_sink(&fixture);
    finish_without_wait(&mut sink, &fixture);
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("EOS transmit started");
    let probe = ExitProbe::new();
    sink.begin_exit(ExitReason::Finished).unwrap();
    assert!(sink.poll_exit(&mut probe.context()).is_pending());
    release.send(()).expect("release real EOS transmit");
    wait_for_exit(&probe, |cx| sink.poll_exit(cx)).unwrap();
    assert_eq!(transmitter.calls.load(Ordering::Acquire), 1);
}

#[test]
fn cancellation_revokes_eos_debt_but_waits_for_blocked_transmit() {
    let fixture = Fixture::new();
    let (mut sink, transmitter, entered, release) = blocked_eos_sink(&fixture);
    finish_without_wait(&mut sink, &fixture);
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("EOS transmit started");
    let probe = ExitProbe::new();
    sink.begin_exit(ExitReason::Canceled).unwrap();
    assert!(sink.poll_exit(&mut probe.context()).is_pending());
    assert!(!sink.input_admissible());
    release.send(()).expect("release real EOS transmit");
    wait_for_exit(&probe, |cx| sink.poll_exit(cx)).unwrap();
    assert_eq!(transmitter.calls.load(Ordering::Acquire), 1);
}

#[test]
fn the_last_local_call_wakes_every_driver_that_shares_the_senders() {
    let fixture = Fixture::new();
    let (mut first, transmitter, entered, release) = blocked_eos_sink(&fixture);
    let mut second = make_test_operator(&fixture);
    second.driver_id = 1;
    share_factory_binding(&first, &mut second);
    prepare_test_operator(&fixture, &mut second);
    finish_without_wait(&mut first, &fixture);
    finish_without_wait(&mut second, &fixture);
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("the last driver's EOS transmit started");

    let mut drivers = [(first, ExitProbe::new()), (second, ExitProbe::new())];
    for (sink, probe) in &mut drivers {
        sink.begin_exit(ExitReason::Canceled).unwrap();
        assert!(sink.poll_exit(&mut probe.context()).is_pending());
    }
    let seen = drivers.each_ref().map(|(_, probe)| probe.wakes());
    release.send(()).expect("release real EOS transmit");
    for ((sink, probe), seen) in drivers.iter_mut().zip(seen) {
        wait_for_wake(probe, seen);
        wait_for_exit(probe, |cx| sink.poll_exit(cx)).unwrap();
    }
    assert_eq!(transmitter.calls.load(Ordering::Acquire), 1);
}

/// A sink that published one batch and its End to a peer without credit.
fn sink_with_unsent_tail(fixture: &Fixture) -> DataStreamSinkOperator {
    fixture.transport().withhold_grants();
    let mut sink = make_test_operator(fixture);
    sink.input.destinations = vec![make_test_destination(fixture)];
    prepare_test_operator(fixture, &mut sink);
    push_batch(&mut sink, fixture, typed_int64_chunk(2));
    finish_without_wait(&mut sink, fixture);
    assert!(sink.send_buffer.snapshot().0 > 0);
    assert!(fixture.transport().frames().is_empty());
    sink
}

#[test]
fn a_normal_exit_waits_until_the_peer_takes_the_tail() {
    let fixture = Fixture::new();
    let transport = fixture.transport();
    let mut sink = sink_with_unsent_tail(&fixture);
    let probe = ExitProbe::new();
    sink.begin_exit(ExitReason::Finished).unwrap();
    assert!(sink.poll_exit(&mut probe.context()).is_pending());
    assert!(sink.send_buffer.snapshot().0 > 0);
    let wakes = probe.wakes();
    transport.grant_pending();
    assert!(probe.wakes() > wakes);
    assert_eq!(sink.poll_exit(&mut probe.context()), Poll::Ready(Ok(())));
    let frames = transport.take_frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(
        decoded_int64_rows(&sink, &frames[0].receiver.units[0].payload),
        [0, 1]
    );
    assert_eq!(transport.take_ends().len(), 1);
}

#[test]
fn a_task_stop_ends_a_normal_exit_that_still_waits_for_the_peer() {
    let fixture = Fixture::new();
    let mut sink = sink_with_unsent_tail(&fixture);
    let probe = ExitProbe::new();
    sink.begin_exit(ExitReason::Finished).unwrap();
    assert!(sink.poll_exit(&mut probe.context()).is_pending());
    fixture
        .state()
        .error_state()
        .set_error(novarocks_functions::KernelFailure::Cancelled);
    assert_eq!(sink.poll_exit(&mut probe.context()), Poll::Ready(Ok(())));
    assert_eq!(sink.send_buffer.snapshot().0, 0);
    assert!(fixture.transport().frames().is_empty());
}

#[test]
fn a_cancelled_exit_does_not_wait_for_the_peer() {
    let fixture = Fixture::new();
    let mut sink = sink_with_unsent_tail(&fixture);
    let probe = ExitProbe::new();
    sink.begin_exit(ExitReason::Canceled).unwrap();
    assert_eq!(sink.poll_exit(&mut probe.context()), Poll::Ready(Ok(())));
    assert_eq!(sink.send_buffer.snapshot().0, 0);
    assert!(fixture.transport().frames().is_empty());
}

#[test]
fn task_shutdown_waits_for_the_inflight_send_before_publishing_stopped() {
    let fixture = Fixture::new();
    use crate::exec::pipeline::driver::Driver;
    use crate::exec::pipeline::global_driver_executor::{DriverGroupCompletion, DriverRunner};
    use crate::exec::pipeline::task_context::TaskContext;

    let (mut sink, transmitter, entered, release) = blocked_eos_sink(&fixture);
    finish_without_wait(&mut sink, &fixture);
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("EOS transmit started");

    let state = Arc::new(fixture.state());
    let driver = Driver::new(
        1,
        vec![Box::new(
            crate::exec::pipeline::shape::Transform::hydrating(sink),
        )],
        None,
        Vec::new(),
        Arc::clone(&state),
        None,
    );
    let completion = DriverGroupCompletion::new(1, state.error_state());
    let submitted_failure: crate::runtime::task::ExecutionFailure =
        (crate::exec::pipeline::driver_failure::DriverFailure::ExecutorShutdown).into();
    completion.fail(submitted_failure.clone());
    assert!(
        completion
            .conclusion()
            .unwrap()
            .unwrap_err()
            .same_occurrence(&submitted_failure)
    );
    let context = Arc::new(TaskContext::new(None, state, None, None, None));
    let mut task = DriverRunner::new(
        driver,
        Arc::clone(&completion),
        context,
        Duration::from_millis(10),
    );
    let probe = ExitProbe::new();
    assert!(task.exit_step(&mut probe.context()).is_pending());
    assert!(completion.stopped_fact().is_none());

    release.send(()).expect("release real EOS transmit");
    wait_for_exit(&probe, |cx| task.exit_step(cx));
    assert!(completion.stopped_fact().is_some());
    assert_eq!(transmitter.calls.load(Ordering::Acquire), 1);
}

fn make_test_destination(fixture: &Fixture) -> TaskDestination {
    TaskDestination::new(
        fixture.destination_task(9),
        RuntimeEndpoint::new("127.0.0.1", 9030).expect("endpoint"),
        0,
        1,
    )
    .expect("destination")
}

fn destination_with_task_id(fixture: &Fixture, low: i64) -> TaskDestination {
    TaskDestination::new(
        fixture.destination_task(u32::try_from(low).unwrap()),
        RuntimeEndpoint::new("127.0.0.1", 9030).expect("endpoint"),
        0,
        1,
    )
    .expect("destination")
}

fn edge_id(value: u32) -> ExchangeEdgeId {
    ExchangeEdgeId::new(value).expect("nonzero edge")
}

/// Gates the sink's destinations one edge per destination, all closed, so
/// each edge's decision is observable in isolation.
fn gate_destinations(op: &mut DataStreamSinkOperator, dests: Vec<TaskDestination>) {
    let gates = ExchangeEdgeGates::try_new(dests.iter().enumerate().map(|(idx, dest)| {
        (
            edge_id(idx as u32 + 1),
            vec![ExchangeDestinationKey::new(
                dest.task_identity(),
                op.input.dest_node_id,
            )],
        )
    }))
    .expect("legal gate set");
    op.input.destinations = dests;
    op.edge_gates = Some(gates);
}

/// One version opens one exact edge set, so every edge a test needs open
/// is named in a single request.
fn open_edges(op: &DataStreamSinkOperator, edges: &[ExchangeEdgeId]) {
    op.edge_gates
        .as_ref()
        .expect("gated sink")
        .open(edges)
        .expect("open edges");
}

fn cancel_edge(op: &DataStreamSinkOperator, edge: ExchangeEdgeId) {
    assert!(
        op.edge_gates
            .as_ref()
            .expect("gated sink")
            .gate(edge)
            .expect("gated edge")
            .close_for_normal_cancellation()
    );
}

fn push_batch(op: &mut DataStreamSinkOperator, fixture: &Fixture, chunk: Chunk) {
    SinkKernel::consume_for_test(op, &fixture.state(), chunk).expect("append sink input");
}

fn advance(op: &mut DataStreamSinkOperator, fixture: &Fixture) {
    SinkKernel::poll_for_test(op, &fixture.state()).expect("advance exchange output");
}

fn finish_without_wait(op: &mut DataStreamSinkOperator, fixture: &Fixture) {
    let state = fixture.state();
    let mut result = SinkKernel::finish_for_test(op, &state).expect("signal EOS");
    for _ in 0..=(op.destinations().len() + op.held.len() + 2) {
        match result.next {
            NextStep::Finished => return,
            NextStep::Runnable => {
                result = SinkKernel::poll_for_test(op, &state).expect("drain exchange output")
            }
            _ => panic!("open sink cannot park during the fixture's EOS"),
        }
    }
    panic!("the original finishing obligations did not drain");
}

fn zero_column_chunk_with_rows(row_count: usize) -> Chunk {
    let schema = Arc::new(
        ChunkSchema::try_new_typed(
            Vec::new(),
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    );
    Chunk::try_new_typed_with_columns_observed::<crate::runtime::task::ExecutionFailure, _>(
        schema,
        Vec::new(),
        row_count,
        |_| Ok(()),
    )
    .expect("explicit count-only source")
}

#[test]
fn data_stream_sink_accepts_low_cardinality_dictionary_carriers() {
    let fixture = Fixture::new();
    let op = make_test_operator(&fixture);
    let utf8_dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let large_utf8_dict =
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::LargeUtf8));

    assert!(op.retains_encoded_column(SlotId::new(91), &utf8_dict));
    assert!(op.retains_encoded_column(SlotId::new(91), &large_utf8_dict));
}

#[test]
fn data_stream_sink_rejects_non_string_or_non_int32_dictionaries() {
    let fixture = Fixture::new();
    let op = make_test_operator(&fixture);
    let wrong_key = DataType::Dictionary(Box::new(DataType::Int64), Box::new(DataType::Utf8));
    let wrong_value = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32));

    assert!(!op.retains_encoded_column(SlotId::new(91), &wrong_key));
    assert!(!op.retains_encoded_column(SlotId::new(91), &wrong_value));
    assert!(!op.retains_encoded_column(SlotId::new(91), &DataType::Utf8));
}

#[test]
fn data_stream_sink_accepts_dictionary_for_hash_partition_after_hash_support() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    op.input.output_partition_type = DataStreamPartitionType::HashPartitioned;
    let utf8_dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));

    assert!(op.retains_encoded_column(SlotId::new(91), &utf8_dict));
}

#[test]
fn zero_column_rows_accumulate_and_are_published_at_eof() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    op.output_policy = StreamOutputPolicy::TEST;
    let input = zero_column_chunk_with_rows(1);
    op.frozen_output = Some(frozen_test_output(input.chunk_schema()));
    op.input.destinations = vec![make_test_destination(&fixture)];
    prepare_test_operator(&fixture, &mut op);
    push_batch(&mut op, &fixture, input.clone());
    assert!(op.held.is_empty());
    assert_eq!(fixture.transport().call_count(), 0);

    finish_without_wait(&mut op, &fixture);
    let frames = fixture.transport().take_frames();
    let [frame] = frames.as_slice() else {
        panic!("one zero-column data frame");
    };
    let [unit] = frame.receiver.units.as_slice() else {
        panic!("one data Unit");
    };
    let decoded = crate::runtime::exchange::online_unit::decode(
        op.recipe.as_deref().unwrap(),
        &unit.payload,
        &input.chunk_schema_ref(),
        op.construction_factory.as_deref().unwrap(),
    )
    .unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].len(), 1);
    assert!(decoded[0].columns().is_empty());
    assert_eq!(fixture.transport().take_ends()[0].1.sequence.get(), 2);
}

#[test]
fn published_unit_keeps_the_bound_task_identity() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    gate_destinations(&mut op, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut op);
    push_batch(&mut op, &fixture, typed_int64_chunk(2));
    assert!(fixture.transport().frames().is_empty());
    open_edges(&op, &[edge_id(1)]);
    advance(&mut op, &fixture);
    let frames = fixture.transport().frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0].receiver.stream.source().task(),
        fixture.state().error_state().task_identity().unwrap()
    );
    assert_eq!(
        decoded_int64_rows(&op, &frames[0].receiver.units[0].payload),
        [0, 1]
    );
}

#[test]
fn closed_edge_keeps_arrow_without_encoding_or_consuming_a_unit_sequence() {
    let fixture = Fixture::new();
    let mut sink = make_test_operator(&fixture);
    gate_destinations(&mut sink, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut sink);
    let profiles = crate::runtime::profile::OperatorProfiles::new(
        crate::runtime::profile::RuntimeProfile::new("sink"),
    );
    sink.set_profiles(profiles.clone());
    push_batch(&mut sink, &fixture, typed_int64_chunk(8));
    for _ in 0..3 {
        advance(&mut sink, &fixture);
        assert_eq!(sink.held.len(), 1);
        assert!(sink.inflight.is_none());
        assert_eq!(sink.send_buffer.snapshot().0, 0);
        assert_eq!(
            profiles
                .common
                .counter_value("SerializedBytes")
                .unwrap_or(0),
            0
        );
        assert_eq!(
            profiles.common.counter_value("UnitsPublished").unwrap_or(0),
            0
        );
        assert!(!sink.input_admissible());
    }
    assert_eq!(fixture.transport().call_count(), 0);
    assert!(fixture.transport().demands().is_empty());
    open_edges(&sink, &[edge_id(1)]);
    advance(&mut sink, &fixture);
    let frames = fixture.transport().frames();
    assert_eq!(frames.len(), 1);
    let unit = &frames[0].receiver.units[0];
    assert_eq!(unit.range.sequence.get(), 1);
    assert_eq!(
        decoded_int64_rows(&sink, &unit.payload),
        (0..8).collect::<Vec<_>>()
    );
    assert_eq!(
        profiles.common.counter_value("SerializedBytes"),
        Some(unit.payload.len() as i64)
    );
    assert_eq!(profiles.common.counter_value("UnitsPublished"), Some(1));
    assert_eq!(profiles.common.counter_value("RowsPublished"), Some(8));
}

#[cfg(novarocks_dev_controls)]
#[test]
fn multicast_observer_records_only_the_first_successful_positive_enqueue() {
    #[derive(Debug, Default)]
    struct Events(std::sync::Mutex<Vec<String>>);

    impl crate::runtime::exchange::TestEventObserver for Events {
        fn is_active(&self) -> bool {
            true
        }

        fn observe(&self, event: &str) {
            self.0.lock().unwrap().push(event.to_owned());
        }
    }

    let fixture = Fixture::new();
    let mut sink = make_test_operator(&fixture);
    sink.multicast_branch = true;
    gate_destinations(&mut sink, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut sink);
    let events = Arc::new(Events::default());
    sink.multicast_enqueue_observer = Some(events.clone());

    push_batch(&mut sink, &fixture, typed_int64_chunk(8));
    advance(&mut sink, &fixture);
    assert!(events.0.lock().unwrap().is_empty());

    open_edges(&sink, &[edge_id(1)]);
    advance(&mut sink, &fixture);
    push_batch(&mut sink, &fixture, typed_int64_chunk(4));
    advance(&mut sink, &fixture);

    assert_eq!(fixture.transport().frames().len(), 2);
    let events = events.0.lock().unwrap();
    let [event] = events.as_slice() else {
        panic!("expected one multicast driver enqueue event, got {events:?}");
    };
    assert!(event.starts_with(novarocks_observation_markers::EXCHANGE_MULTICAST_DRIVER_ENQUEUED));
    assert!(event.contains(" task_key=1:100000001 driver_id=0 edge_id=1 "));
    assert!(event.ends_with(" destination_task_key=1:200000009 node_id=1 rows=8"));
}

#[test]
fn cumulative_grant_releases_multiple_original_payloads_in_one_message_without_a_gap() {
    let fixture = Fixture::new();
    let transport = fixture.transport();
    transport.withhold_grants();
    let mut sink = prepared_destination(&fixture);
    push_batch(&mut sink, &fixture, typed_int64_chunk_from(10, 2));
    advance(&mut sink, &fixture);
    push_batch(&mut sink, &fixture, typed_int64_chunk_from(20, 3));
    advance(&mut sink, &fixture);
    assert_eq!(transport.call_count(), 0);
    transport.grant_pending();
    let frames = transport.frames();
    assert_eq!(frames.len(), 1);
    let units = &frames[0].receiver.units;
    assert_eq!(units.len(), 2);
    assert_eq!(units[0].range.sequence.get(), 1);
    assert_eq!(units[1].range.sequence.get(), 2);
    assert_eq!(
        units[1].range.start_offset,
        units[0].range.end_offset().unwrap()
    );
    assert_eq!(decoded_int64_rows(&sink, &units[0].payload), [10, 11]);
    assert_eq!(decoded_int64_rows(&sink, &units[1].payload), [20, 21, 22]);
}

#[test]
fn coupled_outputs_charge_each_broadcast_unit_once_and_resume_when_its_last_stream_grants() {
    use crate::runtime::execution_runtime::{
        ExchangeFlowLimits, ExecutionRuntime, test_execution_function_set, test_execution_runtime,
    };

    let payload_bytes = {
        let fixture = Fixture::new();
        let mut probe = prepared_destination(&fixture);
        push_batch(&mut probe, &fixture, typed_int64_chunk(2));
        advance(&mut probe, &fixture);
        fixture.transport().frames()[0].receiver.units[0]
            .payload
            .len()
    };
    let mut config = test_execution_runtime().config().clone();
    config.exchange_send_buffer_bytes = payload_bytes + 1;
    let runtime = Arc::new(
        ExecutionRuntime::new_worker(
            config,
            test_execution_function_set(),
            Arc::new(
                novarocks_memory::LocalMemoryManager::for_worker(64 << 20, 16 << 20, 16 << 20)
                    .unwrap(),
            ),
            ExchangeFlowLimits::default(),
        )
        .unwrap(),
    );
    let send_buffer = runtime.new_exchange_send_buffer();
    let (fixture, _task) = Fixture::with_runtime(runtime.clone());
    let transport = fixture.transport();
    transport.withhold_grants();

    let mut first = make_test_operator(&fixture);
    first.send_buffer = send_buffer.clone();
    gate_destinations(&mut first, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut first);
    open_edges(&first, &[edge_id(1)]);
    push_batch(&mut first, &fixture, typed_int64_chunk(2));
    advance(&mut first, &fixture);
    assert_eq!(send_buffer.snapshot(), (payload_bytes, payload_bytes + 1));
    let first_stream = first.groups().streams[0].stream;

    let mut broadcast = make_test_operator(&fixture);
    broadcast.send_buffer = send_buffer.clone();
    gate_destinations(
        &mut broadcast,
        vec![
            destination_with_task_id(&fixture, 21),
            destination_with_task_id(&fixture, 22),
            destination_with_task_id(&fixture, 23),
        ],
    );
    prepare_test_operator(&fixture, &mut broadcast);
    let profiles = crate::runtime::profile::OperatorProfiles::new(
        crate::runtime::profile::RuntimeProfile::new("broadcast"),
    );
    broadcast.set_profiles(profiles.clone());
    open_edges(&broadcast, &[edge_id(1), edge_id(2), edge_id(3)]);
    let &[p, q, r] = broadcast.groups().streams.as_slice() else {
        panic!("three streams");
    };
    // Both drivers own a batch before the broadcast crosses the watermark.
    push_batch(&mut first, &fixture, typed_int64_chunk_from(2, 2));
    push_batch(&mut broadcast, &fixture, typed_int64_chunk(2));
    advance(&mut broadcast, &fixture);
    assert!(!broadcast.has_pending_data());
    assert_eq!(
        send_buffer.snapshot(),
        (2 * payload_bytes, payload_bytes + 1)
    );
    assert_eq!(
        runtime.exchange_send_buffer_retained_bytes(),
        2 * payload_bytes
    );
    assert_eq!(
        profiles.common.counter_value("SerializedBytes"),
        Some(payload_bytes as i64)
    );
    assert_eq!(profiles.common.counter_value("UnitsPublished"), Some(1));
    assert_eq!(profiles.common.counter_value("RowsPublished"), Some(2));

    assert!(SinkKernel::upstream_wait(&broadcast).unwrap().is_some());
    let waiting = first.send_observable.generation();
    advance(&mut first, &fixture);
    assert_eq!(first.held.len(), 1);
    assert!(first.inflight.is_none());

    for stream in [p.stream, p.stream, r.stream] {
        transport.grant_stream(stream);
        assert_eq!(send_buffer.snapshot().0, 2 * payload_bytes);
        assert_eq!(first.send_observable.generation(), waiting);
        assert!(!first.held_can_publish(first.held[0].group));
    }
    let frames = transport.frames();
    assert_eq!(frames.len(), 2);
    for (frame, stream) in frames.iter().zip([p.stream, r.stream]) {
        assert_eq!(frame.receiver.stream, stream);
        assert_eq!(
            decoded_int64_rows(&broadcast, &frame.receiver.units[0].payload),
            [0, 1]
        );
    }
    let backing = frames[0].receiver.units[0].payload.as_ptr();
    assert_eq!(frames[1].receiver.units[0].payload.as_ptr(), backing);

    transport.grant_stream(q.stream);
    let frames = transport.frames();
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[2].receiver.stream, q.stream);
    assert_eq!(frames[2].receiver.units[0].payload.as_ptr(), backing);
    assert!(first.send_observable.generation() > waiting);
    assert_eq!(send_buffer.snapshot().0, payload_bytes);
    assert!(
        !first.input_admissible(),
        "this driver still holds an Arrow batch"
    );
    advance(&mut first, &fixture);
    assert!(!first.has_pending_data());

    transport.grant_stream(first_stream);
    let frames = transport.frames();
    let units = frames
        .iter()
        .filter(|f| f.receiver.stream == first_stream)
        .flat_map(|f| &f.receiver.units)
        .map(|unit| {
            (
                unit.range.sequence.get(),
                decoded_int64_rows(&first, &unit.payload),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(units, [(1, vec![0, 1]), (2, vec![2, 3])]);
    assert_eq!(send_buffer.snapshot().0, 0);
    assert_eq!(runtime.exchange_send_buffer_retained_bytes(), 0);
}

#[test]
fn broadcast_to_a_fenced_stream_stops_once_and_waits_for_task_exit() {
    let fixture = Fixture::new();
    let transport = fixture.transport();
    let mut sink = make_test_operator(&fixture);
    let destinations = (1..=3)
        .map(|index| destination_with_task_id(&fixture, index))
        .collect();
    gate_destinations(&mut sink, destinations);
    prepare_test_operator(&fixture, &mut sink);
    let profiles = crate::runtime::profile::OperatorProfiles::new(
        crate::runtime::profile::RuntimeProfile::new("broadcast with fenced route"),
    );
    sink.set_profiles(profiles.clone());
    open_edges(&sink, &[edge_id(1), edge_id(2), edge_id(3)]);
    let &[first, fenced, last] = sink.groups().streams.as_slice() else {
        panic!("three streams in stable identity order");
    };
    // Report the destination's failure fence through the original demand call.
    transport.fence(fenced.stream);
    let EncodedBatch::Ready(seed) = sink.encode_batch(&typed_int64_chunk(1)).unwrap() else {
        panic!("the seed must fit the original Unit limit");
    };
    assert!(matches!(
        sink.publish_payload(fenced, &seed).unwrap(),
        GroupPublication::Published
    ));
    drop(seed);
    assert!(!sink.send_group.can_publish(fenced.stream));
    assert!(transport.frames().is_empty());

    push_batch(&mut sink, &fixture, typed_int64_chunk(2));
    advance(&mut sink, &fixture);
    let blocked = sink
        .inflight
        .as_ref()
        .expect("the original allocation is held");
    assert_eq!(blocked.stream, fenced.stream);
    let frames = transport.frames();
    let [frame] = frames.as_slice() else {
        panic!("the first stream accepted the batch and the last one was never attempted");
    };
    assert_eq!(frame.receiver.stream, first.stream);
    assert_eq!(
        frame.receiver.units[0].payload.as_ptr(),
        blocked.payload.payload.bytes().as_ptr(),
        "the accepted stream aliases the same encoded allocation"
    );
    assert_eq!(profiles.common.counter_value("UnitsPublished"), Some(1));
    assert_eq!(profiles.common.counter_value("RowsPublished"), Some(2));

    for _ in 0..3 {
        let step = SinkKernel::poll_for_test(&mut sink, &fixture.state()).unwrap();
        assert!(matches!(step.next, NextStep::Wait(wait) if wait.reason == WaitReason::Output));
        assert_eq!(transport.frames().len(), 1);
        assert!(
            !transport
                .demands()
                .iter()
                .any(|demand| demand.stream == last.stream)
        );
        assert!(!sink.input_admissible());
    }
    sink.begin_exit(ExitReason::Canceled).unwrap();
    assert!(sink.inflight.is_none());
    assert!(sink.held.is_empty());
    assert_eq!(sink.send_buffer.snapshot().0, 0);
    assert_eq!(
        sink.poll_exit(&mut ExitProbe::new().context()),
        Poll::Ready(Ok(()))
    );
}

#[test]
fn independent_exchange_outputs_keep_publishing_when_a_sibling_fills_its_buffer() {
    use crate::exec::pipeline::test_driver::TestDriver;
    use crate::runtime::execution_runtime::{
        ExchangeFlowLimits, ExecutionRuntime, test_execution_function_set, test_execution_runtime,
    };
    use crate::runtime::query_memory::QueryMemoryBinding;
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    let mut config = test_execution_runtime().config().clone();
    config.exchange_send_buffer_bytes = 1;
    config.partitioning_buffer_bytes = 1;
    let manager = Arc::new(LocalMemoryManager::for_worker(64 << 20, 16 << 20, 4 << 20).unwrap());
    let runtime = Arc::new(
        ExecutionRuntime::new_worker(
            config,
            test_execution_function_set(),
            manager.clone(),
            ExchangeFlowLimits::default(),
        )
        .unwrap(),
    );
    let _pump = runtime
        .node_memory()
        .attach_pool(manager.pool_handle().unwrap())
        .unwrap();
    let (fixture, _task) = Fixture::with_runtime(runtime.clone());
    let state = fixture.state();
    let execution = state
        .error_state()
        .task_identity()
        .unwrap()
        .query_execution_id();
    let id = execution.query_id();
    let query = manager
        .open_query(ExternalRef::new(id.high() as u64, id.low() as u64), None)
        .unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding =
        QueryMemoryBinding::for_worker_context(execution, &manager, scope.clone()).unwrap();
    let state = state.with_query_memory(Some(binding));
    let creator = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("independent exchange outputs"),
        state.error_state(),
    ).unwrap();
    let layout = frozen_test_output(typed_int64_chunk(0).chunk_schema());
    let make_output = |destination, transport: Arc<UnitTransport>, buffer| {
        let target = destination_with_task_id(&fixture, destination);
        let gates = ExchangeEdgeGates::try_new([(
            edge_id(1),
            vec![ExchangeDestinationKey::new(target.task_identity(), 1)],
        )])
        .unwrap();
        gates.open(&[edge_id(1)]).unwrap();
        let input = DataStreamSinkOperatorFactoryInput::try_new(
            1,
            DataStreamPartitionType::Unpartitioned,
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
            Vec::new(),
            vec![target],
        )
        .unwrap();
        let mut operator = DataStreamSinkOperatorFactory::new(
            input,
            UniqueId::new(1, 2),
            1,
            transport,
            buffer,
            StreamOutputPolicy::TEST,
        )
        .with_frozen_output(&layout)
        .with_edge_gates(gates)
        .create(1, 0);
        operator.bind_runtime_state(&state).unwrap();
        operator.set_construction_factory(creator.clone());
        operator.prepare().unwrap();
        operator
    };
    let stalled_transport = fixture.transport();
    stalled_transport.withhold_grants();
    let healthy_transport = Arc::new(UnitTransport::default());
    let stalled_buffer = runtime.new_exchange_send_buffer();
    let healthy_buffer = runtime.new_exchange_send_buffer();
    let mut stalled = make_output(9, stalled_transport.clone(), stalled_buffer.clone());
    let mut healthy = make_output(10, healthy_transport.clone(), healthy_buffer.clone());
    let mut stalled_driver = TestDriver::new(stalled.as_mut(), &state);
    let mut healthy_driver = TestDriver::new(healthy.as_mut(), &state);

    scope
        .run(|| stalled_driver.accept_without_output(typed_int64_chunk(2)))
        .unwrap()
        .unwrap();
    assert!(matches!(
        scope
            .run(|| stalled_driver.advance_to_boundary())
            .unwrap()
            .unwrap()
            .next,
        NextStep::NeedInput
    ));
    let wait = stalled_driver
        .operator()
        .upstream_wait()
        .unwrap()
        .expect("full output");
    assert_eq!(wait.reason, WaitReason::Output);
    let (retained, limit) = stalled_buffer.snapshot();
    assert!(retained > limit);
    assert!(!wait.is_ready());
    assert_eq!(stalled_transport.call_count(), 0);
    assert_eq!(stalled_transport.demands().len(), 1);

    for sequence in 1..=3 {
        scope
            .run(|| healthy_driver.input_without_output(typed_int64_chunk_from(sequence, 2)))
            .unwrap()
            .unwrap();
        let frames = healthy_transport.take_frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].receiver.units.len(), 1);
        assert_eq!(
            frames[0].receiver.units[0].range.sequence.get(),
            sequence as u64
        );
        assert_eq!(healthy_buffer.snapshot().0, 0);
        assert_eq!(stalled_buffer.snapshot().0, retained);
        assert!(
            !wait.is_ready(),
            "an independent output cannot release this wait"
        );
        assert_eq!(runtime.exchange_send_buffer_retained_bytes(), retained);
    }
    healthy_driver.signal_eos().unwrap();
    assert!(healthy_driver.collect_until_finished().unwrap().is_empty());
    let ends = healthy_transport.take_ends();
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].1.sequence.get(), 4);
    assert_eq!(stalled_transport.call_count(), 0);

    stalled_transport.grant_pending();
    assert!(wait.is_ready());
    assert!(stalled_driver.operator().upstream_wait().unwrap().is_none());
    assert_eq!(stalled_transport.take_frames().len(), 1);
    assert_eq!(runtime.exchange_send_buffer_retained_bytes(), 0);
    stalled_driver.signal_eos().unwrap();
    assert!(stalled_driver.collect_until_finished().unwrap().is_empty());
    let ends = stalled_transport.take_ends();
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].1.sequence.get(), 2);
    scope.check_limit().unwrap();
}

#[test]
fn exchange_unit_reaches_the_exact_destination_with_all_low_bits_set() {
    let fixture = Fixture::new();
    let mut sink = make_test_operator(&fixture);
    let source = fixture.state().error_state().task_identity().unwrap();
    let target = novarocks_execution_types::TaskIdentity::new(
        source.query_execution_id(),
        novarocks_execution_types::StageId::new(u32::MAX).unwrap(),
        novarocks_execution_types::TaskId::new(u32::MAX).unwrap(),
        source.worker_process_id(),
    );
    assert_eq!(target.task_key().low(), -1);
    let destination = TaskDestination::new(
        target,
        RuntimeEndpoint::new("127.0.0.1", 9030).unwrap(),
        0,
        1,
    )
    .unwrap();
    gate_destinations(&mut sink, vec![destination]);
    prepare_test_operator(&fixture, &mut sink);
    open_edges(&sink, &[edge_id(1)]);
    push_batch(&mut sink, &fixture, typed_int64_chunk(3));
    advance(&mut sink, &fixture);
    let frames = fixture.transport().frames();
    let frame = &frames[0].receiver;
    assert_eq!(frame.stream.destination(), target);
    assert_eq!(frame.stream.source().task(), source);
    assert_eq!(frame.stream.source().sender_ordinal(), 0);
    assert_eq!(frame.sender_count, 1);
    assert_eq!(frame.units[0].range.sequence.get(), 1);
}

#[test]
fn every_nonempty_payload_is_an_independent_prepared_unit() {
    let fixture = Fixture::new();
    let mut sink = make_test_operator(&fixture);
    gate_destinations(&mut sink, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut sink);
    open_edges(&sink, &[edge_id(1)]);
    for (sequence, start) in [(1, 0), (2, 2)] {
        push_batch(&mut sink, &fixture, typed_int64_chunk_from(start, 2));
        advance(&mut sink, &fixture);
        let frames = fixture.transport().take_frames();
        let [frame] = frames.as_slice() else {
            panic!("one separately delivered data frame");
        };
        let [unit] = frame.receiver.units.as_slice() else {
            panic!("one independently encoded Unit");
        };
        assert_eq!(unit.range.sequence.get(), sequence);
        assert_eq!(&unit.payload[..4], b"NRU1");
        assert_eq!(decoded_int64_rows(&sink, &unit.payload), [start, start + 1]);
    }
}

#[test]
fn multicast_empty_output_preserves_producer_rows_without_sending_its_columns() {
    let fixture = Fixture::new();
    let mut sink = make_test_operator(&fixture);
    sink.multicast_branch = true;
    gate_destinations(&mut sink, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut sink);
    open_edges(&sink, &[edge_id(1)]);
    assert!(sink.empty_projection.is_some());

    let input = typed_int64_chunk(7);
    assert_eq!(input.columns().len(), 1);
    push_batch(&mut sink, &fixture, input);
    advance(&mut sink, &fixture);

    let frames = fixture.transport().frames();
    let payload = &frames[0].receiver.units[0].payload;
    let schema = zero_column_chunk_with_rows(0).chunk_schema_ref();
    let factory = sink.construction_factory.as_ref().unwrap();
    let decoded = crate::runtime::exchange::online_unit::decode(
        sink.recipe.as_deref().unwrap(),
        payload,
        &schema,
        factory.as_ref(),
    )
    .unwrap();
    assert_eq!(decoded.len(), 1);
    assert!(decoded[0].columns().is_empty());
    assert_eq!(decoded[0].len(), 7);
}

#[test]
fn multicast_routes_keep_whole_input_backing_and_release_source_after_sparse_copy() {
    let fixture = Fixture::new();
    let mut broadcast = make_test_operator(&fixture);
    let mut random = make_test_operator(&fixture);
    broadcast.multicast_branch = true;
    random.multicast_branch = true;
    broadcast.input.output_columns = vec![SlotId::new(1)];
    random.input.output_columns = vec![SlotId::new(1)];
    random.input.output_partition_type = DataStreamPartitionType::Random;
    gate_destinations(&mut broadcast, vec![destination_with_task_id(&fixture, 1)]);
    gate_destinations(
        &mut random,
        vec![
            destination_with_task_id(&fixture, 2),
            destination_with_task_id(&fixture, 3),
        ],
    );
    prepare_test_operator(&fixture, &mut broadcast);
    prepare_test_operator(&fixture, &mut random);

    let source = LayoutProbe::new("multicast input");
    let mut chunk = typed_int64_chunk(8);
    chunk.attach_test_source(&source);
    let source_bytes = source.current();
    assert!(source_bytes > 0);

    push_batch(&mut random, &fixture, chunk.clone());
    push_batch(&mut broadcast, &fixture, chunk);
    assert_eq!(source.current(), source_bytes);

    assert_eq!(random.held.len(), 2);
    open_edges(&broadcast, &[edge_id(1)]);
    finish_without_wait(&mut broadcast, &fixture);
    let frames = fixture.transport().take_frames();
    assert_eq!(fixture.transport().take_ends().len(), 1);
    broadcast.begin_exit(ExitReason::Finished).unwrap();
    assert_eq!(
        broadcast.poll_exit(&mut ExitProbe::new().context()),
        Poll::Ready(Ok(()))
    );
    assert_eq!(
        source.current(),
        0,
        "the sparse batches no longer borrow the input"
    );
    assert_eq!(random.held.len(), 2);
    assert!(frames.iter().any(|frame| {
        frame
            .receiver
            .units
            .iter()
            .any(|unit| !unit.payload.is_empty())
    }));
    drop(frames);
    open_edges(&random, &[edge_id(1), edge_id(2)]);
    finish_without_wait(&mut random, &fixture);
    let frames = fixture.transport().take_frames();
    let mut rows = frames
        .iter()
        .flat_map(|frame| &frame.receiver.units)
        .flat_map(|unit| decoded_int64_rows(&random, &unit.payload))
        .collect::<Vec<_>>();
    rows.sort_unstable();
    assert_eq!(rows, (0..8).collect::<Vec<_>>());
    drop(frames);
    assert_eq!(source.current(), 0);
}

#[test]
fn opening_an_edge_allows_new_units_and_replaying_the_open_is_idempotent() {
    let fixture = Fixture::new();
    let mut op = prepared_destination(&fixture);
    for start in [0, 4] {
        open_edges(&op, &[edge_id(1)]);
        push_batch(&mut op, &fixture, typed_int64_chunk_from(start, 4));
        advance(&mut op, &fixture);
    }
    let frames = fixture.transport().frames();
    assert_eq!(frames.len(), 2);
    for (index, frame) in frames.iter().enumerate() {
        let unit = &frame.receiver.units[0];
        assert_eq!(unit.range.sequence.get(), index as u64 + 1);
        assert_eq!(
            decoded_int64_rows(&op, &unit.payload),
            (index as i64 * 4..(index as i64 + 1) * 4).collect::<Vec<_>>()
        );
    }
}

#[test]
fn exchange_output_profiles_keep_distinct_destination_counts_in_task_statistics() {
    use crate::runtime::operator_stats::project_operator_stats;
    use crate::runtime::profile::{OperatorProfiles, RuntimeProfile};
    use crate::runtime::task_control::test_support::Owner;
    use novarocks_execution_types::TaskFailurePhase;
    use novarocks_local_program::DiagnosticSourceNodeId;

    let owner = Owner::new_measured();
    let control = Arc::new(owner.view(TaskFailurePhase::Execution));
    let fixture = Fixture::with_error(Arc::new(RuntimeErrorState::for_task(control.clone())));
    let profile = RuntimeProfile::new("Task");
    for destination in [7, 8] {
        let mut op = make_test_operator(&fixture);
        op.input.dest_node_id = destination;
        op.profile_identity = Some(Arc::new(CompiledOperatorProfile {
            sources: vec![DiagnosticSourceNodeId::new(23)].into_boxed_slice(),
            label: format!("ExchangeSink (id={destination})"),
        }));
        op.set_profiles(OperatorProfiles::new(
            profile.child(format!("Branch{destination}")),
        ));
        gate_destinations(&mut op, vec![make_test_destination(&fixture)]);
        prepare_test_operator(&fixture, &mut op);
        open_edges(&op, &[edge_id(1)]);
        if destination == 7 {
            push_batch(&mut op, &fixture, typed_int64_chunk(3));
            advance(&mut op, &fixture);
        }
    }
    let measurements = control.execution_measurements().unwrap();
    measurements
        .attach_profile_diagnostics(project_operator_stats(&profile.to_tree()).into_statistics());
    let (rows, truncated) = measurements.operator_snapshot();
    assert!(!truncated);
    assert_eq!(rows.len(), 2);
    for (row, destination, units, count) in [(&rows[0], 7, 1, 3), (&rows[1], 8, 0, 0)] {
        assert_eq!(row.plan_node_id(), 23);
        assert_eq!(
            row.operator().as_str(),
            format!("ExchangeSink (id={destination})")
        );
        let value = |name| {
            row.counters()
                .iter()
                .find(|counter| counter.name().as_str() == name)
                .map(|counter| counter.value())
        };
        assert_eq!(value("UnitsPublished"), Some(units));
        assert_eq!(value("RowsPublished"), Some(count));
    }
}

#[test]
fn multicast_measurement_counts_only_published_nonempty_payloads() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    gate_destinations(&mut op, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut op);
    let measurements = crate::runtime::task_measurements::TaskExecutionMeasurements::default();
    let node = novarocks_execution_types::PlanNodeId::new(23).unwrap();
    measurements.bind_multicast_sink(node);
    op.multicast_branch = true;
    op.multicast_measurement = measurements.multicast_measurement();
    let published_rows = || {
        let (operators, truncated) = measurements.operator_snapshot();
        assert!(!truncated);
        assert_eq!(operators.len(), 1);
        assert_eq!(operators[0].plan_node_id(), 23);
        assert_eq!(operators[0].operator().as_str(), "multicastSink");
        let counter = &operators[0].counters()[0];
        assert_eq!(counter.name().as_str(), "rowsPublished");
        counter.value()
    };
    push_batch(&mut op, &fixture, typed_int64_chunk(3));
    advance(&mut op, &fixture);
    assert_eq!(published_rows(), 0);
    open_edges(&op, &[edge_id(1)]);
    advance(&mut op, &fixture);
    push_batch(&mut op, &fixture, typed_int64_chunk(0));
    advance(&mut op, &fixture);
    assert_eq!(published_rows(), 3);
    cancel_edge(&op, edge_id(1));
    push_batch(&mut op, &fixture, typed_int64_chunk(11));
    advance(&mut op, &fixture);
    assert_eq!(published_rows(), 3);
}

#[test]
fn a_withdrawn_destination_discards_held_arrow_and_subsequent_routed_rows() {
    let fixture = Fixture::new();
    let mut op = prepared_destination(&fixture);
    push_batch(&mut op, &fixture, typed_int64_chunk(8));
    assert_eq!(op.held.len(), 1);

    cancel_edge(&op, edge_id(1));
    advance(&mut op, &fixture);
    push_batch(&mut op, &fixture, typed_int64_chunk(4));

    assert!(op.held.is_empty());
    assert!(op.inflight.is_none());
    assert!(op.groups().shared[0].lock().unwrap().is_none());
    assert!(op.send_group.is_idle());
    assert_eq!(op.send_group.retained_payload_bytes(), 0);
    assert_eq!(fixture.transport().call_count(), 0);
    assert!(op.current_error().is_none());
}

#[test]
fn withdrawing_one_broadcast_destination_preserves_the_other_destination() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    let abandoned = destination_with_task_id(&fixture, 1);
    let healthy = destination_with_task_id(&fixture, 2);
    gate_destinations(&mut op, vec![abandoned, healthy.clone()]);
    prepare_test_operator(&fixture, &mut op);
    open_edges(&op, &[edge_id(1), edge_id(2)]);

    push_batch(&mut op, &fixture, typed_int64_chunk(8));
    assert_eq!(op.held.len(), 1);

    cancel_edge(&op, edge_id(1));
    advance(&mut op, &fixture);
    assert!(!op.has_pending_data());
    let frames = fixture.transport().take_frames();
    let [frame] = frames.as_slice() else {
        panic!("one accepted frame");
    };
    assert_eq!(
        &frame.receiver.stream.destination(),
        &healthy.task_identity()
    );
    assert_eq!(
        decoded_int64_rows(&op, &frame.receiver.units[0].payload),
        (0..8).collect::<Vec<_>>()
    );
    assert!(op.current_error().is_none());
}

#[test]
fn a_closed_output_edge_does_not_stall_another_output() {
    let fixture = Fixture::new();
    let mut waiting = make_test_operator(&fixture);
    gate_destinations(&mut waiting, vec![destination_with_task_id(&fixture, 1)]);
    prepare_test_operator(&fixture, &mut waiting);
    let mut ready = make_test_operator(&fixture);
    ready.send_buffer = waiting.send_buffer.clone();
    let destination = destination_with_task_id(&fixture, 2);
    gate_destinations(&mut ready, vec![destination.clone()]);
    prepare_test_operator(&fixture, &mut ready);
    open_edges(&ready, &[edge_id(1)]);

    push_batch(&mut waiting, &fixture, typed_int64_chunk(8));
    advance(&mut waiting, &fixture);
    push_batch(&mut ready, &fixture, typed_int64_chunk(9));
    advance(&mut ready, &fixture);

    assert_eq!(waiting.held.len(), 1);
    assert!(waiting.inflight.is_none());
    assert!(!ready.has_pending_data());
    let frames = fixture.transport().take_frames();
    let [frame] = frames.as_slice() else {
        panic!("only the ready output publishes");
    };
    assert_eq!(
        &frame.receiver.stream.destination(),
        &destination.task_identity()
    );
    assert_eq!(
        decoded_int64_rows(&ready, &frame.receiver.units[0].payload),
        (0..9).collect::<Vec<_>>()
    );
}

#[test]
fn a_destination_no_edge_claims_fails_closed() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    gate_destinations(&mut op, vec![destination_with_task_id(&fixture, 1)]);
    op.input
        .destinations
        .push(destination_with_task_id(&fixture, 7));
    let error = op.bind_runtime_state(&fixture.state()).unwrap_err();
    use novarocks_failure_types::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
    assert!(matches!(
        error.cause(),
        crate::runtime::task::ExecutionFailureCause::Domain(_)
    ));
    assert_eq!(fixture.transport().call_count(), 0);
}

#[test]
fn each_finishing_step_drains_one_of_256_tails_then_sends_one_end_per_stream() {
    const DESTINATIONS: usize = 256;
    let fixture = Fixture::new();
    let runtime = fixture.state();
    let transport = fixture.transport();
    let mut sink = make_test_operator(&fixture);
    sink.output_policy = StreamOutputPolicy::TEST;
    sink.input.output_partition_type = DataStreamPartitionType::Random;
    let destinations = (0..DESTINATIONS)
        .map(|index| destination_with_task_id(&fixture, index as i64 + 1))
        .collect::<Vec<_>>();
    let expected: std::collections::HashMap<_, _> = destinations
        .iter()
        .enumerate()
        .map(|(ordinal, dest)| (dest.task_identity(), ordinal as i64))
        .collect();
    gate_destinations(&mut sink, destinations);
    prepare_test_operator(&fixture, &mut sink);
    let edges = (1..=DESTINATIONS as u32).map(edge_id).collect::<Vec<_>>();
    open_edges(&sink, &edges);
    push_batch(&mut sink, &fixture, typed_int64_chunk(DESTINATIONS));
    assert!(
        sink.held.is_empty(),
        "each destination starts with one tail row"
    );
    let mut seen = std::collections::HashSet::new();
    for turn in 0..DESTINATIONS {
        let phase = if turn == 0 {
            SinkKernel::finish_for_test(&mut sink, &runtime)
        } else {
            SinkKernel::poll_for_test(&mut sink, &runtime)
        }
        .unwrap();
        assert!(matches!(phase.next, NextStep::Runnable));
        let frames = transport.take_frames();
        let [frame] = frames.as_slice() else {
            panic!("one tail frame per callback");
        };
        let [unit] = frame.receiver.units.as_slice() else {
            panic!("one tail Unit per callback");
        };
        let destination = frame.receiver.stream.destination();
        assert!(seen.insert(destination));
        assert_eq!(unit.range.sequence.get(), 1);
        assert_eq!(
            decoded_int64_rows(&sink, &unit.payload),
            [expected[&destination]]
        );
        assert!(transport.take_ends().is_empty());
    }

    let ended = SinkKernel::poll_for_test(&mut sink, &runtime).unwrap();
    assert!(matches!(ended.next, NextStep::Finished));
    assert!(transport.take_frames().is_empty());
    let ends = transport.take_ends();
    assert_eq!(ends.len(), DESTINATIONS);
    for (stream, end) in ends {
        assert!(seen.remove(&stream.destination()));
        assert_eq!(end.sequence.get(), 2);
    }
    assert!(seen.is_empty());
    advance(&mut sink, &fixture);
    assert!(transport.take_ends().is_empty());
}

/// A producer whose input drains before its edge opens is a normal race,
/// not a failure: the open follows a round trip after every destination
/// acknowledges creation, and a small fragment can finish reading sooner.
/// So the finishing drain waits, and the driver is told to come back.
#[test]
fn finishing_before_an_edge_opens_waits_instead_of_failing() {
    let fixture = Fixture::new();
    let runtime = fixture.state();
    let mut op = make_test_operator(&fixture);
    op.output_policy = StreamOutputPolicy::TEST;
    op.output_policy.policy.max_rows = std::num::NonZeroU32::new(8).unwrap();
    gate_destinations(&mut op, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut op);
    push_batch(&mut op, &fixture, typed_int64_chunk(10));
    assert_eq!(op.held.len(), 1, "two tail rows remain in the group");
    let parked =
        SinkKernel::finish_for_test(&mut op, &runtime).expect("closed edge parks finalization");
    let NextStep::Wait(wait) = parked.next else {
        panic!("closed edge must name its work wait")
    };
    assert!(matches!(wait.reason, WaitReason::Finish));
    assert!(op.current_error().is_none(), "permission is not a failure");
    assert!(op.awaits_edge_permission());
    assert_eq!(
        op.send_group.retained_payload_bytes(),
        0,
        "the stream still owns no published payload"
    );
    assert!(
        !op.maybe_mark_finished(),
        "buffered output still belongs to this driver"
    );
    open_edges(&op, &[edge_id(1)]);
    assert!(
        wait.is_ready(),
        "edge publication invalidates the exact reported wait"
    );
    assert!(
        matches!(
            op.next_work(op.send_observable.generation()),
            NextStep::Runnable
        ),
        "only the worker can drain the now-admitted payload"
    );
    let transport = fixture.transport();
    let resumed =
        SinkKernel::poll_for_test(&mut op, &runtime).expect("resume the same finalization");
    assert!(matches!(resumed.next, NextStep::Runnable));
    assert!(op.held.is_empty());
    assert!(op.inflight.is_none());
    let frames = transport.take_frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].receiver.units.len(), 1);
    assert_eq!(frames[0].receiver.units[0].range.sequence.get(), 1);
    assert!(transport.take_ends().is_empty());

    let completed =
        SinkKernel::poll_for_test(&mut op, &runtime).expect("finish the next original window");
    assert!(matches!(completed.next, NextStep::Runnable));
    let frames = transport.take_frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].receiver.units.len(), 1);
    assert_eq!(frames[0].receiver.units[0].range.sequence.get(), 2);
    assert_eq!(
        decoded_int64_rows(&op, &frames[0].receiver.units[0].payload),
        [8, 9]
    );
    assert!(transport.take_ends().is_empty());
    let completed = SinkKernel::poll_for_test(&mut op, &runtime).expect("send End after the tail");
    assert!(matches!(completed.next, NextStep::Finished));
    let ends = transport.take_ends();
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].1.sequence.get(), 3);
    assert!(!op.has_pending_data());
    assert!(!op.owes_end_of_stream());
}

/// The same race with nothing buffered. Only an end-of-stream is owed, and
/// forgetting it would leave the destination counting senders forever.
#[test]
fn a_closed_edge_owed_only_an_end_of_stream_still_blocks_finishing() {
    let fixture = Fixture::new();
    let runtime = fixture.state();
    let mut op = make_test_operator(&fixture);
    gate_destinations(&mut op, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut op);
    assert!(!op.has_pending_data(), "only EOS is owed");
    let parked = SinkKernel::finish_for_test(&mut op, &runtime).expect("signal EOS once");
    let NextStep::Wait(wait) = parked.next else {
        panic!("closed edge must defer its marker")
    };
    assert!(matches!(wait.reason, WaitReason::Finish));
    assert!(!op.maybe_mark_finished());
    assert_eq!(fixture.transport().call_count(), 0);
    open_edges(&op, &[edge_id(1)]);
    assert!(wait.is_ready());
    assert_eq!(
        fixture.transport().call_count(),
        0,
        "notification cannot send EOS"
    );
    let completed = SinkKernel::poll_for_test(&mut op, &runtime).expect("resume EOS");
    assert!(matches!(completed.next, NextStep::Finished));
    assert_eq!(fixture.transport().call_count(), 1);
    assert!(matches!(
        fixture.transport().demands().as_slice(),
        [crate::runtime::task::io::exchange_unit::ExchangeDemandEntry {
            operation: crate::runtime::task::io::exchange_unit::ExchangeDemandOperation::TerminalEnd(end), ..
        }] if end.sequence.get() == 1 && end.end_offset == 0
    ));
    assert!(!op.owes_end_of_stream());
}

/// The defect this catches: a sink that deferred its end-of-stream while
/// its edge was closed declared itself *finished* the moment that edge
/// opened, because "nothing parked and no closed edge" was the whole of
/// "I owe no more output". The scheduler reads that verdict through
/// `is_finished` and `need_input` between driver turns, and `set_finishing`
/// returns early once `finished` is latched -- so the marker was never
/// sent, by no race: the driver's own turn re-checks `is_finished` before
/// it re-checks the operator's pending finish.
///
/// The consequence is a hang with no failure anywhere. The receiving
/// exchange keeps counting senders, so its scan never reaches end of
/// stream, the root fragment never fills its result buffer, and the
/// coordinator's read completion -- which needs the root FINISHED and its own
/// end of stream, neither of which fails on absence -- waits out the whole
/// statement budget. Measured on a real 1FE+3BE cluster as a distributed
/// `SELECT ... ORDER BY` timing out after 120 s with two minutes of total
/// silence in every process's log.
#[test]
fn an_edge_opening_must_not_finish_a_sink_before_its_end_of_stream_is_sent() {
    let fixture = Fixture::new();
    let runtime = fixture.state();
    let mut op = make_test_operator(&fixture);
    gate_destinations(&mut op, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut op);
    let parked =
        SinkKernel::finish_for_test(&mut op, &runtime).expect("closed edge parks the seal");
    let NextStep::Wait(wait) = parked.next else {
        panic!("seal is waiting for its destination")
    };
    assert!(!op.has_pending_data());
    assert_eq!(fixture.transport().call_count(), 0);
    open_edges(&op, &[edge_id(1)]);
    assert!(wait.is_ready());
    assert!(matches!(
        op.next_work(op.send_observable.generation()),
        NextStep::Runnable
    ));
    assert_eq!(
        fixture.transport().call_count(),
        0,
        "an opened gate alone cannot satisfy the mandatory marker"
    );
    let completed = SinkKernel::poll_for_test(&mut op, &runtime).expect("worker sends the seal");
    assert!(matches!(completed.next, NextStep::Finished));
    assert_eq!(fixture.transport().call_count(), 1, "one EOS frame");
    assert!(!op.owes_end_of_stream());
    let repeated =
        SinkKernel::poll_for_test(&mut op, &runtime).expect("completed continuation is stable");
    assert!(matches!(repeated.next, NextStep::Finished));
    assert_eq!(fixture.transport().call_count(), 1, "EOS is never replayed");
}

/// A sink can enter finishing while it still has buffered rows. Once the
/// asynchronous drain clears them, the scheduler inspects `is_finished`
/// before giving `set_finishing` another turn. This driver must remain
/// active until it decrements the shared count and seals its destination.
#[test]
fn a_drained_sink_must_count_its_driver_before_finishing() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    let runtime = fixture.state();
    gate_destinations(&mut op, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut op);
    open_edges(&op, &[edge_id(1)]);
    // The continuation after the last local payload drain must still count
    // this driver and publish the one sender-wide marker.
    op.finishing.store(true, Ordering::Release);
    assert!(!op.finish_counted.load(Ordering::SeqCst));
    assert!(!op.has_pending_data());
    assert!(!op.end_of_stream_sent.load(Ordering::SeqCst));
    let mut completed = SinkKernel::poll_for_test(&mut op, &runtime).unwrap();
    if matches!(completed.next, NextStep::Runnable) {
        completed = SinkKernel::poll_for_test(&mut op, &runtime).unwrap();
    }
    assert!(matches!(completed.next, NextStep::Finished));
    assert!(op.finish_counted.load(Ordering::SeqCst));
    assert!(op.end_of_stream_sent.load(Ordering::SeqCst));
    assert_eq!(op.finish_state.remaining_drivers.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.transport().call_count(), 1);
}

/// The defect this catches: `set_finishing` counted this driver against
/// the sink's driver set on every call, while `finishing_wait` had
/// the driver retry that same call for as long as the edge stayed closed.
/// One driver's retries therefore consumed the whole set and latched the
/// one-shot end-of-stream guard, so once the edge finally opened no driver
/// was the last one any more and end-of-stream was never sent. The
/// destination then counted senders forever: observed in a real 1FE+3BE
/// run as a distributed SELECT hanging until its statement deadline.
#[test]
fn retrying_set_finishing_while_an_edge_is_closed_does_not_consume_the_driver_set() {
    let fixture = Fixture::new();
    let state = Arc::new(DataStreamSinkFinishState::default());
    let runtime = fixture.state();
    let mut first = make_test_operator(&fixture);
    first.finish_state = state.clone();
    gate_destinations(&mut first, vec![make_test_destination(&fixture)]);
    let mut second = make_test_operator(&fixture);
    second.driver_id = 1;
    second.finish_state = state.clone();
    gate_destinations(&mut second, vec![make_test_destination(&fixture)]);
    share_factory_binding(&first, &mut second);
    second.send_buffer = first.send_buffer.clone();
    prepare_test_operator(&fixture, &mut first);
    prepare_test_operator(&fixture, &mut second);
    let completed = SinkKernel::finish_for_test(&mut first, &runtime).expect("first driver drains");
    assert!(
        matches!(completed.next, NextStep::Finished),
        "a drained non-last driver owes no sender EOS"
    );
    for _ in 0..7 {
        let repeated =
            SinkKernel::poll_for_test(&mut first, &runtime).expect("completed continuation");
        assert!(matches!(repeated.next, NextStep::Finished));
    }
    assert_eq!(
        state.remaining_drivers.load(Ordering::SeqCst),
        1,
        "eight observations count once"
    );
    let parked =
        SinkKernel::finish_for_test(&mut second, &runtime).expect("last driver owes the marker");
    let NextStep::Wait(wait) = parked.next else {
        panic!("last driver must wait for the exact edge")
    };
    assert_eq!(state.remaining_drivers.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.transport().call_count(), 0);
    open_edges(&second, &[edge_id(1)]);
    assert!(wait.is_ready());
    let completed =
        SinkKernel::poll_for_test(&mut second, &runtime).expect("resume the last driver's seal");
    assert!(matches!(completed.next, NextStep::Finished));
    assert!(!second.owes_end_of_stream());
    assert_eq!(fixture.transport().call_count(), 1);
    assert!(
        !state.force_eos_sent.load(Ordering::SeqCst),
        "no false driver-set accounting failure"
    );
}

/// The defect this catches: the driver that completes a sink's driver set
/// sends one end-of-stream for the whole set, but the pending buffers are
/// per driver. That driver checked only its own, so a sibling that had
/// finished while still holding rows had them dropped -- the receiver's
/// sender count closed on the marker and reported the exchange complete,
/// silently short, with no error anywhere. Observed on a real 1FE+3BE run
/// as `SELECT ... UNION SELECT ...` returning one row of two and as
/// `COUNT(*)` over a union returning 0; it reproduced in 3 of 8 suite
/// runs and in none on the commit before the cutover.
#[test]
fn a_driver_still_holding_rows_is_not_counted_against_the_driver_set() {
    let fixture = Fixture::new();
    let state = Arc::new(DataStreamSinkFinishState::default());
    // Two drivers on one sink, both sharing the frozen finish state.
    let runtime = fixture.state();

    let mut holder = make_test_operator(&fixture);
    holder.finish_state = Arc::clone(&state);
    gate_destinations(&mut holder, vec![make_test_destination(&fixture)]);

    let mut sibling = make_test_operator(&fixture);
    sibling.driver_id = 1;
    sibling.finish_state = Arc::clone(&state);
    gate_destinations(&mut sibling, vec![make_test_destination(&fixture)]);
    share_factory_binding(&holder, &mut sibling);
    sibling.send_buffer = holder.send_buffer.clone();
    prepare_test_operator(&fixture, &mut holder);
    prepare_test_operator(&fixture, &mut sibling);

    // One driver finishes holding rows it has not been able to hand over.
    push_batch(&mut holder, &fixture, typed_int64_chunk(8));
    assert_eq!(holder.held.len(), 1);
    SinkKernel::finish_for_test(&mut holder, &runtime)
        .expect("a closed edge parks the drain rather than failing");
    assert!(
        holder.has_pending_data(),
        "the closed edge leaves the rows on this driver"
    );
    assert_eq!(
        state.remaining_drivers.load(Ordering::SeqCst),
        2,
        "a driver holding rows has not finished, so it must not count"
    );

    // Its sibling finishing must therefore not complete the set, and must
    // not seal the sender over rows the first driver still holds.
    SinkKernel::finish_for_test(&mut sibling, &runtime)
        .expect("the sibling drains with nothing to hand over");
    assert_eq!(state.remaining_drivers.load(Ordering::SeqCst), 1);
    assert!(
        !sibling.end_of_stream_sent.load(Ordering::SeqCst),
        "no end-of-stream may go out while a sibling still holds rows"
    );

    // The edge opens: the holder hands its rows over on its next turn,
    // counts, completes the set, and only then does the marker follow the
    // frames it seals.
    open_edges(&holder, &[edge_id(1)]);
    advance(&mut holder, &fixture);
    assert!(fixture.transport().take_ends().is_empty());
    assert_eq!(state.remaining_drivers.load(Ordering::SeqCst), 1);
    finish_without_wait(&mut holder, &fixture);
    assert!(!holder.has_pending_data());
    assert_eq!(state.remaining_drivers.load(Ordering::SeqCst), 0);
    assert!(
        holder.end_of_stream_sent.load(Ordering::SeqCst),
        "the driver that counted last seals, and it seals after its rows"
    );
    assert!(
        !state.force_eos_sent.load(Ordering::SeqCst),
        "the one-shot guard is for a genuine accounting error, not for this"
    );
}

#[test]
fn shared_limit_sends_each_claimed_row_before_end_or_releases_it_on_exact_withdrawal() {
    use crate::exec::operators::LimitOperatorFactory;
    use crate::exec::pipeline::operator_factory::OperatorFactory;
    use crate::exec::pipeline::test_driver::TestDriver;

    for withdrawn in [false, true] {
        let fixture = Fixture::new();
        let transport = fixture.transport();
        let runtime = fixture.state();
        let mut holding = make_test_operator(&fixture);
        let mut last_claim = make_test_operator(&fixture);
        last_claim.driver_id = 1;
        gate_destinations(&mut holding, vec![make_test_destination(&fixture)]);
        share_factory_binding(&holding, &mut last_claim);
        last_claim.send_buffer = holding.send_buffer.clone();
        prepare_test_operator(&fixture, &mut holding);
        prepare_test_operator(&fixture, &mut last_claim);
        let memory = LayoutProbe::new("shared limit stream");

        let limit = LimitOperatorFactory::new(1, Some(3), 0);
        let mut first = limit.create(2, 0);
        let mut second = limit.create(2, 1);
        first.set_construction_factory(holding.construction_factory.as_ref().unwrap().clone());
        first.prepare().unwrap();
        second.set_construction_factory(last_claim.construction_factory.as_ref().unwrap().clone());
        second.prepare().unwrap();
        let mut first = TestDriver::new(first.as_mut(), &runtime);
        let mut second = TestDriver::new(second.as_mut(), &runtime);

        let mut input = typed_int64_chunk(2);
        input.attach_test_source(&memory);
        let output = first.input_and_collect(input).unwrap().pop().unwrap();
        assert_eq!(output.len(), 2);
        assert!(matches!(first.next(), NextStep::NeedInput));
        assert_eq!(
            SinkKernel::consume_for_test(&mut holding, &runtime, output)
                .unwrap()
                .committed_rows,
            2
        );
        assert!(holding.has_pending_data());
        assert_eq!(transport.call_count(), 0);
        assert!(
            memory.current() > 0,
            "the backpressured driver owns the rows"
        );

        let output = second
            .input_and_collect(typed_int64_chunk_from(2, 2))
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(output.len(), 1);
        assert!(matches!(second.next(), NextStep::Finished));
        open_edges(&last_claim, &[edge_id(1)]);
        assert_eq!(
            SinkKernel::consume_for_test(&mut last_claim, &runtime, output)
                .unwrap()
                .committed_rows,
            1
        );
        finish_without_wait(&mut last_claim, &fixture);
        assert!(holding.has_pending_data());
        let frames = transport.frames();
        assert_eq!(frames.len(), 1);
        assert_eq!(
            decoded_int64_rows(&holding, &frames[0].receiver.units[0].payload),
            vec![2]
        );
        drop(frames);

        if withdrawn {
            // The receiver independently filled its demand and withdrew this
            // exact stream while B still owned two untransmitted rows.
            cancel_edge(&holding, edge_id(1));
        }
        finish_without_wait(&mut holding, &fixture);
        assert!(!holding.has_pending_data());
        assert!(matches!(
            SinkKernel::poll_for_test(&mut holding, &runtime)
                .unwrap()
                .next,
            NextStep::Finished
        ));
        let frames = transport.take_frames();
        let terminal = transport.take_ends();
        if withdrawn {
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].receiver.units.len(), 1);
            assert!(terminal.is_empty());
        } else {
            let mut rows = Vec::new();
            let mut last_sequence = 0;
            let mut last_offset = 0;
            for frame in &frames {
                for unit in &frame.receiver.units {
                    assert_eq!(unit.range.sequence.get(), last_sequence + 1);
                    rows.extend(decoded_int64_rows(&holding, &unit.payload));
                    last_sequence = unit.range.sequence.get();
                    last_offset = unit.range.end_offset().unwrap();
                }
            }
            rows.sort_unstable();
            assert_eq!(rows, vec![0, 1, 2]);
            let [(_, end)] = terminal.as_slice() else {
                panic!("one End follows the data prefix");
            };
            assert_eq!(end.sequence.get(), last_sequence + 1);
            assert_eq!(end.end_offset, last_offset);
        }
        for sink in [&mut holding, &mut last_claim] {
            sink.begin_exit(ExitReason::Finished).unwrap();
            assert_eq!(
                sink.poll_exit(&mut ExitProbe::new().context()),
                Poll::Ready(Ok(()))
            );
        }
        drop(frames);
        assert_eq!(transport.call_count(), 0, "exit cannot send more frames");
        assert_eq!(memory.current(), 0);
    }
}

#[test]
fn hash_partition_accepts_binary_arrays() {
    let array = Arc::new(BinaryArray::from(vec![
        Some(b"a".as_slice()),
        Some(b"b".as_slice()),
        None,
    ]));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Binary, true)]));
    let batch = arrow::array::RecordBatch::try_new(schema, vec![array.clone()]).unwrap();
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &[novarocks_local_program::SlotId::new(1)],
    )
    .unwrap();
    let chunk = Chunk::new_with_chunk_schema(batch, chunk_schema);

    let partitions = partition_chunk_by_hash_arrays(&chunk, &[array], 2, false).expect("partition");

    assert_eq!(
        partitions
            .iter()
            .map(|chunk| chunk.record_batch().num_rows())
            .sum::<usize>(),
        3
    );
}

fn status_chunk_from_array(array: ArrayRef) -> Chunk {
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(91),
            Field::new("status", DataType::Utf8, true),
            None,
            None,
        )])
        .expect("chunk schema"),
    );
    Chunk::try_new_with_columns(schema, vec![array]).expect("status chunk")
}

fn large_status_chunk_from_array(array: ArrayRef) -> Chunk {
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(92),
            Field::new("status_l", DataType::LargeUtf8, true),
            None,
            None,
        )])
        .expect("chunk schema"),
    );
    Chunk::try_new_with_columns(schema, vec![array]).expect("large status chunk")
}

fn status_values(chunk: &Chunk) -> Vec<Option<String>> {
    if chunk.is_empty() {
        return Vec::new();
    }
    let flat = arrow::compute::cast(chunk.columns()[0].as_ref(), &DataType::Utf8)
        .expect("cast status to utf8");
    let strings = flat
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("utf8 values");
    (0..strings.len())
        .map(|idx| {
            if strings.is_null(idx) {
                None
            } else {
                Some(strings.value(idx).to_string())
            }
        })
        .collect()
}

fn partition_status_values(chunks: &[Chunk]) -> Vec<Vec<Option<String>>> {
    chunks.iter().map(status_values).collect()
}

fn flat_and_dict_status_chunks() -> (Chunk, ArrayRef, Chunk, ArrayRef) {
    let flat: ArrayRef = Arc::new(StringArray::from(vec![
        Some("PAID"),
        Some("NEW"),
        None,
        Some("PAID"),
        Some("CANCELLED"),
        Some("NEW"),
    ]));
    let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(0), Some(1), None, Some(0), Some(2), Some(1)]),
        Arc::new(StringArray::from(vec!["PAID", "NEW", "CANCELLED"])),
    ));
    (
        status_chunk_from_array(flat.clone()),
        flat,
        status_chunk_from_array(dict.clone()),
        dict,
    )
}

fn flat_and_dict_large_status_chunks() -> (Chunk, ArrayRef, Chunk, ArrayRef) {
    let flat: ArrayRef = Arc::new(LargeStringArray::from(vec![
        Some("PAID"),
        Some("NEW"),
        None,
        Some("PAID"),
        Some("CANCELLED"),
        Some("NEW"),
    ]));
    let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(2), Some(0), None, Some(2), Some(1), Some(0)]),
        Arc::new(LargeStringArray::from(vec!["NEW", "CANCELLED", "PAID"])),
    ));
    (
        large_status_chunk_from_array(flat.clone()),
        flat,
        large_status_chunk_from_array(dict.clone()),
        dict,
    )
}

#[test]
fn hash_partition_dictionary_utf8_matches_flat_utf8_fnv() {
    let (flat_chunk, flat_array, dict_chunk, dict_array) = flat_and_dict_status_chunks();

    let flat_parts =
        partition_chunk_by_hash_arrays(&flat_chunk, &[flat_array], 4, false).expect("flat fnv");
    let dict_parts =
        partition_chunk_by_hash_arrays(&dict_chunk, &[dict_array], 4, false).expect("dict fnv");

    assert_eq!(
        partition_status_values(&dict_parts),
        partition_status_values(&flat_parts)
    );
}

#[test]
fn hash_partition_dictionary_utf8_matches_flat_utf8_crc32() {
    let (flat_chunk, flat_array, dict_chunk, dict_array) = flat_and_dict_status_chunks();

    let flat_parts =
        partition_chunk_by_hash_arrays(&flat_chunk, &[flat_array], 4, true).expect("flat crc");
    let dict_parts =
        partition_chunk_by_hash_arrays(&dict_chunk, &[dict_array], 4, true).expect("dict crc");

    assert_eq!(
        partition_status_values(&dict_parts),
        partition_status_values(&flat_parts)
    );
}

#[test]
fn hash_partition_dictionary_large_utf8_matches_flat_large_utf8_fnv() {
    let (flat_chunk, flat_array, dict_chunk, dict_array) = flat_and_dict_large_status_chunks();

    let flat_parts =
        partition_chunk_by_hash_arrays(&flat_chunk, &[flat_array], 4, false).expect("flat fnv");
    let dict_parts =
        partition_chunk_by_hash_arrays(&dict_chunk, &[dict_array], 4, false).expect("dict fnv");

    assert_eq!(
        partition_status_values(&dict_parts),
        partition_status_values(&flat_parts)
    );
}

#[test]
fn hash_partition_dictionary_large_utf8_matches_flat_large_utf8_crc32() {
    let (flat_chunk, flat_array, dict_chunk, dict_array) = flat_and_dict_large_status_chunks();

    let flat_parts =
        partition_chunk_by_hash_arrays(&flat_chunk, &[flat_array], 4, true).expect("flat crc");
    let dict_parts =
        partition_chunk_by_hash_arrays(&dict_chunk, &[dict_array], 4, true).expect("dict crc");

    assert_eq!(
        partition_status_values(&dict_parts),
        partition_status_values(&flat_parts)
    );
}

fn int64_chunk(rows: usize) -> Chunk {
    let array = Arc::new(arrow::array::Int64Array::from_iter_values(0..rows as i64))
        as arrow::array::ArrayRef;
    let field = Arc::new(Field::new("v", DataType::Int64, false));
    let schema = Arc::new(Schema::new(vec![field.as_ref().clone()]));
    let batch = arrow::array::RecordBatch::try_new(schema, vec![array]).expect("batch");
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &[SlotId(1)],
    )
    .expect("chunk schema");
    Chunk::try_new_with_chunk_schema(batch, chunk_schema).expect("chunk")
}

#[test]
fn split_oversized_chunks_passes_small_chunks_through_unchanged() {
    let chunks = vec![int64_chunk(8)];
    let out = split_oversized_chunks(chunks, 1024 * 1024);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].record_batch().num_rows(), 8);
}

#[test]
fn task_row_limit_splits_before_encoding_in_order() {
    let fixture = Fixture::new();
    let mut op = make_test_operator(&fixture);
    op.input.destinations = vec![make_test_destination(&fixture)];
    prepare_test_operator(&fixture, &mut op);
    push_batch(&mut op, &fixture, typed_int64_chunk(10_000));
    assert_eq!(
        op.held.len(),
        2,
        "Task row limit splits before any encoding"
    );
    advance(&mut op, &fixture);
    advance(&mut op, &fixture);
    let frames = fixture.transport().frames();
    let mut rows = Vec::new();
    for (index, unit) in frames
        .iter()
        .flat_map(|frame| &frame.receiver.units)
        .enumerate()
    {
        assert_eq!(unit.range.sequence.get(), index as u64 + 1);
        assert!(unit.payload.len() <= ENCODED_BATCH_TARGET);
        rows.extend(decoded_int64_rows(&op, &unit.payload));
    }
    assert_eq!(rows, (0..10_000).collect::<Vec<_>>());
}

fn decoded_int64_rows(sink: &DataStreamSinkOperator, payload: &[u8]) -> Vec<i64> {
    let sample = typed_int64_chunk(1);
    let schema = std::sync::Arc::new(sample.chunk_schema().clone());
    crate::runtime::exchange::online_unit::decode(
        sink.recipe.as_deref().expect("prepared recipe"),
        payload,
        &schema,
        sink.construction_factory.as_ref().unwrap().as_ref(),
    )
    .expect("encoded exchange payload")
    .into_iter()
    .flat_map(|chunk| {
        chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("int64 column")
            .values()
            .to_vec()
    })
    .collect()
}

fn all_int64_units(sink: &DataStreamSinkOperator, fixture: &Fixture) -> Vec<Vec<i64>> {
    fixture
        .transport()
        .frames()
        .iter()
        .flat_map(|frame| {
            frame
                .receiver
                .units
                .iter()
                .map(|unit| decoded_int64_rows(sink, &unit.payload))
        })
        .collect()
}

fn prepared_destination(fixture: &Fixture) -> DataStreamSinkOperator {
    let mut op = make_test_operator(fixture);
    gate_destinations(&mut op, vec![make_test_destination(fixture)]);
    prepare_test_operator(fixture, &mut op);
    open_edges(&op, &[edge_id(1)]);
    op
}

#[test]
fn only_final_encoded_batches_consume_sequences_and_profile_bytes() {
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    fn send(width: usize) -> Vec<usize> {
        let values = [vec![1u8; width], vec![2u8; width]];
        let column = BinaryArray::from_iter_values(&values);
        let pure = ValueTypeStorageLifetime::pure();
        let slot = ChunkSlotSchema::try_new_typed(
            SlotId::new(1),
            Arc::new(Field::new("v", DataType::Binary, false)),
            FunctionValueType::new(DataType::Binary, false)
                .typed_binding()
                .clone(),
            None,
            pure.clone(),
        )
        .unwrap();
        let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], pure).unwrap());
        let chunk = Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
            schema.clone(),
            vec![Arc::new(column)],
            2,
            |_| Ok(()),
        )
        .unwrap();
        let fixture = Fixture::new();
        let mut sink = prepared_nested_destination(&fixture, &chunk);
        let profiles = crate::runtime::profile::OperatorProfiles::new(
            crate::runtime::profile::RuntimeProfile::new("split sink output"),
        );
        sink.set_profiles(profiles.clone());
        push_batch(&mut sink, &fixture, chunk);
        assert_eq!(sink.held.len(), 1);
        advance(&mut sink, &fixture);
        assert!(sink.held.is_empty());
        let mut sizes = Vec::new();
        let mut rows = 0;
        for frame in fixture.transport().frames() {
            assert!(frame.receiver.terminal_end.is_none());
            for unit in &frame.receiver.units {
                sizes.push(unit.payload.len());
                assert_eq!(unit.range.sequence.get(), sizes.len() as u64);
                let decoded = crate::runtime::exchange::online_unit::decode(
                    sink.recipe.as_deref().unwrap(),
                    &unit.payload,
                    &schema,
                    sink.construction_factory.as_deref().unwrap(),
                )
                .unwrap();
                for chunk in decoded {
                    let col = chunk
                        .record_batch()
                        .column(0)
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .unwrap();
                    for row in 0..col.len() {
                        assert_eq!(col.value(row), values[rows].as_slice());
                        rows += 1;
                    }
                }
            }
        }
        assert_eq!(rows, 2);
        assert_eq!(
            profiles.common.counter_value("UnitsPublished"),
            Some(sizes.len() as i64)
        );
        assert_eq!(profiles.common.counter_value("RowsPublished"), Some(2));
        assert_eq!(
            profiles.common.counter_value("SerializedBytes"),
            Some(sizes.iter().sum::<usize>() as i64)
        );
        sizes
    }
    let below = send(1024 * 1024 - 1024);
    assert_eq!(below.len(), 1);
    assert!(below[0] <= 2 * 1024 * 1024);
    let above = send(1024 * 1024);
    assert_eq!(above.len(), 2);
    assert!(above.iter().all(|&size| size <= 2 * 1024 * 1024));
    let wide = send(5 * 1024 * 1024);
    assert_eq!(wide.len(), 2);
    assert!(wide.iter().all(|&size| size > 5 * 1024 * 1024));
}

fn nested_dictionary_sender_chunk(rows: usize, values_per_row: usize) -> Chunk {
    use arrow::array::ListArray;
    use arrow::buffer::OffsetBuffer;
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};

    let keys = Int32Array::from_iter_values(
        (0..rows).flat_map(|row| std::iter::repeat_n((row % 2) as i32, values_per_row)),
    );
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            keys,
            Arc::new(StringArray::from(vec!["Brighton Marina", "Björk Harbour"])),
        )
        .unwrap(),
    );
    let list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(dictionary.data_type().clone(), true)),
        OffsetBuffer::new(
            (0..=rows)
                .map(|row| (row * values_per_row) as i32)
                .collect::<Vec<_>>()
                .into(),
        ),
        dictionary,
        None,
    ));
    let layout = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8View, true)));
    let binding = FunctionValueType::new(layout, false);
    let pure = ValueTypeStorageLifetime::pure();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(Field::new("places", list.data_type().clone(), false)),
        binding.typed_binding().clone(),
        None,
        pure.clone(),
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], pure).unwrap());
    Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema,
        vec![list],
        rows,
        |_| Ok(()),
    )
    .unwrap()
}

fn prepared_nested_destination(fixture: &Fixture, chunk: &Chunk) -> DataStreamSinkOperator {
    let mut sink = make_test_operator(fixture);
    sink.frozen_output = Some(frozen_test_output(chunk.chunk_schema()));
    gate_destinations(&mut sink, vec![make_test_destination(fixture)]);
    prepare_test_operator(fixture, &mut sink);
    open_edges(&sink, &[edge_id(1)]);
    sink
}

#[test]
fn real_sender_requeues_nested_dictionary_expansion_using_encoded_window_geometry() {
    use arrow::array::{ListArray, StringViewArray};
    // The full row window starts with 4-byte dictionary keys. Its serialized
    // child allocates 16 bytes per selected element for view descriptors.
    let selected = nested_dictionary_sender_chunk(6, 32_768);
    let schema =
        ChunkSchema::from_compiled_layout(&frozen_test_output(selected.chunk_schema())).unwrap();
    let fixture = Fixture::new();
    let mut sink = prepared_nested_destination(&fixture, &selected);
    push_batch(&mut sink, &fixture, selected);
    advance(&mut sink, &fixture);
    let frames = fixture.transport().frames();
    assert!(frames.len() > 1);
    let mut labels = Vec::new();
    for (index, unit) in frames
        .iter()
        .flat_map(|frame| &frame.receiver.units)
        .enumerate()
    {
        assert_eq!(unit.range.sequence.get(), (index + 1) as u64);
        assert_eq!(unit.payload[36], 0);
        assert!(unit.payload.len() <= ENCODED_BATCH_TARGET);
        let factory = sink.construction_factory.as_ref().unwrap();
        let decoded = crate::runtime::exchange::online_unit::decode(
            sink.recipe.as_deref().unwrap(),
            &unit.payload,
            &schema,
            factory.as_ref(),
        )
        .unwrap();
        let batch = decoded[0].record_batch();
        let lists = batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        for row in 0..lists.len() {
            let values = lists.value(row);
            let values = values.as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(values.len(), 32_768);
            let label = values.value(0);
            assert!(values.iter().all(|value| value == Some(label)));
            labels.push(label.to_owned());
        }
    }
    assert_eq!(
        labels,
        [
            "Brighton Marina",
            "Björk Harbour",
            "Brighton Marina",
            "Björk Harbour",
            "Brighton Marina",
            "Björk Harbour"
        ]
    );
}

#[test]
fn split_oversized_chunks_slices_large_chunk_into_pieces_with_row_count_preserved() {
    // 10_000 int64 rows ≈ 80 KiB in-memory. Slice at a 8 KiB target. The
    // sliced chunks share the underlying Arrow buffers and therefore
    // still report the same `get_array_memory_size`, but the encoded IPC
    // payload (which is the wire size we actually care about) is sized
    // to the logical row range, so the slice count and row preservation
    // are what matters here.
    let rows = 10_000;
    let target_bytes = 8 * 1024;
    let chunks = vec![int64_chunk(rows)];
    let out = split_oversized_chunks(chunks, target_bytes);
    assert!(out.len() > 1, "expected multiple slices, got {}", out.len());
    let total_rows: usize = out.iter().map(|c| c.record_batch().num_rows()).sum();
    assert_eq!(total_rows, rows);
    for piece in &out {
        assert!(
            piece.record_batch().num_rows() > 0,
            "slice produced zero-row chunk"
        );
    }
}

#[test]
fn split_oversized_chunks_handles_single_row_oversized_chunk() {
    // A chunk with a single row that nonetheless exceeds the target
    // (e.g. a very wide row) should be returned untouched rather than
    // split into zero-row slices.
    let chunks = vec![int64_chunk(1)];
    let out = split_oversized_chunks(chunks, 1);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].record_batch().num_rows(), 1);
}

mod typed_sender_header_tests {
    use super::*;
    use crate::exec::chunk::{ArrayNormalizationStep, ArrayPathStep};
    use crate::exec::pipeline::operator::{
        ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
    };
    use crate::runtime::task::ExecutionFailureCause;
    use arrow::array::{LargeBinaryArray, ListArray};
    use arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use novarocks_scalar_types::{
        TypedValueBinding, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };

    fn actual_factory(tracker: Arc<LayoutProbe>) -> Arc<dyn InputConstructionFactory> {
        crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker,
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap()
    }
    fn source(
        array: ArrayRef,
        value: ValueTypeRef,
        rows: usize,
        factory: &dyn InputConstructionFactory,
    ) -> Chunk {
        let pure = ValueTypeStorageLifetime::pure();
        let binding = TypedValueBinding::try_new(
            value,
            ValueLayout::try_new(array.data_type(), pure.clone()).unwrap(),
        )
        .unwrap();
        let slot = ChunkSlotSchema::try_new_typed(
            SlotId::new(91),
            Arc::new(Field::new("value", array.data_type().clone(), false)),
            binding,
            None,
            pure.clone(),
        )
        .unwrap();
        let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], pure).unwrap());
        let owner = factory.begin_typed_construction(&schema).unwrap();
        owner
            .observe(
                0,
                &[],
                ArrayNormalizationStep::CreateChunkColumns { channels: 1 },
            )
            .unwrap();
        Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            schema,
            vec![array],
            rows,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )
        .unwrap()
    }
    fn plain(factory: &dyn InputConstructionFactory) -> Chunk {
        let value = ValueTypeRef::try_new(
            ValueKind::Scalar(DataType::Int32),
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        source(
            Arc::new(Int32Array::from((0..8).collect::<Vec<_>>())),
            value,
            8,
            factory,
        )
    }
    fn nested_dictionary(factory: &dyn InputConstructionFactory) -> Chunk {
        // The unused NULL value is legal: only valid keys 0 and 2 are selected.
        let values = Arc::new(StringArray::from(vec![Some("{}"), None, Some("[]")]));
        let dictionary: ArrayRef = Arc::new(
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 2, 0, 2]), values)
                .unwrap(),
        );
        #[allow(deprecated)]
        let item = Arc::new(Field::new_dict(
            "item",
            dictionary.data_type().clone(),
            true,
            291,
            false,
        ));
        let list: ArrayRef = Arc::new(
            ListArray::try_new(
                item,
                OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2, 3, 4])),
                dictionary,
                None,
            )
            .unwrap(),
        );
        let pure = ValueTypeStorageLifetime::pure();
        let text = ValueTypeRef::try_new(ValueKind::String, true, pure.clone()).unwrap();
        let value = ValueTypeRef::try_new(ValueKind::List(text), false, pure).unwrap();
        source(list, value, 4, factory)
    }
    fn install_and_prepare(
        fixture: &Fixture,
        factory: Arc<dyn InputConstructionFactory>,
    ) -> DataStreamSinkOperator {
        let mut sink = make_test_operator(fixture);
        bind_test_operator(fixture, &mut sink);
        sink.set_construction_factory(factory);
        sink.prepare().unwrap();
        sink
    }
    #[test]
    fn oversized_typed_plain_keeps_original_values_and_last_header_hold() {
        let fixture = Fixture::new();
        let tracker = LayoutProbe::new("sender typed plain slice");
        let factory = actual_factory(tracker.clone());
        let source = plain(factory.as_ref());
        let sink = install_and_prepare(&fixture, factory.clone());
        let out = split_oversized_chunks_with_creation(
            vec![source.clone()],
            1,
            None,
            sink.construction_factory.as_ref().unwrap().as_ref(),
        )
        .unwrap();
        assert_eq!(out.chunks.len(), 8);
        for (row, piece) in out.chunks.iter().enumerate() {
            assert_eq!(piece.len(), 1);
            assert!(std::ptr::eq(piece.chunk_schema(), source.chunk_schema()));
            let values = piece.columns()[0]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(values.value(0), row as i32);
            assert_eq!(values.null_count(), 0);
        }
        let retained = out.chunks[3].clone();
        drop(out);
        drop(source);
        drop(sink);
        drop(factory);
        assert!(
            tracker.current() > 0,
            "the actual independent slice header/source holds remain"
        );
        assert_eq!(retained.len(), 1);
        drop(retained);
        assert_eq!(tracker.current(), 0);
    }
    #[test]
    fn oversized_typed_nested_dictionary_keeps_nullable_utf8_and_encoding_contract() {
        let fixture = Fixture::new();
        let tracker = LayoutProbe::new("sender typed nested dictionary slice");
        let factory = actual_factory(tracker.clone());
        let source = nested_dictionary(factory.as_ref());
        let sink = install_and_prepare(&fixture, factory.clone());
        let out = split_oversized_chunks_with_creation(
            vec![source.clone()],
            1,
            None,
            sink.construction_factory.as_ref().unwrap().as_ref(),
        )
        .unwrap();
        assert_eq!(out.chunks.len(), 4);
        for (row, piece) in out.chunks.iter().enumerate() {
            assert_eq!(piece.len(), 1);
            let value = piece.chunk_schema().slots()[0].typed_binding().value_type();
            assert!(!value.nullable());
            let ValueKind::List(item) = value.kind() else {
                panic!("complete List declaration")
            };
            assert!(matches!(item.kind(), ValueKind::String));
            assert!(
                item.nullable(),
                "the genuine Arrow child declaration permits the retained dictionary NULL"
            );
            let list = piece.columns()[0]
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            let dictionary = list
                .values()
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .unwrap();
            let child = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let index = list.value_offsets()[0] as usize;
            assert_eq!(
                child.value(dictionary.keys().value(index) as usize),
                if row % 2 == 0 { "{}" } else { "[]" }
            );
            assert_eq!(
                child.null_count(),
                1,
                "the genuine unreferenced dictionary NULL is retained"
            );
            let DataType::List(field) = piece.columns()[0].data_type() else {
                panic!("actual List carrier")
            };
            #[allow(deprecated)]
            {
                assert_eq!(field.dict_id(), Some(291));
                assert_eq!(field.dict_is_ordered(), Some(false));
            }
        }
        drop(out);
        drop(source);
        drop(sink);
        drop(factory);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn oversized_typed_nested_json_preserves_sql_null_and_original_bytes() {
        let fixture = Fixture::new();
        let tracker = LayoutProbe::new("sender typed JSON value slice");
        let factory = actual_factory(tracker.clone());
        let pure = ValueTypeStorageLifetime::pure();
        let item = ValueTypeRef::try_new(
            ValueKind::Nominal(ValueLogicalType::Json),
            true,
            pure.clone(),
        )
        .unwrap();
        let binding = ValueTypeRef::try_new(ValueKind::List(item), false, pure).unwrap();
        let documents = [
            Some(b"\x02\x80\x01\x00".as_slice()),
            None,
            Some(b"\x02\x60\x01\x00".as_slice()),
            Some(b"\x02\x20".as_slice()),
        ];
        let list = ListArray::try_new(
            Arc::new(Field::new("item", DataType::LargeBinary, true)),
            OffsetBuffer::from_lengths([1; 4]),
            Arc::new(LargeBinaryArray::from(documents.to_vec())),
            None,
        )
        .unwrap();
        let source = source(Arc::new(list), binding.clone(), 4, factory.as_ref());
        let sink = install_and_prepare(&fixture, factory.clone());
        let out = split_oversized_chunks_with_creation(
            vec![source.clone()],
            1,
            None,
            sink.construction_factory.as_ref().unwrap().as_ref(),
        )
        .unwrap();
        assert_eq!(out.chunks.len(), documents.len());
        for (piece, document) in out.chunks.iter().zip(documents) {
            assert_eq!(piece.len(), 1);
            assert_eq!(
                piece.chunk_schema().slots()[0].typed_binding().value_type(),
                &binding
            );
            let list = piece.columns()[0]
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            let array = list.value(0);
            let value = array.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            assert_eq!(value.is_valid(0).then(|| value.value(0)), document);
        }
        drop((out, source, sink, factory));
        assert_eq!(tracker.current(), 0);
    }

    // Test instrumentation delegates every request and lifetime to the real
    // installed tracker factory; it supplies no grant or replacement model.
    struct FirstHeaderRefusalFactory {
        inner: Arc<dyn InputConstructionFactory>,
        tracker: Arc<LayoutProbe>,
        requests: Arc<AtomicUsize>,
        armed: Arc<AtomicBool>,
        later: Arc<AtomicUsize>,
    }
    struct FirstHeaderRefusalOwner {
        inner: Box<dyn InputConstructionOwner>,
        tracker: Arc<LayoutProbe>,
        requests: Arc<AtomicUsize>,
        armed: Arc<AtomicBool>,
        later: Arc<AtomicUsize>,
    }
    impl InputConstructionOwner for FirstHeaderRefusalOwner {
        fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
            self.inner.storage_lifetime()
        }
        fn request(&self, layout: std::alloc::Layout) -> Result<(), ConstructionFailure> {
            if self.armed.load(Ordering::SeqCst)
                && self.requests.fetch_add(1, Ordering::SeqCst) == 0
            {
                self.tracker.reject_above(self.tracker.current() + 1);
            }
            self.inner.request(layout)
        }
        fn observe_opaque_upper_bound(&self, bytes: usize) -> Result<(), ConstructionFailure> {
            self.later.fetch_add(1, Ordering::SeqCst);
            self.inner.observe_opaque_upper_bound(bytes)
        }
        fn observe(
            &self,
            ordinal: usize,
            path: &[ArrayPathStep],
            step: ArrayNormalizationStep<'_>,
        ) -> Result<(), ConstructionFailure> {
            self.later.fetch_add(1, Ordering::SeqCst);
            self.inner.observe(ordinal, path, step)
        }
    }
    impl InputConstructionFactory for FirstHeaderRefusalFactory {
        fn observe_input_work(&self, units: usize) -> Result<(), ConstructionFailure> {
            self.later.fetch_add(1, Ordering::SeqCst);
            self.inner.observe_input_work(units)
        }
        fn begin_typed_construction(
            &self,
            schema: &ChunkSchema,
        ) -> Result<Box<dyn InputConstructionOwner>, ConstructionFailure> {
            Ok(Box::new(FirstHeaderRefusalOwner {
                inner: self.inner.begin_typed_construction(schema)?,
                tracker: self.tracker.clone(),
                requests: self.requests.clone(),
                armed: self.armed.clone(),
                later: self.later.clone(),
            }))
        }
        fn begin_compiled_layout_construction(
            &self,
            layout: &novarocks_local_program::StaticLayout,
        ) -> Result<Box<dyn InputConstructionOwner>, ConstructionFailure> {
            self.inner.begin_compiled_layout_construction(layout)
        }
    }
    #[test]
    fn oversized_typed_first_header_refusal_is_original_memory_and_no_tail() {
        let fixture = Fixture::new();
        let tracker = LayoutProbe::new("sender first split header refusal");
        let factory = actual_factory(tracker.clone());
        let source = plain(factory.as_ref());
        let requests = Arc::new(AtomicUsize::new(0));
        let armed = Arc::new(AtomicBool::new(false));
        let later = Arc::new(AtomicUsize::new(0));
        let refusing = Arc::new(FirstHeaderRefusalFactory {
            inner: factory.clone(),
            tracker: tracker.clone(),
            requests: requests.clone(),
            armed: armed.clone(),
            later: later.clone(),
        });
        let sink = install_and_prepare(&fixture, refusing);
        // Preparation now constructs its real frozen recipe. This oracle is
        // specifically the later first split-header refusal, on the same host.
        later.store(0, Ordering::SeqCst);
        armed.store(true, Ordering::SeqCst);
        let baseline = tracker.current();
        let refusal = split_oversized_chunks_with_creation(
            vec![source.clone()],
            1,
            None,
            sink.construction_factory.as_ref().unwrap().as_ref(),
        )
        .err()
        .expect("original first Vec header request refused");
        assert!(matches!(
            refusal.cause(),
            ExecutionFailureCause::Construction(ConstructionFailure::Memory(_))
        ));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(
            later.load(Ordering::SeqCst),
            0,
            "no measurement, slicing, completion or opaque tail after refusal"
        );
        assert_eq!(tracker.current(), baseline);
        assert_eq!(source.len(), 8);
        assert_eq!(
            source.columns()[0]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(7),
            7
        );
        drop(source);
        drop(sink);
        drop(factory);
        assert_eq!(tracker.current(), 0);
    }
    #[test]
    fn sender_missing_actual_factory_refuses_before_input_consumption() {
        let fixture = Fixture::new();
        let tracker = LayoutProbe::new("sender missing factory source");
        let factory = actual_factory(tracker.clone());
        let source = plain(factory.as_ref());
        let mut sink = make_test_operator(&fixture);
        bind_test_operator(&fixture, &mut sink);
        let refusal = sink.prepare().unwrap_err();
        assert!(matches!(
            refusal.cause(),
            ExecutionFailureCause::Construction(ConstructionFailure::MissingOwner)
        ));
        assert!(!sink.prepared);
        let state = fixture.state();
        let refusal = sink.consume_for_test(&state, source.clone()).unwrap_err();
        assert!(matches!(
            refusal.cause(),
            ExecutionFailureCause::Construction(ConstructionFailure::MissingOwner)
        ));
        assert_eq!(sink.pending_chunk_count_total(), 0);
        assert_eq!(fixture.transport().call_count(), 0);
        assert!(sink.send_group.is_idle());
        assert_eq!(source.len(), 8);
        drop(source);
        drop(factory);
        assert_eq!(tracker.current(), 0);
    }
}

// This fixture enters through the real frozen-package/local-compiler chain.
// Its roots are explicit test-only Project outputs: it opens no production
// write router or Task binding constructor.
mod conditional_compiled_selection {
    use super::*;
    use arrow::array::Int64Array;
    use novarocks_connector_api::PureConnectorProgramCatalog;
    use novarocks_expression_types::{ExprKind, RootScope};
    use novarocks_functions::ConstantValidation;
    use novarocks_local_compiler::{
        LocalCompileOptions, compile_fragment, validate_fragment_connectors,
    };
    use novarocks_local_program::{KernelAbiVersion, ProgramNodeKind, ProgramRootRef};
    use novarocks_physical_plan::{
        FragmentCuts, FragmentId, FragmentPackage, FragmentPackageAdmission, FragmentPackageInput,
        FragmentSink, NodeId, PipelineDopDomain, PlanVersionId, PropertyProofProjectionLimits,
        ResultField, ResultPort, ResultValueDomain, StagePlacementPolicy, ValueId, ValueOrigin,
    };
    use novarocks_scalar_types::{
        CompileControlError, CompilePhase, EvaluationDemand, FunctionValueType, PureCompileControl,
        SemanticParameters,
    };
    use std::{collections::BTreeMap, num::NonZeroUsize};

    struct FixtureControl;
    impl PureCompileControl for FixtureControl {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }

    fn root(program: &LocalProgram, expression: usize) -> ProgramRootRef {
        let ProgramNodeKind::Project { exprs, .. } =
            program.graph().nodes()[program.graph().root().index()].kind()
        else {
            panic!("actual conditional fixture output Project");
        };
        exprs[expression]
    }

    fn program() -> Arc<LocalProgram> {
        let fixture_sources =
            crate::exec::operators::family_fixture::constant_sources::Sources::new();

        let fragment_id = FragmentId::new(219);
        let source = NodeId::new(10);
        let input = NodeId::new(20);
        let output = NodeId::new(30);
        let integer = FunctionValueType::new(DataType::Int64, true);
        let boolean = FunctionValueType::new(DataType::Boolean, true);
        let payload = FunctionValueType::new(
            DataType::List(Arc::new(arrow::datatypes::Field::new_list_field(
                DataType::Utf8View,
                true,
            ))),
            true,
        );
        let mut builder =
            crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
                fragment_id,
                &fixture_sources,
            );
        builder
            .add_values(source, Box::from([Box::default()]), Box::default())
            .unwrap();
        let mut inputs = Vec::new();
        for ty in [&integer, &integer, &boolean, &payload] {
            let expr = builder.constant(
                input,
                ty.clone(),
                crate::exec::operators::family_fixture::constant_sources::null(),
            );
            let root = builder
                .unit(input)
                .unwrap()
                .root(expr, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            let value = builder
                .add_value(ty.clone(), ValueOrigin::Expr { node: input, root })
                .unwrap();
            inputs.push((root, value));
        }
        let input_ids = inputs.iter().map(|(_, id)| *id).collect::<Vec<ValueId>>();
        builder
            .add_project(
                input,
                source,
                inputs.into_boxed_slice(),
                input_ids.clone().into_boxed_slice(),
            )
            .unwrap();
        let left = builder
            .unit(output)
            .unwrap()
            .add(None, integer.clone(), ExprKind::input(input_ids[0]))
            .unwrap();
        let right = builder
            .unit(output)
            .unwrap()
            .add(None, integer.clone(), ExprKind::input(input_ids[1]))
            .unwrap();
        let key = builder.operator(
            output,
            novarocks_scalar_types::OperatorFunction::Add,
            [left, right],
        );
        let applies = builder
            .unit(output)
            .unwrap()
            .add(None, boolean.clone(), ExprKind::input(input_ids[2]))
            .unwrap();
        let mut outputs = Vec::new();
        let mut fields = Vec::new();
        for (expr, ty, name) in [(key, integer, "key"), (applies, boolean, "applies")] {
            let root = builder
                .unit(output)
                .unwrap()
                .root(expr, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            let value = builder
                .add_value(ty.clone(), ValueOrigin::Expr { node: output, root })
                .unwrap();
            outputs.push((root, value));
            fields.push(ResultField {
                domain: ResultValueDomain::Plain,
                name: name.into(),
                alias: None,
                value,
                ty,
            });
        }
        let output_ids = outputs.iter().map(|(_, id)| *id).collect::<Vec<_>>();
        builder
            .add_project(
                output,
                input,
                outputs.into_boxed_slice(),
                output_ids.into_boxed_slice(),
            )
            .unwrap();
        builder.seal_catalogue_units();
        let fragment = builder
            .finish_definition(
                output,
                FragmentSink::Result,
                PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
                StagePlacementPolicy::Singleton,
            )
            .unwrap();
        let (fragment, constants) = fragment.into_parts();
        let result = ResultPort {
            fragment: fragment_id,
            output: fragment.nodes()[&output].output.clone(),
            fields: fields.into_boxed_slice(),
        };
        let package = Arc::new(
            FragmentPackage::try_new(
                FragmentPackageInput {
                    version: PlanVersionId::try_new([219; 16]).unwrap(),
                    constants,
                    fragment,

                    cuts: FragmentCuts::default(),
                    result: Some(result),
                    parameters: SemanticParameters::default(),
                    scans: BTreeMap::new(),
                    writes: BTreeMap::new(),
                    layouts: Default::default(),
                },
                // Explicit bounded fixture invoices; no production defaults.
                FragmentPackageAdmission {
                    source_retained_bytes: 64 * 1024 * 1024,
                    property_projection_limits: PropertyProofProjectionLimits {
                        max_request_bytes: 16 * 1024 * 1024,
                        max_coexisting_bytes: 256 * 1024 * 1024,
                        max_projection_work: 16 * 1024 * 1024,
                    },
                },
                &FixtureControl,
            )
            .unwrap(),
        );
        compile_checked(
            package,
            novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
                max_rows: 16,
                max_array_nodes: 128,
                max_logical_elements: 1024,
                max_retained_buffer_bytes: 1 << 20,
                max_type_depth: 64,
                max_type_nodes: 4096,
                max_dictionary_depth: 64,
                max_metadata_bytes: 1 << 20,
                max_library_validation_work: 1 << 20,
                max_library_validation_bytes: 1 << 20,
            }),
        )
    }

    pub(super) fn compile_checked(
        package: Arc<FragmentPackage>,
        constants: ConstantValidation,
    ) -> Arc<LocalProgram> {
        let connectors =
            PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
                .unwrap();
        let functions = crate::test_catalogue::operators();
        Arc::new(
            compile_fragment(
                validate_fragment_connectors(package, &connectors, &FixtureControl).unwrap(),
                functions,
                LocalCompileOptions {
                    pipeline_dop: NonZeroUsize::MIN,
                    root_sink_dop: Some(NonZeroUsize::MIN),
                    kernel_abi: KernelAbiVersion::CURRENT,
                    constants,
                },
                &FixtureControl,
            )
            .unwrap(),
        )
    }

    fn input(program: &LocalProgram, applies: Vec<Option<bool>>, left: Vec<i64>) -> Chunk {
        let rows = applies.len();
        assert_eq!(left.len(), rows);
        let layout = program.graph().nodes()[1].output_layout();
        let payload = arrow::array::new_null_array(layout.schema().field(3).data_type(), rows);
        input_with_payload(program, applies, left, payload)
    }

    fn input_with_payload(
        program: &LocalProgram,
        applies: Vec<Option<bool>>,
        left: Vec<i64>,
        payload: ArrayRef,
    ) -> Chunk {
        let rows = applies.len();
        let layout = program.graph().nodes()[1].output_layout();
        let declared = ChunkSchema::from_compiled_layout(layout).unwrap();
        let mut slots = declared.slots().to_vec();
        let payload_slot = &slots[3];
        slots[3] = ChunkSlotSchema::try_new_typed(
            payload_slot.slot_id(),
            Arc::new(arrow::datatypes::Field::new(
                payload_slot.name(),
                payload.data_type().clone(),
                payload_slot.field().is_nullable(),
            )),
            payload_slot.typed_binding().clone(),
            payload_slot.unique_id(),
            payload_slot.storage_lifetime(),
        )
        .unwrap();
        let schema =
            Arc::new(ChunkSchema::try_new_typed(slots, declared.storage_lifetime()).unwrap());
        Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
            schema,
            vec![
                Arc::new(Int64Array::from(left)),
                Arc::new(Int64Array::from(vec![1; rows])),
                Arc::new(BooleanArray::from(applies)),
                payload,
            ],
            rows,
            |_| Ok(()),
        )
        .unwrap()
    }

    fn sink(fixture: &Fixture, program: Arc<LocalProgram>) -> DataStreamSinkOperator {
        let mut sink = make_test_operator(fixture);
        sink.frozen_output = Some(program.graph().nodes()[1].output_layout().clone());
        let key = root(&program, 0);
        let applies = root(&program, 1);
        sink.compiled_partition = Some(CompiledPartitionState {
            keys: CompiledPartitionKeys::conditional(program, vec![key], applies),
            input_schema: None,
            instances: None,
            applicability_instances: None,
        });
        prepare_test_operator(fixture, &mut sink);
        let state = fixture.state().with_test_query_memory();
        let control = sink.compiled_control.as_mut().unwrap();
        control.bind_runtime_memory(&state);
        control.observe_allocations(LayoutProbe::new("compiled partition key fixture"));
        sink
    }

    fn evaluate(
        sink: &mut DataStreamSinkOperator,
        chunk: &Chunk,
    ) -> ExecutionResult<CompiledPartitionBatch> {
        let control = RuntimeErrorState::default();
        let mut work =
            crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
        sink.compiled_partition_keys(&mut ctx, chunk)
            .map(|batch| batch.expect("compiled partition"))
    }

    #[test]
    fn conditional_compiled_keys_skip_false_and_null_overflow_rows() {
        let fixture = Fixture::new();
        let program = program();
        let chunk = input(
            &program,
            vec![Some(false), Some(true), None],
            vec![i64::MAX, 6, i64::MAX],
        );
        // Positive control: this real compiled key fails if any excluded
        // payload row is accidentally evaluated across the original batch.
        let mut full_sink = sink(&fixture, program.clone());
        let mut instances = None;
        let control = full_sink.compiled_control.as_ref().unwrap();
        compiled_instances(&mut instances, &program, &[root(&program, 0)], control).unwrap();
        let error = crate::exec::operators::compiled_expression::evaluate_all(
            &mut instances.as_mut().unwrap()[0],
            root(&program, 0),
            chunk.record_batch(),
            control,
        )
        .expect_err("signed addition must overflow on excluded row 0");
        assert!(error.to_string().contains("batch row 0"), "{error}");
        assert!(
            error.to_string().to_ascii_lowercase().contains("overflow"),
            "{error}"
        );
        // Applicability and key instances are owned by the real sink path.
        let batch = evaluate(&mut full_sink, &chunk).unwrap();
        assert_eq!(
            batch.selected_rows.as_ref().map(SelectedRows::as_slice),
            Some([1].as_slice())
        );
        assert_eq!(batch.route, CompiledPartitionRoute::ConditionalKeyV1);
        assert_eq!(batch.arrays.len(), 1);
        let keys = batch.arrays[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys.value(0), 7);
        assert_eq!(keys.null_count(), 0);
        let compiled = full_sink.compiled_partition.as_ref().unwrap();
        assert_eq!(compiled.applicability_instances.as_ref().unwrap().len(), 1);
        assert_eq!(compiled.instances.as_ref().unwrap().len(), 1);
    }

    #[test]
    fn compiled_partition_roots_leave_unreferenced_nested_payload_encoded_until_send() {
        let fixture = Fixture::new();
        let program = program();
        let payload = nested_dictionary_sender_chunk(3, 16);
        let chunk = input_with_payload(
            &program,
            vec![Some(false), Some(true), None],
            vec![i64::MAX, 6, i64::MAX],
            Arc::clone(&payload.columns()[0]),
        );
        let source = Arc::clone(&chunk.columns()[3]);
        let mut sink = sink(&fixture, program);
        let batch = evaluate(&mut sink, &chunk).unwrap();
        assert_eq!(
            batch.selected_rows.as_ref().map(SelectedRows::as_slice),
            Some([1].as_slice())
        );
        let keys = batch.arrays[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(&keys.values()[..], &[7]);
        assert!(Arc::ptr_eq(&chunk.columns()[3], &source));
        assert!(crate::exec::chunk::contains_dictionary(
            chunk.columns()[3].data_type()
        ));
    }

    #[test]
    fn conditional_compiled_all_false_or_null_skips_key_instantiation() {
        let fixture = Fixture::new();
        let program = program();
        let chunk = input(
            &program,
            vec![Some(false), None, Some(false)],
            vec![i64::MAX; 3],
        );
        let mut sink = sink(&fixture, program);
        let batch = evaluate(&mut sink, &chunk).unwrap();
        assert_eq!(
            batch.selected_rows.as_ref().map(SelectedRows::as_slice),
            Some([].as_slice())
        );
        assert!(batch.arrays.is_empty());
        assert!(batch.types.is_empty());
        let compiled = sink.compiled_partition.as_ref().unwrap();
        assert!(compiled.applicability_instances.is_some());
        assert!(
            compiled.instances.is_none(),
            "inactive key must not even be instantiated"
        );
    }

    #[test]
    fn conditional_compiled_true_overflow_remains_a_required_batch_row_error() {
        let fixture = Fixture::new();
        let program = program();
        let chunk = input(
            &program,
            vec![Some(false), None, Some(true)],
            vec![i64::MAX; 3],
        );
        let mut sink = sink(&fixture, program);
        let error = match evaluate(&mut sink, &chunk) {
            Ok(_) => panic!("selected overflow must fail"),
            Err(error) => error,
        };
        let message = error.to_string();
        assert!(
            message.contains("batch row 2 (selected ordinal 0)"),
            "{message}"
        );
        assert!(
            message.to_ascii_lowercase().contains("overflow"),
            "{message}"
        );
    }
}

fn kept(batch_rows: usize, rows: &[usize]) -> SelectedRows {
    novarocks_functions::Selection::all(batch_rows)
        .retain_observed(Vec::new(), |_, row| {
            Ok::<_, std::convert::Infallible>(rows.contains(&row))
        })
        .unwrap()
}

fn routing_batch(
    fixture: &Fixture,
    source: &Chunk,
    route: CompiledPartitionRoute,
    selected_rows: Option<SelectedRows>,
    values: Vec<Option<i64>>,
) -> CompiledPartitionBatch {
    let mut sink = make_test_operator(fixture);
    prepare_test_operator(fixture, &mut sink);
    let owner = sink
        .construction_factory
        .as_ref()
        .unwrap()
        .begin_input_construction(source)
        .unwrap();
    let (arrays, types) = if values.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        (
            vec![Arc::new(arrow::array::Int64Array::from(values)) as ArrayRef],
            vec![novarocks_scalar_types::FunctionValueType::new(
                DataType::Int64,
                true,
            )],
        )
    };
    CompiledPartitionBatch {
        arrays,
        types,
        selected_rows,
        route,
        owner,
    }
}

#[test]
fn conditional_network_routes_true_keys_and_round_robins_false_or_null_rows() {
    let fixture = Fixture::new();
    let source = typed_int64_chunk(6);
    let state = fixture.state();
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
    let mask = BooleanArray::from(vec![
        Some(true),
        Some(false),
        None,
        Some(true),
        Some(false),
        None,
    ]);
    let batch = routing_batch(
        &fixture,
        &source,
        CompiledPartitionRoute::ConditionalKeyV1,
        Some(kept(6, &[0, 3])),
        vec![Some(7), Some(7)],
    );
    assert_eq!(
        selected_partition_rows(&mask, 6, batch.owner.as_ref(), &ctx).unwrap(),
        kept(6, &[0, 3])
    );
    let mut cursor = 0;
    let rows = instance_partition_rows(&batch, &source, 6, 3, &mut cursor, &mut ctx).unwrap();
    // Frozen tuple(7) = 0xba4003266beeb280; InstanceV1 modulo 3 = 0.
    // TRUE 0/3 share that owner; FALSE/NULL 1/2/4/5 use 0/1/2/0.
    assert_eq!(rows, vec![vec![0, 1, 3, 5], vec![2], vec![4]]);
    assert_eq!(cursor, 1);
    let next = routing_batch(
        &fixture,
        &source,
        CompiledPartitionRoute::ConditionalKeyV1,
        Some(kept(2, &[])),
        Vec::new(),
    );
    assert_eq!(
        instance_partition_rows(&next, &source, 2, 3, &mut cursor, &mut ctx).unwrap(),
        vec![vec![], vec![0], vec![1]]
    );
    assert_eq!(cursor, 0, "per-producer bypass continues across batches");
}

#[test]
fn all_bypass_needs_no_key_column_or_key_decode_and_wraps_its_cursor() {
    let fixture = Fixture::new();
    let source = typed_int64_chunk(5);
    let batch = routing_batch(
        &fixture,
        &source,
        CompiledPartitionRoute::ConditionalKeyV1,
        Some(kept(5, &[])),
        Vec::new(),
    );
    let state = fixture.state();
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
    let mut cursor = 2;
    assert_eq!(
        instance_partition_rows(&batch, &source, 5, 3, &mut cursor, &mut ctx).unwrap(),
        vec![vec![1, 4], vec![2], vec![0, 3]]
    );
    assert_eq!(cursor, 1);
}

#[test]
fn selected_network_target_key_cannot_acquire_the_null_identity() {
    let fixture = Fixture::new();
    use novarocks_failure_types::FailureProjection;
    let source = typed_int64_chunk(3);
    let batch = routing_batch(
        &fixture,
        &source,
        CompiledPartitionRoute::ConditionalKeyV1,
        Some(kept(3, &[1])),
        vec![None],
    );
    let state = fixture.state();
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
    let failure = instance_partition_rows(&batch, &source, 3, 4, &mut 0, &mut ctx).unwrap_err();
    let expected = ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Invariant(
        novarocks_value_arrays::ValueViolation::RequiredNull,
    ));
    assert_eq!(failure.failure_fact(), expected.failure_fact());
}

#[test]
fn exchange_v1_routes_year_month_intervals_in_their_declared_carrier() {
    use novarocks_scalar_types::{
        FunctionValueType, IntervalField, IntervalQualifier, TemporalPrecision, TemporalType,
        ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };
    let months = TemporalType::Interval(
        IntervalQualifier::new(
            IntervalField::Year,
            IntervalField::Month,
            2,
            TemporalPrecision::WHOLE_SECONDS,
        )
        .unwrap(),
    );
    let storage = ValueTypeStorageLifetime::pure();
    let ty = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(ValueKind::Temporal(months), true, storage.clone()).unwrap(),
        ValueLayout::try_new(&months.carrier(), storage).unwrap(),
    )
    .unwrap();
    let key: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(-13),
        Some(0),
        Some(17),
        Some(-13),
        None,
        None,
    ]));
    let source = crate::exec::chunk::typed_fixture::columns(
        &["months"],
        &[SlotId::new(1)],
        std::slice::from_ref(&ty),
        vec![key.clone()],
        key.len(),
    );
    let parts = partition_chunk_by_hash_arrays_created_with(
        &source,
        &[key],
        |_| Ok(ty.value_type()),
        3,
        false,
        &|| Ok(()),
        |_, rows| Ok(rows.to_vec()),
    )
    .unwrap();
    assert_eq!(parts.iter().map(Vec::len).sum::<usize>(), source.len());
    for (left, right) in [(0, 3), (4, 5)] {
        assert!(
            parts
                .iter()
                .any(|rows| rows.contains(&left) && rows.contains(&right))
        );
    }
}

#[test]
fn equal_v1_partition_keys_reach_the_same_stream_destination() {
    use crate::exec::hash_table::partition_keys::colocation::equal_pairs;
    use novarocks_scalar_types::PartitionHashAlgorithm;
    let fixture = Fixture::new();
    let mut sink = make_test_operator(&fixture);
    sink.input.output_partition_type = DataStreamPartitionType::HashPartitioned;
    sink.input.destinations = (1..=3)
        .map(|id| destination_with_task_id(&fixture, id))
        .collect();
    prepare_test_operator(&fixture, &mut sink);
    let source = typed_int64_chunk(4);
    let state = fixture.state();
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
    for (array, ty) in equal_pairs() {
        for route in [
            CompiledPartitionRoute::OrdinaryHash(PartitionHashAlgorithm::ExchangeV1),
            CompiledPartitionRoute::HierarchicalV1,
        ] {
            assert!(route.admits_key(array.data_type(), &ty));
            let keys = CompiledPartitionBatch {
                arrays: vec![array.clone()],
                types: vec![ty.clone()],
                route,
                selected_rows: None,
                owner: sink
                    .construction_factory
                    .as_ref()
                    .unwrap()
                    .begin_input_construction(&source)
                    .unwrap(),
            };
            let parts = sink
                .partition_rows(&mut ctx, &source, Some(&keys))
                .unwrap_or_else(|e| panic!("{route:?} {ty:?}: {e}"));
            assert_eq!(parts.iter().map(Vec::len).sum::<usize>(), source.len());
            for pair in [[0, 1], [2, 3]] {
                assert!(
                    parts.iter().any(|rows| rows.windows(2).any(|w| w == pair)),
                    "{route:?} {ty:?}: {parts:?}"
                );
            }
        }
    }
}

#[test]
fn hierarchical_network_uses_frozen_instance_domain_and_keeps_ordinary_mapping() {
    let fixture = Fixture::new();
    let source = typed_int64_chunk(3);
    let batch = routing_batch(
        &fixture,
        &source,
        CompiledPartitionRoute::HierarchicalV1,
        None,
        vec![Some(1), Some(2), Some(3)],
    );
    let state = fixture.state();
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
    assert_eq!(
        instance_partition_rows(&batch, &source, 3, 4, &mut 0, &mut ctx).unwrap(),
        vec![vec![], vec![0], vec![1], vec![2]]
    );
    // Ordinary FNV modulo 4 remains [2, 1, 0], with no level mixing.
    let ordinary = partition_chunk_by_hash_arrays(&source, &batch.arrays, 4, false).unwrap();
    let values = |chunk: &Chunk| {
        if chunk.is_empty() {
            vec![]
        } else {
            chunk.columns()[0]
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        }
    };
    assert_eq!(
        ordinary.iter().map(values).collect::<Vec<_>>(),
        vec![vec![2], vec![1], vec![0], vec![]]
    );
}

#[test]
fn ordinary_v2_network_colocates_reordered_maps_without_changing_v1() {
    use novarocks_scalar_types::PartitionHashAlgorithm;

    let fixture = Fixture::new();
    let (source, ty) = crate::exec::chunk::typed_fixture::reordered_map_keys();
    let mut sink = make_test_operator(&fixture);
    prepare_test_operator(&fixture, &mut sink);
    let owner = sink
        .construction_factory
        .as_ref()
        .unwrap()
        .begin_input_construction(&source)
        .unwrap();
    let batch = CompiledPartitionBatch {
        arrays: vec![source.columns()[0].clone()],
        types: vec![ty],
        route: CompiledPartitionRoute::OrdinaryHash(PartitionHashAlgorithm::ExchangeV2),
        selected_rows: None,
        owner,
    };
    let state = fixture.state();
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
    let mut bypass = 0;
    let rows =
        instance_partition_rows(&batch, &source, source.len(), 127, &mut bypass, &mut ctx).unwrap();
    assert_eq!(bypass, 0);
    assert!(rows.iter().any(|rows| rows.starts_with(&[0, 1])));
    assert_eq!(rows.iter().map(Vec::len).sum::<usize>(), source.len());

    let legacy = partition_chunk_by_hash_arrays(&source, &batch.arrays, 127, false).unwrap();
    for chunk in legacy.iter().filter(|chunk| !chunk.is_empty()) {
        let payload = chunk.columns()[1]
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert!(!(payload.values().contains(&0) && payload.values().contains(&1)));
    }
}

#[test]
fn network_partition_scope_preserves_the_exact_originating_stop() {
    let fixture = Fixture::new();
    let source = typed_int64_chunk(2);
    let batch = routing_batch(
        &fixture,
        &source,
        CompiledPartitionRoute::HierarchicalV1,
        None,
        vec![Some(1), Some(2)],
    );
    let state = fixture.state();
    let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Operational(
        novarocks_functions::KernelDiagnostic::new("network partition original failure"),
    ));
    let control = state.error_state();
    control.set_error(original.clone());
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut work, &mut conversions);
    assert_eq!(
        instance_partition_rows(&batch, &source, 2, 3, &mut 0, &mut ctx).unwrap_err(),
        original
    );
}

#[test]
fn async_send_failure_remains_visible_while_task_conclusion_owner_is_deferred() {
    use crate::runtime::task_control::TaskConclusionPort;
    use crate::runtime::task_control::test_support::DeferredOwner;
    use novarocks_execution_types::TaskFailurePhase;
    use novarocks_failure_types::FailureProjection;
    let owner = DeferredOwner::new();
    let state = Arc::new(RuntimeErrorState::for_task(Arc::new(
        owner.view(TaskFailurePhase::Execution),
    )));
    let fixture = Fixture::with_error(state.clone());
    let transport = fixture.transport();
    let failure = crate::runtime::task::io::TaskIoError::new(
        crate::runtime::task::io::TaskIoOperation::ExchangeTransmit,
        crate::runtime::task::io::TaskIoErrorKind::Unavailable,
        "actual receiver transport failure",
    )
    .failure_fact();
    transport.fail_delivery(failure);
    let mut sink = make_test_operator(&fixture);
    sink.error_state = Some(state.clone());
    sink.transmitter = transport;
    gate_destinations(&mut sink, vec![make_test_destination(&fixture)]);
    prepare_test_operator(&fixture, &mut sink);
    open_edges(&sink, &[edge_id(1)]);
    push_batch(&mut sink, &fixture, typed_int64_chunk(3));
    advance(&mut sink, &fixture);
    sink.end_of_stream_sent.store(true, Ordering::Release);
    sink.finishing.store(true, Ordering::Release);
    assert!(sink.send_group.is_idle());
    assert!(owner.accepted().is_none());
    assert!(state.error().is_none());
    let original = sink
        .send_group
        .failure()
        .expect("actual transport refusal survives deferred acceptance");
    assert_eq!(original.failure_fact(), failure);
    assert!(sink.current_error().unwrap().same_occurrence(&original));
    assert!(!sink.maybe_mark_finished());
    owner.advance_all();
    assert!(state.error().unwrap().same_occurrence(&original));
    assert!(!sink.maybe_mark_finished());
}

#[test]
fn required_withdrawal_cannot_skip_parked_payload_or_end_even_after_earlier_poll() {
    let fixture = Fixture::new();
    for pending in [false, true] {
        let mut sink = make_test_operator(&fixture);
        sink.input.delivery = novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain;
        let destination = TaskDestination::new(
            fixture.destination_task(1),
            RuntimeEndpoint::new("127.0.0.1", 9030).unwrap(),
            0,
            1,
        )
        .unwrap();
        gate_destinations(&mut sink, vec![destination]);
        prepare_test_operator(&fixture, &mut sink);
        let gates = sink.edge_gates.as_ref().unwrap().clone();
        if pending {
            push_batch(&mut sink, &fixture, typed_int64_chunk(3));
            advance(&mut sink, &fixture);
            assert_eq!(sink.held.len(), 1);
        }
        let gate = gates
            .gate_for_destination(ExchangeDestinationKey::new(
                fixture.destination_task(1),
                sink.input.dest_node_id,
            ))
            .unwrap();
        gate.close_for_normal_cancellation();
        assert!(SinkKernel::finish_for_test(&mut sink, &fixture.state()).is_err());
        assert!(!sink.end_of_stream_sent.load(Ordering::Acquire));
        if pending {
            assert_eq!(sink.held.len(), 1);
        }
    }
}

#[path = "worker_stack_tests.rs"]
mod worker_stack_tests;

#[path = "output_group_tests.rs"]
mod output_group_tests;

#[test]
fn broadcast_output_counts_the_original_batch_once() {
    use crate::runtime::task_control::test_support::Owner;
    use novarocks_execution_types::TaskFailurePhase;
    let owner = Owner::new_measured();
    let control = Arc::new(owner.view(TaskFailurePhase::Execution));
    let fixture = Fixture::with_error(Arc::new(RuntimeErrorState::for_task(control.clone())));
    let mut op = make_test_operator(&fixture);
    gate_destinations(
        &mut op,
        vec![
            destination_with_task_id(&fixture, 21),
            destination_with_task_id(&fixture, 22),
            destination_with_task_id(&fixture, 23),
        ],
    );
    prepare_test_operator(&fixture, &mut op);
    let output = || {
        let counters = control.execution_measurements().unwrap().snapshot();
        (counters.output_rows, counters.output_bytes)
    };
    push_batch(&mut op, &fixture, typed_int64_chunk(5));
    assert_eq!(output(), (Some(5), Some(40)));
    open_edges(&op, &[edge_id(1), edge_id(2), edge_id(3)]);
    advance(&mut op, &fixture);
    assert_eq!(output(), (Some(5), Some(40)), "sending adds nothing");
}
