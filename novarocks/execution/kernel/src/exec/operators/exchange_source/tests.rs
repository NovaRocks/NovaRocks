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
use super::test_support::runtime_with_transport_timeout;
use crate::exec::chunk::Chunk;
use novarocks_cluster_types::UniqueId;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Array, Int32Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use super::*;
use crate::exec::pipeline::binding::ExchangeBinding;
use crate::exec::pipeline::driver::Driver;
use crate::exec::pipeline::global_driver_executor::{
    DriverGroupCompletion, DriverRunner, GlobalDriverExecutor,
};
use crate::exec::pipeline::operator::Operator;
use crate::exec::pipeline::task_context::TaskContext;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::io::ExchangeReceiverPort;
use crate::runtime::task::io::exchange::test_support::Fixture;
use novarocks_execution_types::ExchangeInputOrder;
use novarocks_local_program::SlotId;

fn int32_chunk(values: Vec<i32>) -> Chunk {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let array = Arc::new(Int32Array::from(values)) as arrow::array::ArrayRef;
    let batch = RecordBatch::try_new(schema, vec![array]).expect("test batch");
    crate::exec::chunk::typed_fixture::chunk(
        batch,
        &[SlotId::new(1)],
        &[novarocks_scalar_types::FunctionValueType::new(
            DataType::Int32,
            false,
        )],
    )
}

fn int32_wire_layout() -> novarocks_local_program::StaticLayout {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    crate::exec::chunk::typed_fixture::layout(
        schema,
        &[SlotId::new(1)],
        &[novarocks_scalar_types::FunctionValueType::new(
            DataType::Int32,
            false,
        )],
    )
}

fn register_int32_receiver(binding: &ExchangeBinding, fixture: &Fixture, sources: &[UniqueId]) {
    register_int32_receiver_with_order(binding, fixture, sources, ExchangeInputOrder::Unordered)
}

fn register_int32_receiver_with_order(
    binding: &ExchangeBinding,
    fixture: &Fixture,
    sources: &[UniqueId],
    order: ExchangeInputOrder,
) {
    let key = binding.key;
    let layout = int32_wire_layout();
    let creation_factory = fixture.creation(fixture.instance(key.task));
    let expected_chunk_schema = creation_factory
        .create_compiled_chunk_schema(&layout)
        .unwrap();
    binding
        .receiver_port
        .register(crate::runtime::task::io::ExchangeReceiverRegistration {
            key,
            expected_senders: binding.expected_senders,
            wire_chunk_schema: expected_chunk_schema.clone(),
            expected_chunk_schema,
            column_binding: exchange::ExchangeColumnBinding::Positional,
            creation_factory,
        })
        .expect("register typed receiver");
    let streams = sources
        .iter()
        .enumerate()
        .map(|(ordinal, source)| {
            fixture.stream(
                *source,
                fixture.instance(key.task),
                key.node_id,
                ordinal as u32,
            )
        })
        .collect();
    fixture
        .runtime
        .exchange_registry()
        .bind_unit_receiver_with_order(
            binding.key,
            streams,
            fixture
                .state(fixture.instance(key.task))
                .error_state()
                .clone(),
            novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES as u64,
            None,
            order,
        )
        .unwrap();
}

fn int32_values(chunk: &Chunk) -> Vec<i32> {
    let array = chunk
        .column_by_slot_id(SlotId::new(1))
        .expect("slot column");
    let ints = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("int32 array");
    (0..ints.len()).map(|row| ints.value(row)).collect()
}

fn deliver_fixture_unit(
    fixture: &Fixture,
    binding: &ExchangeBinding,
    source: UniqueId,
    ordinal: u32,
    chunk: Option<Chunk>,
    end: bool,
) -> u64 {
    deliver_fixture_item(fixture, binding, source, ordinal, (1, 0), chunk, end)
}

fn deliver_fixture_item(
    fixture: &Fixture,
    binding: &ExchangeBinding,
    source: UniqueId,
    ordinal: u32,
    position: (u64, u64),
    chunk: Option<Chunk>,
    end: bool,
) -> u64 {
    use crate::runtime::task::io::exchange_unit::{
        ExchangeBacklog, ExchangeDemandEntry, ExchangeDemandOperation, ExchangeEnd,
        ExchangeUnitPayload, ExchangeUnitRange, ExchangeUnitReceiverFrame, ExchangeUnitSequence,
    };
    let key = binding.key;
    let stream = fixture.stream(source, fixture.instance(key.task), key.node_id, ordinal);
    let (sequence, start_offset) = position;
    let sequence = ExchangeUnitSequence::try_new(sequence).unwrap();
    let register = |operation| {
        binding
            .receiver_port
            .register_unit_demand(key, ExchangeDemandEntry { stream, operation })
            .unwrap()
    };
    if let Some(chunk) = chunk {
        let creation = fixture.creation(source);
        let schema = creation
            .create_compiled_chunk_schema(&int32_wire_layout())
            .unwrap();
        let recipe =
            exchange::online_unit::prepare_recipe(&schema, &[], creation.as_ref()).unwrap();
        let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(
            fixture.state(source).error_state(),
        );
        let payload =
            exchange::online_unit::encode(&recipe, &chunk, creation.as_ref(), &control).unwrap();
        let range = ExchangeUnitRange {
            sequence,
            start_offset,
            wire_bytes: payload.len() as u64,
        };
        let end_offset = range.end_offset().unwrap();
        let granted = register(ExchangeDemandOperation::Register(ExchangeBacklog {
            next_sequence: sequence,
            start_offset,
            pending_wire_bytes: range.wire_bytes,
            head_wire_bytes: range.wire_bytes,
            following_wire_lengths: vec![],
        }));
        assert!(granted.facts.credit_end_offset >= end_offset);
        binding
            .receiver_port
            .receive_unit(
                key,
                ExchangeUnitReceiverFrame {
                    stream,
                    sender_count: u32::try_from(binding.expected_senders).unwrap(),
                    units: vec![ExchangeUnitPayload {
                        range,
                        payload: bytes::Bytes::from(payload),
                    }],
                    terminal_end: end.then(|| ExchangeEnd {
                        sequence: sequence.checked_next().unwrap(),
                        end_offset,
                    }),
                    backlog: None,
                },
            )
            .unwrap();
        end_offset
    } else {
        assert!(end, "the empty fixture sends an explicit End");
        register(ExchangeDemandOperation::TerminalEnd(ExchangeEnd {
            sequence,
            end_offset: start_offset,
        }));
        start_offset
    }
}

struct CountingSink {
    rows: Arc<AtomicUsize>,
}
impl OperatorLifecycle for CountingSink {
    fn name(&self) -> &str {
        "COUNTING_SINK"
    }
}
impl crate::exec::pipeline::operator::InputEncodingPolicy for CountingSink {}
impl crate::exec::pipeline::shape::SinkKernel for CountingSink {
    fn consume(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        input: crate::exec::pipeline::input::PreparedInput,
    ) -> ExecutionResult<crate::exec::pipeline::shape::SinkStep> {
        let rows = input.into_uncovered_chunk()?.len();
        self.rows.fetch_add(rows, Ordering::AcqRel);
        Ok(crate::exec::pipeline::shape::SinkStep::new(
            crate::exec::pipeline::step::NextStep::NeedInput,
            rows as u64,
        ))
    }
}

fn source_candidate(source: &mut Box<dyn Operator>, state: &RuntimeState) -> StepResult {
    source_candidate_for_mode(source, state, false)
}

fn source_candidate_for_mode(
    source: &mut Box<dyn Operator>,
    state: &RuntimeState,
    drain: bool,
) -> StepResult {
    use crate::exec::pipeline::driver_step::{DriverStep, DriverTurn};
    let control = state.error_state();
    let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
    source
        .as_mut()
        .drive(
            &mut DriverStep::new(
                &control,
                &mut work,
                &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
            )
            .with_source_drain(drain),
        )
        .expect("source step")
}

fn source_step(source: &mut Box<dyn Operator>, state: &RuntimeState) -> StepResult {
    let mut step = source_candidate(source, state);
    if let Some(obligation) = step.exchange_handoff.take() {
        obligation
            .publish()
            .expect("fixture accepts the step output");
    }
    step
}
fn input_wait(source: &mut Box<dyn Operator>, state: &RuntimeState) -> WaitFact {
    let step = source_step(source, state);
    assert!(step.output.is_none());
    let NextStep::Wait(wait) = step.next else {
        panic!("an actual empty input poll must report its wait");
    };
    assert!(matches!(wait.reason, WaitReason::Input));
    assert!(
        wait.deadline.is_none(),
        "receive waits have no Source deadline"
    );
    wait
}

fn wait_until_parked(parked: &crate::exec::pipeline::driver::DriverScheduleState) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while !parked.is_in_blocked() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(
        parked.is_in_blocked(),
        "the real exchange driver did not park"
    );
}

fn assert_quiet_beyond_transport_deadline(
    fixture: &Fixture,
    state: &RuntimeState,
    completion: &DriverGroupCompletion,
    parked: &crate::exec::pipeline::driver::DriverScheduleState,
    observable: &Observable,
) {
    let generation = observable.generation();
    let transport_timeout = fixture.runtime.exchange_flow_limits().transport_timeout();
    std::thread::sleep(transport_timeout.saturating_mul(20));
    assert!(
        state.error().is_none(),
        "an idle receive is not a Task failure"
    );
    assert!(completion.conclusion().is_none());
    assert!(completion.stopped_fact().is_none());
    assert!(parked.is_in_blocked());
    assert_eq!(
        observable.generation(),
        generation,
        "time is not receiver progress"
    );
}

fn test_guard_failure(message: &str) -> crate::runtime::task::ExecutionFailure {
    novarocks_functions::KernelFailure::Internal(novarocks_functions::KernelDiagnostic::new(
        message,
    ))
    .into()
}

fn assert_input_consumed(fixture: &Fixture, binding: &ExchangeBinding, sources: &[UniqueId]) {
    let streams = sources
        .iter()
        .enumerate()
        .map(|(ordinal, source)| {
            fixture.stream(
                *source,
                fixture.instance(binding.key.task),
                binding.key.node_id,
                u32::try_from(ordinal).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let facts = binding
        .receiver_port
        .stream_close_facts(binding.key, &streams)
        .unwrap();
    assert_eq!(facts.len(), sources.len());
    assert!(facts.iter().all(|fact| matches!(
        fact.disposition,
        novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
    )));
}

struct WaitingPipeline {
    fixture: Arc<Fixture>,
    state: Arc<RuntimeState>,
    observable: Arc<Observable>,
    rows: Arc<AtomicUsize>,
    completion: Arc<DriverGroupCompletion>,
    fragment: Arc<TaskContext>,
    source: Box<dyn Operator>,
    binding: ExchangeBinding,
}

fn waiting_pipeline(fixture: Arc<Fixture>, key: exchange::ExchangeKey) -> WaitingPipeline {
    let binding = ExchangeBinding {
        key,
        expected_senders: 1,
        receiver_port: fixture.port.clone(),
    };
    register_int32_receiver(&binding, &fixture, &[UniqueId::new(92_000, 1)]);
    let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone());
    let state = fixture.state(fixture.instance(key.task));
    let (mut source, observable) = factory.create_source(0);
    source.prepare().expect("prepare exchange source");
    source
        .bind_runtime_state(&state)
        .expect("bind exchange source runtime");
    let rows = Arc::new(AtomicUsize::new(0));
    let completion = DriverGroupCompletion::new(1, state.error_state());
    let fragment = Arc::new(TaskContext::new(
        None,
        Arc::clone(&state),
        Some((
            fixture.instance(key.task).high(),
            fixture.instance(key.task).low(),
        )),
        None,
        None,
        None,
    ));
    WaitingPipeline {
        fixture,
        state,
        observable,
        rows,
        completion,
        fragment,
        source,
        binding,
    }
}

fn submit_waiting_pipeline(
    executor: &GlobalDriverExecutor,
    state: Arc<RuntimeState>,
    source: Box<dyn Operator>,
    rows: Arc<AtomicUsize>,
    completion: Arc<DriverGroupCompletion>,
    fragment: Arc<TaskContext>,
) -> Arc<crate::exec::pipeline::driver::DriverScheduleState> {
    let driver = Driver::new(
        0,
        vec![
            source,
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                CountingSink { rows },
            )),
        ],
        None,
        Vec::new(),
        state,
        fragment.task_key(),
    );
    let parked = driver.schedule_state();
    let task = DriverRunner::new(driver, completion, fragment, Duration::from_millis(5));
    executor.submit(vec![task]);
    parked
}

#[test]
fn no_first_packet_wait_outlives_transport_deadline_and_real_data_wakes_the_pipeline() {
    let fixture = Fixture::with_runtime(runtime_with_transport_timeout(Duration::from_millis(10)));
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_001, 92_002)),
        node_id: 92_003,
    };
    let WaitingPipeline {
        fixture,
        state,
        observable,
        rows,
        completion,
        fragment,
        mut source,
        binding,
    } = waiting_pipeline(fixture, key);
    let wait = input_wait(&mut source, &state);
    assert!(Arc::ptr_eq(&wait.observable, &observable));
    let executor = GlobalDriverExecutor::new(1);
    let parked = submit_waiting_pipeline(
        &executor,
        state.clone(),
        source,
        rows.clone(),
        completion.clone(),
        fragment,
    );
    wait_until_parked(&parked);
    assert_quiet_beyond_transport_deadline(&fixture, &state, &completion, &parked, &observable);
    let before_data = observable.generation();
    deliver_fixture_unit(
        &fixture,
        &binding,
        UniqueId::new(92_000, 1),
        0,
        Some(int32_chunk(vec![7])),
        true,
    );
    completion
        .wait_timeout(
            Duration::from_secs(2),
            test_guard_failure("real data and End did not finish the parked exchange driver"),
        )
        .unwrap();
    assert_eq!(rows.load(Ordering::Acquire), 1);
    assert!(
        observable.generation() > before_data,
        "real input must wake the parked driver"
    );
    assert!(completion.stopped_fact().unwrap().conclusion().is_ok());
    assert!(state.error().is_none());
    assert_input_consumed(&fixture, &binding, &[UniqueId::new(92_000, 1)]);
    binding.receiver_port.cancel_task(key.task);
}

#[test]
fn partial_data_stall_outlives_transport_deadline_and_real_end_rewakes_the_pipeline() {
    let fixture = Fixture::with_runtime(runtime_with_transport_timeout(Duration::from_millis(10)));
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_011, 92_012)),
        node_id: 92_013,
    };
    let WaitingPipeline {
        fixture,
        state,
        observable,
        rows,
        completion,
        fragment,
        mut source,
        binding,
    } = waiting_pipeline(fixture, key);
    input_wait(&mut source, &state);
    let executor = GlobalDriverExecutor::new(1);
    let parked = submit_waiting_pipeline(
        &executor,
        state.clone(),
        source,
        rows.clone(),
        completion.clone(),
        fragment,
    );
    wait_until_parked(&parked);
    let before_data = observable.generation();
    let end_offset = deliver_fixture_unit(
        &fixture,
        &binding,
        UniqueId::new(92_000, 1),
        0,
        Some(int32_chunk(vec![7])),
        false,
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    while rows.load(Ordering::Acquire) == 0 && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert_eq!(rows.load(Ordering::Acquire), 1);
    wait_until_parked(&parked);
    assert!(observable.generation() > before_data);
    assert_quiet_beyond_transport_deadline(&fixture, &state, &completion, &parked, &observable);
    let before_end = observable.generation();
    deliver_fixture_item(
        &fixture,
        &binding,
        UniqueId::new(92_000, 1),
        0,
        (2, end_offset),
        None,
        true,
    );
    completion
        .wait_timeout(
            Duration::from_secs(2),
            test_guard_failure("real End did not finish the partial-data exchange driver"),
        )
        .unwrap();
    assert_eq!(rows.load(Ordering::Acquire), 1);
    assert!(
        observable.generation() > before_end,
        "real End must wake the same parked driver"
    );
    assert!(completion.stopped_fact().unwrap().conclusion().is_ok());
    assert!(state.error().is_none());
    assert_input_consumed(&fixture, &binding, &[UniqueId::new(92_000, 1)]);
    binding.receiver_port.cancel_task(key.task);
}

#[test]
fn sibling_chunk_consumption_preserves_every_driver_receiver_wake_without_deadlines() {
    let fixture = Fixture::with_runtime(runtime_with_transport_timeout(Duration::from_millis(10)));
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_021, 92_022)),
        node_id: 92_023,
    };
    let binding = ExchangeBinding {
        key,
        expected_senders: 1,
        receiver_port: fixture.port.clone(),
    };
    let sources = [UniqueId::new(92_020, 1)];
    register_int32_receiver(&binding, &fixture, &sources);
    let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone());
    let (mut first, first_signal) = factory.create_source(0);
    let (mut second, second_signal) = factory.create_source(1);
    first.prepare().unwrap();
    second.prepare().unwrap();
    let state = fixture.state(fixture.instance(key.task));
    first.bind_runtime_state(&state).unwrap();
    second.bind_runtime_state(&state).unwrap();
    let first_wait = input_wait(&mut first, &state);
    let second_wait = input_wait(&mut second, &state);
    assert!(Arc::ptr_eq(&first_wait.observable, &first_signal));
    assert!(Arc::ptr_eq(&second_wait.observable, &second_signal));
    let first_before = first_signal.generation();
    let second_before = second_signal.generation();
    let end_offset = deliver_fixture_unit(
        &fixture,
        &binding,
        sources[0],
        0,
        Some(int32_chunk(vec![11])),
        false,
    );
    let output = source_step(&mut first, &state)
        .output
        .expect("first source chunk");
    assert_eq!(int32_values(&output), vec![11]);
    assert!(first_signal.generation() > first_before);
    assert!(
        second_signal.generation() > second_before,
        "a sibling consuming the chunk cannot swallow another driver's wake"
    );
    let after_packet = input_wait(&mut second, &state);
    assert!(Arc::ptr_eq(&after_packet.observable, &second_signal));
    assert!(after_packet.observed_generation > second_wait.observed_generation);
    let first_after = first_signal.generation();
    let second_after = second_signal.generation();
    std::thread::sleep(
        fixture
            .runtime
            .exchange_flow_limits()
            .transport_timeout()
            .saturating_mul(20),
    );
    input_wait(&mut first, &state);
    input_wait(&mut second, &state);
    assert_eq!(first_signal.generation(), first_after);
    assert_eq!(second_signal.generation(), second_after);
    assert!(state.error().is_none());
    deliver_fixture_item(
        &fixture,
        &binding,
        sources[0],
        0,
        (2, end_offset),
        None,
        true,
    );
    assert!(first_signal.generation() > first_after);
    assert!(second_signal.generation() > second_after);
    assert!(matches!(
        source_step(&mut first, &state).next,
        NextStep::Finished
    ));
    assert!(matches!(
        source_step(&mut second, &state).next,
        NextStep::Finished
    ));
    assert_input_consumed(&fixture, &binding, &sources);
    binding.receiver_port.cancel_task(key.task);
}

#[test]
fn original_task_failure_wakes_a_parked_source_without_input_or_idle_deadline() {
    let fixture = Fixture::with_runtime(runtime_with_transport_timeout(Duration::from_millis(10)));
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_041, 92_042)),
        node_id: 92_043,
    };
    let WaitingPipeline {
        fixture,
        state,
        observable: _,
        rows,
        completion,
        fragment,
        mut source,
        binding,
    } = waiting_pipeline(fixture, key);
    input_wait(&mut source, &state);
    let executor = GlobalDriverExecutor::new(1);
    let parked = submit_waiting_pipeline(
        &executor,
        state.clone(),
        source,
        rows.clone(),
        completion.clone(),
        fragment,
    );
    wait_until_parked(&parked);
    let original =
        test_guard_failure("original Task failure while the exchange input is still pending");
    state.error_state().set_error(original.clone());
    let failure = completion
        .wait_timeout(
            Duration::from_secs(2),
            test_guard_failure("original Task failure did not wake the parked exchange driver"),
        )
        .unwrap_err();
    assert!(failure.same_occurrence(&original));
    assert!(state.error().unwrap().same_occurrence(&original));
    assert!(
        completion
            .stopped_fact()
            .unwrap()
            .conclusion()
            .unwrap_err()
            .same_occurrence(&original)
    );
    assert_eq!(rows.load(Ordering::Acquire), 0);
    assert!(
        binding
            .receiver_port
            .stream_close_facts(
                key,
                &[fixture.stream(
                    UniqueId::new(92_000, 1),
                    fixture.instance(key.task),
                    key.node_id,
                    0
                )]
            )
            .unwrap()
            .iter()
            .all(|fact| !matches!(
                fact.disposition,
                novarocks_execution_types::ExchangeCloseDisposition::Consumed { .. }
            ))
    );
    binding.receiver_port.cancel_task(key.task);
}

#[test]
fn every_parked_driver_observes_the_shared_three_sender_eos() {
    let fixture = Fixture::new();
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_031, 92_032)),
        node_id: 92_033,
    };
    let sources = [
        UniqueId::new(92_030, 1),
        UniqueId::new(92_030, 2),
        UniqueId::new(92_030, 3),
    ];
    let binding = ExchangeBinding {
        key,
        expected_senders: 3,
        receiver_port: fixture.port.clone(),
    };
    register_int32_receiver(&binding, &fixture, &sources);
    let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone());
    let state = fixture.state(fixture.instance(key.task));
    let fragment = Arc::new(TaskContext::new(
        None,
        Arc::clone(&state),
        Some((
            fixture.instance(key.task).high(),
            fixture.instance(key.task).low(),
        )),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(5, state.error_state());
    let rows = Arc::new(AtomicUsize::new(0));
    let mut parked = Vec::new();
    let mut tasks = Vec::new();
    for driver_id in 0..5 {
        let (mut source, _) = factory.create_source(driver_id);
        source.prepare().expect("prepare exchange source");
        source
            .bind_runtime_state(&state)
            .expect("bind exchange source runtime");
        input_wait(&mut source, &state);
        let driver = Driver::new(
            driver_id,
            vec![
                source,
                Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                    CountingSink {
                        rows: Arc::clone(&rows),
                    },
                )),
            ],
            None,
            Vec::new(),
            Arc::clone(&state),
            fragment.task_key(),
        );
        parked.push(driver.schedule_state());
        tasks.push(DriverRunner::new(
            driver,
            Arc::clone(&completion),
            Arc::clone(&fragment),
            Duration::from_millis(5),
        ));
    }

    let executor = GlobalDriverExecutor::new(2);
    executor.submit(tasks);
    let park_deadline = Instant::now() + Duration::from_secs(1);
    while parked.iter().any(|state| !state.is_in_blocked()) && Instant::now() < park_deadline {
        std::thread::yield_now();
    }
    assert!(
        parked.iter().all(|state| state.is_in_blocked()),
        "every high-DOP exchange driver must be parked before EOS"
    );

    for (ordinal, source) in sources.into_iter().enumerate() {
        deliver_fixture_unit(
            &fixture,
            &binding,
            source,
            u32::try_from(ordinal).unwrap(),
            None,
            true,
        );
    }

    completion
        .wait_timeout(
            Duration::from_secs(1),
            novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new(
                    "shared exchange EOS did not finish every parked driver",
                ),
            )
            .into(),
        )
        .expect("all exchange drivers finish after the third sender EOS");
    assert_eq!(rows.load(Ordering::Acquire), 0);
    assert_input_consumed(&fixture, &binding, &sources);
    binding.receiver_port.cancel_task(key.task);
}

#[test]
fn compiled_factory_leaves_receiver_registration_to_the_fragment_resource_lease() {
    // Receiver registration is acquired exactly once by LocalTaskResources during
    // prepare. The factory only consumes that registration through its binding.
    let fixture = Fixture::new();
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(77_001, 88_002)),
        node_id: 5,
    };
    let binding = ExchangeBinding {
        key,
        expected_senders: 4,
        receiver_port: fixture.port.clone(),
    };
    let factory = ExchangeOperatorFactory::new_compiled(5, binding);
    assert!(
        binding_receiver_port(&factory).snapshot(key).is_none(),
        "factory must not create a second exchange receiver registration"
    );
}

fn binding_receiver_port(factory: &ExchangeOperatorFactory) -> &Arc<dyn ExchangeReceiverPort> {
    &factory.binding.receiver_port
}

#[test]
fn exchange_source_coalesces_ready_units_and_flushes_before_waiting_for_input() {
    for ready_together in [false, true] {
        let fixture =
            Fixture::with_runtime(runtime_with_transport_timeout(Duration::from_millis(10)));
        let key = exchange::ExchangeKey {
            task: fixture.task(UniqueId::new(92_171, i64::from(ready_together))),
            node_id: 33,
        };
        let binding = ExchangeBinding {
            key,
            expected_senders: 1,
            receiver_port: fixture.port.clone(),
        };
        let source_task_key = UniqueId::new(92_170, 1);
        register_int32_receiver(&binding, &fixture, &[source_task_key]);
        let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone());
        let (mut source, _) = factory.create_source(0);
        let state = fixture.state(fixture.instance(key.task));
        source.prepare().unwrap();
        source.bind_runtime_state(&state).unwrap();
        let send = |position, row| {
            deliver_fixture_item(
                &fixture,
                &binding,
                source_task_key,
                0,
                position,
                Some(int32_chunk(vec![row])),
                false,
            )
        };

        let first_end = send((1, 0), 10);
        let second_end = if ready_together {
            let end_offset = send((2, first_end), 20);
            assert_eq!(
                int32_values(&source_step(&mut source, &state).output.unwrap()),
                vec![10, 20]
            );
            end_offset
        } else {
            assert_eq!(
                int32_values(&source_step(&mut source, &state).output.unwrap()),
                vec![10]
            );
            input_wait(&mut source, &state);
            let end_offset = send((2, first_end), 20);
            assert_eq!(
                int32_values(&source_step(&mut source, &state).output.unwrap()),
                vec![20]
            );
            end_offset
        };

        deliver_fixture_item(
            &fixture,
            &binding,
            source_task_key,
            0,
            (3, second_end),
            None,
            true,
        );
        assert!(matches!(
            source_step(&mut source, &state).next,
            NextStep::Finished
        ));
        assert_input_consumed(&fixture, &binding, &[source_task_key]);
        binding.receiver_port.cancel(key);
    }
}

#[test]
fn exchange_source_keeps_a_partial_prefix_across_one_row_work_pages() {
    use crate::exec::pipeline::driver_step::{DriverStep, DriverTurn, WorkPages};
    use std::num::{NonZeroU32, NonZeroU64};

    let fixture = Fixture::new();
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_172, 1)),
        node_id: 33,
    };
    let binding = ExchangeBinding {
        key,
        expected_senders: 1,
        receiver_port: fixture.port.clone(),
    };
    let sender = UniqueId::new(92_170, 1);
    register_int32_receiver_with_order(
        &binding,
        &fixture,
        &[sender],
        ExchangeInputOrder::OrderedPerStream,
    );
    let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone());
    let (mut source, _) = factory.create_source(0);
    let state = fixture.state(fixture.instance(key.task));
    source.prepare().unwrap();
    source.bind_runtime_state(&state).unwrap();
    let mut offset = 0;
    for (sequence, rows) in [(1, vec![10]), (2, vec![20]), (3, vec![])] {
        offset = deliver_fixture_item(
            &fixture,
            &binding,
            sender,
            0,
            (sequence, offset),
            Some(int32_chunk(rows)),
            false,
        );
    }
    deliver_fixture_item(&fixture, &binding, sender, 0, (4, offset), None, true);

    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::MIN,
        ..ENGINE_OUTPUT_POLICY
    });
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    let control = state.error_state();
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut drive = || {
        let mut ctx = DriverStep::new(&control, &mut turn, &mut conversions);
        let step = source.drive(&mut ctx).unwrap();
        assert!(ctx.step_work().visits() <= 1);
        step
    };
    for _ in 0..2 {
        let step = drive();
        assert!(matches!(step.next, NextStep::Runnable));
        assert!(step.output.is_none());
        assert!(step.exchange_handoff.is_none());
    }
    let mut prefix = drive();
    assert_eq!(int32_values(prefix.output.as_ref().unwrap()), vec![10, 20]);
    prefix.exchange_handoff.take().unwrap().publish().unwrap();
    let mut zero = drive();
    assert!(matches!(zero.next, NextStep::Runnable));
    assert!(zero.output.is_none());
    zero.exchange_handoff.take().unwrap().publish().unwrap();
    assert!(matches!(drive().next, NextStep::Finished));
    assert_input_consumed(&fixture, &binding, &[sender]);
    binding.receiver_port.cancel(key);
}

#[test]
fn actual_driver_keeps_partial_exchange_units_across_zero_slice_requeues() {
    use crate::exec::{
        operators::family_fixture::delivery::{DeliveryBuffer, RecordingSink},
        pipeline::{
            OperatorInstance,
            driver::{DriverBindings, DriverState},
            driver_step::WorkPages,
        },
    };
    use crate::runtime::task::io::NoopTaskEventSink;
    use std::num::NonZeroU32;

    let fixture = Fixture::new();
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_173, 1)),
        node_id: 33,
    };
    let receiver = key;
    let binding = ExchangeBinding {
        key,
        expected_senders: 1,
        receiver_port: fixture.port.clone(),
    };
    let sender = UniqueId::new(92_173, 2);
    register_int32_receiver_with_order(
        &binding,
        &fixture,
        &[sender],
        ExchangeInputOrder::OrderedPerStream,
    );
    let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone())
        .with_output_policy(ScanOutputPolicy {
            max_rows: NonZeroU32::new(4).unwrap(),
            ..ENGINE_OUTPUT_POLICY
        });
    let (source, _) = factory.create_source(0);
    let output = DeliveryBuffer::default();
    let sink = RecordingSink::new(output.clone()).create(1, 0);
    let state = fixture.state(fixture.instance(receiver.task));
    let operators = [source, sink]
        .into_iter()
        .enumerate()
        .map(|(ordinal, mut operator)| {
            operator.prepare().unwrap();
            operator.bind_runtime_state(&state).unwrap();
            OperatorInstance::new(ordinal, operator, state.error_state())
        })
        .collect();
    let pages = WorkPages::new(ScanOutputPolicy {
        max_rows: NonZeroU32::MIN,
        ..ENGINE_OUTPUT_POLICY
    });
    let bindings = DriverBindings::new(Arc::new(NoopTaskEventSink)).with_work_pages(pages);
    let mut driver = Driver::from_prepared(0, operators, None, Vec::new(), state, None, bindings);

    let mut offset = 0;
    for (sequence, rows) in [(1, vec![10]), (2, vec![20]), (3, vec![])] {
        offset = deliver_fixture_item(
            &fixture,
            &binding,
            sender,
            0,
            (sequence, offset),
            Some(int32_chunk(rows)),
            false,
        );
    }
    deliver_fixture_item(&fixture, &binding, sender, 0, (4, offset), None, true);
    assert_eq!(
        binding
            .receiver_port
            .snapshot(receiver)
            .unwrap()
            .queued_units,
        3
    );

    // The first two slices claim data Units. The third claims the zero-row
    // boundary and puts the combined batch on the driver's edge for the next push.
    for queued_units in [2, 1, 0] {
        assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
        assert_eq!(
            binding
                .receiver_port
                .snapshot(receiver)
                .unwrap()
                .queued_units,
            queued_units
        );
        assert!(output.take_chunks().is_empty());
        assert_eq!(output.eof_count(), 0);
    }

    // The edge push admits the raw batch. The sink prepares and consumes it
    // on its own step in the following slice.
    assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
    assert!(output.take_chunks().is_empty());
    assert_eq!(output.eof_count(), 0);

    assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
    let batches = output.take_chunks();
    assert_eq!(
        batches.iter().map(int32_values).collect::<Vec<_>>(),
        [vec![10, 20]]
    );
    assert_eq!(output.eof_count(), 0);

    let mut final_state = DriverState::Ready;
    for _ in 0..8 {
        final_state = driver.process(Duration::ZERO);
        assert!(output.take_chunks().is_empty());
        if final_state != DriverState::Ready {
            break;
        }
    }
    assert_eq!(final_state, DriverState::Finished);
    assert_eq!(output.eof_count(), 1);
    let stream = fixture.stream(sender, fixture.instance(receiver.task), receiver.node_id, 0);
    let facts = binding
        .receiver_port
        .stream_close_facts(receiver, &[stream])
        .unwrap();
    assert_eq!(
        facts,
        [novarocks_execution_types::ExchangeStreamClose {
            stream,
            disposition: novarocks_execution_types::ExchangeCloseDisposition::Consumed {
                final_sequence: ExchangeUnitSequence::try_new(4).unwrap(),
            },
        }]
    );
    binding.receiver_port.cancel(receiver);
}

#[test]
fn ordered_exchange_source_holds_zero_row_successor_until_publication() {
    let fixture = Fixture::with_runtime(runtime_with_transport_timeout(Duration::from_millis(10)));
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_181, 92_182)),
        node_id: 34,
    };
    let binding = ExchangeBinding {
        key,
        expected_senders: 2,
        receiver_port: fixture.port.clone(),
    };
    let sources = [UniqueId::new(92_180, 1), UniqueId::new(92_180, 2)];
    register_int32_receiver_with_order(
        &binding,
        &fixture,
        &sources,
        ExchangeInputOrder::OrderedPerStream,
    );
    let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone())
        .with_output_policy(ScanOutputPolicy {
            max_rows: std::num::NonZeroU32::MIN,
            ..ENGINE_OUTPUT_POLICY
        });
    let (mut first, _) = factory.create_source(0);
    let (mut second, _) = factory.create_source(1);
    let state = fixture.state(fixture.instance(key.task));
    for source in [&mut first, &mut second] {
        source.prepare().unwrap();
        source.bind_runtime_state(&state).unwrap();
    }

    let first_end = deliver_fixture_item(
        &fixture,
        &binding,
        sources[0],
        0,
        (1, 0),
        Some(int32_chunk(vec![1, 2])),
        false,
    );
    assert!(matches!(
        first.source_drain().unwrap(),
        Some(SourceDrain::Intake)
    ));
    // Intake is skipped while the driver drains. Once normal driving
    // resumes, the source can take the first Unit without another packet.
    let mut first_candidate = source_candidate(&mut first, &state);
    assert_eq!(
        int32_values(first_candidate.output.as_ref().unwrap()),
        vec![1]
    );

    let second_end = deliver_fixture_item(
        &fixture,
        &binding,
        sources[0],
        0,
        (2, first_end),
        Some(int32_chunk(vec![])),
        false,
    );
    deliver_fixture_item(
        &fixture,
        &binding,
        sources[1],
        1,
        (1, 0),
        Some(int32_chunk(vec![3])),
        true,
    );
    deliver_fixture_item(
        &fixture,
        &binding,
        sources[0],
        0,
        (3, second_end),
        None,
        true,
    );
    assert_eq!(
        int32_values(&source_step(&mut second, &state).output.unwrap()),
        vec![3]
    );
    input_wait(&mut second, &state);
    first_candidate
        .exchange_handoff
        .take()
        .unwrap()
        .publish()
        .unwrap();

    assert!(matches!(
        first.source_drain().unwrap(),
        Some(SourceDrain::Ready)
    ));
    let mut final_rows = source_candidate_for_mode(&mut first, &state, true);
    assert_eq!(int32_values(final_rows.output.as_ref().unwrap()), vec![2]);
    input_wait(&mut second, &state);
    final_rows
        .exchange_handoff
        .take()
        .unwrap()
        .publish()
        .unwrap();
    let zero = source_step(&mut second, &state);
    assert!(zero.output.is_none() && matches!(zero.next, NextStep::Runnable));
    assert!(matches!(
        first.source_drain().unwrap(),
        Some(SourceDrain::Settle)
    ));
    assert!(matches!(
        source_candidate_for_mode(&mut first, &state, true).next,
        NextStep::Finished
    ));
    assert_input_consumed(&fixture, &binding, &sources);
    binding.receiver_port.cancel(key);
}

#[test]
fn unordered_exchange_source_publishes_a_successor_while_earlier_rows_are_held() {
    let fixture = Fixture::new();
    let key = exchange::ExchangeKey {
        task: fixture.task(UniqueId::new(92_181, 92_183)),
        node_id: 34,
    };
    let binding = ExchangeBinding {
        key,
        expected_senders: 1,
        receiver_port: fixture.port.clone(),
    };
    let sender = UniqueId::new(92_184, 1);
    register_int32_receiver(&binding, &fixture, &[sender]);
    let factory = ExchangeOperatorFactory::new_compiled(key.node_id, binding.clone())
        .with_output_policy(ScanOutputPolicy {
            max_rows: std::num::NonZeroU32::MIN,
            ..ENGINE_OUTPUT_POLICY
        });
    let (mut first, _) = factory.create_source(0);
    let (mut second, _) = factory.create_source(1);
    let state = fixture.state(fixture.instance(key.task));
    for source in [&mut first, &mut second] {
        source.prepare().unwrap();
        source.bind_runtime_state(&state).unwrap();
    }

    let first_end = deliver_fixture_unit(
        &fixture,
        &binding,
        sender,
        0,
        Some(int32_chunk(vec![1, 2])),
        false,
    );
    assert_eq!(
        int32_values(&source_step(&mut first, &state).output.unwrap()),
        vec![1]
    );
    let second_end = deliver_fixture_item(
        &fixture,
        &binding,
        sender,
        0,
        (2, first_end),
        Some(int32_chunk(vec![])),
        false,
    );
    let mut zero = source_candidate(&mut second, &state);
    assert!(zero.output.is_none() && matches!(zero.next, NextStep::Runnable));
    zero.exchange_handoff.take().unwrap().publish().unwrap();
    input_wait(&mut second, &state);

    deliver_fixture_item(
        &fixture,
        &binding,
        sender,
        0,
        (3, second_end),
        Some(int32_chunk(vec![3])),
        true,
    );
    assert!(matches!(
        second.source_drain().unwrap(),
        Some(SourceDrain::Intake)
    ));
    assert_eq!(
        int32_values(&source_step(&mut second, &state).output.unwrap()),
        vec![3]
    );
    input_wait(&mut second, &state);

    let mut final_rows = source_candidate(&mut first, &state);
    assert_eq!(int32_values(final_rows.output.as_ref().unwrap()), vec![2]);
    input_wait(&mut second, &state);
    final_rows
        .exchange_handoff
        .take()
        .unwrap()
        .publish()
        .unwrap();
    assert!(matches!(
        source_step(&mut second, &state).next,
        NextStep::Finished
    ));
    assert_input_consumed(&fixture, &binding, &[sender]);
    binding.receiver_port.cancel(key);
}

impl ExchangeOperatorFactory {
    /// Two real streams. One ends with its second unit, the other sends only End.
    pub(crate) fn multicast_input() -> (Self, Arc<RuntimeState>, impl FnOnce()) {
        let fixture = Fixture::new();
        let key = exchange::ExchangeKey {
            task: fixture.task(UniqueId::new(92_172, 1)),
            node_id: 33,
        };
        let binding = ExchangeBinding {
            key,
            expected_senders: 2,
            receiver_port: fixture.port.clone(),
        };
        let sources = [UniqueId::new(92_171, 1), UniqueId::new(92_171, 2)];
        register_int32_receiver(&binding, &fixture, &sources);
        let offset = deliver_fixture_item(
            &fixture,
            &binding,
            sources[0],
            0,
            (1, 0),
            Some(int32_chunk(vec![5, 8])),
            false,
        );
        deliver_fixture_item(
            &fixture,
            &binding,
            sources[0],
            0,
            (2, offset),
            Some(int32_chunk(vec![13, 5])),
            true,
        );
        deliver_fixture_unit(&fixture, &binding, sources[1], 1, None, true);
        (
            Self::new_compiled(key.node_id, binding.clone()),
            fixture.state(fixture.instance(key.task)),
            move || assert_input_consumed(&fixture, &binding, &sources),
        )
    }
}
