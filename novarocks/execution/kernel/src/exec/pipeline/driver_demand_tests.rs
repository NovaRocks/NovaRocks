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

//! Driver-owned edge custody and normal demand withdrawal. The production
//! Limit and common receiving shape consume literal rows. A source's real
//! asynchronous exit remains independently pending, including after its last
//! demanded output drains. These fixtures use no external services or controls.

use super::*;
use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
use crate::exec::operators::LimitProcessorFactory;
use crate::exec::pipeline::input::PreparedInput;
use crate::exec::pipeline::operator::{
    ConstructionFailure, ExitFailure, ExitObservation, InputEncodingPolicy, OperatorLifecycle,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::shape::{
    ControlStep, SinkKernel, SinkStep, Source, SourceKernel, Transform,
};
use crate::exec::pipeline::step::{StepResult, WaitReason};
use crate::runtime::profile::{OperatorProfiles, RuntimeProfile};
use arrow::array::{Array, ArrayRef, DictionaryArray, Int32Array};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_local_program::SlotId;
use novarocks_scalar_types::{
    TypedValueBinding, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

fn integer(value: i32) -> (Chunk, Weak<dyn Array>) {
    let array = Arc::new(Int32Array::from(vec![value]));
    let storage = ValueTypeStorageLifetime::pure();
    let binding = TypedValueBinding::try_new(
        ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int32), false, storage.clone()).unwrap(),
        ValueLayout::try_new(&DataType::Int32, storage.clone()).unwrap(),
    )
    .unwrap();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(Field::new("value", DataType::Int32, false)),
        binding,
        None,
        storage.clone(),
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage).unwrap());
    let chunk = Chunk::try_new_typed_with_columns_observed::<ConstructionFailure, _>(
        schema,
        vec![array as ArrayRef],
        1,
        |_| Ok(()),
    )
    .unwrap();
    let weak = Arc::downgrade(&chunk.columns()[0]);
    (chunk, weak)
}

fn encoded() -> (Chunk, Weak<dyn Array>) {
    let array = Arc::new(
        [Some("undemanded")]
            .into_iter()
            .collect::<DictionaryArray<Int32Type>>(),
    );
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(1),
            Field::new("value", DataType::Utf8, true),
            None,
            None,
        )])
        .unwrap(),
    );
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        )])),
        vec![array as ArrayRef],
    )
    .unwrap();
    let chunk = Chunk::try_new_with_chunk_schema(batch, schema).unwrap();
    let weak = Arc::downgrade(&chunk.columns()[0]);
    (chunk, weak)
}

#[derive(Default)]
struct SourceOwner {
    polls: AtomicUsize,
    exits_started: AtomicUsize,
    cancels: AtomicUsize,
    exited: AtomicBool,
    event: Arc<Observable>,
}
struct Pages {
    chunks: VecDeque<Chunk>,
    owner: Arc<SourceOwner>,
    exit_failure: Option<ExecutionFailure>,
    wait_when_empty: bool,
    before_pull: Option<Box<dyn FnOnce() -> ExecutionResult<()> + Send>>,
}
impl Pages {
    fn new(owner: Arc<SourceOwner>, chunks: impl IntoIterator<Item = Chunk>) -> Self {
        Self {
            chunks: chunks.into_iter().collect(),
            owner,
            exit_failure: None,
            wait_when_empty: false,
            before_pull: None,
        }
    }
}
impl OperatorLifecycle for Pages {
    fn name(&self) -> &str {
        "DEMAND_SOURCE"
    }
    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.owner.exits_started.fetch_add(1, Ordering::AcqRel);
        self.chunks.clear();
        Ok(())
    }
    fn cancel(&mut self) {
        self.owner.cancels.fetch_add(1, Ordering::AcqRel);
        self.chunks.clear();
    }
    fn observe_exit(&mut self) -> ExitObservation {
        if !self.owner.exited.load(Ordering::Acquire) {
            ExitObservation::pending(FinishWatch::Notify(self.owner.event.clone()))
        } else if let Some(failure) = self.exit_failure.take() {
            ExitObservation::exited().with_failure(ExitFailure::Required(failure))
        } else {
            ExitObservation::exited()
        }
    }
}
impl SourceKernel for Pages {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.owner.event.clone())
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let admitted_pull = self.before_pull.take().map(|action| action());
        self.owner.polls.fetch_add(1, Ordering::AcqRel);
        if let Some(result) = admitted_pull {
            result?;
        }
        let output = self.chunks.pop_front();
        let next = if output.is_some() {
            NextStep::Runnable
        } else if self.wait_when_empty {
            NextStep::Wait(WaitFact {
                reason: WaitReason::Input,
                observable: self.owner.event.clone(),
                observed_generation: self.owner.event.generation(),
                deadline: None,
            })
        } else {
            NextStep::Finished
        };
        Ok(StepResult::new(output, next, 0))
    }
}

struct Collector {
    open: Arc<AtomicBool>,
    event: Arc<Observable>,
    values: Arc<Mutex<Vec<i32>>>,
    finishes: Arc<AtomicUsize>,
}
impl OperatorLifecycle for Collector {
    fn name(&self) -> &str {
        "DEMAND_COLLECTOR"
    }
}
impl InputEncodingPolicy for Collector {}
impl SinkKernel for Collector {
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        let observed_generation = self.event.generation();
        Ok((!self.open.load(Ordering::Acquire)).then(|| {
            AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: self.event.clone(),
                observed_generation,
                deadline: None,
            })
        }))
    }
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_uncovered_chunk()?;
        let column = chunk.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        self.values
            .lock()
            .unwrap()
            .extend(column.values().iter().copied());
        Ok(SinkStep::new(NextStep::NeedInput, chunk.len() as u64))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.finishes.fetch_add(1, Ordering::AcqRel);
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}

#[test]
fn limit_retires_undemanded_input_but_drains_its_last_output_before_eos_and_actual_exit() {
    for late_failure in [
        None,
        Some(ExecutionFailure::from(
            novarocks_functions::KernelFailure::ResourceExhausted,
        )),
    ] {
        let state = Arc::new(RuntimeState::default());
        let owner = Arc::new(SourceOwner::default());
        let (first, _) = integer(7);
        let (mut second, second_array) = encoded();
        assert!(
            second_array.upgrade().is_some(),
            "observe the returned raw carrier"
        );
        let raw_tracker = MemTracker::new_root("undemanded raw prefetch");
        second.transfer_to(&raw_tracker);
        assert!(raw_tracker.current() > 0);
        let mut pages = Pages::new(owner.clone(), [first, second]);
        pages.exit_failure = late_failure.clone();
        let source = Source::new(pages);
        let mut limit = LimitProcessorFactory::new(1, Some(1), 0).create(1, 0);
        let profiles = OperatorProfiles::new(RuntimeProfile::new("demand limit"));
        limit.set_profiles(profiles.clone());
        limit.set_construction_factory(crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            MemTracker::new_root("demand limit creator"), state.error_state(),
        ).unwrap());
        limit.prepare().unwrap();
        let open = Arc::new(AtomicBool::new(false));
        let event = Arc::new(Observable::new());
        let values = Arc::new(Mutex::new(Vec::new()));
        let finishes = Arc::new(AtomicUsize::new(0));
        let collector = Transform::hydrating(Collector {
            open: open.clone(),
            event: event.clone(),
            values: values.clone(),
            finishes: finishes.clone(),
        });
        let mut driver = PipelineDriver::new(
            1,
            vec![Box::new(source), limit, Box::new(collector)],
            None,
            vec![],
            state,
            None,
        );
        assert_eq!(
            driver.process(Duration::from_secs(1)),
            DriverState::Blocked(BlockedReason::OutputFull)
        );
        assert!(
            second_array.upgrade().is_none(),
            "normal withdrawal releases undemanded original input"
        );
        assert_eq!(raw_tracker.current(), 0);
        assert_eq!(
            profiles.unique.counter_value("DictHydratedColumns"),
            Some(0)
        );
        assert!(
            driver.edge_chunks[1].is_some(),
            "the final demanded output remains on its edge"
        );
        assert!(values.lock().unwrap().is_empty());
        assert_eq!(
            finishes.load(Ordering::Acquire),
            0,
            "EOS cannot overtake that output"
        );
        assert_eq!(owner.exits_started.load(Ordering::Acquire), 1);
        assert_eq!(
            owner.cancels.load(Ordering::Acquire),
            0,
            "normal withdrawal is not Task cancellation"
        );
        open.store(true, Ordering::Release);
        event.notify_observers();
        driver.set_ready();
        assert_eq!(
            driver.process(Duration::from_secs(1)),
            DriverState::PendingFinish
        );
        assert_eq!(*values.lock().unwrap(), vec![7]);
        assert_eq!(finishes.load(Ordering::Acquire), 1);
        owner.exited.store(true, Ordering::Release);
        owner.event.notify_observers();
        let terminal = driver.process(Duration::from_secs(1));
        match &late_failure {
            None => assert_eq!(terminal, DriverState::Finished),
            Some(expected) => match terminal {
                DriverState::Failed(actual) => assert!(actual.same_occurrence(expected)),
                other => panic!("the actual final owner failure precedes success: {other:?}"),
            },
        }
        assert_eq!(
            owner.exits_started.load(Ordering::Acquire),
            1,
            "exit starts once across all driver revisits"
        );
    }
}

fn limit_driver(
    factory: &LimitProcessorFactory,
    driver_id: i32,
    pages: Pages,
    values: Arc<Mutex<Vec<i32>>>,
    state: Arc<RuntimeState>,
) -> PipelineDriver {
    let mut limit = factory.create(2, driver_id);
    let construction = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        MemTracker::new_root("shared limit fixture"), state.error_state(),
    ).unwrap();
    limit.set_construction_factory(construction);
    limit.prepare().unwrap();
    let collector = Transform::hydrating(Collector {
        open: Arc::new(AtomicBool::new(true)),
        event: Arc::new(Observable::new()),
        values,
        finishes: Arc::new(AtomicUsize::new(0)),
    });
    PipelineDriver::new(
        driver_id,
        vec![Box::new(Source::new(pages)), limit, Box::new(collector)],
        None,
        vec![],
        state,
        None,
    )
}

#[test]
fn zero_limit_driver_retires_its_direct_source_before_any_pull() {
    for (limit, offset, expected_pulls, expected_values) in
        [(0, 0, 0, vec![]), (0, 7, 0, vec![]), (1, 0, 1, vec![7])]
    {
        let owner = Arc::new(SourceOwner::default());
        owner.exited.store(true, Ordering::Release);
        let values = Arc::new(Mutex::new(Vec::new()));
        let mut driver = limit_driver(
            &LimitProcessorFactory::new(1, Some(limit), offset),
            0,
            Pages::new(owner.clone(), [integer(7).0]),
            values.clone(),
            Arc::new(RuntimeState::default()),
        );

        assert_eq!(
            driver.process(Duration::from_secs(1)),
            DriverState::Finished
        );
        assert_eq!(owner.polls.load(Ordering::Acquire), expected_pulls);
        assert_eq!(owner.exits_started.load(Ordering::Acquire), 1);
        assert_eq!(owner.cancels.load(Ordering::Acquire), 0);
        assert_eq!(*values.lock().unwrap(), expected_values);
    }
}

#[test]
fn shared_limit_wakes_a_parked_sibling_without_requesting_another_input() {
    let state = Arc::new(RuntimeState::default());
    let values = Arc::new(Mutex::new(Vec::new()));
    let factory = LimitProcessorFactory::new(1, Some(2), 0);
    let first_owner = Arc::new(SourceOwner::default());
    first_owner.exited.store(true, Ordering::Release);
    let mut first = limit_driver(
        &factory,
        0,
        Pages::new(first_owner, [integer(7).0]),
        values.clone(),
        state.clone(),
    );
    let parked_owner = Arc::new(SourceOwner::default());
    let mut pages = Pages::new(parked_owner.clone(), [integer(11).0]);
    pages.wait_when_empty = true;
    let mut parked = limit_driver(&factory, 1, pages, values.clone(), state);
    assert_eq!(
        parked.process(Duration::from_secs(1)),
        DriverState::Blocked(BlockedReason::InputEmpty)
    );
    let (wake, generation) = parked.blocked_terminal_snapshot().unwrap();
    let polls_on_park = parked_owner.polls.load(Ordering::Acquire);
    assert_eq!(*values.lock().unwrap(), vec![11]);
    assert_eq!(first.process(Duration::from_secs(1)), DriverState::Finished);
    assert_ne!(wake.generation(), generation);
    assert_eq!(
        parked_owner.event.generation(),
        0,
        "the input stayed parked"
    );
    parked.set_ready();
    assert_eq!(
        parked.process(Duration::from_secs(1)),
        DriverState::PendingFinish
    );
    assert_eq!(parked_owner.polls.load(Ordering::Acquire), polls_on_park);
    assert_eq!(parked_owner.exits_started.load(Ordering::Acquire), 1);
    assert_eq!(parked_owner.cancels.load(Ordering::Acquire), 0);
    assert_eq!(*values.lock().unwrap(), vec![11, 7]);

    parked_owner.exited.store(true, Ordering::Release);
    parked_owner.event.notify_observers();
    assert_eq!(
        parked.process(Duration::from_secs(1)),
        DriverState::Finished
    );
    assert_eq!(parked_owner.polls.load(Ordering::Acquire), polls_on_park);
}

#[test]
fn shared_limit_keeps_the_original_error_from_an_already_admitted_pull() {
    let state = Arc::new(RuntimeState::default());
    let values = Arc::new(Mutex::new(Vec::new()));
    let factory = LimitProcessorFactory::new(1, Some(1), 0);
    let first_owner = Arc::new(SourceOwner::default());
    first_owner.exited.store(true, Ordering::Release);
    let mut first = limit_driver(
        &factory,
        0,
        Pages::new(first_owner, [integer(7).0]),
        values.clone(),
        state.clone(),
    );
    let second_owner = Arc::new(SourceOwner::default());
    let mut pages = Pages::new(second_owner.clone(), []);
    let failure = ExecutionFailure::from(novarocks_functions::KernelFailure::ResourceExhausted);
    let original = failure.clone();
    pages.before_pull = Some(Box::new(move || {
        // This runs inside B's admitted source poll, after B passed its
        // control check. A spends the last row before the poll returns.
        assert_eq!(first.process(Duration::from_secs(1)), DriverState::Finished);
        Err(failure)
    }));
    let mut second = limit_driver(&factory, 1, pages, values.clone(), state);
    assert_eq!(
        second.process(Duration::from_secs(1)),
        DriverState::PendingFinish
    );
    assert_eq!(second_owner.polls.load(Ordering::Acquire), 1);
    assert_eq!(*values.lock().unwrap(), vec![7]);

    second_owner.exited.store(true, Ordering::Release);
    second_owner.event.notify_observers();
    match second.process(Duration::from_secs(1)) {
        DriverState::Failed(actual) => assert!(actual.same_occurrence(&original)),
        other => panic!("admitted pull failure must survive shared exhaustion: {other:?}"),
    }
    assert_eq!(second_owner.polls.load(Ordering::Acquire), 1);
}

#[test]
fn shared_limit_preserves_cast_errors_in_requested_batches() {
    use crate::exec::operators::NoopSinkFactory;
    use crate::exec::operators::compiled_expression::CompiledFilterProcessorFactory;
    use arrow::array::StringArray;
    use novarocks_failure_types::FailureProjection;
    use novarocks_local_program::ProgramNodeKind;
    use novarocks_test_compile_to_execute::compiler_results::compiler_results_with_declared_read_fields;
    let functions = crate::test_catalogue::installed(&[
        &novarocks_conversion_functions::ConversionFunctions,
        &novarocks_value_functions::ValueFunctions,
    ]);
    let source = novarocks_sql_testkit::sql_source_with_columns_in(
        functions.clone(),
        "SELECT raw FROM fixture.ndv_null_contract WHERE CAST(raw AS BIGINT) > 0",
        &[("raw", DataType::Utf8)],
    );
    let mut owner = None;
    for program in compiler_results_with_declared_read_fields(
        &source,
        &[Field::new("raw", DataType::Utf8, true)],
        &functions,
    )
    .into_values()
    {
        let program = Arc::new(program.unwrap());
        for node in program.graph().nodes() {
            if matches!(node.kind(), ProgramNodeKind::Filter { .. })
                || matches!(node.kind(), ProgramNodeKind::Scan { residuals, .. } if !residuals.is_empty())
            {
                assert!(
                    owner
                        .replace((program.clone(), node.local_id().unwrap()))
                        .is_none()
                );
            }
        }
    }
    let (program, node) = owner.expect("the SQL retains its compiled filter");
    let layout = program.graph().nodes()[node.index()].output_layout();
    assert_eq!(layout.slots().len(), 1);

    for sibling_exhausted in [false, true] {
        let state = Arc::new(RuntimeState::default().with_test_query_memory());
        let factory = LimitProcessorFactory::new(1, Some(1), 0);
        let construction =
            crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                MemTracker::new_root("cast filter limit"),
                state.error_state(),
            )
            .unwrap();
        let mut limit = factory.create(2, 1);
        limit.set_construction_factory(construction.clone());
        limit.prepare().unwrap();
        let mut filter =
            CompiledFilterProcessorFactory::try_new(program.clone(), node, state.error_state())
                .unwrap()
                .create(2, 1);
        filter.bind_runtime_state(&state).unwrap();
        filter.set_mem_tracker(MemTracker::new_root("cast filter"));
        let source_owner = Arc::new(SourceOwner::default());
        source_owner.exited.store(true, Ordering::Release);
        // Preserve the frozen port fields, including their authored names
        // and metadata, so the real filter evaluates the requested values.
        let schema = construction.create_compiled_chunk_schema(layout).unwrap();
        let chunk = {
            let owner = construction.begin_typed_construction(&schema).unwrap();
            Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
                schema,
                vec![Arc::new(StringArray::from(vec!["1", "bad"]))],
                2,
                owner.storage_lifetime(),
                |step| owner.observe(0, &[], step),
            )
            .unwrap()
        };
        let pages = Pages::new(source_owner.clone(), [chunk]);
        let mut driver = PipelineDriver::new(
            1,
            vec![
                Box::new(Source::new(pages)),
                filter,
                limit,
                NoopSinkFactory::new().create(2, 1),
            ],
            None,
            vec![],
            state.clone(),
            None,
        );

        if sibling_exhausted {
            let sibling_owner = Arc::new(SourceOwner::default());
            sibling_owner.exited.store(true, Ordering::Release);
            let mut sibling = limit_driver(
                &factory,
                0,
                Pages::new(sibling_owner, [integer(7).0]),
                Arc::new(Mutex::new(Vec::new())),
                state,
            );
            assert_eq!(
                sibling.process(Duration::from_secs(1)),
                DriverState::Finished
            );
            assert_eq!(
                driver.process(Duration::from_secs(1)),
                DriverState::Finished
            );
            assert_eq!(source_owner.polls.load(Ordering::Acquire), 0);
        } else {
            // The second row belongs to the same requested batch, so the
            // cast must run before the Limit can claim even the first row.
            match driver.process(Duration::from_secs(1)) {
                DriverState::Failed(failure) => assert_eq!(
                    failure.failure_fact().reason(),
                    novarocks_failure_types::kernel_reason::INVALID_CAST_ARGUMENT,
                    "unexpected failure before evaluating the CAST: {failure}"
                ),
                other => panic!("requested batch must report its CAST error: {other:?}"),
            }
            assert_eq!(source_owner.polls.load(Ordering::Acquire), 1);
        }
    }
}

struct Withdraw {
    // Demand withdrawal ends data work; the independently observed control
    // owner stays live until it has reported its possible late failure.
    exited: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    event: Arc<Observable>,
    retired: bool,
    late_failure: Arc<Mutex<Option<ExecutionFailure>>>,
}
impl OperatorLifecycle for Withdraw {
    fn name(&self) -> &str {
        "DEMAND_WITHDRAWAL"
    }
    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.retired = true;
        Ok(())
    }
    fn pending_finish(&self) -> Option<crate::exec::pipeline::operator::FinishWatch> {
        (!self.exited.load(Ordering::Acquire))
            .then(|| crate::exec::pipeline::operator::FinishWatch::Notify(self.event.clone()))
    }
}
impl StepOperator for Withdraw {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.event.clone())
    }
    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if let Some(failure) = self.late_failure.lock().unwrap().clone() {
            return Err(failure);
        }
        Ok(if self.retired {
            ControlStep::Runnable
        } else if self.closed.load(Ordering::Acquire) {
            ControlStep::Withdrawn
        } else {
            ControlStep::Active
        })
    }
    fn try_push(&mut self, _: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        let observed_generation = self.event.generation();
        InputResult::Deferred {
            input,
            next: AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: self.event.clone(),
                observed_generation,
                deadline: None,
            }),
        }
    }
    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        panic!("no input was accepted")
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        panic!("withdrawal has no upstream EOS")
    }
}

#[test]
fn intermediate_control_withdrawal_retires_raw_custody_without_spending_a_data_turn() {
    for late_failure in [
        None,
        Some(ExecutionFailure::from(
            novarocks_functions::KernelFailure::ResourceExhausted,
        )),
    ] {
        let owner = Arc::new(SourceOwner::default());
        let (mut chunk, backing) = integer(11);
        let tracker = MemTracker::new_root("raw input awaiting withdrawn receiver");
        chunk.transfer_to(&tracker);
        let source = Source::new(Pages::new(owner.clone(), [chunk]));
        let closed = Arc::new(AtomicBool::new(false));
        let event = Arc::new(Observable::new());
        let withdrawal_exited = Arc::new(AtomicBool::new(false));
        let receiver = Withdraw {
            exited: withdrawal_exited.clone(),
            closed: closed.clone(),
            event: event.clone(),
            retired: false,
            late_failure: Arc::new(Mutex::new(None)),
        };
        let control_failure = receiver.late_failure.clone();
        let finishes = Arc::new(AtomicUsize::new(0));
        let collector = Transform::hydrating(Collector {
            open: Arc::new(AtomicBool::new(true)),
            event: Arc::new(Observable::new()),
            values: Arc::new(Mutex::new(Vec::new())),
            finishes: finishes.clone(),
        });
        let mut driver = PipelineDriver::new(
            1,
            vec![Box::new(source), Box::new(receiver), Box::new(collector)],
            None,
            vec![],
            Arc::new(RuntimeState::default()),
            None,
        );
        assert_eq!(
            driver.process(Duration::from_secs(1)),
            DriverState::Blocked(BlockedReason::OutputFull)
        );
        assert!(backing.upgrade().is_some());
        assert!(tracker.current() > 0);
        closed.store(true, Ordering::Release);
        event.notify_observers();
        driver.set_ready();
        assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
        assert!(
            backing.upgrade().is_none(),
            "a control withdrawal retires edge custody before another data turn"
        );
        assert_eq!(tracker.current(), 0);
        assert_eq!(owner.polls.load(Ordering::Acquire), 1);
        assert_eq!(owner.exits_started.load(Ordering::Acquire), 1);
        assert_eq!(owner.cancels.load(Ordering::Acquire), 0);
        assert_eq!(
            finishes.load(Ordering::Acquire),
            0,
            "control does not execute the surviving sink's finalizer"
        );
        assert_eq!(
            driver.process(Duration::from_secs(1)),
            DriverState::PendingFinish
        );
        assert_eq!(finishes.load(Ordering::Acquire), 1);
        if let Some(failure) = &late_failure {
            *control_failure.lock().unwrap() = Some(failure.clone());
            event.notify_observers();
            assert_eq!(
                driver.process(Duration::from_secs(1)),
                DriverState::PendingFinish
            );
        }
        withdrawal_exited.store(true, Ordering::Release);
        event.notify_observers();
        owner.exited.store(true, Ordering::Release);
        owner.event.notify_observers();
        let terminal = driver.process(Duration::from_secs(1));
        match late_failure {
            None => assert_eq!(terminal, DriverState::Finished),
            Some(expected) => match terminal {
                DriverState::Failed(actual) => assert!(actual.same_occurrence(&expected)),
                other => panic!("retired owner control failure must precede success: {other:?}"),
            },
        }
        assert_eq!(owner.exits_started.load(Ordering::Acquire), 1);
    }
}
