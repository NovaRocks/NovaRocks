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

//! One pull across an edge: what the source yields either sits on the edge or
//! is gone, and an exchange stream advances only in the first case.

use super::super::{SourceDrain, UniqueId};
use super::*;
use crate::exec::pipeline::input::RawInput;
use crate::exec::pipeline::shape::StepOperator;
use crate::exec::pipeline::step::InputResult;
use crate::runtime::exchange::{ExchangeInputHandoff, ExchangeReceiverPin};
use arrow::array::Int32Array;
use std::num::NonZeroU64;

type Output = Arc<Mutex<Option<Weak<Int32Array>>>>;

struct OnePull {
    waiting: Option<WaitFact>,
    handoff: Option<ExchangeInputHandoff>,
    rows: bool,
    output: Output,
    pulls: Arc<AtomicUsize>,
}
impl OperatorLifecycle for OnePull {
    fn name(&self) -> &str {
        "ONE_PULL_SOURCE"
    }
}
impl StepOperator for OnePull {
    fn initial_step(&self) -> NextStep {
        self.waiting
            .clone()
            .map_or(NextStep::Runnable, NextStep::Wait)
    }
    fn try_push(&mut self, _: &mut DriverStep<'_>, _: RawInput) -> InputResult {
        panic!("source input")
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.pulls.fetch_add(1, Ordering::SeqCst);
        if let Some(wait) = &self.waiting {
            assert!(ctx.drains_source());
            return Ok(StepResult::new(None, NextStep::Wait(wait.clone()), 0));
        }
        let chunk = self.rows.then(|| {
            let array = Arc::new(Int32Array::from(vec![1, 2, 3]));
            *self.output.lock().unwrap() = Some(Arc::downgrade(&array));
            let schema = Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("value", arrow::datatypes::DataType::Int32, false),
            ]));
            let layout = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
                &schema,
                &[novarocks_local_program::SlotId::new(1)],
            )
            .unwrap();
            let batch = arrow::record_batch::RecordBatch::try_new(schema, vec![array]).unwrap();
            Chunk::new_with_chunk_schema(batch, layout)
        });
        let mut step = StepResult::new(chunk, NextStep::Runnable, 0);
        if let Some(handoff) = self.handoff.take() {
            step = step.with_exchange_handoff(handoff);
        }
        Ok(step)
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        panic!("source EOS")
    }
}

struct Hungry;
impl OperatorLifecycle for Hungry {
    fn name(&self) -> &str {
        "HUNGRY_RECEIVER"
    }
}
impl StepOperator for Hungry {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }
    fn try_push(&mut self, _: &mut DriverStep<'_>, _: RawInput) -> InputResult {
        panic!("these tests stop at the edge")
    }
    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(None, NextStep::NeedInput, 0))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

struct Fixture {
    driver: Driver,
    pulls: Arc<AtomicUsize>,
    output: Output,
}
impl Fixture {
    fn new(
        rows: bool,
        handoff: Option<ExchangeInputHandoff>,
        waiting: Option<WaitFact>,
        state: Arc<RuntimeState>,
    ) -> Self {
        let pulls = Arc::new(AtomicUsize::new(0));
        let output = Output::default();
        let source = OnePull {
            waiting,
            handoff,
            rows,
            output: output.clone(),
            pulls: pulls.clone(),
        };
        let driver = Driver::new(
            101,
            vec![Box::new(source), Box::new(Hungry)],
            None,
            Vec::new(),
            state,
            None,
        );
        Self {
            driver,
            pulls,
            output,
        }
    }
}

#[test]
fn draining_an_unready_source_reports_no_progress() {
    let observable = Arc::new(Observable::new());
    let wait = WaitFact {
        reason: WaitReason::Input,
        observed_generation: observable.generation(),
        observable,
        deadline: None,
    };
    let mut f = Fixture::new(false, None, Some(wait), Arc::new(RuntimeState::default()));
    assert!(!f.driver.can_pull_edge(0));
    f.driver.source_drains.push(Some(SourceDrain::Ready));
    let mut progress = false;
    f.driver.drive_pull_edge(0, &mut progress).unwrap();
    assert!(!progress);
    assert!(f.driver.edge_chunks[0].is_none());
    assert_eq!(f.pulls.load(Ordering::SeqCst), 1);
    f.driver.refresh_source_drain(&mut progress).unwrap();
    assert!(!f.driver.can_pull_edge(0));
}

fn claimed_exchange_unit(
    rows: usize,
    query_limit: Option<NonZeroU64>,
    merge: bool,
) -> (
    ExchangeReceiverPin,
    ExchangeInputHandoff,
    Arc<RuntimeState>,
    crate::runtime::node_memory::PoolNotificationPump,
) {
    use crate::exec::operators::compiled_expression::RuntimeKernelControl;
    use crate::runtime::exchange::{ExchangeKey, ExchangeUnitPoll, online_unit};
    use crate::runtime::execution_runtime::{
        component_worker_runtime, test_execution_function_set,
    };
    use crate::runtime::task::io::{
        exchange::test_support::Fixture,
        exchange_unit::{ExchangeDemandEntry, ExchangeUnitReceiverFrame},
    };
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, MemoryConsumer};
    let (runtime, manager, pump) = component_worker_runtime(test_execution_function_set());
    let fixture = Fixture::with_runtime(runtime);
    let source = UniqueId::new(42_101, 1);
    let task_key = UniqueId::new(42_101, 2);
    let key = ExchangeKey {
        task: fixture.task(task_key),
        node_id: 7,
    };
    let factory = fixture.creation(task_key);
    let arrow_schema = Arc::new(arrow::datatypes::Schema::empty());
    let layout = crate::exec::chunk::typed_fixture::layout(arrow_schema.clone(), &[], &[]);
    let schema = factory.create_compiled_chunk_schema(&layout).unwrap();
    let state = fixture.state(task_key);
    let stream = fixture.stream(source, task_key, key.node_id, 0);
    let mut endpoint = None;
    let state = if let Some(query_limit) = query_limit {
        let task = stream.destination();
        let execution = task.query_execution_id();
        let query = execution.query_id();
        let context = manager
            .open_query(
                ExternalRef::new(query.high() as u64, query.low() as u64),
                Some(query_limit.get()),
            )
            .unwrap();
        let scope = context
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(task.stage_id().get()),
            )
            .unwrap();
        let memory = crate::runtime::query_memory::QueryMemoryBinding::for_worker_context(
            execution, &manager, scope,
        )
        .unwrap();
        endpoint = Some(fixture.receiver_with(key, &[source], &layout, |input| {
            input.creation_factory = factory.clone();
            if merge {
                input.order = novarocks_execution_types::ExchangeInputOrder::MergeSorted;
            }
            input.memory = Some(memory.clone());
        }));
        Arc::new(
            RuntimeState::new(
                None,
                None,
                None,
                Some(task_key),
                Some(fixture.runtime.clone()),
                state.error_state(),
            )
            .with_query_memory(Some(memory)),
        )
    } else {
        state
    };
    let endpoint = endpoint.unwrap_or_else(|| {
        fixture.receiver_with(key, &[source], &layout, |input| {
            input.creation_factory = factory.clone();
            if merge {
                input.order = novarocks_execution_types::ExchangeInputOrder::MergeSorted;
            }
        })
    });
    let control = RuntimeKernelControl::new(state.error_state());
    let batch = arrow::record_batch::RecordBatch::try_new_with_options(
        arrow_schema,
        vec![],
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .unwrap();
    let recipe = online_unit::prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
    let payload = bytes::Bytes::from(
        online_unit::encode(
            &recipe,
            &Chunk::new_with_chunk_schema(batch, schema),
            factory.as_ref(),
            &control,
        )
        .unwrap(),
    );

    endpoint
        .register(ExchangeDemandEntry::test_backlog(
            stream,
            1,
            0,
            payload.len() as u64,
        ))
        .unwrap();
    let receipt = endpoint
        .deliver(ExchangeUnitReceiverFrame::test_single_unit(
            stream, 1, 1, 0, payload, true,
        ))
        .unwrap();
    assert_eq!(receipt.facts.custody_through, 2);
    let pin = endpoint.consumer().unwrap();
    let ExchangeUnitPoll::Unit(unit) = pin.poll_unit(None, &control).unwrap() else {
        panic!("the exact data and End reached custody");
    };
    assert_eq!(unit.chunk.len(), rows);
    let handoff = if merge {
        pin.final_handoff(Vec::new())
    } else {
        pin.handoff(vec![(unit.stream, unit.sequence)])
    };
    (pin, handoff, state, pump)
}

#[test]
fn an_exchange_stream_advances_once_its_output_sits_on_the_edge() {
    use crate::exec::operators::compiled_expression::RuntimeKernelControl;
    use crate::runtime::exchange::ExchangeUnitPoll;
    for rows in [true, false] {
        let (pin, handoff, state, _pump) =
            claimed_exchange_unit(if rows { 3 } else { 0 }, None, false);
        let control = RuntimeKernelControl::new(state.error_state());
        assert!(pin.complete_input_consumption().is_err());
        let mut f = Fixture::new(rows, Some(handoff), None, state.clone());
        f.driver.drive_pull_edge(0, &mut false).unwrap();
        assert_eq!(f.driver.edge_chunks[0].is_some(), rows);
        assert!(matches!(
            pin.poll_unit(None, &control).unwrap(),
            ExchangeUnitPoll::Finished(_)
        ));
        pin.complete_input_consumption().unwrap();
    }
}

#[test]
fn a_refused_exchange_output_is_dropped_without_advancing_its_stream() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    use novarocks_memory::attribution::{ATTRIBUTION_TOKEN_BYTES, AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};

    const LIMIT: u64 = 16 * 1024 * 1024;
    for merge in [false, true] {
        let (pin, handoff, state, _pump) =
            claimed_exchange_unit(if merge { 4 } else { 3 }, NonZeroU64::new(LIMIT), merge);
        let mut f = Fixture::new(true, Some(handoff), None, state.clone());
        let scope = state.query_memory().unwrap().memory_context();
        let sibling = scope
            .open_peer(novarocks_memory::MemoryConsumer::Stage(1))
            .unwrap();
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(512, 8).unwrap();
        let delta = (layout.size() + ATTRIBUTION_TOKEN_BYTES) as u64;
        let before = LIMIT + 1 - delta;
        let used = u64::try_from(scope.query().accounted_bytes()).unwrap();
        let mut growth = sibling.growth();
        growth.set_bytes(before - used).unwrap();
        // SAFETY: the sibling keeps the unique allocation and its exact
        // layout until the original driver has decided publication.
        let backing = sibling.run(|| unsafe { allocator.alloc(layout) }).unwrap();
        assert!(!backing.is_null());
        let result = f.driver.drive_pull_edge(0, &mut false);
        // SAFETY: this is the final release of the sibling's allocation.
        unsafe { allocator.dealloc(backing, layout) };
        let failure = result.unwrap_err();
        let facts = failure.failure_fact();
        assert_eq!(facts.class(), FailureClass::Resource);
        let resource = facts.resource().unwrap();
        assert_eq!(resource.limit, Some(LIMIT));
        assert_eq!(resource.committed, Some(before));
        assert_eq!(resource.requested, Some(delta));
        assert!(state.error().unwrap().same_occurrence(&failure));
        assert_eq!(f.pulls.load(Ordering::SeqCst), 1);
        assert!(f.driver.edge_chunks[0].is_none());
        assert!(
            f.output
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .upgrade()
                .is_none()
        );
        assert!(pin.endpoint().is_open());
        assert!(pin.complete_input_consumption().is_err());
    }
}

#[test]
fn the_accepted_final_slice_withdraws_the_untouched_suffix_without_another_pull() {
    let (pin, handoff, state, _pump) = claimed_exchange_unit(4, None, true);
    let mut f = Fixture::new(true, Some(handoff), None, state);
    assert!(pin.endpoint().is_open());
    f.driver.drive_pull_edge(0, &mut false).unwrap();
    assert!(f.driver.edge_chunks[0].is_some());
    assert!(pin.endpoint().is_normally_closed());
    assert_eq!(
        pin.endpoint().stream_closes()[0].disposition,
        novarocks_execution_types::ExchangeCloseDisposition::Withdrawn
    );
    assert_eq!(f.pulls.load(Ordering::SeqCst), 1);
}
