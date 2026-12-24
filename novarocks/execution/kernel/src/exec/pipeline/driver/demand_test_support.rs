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

//! Input and pull observations shared by the Driver demand tests and the
//! SQL filter tests. Both use the same source, sink and shared Limit budget.

use super::{Driver, DriverStep, ExecutionFailure, ExecutionResult, Observable, RuntimeState};
use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema};
use crate::exec::operators::LimitOperatorFactory;
use crate::exec::pipeline::input::{PreparedInput, RawInput};
use crate::exec::pipeline::operator::{
    ConstructionFailure, ExitReason, InputEncodingPolicy, OperatorLifecycle,
};
use crate::exec::pipeline::operator_exit::ExitWait;
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::shape::{SinkKernel, SinkStep, Source, SourceKernel, Transform};
use crate::exec::pipeline::step::{AdmissionNext, NextStep, StepResult, WaitFact, WaitReason};
use crate::runtime::layout_probe::LayoutProbe;
use arrow::array::{Array, ArrayRef, Int32Array};
use arrow::datatypes::{DataType, Field};
use novarocks_local_program::SlotId;
use novarocks_scalar_types::{
    TypedValueBinding, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, ready};

pub(super) fn integer(value: i32) -> (Chunk, Weak<dyn Array>) {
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

#[derive(Default)]
pub(super) struct SourceOwner {
    pub(super) polls: AtomicUsize,
    /// Every `begin_exit` with its reason.
    pub(super) exits: Mutex<Vec<ExitReason>>,
    pub(super) exited: AtomicBool,
    pub(super) event: Arc<Observable>,
}
pub(super) struct Pages {
    chunks: VecDeque<Chunk>,
    owner: Arc<SourceOwner>,
    exit: ExitWait,
    pub(super) exit_failure: Option<ExecutionFailure>,
    pub(super) wait_when_empty: bool,
    pub(super) before_pull: Option<Box<dyn FnOnce() -> ExecutionResult<()> + Send>>,
}
impl Pages {
    pub(super) fn new(owner: Arc<SourceOwner>, chunks: impl IntoIterator<Item = Chunk>) -> Self {
        Self {
            chunks: chunks.into_iter().collect(),
            owner,
            exit: ExitWait::default(),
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
    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        self.owner.exits.lock().unwrap().push(reason);
        self.chunks.clear();
        Ok(())
    }
    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        let owner = &self.owner;
        ready!(self.exit.poll(&owner.event, cx, || {
            Ok(owner.exited.load(Ordering::Acquire))
        }))?;
        Poll::Ready(self.exit_failure.take().map_or(Ok(()), Err))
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

pub(super) struct Collector {
    pub(super) open: Arc<AtomicBool>,
    pub(super) event: Arc<Observable>,
    pub(super) values: Arc<Mutex<Vec<i32>>>,
    pub(super) finishes: Arc<AtomicUsize>,
}
impl OperatorLifecycle for Collector {
    fn name(&self) -> &str {
        "DEMAND_COLLECTOR"
    }
    /// A wrong reason panics, which the driver counts as a cleanup error.
    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        if self.finishes.load(Ordering::Acquire) > 0 {
            assert_eq!(reason, ExitReason::Finished, "its own work completed");
        }
        Ok(())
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

pub(super) fn limit_driver(
    factory: &LimitOperatorFactory,
    driver_id: i32,
    pages: Pages,
    values: Arc<Mutex<Vec<i32>>>,
    state: Arc<RuntimeState>,
) -> Driver {
    let mut limit = factory.create(2, driver_id);
    let construction = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("shared limit fixture"), state.error_state(),
    ).unwrap();
    limit.set_construction_factory(construction);
    limit.prepare().unwrap();
    let collector = Transform::hydrating(Collector {
        open: Arc::new(AtomicBool::new(true)),
        event: Arc::new(Observable::new()),
        values,
        finishes: Arc::new(AtomicUsize::new(0)),
    });
    Driver::new(
        driver_id,
        vec![Box::new(Source::new(pages)), limit, Box::new(collector)],
        None,
        vec![],
        state,
        None,
    )
}

/// Both drivers share a one-row Limit. The caller chooses the order of
/// execution and can observe source polls independently of driver results.
#[cfg(novarocks_dev_controls)]
pub struct SharedLimitDrivers {
    pub filtered: Driver,
    pub sibling: Option<Driver>,
    source: Arc<SourceOwner>,
}

#[cfg(novarocks_dev_controls)]
impl SharedLimitDrivers {
    pub fn filtered_source_polls(&self) -> usize {
        self.source.polls.load(Ordering::Acquire)
    }
}

/// Bind the caller's compiled filter to its original input layout and the
/// private demand source. The optional sibling consumes an integer page.
#[cfg(novarocks_dev_controls)]
pub fn shared_limit_drivers_for_test(
    program: Arc<novarocks_local_program::LocalProgram>,
    node: novarocks_local_program::ProgramNodeId,
    values: Vec<&str>,
    sibling_value: Option<i32>,
) -> SharedLimitDrivers {
    use crate::exec::operators::NoopSinkOperatorFactory;
    use crate::exec::operators::compiled_expression::FilterOperatorFactory;
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    use crate::exec::pipeline::pipeline::representation_construction_profile;
    use arrow::array::StringArray;

    let state = Arc::new(RuntimeState::default().with_test_query_memory());
    let factory = LimitOperatorFactory::new(1, Some(1), 0);
    let construction = try_runtime_input_construction_factory(
        representation_construction_profile().unwrap(),
        LayoutProbe::new("cast filter limit"),
        state.error_state(),
    )
    .unwrap();
    let mut limit = factory.create(2, 1);
    limit.set_construction_factory(construction.clone());
    limit.prepare().unwrap();
    let mut filter = FilterOperatorFactory::try_new(program.clone(), node, state.error_state())
        .unwrap()
        .with_prompt(true)
        .create(2, 1);
    filter.set_construction_factory(construction.clone());
    filter.bind_runtime_state(&state).unwrap();

    let source = Arc::new(SourceOwner::default());
    source.exited.store(true, Ordering::Release);
    let layout = program.graph().nodes()[node.index()].output_layout();
    let schema = construction.create_compiled_chunk_schema(layout).unwrap();
    let chunk = {
        let owner = construction.begin_typed_construction(&schema).unwrap();
        let rows = values.len();
        Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            schema,
            vec![Arc::new(StringArray::from(values))],
            rows,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )
        .unwrap()
    };
    let filtered = Driver::new(
        1,
        vec![
            Box::new(Source::new(Pages::new(source.clone(), [chunk]))),
            filter,
            limit,
            NoopSinkOperatorFactory::new().create(2, 1),
        ],
        None,
        vec![],
        state.clone(),
        None,
    );
    let sibling = sibling_value.map(|value| {
        let owner = Arc::new(SourceOwner::default());
        owner.exited.store(true, Ordering::Release);
        limit_driver(
            &factory,
            0,
            Pages::new(owner, [integer(value).0]),
            Arc::new(Mutex::new(Vec::new())),
            state,
        )
    });
    SharedLimitDrivers {
        filtered,
        sibling,
        source,
    }
}
