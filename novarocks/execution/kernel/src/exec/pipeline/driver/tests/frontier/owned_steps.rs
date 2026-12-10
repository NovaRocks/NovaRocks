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

//! The driver lends one page per call and preserves data at slice boundaries.

use crate::exec::pipeline::{
    driver::{DriverState, PipelineDriver},
    driver_step::{DriverStep, WorkPages},
    input::{AcceptedInput, InputPreparationFailure, PreparedInput, RawInput},
    operator::{InputEncodingPolicy, Operator, OperatorLifecycle},
    shape::{
        InputPreparation, PreparationStep, SinkKernel, SinkStep, Source, SourceKernel, Transform,
        TransformKernel,
    },
    step::{AdmissionNext, NextStep, StepResult},
};
use crate::{
    exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema},
    runtime::{
        runtime_state::RuntimeState,
        task::{ExecutionResult, PipelineOperation},
    },
};
use arrow::{
    array::{Array, ArrayRef, Int32Array},
    datatypes::{DataType, Field},
};
use novarocks_local_program::SlotId;
use std::{
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Default)]
struct ReceiverCounts {
    accepted: AtomicUsize,
    prepared: AtomicUsize,
    apply: AtomicUsize,
    drive: AtomicUsize,
    finish: AtomicUsize,
}
#[derive(Debug, Eq, PartialEq)]
struct Observation {
    site: &'static str,
    generation: u64,
    remaining: usize,
}
#[derive(Default)]
struct Observed {
    source_calls: AtomicUsize,
    receivers: [ReceiverCounts; 3],
    kernel_drops: [AtomicUsize; 4],
    preparation_drops: [AtomicUsize; 3],
    trace: Mutex<Vec<Observation>>,
    output: Mutex<Vec<i32>>,
    source_array: Mutex<Option<Weak<dyn Array>>>,
}
fn observe(ctx: &mut DriverStep<'_>, observed: &Observed, site: &'static str) {
    let rows = ctx.pages().rows();
    observed.trace.lock().unwrap().push(Observation {
        site,
        generation: ctx.turn_generation().get(),
        remaining: ctx.step_work().remaining(rows),
    });
}

struct IdentityPreparation {
    index: usize,
    observed: Arc<Observed>,
}
impl<K: Send> InputPreparation<K> for IdentityPreparation {
    fn admission(
        &mut self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
        _: &K,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        Ok(None)
    }
    fn accept(&mut self, input: RawInput) -> AcceptedInput {
        self.observed.receivers[self.index]
            .accepted
            .fetch_add(1, Ordering::SeqCst);
        input.accept(None)
    }
    fn prepare(
        &mut self,
        _: &mut DriverStep<'_>,
        input: AcceptedInput,
        _: &K,
    ) -> Result<PreparationStep, InputPreparationFailure> {
        self.observed.receivers[self.index]
            .prepared
            .fetch_add(1, Ordering::SeqCst);
        input
            .prepare(|original| Ok(original.clone()))
            .map(PreparationStep::Ready)
    }
}
impl Drop for IdentityPreparation {
    fn drop(&mut self) {
        self.observed.preparation_drops[self.index].fetch_add(1, Ordering::SeqCst);
    }
}

struct OneBatch {
    values: Option<Vec<i32>>,
    observed: Arc<Observed>,
}
impl OperatorLifecycle for OneBatch {
    fn name(&self) -> &str {
        "TURN_SOURCE"
    }
}
impl SourceKernel for OneBatch {
    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.observed.source_calls.fetch_add(1, Ordering::SeqCst);
        observe(ctx, &self.observed, "source.before");
        let values = self
            .values
            .as_ref()
            .expect("the finished source must not be repolled");
        // This fixture fits the original source batch in one call's page.
        let rows = ctx.pages().rows();
        assert_eq!(ctx.step_work().take(rows, values.len()), values.len());
        observe(ctx, &self.observed, "source.after");
        let values = self.values.take().unwrap();
        let rows = values.len() as u64;
        let array = Arc::new(Int32Array::from(values));
        let schema = Arc::new(
            ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
                SlotId::new(1),
                Field::new("value", DataType::Int32, false),
                None,
                None,
            )])
            .unwrap(),
        );
        let chunk = Chunk::try_new_with_columns(schema, vec![array as ArrayRef]).unwrap();
        // Observe the actual produced carrier after its constructor's retagging.
        *self.observed.source_array.lock().unwrap() = Some(Arc::downgrade(&chunk.columns()[0]));
        Ok(StepResult::new(Some(chunk), NextStep::Finished, rows))
    }
}
impl Drop for OneBatch {
    fn drop(&mut self) {
        self.observed.kernel_drops[0].fetch_add(1, Ordering::SeqCst);
    }
}

struct NestedPass {
    observed: Arc<Observed>,
}
impl InputEncodingPolicy for NestedPass {}
impl OperatorLifecycle for NestedPass {
    fn name(&self) -> &str {
        "NESTED_PASS"
    }
}
impl TransformKernel for NestedPass {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.observed.receivers[0]
            .apply
            .fetch_add(1, Ordering::SeqCst);
        let rows = ctx.pages().rows();
        observe(ctx, &self.observed, "first.before");
        {
            let mut outer = ctx.operator_step(1, PipelineOperation::Push);
            assert_eq!(outer.step_work().take(rows, 1), 1);
            observe(&mut outer, &self.observed, "outer.after");
            {
                let mut inner = outer.operator_step(1, PipelineOperation::Preparation);
                observe(&mut inner, &self.observed, "inner.before");
                assert_eq!(inner.step_work().take(rows, 1), 1);
                observe(&mut inner, &self.observed, "inner.after");
            }
            observe(&mut outer, &self.observed, "outer.reborrow_returned");
        }
        observe(ctx, &self.observed, "first.after");
        let chunk = input.into_uncovered_chunk()?;
        let rows = chunk.len() as u64;
        Ok(StepResult::new(Some(chunk), NextStep::NeedInput, rows))
    }
    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.observed.receivers[0]
            .drive
            .fetch_add(1, Ordering::SeqCst);
        panic!("the first transform has no unfinished payload work")
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.observed.receivers[0]
            .finish
            .fetch_add(1, Ordering::SeqCst);
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}
impl Drop for NestedPass {
    fn drop(&mut self) {
        self.observed.kernel_drops[1].fetch_add(1, Ordering::SeqCst);
    }
}

struct DeferredPass {
    input: Option<PreparedInput>,
    observed: Arc<Observed>,
}
impl DeferredPass {
    fn advance(
        &mut self,
        ctx: &mut DriverStep<'_>,
        site: &'static str,
    ) -> ExecutionResult<StepResult> {
        observe(ctx, &self.observed, site);
        let rows = ctx.pages().rows();
        let mut nested = ctx.operator_step(2, PipelineOperation::Pull);
        assert_eq!(nested.step_work().take(rows, 1), 1);
        observe(&mut nested, &self.observed, "second.completed");
        let chunk = self
            .input
            .take()
            .expect("continue the original prepared input")
            .into_uncovered_chunk()?;
        let rows = chunk.len() as u64;
        Ok(StepResult::new(Some(chunk), NextStep::NeedInput, rows))
    }
}
impl InputEncodingPolicy for DeferredPass {}
impl OperatorLifecycle for DeferredPass {
    fn name(&self) -> &str {
        "DEFERRED_PASS"
    }
}
impl TransformKernel for DeferredPass {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.observed.receivers[1]
            .apply
            .fetch_add(1, Ordering::SeqCst);
        assert!(
            self.input.is_none(),
            "accept once before resuming the original work"
        );
        self.input = Some(input);
        observe(ctx, &self.observed, "second.accepted");
        Ok(StepResult::new(None, NextStep::Runnable, 0))
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.observed.receivers[1]
            .drive
            .fetch_add(1, Ordering::SeqCst);
        self.advance(ctx, "second.resumed")
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.observed.receivers[1]
            .finish
            .fetch_add(1, Ordering::SeqCst);
        assert!(
            self.input.is_none(),
            "EOS must follow the original continuation"
        );
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}
impl Drop for DeferredPass {
    fn drop(&mut self) {
        self.observed.kernel_drops[2].fetch_add(1, Ordering::SeqCst);
    }
}

struct Collect {
    observed: Arc<Observed>,
}
impl InputEncodingPolicy for Collect {}
impl OperatorLifecycle for Collect {
    fn name(&self) -> &str {
        "TURN_COLLECT"
    }
}
impl SinkKernel for Collect {
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        self.observed.receivers[2]
            .apply
            .fetch_add(1, Ordering::SeqCst);
        let chunk = input.into_uncovered_chunk()?;
        let values = chunk.column_by_slot_id(SlotId::new(1)).unwrap();
        self.observed.output.lock().unwrap().extend_from_slice(
            values
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
        );
        Ok(SinkStep::new(NextStep::NeedInput, chunk.len() as u64))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.observed.receivers[2]
            .finish
            .fetch_add(1, Ordering::SeqCst);
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}
impl Drop for Collect {
    fn drop(&mut self) {
        self.observed.kernel_drops[3].fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn actual_driver_resumes_each_owned_step_without_repreparing_or_splitting_the_batch() {
    let expected = vec![7, 10, 13, 16, 19, 22];
    let rows = WorkPages::ENGINE.rows();
    let observed = Arc::new(Observed::default());
    let preparation = |index| IdentityPreparation {
        index,
        observed: observed.clone(),
    };
    let operators: Vec<Box<dyn Operator>> = vec![
        Box::new(Source::new(OneBatch {
            values: Some(expected.clone()),
            observed: observed.clone(),
        })),
        Box::new(Transform::new(
            NestedPass {
                observed: observed.clone(),
            },
            preparation(0),
        )),
        Box::new(Transform::new(
            DeferredPass {
                input: None,
                observed: observed.clone(),
            },
            preparation(1),
        )),
        Box::new(Transform::new(
            Collect {
                observed: observed.clone(),
            },
            preparation(2),
        )),
    ];
    let state = Arc::new(RuntimeState::default());
    let mut driver = PipelineDriver::new(71, operators, None, vec![], state.clone(), None);

    assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
    assert_eq!(observed.source_calls.load(Ordering::SeqCst), 1);
    assert_eq!(observed.receivers[0].apply.load(Ordering::SeqCst), 0);
    for _ in 0..16 {
        assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
        if observed.receivers[1].apply.load(Ordering::SeqCst) != 0 {
            break;
        }
    }
    assert!(state.error().is_none());
    assert!(observed.output.lock().unwrap().is_empty());
    assert_eq!(observed.source_calls.load(Ordering::SeqCst), 1);
    for receiver in &observed.receivers[..2] {
        assert_eq!(receiver.accepted.load(Ordering::SeqCst), 1);
        assert_eq!(receiver.prepared.load(Ordering::SeqCst), 1);
        assert_eq!(receiver.apply.load(Ordering::SeqCst), 1);
        assert_eq!(receiver.drive.load(Ordering::SeqCst), 0);
    }
    assert_eq!(observed.receivers[2].accepted.load(Ordering::SeqCst), 0);
    assert_eq!(observed.receivers[2].prepared.load(Ordering::SeqCst), 0);
    assert!(
        observed
            .source_array
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .upgrade()
            .is_some()
    );
    let accepted_generation = {
        let trace = observed.trace.lock().unwrap();
        let measured = trace
            .iter()
            .map(|record| (record.site, record.remaining))
            .collect::<Vec<_>>();
        assert_eq!(
            measured,
            [
                ("source.before", rows),
                ("source.after", rows - expected.len()),
                ("first.before", rows),
                ("outer.after", rows - 1),
                ("inner.before", rows - 1),
                ("inner.after", rows - 2),
                ("outer.reborrow_returned", rows - 2),
                ("first.after", rows - 2),
                ("second.accepted", rows),
            ]
        );
        let source = trace[0].generation;
        assert_eq!(trace[1].generation, source);
        let first = trace[2].generation;
        assert!(source < first);
        assert!(trace[2..8].iter().all(|entry| entry.generation == first));
        let second = trace[8].generation;
        assert!(first < second);
        second
    };

    let mut result = DriverState::Ready;
    for _ in 0..16 {
        result = driver.process(Duration::ZERO);
        if !matches!(result, DriverState::Ready) {
            break;
        }
    }
    assert_eq!(result, DriverState::Finished);
    assert!(state.error().is_none());
    assert_eq!(*observed.output.lock().unwrap(), expected);
    assert_eq!(observed.source_calls.load(Ordering::SeqCst), 1);
    for receiver in &observed.receivers {
        assert_eq!(receiver.accepted.load(Ordering::SeqCst), 1);
        assert_eq!(receiver.prepared.load(Ordering::SeqCst), 1);
        assert_eq!(receiver.apply.load(Ordering::SeqCst), 1);
        assert_eq!(receiver.finish.load(Ordering::SeqCst), 1);
    }
    assert_eq!(observed.receivers[0].drive.load(Ordering::SeqCst), 0);
    assert_eq!(observed.receivers[1].drive.load(Ordering::SeqCst), 1);
    assert!(
        observed
            .source_array
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .upgrade()
            .is_none()
    );
    let trace = observed.trace.lock().unwrap();
    let resumed_generation = trace[9].generation;
    assert!(resumed_generation > accepted_generation);
    assert_eq!(
        &trace[9..],
        &[
            Observation {
                site: "second.resumed",
                generation: resumed_generation,
                remaining: rows,
            },
            Observation {
                site: "second.completed",
                generation: resumed_generation,
                remaining: rows - 1,
            },
        ]
    );
    drop(trace);
    drop(driver);
    for drops in &observed.kernel_drops {
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
    for drops in &observed.preparation_drops {
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }
}
