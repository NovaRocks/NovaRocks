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
//! Row-limit processor for LIMIT/OFFSET semantics.
//!
//! Responsibilities:
//! - Shares the row and offset budget among the drivers created by one factory.
//! - Wakes those drivers when the budget runs out so each can retire its own upstream input.
//!
//! Key exported interfaces:
//! - Types: `LimitProcessorFactory`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::ExecutionResult;

#[cfg(test)]
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::operator::{
    ConstructionFailure, EncodedValueOccurrence, InputConstructionFactory, InputEncodingPolicy,
    Operator,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::PreparedInput,
    schedule::observer::Observable,
    shape::{ControlStep, Transform, TransformKernel, TransformStart},
    step::{NextStep, StepResult},
};
#[cfg(test)]
use crate::runtime::runtime_state::RuntimeState;
use std::sync::Arc;
use std::sync::Mutex;

/// Factory for limit processors that enforce LIMIT/OFFSET row budgets.
pub struct LimitProcessorFactory {
    name: String,
    state: Arc<Mutex<LimitState>>,
    exhausted: Arc<Observable>,
}

#[derive(Debug)]
struct LimitState {
    remaining_offset: usize,
    remaining_limit: Option<usize>,
}

impl LimitProcessorFactory {
    pub fn new(node_id: i32, limit: Option<usize>, offset: usize) -> Self {
        let name = if node_id >= 0 {
            format!("LIMIT (id={node_id})")
        } else {
            "LIMIT".to_string()
        };
        Self {
            name,
            state: Arc::new(Mutex::new(LimitState {
                remaining_offset: offset,
                remaining_limit: limit,
            })),
            exhausted: Arc::new(Observable::new()),
        }
    }
}

impl OperatorFactory for LimitProcessorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        // A zero row budget is complete before any upstream input exists,
        // including when OFFSET is nonzero. The driver observes this terminal
        // state and stands down the input without waiting for its first chunk.
        Box::new(Transform::hydrating(LimitProcessorKernel {
            name: self.name.clone(),
            state: Arc::clone(&self.state),
            exhausted: Arc::clone(&self.exhausted),
            construction_factory: None,
            prepared: false,
        }))
    }
}

struct LimitProcessorKernel {
    name: String,
    state: Arc<Mutex<LimitState>>,
    exhausted: Arc<Observable>,
    construction_factory: Option<Arc<dyn InputConstructionFactory>>,
    prepared: bool,
}

impl OperatorLifecycle for LimitProcessorKernel {
    fn name(&self) -> &str {
        &self.name
    }

    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.construction_factory = Some(factory);
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        if self.construction_factory.is_none() {
            return Err(ConstructionFailure::MissingOwner.into());
        }
        self.prepared = true;
        Ok(())
    }
}

impl InputEncodingPolicy for LimitProcessorKernel {
    fn retains_encoded_path(&self, _: EncodedValueOccurrence<'_>) -> bool {
        true
    }
}

impl TransformKernel for LimitProcessorKernel {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.exhausted.clone())
    }

    fn poll_receiver_control(
        &mut self,
        _ctx: &mut DriverStep<'_>,
        receiver_empty: bool,
    ) -> ExecutionResult<ControlStep> {
        // A receiver that already accepted input must still prepare it. Only
        // subsequent requests can be withdrawn when the shared budget is empty.
        if receiver_empty && self.state.lock().expect("limit state lock").remaining_limit == Some(0)
        {
            Ok(ControlStep::Withdrawn)
        } else {
            Ok(ControlStep::Active)
        }
    }

    fn start(&self) -> TransformStart {
        if self.state.lock().expect("limit state lock").remaining_limit == Some(0) {
            TransformStart::Finished
        } else {
            TransformStart::NeedInput
        }
    }
    fn apply(
        &mut self,
        _ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let chunk = input.into_uncovered_chunk()?;
        if !self.prepared {
            return Err(ConstructionFailure::MissingOwner.into());
        }
        let chunk_rows = chunk.len();
        let (skip_rows, take_rows, exhausted_limit) = {
            let mut state = self.state.lock().expect("limit state lock");
            if state.remaining_limit == Some(0) {
                (0, 0, true)
            } else {
                let skip_rows = state.remaining_offset.min(chunk_rows);
                state.remaining_offset -= skip_rows;
                let available_rows = chunk_rows - skip_rows;
                let take_rows = match state.remaining_limit {
                    Some(remaining) => {
                        let take = remaining.min(available_rows);
                        state.remaining_limit = Some(remaining - take);
                        take
                    }
                    None => available_rows,
                };
                (skip_rows, take_rows, state.remaining_limit == Some(0))
            }
        };
        if exhausted_limit && take_rows != 0 {
            self.exhausted.notify_observers();
        }
        let output = if take_rows == 0 {
            None
        } else if take_rows == chunk_rows && chunk.chunk_schema().is_typed() {
            Some(chunk)
        } else {
            let factory = self
                .construction_factory
                .as_deref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            let owner = factory.begin_input_construction(&chunk)?;
            Some(chunk.slice_typed_observed::<ConstructionFailure, _>(
                skip_rows,
                take_rows,
                owner.storage_lifetime(),
                |step| owner.observe(0, &[], step),
            )?)
        };
        Ok(StepResult::new(
            output,
            if exhausted_limit {
                NextStep::Finished
            } else {
                NextStep::NeedInput
            },
            u64::try_from(chunk_rows).expect("supported row count fits u64"),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::pipeline::test_driver::TestDriver;
    use arrow::array::{Array, ArrayRef, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use novarocks_local_program::SlotId;
    use std::sync::Arc;

    fn make_chunk(start: i32, rows: usize) -> Chunk {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Utf8, false),
        ]));
        let mut keys = Vec::with_capacity(rows);
        let mut vals = Vec::with_capacity(rows);
        for i in 0..rows {
            keys.push(start + i as i32);
            vals.push(format!("v{}", start + i as i32));
        }
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(keys)),
                Arc::new(StringArray::from(vals)),
            ],
        )
        .expect("build record batch");
        let pure = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
        let slots = batch
            .schema_ref()
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let binding = novarocks_scalar_types::TypedValueBinding::try_new(
                    novarocks_scalar_types::ValueTypeRef::try_new(
                        match index {
                            0 => novarocks_scalar_types::ValueKind::Scalar(DataType::Int32),
                            1 => novarocks_scalar_types::ValueKind::String,
                            _ => unreachable!("fixture has two declared columns"),
                        },
                        field.is_nullable(),
                        pure.clone(),
                    )
                    .unwrap(),
                    novarocks_scalar_types::ValueLayout::try_new(field.data_type(), pure.clone())
                        .unwrap(),
                )
                .unwrap();
                crate::exec::chunk::ChunkSlotSchema::try_new_typed(
                    SlotId::new(index as u32 + 1),
                    field.clone(),
                    binding,
                    None,
                    pure.clone(),
                )
                .unwrap()
            })
            .collect();
        let schema = Arc::new(crate::exec::chunk::ChunkSchema::try_new_typed(slots, pure).unwrap());
        Chunk::try_new_typed_with_columns_observed::<crate::runtime::task::ExecutionFailure, _>(
            schema,
            batch.columns().to_vec(),
            rows,
            |_| Ok(()),
        )
        .unwrap()
    }

    fn prepare_limit(op: &mut dyn Operator) {
        let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            crate::runtime::mem_tracker::MemTracker::new_root("limit fixture"),
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        ).unwrap();
        op.set_construction_factory(factory);
        op.prepare().unwrap();
    }

    fn chunk_values(chunk: &Chunk) -> Vec<i32> {
        let arr = chunk
            .columns()
            .first()
            .expect("first column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("int32 column");
        (0..arr.len()).map(|i| arr.value(i)).collect()
    }

    #[test]
    fn production_steps_keep_deferred_input_raw_and_emit_the_last_batch_with_finished() {
        use crate::exec::pipeline::{driver_step::DriverTurn, input::RawInput, step::InputResult};
        use crate::runtime::runtime_state::RuntimeErrorState;
        let factory = LimitProcessorFactory::new(1, Some(4), 3);
        let mut op = factory.create(1, 0);
        prepare_limit(op.as_mut());
        let step = op.as_mut();
        let control = RuntimeErrorState::default();
        let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut value_conversions =
            novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut ctx = DriverStep::new(&control, &mut turn, &mut value_conversions);
        assert!(matches!(step.initial_step(), NextStep::NeedInput));
        assert!(matches!(
            step.try_push(&mut ctx, RawInput::for_test(make_chunk(0, 5))),
            InputResult::Accepted(Ok(_))
        ));
        let second = make_chunk(5, 5);
        let original_array = Arc::clone(&second.columns()[0]);
        let InputResult::Deferred { input, .. } =
            step.try_push(&mut ctx, RawInput::for_test(second))
        else {
            panic!("an accepted receiver must defer another raw input");
        };
        assert!(Arc::ptr_eq(
            &original_array,
            &input.original_for_test().columns()[0]
        ));
        {
            let shared = factory.state.lock().unwrap();
            assert_eq!(
                shared.remaining_offset, 3,
                "admission cannot consume the row budget"
            );
            assert_eq!(shared.remaining_limit, Some(4));
        }
        let first = step.drive(&mut ctx).unwrap();
        assert_eq!(first.committed_rows, 5);
        assert_eq!(chunk_values(&first.output.unwrap()), vec![3, 4]);
        assert!(matches!(first.next, NextStep::NeedInput));
        assert!(matches!(
            step.try_push(&mut ctx, input),
            InputResult::Accepted(Ok(_))
        ));
        let last = step.drive(&mut ctx).unwrap();
        assert_eq!(last.committed_rows, 5);
        assert_eq!(chunk_values(&last.output.unwrap()), vec![5, 6]);
        assert!(matches!(last.next, NextStep::Finished));
        let ended = step.drive(&mut ctx).unwrap();
        assert!(ended.output.is_none());
        assert!(matches!(ended.next, NextStep::Finished));
        assert_eq!(factory.state.lock().unwrap().remaining_limit, Some(0));
    }

    #[test]
    fn zero_limit_is_finished_without_upstream_input_even_with_offset() {
        for offset in [0, 7, usize::MAX] {
            let mut op = LimitProcessorFactory::new(1, Some(0), offset).create(1, 0);
            assert!(
                matches!(op.initial_step(), NextStep::Finished),
                "zero limit must not wait for offset {offset}"
            );
            let ended = op.drive_for_test(&RuntimeState::default()).unwrap();
            assert!(matches!(ended.next, NextStep::Finished));
            assert!(ended.output.is_none());
        }
        for limit in [None, Some(1), Some(4)] {
            let op = LimitProcessorFactory::new(1, limit, 7).create(1, 0);
            assert!(matches!(op.initial_step(), NextStep::NeedInput));
        }
    }

    #[test]
    fn limit_refuses_unprepared_input_before_consuming_row_budget() {
        let factory = LimitProcessorFactory::new(1, Some(2), 1);
        let mut op = factory.create(1, 0);
        let state = RuntimeState::default();
        let error = TestDriver::new(op.as_mut(), &state)
            .input_and_collect(make_chunk(0, 4))
            .unwrap_err();
        assert!(matches!(
            error.cause(),
            crate::runtime::task::ExecutionFailureCause::Construction(
                ConstructionFailure::MissingOwner
            )
        ));
        let limit_state = factory.state.lock().unwrap();
        assert_eq!(limit_state.remaining_offset, 1);
        assert_eq!(limit_state.remaining_limit, Some(2));
        assert!(
            op.drive_for_test(&state)
                .unwrap_err()
                .same_occurrence(&error)
        );
    }

    #[test]
    fn limit_processor_applies_offset_then_limit() {
        let state = RuntimeState::default();
        let mut op = LimitProcessorFactory::new(1, Some(4), 3).create(1, 0);
        prepare_limit(op.as_mut());
        let mut p = TestDriver::new(op.as_mut(), &state);

        let mut output = p
            .input_and_collect(make_chunk(0, 5))
            .expect("complete input #1");
        assert_eq!(output.len(), 1);
        let out1 = output.pop().unwrap();
        assert_eq!(chunk_values(&out1), vec![3, 4]);

        let mut output = p
            .input_and_collect(make_chunk(5, 5))
            .expect("complete input #2");
        assert_eq!(output.len(), 1);
        let out2 = output.pop().unwrap();
        assert_eq!(chunk_values(&out2), vec![5, 6]);

        assert!(matches!(p.next(), NextStep::Finished));
    }

    fn typed_text(input: ArrayRef, layout: &DataType) -> Chunk {
        use novarocks_scalar_types::{
            TypedValueBinding, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
        };
        let pure = ValueTypeStorageLifetime::pure();
        let slot = crate::exec::chunk::ChunkSlotSchema::try_new_typed(
            SlotId::new(1),
            Arc::new(Field::new("value", input.data_type().clone(), false)),
            TypedValueBinding::try_new(
                ValueTypeRef::try_new(ValueKind::String, false, pure.clone()).unwrap(),
                ValueLayout::try_new(layout, pure.clone()).unwrap(),
            )
            .unwrap(),
            None,
            pure.clone(),
        )
        .unwrap();
        let schema =
            Arc::new(crate::exec::chunk::ChunkSchema::try_new_typed(vec![slot], pure).unwrap());
        let rows = input.len();
        Chunk::try_new_typed_with_columns_observed::<ConstructionFailure, _>(
            schema,
            vec![input],
            rows,
            |_| Ok(()),
        )
        .unwrap()
    }

    #[test]
    fn limit_keeps_the_dictionary_backing_until_the_sliced_result_is_released() {
        use crate::exec::pipeline::operator::hydrate_for_downstream_with_factory;
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int32Type;
        struct Plain;
        impl InputEncodingPolicy for Plain {}

        let value = "wide string".repeat(8192);
        let values: ArrayRef = Arc::new(StringArray::from(vec![value.as_str()]));
        let values_backing = Arc::downgrade(&values);
        let dictionary = Arc::new(
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0; 8192]), values).unwrap(),
        );
        let mut chunk = typed_text(dictionary, &DataType::Utf8);
        let source = crate::runtime::mem_tracker::MemTracker::new_root("limit dictionary source");
        chunk.transfer_to(&source);
        let source_charge = source.current();
        assert!(source_charge > 0);
        let declared = chunk.chunk_schema_ref();
        let state = RuntimeState::default();
        let mut op = LimitProcessorFactory::new(1, Some(1), 0).create(2, 0);
        let construction_tracker =
            crate::runtime::mem_tracker::MemTracker::new_root("limit boundary slice");
        let construction =
            crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
                crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
                construction_tracker.clone(),
                state.error_state(),
            )
            .unwrap();
        op.set_construction_factory(construction.clone());
        op.prepare().unwrap();
        let factory_charge = construction_tracker.current();
        assert!(factory_charge > 0);
        let mut driver = TestDriver::new(op.as_mut(), &state);
        let mut result = driver.input_and_collect(chunk).unwrap();
        assert!(matches!(driver.next(), NextStep::Finished));
        let limited = result.pop().unwrap();
        assert!(result.is_empty());
        assert!(Arc::ptr_eq(&declared, &limited.chunk_schema_ref()));
        let dictionary = limited.columns()[0]
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .unwrap();
        assert_eq!(dictionary.keys().values().as_ref(), &[0]);
        assert!(Arc::ptr_eq(
            dictionary.values(),
            &values_backing.upgrade().unwrap()
        ));
        assert_eq!(source.current(), source_charge);
        assert!(construction_tracker.current() > factory_charge);

        let plain = hydrate_for_downstream_with_factory(
            &limited,
            &Plain,
            Some(construction.as_ref()),
            &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        )
        .unwrap();
        let texts = plain.columns()[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(texts.len(), 1);
        assert_eq!(texts.value(0), value);
        drop(plain);
        drop(limited);
        assert!(values_backing.upgrade().is_none());
        assert_eq!(source.current(), 0);
        // The output and hydration scopes have exited. The live factory still
        // owns its own construction charge until its operator and handle exit.
        assert_eq!(construction_tracker.current(), factory_charge);
        drop(op);
        drop(construction);
        assert_eq!(construction_tracker.current(), 0);
    }

    #[test]
    fn limit_reuses_the_full_batch_and_preserves_views_across_a_boundary_slice() {
        use arrow::array::StringViewArray;

        for (limit, expected) in [
            (
                3,
                vec![
                    "first value stored out of line",
                    "second value stored out of line",
                ],
            ),
            (1, vec!["first value stored out of line"]),
        ] {
            let input: ArrayRef = Arc::new(StringViewArray::from(vec![
                "first value stored out of line",
                "second value stored out of line",
            ]));
            let chunk = typed_text(input.clone(), &DataType::Utf8View);
            let state = RuntimeState::default();
            let mut op = LimitProcessorFactory::new(1, Some(limit), 0).create(1, 0);
            prepare_limit(op.as_mut());
            let result = TestDriver::new(op.as_mut(), &state)
                .input_and_collect(chunk)
                .unwrap();
            assert_eq!(result.len(), 1);
            let output = &result[0].columns()[0];
            assert_eq!(Arc::ptr_eq(&input, output), limit > 2);
            let output = output.as_any().downcast_ref::<StringViewArray>().unwrap();
            let original = input.as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(
                output.data_buffers()[0].as_ptr(),
                original.data_buffers()[0].as_ptr()
            );
            assert_eq!(
                output.iter().map(Option::unwrap).collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[test]
    fn shared_limit_drains_the_accepted_receiver_after_a_sibling_claims_the_last_row() {
        use crate::exec::pipeline::{driver_step::DriverTurn, input::RawInput, step::InputResult};
        use crate::runtime::profile::{OperatorProfiles, RuntimeProfile};
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int32Type;

        let state = RuntimeState::default();
        let factory = LimitProcessorFactory::new(1, Some(1), 0);
        let mut first = factory.create(2, 0);
        let mut second = factory.create(2, 1);
        prepare_limit(first.as_mut());
        prepare_limit(second.as_mut());
        let profiles = OperatorProfiles::new(RuntimeProfile::new("occupied limit receiver"));
        second.set_profiles(profiles.clone());

        let dictionary = ["already accepted"]
            .into_iter()
            .collect::<DictionaryArray<Int32Type>>();
        let encoded = typed_text(Arc::new(dictionary), &DataType::Utf8);
        assert!(matches!(
            second.try_push_for_test(&state, RawInput::for_test(encoded)),
            InputResult::Accepted(Ok(_))
        ));
        assert_eq!(
            TestDriver::new(first.as_mut(), &state)
                .input_and_collect(make_chunk(0, 1))
                .unwrap()
                .len(),
            1
        );

        let control = state.error_state();
        let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
        let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
        let mut step = DriverStep::new(&control, &mut turn, &mut conversions);
        assert!(matches!(
            second.poll_control(&mut step).unwrap(),
            ControlStep::Active
        ));
        let done = second.drive(&mut step).unwrap();
        assert!(done.output.is_none());
        assert_eq!(done.committed_rows, 1);
        assert!(matches!(done.next, NextStep::Finished));
        assert_eq!(profiles.unique.counter_value("DictKeptColumns"), Some(1));
    }

    #[test]
    fn each_limit_factory_issues_its_own_budget_and_signals_exhaustion_once() {
        for _task in 0..2 {
            let state = RuntimeState::default();
            let factory = LimitProcessorFactory::new(1, Some(3), 0);
            let generation = factory.exhausted.generation();
            let mut first = factory.create(2, 0);
            let mut second = factory.create(2, 1);
            prepare_limit(first.as_mut());
            prepare_limit(second.as_mut());
            let first = TestDriver::new(first.as_mut(), &state)
                .input_and_collect(make_chunk(4, 2))
                .unwrap();
            assert_eq!(chunk_values(&first[0]), vec![4, 5]);
            assert_eq!(factory.exhausted.generation(), generation);
            let mut second = TestDriver::new(second.as_mut(), &state);
            let last = second.input_and_collect(make_chunk(6, 2)).unwrap();
            assert_eq!(chunk_values(&last[0]), vec![6]);
            assert!(matches!(second.next(), NextStep::Finished));
            assert_eq!(factory.exhausted.generation(), generation + 1);
        }
    }

    #[test]
    fn limit_processor_supports_offset_only() {
        let state = RuntimeState::default();
        let mut op = LimitProcessorFactory::new(2, None, 2).create(1, 0);
        prepare_limit(op.as_mut());
        let mut p = TestDriver::new(op.as_mut(), &state);

        let mut output = p
            .input_and_collect(make_chunk(0, 3))
            .expect("complete input #1");
        assert_eq!(output.len(), 1);
        let out1 = output.pop().unwrap();
        assert_eq!(chunk_values(&out1), vec![2]);

        let mut output = p
            .input_and_collect(make_chunk(3, 2))
            .expect("complete input #2");
        assert_eq!(output.len(), 1);
        let out2 = output.pop().unwrap();
        assert_eq!(chunk_values(&out2), vec![3, 4]);
        assert!(matches!(p.next(), NextStep::NeedInput));
    }
}
