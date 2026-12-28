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
use arrow::{array::Float64Array, datatypes::DataType};
use novarocks_scalar_types::FunctionValueType;
use novarocks_value_arrays::ordered::Order;
use std::hash::{BuildHasherDefault, Hasher};

#[derive(Default)]
struct Collision;

impl Hasher for Collision {
    fn write(&mut self, _: &[u8]) {}
    fn finish(&self) -> u64 {
        0
    }
}

fn page(
    counters: &mut Counters<BuildHasherDefault<Collision>>,
    control: &RuntimeKernelControl,
    values: Vec<Option<f64>>,
) -> (Vec<u32>, Vec<i64>) {
    let ty = FunctionValueType::new(DataType::Float64, true);
    let key = OrderKey::new(
        0,
        &ty,
        Order {
            descending: false,
            nulls_first: true,
        },
        &RuntimeErrorState::default(),
    )
    .unwrap();
    let rows = values.len();
    let input = crate::exec::chunk::typed_fixture::columns(
        &["p"],
        &[novarocks_local_program::SlotId::new(1)],
        &[ty],
        vec![Arc::new(Float64Array::from(values))],
        rows,
    );
    let mut selected = AggregateVec::new_in(AggregateAllocator(control.state_host()));
    let mut numbers = Vec::new();
    counters
        .number(&[key], &input, control, &mut selected, &mut numbers)
        .unwrap();
    (selected.to_vec(), numbers)
}

#[test]
fn collisions_keep_full_keys_and_a_saturated_batch_does_not_end_intake() {
    let control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    let host = control.state_host();
    let before = Arc::strong_count(&host);
    let mut counts = Counters::new(
        AggregateAllocator(Arc::clone(&host)),
        BuildHasherDefault::default(),
        NonZeroU64::new(2),
    );
    assert_eq!(
        page(
            &mut counts,
            &control,
            vec![Some(-0.0), None, Some(0.0), Some(f64::NAN)]
        ),
        (vec![0, 1, 2, 3], vec![1, 1, 2, 1])
    );
    assert_eq!(page(&mut counts, &control, vec![]), (vec![], vec![]));
    assert_eq!(
        page(&mut counts, &control, vec![Some(0.0), Some(-0.0)]),
        (vec![], vec![])
    );
    assert_eq!(
        page(
            &mut counts,
            &control,
            vec![Some(0.0), Some(-f64::NAN), None, Some(7.0), None]
        ),
        (vec![1, 2, 3], vec![2, 2, 1])
    );
    assert_eq!(counts.counts.len(), 4);
    drop(counts);
    assert_eq!(Arc::strong_count(&host), before);
}

#[test]
fn unbounded_counters_are_driver_local_and_fail_before_wrapping_bigint() {
    let control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
    for _ in 0..2 {
        let mut counts = Counters::new(
            AggregateAllocator(control.state_host()),
            BuildHasherDefault::default(),
            None,
        );
        assert_eq!(
            page(&mut counts, &control, vec![None, None, Some(1.0), None]).1,
            vec![1, 2, 1, 3]
        );
        assert_eq!(
            page(&mut counts, &control, vec![None, Some(1.0)]).1,
            vec![4, 2]
        );
        for value in counts.counts.values_mut() {
            *value = i64::MAX;
        }
        assert!(counts.increment().is_err());
    }
}

fn fixture(state: &RuntimeState) -> (RowNumberOperator, Chunk) {
    use crate::exec::chunk::typed_fixture;
    use arrow::datatypes::{Field, Schema};
    use novarocks_local_program::SlotId;
    let ty = FunctionValueType::new(DataType::Int64, false);
    let layout = typed_fixture::layout(
        Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Int64, false),
            Field::new("number", DataType::Int64, false),
        ])),
        &[SlotId::new(2), SlotId::new(3)],
        &[ty.clone(), ty.clone()],
    );
    let key = OrderKey::new(
        0,
        &ty,
        Order {
            descending: false,
            nulls_first: true,
        },
        &state.error_state(),
    )
    .unwrap();
    let mut operator = RowNumberOperator {
        binding: Arc::new(Binding {
            layout,
            keys: vec![key],
            output: vec![Some(1), None],
            limit: NonZeroU64::new(2),
        }),
        control: RuntimeKernelControl::new(state.error_state()),
        counters: None,
        pending: None,
        output: None,
    };
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        crate::runtime::layout_probe::LayoutProbe::new("row number output"), state.error_state(),
    ).unwrap();
    operator.set_construction_factory(factory);
    operator.bind_runtime_state(state).unwrap();
    operator.prepare().unwrap();
    let input = typed_fixture::columns(
        &["p", "payload"],
        &[SlotId::new(1), SlotId::new(2)],
        &[ty.clone(), ty],
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 1, 1, 1, 2, 3, 2])),
            Arc::new(Int64Array::from(vec![10, 11, 12, 13, 14, 15, 16, 17])),
        ],
        8,
    );
    (operator, input)
}

fn step<T>(state: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    use crate::exec::pipeline::driver_step::{DriverTurn, WorkPages};
    let pages = WorkPages::new(novarocks_connector_api::connector::ScanOutputPolicy {
        max_rows: 2.try_into().unwrap(),
        soft_target_new_column_bytes: 1024,
    });
    let mut turn = DriverTurn::with_pages(NonZeroU64::MIN, pages);
    action(&mut DriverStep::new(
        &state.error_state(),
        &mut turn,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}

#[test]
fn resumption_keeps_the_unvisited_tail_and_selects_original_payloads() {
    let state = RuntimeState::default();
    let (mut operator, input) = fixture(&state);
    let mut first = Some(input);
    let mut result = Vec::new();
    for i in 0..4 {
        let page = step(&state, |ctx| match first.take() {
            Some(input) => operator.apply(ctx, PreparedInput::for_test(input)),
            None => operator.drive(ctx),
        })
        .unwrap();
        assert_eq!(matches!(page.next, NextStep::NeedInput), i == 3);
        assert_eq!(page.output.is_none(), i == 1);
        if let Some(chunk) = page.output {
            let values = |i: usize| {
                chunk.columns()[i]
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
            };
            result.extend(values(0).iter().copied().zip(values(1).iter().copied()));
        }
    }
    assert_eq!(result, [(10, 1), (11, 2), (15, 1), (16, 1), (17, 2)]);
    assert!(operator.pending.is_none());
    step(&state, |ctx| operator.finish(ctx)).unwrap();
    assert!(operator.counters.is_none());
}

#[test]
fn withdrawal_releases_a_pending_tail_and_a_latched_error_stops_numbering() {
    use novarocks_failure_types::FailureProjection;
    for fail in [true, false] {
        let state = RuntimeState::default();
        let (mut operator, input) = fixture(&state);
        let owner = Arc::downgrade(&input.columns()[0]);
        step(&state, |ctx| {
            operator.apply(ctx, PreparedInput::for_test(input))
        })
        .unwrap();
        assert!(owner.upgrade().is_some());
        let reason = if fail {
            let original =
                crate::runtime::task::ExecutionFailure::from(KernelFailure::ResourceExhausted);
            state.error_state().set_error(original.clone());
            let error = step(&state, |ctx| operator.drive(ctx)).unwrap_err();
            assert_eq!(error.failure_fact(), original.failure_fact());
            ExitReason::Failed
        } else {
            ExitReason::DemandEnded
        };
        operator.begin_exit(reason).unwrap();
        assert!(owner.upgrade().is_none());
        assert!(operator.counters.is_none());
    }
}
