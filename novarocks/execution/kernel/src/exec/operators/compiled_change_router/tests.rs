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
use crate::exec::pipeline::{
    operator::OperatorLifecycle,
    shape::{ControlStep, SinkKernel, SinkStep, Transform},
    step::NextStep,
    test_driver::TestDriver,
};
use crate::runtime::runtime_state::RuntimeState;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
struct Recorder {
    rows: Arc<Mutex<Vec<i8>>>,
    withdrawn: Arc<AtomicBool>,
}
struct RecordFactory {
    rows: Arc<Mutex<Vec<i8>>>,
    withdrawn: Arc<AtomicBool>,
}
impl OperatorFactory for RecordFactory {
    fn name(&self) -> &str {
        "route recorder"
    }
    fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(Recorder {
            rows: self.rows.clone(),
            withdrawn: self.withdrawn.clone(),
        }))
    }
}
impl OperatorLifecycle for Recorder {
    fn name(&self) -> &str {
        "route recorder"
    }
}
impl InputEncodingPolicy for Recorder {}
impl SinkKernel for Recorder {
    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        Ok(if self.withdrawn.load(Ordering::Acquire) {
            ControlStep::Withdrawn
        } else {
            ControlStep::Active
        })
    }
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        self.rows.lock().unwrap().extend(
            input.chunk().columns()[0]
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .values()
                .iter()
                .copied(),
        );
        Ok(SinkStep::new(
            NextStep::NeedInput,
            input.chunk().len() as u64,
        ))
    }
}
fn input(values: Vec<Option<i8>>) -> Chunk {
    let n = values.len();
    crate::exec::chunk::typed_fixture::columns(
        &["effect"],
        &[SlotId(301)],
        &[novarocks_scalar_types::FunctionValueType::new(
            DataType::Int8,
            true,
        )],
        vec![Arc::new(Int8Array::from(values))],
        n,
    )
}
fn prepare(operator: &mut dyn Operator, state: &RuntimeState) {
    operator.set_construction_factory(super::super::logical_change_summary::tests::creator(state));
    operator.bind_runtime_state(state).unwrap();
    operator.prepare().unwrap();
}
fn routes() -> Arc<[StaticRouterRoute]> {
    vec![
        StaticRouterRoute {
            when_true: None,
            branch: 0,
            accepted_effects: Arc::from([Effect::Insert, Effect::Replace]),
        },
        StaticRouterRoute {
            when_true: None,
            branch: 1,
            accepted_effects: Arc::from([Effect::Delete, Effect::Replace]),
        },
    ]
    .into()
}
#[test]
fn change_router_logical_nine_physical_five_and_seven_across_driver_and_batch_boundaries() {
    assert_change_counts(&[3, 2, 1, 2, 1, 3, 1, 2, 1], [2, 3, 4]);
}

#[test]
fn replacing_and_inserting_route_three_physical_rows_but_count_two_actions() {
    assert_change_counts(&[Effect::Replace as i8, Effect::Insert as i8], [1, 1, 0]);
}

fn assert_change_counts(events: &[i8], expected: [i64; 3]) {
    check_routes(events, expected, None)
}

#[test]
fn count_all_clauses_but_send_one_old_location_per_target() {
    // Two DELETE, DELETE plus UPDATE, then two UPDATE. One pair straddles
    // batches and the suppressed DELETE reaches no physical writer.
    check_routes(
        &[1, 1, 1, 2, 2, 2],
        [0, 3, 3],
        Some(&[true, false, true, false, true, false]),
    );
}

fn check_routes(events: &[i8], expected: [i64; 3], primary: Option<&[bool]>) {
    for dop in [1, 3, 4] {
        let summary =
            TaskSummaryState::new(novarocks_result_types::SummaryKind::WriteCounts, dop).unwrap();
        let data = Arc::new(Mutex::new(Vec::new()));
        let deletes = Arc::new(Mutex::new(Vec::new()));
        let mut routes = routes();
        if primary.is_some() {
            Arc::make_mut(&mut routes)[1].when_true = Some(SlotId(302));
        }
        let factory = CompiledChangeRouterFactory::new(
            SlotId(301),
            routes,
            [data.clone(), deletes.clone()]
                .into_iter()
                .map(|rows| {
                    Arc::new(RecordFactory {
                        rows,
                        withdrawn: Arc::new(AtomicBool::new(false)),
                    }) as Arc<dyn OperatorFactory>
                })
                .collect(),
            Some(summary.clone()),
        )
        .unwrap();
        assert!(factory.bind_pipeline_dop(dop as i32 + 1).is_err());
        factory.bind_pipeline_dop(dop as i32).unwrap();
        for driver in 0..dop {
            let state = RuntimeState::default();
            let mut operator = factory.create(dop as i32, driver as i32);
            prepare(operator.as_mut(), &state);
            let mut calls = TestDriver::new(operator.as_mut(), &state);
            assert!(matches!(calls.drive().unwrap().next, NextStep::NeedInput));
            for rows in events
                .iter()
                .enumerate()
                .filter(|(i, _)| i % dop == driver)
                .collect::<Vec<_>>()
                .chunks(2)
            {
                let values = rows.iter().map(|(_, v)| Some(**v)).collect::<Vec<_>>();
                let batch = if let Some(primary) = primary {
                    crate::exec::chunk::typed_fixture::columns(
                        &["effect", "primary"],
                        &[SlotId(301), SlotId(302)],
                        &[
                            novarocks_scalar_types::FunctionValueType::new(DataType::Int8, true),
                            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
                        ],
                        vec![
                            Arc::new(Int8Array::from(values)),
                            Arc::new(BooleanArray::from(
                                rows.iter()
                                    .map(|(index, _)| primary[*index])
                                    .collect::<Vec<_>>(),
                            )),
                        ],
                        rows.len(),
                    )
                } else {
                    input(values)
                };
                calls.input_without_output(batch).unwrap();
            }
            calls.signal_eos().unwrap();
            calls.collect_until_finished().unwrap();
        }
        let ordered = (0..dop).flat_map(|driver| events.iter().copied().skip(driver).step_by(dop));
        let inserts_and_replacements = ordered
            .clone()
            .filter(|&effect| effect == 3 || effect == 2)
            .collect::<Vec<_>>();
        let deletes_and_replacements = (0..dop)
            .flat_map(|driver| (driver..events.len()).step_by(dop))
            .filter(|i| primary.is_none_or(|p| p[*i]))
            .map(|i| events[i])
            .filter(|&effect| effect == 1 || effect == 2)
            .collect::<Vec<_>>();
        assert_eq!(*data.lock().unwrap(), inserts_and_replacements);
        assert_eq!(*deletes.lock().unwrap(), deletes_and_replacements);
        // The real summary source, independent of all connector counters.
        let state = RuntimeState::default();
        let mut source = super::super::logical_change_summary::SummarySourceOperatorFactory::new(
            summary,
            super::super::logical_change_summary::tests::summary_layout(),
        )
        .unwrap()
        .create(1, 0);
        prepare(source.as_mut(), &state);
        let output = source.drive_for_test(&state).unwrap().output.unwrap();
        assert_eq!(
            output
                .columns()
                .iter()
                .map(|a| a
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap()
                    .value(0))
                .collect::<Vec<_>>(),
            expected
        );
    }
}
#[test]
fn change_router_validates_the_complete_effect_block_before_any_branch_side_effect() {
    for bad in [None, Some(0), Some(4)] {
        let state = RuntimeState::default();
        let summary =
            TaskSummaryState::new(novarocks_result_types::SummaryKind::WriteCounts, 1).unwrap();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let factory = CompiledChangeRouterFactory::new(
            SlotId(301),
            routes(),
            (0..2)
                .map(|_| {
                    Arc::new(RecordFactory {
                        rows: recorded.clone(),
                        withdrawn: Arc::new(AtomicBool::new(false)),
                    }) as Arc<dyn OperatorFactory>
                })
                .collect(),
            Some(summary),
        )
        .unwrap();
        let mut operator = factory.create(1, 0);
        prepare(operator.as_mut(), &state);
        let mut calls = TestDriver::new(operator.as_mut(), &state);
        assert!(matches!(calls.drive().unwrap().next, NextStep::NeedInput));
        assert!(
            calls
                .input_without_output(input(vec![Some(3), Some(2), bad]))
                .is_err()
        );
        assert!(recorded.lock().unwrap().is_empty());
    }
}
#[test]
fn change_router_required_branch_withdrawal_is_an_error_even_before_the_first_batch() {
    let state = RuntimeState::default();
    let summary =
        TaskSummaryState::new(novarocks_result_types::SummaryKind::WriteCounts, 1).unwrap();
    let factory = CompiledChangeRouterFactory::new(
        SlotId(301),
        routes(),
        (0..2)
            .map(|_| {
                Arc::new(RecordFactory {
                    rows: Arc::new(Mutex::new(Vec::new())),
                    withdrawn: Arc::new(AtomicBool::new(true)),
                }) as Arc<dyn OperatorFactory>
            })
            .collect(),
        Some(summary),
    )
    .unwrap();
    let mut operator = factory.create(1, 0);
    prepare(operator.as_mut(), &state);
    let errors = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    assert!(
        operator
            .poll_control(&mut DriverStep::new(&errors, &mut work, &mut conversions))
            .is_err()
    );
}

#[test]
fn insert_only_routes_refuse_a_delete_effect() {
    use crate::exec::fragment::error::{
        FragmentBindingError, FragmentBindingErrorKind, FragmentBindingTarget,
    };
    use crate::runtime::task::ExecutionFailureCause;

    let state = RuntimeState::default();
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let factory = CompiledChangeRouterFactory::new(
        SlotId(301),
        Arc::from([StaticRouterRoute {
            when_true: None,
            branch: 0,
            accepted_effects: Arc::from([Effect::Insert]),
        }]),
        vec![Arc::new(RecordFactory {
            rows: recorded.clone(),
            withdrawn: Arc::new(AtomicBool::new(false)),
        })],
        None,
    )
    .unwrap();
    let mut operator = factory.create(1, 0);
    prepare(operator.as_mut(), &state);
    let mut calls = TestDriver::new(operator.as_mut(), &state);
    assert!(matches!(calls.drive().unwrap().next, NextStep::NeedInput));

    let insert = Some(Effect::Insert as i8);
    calls.input_without_output(input(vec![insert])).unwrap();
    assert_eq!(*recorded.lock().unwrap(), [Effect::Insert as i8]);

    let failure = calls
        .input_without_output(input(vec![insert, Some(Effect::Delete as i8)]))
        .unwrap_err();
    let ExecutionFailureCause::Domain(cause) = failure.cause() else {
        panic!("expected a frozen program binding error, got {failure}");
    };
    let binding = cause.downcast_ref::<FragmentBindingError>().unwrap();
    assert_eq!(binding.target(), FragmentBindingTarget::Program);
    assert_eq!(binding.kind(), FragmentBindingErrorKind::InvalidAssignment);
    assert_eq!(
        binding.detail(),
        "change router effect has no accepting connector route"
    );
    assert_eq!(*recorded.lock().unwrap(), [Effect::Insert as i8]);
}
