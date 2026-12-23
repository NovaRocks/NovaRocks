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

//! Inspect the live state between callbacks, before either output boundary.
use super::*;
use crate::aggregate_fold_tests::prepare_arguments;
use crate::aggregate_n_largeint_resources::tests::{Host, clean};
use arrow_array::{Int64Array, StringArray};
use arrow_schema::DataType;
use novarocks_scalar_types::FunctionParameterTypes;
use std::sync::atomic::{AtomicUsize, Ordering};

fn kernel(ty: DataType) -> Kernel {
    let state = FunctionValueType::new(ty, true);
    let carrier = ReduceState::for_type(&state).unwrap();
    let int = FunctionValueType::new(DataType::Int64, true);
    let value = |value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    };
    let lambda = |right: &FunctionValueType| FunctionArgument::Lambda {
        parameter_types: FunctionParameterTypes::from_pure_boxed(Box::new([
            state
                .clone()
                .with_nullable(carrier == ReduceState::Slice)
                .unwrap(),
            right.clone().with_nullable(false).unwrap(),
        ])),
        result_type: state.clone(),
    };
    let args = [
        value(int.clone()),
        value(state.clone()),
        lambda(&int),
        lambda(&state),
    ];
    let PreparedPureKernel::Aggregate(handle) =
        prepare_arguments("reduce_agg", &args, false, false)
    else {
        unreachable!()
    };
    Kernel {
        contract: handle.contract().clone(),
        carrier,
    }
}

#[derive(Default)]
struct Bodies {
    updates: AtomicUsize,
    merges: AtomicUsize,
    null: bool,
}
fn num((a, i): Input<'_>) -> i64 {
    a.as_any().downcast_ref::<Int64Array>().unwrap().value(i)
}
fn ints(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}
fn strings(values: Vec<Option<&str>>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}
impl KernelEvaluationControl for Bodies {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        unreachable!()
    }
    fn aggregate_callback(
        &self,
        ordinal: usize,
        left: Input<'_>,
        right: Input<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        assert!(!right.0.is_null(right.1));
        match ordinal {
            0 => self.updates.fetch_add(1, Ordering::Relaxed),
            1 => self.merges.fetch_add(1, Ordering::Relaxed),
            _ => panic!("wrong callback"),
        };
        if left.0.data_type() == &DataType::Utf8 {
            return Ok(strings(vec![left.0.is_null(left.1).then_some("restored")]));
        }
        Ok(ints(vec![(!self.null).then(|| {
            num(left)
                + if ordinal == 0 {
                    num(right).pow(2)
                } else {
                    num(right)
                }
        })]))
    }
}

#[test]
fn reduce_agg_empty_partial_adoption_and_two_nonempty_contributions() {
    let host = Arc::new(Host::default());
    let bodies = Bodies::default();
    let kernel = kernel(DataType::Int64);
    let xs = ints(vec![Some(2), Some(3), None, Some(8)]);
    let start = ints(vec![Some(0), Some(10), Some(42), None]);
    let new_state = || {
        kernel
            .create_state_with_allocator(Some(host.clone()), &bodies)
            .unwrap()
    };
    {
        let mut work = EvaluationCheckpoints::new(&bodies);
        let mut partials = [new_state(), new_state(), new_state()];
        for (group, i) in [(0, 2), (0, 3), (1, 0), (2, 1)] {
            kernel
                .apply(
                    &mut partials[group],
                    Some((&start, if group == 0 { i } else { 0 })),
                    (&xs, i),
                    &mut work,
                )
                .unwrap();
        }
        let emitted = kernel.build_intermediate(partials.iter(), &bodies).unwrap();
        assert!(emitted.is_null(0));
        assert_eq!((num((&emitted, 1)), num((&emitted, 2))), (4, 9));
        let mut target = new_state();
        for i in [0, 1, 0, 2] {
            kernel
                .apply(&mut target, None, (&emitted, i), &mut work)
                .unwrap();
        }
        let output = kernel.build_final([&target].into_iter(), &bodies).unwrap();
        assert_eq!(num((&output, 0)), 13);
        assert_eq!(bodies.updates.load(Ordering::Relaxed), 2);
        assert_eq!(bodies.merges.load(Ordering::Relaxed), 1);
        let mut state = new_state();
        for i in [1, 0] {
            kernel
                .apply(&mut state, Some((&start, i)), (&xs, i), &mut work)
                .unwrap();
        }
        assert_eq!(
            num((
                &kernel.build_final([&state].into_iter(), &bodies).unwrap(),
                0
            )),
            23
        );
    }
    clean(&host);
}

#[test]
fn reduce_agg_slice_participation_survives_null_until_update_merge_or_emission() {
    let host = Arc::new(Host::default());
    let bodies = Bodies::default();
    let kernel = kernel(DataType::Utf8);
    let initial = strings(vec![Some("seed")]);
    let right = ints(vec![Some(1)]);
    let mut work = EvaluationCheckpoints::new(&bodies);
    for action in 0..4 {
        let mut state = kernel
            .create_state_with_allocator(Some(host.clone()), &bodies)
            .unwrap();
        kernel
            .apply(&mut state, Some((&initial, 0)), (&right, 0), &mut work)
            .unwrap();
        assert!(state.participated && state.current.is_none());
        match action {
            0 => kernel
                .apply(&mut state, Some((&initial, 0)), (&right, 0), &mut work)
                .unwrap(),
            1 => kernel
                .apply(&mut state, None, (&initial, 0), &mut work)
                .unwrap(),
            2 => {
                assert!(matches!(
                    kernel.build_intermediate([&state].into_iter(), &bodies),
                    Err(KernelFailure::Internal(_))
                ));
                continue;
            }
            _ => {
                assert!(matches!(
                    kernel.build_final([&state].into_iter(), &bodies),
                    Err(KernelFailure::Internal(_))
                ));
                continue;
            }
        }
        let output = kernel.build_final([&state].into_iter(), &bodies).unwrap();
        assert_eq!(
            output
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "restored"
        );
    }
    assert_eq!(bodies.merges.load(Ordering::Relaxed), 1);
    clean(&host);
}

#[test]
fn reduce_agg_primitive_null_fails_in_the_actual_callback() {
    let kernel = kernel(DataType::Int64);
    let bodies = Bodies {
        null: true,
        ..Default::default()
    };
    let xs = ints(vec![Some(2)]);
    for merge in [false, true] {
        let mut state = kernel
            .create_state_with_allocator(Some(Arc::new(Host::default())), &bodies)
            .unwrap();
        let mut work = EvaluationCheckpoints::new(&bodies);
        if merge {
            kernel.apply(&mut state, None, (&xs, 0), &mut work).unwrap();
        }
        assert!(matches!(
            kernel.apply(
                &mut state,
                (!merge).then_some((&xs, 0)),
                (&xs, 0),
                &mut work
            ),
            Err(KernelFailure::Internal(_))
        ));
    }
}
