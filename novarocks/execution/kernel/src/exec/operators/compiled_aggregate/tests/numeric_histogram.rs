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
use crate::exec::operators::family_fixture::constant_sources::{f64_bits, i64};
use arrow::array::{BinaryArray, Float64Array, MapArray};

fn weighted_groups() -> (AggregationOperatorFactory, Chunk) {
    let double = FunctionValueType::new(DataType::Float64, false);
    let rows = [
        (7, 1.0_f64, 2.0_f64),
        (7, 3.0, 0.5),
        (9, 4.0, 3.5),
        (9, 4.0, 0.5),
    ]
    .map(|(group, x, weight)| {
        vec![
            i64(group),
            i64(2),
            f64_bits(x.to_bits()),
            f64_bits(weight.to_bits()),
        ]
    });
    grouped_factory(
        "numeric_histogram",
        &[1, 2, 3],
        &[int64(false), int64(false), double.clone(), double],
        &rows,
        false,
    )
}

fn cancel_parked(pressure: &AggregatePressure, operator: &mut AggregationOperator) {
    let stop = ExecutionFailure::from(KernelFailure::Cancelled);
    pressure.state.error_state().set_error(stop.clone());
    let failure = pressure.step(|ctx| operator.drive(ctx)).unwrap_err();
    assert!(failure.same_occurrence(&stop));
    operator.begin_exit(ExitReason::Canceled).unwrap();
    assert!(pressure.state.error().unwrap().same_occurrence(&stop));
    assert!(
        pressure
            .step(|ctx| operator.drive(ctx))
            .unwrap_err()
            .same_occurrence(&stop)
    );
    assert!(operator.pending.is_none() && operator.states.is_none());
    assert!(operator.key_table.is_none() && operator.emission.is_none());
    assert_eq!(pressure.posted(), 0);
    let query = pressure.task.query();
    let baseline = pressure.held.remaining_bytes();
    assert_eq!(query.pool().outstanding_growth_bytes(), baseline);
    assert_eq!(query.accounted_bytes(), baseline as i64);
}

fn assert_weights(output: &Chunk) {
    let groups = output.columns()[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(groups.values().as_ref(), &[7, 9]);
    let maps = output.columns()[1]
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    assert_eq!(maps.null_count(), 0);
    assert_eq!(maps.value_offsets(), &[0, 2, 3]);
    let doubles = |array: &ArrayRef| {
        let values = array.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(values.null_count(), 0);
        values.values().to_vec()
    };
    let mut pairs = doubles(maps.keys())
        .into_iter()
        .zip(doubles(maps.values()))
        .collect::<Vec<_>>();
    pairs[..2].sort_by(|a, b| a.0.total_cmp(&b.0));
    // Partial sees (1, 2) twice for group 7. Merge sees the complete
    // group 7 partial twice. Group 9 contributes its two rows just once.
    assert_eq!(pairs, [(1.0, 8.0), (3.0, 1.0), (4.0, 4.0)]);
}

#[test]
fn weighted_growth_resumes_once_or_cancels_at_either_stage() {
    for (park, cancel_at) in [
        (false, None),
        (true, None),
        (true, Some(0)),
        (true, Some(1)),
    ] {
        let pressure = AggregatePressure::new();
        let (factory, mut input) = weighted_groups();
        let (partial, merge) = factory.into_local_update_stages().unwrap();
        for (stage, factory) in [partial, merge].into_iter().enumerate() {
            let (mut operator, _, _) = prepared_operator(factory);
            operator.bind_runtime_state(&pressure.state).unwrap();
            operator.ensure_state().unwrap();
            // Make the next group cross a block boundary with one real
            // histogram already populated. Seed both phases with row zero.
            let column = &mut operator.states.as_mut().unwrap()[0];
            *column = AggregateStateColumn::try_new(
                column.handle().clone(),
                operator.state_host.clone().unwrap(),
                NonZeroUsize::MIN,
            )
            .unwrap();
            let seed = Chunk::new_with_chunk_schema(
                input.record_batch().slice(0, 1),
                input.chunk_schema_ref(),
            );
            let seeded = pressure
                .step(|ctx| operator.apply(ctx, PreparedInput::for_test(seed)))
                .unwrap();
            assert_eq!(seeded.committed_rows, 1);
            assert_eq!(operator.states.as_ref().unwrap()[0].len(), 1);

            let rows = input.len() as u64;
            let result = if park {
                let wait = pressure.park_first_state(&mut operator, input);
                let posted = pressure.posted();
                assert!(posted > 0);
                pressure.assert_parked(&wait, posted);
                let retry = pressure.step(|ctx| operator.drive(ctx)).unwrap();
                pressure.assert_parked(&retry, posted);
                assert_eq!(operator.groups, 2);
                assert_eq!(operator.states.as_ref().unwrap()[0].len(), 1);
                if cancel_at == Some(stage) {
                    cancel_parked(&pressure, &mut operator);
                    break;
                }
                pressure.resume();
                pressure.step(|ctx| operator.drive(ctx)).unwrap()
            } else {
                pressure
                    .step(|ctx| operator.apply(ctx, PreparedInput::for_test(input)))
                    .unwrap()
            };
            assert_eq!(result.committed_rows, rows);
            assert!(result.output.is_none());
            assert!(matches!(result.next, NextStep::NeedInput));
            assert!(operator.pending.is_none());
            assert_eq!(pressure.posted(), 0);
            input = pressure.single_page(&mut operator);
            if stage == 0 {
                assert!(!input.chunk_schema().slots()[1].nullable());
                let states = input.columns()[1]
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                assert_eq!(states.len(), 2);
                assert_eq!(states.null_count(), 0);
            } else {
                assert_weights(&input);
            }
        }
    }
}
