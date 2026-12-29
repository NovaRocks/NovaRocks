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
use crate::aggregate_fold_tests::{prepare, run_columns};
use crate::aggregate_n_largeint_resources::tests::{Host, clean, control};
use novarocks_functions::testkit::output_contract::assert_window;

fn types(ty: DataType, arity: usize) -> Vec<FunctionValueType> {
    vec![FunctionValueType::new(ty, true); arity]
}

fn grouped(name: &str, types: &[FunctionValueType], distinct: bool) -> PreparedAggregateHandle {
    let PreparedPureKernel::Aggregate(kernel) = prepare(name, types, distinct, false) else {
        panic!("expected aggregate")
    };
    kernel
}

fn doubles(values: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn result(array: &ArrayRef) -> Option<f64> {
    let array = array.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(array.len(), 1);
    array.is_valid(0).then(|| array.value(0))
}

#[test]
fn statistical_group_and_window_share_each_exact_overload() {
    use DataType::{Float32, Float64, Int64};
    let catalog = crate::catalogue::builtin_engine_function_catalog();
    for (name, arity, inputs) in [
        ("geometric_mean", 1, &[Int64, Float32, Float64][..]),
        ("skewness", 1, &[Int64, Float64][..]),
        ("kurtosis", 1, &[Int64, Float64][..]),
        ("regr_slope", 2, &[Float32, Float64][..]),
        ("regr_intercept", 2, &[Float32, Float64][..]),
    ] {
        let definition = catalog.definition(name, FunctionKind::Aggregate).unwrap();
        let declared = definition.binding_declaration().unwrap().overloads();
        assert_eq!(declared.len(), inputs.len());
        let mut seen = std::collections::HashSet::new();
        for input in inputs {
            let args = types(input.clone(), arity);
            let kernel = grouped(name, &args, false);
            let PreparedPureKernel::Window(window) = prepare(name, &args, false, true) else {
                panic!()
            };
            let call = kernel.contract();
            let id = &call.call().selected().overload;
            assert!(seen.insert(id.clone()));
            assert_eq!(declared.iter().filter(|d| &d.identity == id).count(), 1);
            assert_eq!(
                id,
                &window
                    .contract()
                    .aggregate()
                    .unwrap()
                    .call()
                    .selected()
                    .overload
            );
            assert_eq!(
                call.final_type().data_type(),
                if input == &Float32 {
                    &Float32
                } else {
                    &Float64
                }
            );
            let stages = kernel.local_stages().unwrap();
            for stage in [stages.partial(), stages.final_stage()] {
                assert_eq!(&stage.contract().call().selected().overload, id);
                assert_eq!(stage.contract().state_format(), call.state_format());
            }
        }
    }
}

#[test]
fn statistical_merge_preserves_pairs_nulls_and_empty_partitions() {
    let x = doubles(&[Some(1.), None, Some(2.), Some(3.), Some(4.), None]);
    let y = doubles(&[Some(5.), Some(100.), Some(7.), Some(9.), Some(11.), None]);
    for (name, inputs, expected) in [
        ("geometric_mean", vec![x.clone()], 2.213363839400643),
        ("skewness", vec![x.clone()], 0.0),
        ("kurtosis", vec![x.clone()], -1.2),
        ("regr_slope", vec![y.clone(), x.clone()], 2.0),
        ("regr_intercept", vec![y.clone(), x.clone()], 3.0),
    ] {
        let kernel = grouped(name, &types(DataType::Float64, inputs.len()), false);
        let stages = kernel.local_stages().unwrap();
        let check = |value: ArrayRef| {
            assert!(
                (result(&value).unwrap() - expected).abs() <= 1e-12,
                "{name}"
            )
        };
        check(run_columns(&kernel, &inputs));
        let partial = |start, len| {
            let data = inputs
                .iter()
                .map(|v| v.slice(start, len))
                .collect::<Vec<_>>();
            run_columns(stages.partial(), &data)
        };
        assert!(partial(5, 1).is_null(0));
        let empty: ArrayRef = Arc::new(BinaryArray::from(vec![None::<&[u8]>; 2]));
        assert!(run_columns(stages.final_stage(), &[empty]).is_null(0));
        for cut in 1..5 {
            let a = partial(0, cut);
            let b = partial(cut, 6 - cut);
            for order in [[&a, &b], [&b, &a]] {
                let mut parts = BinaryBuilder::new();
                parts.append_null();
                for part in order {
                    let array = part.as_any().downcast_ref::<BinaryArray>().unwrap();
                    parts.append_option(array.is_valid(0).then(|| array.value(0)));
                    parts.append_null();
                }
                check(run_columns(
                    stages.final_stage(),
                    &[Arc::new(parts.finish())],
                ));
            }
        }
    }
}

#[test]
fn regression_merges_every_x_within_each_distinct_y() {
    // A mixed COUNT(DISTINCT y) plan groups on y before merging the
    // regression states. Each y group has zero variance in y, but both
    // different x coordinates must survive in the sufficient statistics.
    let kernel = grouped("regr_slope", &types(DataType::Float64, 2), false);
    let stages = kernel.local_stages().unwrap();
    let mut parts = BinaryBuilder::new();
    for (y, xs) in [(2., [1., 2.]), (8., [3., 6.])] {
        let inputs = [doubles(&[Some(y); 2]), doubles(&xs.map(Some))];
        let partial = run_columns(stages.partial(), &inputs);
        parts.append_value(
            partial
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0),
        );
    }
    let out = run_columns(stages.final_stage(), &[Arc::new(parts.finish())]);
    assert!((result(&out).unwrap() - 18.0 / 14.0).abs() <= 1e-12);
}

#[test]
fn regression_distinct_uses_pairs_and_rebuilds_each_moving_frame() {
    let args = types(DataType::Float64, 2);
    let x = doubles(&[Some(1.), Some(1.), Some(2.), Some(3.), None, Some(6.)]);
    let y = doubles(&[Some(2.), Some(2.), Some(2.), Some(8.), Some(10.), None]);
    let kernel = grouped("regr_slope", &args, true);
    assert!(kernel.local_stages().is_none());
    assert_eq!(
        result(&run_columns(&kernel, &[y.clone(), x.clone()])),
        Some(3.0)
    );
    let PreparedPureKernel::Window(window) = prepare("regr_slope", &args, true, true) else {
        panic!()
    };
    let host = Arc::new(Host::default());
    let control = control(&host, None);
    let columns = [EvaluatedArgument::Column(&y), EvaluatedArgument::Column(&x)];
    let full =
        FullPartitionWindowInput::try_new(window.contract(), 6, &columns, &[], &control).unwrap();
    let peers = [WindowRowRange { start: 0, end: 6 }];
    let frames = [1usize, 2, 3, 4, 5, 6].map(|end| WindowRowRange {
        start: end.saturating_sub(3),
        end,
    });
    let input = WindowPartitionInput::try_new(full, &peers, &frames, &control).unwrap();
    let mut partition = window
        .clone()
        .begin_owned_partition_evaluated(
            input,
            WindowInvocationContext::partition(0, 0),
            host.clone(),
            &control,
        )
        .unwrap();
    let (_, out, _) = partition
        .evaluate(Selection::all(6), 6, &control)
        .inspect(|out| assert_window(window.contract(), out))
        .unwrap()
        .into_parts();
    assert_eq!(
        out.as_ref(),
        doubles(&[None, None, Some(0.), Some(3.), Some(6.), None]).as_ref()
    );
    partition.finish(&control).unwrap();
    drop(partition);
    clean(&host);
}

#[test]
fn malformed_partials_fail_before_mutation() {
    let mut state =
        State::new(Statistic::empty(AggregateSemantics::RegressionSlope), None).unwrap();
    state.update(2., 1.).unwrap();
    for bytes in [&[0; 40][..], &[1; 16], &[255; 40]] {
        assert!(state.merge(bytes).is_err());
    }
    state.update(6., 2.).unwrap();
    assert_eq!(state.result(), Some(4.0));
}
