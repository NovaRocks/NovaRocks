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

use arrow_array::{Array, ArrayRef, Float64Array, ListArray, types::Float64Type};
use arrow_schema::DataType;
use novarocks_functions::authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionValueType,
    testkit::{
        CallBinding, CallCase,
        scalar::{ExpectedRow, RunShape, ScalarCase, check_scalar},
    },
};
use std::sync::Arc;

fn vectors(rows: Vec<Option<Vec<Option<f64>>>>) -> ArrayRef {
    let values = ListArray::from_iter_primitive::<Float64Type, _, _>(rows);
    Arc::new(values.slice(1, values.len() - 1))
}

fn error(message: &str) -> ExpectedRow<'_> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}

#[test]
fn vectors_check_sparse_pairing_nulls_and_error_order() {
    use ExpectedRow::{SqlNull, Value};
    let catalogue = super::support::catalogue();
    let base = Some(vec![Some(3.), Some(4.)]);
    let target = Some(vec![Some(6.), Some(8.)]);
    let left = vectors(vec![
        base.clone(),
        base.clone(),
        Some(vec![None, Some(3.)]),
        Some(vec![None]),
        Some(vec![None]),
        Some(vec![]),
        base.clone(),
        None,
    ]);
    let right = vectors(vec![
        target.clone(),
        target.clone(),
        Some(vec![Some(4.), Some(3.)]),
        Some(vec![Some(0.)]),
        target.clone(),
        Some(vec![]),
        target.clone(),
        target,
    ]);
    for nullable in [false, true] {
        let count = if nullable { 7 } else { 6 };
        let arrays = [left.slice(0, count), right.slice(0, count)];
        let arguments = arrays.each_ref().map(|a| FunctionArgument::Value {
            value_type: FunctionValueType::new(a.data_type().clone(), nullable),
            constant: None,
        });
        let runtime = arrays.each_ref().map(EvaluatedArgument::Column);
        let length = "The arguments must have the same length";
        for (name, values, rows) in [
            (
                "euclidean_distance",
                [Some(5.), Some(4.), Some(0.), None, Some(0.), Some(5.), None],
                [Value, Value, Value, error(length), Value, Value, SqlNull],
            ),
            (
                "dot_product",
                [
                    Some(50.),
                    Some(9.),
                    Some(0.),
                    None,
                    Some(0.),
                    Some(50.),
                    None,
                ],
                [Value, Value, Value, error(length), Value, Value, SqlNull],
            ),
            (
                "cosine_distance",
                [Some(0.), None, None, None, None, Some(0.), None],
                [
                    Value,
                    SqlNull,
                    SqlNull,
                    error(length),
                    error("Vector magnitude cannot be zero"),
                    Value,
                    SqlNull,
                ],
            ),
            (
                "cosine_similarity",
                [Some(1.), None, None, None, None, Some(1.), None],
                [
                    Value,
                    SqlNull,
                    SqlNull,
                    error(length),
                    error("Vector magnitude cannot be zero"),
                    Value,
                    SqlNull,
                ],
            ),
        ] {
            let call = CallCase::scalar(name, catalogue, CallBinding::User(name), &arguments);
            let ty =
                FunctionValueType::new(DataType::Float64, nullable || name.starts_with("cosine_"));
            let expected: ArrayRef = Arc::new(Float64Array::from(values[..count].to_vec()));
            let mut case =
                ScalarCase::new(call, count, &runtime, &ty, Some(&expected), &rows[..count]);
            case.primary_selection = Some(&[0, 1, 3, 5]);
            case.broadcast_sources = &[(0, 5), (1, 1)];
            case.additional_selection = Some(&[0, 1, 5]);
            let report = check_scalar(&case).unwrap();
            assert!(!report.evaluation_replays.is_empty());
            assert!(report.skipped.is_empty(), "{:?}", report.skipped);
            for argument in [0, 1] {
                assert!(report.runs.iter().any(|run| {
                    matches!(run.context.shape, Some(RunShape::BroadcastScalar { argument: index, .. }) if index == argument)
                }));
            }
        }
    }
}

#[test]
fn vector_final_nonfinite_results_preserve_ieee_values() {
    use super::support::{Control, arguments, prepare};
    use novarocks_functions::Selection;
    let input = vectors(vec![None, Some(vec![Some(f64::INFINITY)])]);
    for name in ["cosine_similarity", "euclidean_distance", "cosine_distance"] {
        let mut instance = prepare(name, &arguments(&[input.clone(), input.clone()]));
        let args = [EvaluatedArgument::Column(&input); 2];
        let output = instance
            .evaluate(Selection::all(1), &args, &Control)
            .unwrap();
        assert!(output.errors().is_empty());
        assert!(
            output
                .values()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
                .is_nan()
        );
    }
}

#[test]
fn vector_output_refunds_the_original_host_after_the_last_alias() {
    use super::support::{Control, arguments, catalogue};
    use novarocks_functions::{
        KernelFailure, PreparedPureKernel, ScalarEvaluationInstance, Selection,
        testkit::CountingAllocator,
    };
    let pair = Some(vec![Some(3.), Some(4.)]);
    let inputs = [
        vectors(vec![
            None,
            None,
            pair.clone(),
            Some(vec![]),
            Some(vec![None, Some(3.)]),
        ]),
        vectors(vec![
            None,
            None,
            Some(vec![Some(6.), Some(8.)]),
            pair.clone(),
            Some(vec![Some(4.), Some(3.)]),
        ]),
    ];
    let args = arguments(&inputs);
    let runtime = inputs.each_ref().map(EvaluatedArgument::Column);
    for name in [
        "cosine_similarity",
        "euclidean_distance",
        "cosine_distance",
        "dot_product",
    ] {
        let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
        let bound = call.bind(&Control).unwrap();
        let prepared = call.prepare_fresh(&bound, &Control).unwrap();
        let PreparedPureKernel::Scalar(kernel) = prepared.into_prepared() else {
            panic!()
        };
        for budget in [0, 64 * 1024] {
            let host = Arc::new(CountingAllocator::new(budget));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let output = instance.evaluate(
                Selection::try_sparse(4, &[1, 2, 3]).unwrap(),
                &runtime,
                &Control,
            );
            if budget == 0 {
                assert!(matches!(output, Err(KernelFailure::ResourceExhausted)));
            } else {
                let output = output.unwrap();
                assert_eq!(output.errors().len(), 1);
                assert_eq!(output.errors()[0].selected_ordinal(), 1);
                let expected = match name {
                    "cosine_similarity" => [Some(1.), None, None],
                    "cosine_distance" => [Some(0.), None, None],
                    "dot_product" => [Some(50.), None, Some(9.)],
                    _ => [Some(5.), None, Some(4.)],
                };
                assert_eq!(
                    output.values().to_data(),
                    Float64Array::from(expected.to_vec()).to_data()
                );
                let alias = output.values().clone();
                drop(output);
                drop(instance);
                assert!(host.outstanding() > 0);
                drop(alias);
            }
            assert_eq!(host.outstanding(), 0);
            let (reserved, refunded) = host.reservation_totals();
            assert_eq!(reserved, refunded);
        }
    }
}

#[test]
fn dense_vectors_ignore_hidden_values_and_preserve_ieee_order() {
    use super::support::{Control, arguments, prepare};
    use novarocks_functions::Selection;
    for hidden in [42., f64::NAN] {
        let values = Float64Array::new(
            vec![hidden, 3., hidden, -0.0].into(),
            Some(vec![false, true, false, true].into()),
        );
        let left: ArrayRef = Arc::new(ListArray::new(
            Arc::new(arrow_schema::Field::new("item", DataType::Float64, true)),
            arrow_buffer::OffsetBuffer::new(vec![0, 2, 3, 4].into()),
            Arc::new(values),
            None,
        ));
        let right = vectors(vec![
            None,
            Some(vec![Some(1.), Some(4.)]),
            Some(vec![Some(f64::INFINITY)]),
            Some(vec![Some(1.)]),
        ]);
        for pair in [[left.clone(), right.clone()], [right, left]] {
            let mut kernel = prepare("dot_product", &arguments(&pair));
            let runtime = pair.each_ref().map(EvaluatedArgument::Column);
            let result = kernel
                .evaluate(Selection::all(3), &runtime, &Control)
                .unwrap();
            assert!(result.errors().is_empty());
            let values = result
                .values()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert_eq!(values.null_count(), 0);
            assert_eq!(values.value(0), 12.);
            assert!(values.value(1).is_nan());
            assert_eq!(values.value(2).to_bits(), 0);
        }
    }
    let large = 2f64.powi(300);
    let small = 2f64.powi(-300);
    let tiny = 2f64.powi(-600);
    let rows = |xs: [f64; 4]| {
        vectors(
            std::iter::once(None)
                .chain(xs.map(|x| Some(vec![Some(x)])))
                .collect(),
        )
    };
    let pair = [
        rows([large, small, tiny, -0.]),
        rows([large, small, 1., 1.]),
    ];
    let mut kernel = prepare("cosine_distance", &arguments(&pair));
    let runtime = pair.each_ref().map(EvaluatedArgument::Column);
    let result = kernel
        .evaluate(Selection::all(4), &runtime, &Control)
        .unwrap();
    assert_eq!(
        result.values().to_data(),
        Float64Array::from(vec![Some(1.), Some(f64::NEG_INFINITY), None, None]).to_data()
    );
    assert_eq!(
        result
            .errors()
            .iter()
            .map(|e| e.selected_ordinal())
            .collect::<Vec<_>>(),
        [2, 3]
    );
}
