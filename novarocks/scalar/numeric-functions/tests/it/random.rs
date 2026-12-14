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

use super::support::{Control, arguments, catalogue, error, instance};
use arrow_array::{Array, ArrayRef, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument,
    FunctionIntrinsicRowError::{MayRaise, NoRowError},
    FunctionValueType, FunctionVolatility, Selection,
    authoring::{FunctionInstanceState, row::kernel_reason::INVALID_FUNCTION_ARGUMENT},
    testkit::{
        CallBinding, CallCase,
        scalar::{
            ExpectedRow::{SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use std::sync::Arc;

fn in_range(actual: &dyn Array, row: usize, expected: &dyn Array, source: usize) -> bool {
    macro_rules! compare {
        ($ty:ty) => {{
            let bound = expected
                .as_any()
                .downcast_ref::<$ty>()
                .unwrap()
                .value(source);
            let value = actual.as_any().downcast_ref::<$ty>().unwrap().value(row);
            (0..bound).contains(&value)
        }};
    }
    match expected.data_type() {
        DataType::Int8 => compare!(Int8Array),
        DataType::Int16 => compare!(Int16Array),
        DataType::Int32 => compare!(Int32Array),
        DataType::Int64 => compare!(Int64Array),
        DataType::Float64 => (0.0..1.0).contains(
            &actual
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(row),
        ),
        _ => panic!("unexpected random result type"),
    }
}

#[test]
fn both_names_sample_valid_rows_in_fresh_and_frozen_instances() {
    let invalid = error(
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        "Bound must be positive",
    );
    for name in ["rand", "random"] {
        macro_rules! bounded {
            ($array:ty) => {
                (
                    vec![Arc::new(<$array>::from(vec![
                        Some(-2),
                        Some(1),
                        None,
                        Some(0),
                        Some(5),
                    ])) as ArrayRef],
                    Arc::new(<$array>::from(vec![None, Some(1), None, None, Some(5)])) as ArrayRef,
                    vec![invalid.clone(), Value, SqlNull, invalid.clone(), Value],
                )
            };
        }
        for (inputs, expected, rows) in [
            (
                vec![],
                Arc::new(Float64Array::from(vec![1.0; 64])) as ArrayRef,
                vec![Value; 64],
            ),
            bounded!(Int8Array),
            bounded!(Int16Array),
            bounded!(Int32Array),
            bounded!(Int64Array),
        ] {
            let args = arguments(&inputs);
            let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
            let runtime = inputs
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>();
            let bounded = !inputs.is_empty();
            let result = FunctionValueType::new(expected.data_type().clone(), bounded);
            let mut case =
                ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), &rows);
            case.compare_values = Some(in_range);
            let report = check_scalar(&case).unwrap();
            let effects = report.pair.call_effects();
            assert_eq!(effects.value_stability, FunctionVolatility::Volatile);
            assert_eq!(
                effects.instance_state,
                FunctionInstanceState::ScalarInstance
            );
            assert!(effects.observable_effects.rng_sampling);
            assert_eq!(
                effects.own_row_error,
                if bounded { MayRaise } else { NoRowError }
            );
            for prepared in [report.pair.fresh(), report.pair.frozen()] {
                let mut kernel = instance(prepared.prepared());
                assert!(!kernel.permits_selected_row_reuse());
                assert!(!kernel.supports_scalar_broadcast(0));
                // Volatile calls skip the testkit's repeated-result comparison. Run
                // both representations explicitly through both preparation routes.
                let empty = Selection::try_sparse(rows.len(), &[]).unwrap();
                let empty_output = kernel.evaluate(empty, &runtime, &Control).unwrap();
                assert!(empty_output.values().is_empty() && empty_output.errors().is_empty());
                let selection = Selection::try_sparse(rows.len(), &[1, 2, 3, 4]).unwrap();
                let selected = inputs
                    .iter()
                    .map(|input| {
                        novarocks_functions::SelectedValues::try_new(
                            selection,
                            input.data_type(),
                            input.slice(1, 4),
                            Box::default(),
                        )
                        .unwrap()
                    })
                    .collect::<Vec<_>>();
                let compact = selected
                    .iter()
                    .map(EvaluatedArgument::SelectedColumn)
                    .collect::<Vec<_>>();
                for arguments in [&runtime, &compact] {
                    let output = kernel.evaluate(selection, arguments, &Control).unwrap();
                    if bounded {
                        assert_eq!(output.errors().len(), 1);
                        assert_eq!(output.errors()[0].selected_ordinal(), 2);
                        assert!(output.values().is_null(1) && output.values().is_null(2));
                    } else {
                        assert!(output.errors().is_empty())
                    }
                    for (ordinal, row) in selection.iter().enumerate() {
                        if !expected.is_null(row) {
                            assert!(in_range(
                                output.values().as_ref(),
                                ordinal,
                                expected.as_ref(),
                                row
                            ));
                        }
                    }
                }
            }
        }
    }
}
