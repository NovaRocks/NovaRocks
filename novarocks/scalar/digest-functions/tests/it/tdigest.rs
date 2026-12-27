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

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, Float64Array, ListArray, types::Float64Type};
use arrow_schema::DataType;
use novarocks_digest_functions::DigestFunctions;
use novarocks_functions::{
    ConstantPool, DataFailureReason, EvaluatedArgument, FunctionArgument,
    FunctionIntrinsicRowError, FunctionValueType, FunctionVolatility, KernelFailure,
    PreparedPureKernel, ScalarEvaluationInstance, Selection,
    authoring::row::kernel_reason,
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder, constants,
        installed_bundles,
        scalar::{
            ExpectedRow::{self, RowError, SqlNull, Value},
            ScalarCase, ScalarReport, check_scalar,
        },
    },
};
use novarocks_scalar_types::{CompilePhase, ValueLogicalType};

// Trino 484 tdigest_agg(7e0) and tdigest_agg(x, 1.5e0) for x in (3, 7).
const SINGLE: &[u8] = &[
    0, 0, 0, 0, 0, 0, 0, 28, 64, 0, 0, 0, 0, 0, 0, 28, 64, 0, 0, 0, 0, 0, 0, 89, 64, 0, 0, 0, 0, 0,
    0, 240, 63, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 28, 64, 0, 0, 0, 0, 0, 0, 240, 63,
];
const WEIGHTED: &[u8] = &[
    0, 0, 0, 0, 0, 0, 0, 8, 64, 0, 0, 0, 0, 0, 0, 28, 64, 0, 0, 0, 0, 0, 0, 89, 64, 0, 0, 0, 0, 0,
    0, 8, 64, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 64, 0, 0, 0, 0, 0, 0, 28, 64, 0, 0, 0, 0, 0, 0, 248,
    63, 0, 0, 0, 0, 0, 0, 248, 63,
];
const RANGE: ExpectedRow<'static> = RowError {
    reason: DataFailureReason::Domain(kernel_reason::INVALID_TDIGEST_QUANTILE),
    message: "quantiles should be in [0, 1] range",
    public_diagnostic: None,
};
const ORDER: ExpectedRow<'static> = RowError {
    reason: DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT),
    message: "percentiles must be sorted in increasing order",
    public_diagnostic: None,
};
const MALFORMED: ExpectedRow<'static> = RowError {
    reason: DataFailureReason::Domain(kernel_reason::INVALID_TDIGEST),
    message: "Truncated TDigest header",
    public_diagnostic: None,
};

fn check(
    name: &str,
    digest: ArrayRef,
    qs: ArrayRef,
    expected: ArrayRef,
    rows: &[ExpectedRow<'_>],
    selected: &[usize],
) -> ScalarReport {
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let digest_type = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        digest.null_count() != 0,
        ValueLogicalType::TDigest,
    )
    .unwrap();
    let args = [
        FunctionArgument::Value {
            value_type: digest_type,
            constant: None,
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(qs.data_type().clone(), qs.null_count() != 0),
            constant: None,
        },
    ];
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let runtime = [
        EvaluatedArgument::Column(&digest),
        EvaluatedArgument::Column(&qs),
    ];
    let result = FunctionValueType::new(
        expected.data_type().clone(),
        digest.null_count() != 0 || qs.null_count() != 0,
    );
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), rows);
    case.primary_selection = Some(selected);
    let successful = rows
        .iter()
        .enumerate()
        .filter_map(|(i, row)| matches!(row, Value).then_some(i))
        .collect::<Vec<_>>();
    case.additional_selection = Some(&successful);
    let report = check_scalar(&case).unwrap();
    let effects = report.pair.call_effects();
    assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::MayRaise);
    assert_eq!(effects.value_stability, FunctionVolatility::Immutable);
    let selected_id = &report.pair.bound().selected.overload;
    let published = catalogue
        .public_function_overloads()
        .find(|row| row.name == name && row.overload_id == selected_id)
        .unwrap();
    assert!(published.deterministic);
    assert!(published.argument_types.starts_with("tdigest, "));
    assert!(published.description.contains("the tdigest"));

    for prepared in [report.pair.fresh(), report.pair.frozen()] {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected scalar TDigest kernel");
        };
        let host = Arc::new(CountingAllocator::new(0));
        let result = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(host.clone()),
        )
        .and_then(|mut instance| {
            instance
                .evaluate(
                    Selection::all(rows.len()),
                    &runtime,
                    &EvaluationRecorder::new(false, None),
                )
                .map(drop)
        });
        assert!(matches!(result, Err(KernelFailure::ResourceExhausted)));
        assert_eq!(host.outstanding(), 0);
    }
    report
}

#[test]
fn point_queries_check_only_selected_non_null_rows() {
    let broken = &[0][..];
    let digest = Arc::new(BinaryArray::from(vec![
        Some(WEIGHTED),
        Some(SINGLE),
        Some(broken),
        None,
        Some(WEIGHTED),
        Some(broken),
        Some(WEIGHTED),
    ]));
    let qs = Arc::new(Float64Array::from(vec![
        Some(0.6875),
        Some(f64::NAN),
        None,
        Some(2.0),
        Some(2.0),
        Some(0.5),
        Some(0.5),
    ]));
    let expected = Arc::new(Float64Array::from(vec![
        Some(7.0),
        Some(7.0),
        None,
        None,
        None,
        None,
        Some(5.0),
    ]));
    check(
        "value_at_quantile",
        digest,
        qs,
        expected,
        &[Value, Value, SqlNull, SqlNull, RANGE, MALFORMED, Value],
        &[1, 3, 4, 6],
    );
}

fn list(rows: impl IntoIterator<Item = Option<Vec<Option<f64>>>>) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(rows))
}

#[test]
fn array_checks_order_before_range_and_resets_the_cursor_after_each_row() {
    let digest = Arc::new(BinaryArray::from(vec![WEIGHTED; 8]));
    let qs = list([
        Some(vec![Some(1.0)]), // Skip this child to exercise a nonzero initial offset.
        Some(vec![Some(0.5), Some(0.6875)]),
        Some(vec![Some(2.0), Some(0.0)]),
        Some(vec![Some(0.6875)]),
        Some(vec![Some(0.0), Some(2.0)]),
        Some(vec![None, Some(0.5), Some(0.5)]),
        Some(vec![]),
        None,
        Some(vec![Some(1.0)]),
    ])
    .slice(1, 8);
    let expected = list([
        Some(vec![Some(5.0), Some(6.5)]),
        None,
        Some(vec![Some(7.0)]),
        None,
        Some(vec![Some(3.0), Some(5.0), Some(5.0)]),
        Some(vec![]),
        None,
        Some(vec![Some(7.0)]),
    ]);
    let report = check(
        "values_at_quantiles",
        digest,
        qs,
        expected,
        &[Value, ORDER, Value, RANGE, Value, Value, SqlNull, Value],
        &[0, 1, 3, 4, 6, 7],
    );
    // Neither a descending nor an out-of-range row may retain child values.
    for run in &report.runs[..2] {
        let values = run.values.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(values.value_offsets(), &[0, 2, 2, 2, 5, 5, 6]);
        assert_eq!(run.errors[0].selected_ordinal(), 1);
        assert_eq!(run.errors[1].selected_ordinal(), 2);
    }
}

#[test]
fn constant_digest_and_array_respect_java_order_for_signed_zero_and_nan() {
    let digest = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        false,
        ValueLogicalType::TDigest,
    )
    .unwrap();
    let encoded: ArrayRef = Arc::new(BinaryArray::from(vec![&[0][..], SINGLE]));
    let pool = ConstantPool::try_new(
        Arc::new(digest.try_to_field("digest").unwrap()),
        digest.clone(),
        encoded.to_data(),
        constants::policy(),
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let selected = pool.value(1).unwrap();
    let qs = list([
        Some(vec![Some(-0.0), Some(0.0)]),
        Some(vec![Some(0.0), Some(-0.0)]),
        Some(vec![Some(f64::NAN), Some(0.0)]),
        Some(vec![Some(0.0), Some(f64::NAN)]),
        Some(vec![Some(f64::NAN), Some(f64::NAN)]),
    ]);
    let args = [
        FunctionArgument::Value {
            value_type: digest,
            constant: Some(selected.clone()),
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(qs.data_type().clone(), false),
            constant: None,
        },
    ];
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let name = "values_at_quantiles";
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let sevens = Some(vec![Some(7.0), Some(7.0)]);
    let expected = list([sevens.clone(), None, None, sevens.clone(), sevens]);
    check_scalar(&ScalarCase::new(
        call,
        5,
        &[
            EvaluatedArgument::Constant(&selected),
            EvaluatedArgument::Column(&qs),
        ],
        &FunctionValueType::new(expected.data_type().clone(), false),
        Some(&expected),
        &[Value, ORDER, ORDER, Value, Value],
    ))
    .unwrap();
}
