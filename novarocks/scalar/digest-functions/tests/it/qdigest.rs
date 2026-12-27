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

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use arrow_array::{
    ArrayRef, BinaryArray, Float32Array, Float64Array, Int64Array, ListArray,
    types::{Float32Type, Float64Type, Int64Type},
};
use arrow_schema::DataType;
use novarocks_digest_functions::DigestFunctions;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionIntrinsicRowError,
    FunctionValueType, FunctionVolatility, KernelEvaluationControl, KernelFailure,
    PreparedPureKernel, ScalarEvaluationInstance, Selection,
    authoring::row::kernel_reason,
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, installed_bundles,
        scalar::{
            ExpectedRow::{self, RowError, SqlNull, Value},
            ScalarCase, check_scalar,
        },
    },
};
use novarocks_scalar_types::ValueLogicalType;

// Trino 484 qdigest_agg(x, w, 0.05e0), with (x, w) = (2, 1), (9, 3), (7, 1).
const BIGINT: &[u8] = &[
    0, 154, 153, 153, 153, 153, 153, 169, 63, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0,
    0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 2, 0, 0, 0,
    0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 240, 63, 7, 0, 0, 0, 0, 0, 0, 128, 11, 0, 0, 0, 0, 0, 0, 0,
    0, 2, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 8, 64, 9, 0, 0, 0, 0, 0, 0, 128, 15, 0, 0, 0,
    0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 128,
];
const REAL: &[u8] = &[
    0, 154, 153, 153, 153, 153, 153, 169, 63, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 64, 0, 0, 0, 0, 0, 0, 16, 65, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0,
    64, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 224, 64, 0, 0, 0, 128, 95, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 64, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 8, 64, 0, 0, 16, 65, 0, 0, 0, 128, 99,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 64, 0, 0, 0, 128,
];
const DOUBLE: &[u8] = &[
    0, 154, 153, 153, 153, 153, 153, 169, 63, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 64, 0, 0, 0, 0, 0, 0, 34, 64, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0,
    0, 0, 0, 0, 192, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0, 0, 0, 0, 28, 192, 211, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 192, 0, 0, 0, 0, 0, 0, 0, 8, 64, 0, 0, 0, 0, 0, 0, 34, 192, 215,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 192,
];

fn arguments(domain: ValueLogicalType, second: &ArrayRef, nullable: bool) -> [FunctionArgument; 2] {
    [
        FunctionValueType::try_with_logical_type(DataType::Binary, nullable, domain).unwrap(),
        FunctionValueType::new(second.data_type().clone(), nullable),
    ]
    .map(|value_type| FunctionArgument::Value {
        value_type,
        constant: None,
    })
}

fn check(
    name: &str,
    domain: ValueLogicalType,
    first: ArrayRef,
    second: ArrayRef,
    expected: ArrayRef,
    rows: &[ExpectedRow<'_>],
) {
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let nullable = first.null_count() != 0 || second.null_count() != 0;
    let args = arguments(domain, &second, nullable);
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let runtime = [
        EvaluatedArgument::Column(&first),
        EvaluatedArgument::Column(&second),
    ];
    let inverse = name == "quantile_at_value";
    let result = FunctionValueType::new(expected.data_type().clone(), nullable || inverse);
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), rows);
    let successful = rows
        .iter()
        .enumerate()
        .filter_map(|(i, row)| matches!(row, Value).then_some(i))
        .collect::<Vec<_>>();
    if successful.len() < rows.len() {
        case.additional_selection = Some(&successful);
    }
    case.broadcast_sources = &[(0, 0)];
    let report = check_scalar(&case).unwrap();
    let effects = report.pair.call_effects();
    assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::MayRaise);
    assert_eq!(
        effects.value_stability,
        if inverse {
            FunctionVolatility::Volatile
        } else {
            FunctionVolatility::Immutable
        }
    );
    let selected = &report.pair.bound().selected.overload;
    let published = catalogue
        .public_function_overloads()
        .find(|row| row.name == name && row.overload_id == selected)
        .unwrap();
    assert!(published.deterministic);
}

#[test]
fn three_domains_preserve_their_result_types_and_weighted_ranks() {
    macro_rules! domain {
        ($sample:ident, $logical:ident, $array:ident, $ty:ident, $lo:literal, $mid:literal, $hi:literal, $outside:literal) => {{
            let digest: ArrayRef = Arc::new(BinaryArray::from(vec![$sample; 4]));
            let domain = ValueLogicalType::$logical;
            check(
                "value_at_quantile",
                domain,
                digest.clone(),
                Arc::new(Float64Array::from(vec![0.5, 0.0, 0.25, 1.0])),
                Arc::new($array::from(vec![$hi, $lo, $mid, $hi])),
                &[Value, Value, Value, Value],
            );
            check(
                "values_at_quantiles",
                domain,
                digest.clone(),
                Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
                    Some(vec![Some(1.0), None, Some(1.0), Some(0.0)]),
                    Some(vec![]),
                    Some(vec![Some(0.25)]),
                    Some(vec![Some(0.5), Some(0.0)]),
                ])),
                Arc::new(ListArray::from_iter_primitive::<$ty, _, _>([
                    Some(vec![Some($hi), Some($lo), Some($hi), Some($lo)]),
                    Some(vec![]),
                    Some(vec![Some($mid)]),
                    Some(vec![Some($hi), Some($lo)]),
                ])),
                &[Value, Value, Value, Value],
            );
            check(
                "quantile_at_value",
                domain,
                digest,
                Arc::new($array::from(vec![$mid, $outside, $lo, $hi])),
                Arc::new(Float64Array::from(vec![
                    Some(0.2),
                    None,
                    Some(0.),
                    Some(0.4),
                ])),
                &[Value, SqlNull, Value, Value],
            );
        }};
    }
    domain!(
        BIGINT,
        QDigestBigint,
        Int64Array,
        Int64Type,
        2_i64,
        7_i64,
        9_i64,
        10_i64
    );
    domain!(
        REAL,
        QDigestReal,
        Float32Array,
        Float32Type,
        2_f32,
        7_f32,
        9_f32,
        10_f32
    );
    domain!(
        DOUBLE,
        QDigestDouble,
        Float64Array,
        Float64Type,
        2_f64,
        7_f64,
        9_f64,
        10_f64
    );
}

const BAD_PAYLOAD: ExpectedRow<'static> = RowError {
    reason: DataFailureReason::Domain(kernel_reason::INVALID_QDIGEST),
    message: "Invalid qdigest binary payload",
    public_diagnostic: None,
};
const BAD_QUANTILE: ExpectedRow<'static> = RowError {
    reason: DataFailureReason::Domain(kernel_reason::INVALID_QDIGEST_QUANTILE),
    message: "quantile must be between [0,1]",
    public_diagnostic: None,
};

#[test]
fn array_late_failure_rolls_back_and_an_empty_array_still_decodes() {
    let bad = &[0][..];
    let digest = Arc::new(BinaryArray::from(vec![
        Some(BIGINT),
        Some(BIGINT),
        Some(bad),
        Some(BIGINT),
        None,
        Some(bad),
        Some(BIGINT),
    ]));
    let qs = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([
        Some(vec![Some(1.0)]),
        Some(vec![Some(1.0), Some(f64::NAN)]),
        Some(vec![]),
        Some(vec![Some(0.0), Some(0.5)]),
        Some(vec![Some(-1.0)]),
        None,
        Some(vec![None]),
    ]));
    let expected = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>([
        Some(vec![Some(9)]),
        None,
        None,
        Some(vec![Some(2), Some(9)]),
        None,
        None,
        Some(vec![Some(2)]),
    ]));
    check(
        "values_at_quantiles",
        ValueLogicalType::QDigestBigint,
        digest,
        qs,
        expected,
        &[
            Value,
            BAD_QUANTILE,
            BAD_PAYLOAD,
            Value,
            SqlNull,
            SqlNull,
            Value,
        ],
    );
}

#[test]
fn single_and_inverse_prioritize_decoding_and_propagate_root_nulls() {
    let bad = &[0][..];
    let digest: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(bad),
        Some(BIGINT),
        Some(BIGINT),
        Some(bad),
        Some(BIGINT),
    ]));
    let values: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(f64::NAN),
        Some(1.5),
        Some(0.0),
        None,
        Some(1.0),
    ]));
    check(
        "value_at_quantile",
        ValueLogicalType::QDigestBigint,
        digest.clone(),
        values,
        Arc::new(Int64Array::from(vec![None, None, Some(2), None, Some(9)])),
        &[BAD_PAYLOAD, BAD_QUANTILE, Value, SqlNull, Value],
    );
    check(
        "quantile_at_value",
        ValueLogicalType::QDigestBigint,
        digest,
        Arc::new(Int64Array::from(vec![
            Some(10),
            Some(10),
            Some(9),
            None,
            Some(7),
        ])),
        Arc::new(Float64Array::from(vec![
            None,
            None,
            Some(0.4),
            None,
            Some(0.2),
        ])),
        &[BAD_PAYLOAD, SqlNull, Value, SqlNull, Value],
    );
}

#[test]
fn inverse_observes_a_fresh_ticker_for_each_selected_row() {
    struct Clock(AtomicUsize);
    impl KernelEvaluationControl for Clock {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("unexpected wait")
        }
        fn monotonic_host_seconds(&self) -> Result<i64, KernelFailure> {
            let index = self.0.fetch_add(1, Ordering::Relaxed);
            Ok([140, 140, 140, 140, 140, 141][index])
        }
    }
    let mut bytes = BIGINT.to_vec();
    bytes[9..17].copy_from_slice(&0.01_f64.to_le_bytes());
    bytes[17..25].copy_from_slice(&80_i64.to_le_bytes());
    let digest: ArrayRef = Arc::new(BinaryArray::from(vec![bytes.as_slice(); 2]));
    let values: ArrayRef = Arc::new(Int64Array::from(vec![7, 7]));
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let args = arguments(ValueLogicalType::QDigestBigint, &values, false);
    let name = "quantile_at_value";
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let compile = CompileRecorder::new(None);
    let bound = call.bind(&compile).unwrap();
    let prepared = call.prepare_fresh(&bound, &compile).unwrap();
    let PreparedPureKernel::Scalar(prepared) = prepared.into_prepared() else {
        panic!("expected scalar QDigest kernel");
    };
    let host = Arc::new(CountingAllocator::new(1024 * 1024));
    {
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone()))
                .unwrap();
        assert!(!instance.permits_selected_row_reuse());
        let clock = Clock(AtomicUsize::new(0));
        let inputs = [
            EvaluatedArgument::Column(&digest),
            EvaluatedArgument::Column(&values),
        ];
        let rows = instance
            .evaluate(Selection::all(2), &inputs, &clock)
            .unwrap();
        assert!(rows.errors().is_empty());
        let output = rows
            .values()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(clock.0.load(Ordering::Relaxed), 6);
        assert!((output.value(0) - 0.2).abs() < 1e-14);
        assert!((output.value(1) - 0.2 * 0.01_f64.exp()).abs() < 1e-14);
    }
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn constant_digest_decodes_only_the_selected_ordinal() {
    use novarocks_functions::{ConstantPool, testkit::constants};
    use novarocks_scalar_types::CompilePhase;

    let digest = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        false,
        ValueLogicalType::QDigestBigint,
    )
    .unwrap();
    let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![&[0][..], BIGINT]));
    let pool = ConstantPool::try_new(
        Arc::new(digest.try_to_field("digest").unwrap()),
        digest.clone(),
        bytes.to_data(),
        constants::policy(),
        CompilePhase::FunctionSpecialization,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let selected = pool.value(1).unwrap();
    let args = [
        FunctionArgument::Value {
            value_type: digest,
            constant: Some(selected.clone()),
        },
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Float64, false),
            constant: None,
        },
    ];
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let name = "value_at_quantile";
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let qs: ArrayRef = Arc::new(Float64Array::from(vec![0.0, 0.25, 0.5, 1.0]));
    let expected: ArrayRef = Arc::new(Int64Array::from(vec![2, 7, 9, 9]));
    check_scalar(&ScalarCase::new(
        call,
        4,
        &[
            EvaluatedArgument::Constant(&selected),
            EvaluatedArgument::Column(&qs),
        ],
        &FunctionValueType::new(DataType::Int64, false),
        Some(&expected),
        &[Value, Value, Value, Value],
    ))
    .unwrap();
}
