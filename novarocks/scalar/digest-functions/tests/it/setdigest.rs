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

use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, Int64Array, MapArray,
    builder::{Int16Builder, Int64Builder, MapBuilder, MapFieldNames},
};
use arrow_schema::DataType;
use novarocks_digest_functions::DigestFunctions;
use novarocks_functions::{
    ConstantPool, DataFailureReason, EvaluatedArgument, FunctionArgument,
    FunctionIntrinsicRowError, FunctionValueType, FunctionVolatility, KernelFailure,
    PreparedPureKernel, ScalarEvaluationInstance, Selection,
    authoring::{FunctionNullBehavior, row::kernel_reason},
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder, Injection,
        constants, installed_bundles,
        scalar::{
            ExpectedRow::{self, RowError, SqlNull, Value},
            ScalarCase, ScalarReport, check_scalar,
        },
    },
};
use novarocks_scalar_types::{CompilePhase, ValueLogicalType};

// Trino 484 BIGINT samples for (7), (1,1,1,2,2), and (1,2,3).
const SEVEN: &[u8] = &[
    1, 8, 0, 0, 0, 2, 11, 1, 0, 129, 41, 225, 48, 0, 32, 0, 0, 1, 0, 0, 0, 178, 143, 127, 37, 147,
    41, 225, 48, 1, 0,
];
const REPEATED: &[u8] = &[
    1, 12, 0, 0, 0, 2, 11, 2, 0, 128, 3, 68, 0, 128, 32, 8, 222, 0, 32, 0, 0, 2, 0, 0, 0, 168, 192,
    118, 108, 160, 32, 8, 222, 74, 196, 5, 251, 183, 3, 68, 0, 2, 0, 3, 0,
];
const THREE: &[u8] = &[
    1, 16, 0, 0, 0, 2, 11, 3, 0, 128, 3, 68, 0, 0, 88, 61, 91, 128, 32, 8, 222, 0, 32, 0, 0, 3, 0,
    0, 0, 168, 192, 118, 108, 160, 32, 8, 222, 74, 196, 5, 251, 183, 3, 68, 0, 12, 139, 72, 178,
    57, 88, 61, 91, 1, 0, 1, 0, 1, 0,
];
const EMPTY: &[u8] = &[1, 4, 0, 0, 0, 2, 11, 0, 0, 0, 32, 0, 0, 0, 0, 0, 0];
const BAD_VERSION: ExpectedRow<'static> = RowError {
    reason: DataFailureReason::Domain(kernel_reason::INVALID_SETDIGEST),
    message: "Unexpected version",
    public_diagnostic: None,
};
const MISSING_SAMPLE: ExpectedRow<'static> = RowError {
    reason: DataFailureReason::Domain(kernel_reason::INVALID_SETDIGEST),
    message: "Range [9, 9 + 4) out of bounds for length 9",
    public_diagnostic: None,
};

fn digest_type(nullable: bool) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::Binary,
        nullable,
        ValueLogicalType::SetDigest,
    )
    .unwrap()
}

fn check(
    name: &str,
    inputs: &[ArrayRef],
    expected: ArrayRef,
    rows: &[ExpectedRow<'_>],
    selected: &[usize],
) -> ScalarReport {
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let args = inputs
        .iter()
        .map(|column| FunctionArgument::Value {
            value_type: digest_type(column.null_count() != 0),
            constant: None,
        })
        .collect::<Vec<_>>();
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let runtime = inputs
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let result = FunctionValueType::new(
        expected.data_type().clone(),
        inputs.iter().any(|column| column.null_count() != 0),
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
    assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
    for prepared in [report.pair.fresh(), report.pair.frozen()] {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected scalar SetDigest kernel");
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
fn cardinality_and_counts_distinguish_empty_null_and_incomplete_samples() {
    let inputs: [ArrayRef; 1] = [Arc::new(BinaryArray::from(vec![
        Some(&[0][..]),
        Some(REPEATED),
        Some(&EMPTY[..9]),
        Some(EMPTY),
        None,
        Some(SEVEN),
    ]))];
    let rows = [BAD_VERSION, Value, MISSING_SAMPLE, Value, SqlNull, Value];
    let selected = [1, 2, 3, 4, 5];
    check(
        "cardinality",
        &inputs,
        Arc::new(Int64Array::from(vec![
            None,
            Some(2),
            None,
            Some(0),
            None,
            Some(1),
        ])),
        &rows,
        &selected,
    );

    let mut counts = MapBuilder::new(
        Some(MapFieldNames {
            entry: "entries".to_owned(),
            key: "key".to_owned(),
            value: "value".to_owned(),
        }),
        Int64Builder::new(),
        Int16Builder::new(),
    );
    counts.append(false).unwrap();
    counts.keys().append_value(-2_447_670_524_089_286_488);
    counts.values().append_value(2);
    counts.keys().append_value(19_144_387_141_682_250);
    counts.values().append_value(3);
    counts.append(true).unwrap();
    counts.append(false).unwrap();
    counts.append(true).unwrap();
    counts.append(false).unwrap();
    counts.keys().append_value(3_522_142_095_546_486_706);
    counts.values().append_value(1);
    counts.append(true).unwrap();

    let report = check(
        "hash_counts",
        &inputs,
        Arc::new(counts.finish()),
        &rows,
        &selected,
    );
    for run in &report.runs[..2] {
        let map = run.values.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(map.value_offsets(), &[0, 2, 2, 2, 2, 3]);
        assert!(map.is_null(1) && map.is_valid(2) && map.is_null(3));
        assert_eq!(run.errors[0].selected_ordinal(), 1);
    }
    check_map_abort(&report);
}

#[test]
fn pair_readers_short_circuit_nulls_then_read_left_before_right() {
    let bad = Some(&[0][..]);
    let prefix = Some(&EMPTY[..9]);
    let one = Some(SEVEN);
    let two = Some(REPEATED);
    let inputs: [ArrayRef; 2] = [
        Arc::new(BinaryArray::from(vec![
            prefix, bad, None, two, bad, one, one, two,
        ])),
        Arc::new(BinaryArray::from(vec![
            bad,
            None,
            prefix,
            Some(THREE),
            one,
            prefix,
            one,
            one,
        ])),
    ];
    let rows = [
        MISSING_SAMPLE,
        SqlNull,
        SqlNull,
        Value,
        BAD_VERSION,
        MISSING_SAMPLE,
        Value,
        Value,
    ];
    let selected = [0, 2, 3, 5, 6, 7];
    check(
        "intersection_cardinality",
        &inputs,
        Arc::new(Int64Array::from(vec![
            None,
            None,
            None,
            Some(2),
            None,
            None,
            Some(1),
            Some(0),
        ])),
        &rows,
        &selected,
    );
    // Both of the first two signed union keys occur in both samples, even
    // though the full sets in row 3 have a Jaccard similarity of only 2/3.
    check(
        "jaccard_index",
        &inputs,
        Arc::new(Float64Array::from(vec![
            None,
            None,
            None,
            Some(1.0),
            None,
            None,
            Some(1.0),
            Some(0.0),
        ])),
        &rows,
        &selected,
    );
}

#[test]
fn selected_constant_keeps_its_setdigest_identity() {
    let digest = digest_type(false);
    let encoded: ArrayRef = Arc::new(BinaryArray::from(vec![&[0][..], REPEATED]));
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
    let args = [
        FunctionArgument::Value {
            value_type: digest.clone(),
            constant: Some(selected.clone()),
        },
        FunctionArgument::Value {
            value_type: digest,
            constant: None,
        },
    ];
    let catalogue = installed_bundles(&[&DigestFunctions]);
    let name = "intersection_cardinality";
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let right: ArrayRef = Arc::new(BinaryArray::from(vec![THREE, &[0][..], SEVEN, THREE]));
    let expected: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), None, Some(0), Some(2)]));
    check_scalar(&ScalarCase::new(
        call,
        4,
        &[
            EvaluatedArgument::Constant(&selected),
            EvaluatedArgument::Column(&right),
        ],
        &FunctionValueType::new(DataType::Int64, false),
        Some(&expected),
        &[Value, BAD_VERSION, Value, Value],
    ))
    .unwrap();
}

// Span multiple work checkpoints while emitting the second map. Refuse each
// callback in turn, including those between a key and its count.
fn check_map_abort(report: &ScalarReport) {
    let mut sample = EMPTY[..13].to_vec();
    let n = 128_i32;
    sample.extend_from_slice(&n.to_le_bytes());
    for key in 0..n {
        sample.extend_from_slice(&i64::from(key).to_le_bytes());
    }
    for _ in 0..n {
        sample.extend_from_slice(&1_i16.to_le_bytes());
    }
    let column: ArrayRef = Arc::new(BinaryArray::from(vec![SEVEN, sample.as_slice()]));
    let args = [EvaluatedArgument::Column(&column)];
    for prepared in [report.pair.fresh(), report.pair.frozen()] {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected scalar hash_counts kernel");
        };
        let evaluate = |control: &EvaluationRecorder| {
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let result = instance
                .evaluate(Selection::all(2), &args, control)
                .map(|output| {
                    assert!(output.errors().is_empty());
                    let map = output.values().as_any().downcast_ref::<MapArray>().unwrap();
                    assert_eq!(map.value_offsets(), &[0, 1, n + 1]);
                });
            drop(instance);
            assert_eq!(host.outstanding(), 0);
            result
        };
        let baseline = EvaluationRecorder::new(false, None);
        evaluate(&baseline).unwrap();
        let trace = baseline.snapshot();
        assert!(!trace.injectable_positions().is_empty());
        for position in trace.injectable_positions() {
            let control = EvaluationRecorder::new(
                false,
                Some(Injection {
                    position,
                    cause: KernelFailure::Cancelled,
                }),
            );
            assert_eq!(evaluate(&control), Err(KernelFailure::Cancelled));
            let stopped = control.snapshot();
            assert!(stopped.violation.is_none());
            assert!(stopped.matches_prefix(trace.prefix_at(position).unwrap()));
        }
    }
}
