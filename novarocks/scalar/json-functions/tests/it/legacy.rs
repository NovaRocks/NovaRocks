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
use arrow_array::{BooleanArray, Int64Array};

fn path() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::JsonPath,
    )
    .unwrap()
}

fn kernel(name: &str, types: &[FunctionValueType]) -> Arc<dyn PreparedScalarKernel> {
    let args = arguments(types);
    let call = CallCase::scalar(name, catalog(), CallBinding::User(name), &args);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    let pair = PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    let PreparedPureKernel::Scalar(kernel) = pair.frozen().prepared() else {
        panic!("expected scalar")
    };
    assert_eq!(
        kernel
            .contract()
            .value_argument_types()
            .cloned()
            .collect::<Vec<_>>(),
        types
    );
    assert_eq!(
        pair.call_effects().null_behavior,
        FunctionNullBehavior::Strict
    );
    Arc::clone(kernel)
}

#[test]
fn legacy_json_eighteen_selected_ports_prepare_and_rebind() {
    for doc in [ty(DataType::Utf8), json(true)] {
        for name in ["is_json_scalar", "json_array_length"] {
            let _ = kernel(name, std::slice::from_ref(&doc));
        }
        for name in ["json_size", "json_extract_scalar"] {
            let _ = kernel(name, &[doc.clone(), path()]);
        }
        let _ = kernel("json_array_get", &[doc.clone(), ty(DataType::Int64)]);
        for arg in [
            DataType::Boolean,
            DataType::Int64,
            DataType::Float64,
            DataType::Utf8,
        ] {
            let _ = kernel("json_array_contains", &[doc.clone(), ty(arg)]);
        }
    }
    for actual in [json(true), ty(DataType::LargeBinary), ty(DataType::Binary)] {
        let args = arguments(&[json(true), actual]);
        let call = CallCase::scalar(
            "json_size",
            catalog(),
            CallBinding::User("json_size"),
            &args,
        );
        assert!(call.bind(&CompileRecorder::new(None)).is_err());
    }
}

fn run(name: &str, types: &[FunctionValueType], columns: &[ArrayRef]) -> ArrayRef {
    let args = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let (result, errors) = evaluate(kernel(name, types), Selection::all(columns[0].len()), &args);
    assert!(errors.is_empty(), "{errors:?}");
    result
}

#[test]
fn legacy_json_array_get_stops_at_the_selected_item_and_keeps_its_number() {
    let digits = "9".repeat(210);
    let large = format!("[{digits}]");
    let inputs = StringArray::from(vec![
        "[1,",
        "[1,",
        "[17,33]",
        "[17,33]",
        r#"["x"]"#,
        "[null]",
        "[-0]",
        "[1e+0099]",
        &large,
        "[[1e+0099]]",
    ]);
    let offsets = Int64Array::from(vec![0, -1, -1, i64::MIN, 0, 0, 0, 0, 0, 0]);
    let out = run(
        "json_array_get",
        &[ty(DataType::Utf8), ty(DataType::Int64)],
        &[Arc::new(inputs), Arc::new(offsets)],
    );
    let formatted = texts(&out);
    assert_eq!(
        formatted.iter().map(Option::as_deref).collect::<Vec<_>>(),
        [
            Some("1"),
            None,
            Some("33"),
            None,
            Some(r#""x""#),
            None,
            Some("-0"),
            Some("1e+0099"),
            Some(digits.as_str()),
            Some("[1.0E99]")
        ]
    );
}

#[test]
fn legacy_json_path_follows_the_current_node_kind() {
    let docs = vec![
        Some(r#"{"0":[true]}"#),
        Some("[null]"),
        Some("{}"),
        Some(r#"{"0":1,"0":2}"#),
    ];
    let paths = LargeBinaryArray::from_iter_values(["$.0", "$[0]", "$[0]", "$"]);
    for (ty, values) in [
        (
            ty(DataType::Utf8),
            Arc::new(StringArray::from(docs.clone())) as ArrayRef,
        ),
        (json(true), parse(docs)),
    ] {
        let out = run(
            "json_size",
            &[ty, path()],
            &[values, Arc::new(paths.clone())],
        );
        assert_eq!(
            out.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [Some(1), Some(0), None, Some(2)]
        );
    }
}

#[test]
fn legacy_json_errors_and_cancel_are_distinct() {
    let values: ArrayRef = Arc::new(StringArray::from(vec!["null", "1 2", "[]"]));
    let (out, errors) = unary_legacy(&values);
    assert_eq!(errors.len(), 1);
    assert_eq!(
        out.as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(true), None, Some(false)]
    );
    let input = format!("[{}1]", "0,".repeat(32768));
    let array: ArrayRef = Arc::new(StringArray::from(vec![input.as_str()]));
    let index: ArrayRef = Arc::new(Int64Array::from(vec![-1]));
    check_cancel(
        kernel("json_array_get", &[ty(DataType::Utf8), ty(DataType::Int64)]),
        &[
            EvaluatedArgument::Column(&array),
            EvaluatedArgument::Column(&index),
        ],
    );
}
fn unary_legacy(values: &ArrayRef) -> (ArrayRef, Vec<RowDataError>) {
    evaluate(
        kernel("is_json_scalar", &[ty(DataType::Utf8)]),
        Selection::all(values.len()),
        &[EvaluatedArgument::Column(values)],
    )
}

#[test]
fn legacy_json_selected_rows_match_the_declared_output_and_skip_nulls() {
    use novarocks_functions::testkit::scalar::{
        ExpectedRow::{SqlNull, Value},
        ScalarCase, check_scalar,
    };
    let docs: ArrayRef = Arc::new(StringArray::from(vec![
        Some("[1,2]"),
        Some("[true]"),
        None,
        Some("[]"),
        Some("["),
    ]));
    let paths: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values([
        "$", "$[0]", "$", "$", "$",
    ]));
    let needle: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 1, 1, 1]));
    let offsets: ArrayRef = Arc::new(Int64Array::from(vec![0, 0, 0, 0, 0]));
    let check = |name: &str,
                 extra: Option<(FunctionValueType, &ArrayRef)>,
                 result: FunctionValueType,
                 expected: ArrayRef| {
        let mut types = vec![ty(DataType::Utf8)];
        let mut runtime = vec![EvaluatedArgument::Column(&docs)];
        if let Some((ty, array)) = extra {
            types.push(ty);
            runtime.push(EvaluatedArgument::Column(array));
        }
        let args = arguments(&types);
        let call = CallCase::scalar(name, catalog(), CallBinding::User(name), &args);
        let rows = (0..expected.len())
            .map(|i| if expected.is_null(i) { SqlNull } else { Value })
            .collect::<Vec<_>>();
        let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), &rows);
        case.additional_selection = Some(&[1, 2, 4]);
        check_scalar(&case).unwrap();
    };
    check(
        "json_array_get",
        Some((ty(DataType::Int64), &offsets)),
        json(true),
        parse(vec![Some("1"), Some("true"), None, None, None]),
    );
    check(
        "json_array_contains",
        Some((ty(DataType::Int64), &needle)),
        ty(DataType::Boolean),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(false),
            None,
        ])),
    );
    check(
        "json_array_length",
        None,
        ty(DataType::Int64),
        Arc::new(Int64Array::from(vec![
            Some(2),
            Some(1),
            None,
            Some(0),
            None,
        ])),
    );
    check(
        "json_size",
        Some((path(), &paths)),
        ty(DataType::Int64),
        Arc::new(Int64Array::from(vec![
            Some(2),
            Some(0),
            None,
            Some(0),
            None,
        ])),
    );
    check(
        "json_extract_scalar",
        Some((path(), &paths)),
        ty(DataType::Utf8View),
        Arc::new(StringViewArray::from(vec![
            None,
            Some("true"),
            None,
            None,
            None,
        ])),
    );
    let docs = parse(vec![Some("[]"), Some("null"), None, Some("1"), Some("{}")]);
    let args = arguments(&[json(true)]);
    let call = CallCase::scalar(
        "is_json_scalar",
        catalog(),
        CallBinding::User("is_json_scalar"),
        &args,
    );
    let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(false),
        Some(true),
        None,
        Some(true),
        Some(false),
    ]));
    check_scalar(&ScalarCase::new(
        call,
        5,
        &[EvaluatedArgument::Column(&docs)],
        &ty(DataType::Boolean),
        Some(&expected),
        &[Value, Value, SqlNull, Value, Value],
    ))
    .unwrap();
}

#[test]
fn jsonpath_wrong_identity_and_invalid_payload_are_not_missing_members() {
    use novarocks_functions::FunctionArgumentType;
    use novarocks_scalar_types::FunctionArgumentTypes;
    let doc = ty(DataType::Utf8);
    let args = arguments(&[doc.clone(), path()]);
    let call = CallCase::scalar(
        "json_size",
        catalog(),
        CallBinding::User("json_size"),
        &args,
    );
    let control = CompileRecorder::new(None);
    let mut bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    Arc::make_mut(&mut bound.selected).argument_types =
        FunctionArgumentTypes::from_pure_boxed(Box::new([
            FunctionArgumentType::Value(doc.clone()),
            FunctionArgumentType::Value(ty(DataType::LargeBinary)),
        ]));
    assert!(
        call.prepare_frozen(&bound, fresh.call_contract().effects(), &control)
            .is_err()
    );

    let kernel = kernel("json_size", &[doc, path()]);
    let input: ArrayRef = Arc::new(StringArray::from(vec!["[]"]));
    for malformed in [b"bad".as_slice(), b"$[", b"\xff"] {
        let paths: ArrayRef = Arc::new(LargeBinaryArray::from(vec![malformed]));
        let arguments = [
            EvaluatedArgument::Column(&input),
            EvaluatedArgument::Column(&paths),
        ];
        let mut instance = instantiate(kernel.clone());
        assert!(matches!(
            instance.evaluate(
                Selection::all(1),
                &arguments,
                &EvaluationRecorder::new(false, None)
            ),
            Err(KernelFailure::Internal(_))
        ));
    }
}

#[test]
fn legacy_json_tolerant_reads_keep_host_failures_out_of_sql_nulls() {
    let kernel = kernel("json_array_get", &[ty(DataType::Utf8), ty(DataType::Int64)]);
    let input: ArrayRef = Arc::new(StringArray::from(vec!["[1e+0099]"]));
    let offset: ArrayRef = Arc::new(Int64Array::from(vec![0]));
    let args = [
        EvaluatedArgument::Column(&input),
        EvaluatedArgument::Column(&offset),
    ];
    let budget = Arc::new(CountingAllocator::new(0));
    let mut exhausted =
        ScalarEvaluationInstance::instantiate_with_allocator(kernel.clone(), Some(budget.clone()))
            .unwrap();
    assert!(matches!(
        exhausted.evaluate(
            Selection::all(1),
            &args,
            &EvaluationRecorder::new(false, None)
        ),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert_eq!(budget.outstanding(), 0);
    assert!(matches!(
        ScalarEvaluationInstance::instantiate_with_allocator(kernel, None),
        Err(KernelFailure::InvalidProgram(_))
    ));
}
