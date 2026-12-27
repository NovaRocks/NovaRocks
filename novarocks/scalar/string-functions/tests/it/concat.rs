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

#[test]
fn concatenate_text_and_binary() {
    check("concat", &[text("é"), text(""), text("x")], text("éx"));
    check("concat", &[binary(b"\xff"), binary(b"x")], binary(b"\xffx"));
    check("concat", &[fixed("x", 3), fixed("a", 1)], fixed("x  a", 4));
    check(
        "concat",
        &[fixed("中", 3), fixed("x", 3)],
        fixed("中  x", 6),
    );
    check("concat", &[fixed("", 3), fixed("", 3)], fixed("", 6));
    check("concat", &[fixed("a\t", 3), fixed("", 2)], fixed("a\t", 5));
    check(
        "concat_ws",
        &[text("/"), text("a"), text(""), text("b")],
        text("a//b"),
    );
}

#[test]
fn strict_null_precedes_the_row_limit_on_both_carriers() {
    use novarocks_functions::{ScalarEvaluationInstance, Selection, testkit::EvaluationRecorder};
    let large = "a".repeat(1_048_577);
    let exact = &large[..1_048_576];
    for inputs in [
        [
            column(StringViewArray::from(vec![
                Some(large.as_str()),
                Some(&large),
                Some(exact),
                None,
            ])),
            column(StringViewArray::from(vec![
                None,
                Some(""),
                Some(""),
                Some(&large),
            ])),
        ],
        [
            column(BinaryViewArray::from(vec![
                Some(large.as_bytes()),
                Some(large.as_bytes()),
                Some(exact.as_bytes()),
                None,
            ])),
            column(BinaryViewArray::from(vec![
                None,
                Some(&b""[..]),
                Some(&b""[..]),
                Some(large.as_bytes()),
            ])),
        ],
    ] {
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(prepare("concat", &inputs), None)
                .unwrap();
        let args = inputs
            .iter()
            .map(|v| EvaluatedArgument::Column(&v.1))
            .collect::<Vec<_>>();
        for (selection, error) in [
            (Selection::all(4), 1),
            (Selection::try_sparse(4, &[1, 2, 3]).unwrap(), 0),
        ] {
            let rows = instance
                .evaluate(selection, &args, &EvaluationRecorder::new(false, None))
                .unwrap();
            assert_eq!(rows.errors().len(), 1);
            assert_eq!(rows.errors()[0].selected_ordinal(), error);
            assert_eq!(
                rows.errors()[0].message(),
                "Concatenated string is too large"
            );
            assert_eq!(rows.values().null_count(), selection.len() - 1);
            let good = error + 1;
            if let Some(text) = rows.values().as_any().downcast_ref::<StringViewArray>() {
                assert_eq!(text.value(good), exact);
            } else {
                assert_eq!(
                    rows.values()
                        .as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .unwrap()
                        .value(good),
                    exact.as_bytes()
                );
            }
        }
    }
}

#[test]
fn variadic_calls_keep_empty_values_and_observe_long_argument_sequences() {
    let mut inputs = vec![
        text("/"),
        text("a"),
        column(StringViewArray::from(vec![None::<&str>; 5])),
        text(""),
        text("b"),
    ];
    check("concat_ws", &inputs, text("a//b"));
    check("concat", &[fixed("é", 3), fixed("", 1)], fixed("é", 4));
    inputs = (0..320).map(|_| text("")).collect();
    cancel_long_call("concat", &inputs);
    cancel_long_call("concat_ws", &inputs);
}

#[test]
fn separator_counts_only_between_values_and_cannot_hide_a_broken_required_input() {
    use novarocks_functions::{
        KernelFailure, ScalarEvaluationInstance, Selection, testkit::EvaluationRecorder,
    };
    let prefix = "x".repeat(1_048_575);
    let inputs = [
        column(StringViewArray::from(vec![Some(","), Some("::"), None])),
        column(StringViewArray::from(vec![prefix.as_str(); 3])),
        column(StringViewArray::from(vec![""; 3])),
    ];
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(prepare("concat_ws", &inputs), None)
            .unwrap();
    let args = inputs
        .iter()
        .map(|v| EvaluatedArgument::Column(&v.1))
        .collect::<Vec<_>>();
    let rows = instance
        .evaluate(
            Selection::all(3),
            &args,
            &EvaluationRecorder::new(false, None),
        )
        .unwrap();
    assert_eq!(rows.errors().len(), 1);
    assert_eq!(rows.errors()[0].selected_ordinal(), 1);
    let text = rows
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(text.value(0), format!("{prefix},"));
    assert!(text.is_null(1) && text.is_null(2));
    let long = format!("{prefix}xx");
    for name in ["concat_ws", "concat"] {
        let bad = Column(
            FunctionValueType::new(DataType::Utf8View, false),
            Arc::new(StringViewArray::from(vec![None::<&str>; 2])),
        );
        let inputs = [
            column(StringViewArray::from(vec![None, Some(",")])),
            column(StringViewArray::from(vec![long.as_str(); 2])),
            bad,
        ];
        let prepared = prepare(name, &inputs);
        let args = inputs
            .iter()
            .map(|v| EvaluatedArgument::Column(&v.1))
            .collect::<Vec<_>>();
        for row in [0, 1] {
            let mut instance =
                ScalarEvaluationInstance::instantiate_with_allocator(prepared.clone(), None)
                    .unwrap();
            let error = instance
                .evaluate(
                    Selection::try_sparse(2, &[row]).unwrap(),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    KernelFailure::Internal(_) | KernelFailure::InvalidProgram(_)
                ),
                "{error:?}"
            );
        }
    }
}
