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
fn empty_constructors_singletons_and_sql_null_policies() {
    for null_on_null in [false, true] {
        let array = JsonFunction::Array { null_on_null };
        let object = JsonFunction::Object {
            null_on_null,
            unique: false,
        };
        for (op, expected) in [(array, "[]"), (object, "{}")] {
            let (result, errors) = evaluate(prepared(op, &[], None), Selection::all(1), &[]);
            assert!(errors.is_empty());
            assert_eq!(texts(&result), [Some(expected.into())]);
        }
        let docs = parse(vec![Some("1"), None, Some("null")]);
        let (result, errors) = unary(array, json(true), &docs);
        assert!(errors.is_empty());
        let missing = if null_on_null { "[null]" } else { "[]" };
        assert_eq!(
            texts(&result),
            [
                Some("[1]".into()),
                Some(missing.into()),
                Some("[null]".into())
            ]
        );
        let key: ArrayRef = Arc::new(StringViewArray::from(vec![""]));
        let args = [
            EvaluatedArgument::Scalar(&key),
            EvaluatedArgument::Column(&docs),
        ];
        let (result, errors) = evaluate(
            prepared(object, &[ty(DataType::Utf8View), json(true)], None),
            Selection::all(3),
            &args,
        );
        assert!(errors.is_empty());
        let missing = if null_on_null { r#"{"":null}"# } else { "{}" };
        assert_eq!(
            texts(&result),
            [
                Some(r#"{"":1}"#.into()),
                Some(missing.into()),
                Some(r#"{"":null}"#.into())
            ]
        );
        rejects(object, &[ty(DataType::Utf8)]);
        rejects(object, &[json(true), ty(DataType::Utf8)]);
        rejects(array, &[ty(DataType::LargeBinary)]);
    }
}

#[test]
fn object_keeps_original_order_and_checks_unique_keys_at_all_depths() {
    let key: ArrayRef = Arc::new(StringArray::from(vec![
        Some("k"),
        Some("k"),
        Some("k"),
        None,
    ]));
    let other: ArrayRef = Arc::new(StringViewArray::from(vec!["k", "k", "k", "k"]));
    let left = parse(vec![
        Some("1.00"),
        Some("1.00"),
        Some(r#"{"a":1,"a":2}"#),
        None,
    ]);
    let right = parse(vec![Some("2e0"), None, None, None]);
    let args = [
        EvaluatedArgument::Column(&key),
        EvaluatedArgument::Column(&other),
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Column(&right),
    ];
    let types = [
        ty(DataType::Utf8),
        ty(DataType::Utf8View),
        json(true),
        json(true),
    ];
    for unique in [false, true] {
        for null_on_null in [false, true] {
            let op = JsonFunction::Object {
                null_on_null,
                unique,
            };
            let (output, errors) = evaluate(prepared(op, &types, None), Selection::all(4), &args);
            let actual = errors
                .iter()
                .map(RowDataError::selected_ordinal)
                .collect::<Vec<_>>();
            let expected = match (unique, null_on_null) {
                (true, true) => vec![0, 1, 2, 3],
                (true, false) => vec![0, 2, 3],
                _ => vec![3],
            };
            assert_eq!(actual, expected);
            let actual = texts(&output);
            if !unique {
                assert_eq!(actual[0].as_deref(), Some(r#"{"k":1.00,"k":2.0}"#));
                if !null_on_null {
                    assert_eq!(actual[2].as_deref(), Some(r#"{"k":{"a":1,"a":2}}"#));
                }
            }
            if !null_on_null {
                assert_eq!(actual[1].as_deref(), Some(r#"{"k":1.00}"#));
            }
            assert_eq!(
                errors.last().unwrap().message(),
                "Null key is not valid in JSON_OBJECT"
            );
            if unique {
                assert_eq!(
                    errors[0].message(),
                    "Duplicate key is not valid in JSON_OBJECT WITH UNIQUE KEYS"
                );
            }
        }
    }
}

#[test]
fn distinct_required_keys_satisfy_the_unique_constructors() {
    let keys: [ArrayRef; 2] = ["a", "b"].map(|key| Arc::new(StringArray::from(vec![key])) as _);
    let values = parse(vec![Some("1"), Some("null")]);
    let args = [
        EvaluatedArgument::Scalar(&keys[0]),
        EvaluatedArgument::Scalar(&keys[1]),
        EvaluatedArgument::Column(&values),
        EvaluatedArgument::Column(&values),
    ];
    let key = FunctionValueType::new(DataType::Utf8, false);
    let types = [key.clone(), key, json(false), json(false)];
    for null_on_null in [false, true] {
        let op = JsonFunction::Object {
            null_on_null,
            unique: true,
        };
        let (output, errors) = evaluate(prepared(op, &types, None), Selection::all(2), &args);
        assert!(errors.is_empty());
        assert_eq!(
            texts(&output),
            [
                Some(r#"{"a":1,"b":1}"#.into()),
                Some(r#"{"a":null,"b":null}"#.into())
            ]
        );
    }
}

#[test]
fn late_null_key_precedes_depth_error_and_next_row_succeeds() {
    let deep = format!("{}0{}", "[".repeat(1024), "]".repeat(1024));
    let left = parse(vec![None, Some(&deep), None, Some(&deep), Some("1")]);
    let right = parse(vec![Some("2")]);
    let first: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    let second: ArrayRef = Arc::new(StringArray::from(vec![
        None,
        None,
        None,
        Some("b"),
        Some("b"),
    ]));
    let args = [
        EvaluatedArgument::Scalar(&first),
        EvaluatedArgument::Column(&second),
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Scalar(&right),
    ];
    let types = [
        ty(DataType::Utf8),
        ty(DataType::Utf8),
        json(true),
        json(true),
    ];
    let op = JsonFunction::Object {
        null_on_null: false,
        unique: false,
    };
    let selection = Selection::try_sparse(5, &[1, 3, 4]).unwrap();
    let (output, errors) = evaluate(prepared(op, &types, None), selection, &args);
    assert_eq!(errors.len(), 2);
    for (error, ordinal, row, message) in [
        (&errors[0], 0, 1, "Null key is not valid in JSON_OBJECT"),
        (&errors[1], 1, 3, "JSON nesting depth exceeds 1024"),
    ] {
        assert_eq!(
            error.reason(),
            DataFailureReason::Domain(kernel_reason::INVALID_FUNCTION_ARGUMENT)
        );
        assert_eq!(error.selected_ordinal(), ordinal);
        assert_eq!(selection.row(error.selected_ordinal()), Some(row));
        assert_eq!(error.message(), message);
    }
    assert_eq!(
        texts(&output),
        [None, None, Some(r#"{"a":1,"b":2}"#.into())]
    );
}

#[test]
fn absent_values_and_empty_keys_still_observe_control_inside_one_row() {
    let key: ArrayRef = Arc::new(StringArray::from(vec![""]));
    let value = parse(vec![None]);
    let mut args = vec![EvaluatedArgument::Scalar(&key); 512];
    args.extend(vec![EvaluatedArgument::Scalar(&value); 512]);
    let mut types = vec![ty(DataType::Utf8); 512];
    types.extend(vec![json(true); 512]);
    let op = JsonFunction::Object {
        null_on_null: false,
        unique: false,
    };
    check_cancel(prepared(op, &types, None), &args);
}
