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

use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, StringViewArray,
    builder::{ListBuilder, StringViewBuilder},
};
use arrow_schema::{DataType, Field};
use novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionValueType, SelectedValues,
    Selection,
    testkit::{
        CallBinding, CallCase,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use std::sync::Arc;

fn error(message: &str) -> ExpectedRow<'_> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}
#[test]
fn split_preserves_fields_limits_and_selected_errors() {
    let catalogue = crate::legacy_catalogue::shared_installed_builtin_owner_catalogue();
    let source: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("甲雪乙雪"),
        Some("abcdefghijklmnop,,x"),
        Some("a,b"),
        None,
        Some("bad"),
        Some("bad"),
        Some(""),
        Some("bad"),
        Some("a,b"),
    ]));
    let separators: ArrayRef = Arc::new(StringViewArray::from(vec![
        "雪", ",", ",", ",", "", "", ",", "", ",",
    ]));
    let limits: ArrayRef = Arc::new(Int64Array::from(vec![
        3,
        i64::from(i32::MAX),
        1,
        2,
        1,
        0,
        1,
        i64::from(i32::MAX) + 1,
        0,
    ]));
    let ty = FunctionValueType::new(
        DataType::List(Arc::new(Field::new_list_field(DataType::Utf8View, true))),
        true,
    );
    let selection = Selection::try_sparse(9, &[1, 4, 6]).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        &DataType::Utf8View,
        Arc::new(StringViewArray::from(vec![",", "", ","])),
        Box::default(),
    )
    .unwrap();
    let empty = "The delimiter may not be the empty string";
    for limited in [false, true] {
        let mut inputs = vec![&source, &separators];
        if limited {
            inputs.push(&limits);
        }
        let args = inputs
            .iter()
            .map(|a| FunctionArgument::Value {
                value_type: FunctionValueType::new(a.data_type().clone(), true),
                constant: None,
            })
            .collect::<Vec<_>>();
        let original = inputs
            .into_iter()
            .map(EvaluatedArgument::Column)
            .collect::<Vec<_>>();
        let mut mixed = original.clone();
        mixed[1] = EvaluatedArgument::SelectedColumn(&compact);
        let call = CallCase::scalar("split", &catalogue, CallBinding::User("split"), &args);
        let mut builder = ListBuilder::new(StringViewBuilder::new());
        let mut rows = Vec::new();
        for pieces in [
            Ok(vec!["甲", "乙", ""]),
            Ok(vec!["abcdefghijklmnop", "", "x"]),
            Ok(if limited { vec!["a,b"] } else { vec!["a", "b"] }),
            Err(None),
            Err(Some(empty)),
            Err(Some(if limited {
                "Limit must be positive"
            } else {
                empty
            })),
            Ok(vec![""]),
            Err(Some(if limited { "Limit is too large" } else { empty })),
            if limited {
                Err(Some("Limit must be positive"))
            } else {
                Ok(vec!["a", "b"])
            },
        ] {
            match pieces {
                Ok(fields) => {
                    for field in fields {
                        builder.values().append_value(field);
                    }
                    builder.append(true);
                    rows.push(ExpectedRow::Value);
                }
                Err(message) => {
                    builder.append(false);
                    rows.push(message.map_or(ExpectedRow::SqlNull, error));
                }
            }
        }
        let expected: ArrayRef = Arc::new(builder.finish());
        let mut case = ScalarCase::new(call, rows.len(), &original, &ty, Some(&expected), &rows);
        case.primary_selection = Some(&[1, 4, 6]);
        case.primary_arguments = Some(&mixed);
        case.broadcast_sources = &[(0, 1), (1, 1)];
        let report = check_scalar(&case).unwrap();
        assert!(!report.evaluation_replays.is_empty());
        let primary = &report.runs[0];
        let list = primary.values.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.value_offsets(), [0, 3, 3, 4]);
        assert_eq!(
            list.nulls().unwrap().iter().collect::<Vec<_>>(),
            [true, false, true]
        );
        assert_eq!(primary.errors[0].selected_ordinal(), 1);
        eprintln!(
            "split {limited} {:?} {:?}",
            report.skipped,
            report.runs.iter().map(|r| &r.coverage).collect::<Vec<_>>()
        );
    }
}
