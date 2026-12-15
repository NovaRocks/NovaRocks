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

use super::reverse::{catalogue, character_type};
use arrow_array::{
    Array, ArrayRef, Int64Array, LargeStringArray, ListArray, StringArray, StringViewArray,
    builder::{ListBuilder, StringViewBuilder},
};
use arrow_schema::{DataType, Field};
use novarocks_functions::authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionIntrinsicRowError, FunctionValueType, PreparedCastRecipe, PreparedPureKernel,
    SelectedValues, Selection, ValueLogicalType,
    authoring::{ArgumentControl, FunctionNullBehavior},
    testkit::{
        CallBinding, CallCase, CompileRecorder, EvaluationRecorder,
        scalar::{Coverage, ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{CharacterKind, TrinoCastMode};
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
    let catalogue = catalogue();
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
        case.broadcast_sources = if limited {
            &[(0, 1), (1, 1), (2, 2)]
        } else {
            &[(0, 1), (1, 1)]
        };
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
        assert_eq!(
            report
                .runs
                .iter()
                .filter(|r| r.coverage.contains(&Coverage::Broadcast))
                .count(),
            2 * original.len()
        );
        assert_eq!(
            report
                .evaluation_replays
                .iter()
                .filter(|r| r.injection.position == 1)
                .count(),
            7
        );
    }
}

fn argument(value_type: FunctionValueType) -> FunctionArgument {
    FunctionArgument::Value {
        value_type,
        constant: None,
    }
}

#[test]
fn split_rejects_wrong_arity_and_non_character_sources() {
    let catalogue = catalogue();
    let control = CompileRecorder::new(None);
    let text = FunctionValueType::new(DataType::Utf8, true);
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let list = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    for values in [
        vec![],
        vec![text.clone()],
        vec![text.clone(); 4],
        vec![FunctionValueType::new(DataType::Binary, true), text.clone()],
        vec![FunctionValueType::new(list, true), text.clone()],
        vec![json, text],
    ] {
        let args = values.into_iter().map(argument).collect::<Vec<_>>();
        let call = CallCase::scalar("split", &catalogue, CallBinding::User("split"), &args);
        assert!(call.bind(&control).is_err());
    }
}

#[test]
fn split_keeps_source_width_and_projects_the_selected_carrier() {
    let catalogue = catalogue();
    let control = CompileRecorder::new(None);
    let rows = vec!["甲::乙::", ":::::", "::", "a::b::c", ""];
    let delimiter: ArrayRef = Arc::new(StringArray::from(vec!["::"; rows.len()]));
    let limits: ArrayRef = Arc::new(Int64Array::from(vec![2; rows.len()]));
    let varchar = |width, ty: &DataType, nullable| {
        character_type(CharacterKind::Varchar, width, ty, nullable)
    };
    for input in [
        Arc::new(StringArray::from(rows.clone())) as ArrayRef,
        Arc::new(StringViewArray::from(rows.clone())),
        Arc::new(LargeStringArray::from(rows)),
    ] {
        let ty = input.data_type();
        let original = varchar(32, ty, false);
        let large = *ty == DataType::LargeUtf8;
        let target = varchar(32, if large { &DataType::Utf8View } else { ty }, false);
        let source = if large {
            let cast = PreparedCastRecipe::try_new_trino(
                &original,
                &target,
                TrinoCastMode::Implicit,
                &control,
            )
            .unwrap();
            let result = cast
                .evaluate_selected(
                    EvaluatedArgument::Column(&input),
                    Selection::all(input.len()),
                    &[],
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(result.errors().is_empty());
            result.values().clone()
        } else {
            input.clone()
        };
        for limited in [false, true] {
            let mut args = vec![
                argument(original.clone()),
                argument(varchar(2, &DataType::Utf8, false)),
            ];
            let mut runtime = vec![
                EvaluatedArgument::Column(&source),
                EvaluatedArgument::Column(&delimiter),
            ];
            if limited {
                args.push(argument(FunctionValueType::new(DataType::Int64, false)));
                runtime.push(EvaluatedArgument::Column(&limits));
            }
            let call = CallCase::scalar("split", &catalogue, CallBinding::User("split"), &args);
            let bound = call.bind(&control).unwrap();
            assert_eq!(
                bound.selected.argument_types[0],
                FunctionArgumentType::Value(target.clone())
            );
            assert_eq!(call.prepare_fresh(&bound, &control).is_err(), large);
            let exact = CallBinding::Exact {
                function: &bound.function_id,
                overload: &bound.selected.overload,
            };
            args[0] = argument(target.clone());
            let selected = CallCase::scalar("split", &catalogue, exact, &args);
            let rebound = selected.bind(&control).unwrap();
            assert_eq!(rebound.selected, bound.selected);
            let fresh = selected.prepare_fresh(&rebound, &control).unwrap();
            let PreparedPureKernel::Scalar(kernel) = fresh.prepared() else {
                panic!("expected split scalar")
            };
            let contract = kernel.contract();
            let result = contract.result_type();
            assert!(result.nullable());
            assert_eq!(
                result.data_type(),
                &DataType::List(Arc::new(Field::new_list_field(DataType::Utf8View, true)))
            );
            assert_eq!(
                result.value_type().child_type_at(0).unwrap(),
                varchar(32, &DataType::Utf8View, true).value_type()
            );
            let effects = contract.effects();
            assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
            assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
            assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::MayRaise);
            let frozen = selected
                .prepare_frozen(&rebound, effects, &control)
                .unwrap();
            for prepared in [&fresh, &frozen] {
                let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
                    panic!("expected split scalar")
                };
                assert!(kernel.permits_selected_row_reuse());
                assert!((0..args.len()).all(|i| kernel.supports_scalar_broadcast(i)));
            }
            let mut builder = ListBuilder::new(StringViewBuilder::new());
            for expected in [
                if limited {
                    vec!["甲", "乙::"]
                } else {
                    vec!["甲", "乙", ""]
                },
                if limited {
                    vec!["", ":::"]
                } else {
                    vec!["", "", ":"]
                },
                vec!["", ""],
                if limited {
                    vec!["a", "b::c"]
                } else {
                    vec!["a", "b", "c"]
                },
                vec![""],
            ] {
                for value in expected {
                    builder.values().append_value(value);
                }
                builder.append(true);
            }
            let expected: ArrayRef = Arc::new(builder.finish());
            let outcomes = (0..input.len())
                .map(|_| ExpectedRow::Value)
                .collect::<Vec<_>>();
            check_scalar(&ScalarCase::new(
                selected,
                input.len(),
                &runtime,
                result,
                Some(&expected),
                &outcomes,
            ))
            .unwrap();
        }
    }
}
