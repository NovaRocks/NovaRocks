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

use super::{
    catalogue, kernels, prepare,
    structure::{argument, check, integers, invalid, ty},
};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, ListArray, MapArray, NullArray, StringArray, StringViewArray, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    CanonicalConstantView, ConstantPool, ConstantValidation, DataFailureReason, EvaluatedArgument,
    FunctionArgumentType, FunctionBindingError, FunctionIntrinsicRowError, FunctionValueType,
    ScalarEvaluationInstance, SelectedValues, Selection,
    authoring::{FunctionNullBehavior, row::kernel_reason::MAP_KEY_INDETERMINATE},
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        check_compile,
        scalar::ExpectedRow::{RowError, SqlNull, Value},
    },
};
use novarocks_scalar_types::{
    CompilePhase, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::sync::Arc;

fn lists(values: ArrayRef, offsets: Vec<i32>, nullable_item: bool) -> ArrayRef {
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(
            values.data_type().clone(),
            nullable_item,
        )),
        OffsetBuffer::new(offsets.into()),
        values,
        None,
    ))
}

pub(super) fn map(
    keys: ArrayRef,
    values: ArrayRef,
    offsets: Vec<i32>,
    valid: Option<Vec<bool>>,
) -> ArrayRef {
    let fields = vec![
        Field::new("key", keys.data_type().clone(), false),
        Field::new("value", values.data_type().clone(), true),
    ];
    let entries = StructArray::new(fields.into(), vec![keys, values], None);
    Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(offsets.into()),
        entries,
        valid.map(NullBuffer::from),
        false,
    ))
}

#[test]
fn public_profiles_have_distinct_signatures_and_hide_both_subscripts() {
    let signatures = |name: &str| {
        catalogue()
            .public_function_overloads()
            .filter(|row| row.name == name)
            .map(|row| (row.argument_types, row.return_type))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        signatures("__array_element_at"),
        [("array(T), integer", "T"), ("array(T), bigint", "T")]
    );
    let maps = [("map(unknown,V), any", "V"), ("map(K,V), K", "V")];
    assert_eq!(signatures("__map_element_at"), maps);
    assert_eq!(
        signatures("element_at"),
        [("array(T), bigint", "T"), maps[0], maps[1]]
    );

    let array = integers([Some(vec![Some(1)])]);
    let key: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let source = map(key.clone(), key.clone(), vec![0, 1], None);
    for (name, types) in [
        (
            "__array_subscript",
            [ty(&array), FunctionValueType::new(DataType::Int64, true)],
        ),
        ("__map_subscript", [ty(&source), ty(&key)]),
    ] {
        assert!(signatures(name).is_empty());
        let args = types.clone().map(argument);
        let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
        assert!(matches!(
            call.bind(&CompileRecorder::new(None)),
            Err(FunctionBindingError::HiddenFunction)
        ));
        let pair = prepare(name, &types);
        assert_eq!(
            pair.call_effects().null_behavior,
            FunctionNullBehavior::Strict
        );
        assert_eq!(
            pair.call_effects().own_row_error,
            FunctionIntrinsicRowError::MayRaise
        );
    }
    let args = [ty(&key), ty(&key)].map(argument);
    let name = "__array_element_at";
    let call = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
    check_compile(
        |control| call.bind(control),
        |result| {
            if matches!(result, Err(FunctionBindingError::NoMatchingOverload)) {
                Ok(())
            } else {
                Err(format!("unexpected helper binding: {result:?}"))
            }
        },
    )
    .unwrap();
}

#[test]
fn element_at_preserves_quotes_for_all_three_text_layouts_and_both_directions() {
    let text = [
        "skip", "\"abc\"", "\"abc\"", "\"\"", "\"é\"", "\"a\\b\"", "\"a\"b\"", "plain",
    ];
    let sources: [ArrayRef; 3] = [
        Arc::new(StringArray::from(text.to_vec())),
        Arc::new(LargeStringArray::from(text.to_vec())),
        Arc::new(StringViewArray::from(text.to_vec())),
    ];
    let original: ArrayRef = Arc::new(StringViewArray::from(text[1..].to_vec()));
    let unquoted: ArrayRef = Arc::new(StringViewArray::from(vec![
        "abc", "abc", "", "é", "\"a\\b\"", "\"a\"b\"", "plain",
    ]));
    let values = vec![Value; 7];
    for source in sources {
        let list = lists(source, (0..=8).collect(), true).slice(1, 7);
        let index = Arc::new(Int64Array::from(vec![1, -1, -1, 1, 1, 1, -1]));
        let pair = check("element_at", &[list.clone(), index], &original, &values);
        assert_eq!(
            pair.bound().selected.argument_types[0],
            FunctionArgumentType::Value(ty(&list))
        );
        let index: ArrayRef = Arc::new(Int64Array::from(vec![1; 7]));
        check(
            "__array_subscript",
            &[list.clone(), index.clone()],
            &original,
            &values,
        );
        let small: ArrayRef = Arc::new(Int32Array::from(vec![1; 7]));
        for index in [small, index] {
            let pair = check(
                "__array_element_at",
                &[list.clone(), index],
                &unquoted,
                &values,
            );
            assert_eq!(
                pair.call_effects().own_row_error,
                FunctionIntrinsicRowError::NoRowError
            );
            assert_eq!(
                pair.call_effects().null_behavior,
                FunctionNullBehavior::Strict
            );
        }
    }
}

#[test]
fn original_indices_and_strict_diagnostics_follow_the_selected_ordinal() {
    let lists = integers((0..9).map(|i| (i != 7).then(|| vec![Some(10), None, Some(20)])));
    let index: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(1),
        Some(-1),
        Some(i64::MIN),
        Some(i64::MAX),
        Some(0),
        Some(2),
        Some(3),
        Some(0),
        None,
    ]));
    let args = [lists, index];
    let public: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(10),
        Some(20),
        None,
        None,
        None,
        None,
        Some(20),
        None,
        None,
    ]));
    check(
        "element_at",
        &args,
        &public,
        &[
            Value,
            Value,
            SqlNull,
            SqlNull,
            invalid("SQL array indices start at 1"),
            SqlNull,
            Value,
            SqlNull,
            SqlNull,
        ],
    );
    let helper: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(10),
        None,
        None,
        None,
        None,
        None,
        Some(20),
        None,
        None,
    ]));
    check(
        "__array_element_at",
        &args,
        &helper,
        &[
            Value, SqlNull, SqlNull, SqlNull, SqlNull, SqlNull, Value, SqlNull, SqlNull,
        ],
    );
    check(
        "__array_subscript",
        &args,
        &helper,
        &[
            Value,
            invalid("Array subscript is negative: -1"),
            invalid("Array subscript is negative: -9223372036854775808"),
            invalid(
                "Array subscript must be less than or equal to array length: 9223372036854775807 > 3",
            ),
            invalid("SQL array indices start at 1"),
            SqlNull,
            Value,
            SqlNull,
            SqlNull,
        ],
    );
}

#[test]
fn strict_required_subscript_uses_a_nonzero_constant_and_drops_the_input() {
    let array = lists(
        Arc::new(Int32Array::from(vec![9, 1, 2])),
        vec![0, 1, 3],
        false,
    );
    let weak = Arc::downgrade(&array);
    let array_type = ty(&array).with_nullable(false).unwrap();
    let index: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let index_type = FunctionValueType::new(DataType::Int64, false);
    let pool = ConstantPool::try_new(
        Arc::new(index_type.try_to_field("index").unwrap()),
        index_type.clone(),
        index.to_data(),
        ConstantValidation::INPUT_DERIVED,
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let cv = pool.value(1).unwrap();
    let pair = prepare("__array_subscript", &[array_type, index_type]);
    let mut retained = vec![];
    for kernel in kernels(&pair) {
        assert_eq!(
            kernel.contract().result_type(),
            &FunctionValueType::new(DataType::Int32, false)
        );
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel,
            Some(Arc::new(CountingAllocator::new(usize::MAX))),
        )
        .unwrap();
        for probe in [
            EvaluatedArgument::Constant(&cv),
            EvaluatedArgument::ConstantView(CanonicalConstantView::from_authored_projection(
                &cv, &index,
            )),
        ] {
            let args = [EvaluatedArgument::Column(&array), probe];
            let out = instance
                .evaluate_checked(
                    Selection::all(2),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert_eq!(out.errors().len(), 1);
            assert_eq!(out.errors()[0].selected_ordinal(), 0);
            assert_eq!(
                out.values().to_data(),
                Int32Array::from(vec![None, Some(2)]).to_data()
            );
            retained.push(out.errors()[0].clone());
        }
    }
    drop(array);
    assert!(weak.upgrade().is_none());
    assert!(retained.iter().all(|e| e.message().ends_with("2 > 1")));
}

#[test]
fn empty_array_of_fixed_lists_returns_typed_null_without_index_zero() {
    let item: ArrayRef = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, false)),
        2,
        Arc::new(Int32Array::from(Vec::<i32>::new())),
        None,
    ));
    let expected = arrow_array::new_null_array(item.data_type(), 4);
    let lists = lists(item, vec![0; 5], true);
    let index = Arc::new(Int32Array::from(vec![1; 4]));
    check(
        "__array_element_at",
        &[lists, index],
        &expected,
        &[SqlNull, SqlNull, SqlNull, SqlNull],
    );
}

#[test]
fn map_access_distinguishes_a_missing_key_from_a_null_value_and_a_null_probe() {
    let stored = map(
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])),
        Arc::new(StringViewArray::from(vec![
            Some("\"abc\""),
            None,
            Some("three"),
            Some("four"),
            Some("five"),
        ])),
        vec![0, 1, 3, 3, 4, 4, 5],
        Some(vec![true, true, true, true, false, true]),
    );
    let probe: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(1),
        Some(2),
        Some(7),
        None,
        Some(1),
        Some(5),
    ]));
    let expected: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("\"abc\""),
        None,
        None,
        None,
        None,
        Some("five"),
    ]));
    let args = [stored, probe];
    for name in ["__map_element_at", "element_at"] {
        let pair = check(
            name,
            &args,
            &expected,
            &[Value, SqlNull, SqlNull, SqlNull, SqlNull, Value],
        );
        let nulls = if name == "__map_element_at" {
            FunctionNullBehavior::StrictPositions(Box::new([0]))
        } else {
            FunctionNullBehavior::Strict
        };
        assert_eq!(pair.call_effects().null_behavior, nulls);
        assert_eq!(
            pair.call_effects().own_row_error,
            FunctionIntrinsicRowError::MayRaise
        );
    }
    check(
        "__map_subscript",
        &args,
        &expected,
        &[
            Value,
            SqlNull,
            invalid("Key not present in map"),
            SqlNull,
            SqlNull,
            Value,
        ],
    );
}

#[test]
fn map_comparison_requires_an_actual_candidate_and_a_sure_match_wins() {
    let unknown = Some(vec![Some(1), None]);
    let exact = Some(vec![Some(1), Some(2)]);
    let stored = map(
        integers([
            unknown.clone(),
            unknown.clone(),
            exact.clone(),
            exact.clone(),
            unknown.clone(),
        ]),
        Arc::new(Int32Array::from(vec![7, 8, 9, 10, 11])),
        vec![0, 1, 1, 3, 4, 4, 5],
        None,
    );
    let probe = integers([
        exact.clone(),
        unknown,
        exact.clone(),
        exact.clone(),
        None,
        exact,
    ]);
    let expected: ArrayRef = Arc::new(Int32Array::from(vec![
        None,
        None,
        Some(9),
        Some(10),
        None,
        None,
    ]));
    for name in ["element_at", "__map_element_at"] {
        check(
            name,
            &[stored.clone(), probe.clone()],
            &expected,
            &[
                RowError {
                    reason: DataFailureReason::Domain(MAP_KEY_INDETERMINATE),
                    message: "Map key comparison is indeterminate",
                    public_diagnostic: None,
                },
                SqlNull,
                Value,
                Value,
                SqlNull,
                RowError {
                    reason: DataFailureReason::Domain(MAP_KEY_INDETERMINATE),
                    message: "Map key comparison is indeterminate",
                    public_diagnostic: None,
                },
            ],
        );
    }
}

#[test]
fn null_values_preserve_unknown_and_compact_probe_mapping() {
    let stored = map(
        Arc::new(Int32Array::from(vec![1; 4])),
        Arc::new(NullArray::new(4)),
        vec![0, 1, 2, 3, 3, 4],
        Some(vec![true, true, false, true, true]),
    );
    let probe: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 1, 1, 1]));
    let expected: ArrayRef = Arc::new(NullArray::new(5));
    check(
        "__map_element_at",
        &[stored.clone(), probe.clone()],
        &expected,
        &vec![SqlNull; 5],
    );
    let selection = Selection::try_sparse(5, &[0, 1, 2, 4]).unwrap();
    let compact: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 1, 1]));
    let selected =
        SelectedValues::try_new(selection, &DataType::Int32, compact, Box::default()).unwrap();
    for nullable in [false, true] {
        let pair = prepare(
            "__map_element_at",
            &[ty(&stored).with_nullable(nullable).unwrap(), ty(&probe)],
        );
        for kernel in kernels(&pair) {
            assert_eq!(kernel.contract().result_type(), &ty(&expected));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel,
                Some(Arc::new(CountingAllocator::new(usize::MAX))),
            )
            .unwrap();
            let args = [
                EvaluatedArgument::Column(&stored),
                EvaluatedArgument::SelectedColumn(&selected),
            ];
            if nullable {
                let out = instance
                    .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
                    .unwrap();
                assert_eq!(out.values().logical_null_count(), 4);
                assert!(out.values().to_data().nulls().is_none());
            }
        }
    }
}

fn typed_map(
    layout: &ArrayRef,
    key: &FunctionValueType,
    value: &FunctionValueType,
) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let kind = ValueKind::Map {
        key: key.value_type().clone(),
        value: value.value_type().clone(),
    };
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
        ValueLayout::try_new(layout.data_type(), storage).unwrap(),
    )
    .unwrap()
}

#[test]
fn independent_probe_preserves_empty_map_domain_and_strict_missing_key_errors() {
    let stored = map(
        Arc::new(NullArray::new(0)),
        Arc::new(Int32Array::from(Vec::<i32>::new())),
        vec![0; 6],
        None,
    );
    let probe: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("a"),
        None,
        Some("b"),
        None,
        Some("c"),
    ]));
    let expected: ArrayRef = Arc::new(Int32Array::from(vec![None; 5]));
    for name in ["__map_element_at", "element_at", "__map_subscript"] {
        let missing = if name == "__map_subscript" {
            invalid("Key not present in map")
        } else {
            SqlNull
        };
        let pair = check(
            name,
            &[stored.clone(), probe.clone()],
            &expected,
            &[missing.clone(), SqlNull, missing.clone(), SqlNull, missing],
        );
        assert_eq!(
            &*pair.bound().selected.argument_types,
            &[ty(&stored), ty(&probe)].map(FunctionArgumentType::Value)
        );
    }
}

#[test]
fn only_json_key_comparison_disables_broadcast() {
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let integer = FunctionValueType::new(DataType::Int32, false);
    let unknown = FunctionValueType::new(DataType::Null, false);
    let payload: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
        b"1".as_slice(),
        b"2".as_slice(),
    ]));
    let empty = map(
        Arc::new(NullArray::new(0)),
        payload.slice(0, 0),
        vec![0, 0, 0],
        None,
    );
    let keys: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
    let occupied = map(keys.clone(), payload.clone(), vec![0, 1, 2], None);
    let other = map(payload.clone(), keys.clone(), vec![0, 1, 2], None);
    let typed = typed_map(&other, &json.with_nullable(false).unwrap(), &ty(&keys));
    let lookup = prepare("element_at", &[typed, json.clone()]);
    for kernel in kernels(&lookup) {
        assert!(!kernel.permits_selected_row_reuse());
        assert!(!kernel.supports_scalar_broadcast(0));
        assert!(!kernel.supports_scalar_broadcast(1));
    }
    for (source, key, probe, probe_type, matches) in [
        (&empty, &unknown, &payload, json.clone(), false),
        (&occupied, &integer, &keys, ty(&keys), true),
    ] {
        let map_type = typed_map(source, key, &json);
        let types = [map_type, probe_type];
        let pair = prepare("element_at", &types);
        assert_eq!(
            &*pair.bound().selected.argument_types,
            &types.map(FunctionArgumentType::Value)
        );
        for kernel in kernels(&pair) {
            assert_eq!(kernel.contract().result_type(), &json);
            assert!(kernel.permits_selected_row_reuse());
            assert!(kernel.supports_scalar_broadcast(0) && kernel.supports_scalar_broadcast(1));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel,
                Some(Arc::new(CountingAllocator::new(usize::MAX))),
            )
            .unwrap();
            let args = [
                EvaluatedArgument::Column(source),
                EvaluatedArgument::Column(probe),
            ];
            let out = instance
                .evaluate_checked(
                    Selection::all(2),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(out.errors().is_empty());
            if matches {
                assert_eq!(out.values().to_data(), payload.to_data());
            } else {
                assert_eq!(out.values().null_count(), 2);
            }
        }
    }
}

fn declared_empty_map(value: &FunctionValueType, sorted: bool) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let kind = ValueKind::Map {
        key: FunctionValueType::new(DataType::Null, false)
            .value_type()
            .clone(),
        value: value.value_type().clone(),
    };
    let fields = vec![
        Field::new("declared-key", DataType::Null, false),
        Field::new(
            "declared-value",
            value.data_type().clone(),
            value.nullable(),
        )
        .with_metadata(std::collections::HashMap::<String, String>::from([(
            "opaque-value".into(),
            "preserve".into(),
        )])),
    ];
    let entries = Arc::new(
        Field::new("declared-entries", DataType::Struct(fields.into()), false).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                "opaque-entries".into(),
                "preserve".into(),
            )]),
        ),
    );
    FunctionValueType::try_from_value(
        ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
        ValueLayout::try_new(&DataType::Map(entries, sorted), storage).unwrap(),
    )
    .unwrap()
}

#[test]
fn empty_map_replay_preserves_the_declared_value_and_independent_probe() {
    use novarocks_functions::{
        FunctionFailureBehavior, FunctionResultType, authoring::ArgumentControl,
    };
    use novarocks_scalar_types::FunctionArgumentTypes;

    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let nested = FunctionValueType::from_legacy_declared_projection(
        DataType::List(Arc::new(Field::new("nested-item", DataType::Int32, false))),
        false,
    );
    let probes = [
        FunctionValueType::new(DataType::Utf8, false),
        FunctionValueType::new(DataType::Int64, true),
        FunctionValueType::new(DataType::Null, true),
        nested.clone(),
        json.clone(),
    ];
    let name = "__map_element_at";
    for value in [
        FunctionValueType::new(DataType::Null, true),
        FunctionValueType::new(DataType::Int32, false),
        nested,
        json,
        FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            true,
            ValueLogicalType::LargeInt,
        )
        .unwrap(),
    ] {
        for sorted in [false, true] {
            let map = declared_empty_map(&value, sorted);
            for probe in &probes {
                let types = [map.clone(), probe.clone()];
                let pair = prepare(name, &types);
                let args = types.clone().map(argument);
                let bound = pair.bound();
                assert_eq!(
                    &*bound.selected.argument_types,
                    &types.map(FunctionArgumentType::Value)
                );
                assert_eq!(
                    bound.selected.result_type,
                    FunctionResultType::Scalar(value.with_nullable(true).unwrap())
                );
                assert_eq!(
                    pair.call_effects().argument_control,
                    ArgumentControl::OrderedNull
                );
                assert_eq!(
                    pair.call_effects().failure_behavior,
                    FunctionFailureBehavior::Propagate
                );
                let exact = CallBinding::Exact {
                    function: &bound.function_id,
                    overload: &bound.selected.overload,
                };
                let case = CallCase::scalar(name, catalogue(), exact, &args);
                let control = CompileRecorder::new(None);
                let mut stale = case.bind(&control).unwrap();
                assert_eq!(stale.selected, bound.selected);
                let mut changed = stale.selected.argument_types.to_vec();
                changed[1] =
                    FunctionArgumentType::Value(FunctionValueType::new(DataType::Int16, false));
                Arc::make_mut(&mut stale.selected).argument_types =
                    FunctionArgumentTypes::from_pure_boxed(changed.into_boxed_slice());
                assert!(
                    case.prepare_frozen(&stale, pair.call_effects(), &control)
                        .is_err()
                );
                let mut stale = case.bind(&control).unwrap();
                let wrong = if value.logical_type() != ValueLogicalType::Physical {
                    FunctionValueType::new(value.data_type().clone(), true)
                } else {
                    FunctionValueType::new(DataType::Utf8, true)
                };
                Arc::make_mut(&mut stale.selected).result_type = FunctionResultType::Scalar(wrong);
                assert!(
                    case.prepare_frozen(&stale, pair.call_effects(), &control)
                        .is_err()
                );
            }
        }
    }
}

#[test]
fn empty_map_overload_rejects_inhabited_keys_and_scalar_nulls() {
    let name = "__map_element_at";
    let probe = FunctionValueType::new(DataType::Utf8, false);
    let values = Arc::new(Int32Array::from(Vec::<i32>::new()));
    let empty = map(
        Arc::new(NullArray::new(0)),
        values.clone(),
        vec![0, 0],
        None,
    );
    let ordinary = map(values.clone(), values.clone(), vec![0, 0], None);
    let pair = prepare(name, &[ty(&empty), probe.clone()]);
    let bound = pair.bound();
    for invalid in [ty(&ordinary), FunctionValueType::new(DataType::Null, true)] {
        let args = [invalid, probe.clone()].map(argument);
        let exact = CallBinding::Exact {
            function: &bound.function_id,
            overload: &bound.selected.overload,
        };
        let case = CallCase::scalar(name, catalogue(), exact, &args);
        assert!(case.bind(&CompileRecorder::new(None)).is_err());
    }
    let args = [ty(&ordinary), probe].map(argument);
    let case = CallCase::scalar(name, catalogue(), CallBinding::User(name), &args);
    assert!(case.bind(&CompileRecorder::new(None)).is_err());
    let ordinary = prepare(
        name,
        &[ty(&ordinary), FunctionValueType::new(DataType::Int32, true)],
    );
    assert_ne!(bound.selected.overload, ordinary.bound().selected.overload);
}
