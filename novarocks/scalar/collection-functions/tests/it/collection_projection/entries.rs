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
use arrow_array::{DictionaryArray, Int8Array, ListArray, MapArray, StructArray, types::Int8Type};
use arrow_schema::Field;
use novarocks_functions::{
    FunctionBindingError, KernelFailure, SelectedValues,
    testkit::{CallBinding, CallCase},
};
use novarocks_scalar_types::ValueLogicalType;

fn list(array: &ArrayRef) -> &ListArray {
    array.as_any().downcast_ref().unwrap()
}

fn entries(array: &ArrayRef) -> &StructArray {
    list(array).values().as_any().downcast_ref().unwrap()
}

fn keys(array: &ArrayRef, row: usize) -> Vec<i32> {
    let values = list(array).value(row);
    let row = values.as_any().downcast_ref::<StructArray>().unwrap();
    row.column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn public_signatures_require_a_map_and_emit_non_null_anonymous_row_elements() {
    let signatures = catalogue()
        .public_function_overloads()
        .filter(|f| f.name == "map_entries")
        .map(|f| (f.argument_types, f.return_type))
        .collect::<Vec<_>>();
    assert_eq!(signatures, [("map(K,V)", "array(row(K,V))")]);
    for data in [DataType::Int32, DataType::Null] {
        let arguments = [argument(FunctionValueType::new(data, true))];
        let call = CallCase::scalar(
            "map_entries",
            catalogue(),
            CallBinding::User("map_entries"),
            &arguments,
        );
        assert!(matches!(
            call.bind(&CompileRecorder::new(None)),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
    for (logical, layout) in [
        (ValueLogicalType::Physical, DataType::UInt64),
        (ValueLogicalType::LargeInt, DataType::FixedSizeBinary(16)),
        (ValueLogicalType::Json, DataType::LargeBinary),
        (
            ValueLogicalType::Physical,
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        ),
    ] {
        let value = FunctionValueType::try_with_logical_type(layout, true, logical).unwrap();
        let key = FunctionValueType::new(DataType::Int32, false);
        let fields = vec![
            key.try_to_field("k").unwrap(),
            value.try_to_field("v").unwrap(),
        ];
        let source = FunctionValueType::from_legacy_declared_projection(
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(fields.into()),
                    false,
                )),
                true,
            ),
            true,
        );
        for kernel in kernels(&prepare("map_entries", &[source])) {
            assert!(!kernel.permits_selected_row_reuse());
            assert!(!kernel.supports_scalar_broadcast(0));
            let result = kernel.contract().result_type();
            assert!(result.nullable());
            let item = result.child_at(0).unwrap();
            assert!(!item.nullable());
            let novarocks_scalar_types::ValueKind::Struct(fields) = item.value_type().kind() else {
                unreachable!()
            };
            assert!(fields.iter().all(|f| f.row_name().is_none()));
            assert_eq!(item.child_at(0).unwrap(), key);
            assert_eq!(item.child_at(1).unwrap(), value);
        }
    }
}

#[test]
fn contiguous_selection_borrows_offsets_and_both_children_until_the_last_alias() {
    let source = map(false);
    let original = source.as_any().downcast_ref::<MapArray>().unwrap();
    let selection = Selection::try_sparse(5, &[1, 2, 3]).unwrap();
    let result = evaluate(
        "map_entries",
        ty(&source),
        selection,
        EvaluatedArgument::Column(&source),
    );
    assert_eq!(
        list(&result).value_offsets(),
        &original.value_offsets()[1..=4]
    );
    assert_eq!(
        list(&result).value_offsets().as_ptr(),
        original.value_offsets()[1..].as_ptr()
    );
    assert!(Arc::ptr_eq(entries(&result).column(0), original.keys()));
    assert!(Arc::ptr_eq(entries(&result).column(1), original.values()));
    let keys = Arc::downgrade(original.keys());
    let values = Arc::downgrade(original.values());
    let alias = entries(&result).column(1).clone();
    drop(source);
    assert!(keys.upgrade().is_some());
    drop(result);
    assert!(keys.upgrade().is_none());
    assert!(values.upgrade().is_some());
    drop(alias);
    assert!(values.upgrade().is_none());
}

#[test]
fn selected_entries_preserve_unsorted_keys_duplicates_null_values_and_empty_rows() {
    for sorted in [false, true] {
        let source = map(sorted);
        let original = source.as_any().downcast_ref::<MapArray>().unwrap();
        let sparse = Selection::try_sparse(5, &[0, 2, 4]).unwrap();
        let result = evaluate(
            "map_entries",
            ty(&source),
            sparse,
            EvaluatedArgument::Column(&source),
        );
        assert!(!Arc::ptr_eq(entries(&result).column(0), original.keys()));
        assert_eq!(keys(&result, 0), [2, 1]);
        assert!(result.is_null(1));
        assert_eq!(keys(&result, 2), [5, 5]);
        let values = entries(&result)
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            [Some("b"), None, Some("first"), Some("last")]
        );
        let sliced = source.slice(1, 3);
        let result = evaluate(
            "map_entries",
            ty(&source),
            Selection::all(3),
            EvaluatedArgument::Column(&sliced),
        );
        assert!(result.is_valid(0));
        assert!(keys(&result, 0).is_empty());
        assert!(result.is_null(1));
        assert_eq!(keys(&result, 2), [7]);
        let empty = Selection::try_sparse(5, &[]).unwrap();
        assert!(
            evaluate(
                "map_entries",
                ty(&source),
                empty,
                EvaluatedArgument::Column(&source)
            )
            .is_empty()
        );
    }
}

#[test]
fn compact_columns_and_nonzero_constant_pool_indices_keep_their_own_addresses() {
    let input = map(false);
    let selection = Selection::try_sparse(5, &[0, 2]).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        input.data_type(),
        input.slice(3, 2),
        Box::default(),
    )
    .unwrap();
    let output = evaluate(
        "map_entries",
        ty(&input),
        selection,
        EvaluatedArgument::SelectedColumn(&compact),
    );
    assert_eq!(keys(&output, 0), [7]);
    assert_eq!(keys(&output, 1), [5, 5]);
    let pool = pool(&input);
    for i in [2, 3] {
        let value = pool.value(i).unwrap();
        let result = evaluate(
            "map_entries",
            ty(&input),
            Selection::all(257),
            EvaluatedArgument::Constant(&value),
        );
        for row in 0..257 {
            if i == 2 {
                assert!(result.is_null(row));
            } else {
                assert_eq!(keys(&result, row), [7]);
            }
        }
    }
}

#[test]
fn raw_dictionary_backing_does_not_authorize_execution_on_encoded_children() {
    let dictionary: ArrayRef = Arc::new(StringArray::from(
        (0..128).map(|i| format!("entry-{i}")).collect::<Vec<_>>(),
    ));
    let encoded =
        DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0; 4]), dictionary.clone())
            .unwrap();
    let raw = maps(
        Arc::new(Int32Array::from(vec![1; 4])),
        Arc::new(encoded),
        &[0, 1, 2, 3, 4],
        None,
        false,
    );
    let source = FunctionValueType::from_legacy_declared_projection(raw.data_type().clone(), true);
    let checked = pool(&raw);
    let value = checked.value(3).unwrap();
    let selection = Selection::try_sparse(4, &[0, 2]).unwrap();
    let prior =
        SelectedValues::try_new(selection, raw.data_type(), raw.slice(0, 2), Box::default())
            .unwrap();
    let sliced = raw.slice(1, 3);
    for (selection, argument) in [
        (Selection::all(4), EvaluatedArgument::Column(&raw)),
        (Selection::all(3), EvaluatedArgument::Column(&sliced)),
        (Selection::all(1), EvaluatedArgument::Constant(&value)),
        (selection, EvaluatedArgument::SelectedColumn(&prior)),
    ] {
        let map = argument
            .array()
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap();
        let dict = map
            .values()
            .as_any()
            .downcast_ref::<DictionaryArray<Int8Type>>()
            .unwrap();
        assert_eq!(dict.values().len(), 128);
        for name in ["map_entries", "cardinality"] {
            for kernel in kernels(&prepare(name, std::slice::from_ref(&source))) {
                let mut runtime = instance(kernel);
                let control = EvaluationRecorder::new(false, None);
                assert!(matches!(
                    runtime.evaluate(selection, &[argument], &control),
                    Err(KernelFailure::InvalidProgram(_))
                ));
                let after = EvaluationRecorder::new(false, None);
                assert_eq!(
                    runtime
                        .evaluate(selection, &[argument], &after)
                        .unwrap_err(),
                    KernelFailure::InstanceFailed
                );
                assert!(after.snapshot().events.is_empty());
            }
        }
    }
}

#[test]
fn public_entries_keep_the_input_order_while_map_keys_sorts() {
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use novarocks_functions::testkit::scalar::{
        ExpectedRow::{SqlNull, Value},
        ScalarCase, check_scalar,
    };
    let source = maps(
        Arc::new(Int32Array::from(vec![2, 1])),
        Arc::new(StringArray::from(vec![Some("b"), None])),
        &[0, 2, 2, 2, 2],
        Some(vec![true, true, false, false]),
        false,
    );
    let entries = StructArray::new(
        vec![
            Field::new("", DataType::Int32, false),
            Field::new("", DataType::Utf8, true),
        ]
        .into(),
        vec![
            Arc::new(Int32Array::from(vec![2, 1])),
            Arc::new(StringArray::from(vec![Some("b"), None])),
        ],
        None,
    );
    let expected: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(entries.data_type().clone(), false)),
        OffsetBuffer::new(vec![0, 2, 2, 2, 2].into()),
        Arc::new(entries),
        Some(NullBuffer::from(vec![true, true, false, false])),
    ));
    let arguments = [argument(ty(&source))];
    let call = CallCase::scalar(
        "map_entries",
        catalogue(),
        CallBinding::User("map_entries"),
        &arguments,
    );
    let runtime = [EvaluatedArgument::Column(&source)];
    let result = ty(&expected);
    let case = ScalarCase::new(
        call,
        4,
        &runtime,
        &result,
        Some(&expected),
        &[Value, Value, SqlNull, SqlNull],
    );
    let report = check_scalar(&case).unwrap();
    assert_eq!(
        report.pair.call_effects().own_row_error,
        novarocks_functions::FunctionIntrinsicRowError::NoRowError
    );
    let sorted = evaluate(
        "map_keys",
        ty(&source),
        Selection::all(4),
        EvaluatedArgument::Column(&source),
    );
    assert_eq!(
        list(&sorted).value(0).to_data(),
        Int32Array::from(vec![1, 2]).to_data()
    );
}
