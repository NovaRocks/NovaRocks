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

//! The shared output check must fail on its own, without a production refusal.

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, DictionaryArray, Int32Array, ListArray, MapArray, NullArray, StringArray, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields};
use novarocks_functions::testkit::output_contract::{
    DeliveredOutput, OutputViolation, check_output, check_reachable,
};
use novarocks_functions::{DataFailureReason, RowDataError};
use novarocks_scalar_types::{FunctionIntrinsicRowError, FunctionValueType};

const ROWS: [usize; 3] = [1, 4, 9];

fn declared(ty: &DataType, nullable: bool) -> FunctionValueType {
    FunctionValueType::new(ty.clone(), nullable)
}

fn check(
    values: &ArrayRef,
    errors: &[RowDataError],
    declared: &FunctionValueType,
) -> Result<(), OutputViolation> {
    check_output(
        DeliveredOutput {
            values,
            errors,
            original_rows: Some(&ROWS),
        },
        declared,
        FunctionIntrinsicRowError::MayRaise,
    )
}

fn row_error(ordinal: usize) -> RowDataError {
    RowDataError::with_static_reason(ordinal, DataFailureReason::InvalidValue, "bad row")
}

fn missing(ordinal: usize, path: &str) -> Result<(), OutputViolation> {
    Err(OutputViolation::RequiredNull {
        ordinal,
        original_row: ROWS[ordinal],
        path: path.into(),
    })
}

#[test]
fn a_successful_null_is_named_by_its_original_row_and_an_error_slot_is_skipped() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(7), None]));
    let errors = [row_error(2)];
    let ty = DataType::Int32;
    assert_eq!(check(&values, &errors, &declared(&ty, true)), Ok(()));
    assert_eq!(
        check(&values, &errors, &declared(&ty, false)),
        missing(0, "value")
    );
    // Without the first NULL, only the slot of the reported error is NULL.
    let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(3), Some(7), None]));
    assert_eq!(check(&values, &errors, &declared(&ty, false)), Ok(()));
    assert_eq!(
        check(&values, &[], &declared(&ty, false)),
        missing(2, "value")
    );
}

#[test]
fn the_shape_and_error_journal_are_checked_before_values() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(7), None]));
    let required = declared(&DataType::Int32, false);
    for errors in [
        vec![row_error(1)],
        vec![row_error(3)],
        vec![row_error(2), row_error(0)],
        vec![row_error(0), row_error(0)],
    ] {
        let ordinal = errors.last().unwrap().selected_ordinal();
        assert_eq!(
            check(&values, &errors, &required),
            Err(OutputViolation::RowErrorPosition { ordinal })
        );
    }
    assert_eq!(
        check(&values, &[], &declared(&DataType::Int64, true)),
        Err(OutputViolation::Type {
            expected: DataType::Int64,
            actual: DataType::Int32,
        })
    );
    assert_eq!(
        check_output(
            DeliveredOutput {
                values: &values,
                errors: &[row_error(0)],
                original_rows: Some(&ROWS),
            },
            &declared(&DataType::Int32, true),
            FunctionIntrinsicRowError::NoRowError,
        ),
        Err(OutputViolation::UndeclaredRowError { ordinal: 0 })
    );
    assert_eq!(
        check_output(
            DeliveredOutput {
                values: &values,
                errors: &[],
                original_rows: Some(&ROWS[..2]),
            },
            &declared(&DataType::Int32, true),
            FunctionIntrinsicRowError::MayRaise,
        ),
        Err(OutputViolation::Length {
            expected: 2,
            actual: 3,
        })
    );
}

#[test]
fn dictionary_keys_and_referenced_values_both_count_as_null() {
    let words: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
    let dictionary = |keys: Vec<Option<i32>>| -> ArrayRef {
        Arc::new(DictionaryArray::<Int32Type>::new(
            Int32Array::from(keys),
            words.clone(),
        ))
    };
    let required = |values: &ArrayRef| {
        // The walk is by value, so the declaration names the plain text.
        check_reachable(
            values.as_ref(),
            declared(&DataType::Utf8, false).value_type(),
        )
    };
    assert_eq!(required(&dictionary(vec![Some(0), Some(0)])), Ok(()));
    assert_eq!(
        required(&dictionary(vec![Some(0), None])),
        Err((1, "value".into()))
    );
    assert_eq!(
        required(&dictionary(vec![Some(1), Some(0)])),
        Err((0, "value".into()))
    );
}

#[test]
fn a_null_parent_hides_its_children_and_a_live_parent_does_not() {
    let fields = Fields::from(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
    ]);
    let ty = DataType::Struct(Fields::from(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, false),
    ]));
    let row = |parents: Vec<bool>| -> ArrayRef {
        Arc::new(StructArray::new(
            fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
            ],
            Some(NullBuffer::from(parents)),
        ))
    };
    let walk =
        |values: &ArrayRef| check_reachable(values.as_ref(), declared(&ty, true).value_type());
    assert_eq!(walk(&row(vec![true, false, true])), Ok(()));
    assert_eq!(
        walk(&row(vec![true, true, true])),
        Err((1, "value.name".into()))
    );
}

#[test]
fn list_and_map_children_follow_the_real_offsets_of_live_parents() {
    let item = |nullable| Arc::new(Field::new("item", DataType::Int32, nullable));
    // Row 0 is empty, row 1 is a NULL over a real range, row 2 holds the last item.
    let list = |parents: Vec<bool>, items: Vec<Option<i32>>| -> ArrayRef {
        Arc::new(ListArray::new(
            item(true),
            OffsetBuffer::new(vec![0, 0, 2, 3].into()),
            Arc::new(Int32Array::from(items)),
            Some(NullBuffer::from(parents)),
        ))
    };
    let ty = declared(&DataType::List(item(false)), true);
    let walk = |values: &ArrayRef, ty: &FunctionValueType| {
        check_reachable(values.as_ref(), ty.value_type())
    };
    let hidden = vec![None, None, Some(3)];
    assert_eq!(
        walk(&list(vec![true, false, true], hidden.clone()), &ty),
        Ok(())
    );
    assert_eq!(
        walk(&list(vec![true, true, true], hidden), &ty),
        Err((1, "value[]".into()))
    );
    let sliced = list(vec![true, false, true], vec![Some(1), Some(2), None]).slice(2, 1);
    assert_eq!(walk(&sliced, &ty), Err((0, "value[]".into())));

    let entries = Fields::from(vec![
        Field::new("key", DataType::Int32, false),
        Field::new("value", DataType::Int32, true),
    ]);
    let map: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(entries.clone()),
            false,
        )),
        OffsetBuffer::new(vec![0, 1, 2].into()),
        StructArray::new(
            entries,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![Some(10), None])),
            ],
            None,
        ),
        None,
        false,
    ));
    let strict = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", DataType::Int32, false),
            ])),
            false,
        )),
        false,
    );
    assert_eq!(walk(&map, &declared(map.data_type(), true)), Ok(()));
    assert_eq!(
        walk(&map, &declared(&strict, true)),
        Err((1, "value[].value".into()))
    );
}

#[test]
fn an_untyped_null_result_is_null_at_every_row() {
    let values: ArrayRef = Arc::new(NullArray::new(3));
    assert_eq!(
        check(&values, &[], &declared(&DataType::Null, true)),
        Ok(())
    );
}
