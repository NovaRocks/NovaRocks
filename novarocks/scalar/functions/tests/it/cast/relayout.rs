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
    Arc, ArrayRef, DataType, EvaluatedArgument, FunctionValueType, KernelFailure,
    LargeIntConversionControl as Control, Selection,
};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, LargeBinaryArray, LargeListArray, LargeStringArray,
    ListArray, StringArray, StringViewArray, types::Int32Type,
};
use novarocks_functions::PreparedCastRecipe;
use novarocks_scalar_types::TrinoCastMode;

fn convert(
    input: &ArrayRef,
    target: &DataType,
    indices: &[usize],
) -> Result<ArrayRef, KernelFailure> {
    let source = FunctionValueType::new(input.data_type().clone(), true);
    let output = FunctionValueType::new(target.clone(), true);
    let recipe =
        PreparedCastRecipe::try_new_trino(&source, &output, TrinoCastMode::Implicit, &Control)
            .unwrap();
    let selected = recipe.evaluate_selected(
        EvaluatedArgument::Column(input),
        Selection::try_sparse(input.len(), indices).unwrap(),
        &[],
        &Control,
    )?;
    assert!(selected.errors().is_empty());
    assert_eq!(selected.values().data_type(), target);
    Ok(selected.values().clone())
}

#[test]
fn byte_relayout_reads_only_selected_values_in_each_direction() {
    let long = "雪 and long string";
    let text = vec![
        Some("prefix"),
        Some("a"),
        Some(long),
        None,
        Some("unused"),
        Some(long),
    ];
    let bytes = vec![
        Some(&b"prefix"[..]),
        Some(&b"\xff"[..]),
        Some(&b"binary with non-text \xff"[..]),
        None,
        Some(&b""[..]),
        Some(&b"binary with non-text \xff"[..]),
    ];
    macro_rules! layouts {
        ($values:expr, $($ty:ty),+) => {{
            let inputs: Vec<ArrayRef> = vec![$(Arc::new(<$ty>::from($values.clone()))),+];
            let expected: Vec<ArrayRef> = vec![$(Arc::new(<$ty>::from(vec![
                $values[1], $values[2], None, $values[5],
            ]))),+];
            for source in inputs {
                for target in &expected {
                    let output = convert(&source.slice(1,5), target.data_type(), &[0,1,2,4]).unwrap();
                    assert_eq!(output.to_data(), target.to_data());
                }
            }
        }};
    }
    layouts!(text, StringArray, LargeStringArray, StringViewArray);
    layouts!(bytes, BinaryArray, LargeBinaryArray, BinaryViewArray);
}

#[test]
fn list_relayout_rebases_sliced_offsets_and_preserves_nulls() {
    let rows = [
        Some(vec![Some(99)]),
        Some(vec![Some(1), None]),
        None,
        Some(vec![Some(2)]),
        Some(vec![]),
    ];
    macro_rules! array {
        ($ty:ty,$rows:expr) => {
            Arc::new(<$ty>::from_iter_primitive::<Int32Type, _, _>($rows)) as ArrayRef
        };
    }
    let selected = [rows[1].clone(), None, rows[4].clone()];
    for (input, expected) in [
        (
            array!(ListArray, rows.clone()),
            array!(LargeListArray, selected.clone()),
        ),
        (array!(LargeListArray, rows), array!(ListArray, selected)),
    ] {
        let output = convert(&input.slice(1, 4), expected.data_type(), &[0, 1, 3]).unwrap();
        assert_eq!(output.to_data(), expected.to_data());
    }
}

#[test]
fn sorted_map_relayout_omits_masked_entries_and_retains_key_order() {
    use arrow_array::{Int32Array, MapArray, StructArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::Field;
    let field = |value| {
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int32, false),
                    Field::new("value", value, true),
                ]
                .into(),
            ),
            false,
        ))
    };
    let long = &b"long map payload\xff"[..];
    let source = field(DataType::LargeBinary);
    let DataType::Struct(fields) = source.data_type() else {
        unreachable!()
    };
    let entries = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5])),
            Arc::new(LargeBinaryArray::from(vec![
                Some(long),
                None,
                Some(long),
                Some(long),
                None,
                Some(long),
            ])),
        ],
        None,
    );
    let input = MapArray::new(
        source,
        OffsetBuffer::new(vec![0, 1, 3, 4, 5, 6].into()),
        entries,
        Some(NullBuffer::from(vec![true, true, false, true, true])),
        true,
    );
    let input = Arc::new(input.slice(1, 4)) as ArrayRef;
    for (from, to) in [
        (DataType::LargeBinary, DataType::BinaryView),
        (DataType::BinaryView, DataType::LargeBinary),
    ] {
        let source = if from == DataType::BinaryView {
            convert(&input, &DataType::Map(field(from), true), &[0, 1, 2, 3]).unwrap()
        } else {
            input.clone()
        };
        let selected =
            convert(&source, &DataType::Map(field(to.clone()), true), &[0, 1, 3]).unwrap();
        let output = selected.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(output.value_offsets(), [0, 2, 2, 3]);
        assert!(output.is_null(1));
        assert_eq!(
            output.keys().to_data(),
            Int32Array::from(vec![1, 2, 5]).to_data()
        );
        let expected = vec![None, Some(long), Some(long)];
        assert_eq!(
            output.values().to_data(),
            if to == DataType::BinaryView {
                BinaryViewArray::from(expected).to_data()
            } else {
                LargeBinaryArray::from(expected).to_data()
            }
        );
    }
}
