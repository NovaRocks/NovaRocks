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
use arrow_array::{Decimal128Array, Float64Array, Int32Array, MapArray, StructArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::Field;
use novarocks_scalar_types::{CompilePhase, TemporalPrecision, TemporalType};

fn common(
    source: FunctionValueType,
    target: &FunctionValueType,
    policy: DecimalOverflowPolicy,
) -> PreparedCallPair {
    let pair = prepare(ArrayCommon, &source, target, policy);
    for kernel in kernels(&pair) {
        assert_eq!(kernel.contract().result_type(), target);
        assert_eq!(
            kernel.contract().effects().own_row_error,
            FunctionIntrinsicRowError::MayRaise
        );
    }
    pair
}

fn list(item: &FunctionValueType, nullable: bool) -> FunctionValueType {
    novarocks_scalar_types::list_value_type_with_construction::<std::convert::Infallible>(
        item,
        nullable,
        ValueTypeStorageLifetime::pure(),
        None,
    )
    .unwrap()
}
#[test]
fn common_decimal_double_uses_independent_reference_bits_on_original_selected_addresses() {
    let source = FunctionValueType::new(DataType::Decimal128(20, 1), false);
    let target = FunctionValueType::new(DataType::Float64, false);
    let prepared = common(source, &target, DecimalOverflowPolicy::OutputNull);
    let values: ArrayRef = Arc::new(
        Decimal128Array::from(vec![0_i128, 90071992547409930, 0, 45035996273704965])
            .with_precision_and_scale(20, 1)
            .unwrap(),
    );
    let rows = [1, 3];
    let selection = Selection::try_sparse(4, &rows).unwrap();
    let arguments = [EvaluatedArgument::Column(&values)];
    for mut instance in instances(&prepared) {
        let out = instance
            .evaluate_checked(selection, &arguments, &EvaluationRecorder::new(false, None))
            .unwrap();
        assert_eq!(out.selection().iter().collect::<Vec<_>>(), rows);
        assert!(out.errors().is_empty());
        let actual = out
            .values()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(
            actual
                .values()
                .iter()
                .map(|x| x.to_bits())
                .collect::<Vec<_>>(),
            [0x4340000000000000_u64, 0x4330000000000000_u64]
        );
    }
    let compact: ArrayRef = Arc::new(
        Decimal128Array::from(vec![90071992547409930_i128, 45035996273704965])
            .with_precision_and_scale(20, 1)
            .unwrap(),
    );
    let selected = novarocks_functions::SelectedValues::try_new(
        selection,
        &DataType::Decimal128(20, 1),
        compact,
        Box::new([]),
    )
    .unwrap();
    let arguments = [EvaluatedArgument::SelectedColumn(&selected)];
    for mut instance in instances(&prepared) {
        let from_selected = instance
            .evaluate_checked(selection, &arguments, &EvaluationRecorder::new(false, None))
            .unwrap();
        assert!(from_selected.errors().is_empty());
        assert_eq!(
            from_selected
                .values()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values()
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            [0x4340000000000000_u64, 0x4330000000000000_u64]
        );
    }
}
#[test]
fn common_cv_keeps_the_original_nonzero_pool_ordinal() {
    use novarocks_functions::{ConstantPolicy, ConstantPool};
    let source = FunctionValueType::new(DataType::Decimal128(20, 1), false);
    let values = Decimal128Array::from(vec![7_i128, 90071992547409930, 9])
        .with_precision_and_scale(20, 1)
        .unwrap();
    let pool = ConstantPool::try_new(
        Arc::new(source.try_to_field("original-common-cv").unwrap()),
        source.clone(),
        values.to_data(),
        ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 64,
            max_logical_elements: 4096,
            max_retained_buffer_bytes: 65536,
            max_type_depth: 8,
            max_type_nodes: 64,
            max_dictionary_depth: 4,
            max_metadata_bytes: 4096,
            max_library_validation_work: 65536,
            max_library_validation_bytes: 131072,
        },
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let value = pool.value(1).unwrap();
    let original = Arc::clone(value.pool().array());
    let prepared = common(
        source,
        &FunctionValueType::new(DataType::Float64, false),
        DecimalOverflowPolicy::ReportError,
    );
    let args = [EvaluatedArgument::Constant(&value)];
    let rows = [1, 3];
    for mut instance in instances(&prepared) {
        let out = instance
            .evaluate_checked(
                Selection::try_sparse(4, &rows).unwrap(),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert_eq!(value.ordinal(), 1);
        assert!(Arc::ptr_eq(&original, value.pool().array()));
        assert_eq!(
            out.values()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values()
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            [0x4340000000000000_u64; 2]
        );
    }
}
fn common_list_type(leaf: DataType, leaf_nullable: bool, root_nullable: bool) -> FunctionValueType {
    use arrow_schema::Field;
    FunctionValueType::new(
        DataType::List(Arc::new(Field::new(
            "item",
            DataType::List(Arc::new(Field::new("item", leaf, leaf_nullable))),
            true,
        ))),
        root_nullable,
    )
}

#[test]
fn common_varchar_view_width_widening_prepares_replays_and_preserves_rows() {
    use arrow_array::{ListArray, StringViewArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use novarocks_scalar_types::{
        CharacterKind, CharacterType, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime, list_value_type_with_construction,
    };

    let text = "a non-inline source value";
    let scalar: ArrayRef = Arc::new(StringViewArray::from(vec![Some(text), None]));
    let storage = ValueTypeStorageLifetime::pure();
    let bounded = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 32).unwrap()),
            true,
            storage.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(&DataType::Utf8View, storage.clone()).unwrap(),
    )
    .unwrap();
    let unbounded = FunctionValueType::new(DataType::Utf8View, true);
    assert_ne!(bounded.value_type().kind(), unbounded.value_type().kind());
    let run = |source: &FunctionValueType, target: &FunctionValueType, values: &ArrayRef| {
        let prepared = common(source.clone(), target, DecimalOverflowPolicy::ReportError);
        let output = super::run(
            &prepared,
            EvaluatedArgument::Column(values),
            Selection::all(values.len()),
        );
        assert_eq!(output.data_type(), target.data_type());
        output
    };
    let offset = ty(DataType::LargeUtf8);
    let widened = run(&bounded, &offset, &scalar);
    let widened = widened
        .as_any()
        .downcast_ref::<arrow_array::LargeStringArray>()
        .unwrap();
    assert_eq!(widened.value(0), text);
    assert!(widened.is_null(1));
    binding::reject(ArrayCommon, &offset, &bounded);
    let widened = run(&bounded, &unbounded, &scalar);
    let widened = widened.as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(widened.value(0), text);
    assert!(widened.is_null(1));

    let list_type = |item| {
        list_value_type_with_construction::<std::convert::Infallible>(
            item,
            true,
            storage.clone(),
            None,
        )
        .unwrap()
    };
    let source = list_type(&bounded);
    let target = list_type(&unbounded);
    let DataType::List(field) = source.data_type() else {
        panic!("fixture List");
    };
    let lists: ArrayRef = Arc::new(
        ListArray::try_new(
            field.clone(),
            OffsetBuffer::new(vec![0_i32, 2, 2, 2].into()),
            scalar,
            Some(NullBuffer::from(vec![true, false, true])),
        )
        .unwrap(),
    );
    let widened = run(&source, &target, &lists);
    let widened = widened.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(widened.value_offsets(), &[0, 2, 2, 2]);
    assert!(widened.is_null(1));
    assert!(!widened.is_null(2));
    let item = widened
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(item.value(0), text);
    assert!(item.is_null(1));
}

#[test]
fn common_recursive_lists_keep_required_roots_parent_null_empty_and_null_child() {
    use arrow_array::ListArray;
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    for nullable_root in [false, true] {
        let from = common_list_type(DataType::Decimal128(20, 1), true, nullable_root);
        let to = common_list_type(DataType::Float64, true, nullable_root);
        let coefficients: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                Some(90071992547409930_i128),
                None,
                Some(45035996273704965),
            ])
            .with_precision_and_scale(20, 1)
            .unwrap(),
        );
        let DataType::List(inner_field) = from.data_type() else {
            unreachable!()
        };
        let DataType::List(leaf_field) = inner_field.data_type() else {
            unreachable!()
        };
        let inner: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::clone(leaf_field),
                OffsetBuffer::new(vec![0_i32, 2, 2, 2, 3].into()),
                coefficients,
                Some(NullBuffer::from(vec![true, true, false, true])),
            )
            .unwrap(),
        );
        let source: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::clone(inner_field),
                OffsetBuffer::new(vec![0_i32, 2, 3, 4, 4].into()),
                inner,
                nullable_root.then(|| NullBuffer::from(vec![true, false, true, true])),
            )
            .unwrap(),
        );
        let original = Arc::clone(&source);
        let prepared = common(from.clone(), &to, DecimalOverflowPolicy::OutputNull);
        for mut instance in instances(&prepared) {
            let evaluated_arguments = [EvaluatedArgument::Column(&source)];
            let output = instance
                .evaluate_checked(
                    Selection::all(4),
                    &evaluated_arguments,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(Arc::ptr_eq(&source, &original));
            assert_eq!(source.data_type(), from.data_type());
            assert_eq!(output.values().data_type(), to.data_type());
            assert_eq!(output.selection().iter().collect::<Vec<_>>(), [0, 1, 2, 3]);
            assert!(output.errors().is_empty());
            let outer = output
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(outer.is_null(1), nullable_root);
            assert_eq!(outer.value_length(3), 0);
            let first = outer.value(0);
            let first = first.as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(first.value_length(1), 0);
            let values = first.value(0);
            let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(values.value(0).to_bits(), 0x4340000000000000_u64);
            assert!(values.is_null(1));
            if !nullable_root {
                let row = outer.value(1);
                assert!(row.as_any().downcast_ref::<ListArray>().unwrap().is_null(0));
            }
            let last = outer.value(2);
            let values = last.as_any().downcast_ref::<ListArray>().unwrap().value(0);
            assert_eq!(
                values
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(0)
                    .to_bits(),
                0x4330000000000000_u64
            );
        }
    }
}

#[test]
fn common_nested_timestamp_precision_widening_keeps_values_and_nulls() {
    use arrow_array::{ListArray, TimestampMicrosecondArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use novarocks_scalar_types::{
        TemporalPrecision, TemporalType, TemporalValue, ValueKind, ValueLayout, ValueTypeRef,
        ValueTypeStorageLifetime,
    };

    let timestamp_array = |declaration: TemporalType| {
        let storage = ValueTypeStorageLifetime::pure();
        let item = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(ValueKind::Temporal(declaration), true, storage.clone()).unwrap(),
            ValueLayout::try_new(&declaration.carrier(), storage).unwrap(),
        )
        .unwrap();
        let inner = list(&item, true);
        list(&inner, false)
    };
    for (source_precision, target_precision, micros) in [
        (
            TemporalPrecision::DEFAULT,
            TemporalPrecision::MICROSECONDS,
            1_000,
        ),
        (
            TemporalPrecision::MICROSECONDS,
            TemporalPrecision::new(7).unwrap(),
            1_001,
        ),
    ] {
        let source_decl = TemporalType::Timestamp(source_precision);
        let target_decl = TemporalType::Timestamp(target_precision);
        let source_type = timestamp_array(source_decl);
        let target_type = timestamp_array(target_decl);
        let DataType::List(inner_field) = source_type.data_type() else {
            unreachable!()
        };
        let DataType::List(item_field) = inner_field.data_type() else {
            unreachable!()
        };
        let inner: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::clone(item_field),
                OffsetBuffer::new(vec![0_i32, 2, 2, 3, 3].into()),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(-micros),
                    None,
                    Some(micros),
                ])),
                Some(NullBuffer::from(vec![true, true, true, false])),
            )
            .unwrap(),
        );
        let source: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::clone(inner_field),
                OffsetBuffer::new(vec![0_i32, 3, 4].into()),
                inner,
                None,
            )
            .unwrap(),
        );
        let prepared = common(
            source_type,
            &target_type,
            DecimalOverflowPolicy::ReportError,
        );
        for mut instance in instances(&prepared) {
            let evaluated_arguments = [EvaluatedArgument::Column(&source)];
            let output = instance
                .evaluate_checked(
                    Selection::all(2),
                    &evaluated_arguments,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert!(output.errors().is_empty());
            assert_eq!(output.values().data_type(), target_type.data_type());
            let outer = output
                .values()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(outer.value_offsets(), &[0, 3, 4]);
            let inner = outer.values().as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(inner.value_offsets(), &[0, 2, 2, 3, 3]);
            assert!(inner.is_null(3));

            let expected = [
                Some(TemporalValue::from_i64_carrier(source_decl, -micros).unwrap()),
                None,
                Some(TemporalValue::from_i64_carrier(source_decl, micros).unwrap()),
            ];
            assert_eq!(
                inner.values().to_data(),
                super::temporal::temporal_array(expected, target_decl).to_data()
            );
        }
    }
}

#[test]
fn common_recursive_cap38_data_is_owned_and_null_parent_hides_unreachable_child() {
    use arrow_array::ListArray;
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    let from = common_list_type(DataType::Decimal128(38, 0), false, true);
    let to = common_list_type(DataType::Decimal128(38, 1), false, true);
    let DataType::List(inner_field) = from.data_type() else {
        unreachable!()
    };
    let DataType::List(leaf_field) = inner_field.data_type() else {
        unreachable!()
    };
    let coefficients: ArrayRef = Arc::new(
        Decimal128Array::from(vec![1_i128, 10_i128.pow(37), 10_i128.pow(37)])
            .with_precision_and_scale(38, 0)
            .unwrap(),
    );
    let inner: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::clone(leaf_field),
            OffsetBuffer::new(vec![0_i32, 1, 2, 3].into()),
            coefficients,
            None,
        )
        .unwrap(),
    );
    let source: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::clone(inner_field),
            OffsetBuffer::new(vec![0_i32, 1, 2, 3].into()),
            inner,
            Some(NullBuffer::from(vec![true, false, true])),
        )
        .unwrap(),
    );
    let prepared = common(from, &to, DecimalOverflowPolicy::OutputNull);
    for mut instance in instances(&prepared) {
        let evaluated_arguments = [EvaluatedArgument::Column(&source)];
        let output = instance
            .evaluate_checked(
                Selection::all(3),
                &evaluated_arguments,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert_eq!(output.errors().len(), 1);
        assert_eq!(output.errors()[0].selected_ordinal(), 2);
        assert_eq!(
            output.errors()[0].reason(),
            novarocks_functions::DataFailureReason::Domain(kernel_reason::NUMERIC_OUT_OF_RANGE)
        );
        let outer = output
            .values()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert!(outer.is_null(1));
        assert!(outer.is_null(2));
        let first = outer.value(0);
        let values = first.as_any().downcast_ref::<ListArray>().unwrap().value(0);
        assert_eq!(
            values
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0),
            10
        );
        assert_eq!(output.values().data_type(), to.data_type());
    }
}

#[test]
fn common_unknown_lift_and_list_unknown_identity_do_not_grant_scalar_unknown_identity() {
    use arrow_array::NullArray;
    let unknown = FunctionValueType::new(DataType::Null, true);
    let target = FunctionValueType::new(DataType::Float64, true);
    let source: ArrayRef = Arc::new(NullArray::new(3));
    let prepared = common(unknown.clone(), &target, DecimalOverflowPolicy::ReportError);
    for mut instance in instances(&prepared) {
        let evaluated_arguments = [EvaluatedArgument::Column(&source)];
        let output = instance
            .evaluate_checked(
                Selection::all(3),
                &evaluated_arguments,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert_eq!(source.logical_null_count(), 3);
        assert_eq!(output.values().data_type(), &DataType::Float64);
        assert_eq!(output.values().logical_null_count(), 3);
        assert!(output.errors().is_empty());
    }
}
// This actual port assertion is intentionally stronger than is_identity().
#[test]
fn common_list_unknown_root_widen_reaches_the_original_identity_port() {
    use arrow_array::{ListArray, NullArray};
    use arrow_buffer::OffsetBuffer;
    let source_type = FunctionValueType::new(
        DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Null,
            true,
        ))),
        false,
    );
    let target_type = FunctionValueType::new(source_type.data_type().clone(), true);
    let DataType::List(field) = source_type.data_type() else {
        unreachable!()
    };
    let values: ArrayRef = Arc::new(NullArray::new(3));
    let source: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(vec![0_i32, 2, 3].into()),
            values,
            None,
        )
        .unwrap(),
    );
    let original = Arc::clone(&source);
    let prepared = common(
        source_type.clone(),
        &target_type,
        DecimalOverflowPolicy::ReportError,
    );
    for mut instance in instances(&prepared) {
        let evaluated_arguments = [EvaluatedArgument::Column(&source)];
        let output = instance
            .evaluate_checked(
                Selection::all(2),
                &evaluated_arguments,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(Arc::ptr_eq(&source, &original));
        assert_eq!(source.data_type(), source_type.data_type());
        assert_eq!(output.values().data_type(), target_type.data_type());
        assert!(output.errors().is_empty());
        let list = output
            .values()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(list.null_count(), 0);
        assert_eq!(list.value_length(0), 2);
        assert_eq!(list.value_length(1), 1);
        assert_eq!(list.values().logical_null_count(), 3);
    }
}
pub(super) fn map_type(key: TemporalType) -> FunctionValueType {
    let lifetime = ValueTypeStorageLifetime::pure();
    let fields = vec![
        Arc::new(Field::new("key", key.carrier(), false)),
        Arc::new(Field::new("value", DataType::Int32, true)),
    ];
    let layout = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(fields.into()),
            false,
        )),
        false,
    );
    let value = ValueTypeRef::try_new(
        ValueKind::Map {
            key: ValueTypeRef::try_new(ValueKind::Temporal(key), false, lifetime.clone()).unwrap(),
            value: ValueTypeRef::try_new(
                ValueKind::Scalar(DataType::Int32),
                true,
                lifetime.clone(),
            )
            .unwrap(),
        },
        true,
        lifetime.clone(),
    )
    .unwrap();
    FunctionValueType::try_from_value(value, ValueLayout::try_new(&layout, lifetime).unwrap())
        .unwrap()
}

#[test]
fn nested_temporal_assignment_rounds_once_and_reports_the_original_row() {
    let pico = TemporalType::Timestamp(TemporalPrecision::PICOSECONDS);
    let micros = TemporalType::Timestamp(TemporalPrecision::MICROSECONDS);
    let source = map_type(pico);
    let target = map_type(micros);
    let high = i128::from(i64::MAX) * 1_000_000;
    let keys = super::temporal::temporal_array(
        [0, 400_000, high + 900_000, high + 900_000]
            .map(|picos| Some(V::Timestamp(TemporalMicros::from_picos(picos).unwrap()))),
        pico,
    );
    let DataType::Map(entries, false) = source.data_type() else {
        panic!("source map")
    };
    let DataType::Struct(fields) = entries.data_type() else {
        panic!("source fields")
    };
    let array: ArrayRef = Arc::new(MapArray::new(
        entries.clone(),
        OffsetBuffer::new(vec![0, 2, 3, 4].into()),
        StructArray::new(
            fields.clone(),
            vec![keys, Arc::new(Int32Array::from(vec![1, 2, 3, 4]))],
            None,
        ),
        Some(vec![true, false, true].into()),
        false,
    ));

    let pair = prepare(TemporalWriteAssignment, &source, &target, ReportError);
    check_refusals(&pair, &array, Selection::all(3));
    for mut execution in instances(&pair) {
        let arguments = [EvaluatedArgument::Column(&array)];
        let output = execution
            .evaluate_checked(
                Selection::all(3),
                &arguments,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        let map = output.values().as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(map.data_type(), target.data_type());
        assert_eq!(map.value_offsets(), &[0, 0, 0, 0]);

        assert_eq!(map.null_count(), 3);
        let errors = output.errors();
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[0].selected_ordinal(), 0);
        assert_eq!(
            errors[0].reason(),
            DataFailureReason::Domain(kernel_reason::INVALID_CAST_ARGUMENT)
        );
        assert_eq!(errors[1].selected_ordinal(), 2);
        assert_eq!(
            errors[1].reason(),
            DataFailureReason::Domain(kernel_reason::INVALID_CAST_ARGUMENT)
        );
        assert!(errors[0].message().contains("duplicate keys"));
        assert!(errors[1].message().contains("temporal value out of range"));
    }
}

use arrow_array::{
    DictionaryArray, FixedSizeBinaryArray, FixedSizeListArray, Int8Array, LargeListArray,
    ListArray, types::Int8Type,
};
use arrow_buffer::ScalarBuffer;
use novarocks_functions::{
    RowDataError, SelectedValues, value_conversion::conversion_intermediate_type,
};
use novarocks_scalar_types::{NR_LOGICAL_TYPE_KEY, ValueField};
use std::collections::HashMap;

pub(super) fn assert_source_journal_refused(pair: &PreparedCallPair, source: &FunctionValueType) {
    let selection = Selection::all(2);
    let error = RowDataError::new(1, "input expression failed");
    let values = arrow_array::new_null_array(source.data_type(), 2);
    let child = SelectedValues::try_new(
        selection,
        source.data_type(),
        values,
        Box::new([error.clone()]),
    )
    .unwrap();
    let args = [EvaluatedArgument::SelectedColumn(&child)];
    for mut execution in instances(pair) {
        assert!(
            execution
                .evaluate(selection, &args, &EvaluationRecorder::new(false, None))
                .is_err()
        );
        assert_eq!(child.errors(), std::slice::from_ref(&error));
    }
}

#[test]
fn common_ordinary_kernel_refuses_unresolved_source_data_without_reclassifying_input() {
    let source = ty(DataType::Decimal128(20, 1));
    let pair = prepare(ArrayCommon, &source, &ty(DataType::Float64), OutputNull);
    assert_source_journal_refused(&pair, &source);
}

fn check_refusals(pair: &PreparedCallPair, values: &ArrayRef, selection: Selection<'_>) {
    let args = [EvaluatedArgument::Column(values)];
    for prepared in kernels(pair) {
        let baseline = EvaluationRecorder::new(false, None);
        instantiate(Arc::clone(&prepared))
            .evaluate_checked(selection, &args, &baseline)
            .unwrap();
        let trace = baseline.snapshot();
        assert!(trace.violation.is_none());
        assert!(!trace.events.is_empty());
        for position in trace.injectable_positions() {
            for cause in novarocks_functions::testkit::callback_causes([
                "invalid",
                "internal",
                "operational",
            ]) {
                let control = EvaluationRecorder::new(
                    false,
                    Some(Injection {
                        position,
                        cause: cause.clone(),
                    }),
                );
                let mut execution = instantiate(Arc::clone(&prepared));
                assert_eq!(
                    execution.evaluate(selection, &args, &control).unwrap_err(),
                    cause
                );
                assert_eq!(
                    execution.evaluate(selection, &args, &control).unwrap_err(),
                    KernelFailure::InstanceFailed
                );
                let refused = control.snapshot();
                assert_eq!(refused.events, trace.events[..position]);
                assert!(refused.violation.is_none());
            }
        }
    }
}

#[test]
fn opaque_and_common_preserve_the_first_refusal_without_a_footer() {
    let binary = ty(DataType::Binary);
    let source =
        FunctionValueType::try_with_logical_type(DataType::Binary, true, ValueLogicalType::Object)
            .unwrap();
    let input: ArrayRef = Arc::new(arrow_array::BinaryArray::from(vec![
        Some(&b"unaltered"[..]),
        None,
    ]));
    let pair = prepare(OpaqueBinary, &source, &binary, ReportError);
    let actual = run(&pair, EvaluatedArgument::Column(&input), Selection::all(2));
    assert_eq!(actual.to_data(), input.to_data());
    check_refusals(&pair, &input, Selection::all(2));
    let input: ArrayRef = Arc::new(
        Decimal128Array::from(vec![1, 2, 3])
            .with_precision_and_scale(20, 1)
            .unwrap(),
    );
    let pair = prepare(
        ArrayCommon,
        &ty(input.data_type().clone()),
        &ty(DataType::Float64),
        OutputNull,
    );
    check_refusals(&pair, &input, Selection::try_sparse(3, &[1, 2]).unwrap());
}

// Test fixtures author their semantic declarations before handing the
// metadata-free layout to the evaluator. The only nested wrapper is MAP entries.
fn erase(
    source: &FunctionValueType,
    target: &FunctionValueType,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
) -> ArrayRef {
    let mut data = argument.array().to_data();
    if let DataType::Map(entries, _) = source.data_type() {
        let child = data.child_data()[0]
            .clone()
            .into_builder()
            .data_type(entries.data_type().clone())
            .build()
            .unwrap();
        data = data
            .into_builder()
            .child_data(vec![child])
            .data_type(source.data_type().clone())
            .build()
            .unwrap();
    } else {
        data = data
            .into_builder()
            .data_type(source.data_type().clone())
            .build()
            .unwrap();
    }
    let normalized = arrow_array::make_array(data);
    let pair = prepare(OpaqueBinary, source, target, ReportError);
    run(&pair, EvaluatedArgument::Column(&normalized), selection)
}

fn physical(layout: DataType, nullable: bool) -> FunctionValueType {
    FunctionValueType::from_legacy_declared_projection(layout, nullable)
}
fn opaque_field(name: &str, opaque: bool) -> Arc<Field> {
    let mut metadata = HashMap::from([("provider.fact".to_owned(), "keep-original".to_owned())]);
    if opaque {
        metadata.insert(NR_LOGICAL_TYPE_KEY.to_owned(), "variant".to_owned());
    }
    Arc::new(Field::new(name, DataType::LargeBinary, true).with_metadata(metadata))
}
#[test]
fn opaque_changed_metadata_only_preserves_five_container_shapes_bytes_offsets_and_nulls() {
    let source_field = opaque_field("actual-item", true);
    let target_field = opaque_field("actual-item", false);
    let values: ArrayRef = Arc::new(arrow_array::LargeBinaryArray::from(vec![
        Some(&b"opaque original"[..]),
        None,
    ]));
    let list: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::clone(&source_field),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            Arc::clone(&values),
            None,
        )
        .unwrap(),
    );
    let large_list: ArrayRef = Arc::new(
        LargeListArray::try_new(
            Arc::clone(&source_field),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 1, 2])),
            Arc::clone(&values),
            None,
        )
        .unwrap(),
    );
    let fixed: ArrayRef = Arc::new(
        FixedSizeListArray::try_new(Arc::clone(&source_field), 1, Arc::clone(&values), None)
            .unwrap(),
    );
    let structure: ArrayRef = Arc::new(
        StructArray::try_new(
            vec![Arc::clone(&source_field)].into(),
            vec![Arc::clone(&values)],
            None,
        )
        .unwrap(),
    );
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let key_field = Arc::new(Field::new("key", DataType::Utf8, false));
    let entries = StructArray::try_new(
        vec![Arc::clone(&key_field), Arc::clone(&source_field)].into(),
        vec![keys, Arc::clone(&values)],
        None,
    )
    .unwrap();
    let entry_field = Arc::new(
        Field::new("entries", entries.data_type().clone(), false).with_metadata(HashMap::from([(
            "provider.map".to_owned(),
            "retain".to_owned(),
        )])),
    );
    let map: ArrayRef = Arc::new(
        MapArray::try_new(
            Arc::clone(&entry_field),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            entries,
            None,
            true,
        )
        .unwrap(),
    );
    let target_entries = entry_field
        .as_ref()
        .clone()
        .with_data_type(DataType::Struct(
            vec![key_field, Arc::clone(&target_field)].into(),
        ));
    let targets = [
        DataType::List(Arc::clone(&target_field)),
        DataType::LargeList(Arc::clone(&target_field)),
        DataType::FixedSizeList(Arc::clone(&target_field), 1),
        DataType::Struct(vec![Arc::clone(&target_field)].into()),
        DataType::Map(Arc::new(target_entries), true),
    ];
    for (source, target) in [list, large_list, fixed, structure, map]
        .into_iter()
        .zip(targets)
    {
        let target = physical(target, true);
        let output = erase(
            &physical(source.data_type().clone(), true),
            &target,
            EvaluatedArgument::Column(&source),
            Selection::all(2),
        );
        assert!(novarocks_scalar_types::arrow_data_types_exact(
            output.data_type(),
            target.data_type()
        ));
        let original = source.to_data();
        let output = output.to_data();
        assert_eq!(original.len(), output.len());
        assert_eq!(original.nulls(), output.nulls());
        assert_eq!(original.buffers(), output.buffers());
    }
    let source_type = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Variant,
    )
    .unwrap();
    let output = erase(
        &source_type,
        &physical(DataType::LargeBinary, true),
        EvaluatedArgument::Column(&values),
        Selection::all(2),
    );
    let output = output
        .as_any()
        .downcast_ref::<arrow_array::LargeBinaryArray>()
        .unwrap();
    assert_eq!(output.value(0), b"opaque original");
    assert!(output.is_null(1));
}

#[test]
fn opaque_sparse_conversion_preserves_typed_uuid_and_explicitly_decoded_plain_sibling() {
    let dictionary_values: ArrayRef = Arc::new(StringArray::from(
        (0..128).map(|i| format!("v{i}")).collect::<Vec<_>>(),
    ));
    let dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![0, 127]),
        Arc::clone(&dictionary_values),
    )
    .unwrap();
    let dictionary_field = Arc::new(
        Field::new("actual-dict", dictionary.data_type().clone(), true).with_dict_is_ordered(true),
    );
    let decoded = Arc::new(StringArray::from_iter(dictionary.keys().iter().map(
        |key| {
            key.map(|index| {
                dictionary_values
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(index as usize)
            })
        },
    )));
    let uuid_field = Arc::new(
        Field::new("uuid", DataType::FixedSizeBinary(16), false).with_metadata(HashMap::from([(
            NR_LOGICAL_TYPE_KEY.to_owned(),
            "uuid".to_owned(),
        )])),
    );
    let uuid = large(&[Some(-1), Some(0)]);
    let source_field = opaque_field("json", true);
    let target_field = opaque_field("json", false);
    let array: ArrayRef = Arc::new(
        StructArray::try_new(
            vec![
                source_field,
                Arc::clone(&dictionary_field),
                Arc::clone(&uuid_field),
            ]
            .into(),
            vec![
                Arc::new(arrow_array::LargeBinaryArray::from(vec![
                    &b"unused"[..],
                    &b"selected"[..],
                ])),
                Arc::new(dictionary),
                uuid,
            ],
            None,
        )
        .unwrap(),
    );
    let target = DataType::Struct(vec![target_field, dictionary_field, uuid_field].into());
    let source = physical(array.data_type().clone(), false);
    let target = physical(target, false);
    let DataType::Struct(fields) = source.data_type() else {
        panic!("struct source")
    };
    let original = array.as_any().downcast_ref::<StructArray>().unwrap();
    let array: ArrayRef = Arc::new(StructArray::new(
        fields.clone(),
        vec![
            original.column(0).clone(),
            decoded,
            original.column(2).clone(),
        ],
        None,
    ));
    let rows = [1usize];
    let selection = Selection::try_sparse(2, &rows).unwrap();
    let output = erase(
        &source,
        &target,
        EvaluatedArgument::Column(&array),
        selection,
    );
    assert!(novarocks_scalar_types::arrow_data_types_exact(
        output.data_type(),
        target.data_type()
    ));
    let output = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        output
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::LargeBinaryArray>()
            .unwrap()
            .value(0),
        b"selected"
    );
    let output_plain = output
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(output_plain.value(0), "v127");
    assert_eq!(
        target.value_type().child_type_at(2).unwrap().domain(),
        Some(ValueLogicalType::Uuid)
    );
    assert_eq!(
        output
            .column(2)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap()
            .value(0),
        0i128.to_be_bytes()
    );
}

#[test]
fn two_stage_opaque_assignment_preserves_source_fields_before_carrier_cast() {
    let field = opaque_field("provider-item", true)
        .as_ref()
        .clone()
        .with_nullable(false);
    let source = physical(DataType::List(Arc::new(field)), false);
    let target = ty(DataType::List(Arc::new(Field::new(
        "item",
        DataType::LargeBinary,
        true,
    ))));
    let intermediate = conversion_intermediate_type(&source, &target)
        .unwrap()
        .unwrap();
    let DataType::List(field) = intermediate.data_type() else {
        panic!("list")
    };
    assert_eq!(field.name(), "item");
    assert!(!field.is_nullable());
    assert!(field.metadata().is_empty());
    assert!(!intermediate.nullable());
    prepare(OpaqueBinary, &source, &intermediate, ReportError);
    binding::reject(OpaqueBinary, &source, &target);
    assert!(
        conversion_intermediate_type(&intermediate, &target)
            .unwrap()
            .is_none()
    );
    assert!(
        conversion_intermediate_type(
            &ty(DataType::LargeBinary),
            &FunctionValueType::new(DataType::LargeBinary, false)
        )
        .is_err()
    );
}

fn row_with_sibling(opaque: bool, sibling: &FunctionValueType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let first = if opaque {
        ValueKind::Nominal(ValueLogicalType::Percentile)
    } else {
        ValueKind::Binary
    };
    let first = ValueTypeRef::try_new(first, true, storage.clone()).unwrap();
    let kind = ValueKind::Struct(Box::new([
        ValueField::new("percentile", first, storage.clone()),
        ValueField::new("sibling", sibling.value_type().clone(), storage),
    ]));
    let fields = vec![
        Field::new("percentile", DataType::Binary, true),
        Field::new("sibling", sibling.data_type().clone(), sibling.nullable()),
    ];
    declared(kind, DataType::Struct(fields.into()))
}

#[test]
fn sibling_erasure_never_changes_a_logical_domain_with_the_same_carrier() {
    use novarocks_scalar_types::{CharacterKind, CharacterType};
    let varchar = |width| {
        declared(
            ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, width).unwrap()),
            DataType::Utf8View,
        )
    };
    for (original, changed) in [
        (ty(DataType::Int64), clock(T::Time(P::WHOLE_SECONDS))),
        (
            clock(T::Time(P::WHOLE_SECONDS)),
            clock(interval(IntervalField::Day)),
        ),
        (clock(interval(IntervalField::Year)), ty(DataType::Int32)),
        (varchar(12), varchar(16)),
        (varchar(12), ty(DataType::Utf8View)),
        (large_type(), ty(DataType::FixedSizeBinary(16))),
    ] {
        let source = row_with_sibling(true, &original);
        let allowed = row_with_sibling(false, &original);
        let denied = row_with_sibling(false, &changed);
        let valid = prepare(OpaqueBinary, &source, &allowed, ReportError);
        binding::reject(OpaqueBinary, &source, &denied);
        let mut selected = (*valid.bound().selected).clone();
        selected.result_type = FunctionResultType::Scalar(denied.clone());
        let catalog = catalog();
        let metadata = catalog.metadata();
        let args = argument(&source);
        let control = CompileRecorder::new(None);
        assert!(
            metadata
                .resolve_bound_trusted(
                    NAME,
                    FunctionKind::Scalar,
                    request(&args, &denied),
                    &control
                )
                .is_err()
        );
        assert!(
            metadata
                .validate_frozen_selection(
                    &valid.bound().function_id,
                    FunctionKind::Scalar,
                    &selected,
                    request(&args, &denied),
                    &control
                )
                .is_err()
        );
    }
}

#[test]
fn wide_opaque_rows_meter_every_exact_selection_quantum() {
    let row = |opaque| {
        physical(
            DataType::Struct(
                (0..320)
                    .map(|i| opaque_field(&format!("c{i}"), opaque))
                    .collect::<Vec<_>>()
                    .into(),
            ),
            true,
        )
    };
    let args = argument(&row(true));
    let target = row(false);
    let catalog = catalog();
    let report = novarocks_functions::testkit::check_compile(
        |control| {
            ExactPattern::Conversion(OpaqueBinary).resolve(
                catalog.metadata(),
                request(&args, &target),
                control,
            )
        },
        |out| out.as_ref().map(|_| ()).map_err(|e| format!("{e:?}")),
    )
    .unwrap();
    assert!(report.baseline.events.iter().any(|event|matches!(event,ControlEvent::Compile{units,..} if *units==novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK)));
}
#[test]
fn temporal_assignment_converts_all_values_before_checking_rounded_keys() {
    let map = |ty: TemporalType| {
        let lifetime = ValueTypeStorageLifetime::pure();
        let child = |nullable| {
            ValueTypeRef::try_new(ValueKind::Temporal(ty), nullable, lifetime.clone()).unwrap()
        };
        declared(
            ValueKind::Map {
                key: child(false),
                value: child(true),
            },
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", ty.carrier(), false),
                            Field::new("value", ty.carrier(), true),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
        )
    };
    let pico = TemporalType::Timestamp(TemporalPrecision::PICOSECONDS);
    let source = list(&map(pico), true);
    let target = list(
        &map(TemporalType::Timestamp(TemporalPrecision::MICROSECONDS)),
        true,
    );
    let pair = prepare(TemporalWriteAssignment, &source, &target, ReportError);
    let DataType::List(field) = source.data_type() else {
        panic!("source list")
    };
    let DataType::Map(entries, false) = field.data_type() else {
        panic!("source map")
    };
    let DataType::Struct(fields) = entries.data_type() else {
        panic!("source fields")
    };
    let column = |values: [i128; 3]| {
        super::temporal::temporal_array(
            values.map(|value| Some(V::Timestamp(TemporalMicros::from_picos(value).unwrap()))),
            pico,
        )
    };
    let overflow = i128::from(i64::MAX) * 1_000_000 + 900_000;
    for (second_key, last_value, cause) in [
        (400_000, overflow, Some("temporal value out of range")),
        (400_000, 0, Some("duplicate keys")),
        (600_000, 0, None),
    ] {
        let maps = MapArray::new(
            entries.clone(),
            OffsetBuffer::new(vec![0, 2, 3].into()),
            StructArray::new(
                fields.clone(),
                vec![
                    column([0, second_key, 1_000_000]),
                    column([0, 0, last_value]),
                ],
                None,
            ),
            None,
            false,
        );
        let input: ArrayRef = Arc::new(ListArray::new(
            field.clone(),
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(maps),
            None,
        ));
        for mut execution in instances(&pair) {
            let runtime = [EvaluatedArgument::Column(&input)];
            let output = execution
                .evaluate_checked(
                    Selection::all(1),
                    &runtime,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert_eq!(output.values().data_type(), target.data_type());
            assert_eq!(output.values().is_null(0), cause.is_some());
            if let Some(cause) = cause {
                let [error] = output.errors() else {
                    panic!("expected one cast error")
                };
                assert_eq!(error.selected_ordinal(), 0);
                assert_eq!(
                    error.reason(),
                    DataFailureReason::Domain(kernel_reason::INVALID_CAST_ARGUMENT)
                );
                assert!(error.message().contains(cause), "{}", error.message());
            } else {
                assert!(output.errors().is_empty());
                let list = output
                    .values()
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .unwrap();
                let maps = list.values().as_any().downcast_ref::<MapArray>().unwrap();
                assert_eq!(maps.value_offsets(), &[0, 2, 3]);
                let keys = maps
                    .keys()
                    .as_any()
                    .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
                    .unwrap();
                assert_eq!(keys.values().as_ref(), &[0, 1, 1]);
            }
        }
    }
}

fn eligibility(pair: &PreparedCallPair, allowed: bool) {
    for kernel in kernels(pair) {
        assert_eq!(kernel.permits_selected_row_reuse(), allowed);
        assert_eq!(kernel.supports_scalar_broadcast(0), allowed);
        assert!(!kernel.supports_scalar_broadcast(1));
    }
}

#[test]
fn common_required_items_rebind_nullability_but_convert_integer_width_by_row() {
    let source = list(&FunctionValueType::new(DataType::Int32, false), true);
    let DataType::List(field) = source.data_type() else {
        unreachable!()
    };
    let values: ArrayRef = Arc::new(Int32Array::from(vec![-7, 12, 5, 8]));
    let input: ArrayRef = Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(vec![0, 1, 3, 3, 4, 4].into()),
        values.clone(),
        Some(vec![true, true, true, true, false].into()),
    ));
    let nullable = list(&ty(DataType::Int32), true);
    let pair = common(source.clone(), &nullable, ReportError);
    eligibility(&pair, false);
    for mut execution in instances(&pair) {
        let arguments = [EvaluatedArgument::Column(&input)];
        let output = execution
            .evaluate_checked(
                Selection::all(5),
                &arguments,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(output.errors().is_empty());
        let rebound = output
            .values()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(rebound.data_type(), nullable.data_type());
        assert_eq!(rebound.value_offsets(), &[0, 1, 3, 3, 4, 4]);
        assert!(rebound.is_null(4));
        assert_eq!(rebound.values().to_data(), values.to_data());
        assert_eq!(
            rebound.values().to_data().buffers()[0].as_ptr(),
            values.to_data().buffers()[0].as_ptr()
        );
    }
    let target = list(&ty(DataType::Int64), true);
    let DataType::List(field) = target.data_type() else {
        unreachable!()
    };
    let expected: ArrayRef = Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(vec![0, 1, 3, 3, 4, 4].into()),
        Arc::new(Int64Array::from(vec![-7, 12, 5, 8])),
        Some(vec![true, true, true, true, false].into()),
    ));
    let pair = common(source.clone(), &target, ReportError);
    eligibility(&pair, true);
    use ExpectedRow::{SqlNull, Value};
    check(
        ArrayCommon,
        &source,
        &input,
        &target,
        &expected,
        &[Value, Value, Value, Value, SqlNull],
    );
    binding::reject(ArrayCommon, &nullable, &source);
}

#[test]
fn common_narrows_reachable_large_unknown_lists_and_keeps_empty_distinct_from_null() {
    let item = Arc::new(Field::new("item", DataType::Null, true));
    let input: ArrayRef = Arc::new(LargeListArray::new(
        item.clone(),
        OffsetBuffer::new(vec![0_i64, 2, 4, 4, 5].into()),
        Arc::new(arrow_array::NullArray::new(5)),
        Some(vec![true, false, true, true].into()),
    ));
    let target = ty(DataType::List(item));
    let pair = common(ty(input.data_type().clone()), &target, ReportError);
    eligibility(&pair, true);
    let actual = run(&pair, EvaluatedArgument::Column(&input), Selection::all(4));
    let lists = actual.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(lists.value_offsets(), &[0, 2, 2, 2, 3]);
    assert!(lists.is_null(1));
    assert!(lists.is_valid(2));
    assert_eq!(lists.values().logical_null_count(), 3);
}

#[test]
fn common_projects_double_lists_in_both_directions_for_all_ordinary_byte_layouts() {
    use arrow_array::{BinaryArray, BinaryViewArray, LargeBinaryArray, LargeStringArray};
    let text = "retain the non-inline payload";
    let strings = [Some(text), None, Some(""), Some("hidden")];
    let bytes = strings.map(|s| s.map(str::as_bytes));
    let text_inputs: [ArrayRef; 3] = [
        Arc::new(StringArray::from(strings.to_vec())),
        Arc::new(LargeStringArray::from(strings.to_vec())),
        Arc::new(StringViewArray::from(strings.to_vec())),
    ];
    let binary_inputs: [ArrayRef; 3] = [
        Arc::new(BinaryArray::from(bytes.to_vec())),
        Arc::new(LargeBinaryArray::from(bytes.to_vec())),
        Arc::new(BinaryViewArray::from(bytes.to_vec())),
    ];
    let nest = |values: &ArrayRef, wide: bool| -> ArrayRef {
        let item = Arc::new(Field::new("item", values.data_type().clone(), true));
        let inner: ArrayRef = if wide {
            Arc::new(LargeListArray::new(
                item,
                OffsetBuffer::new(vec![0, 2, 3, 4].into()),
                values.clone(),
                None,
            ))
        } else {
            Arc::new(ListArray::new(
                item,
                OffsetBuffer::new(vec![0, 2, 3, 4].into()),
                values.clone(),
                None,
            ))
        };
        let field = Arc::new(Field::new("item", inner.data_type().clone(), false));
        let nulls = Some(vec![true, false, true].into());
        if wide {
            Arc::new(LargeListArray::new(
                field,
                OffsetBuffer::new(vec![0, 2, 3, 3].into()),
                inner,
                nulls,
            ))
        } else {
            Arc::new(ListArray::new(
                field,
                OffsetBuffer::new(vec![0, 2, 3, 3].into()),
                inner,
                nulls,
            ))
        }
    };
    for layouts in [text_inputs, binary_inputs] {
        for (i, source) in layouts.iter().enumerate() {
            for (j, target) in layouts.iter().enumerate() {
                if i == j {
                    continue;
                }
                let input = nest(source, i < j);
                let expected = nest(target, i > j);
                let target = ty(expected.data_type().clone());
                let pair = common(ty(input.data_type().clone()), &target, ReportError);
                let actual = run(&pair, EvaluatedArgument::Column(&input), Selection::all(3));
                assert_eq!(actual.data_type(), target.data_type());
                assert!(actual.is_null(1));
                assert!(actual.is_valid(2));
                assert_eq!(actual.slice(0, 1).to_data(), expected.slice(0, 1).to_data());
                assert_eq!(actual.slice(2, 1).to_data(), expected.slice(2, 1).to_data());
            }
        }
    }
}

fn map_declaration(key: &FunctionValueType, value: &FunctionValueType) -> FunctionValueType {
    let fields = vec![
        Field::new("key", key.data_type().clone(), false),
        Field::new("value", value.data_type().clone(), value.nullable()),
    ];
    declared(
        ValueKind::Map {
            key: key.with_nullable(false).unwrap().value_type().clone(),
            value: value.value_type().clone(),
        },
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(fields.into()),
                false,
            )),
            false,
        ),
    )
}

fn maps(
    declaration: &FunctionValueType,
    offsets: Vec<i32>,
    keys: ArrayRef,
    values: ArrayRef,
) -> ArrayRef {
    let DataType::Map(entries, false) = declaration.data_type() else {
        unreachable!()
    };
    let DataType::Struct(fields) = entries.data_type() else {
        unreachable!()
    };
    Arc::new(MapArray::new(
        entries.clone(),
        OffsetBuffer::new(offsets.into()),
        StructArray::new(fields.clone(), vec![keys, values], None),
        None,
        false,
    ))
}

fn lists(declaration: &FunctionValueType, offsets: Vec<i32>, items: ArrayRef) -> ArrayRef {
    let DataType::List(field) = declaration.data_type() else {
        unreachable!()
    };
    Arc::new(ListArray::new(
        field.clone(),
        OffsetBuffer::new(offsets.into()),
        items,
        None,
    ))
}

const PICO: T = T::Timestamp(P::PICOSECONDS);
const MICRO: T = T::Timestamp(P::MICROSECONDS);
const MAX_ROUND: i128 = i64::MAX as i128 * 1_000_000 + 900_000;
const BIG: i64 = 1 << 53;

fn timestamps<const N: usize>(picos: [i128; N]) -> ArrayRef {
    super::temporal::temporal_array(
        picos.map(|x| Some(V::Timestamp(TemporalMicros::from_picos(x).unwrap()))),
        PICO,
    )
}

fn decimals(values: Vec<i128>) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(38, 0)
            .unwrap(),
    )
}

#[test]
fn temporal_assignment_only_changes_values_and_does_not_compare_json_keys() {
    let key = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let source = map_declaration(&key, &clock(PICO));
    let target = map_declaration(&key, &clock(MICRO));
    // The temporal assignment does not expand the MAP comparison domain.
    let keys: ArrayRef = Arc::new(arrow_array::LargeBinaryArray::from(vec![
        &b"1"[..],
        &b"2"[..],
    ]));
    let input = maps(
        &source,
        vec![0, 2, 2],
        keys.clone(),
        timestamps([600_000, 1_499_999]),
    );
    let pair = prepare(TemporalWriteAssignment, &source, &target, ReportError);
    eligibility(&pair, true);
    let output = run(&pair, EvaluatedArgument::Column(&input), Selection::all(2));
    let map = output.as_any().downcast_ref::<MapArray>().unwrap();
    assert_eq!(map.value_offsets(), &[0, 2, 2]);
    assert_eq!(map.keys().to_data(), keys.to_data());
    assert_eq!(
        map.values().to_data(),
        arrow_array::TimestampMicrosecondArray::from(vec![1, 1]).to_data()
    );
}

#[test]
fn empty_unknown_map_keys_add_no_comparison_to_either_conversion() {
    let unknown = ty(DataType::Null);
    for (op, source, target) in [
        (
            ArrayCommon,
            map_declaration(&unknown, &unknown),
            map_declaration(&ty(DataType::Int32), &ty(DataType::Float64)),
        ),
        (
            TemporalWriteAssignment,
            map_declaration(&unknown, &clock(PICO)),
            map_declaration(&unknown, &clock(MICRO)),
        ),
    ] {
        let input = maps(
            &source,
            vec![0, 0, 0],
            arrow_array::new_empty_array(&DataType::Null),
            arrow_array::new_empty_array(source.child_at(1).unwrap().data_type()),
        );
        let pair = prepare(op, &source, &target, ReportError);
        eligibility(&pair, true);
        let output = run(&pair, EvaluatedArgument::Column(&input), Selection::all(2));
        assert_eq!(output.data_type(), target.data_type());
        assert_eq!(output.null_count(), 0);
        assert_eq!(
            output
                .as_any()
                .downcast_ref::<MapArray>()
                .unwrap()
                .value_offsets(),
            &[0, 0, 0]
        );
    }
}

#[test]
fn temporal_assignment_rounds_each_reachable_timestamp_once_in_every_argument_shape() {
    use ExpectedRow::{SqlNull, Value};
    let source = list(&clock(PICO), true);
    let target = list(&clock(MICRO), true);
    let input = lists(
        &source,
        vec![0, 1, 3, 3, 3, 4],
        timestamps([0, 499_999, 500_000, 1_499_999]),
    );
    let expected = lists(
        &target,
        vec![0, 1, 3, 3, 3, 4],
        Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![
            0, 0, 1, 1,
        ])),
    );
    let mask = |a: ArrayRef| {
        arrow_array::make_array(
            a.to_data()
                .into_builder()
                .nulls(Some(vec![true, true, true, false, true].into()))
                .build()
                .unwrap(),
        )
    };
    check(
        TemporalWriteAssignment,
        &source,
        &mask(input),
        &target,
        &mask(expected),
        &[Value, Value, Value, SqlNull, Value],
    );
}

#[test]
fn sparse_map_errors_restore_converted_columns_and_keep_their_selected_ordinals() {
    // Rows 1 and 4 fail. Skipped row 3 also contains an overflow.
    for (op, source, target, keys, values) in [
        (
            ArrayCommon,
            map_declaration(&ty(DataType::Int64), &ty(DataType::Decimal128(38, 0))),
            map_declaration(&ty(DataType::Float64), &ty(DataType::Decimal128(38, 1))),
            Arc::new(Int64Array::from(vec![BIG, BIG + 1, 5, 6, BIG, BIG + 1, 8])) as ArrayRef,
            decimals(vec![1, 2, 3, 10_i128.pow(37), 1, 10_i128.pow(37), 7]),
        ),
        (
            TemporalWriteAssignment,
            map_declaration(&clock(PICO), &clock(PICO)),
            map_declaration(&clock(MICRO), &clock(MICRO)),
            timestamps([0, 400_000, 4_600_000, 6_000_000, 0, 400_000, 8_400_000]),
            timestamps([0, 0, 2_600_000, MAX_ROUND, 0, MAX_ROUND, 7_499_999]),
        ),
    ] {
        let input = maps(&source, vec![0, 0, 2, 3, 4, 6, 7], keys, values);
        let pair = prepare(op, &source, &target, OutputNull);
        eligibility(&pair, true);
        let args = [EvaluatedArgument::Column(&input)];
        let selection = Selection::try_sparse(6, &[1, 2, 4, 5]).unwrap();
        for mut instance in instances(&pair) {
            let result = instance
                .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
                .unwrap();
            let [first, third] = result.errors() else {
                panic!("expected two failed roots")
            };
            assert_eq!(first.selected_ordinal(), 0);
            assert_eq!(
                first.reason(),
                DataFailureReason::Domain(kernel_reason::INVALID_CAST_ARGUMENT)
            );
            assert!(first.message().contains("duplicate keys"));
            assert_eq!(third.selected_ordinal(), 2);
            let map = result.values().as_any().downcast_ref::<MapArray>().unwrap();
            assert_eq!(map.data_type(), target.data_type());
            assert_eq!(map.value_offsets(), &[0, 0, 1, 1, 2]);
            assert_eq!(
                (0..4).map(|i| map.is_null(i)).collect::<Vec<_>>(),
                [true, false, true, false]
            );
            if op == ArrayCommon {
                assert_eq!(
                    third.reason(),
                    DataFailureReason::Domain(kernel_reason::NUMERIC_OUT_OF_RANGE)
                );
                assert_eq!(
                    map.keys().to_data(),
                    Float64Array::from(vec![5.0, 8.0]).to_data()
                );
                assert_eq!(
                    map.values().to_data(),
                    Decimal128Array::from(vec![30, 70])
                        .with_precision_and_scale(38, 1)
                        .unwrap()
                        .to_data()
                );
            } else {
                assert_eq!(
                    third.reason(),
                    DataFailureReason::Domain(kernel_reason::INVALID_CAST_ARGUMENT)
                );
                assert!(third.message().contains("temporal value out of range"));
                assert_eq!(
                    map.keys().to_data(),
                    arrow_array::TimestampMicrosecondArray::from(vec![5, 8]).to_data()
                );
                assert_eq!(
                    map.values().to_data(),
                    arrow_array::TimestampMicrosecondArray::from(vec![3, 7]).to_data()
                );
            }
        }
    }
}

fn row_pair(early: &FunctionValueType, late: &FunctionValueType) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let fields = [("early", early), ("late", late)];
    declared(
        ValueKind::Struct(Box::new(fields.map(|(name, ty)| {
            ValueField::new(name, ty.value_type().clone(), storage.clone())
        }))),
        DataType::Struct(
            fields
                .map(|(name, ty)| Field::new(name, ty.data_type().clone(), ty.nullable()))
                .to_vec()
                .into(),
        ),
    )
}

fn first_error(
    op: Conversion,
    source: &FunctionValueType,
    target: &FunctionValueType,
    input: ArrayRef,
    cause: &str,
) {
    let pair = prepare(op, source, target, OutputNull);
    let args = [EvaluatedArgument::Column(&input)];
    for mut instance in instances(&pair) {
        let result = instance
            .evaluate_checked(
                Selection::all(1),
                &args,
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        let [error] = result.errors() else {
            panic!("expected one failed root")
        };
        assert_eq!(error.selected_ordinal(), 0);
        assert_eq!(result.values().data_type(), target.data_type());
        assert!(result.values().is_null(0));
        assert!(error.message().contains(cause), "{}", error.message());
        let reason = if cause == "numeric range" {
            kernel_reason::NUMERIC_OUT_OF_RANGE
        } else {
            kernel_reason::INVALID_CAST_ARGUMENT
        };
        assert_eq!(error.reason(), DataFailureReason::Domain(reason));
    }
}

#[test]
fn row_field_and_map_key_errors_follow_the_selected_purpose_across_siblings() {
    // In the first record a later field (or MAP value) contains a MAP
    // whose keys collide. In the second the earlier field (or key) overflows.
    for (op, source, target, failing, key, key_target, colliding, range) in [
        (
            ArrayCommon,
            ty(DataType::Decimal128(38, 0)),
            ty(DataType::Decimal128(38, 1)),
            decimals(vec![0, 10_i128.pow(37)]),
            ty(DataType::Int64),
            ty(DataType::Float64),
            Arc::new(Int64Array::from(vec![BIG, BIG + 1])) as ArrayRef,
            "numeric range",
        ),
        (
            TemporalWriteAssignment,
            clock(PICO),
            clock(MICRO),
            timestamps([0, MAX_ROUND]),
            clock(PICO),
            clock(MICRO),
            timestamps([0, 400_000]),
            "temporal value out of range",
        ),
    ] {
        let integer = ty(DataType::Int32);
        let nested = map_declaration(&key, &integer);
        let converted = map_declaration(&key_target, &integer);
        let conflicts = maps(
            &nested,
            vec![0, 2, 2],
            colliding,
            Arc::new(Int32Array::from(vec![4, 5])),
        );
        let record = row_pair(&source, &nested);
        let out = row_pair(&target, &converted);
        let DataType::Struct(fields) = record.data_type() else {
            unreachable!()
        };
        let rows = Arc::new(StructArray::new(
            fields.clone(),
            vec![failing.clone(), conflicts.clone()],
            None,
        ));
        let expected = if op == ArrayCommon {
            "duplicate keys"
        } else {
            range
        };
        let from = list(&record, true);
        let to = list(&out, true);
        first_error(op, &from, &to, lists(&from, vec![0, 2], rows), expected);

        let parent = map_declaration(&source, &nested);
        let result = map_declaration(&target, &converted);
        let from = list(&parent, true);
        let to = list(&result, true);
        let split = maps(&parent, vec![0, 1, 2], failing.clone(), conflicts.clone());
        first_error(op, &from, &to, lists(&from, vec![0, 2], split), expected);

        // Within one MAP both purposes must convert all keys first.
        let joined = maps(&parent, vec![0, 2], failing, conflicts);
        first_error(op, &parent, &result, joined, range);
    }
}

#[test]
fn temporal_row_reassembles_only_reachable_records_and_preserves_required_fields() {
    let integer = FunctionValueType::new(DataType::Int32, false);
    let source = row_pair(&clock(PICO), &integer);
    let target = row_pair(&clock(MICRO), &integer);
    let DataType::Struct(fields) = source.data_type() else {
        unreachable!()
    };
    let rows = Arc::new(StructArray::new(
        fields.clone(),
        vec![
            timestamps([600_000, MAX_ROUND, 1_499_999]),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
        ],
        Some(vec![true, false, true].into()),
    ));
    let from = list(&source, true);
    let to = list(&target, true);
    let input = lists(&from, vec![0, 3], rows);
    let pair = prepare(TemporalWriteAssignment, &from, &to, ReportError);
    let output = run(&pair, EvaluatedArgument::Column(&input), Selection::all(1));
    assert_eq!(output.data_type(), to.data_type());
    let lists = output.as_any().downcast_ref::<ListArray>().unwrap();
    let rows = lists
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert!(rows.is_null(1));
    let stamps = rows
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
        .unwrap();
    let values = rows
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    for i in [0, 2] {
        assert!(rows.is_valid(i));
        assert_eq!(stamps.value(i), 1);
        assert_eq!(values.value(i), i as i32 + 1);
    }
    binding::reject(
        TemporalWriteAssignment,
        &source,
        &row_pair(&integer, &clock(MICRO)),
    );
}

#[test]
fn common_row_widens_by_position_and_keeps_the_required_sibling() {
    let sibling = FunctionValueType::new(DataType::Int32, false);
    let source = row_pair(&ty(DataType::Int32), &sibling);
    let target = row_pair(&ty(DataType::Int64), &sibling);
    let DataType::Struct(fields) = source.data_type() else {
        unreachable!()
    };
    let unchanged: ArrayRef = Arc::new(Int32Array::from(vec![3, 5]));
    let input: ArrayRef = Arc::new(StructArray::new(
        fields.clone(),
        vec![
            Arc::new(Int32Array::from(vec![None, Some(-1)])),
            unchanged.clone(),
        ],
        None,
    ));
    let pair = common(source, &target, ReportError);
    let output = run(&pair, EvaluatedArgument::Column(&input), Selection::all(2));
    assert_eq!(output.data_type(), target.data_type());
    let rows = output.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(
        rows.column(0).to_data(),
        Int64Array::from(vec![None, Some(-1)]).to_data()
    );
    assert_eq!(rows.column(1).to_data(), unchanged.to_data());
}
