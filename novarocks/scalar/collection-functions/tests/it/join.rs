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
    catalogue, kernels,
    map::{check, list},
    prepare,
};
use arrow_array::{
    Array, ArrayRef, Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    DataFailureReason, EvaluatedArgument, FunctionArgument, FunctionBindingError,
    FunctionValueType as Ty, KernelFailure, ScalarEvaluationInstance, Selection,
    authoring::row::kernel_reason::INVALID_CAST_ARGUMENT,
    testkit::{
        CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder,
        scalar::ExpectedRow::{SqlNull, Value},
    },
};
use novarocks_scalar_types::{
    TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use std::sync::Arc;

const NAME: &str = "array_join";

fn texts(rows: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringViewArray::from(rows.to_vec()))
}

#[test]
fn text_layouts_preserve_empty_items_and_strict_replacement() {
    let rows = vec![
        Some("long selected value"),
        None,
        Some(""),
        Some("masked child"),
        Some("unselected"),
        Some("last"),
    ];
    let values: [ArrayRef; 3] = [
        Arc::new(StringViewArray::from(rows.clone())),
        Arc::new(LargeStringArray::from(rows.clone())),
        Arc::new(StringArray::from(rows)),
    ];
    for values in values {
        let array = list(
            values,
            &[0, 3, 4, 4, 5, 6, 6],
            Some(vec![true, false, true, true, true, true]),
        );
        let sep = texts(&[Some("::"); 6]);
        let replacement = texts(&[
            Some("missing"),
            Some("missing"),
            Some("missing"),
            Some("missing"),
            Some("missing"),
            None,
        ]);
        check(
            NAME,
            &[array.clone(), sep.clone(), replacement],
            texts(&[
                Some("long selected value::missing::"),
                None,
                Some(""),
                Some("unselected"),
                Some("last"),
                None,
            ]),
            &[Value, SqlNull, Value, Value, Value, SqlNull],
        );
        check(
            NAME,
            &[array, sep],
            texts(&[
                Some("long selected value::"),
                None,
                Some(""),
                Some("unselected"),
                Some("last"),
                Some(""),
            ]),
            &[Value, SqlNull, Value, Value, Value, Value],
        );
    }
}

#[test]
fn original_integer_cast_skips_nulls_and_only_delimits_emitted_items() {
    let array = list(
        Arc::new(Int64Array::from(vec![
            Some(123),
            None,
            Some(-456),
            None,
            Some(42),
        ])),
        &[0, 3, 4, 4, 5, 5],
        None,
    );
    check(
        NAME,
        &[
            array,
            texts(&[Some("|"), Some("|"), None, Some("|"), Some("|")]),
        ],
        texts(&[Some("123|-456"), Some(""), None, Some("42"), Some("")]),
        &[Value, Value, SqlNull, Value, Value],
    );
}

fn list_type(kind: ValueKind, input: &ArrayRef) -> Ty {
    let storage = ValueTypeStorageLifetime::pure();
    let item = ValueTypeRef::try_new(kind, true, storage.clone()).unwrap();
    let fields = ValueTypeRef::try_new(ValueKind::List(item), false, storage.clone()).unwrap();
    Ty::try_from_value(
        fields,
        ValueLayout::try_new(input.data_type(), storage).unwrap(),
    )
    .unwrap()
}

fn check_selected(
    kind: ValueKind,
    array: ArrayRef,
    expected: &[Option<&str>],
    errors: &[usize],
    replacement: bool,
) {
    let mut types = vec![list_type(kind, &array), Ty::new(DataType::Utf8View, true)];
    let mut columns = vec![array, texts(&[Some(","); 4])];
    if replacement {
        types.push(Ty::new(DataType::Utf8View, true));
        columns.push(texts(&[Some("?"); 4]));
    }
    let pair = prepare(NAME, &types);
    let args = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    for k in kernels(&pair) {
        assert!(k.requires_opaque_allocation_host());
        assert!(matches!(
            k.create_instance(),
            Err(KernelFailure::InvalidProgram(_))
        ));
        let host = Arc::new(CountingAllocator::new(1 << 20));
        let mut call =
            ScalarEvaluationInstance::instantiate_with_allocator(k.clone(), Some(host.clone()))
                .unwrap();
        let selection = Selection::try_sparse(4, &[0, 2, 3]).unwrap();
        let out = call
            .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
            .unwrap();
        assert_eq!(
            out.errors()
                .iter()
                .map(|e| e.selected_ordinal())
                .collect::<Vec<_>>(),
            errors
        );
        for error in out.errors() {
            assert_eq!(
                error.reason(),
                DataFailureReason::Domain(INVALID_CAST_ARGUMENT)
            );
        }
        assert_eq!(
            out.values()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            expected
        );
        drop(out);
        drop(call);
        assert_eq!(host.outstanding(), 0);
        let denied = ScalarEvaluationInstance::instantiate_with_allocator(
            k,
            Some(Arc::new(CountingAllocator::new(0))),
        )
        .and_then(|mut instance| {
            instance.evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
        });
        assert!(matches!(denied, Err(KernelFailure::ResourceExhausted)));
    }
}

#[test]
fn json_null_is_successful_but_invalid_cast_discards_written_prefix() {
    const TRUE: &[u8] = &[2, 66, 1];
    const NULL: &[u8] = &[2, 32];
    const OBJECT: &[u8] = &[2, 128, 1, 0];
    let array = list(
        Arc::new(LargeBinaryArray::from(vec![
            TRUE, NULL, TRUE, OBJECT, TRUE, OBJECT, TRUE,
        ])),
        &[0, 3, 4, 6, 7],
        None,
    );
    let item =
        Ty::try_with_logical_type(DataType::LargeBinary, true, ValueLogicalType::Json).unwrap();
    for (replace, first) in [(false, "true,true"), (true, "true,?,true")] {
        check_selected(
            item.value_type().kind().clone(),
            array.clone(),
            &[Some(first), None, Some("true")],
            &[1],
            replace,
        );
    }
}

#[test]
fn timestamp_uses_its_declared_precision() {
    let values = Arc::new(TimestampMicrosecondArray::from(vec![0, 2, 50, 100]));
    let array = list(values, &[0, 1, 2, 3, 4], None);
    let kind = ValueKind::Temporal(TemporalType::Timestamp(TemporalPrecision::new(6).unwrap()));
    check_selected(
        kind,
        array,
        &[
            Some("1970-01-01 00:00:00.000000"),
            Some("1970-01-01 00:00:00.000050"),
            Some("1970-01-01 00:00:00.000100"),
        ],
        &[],
        false,
    );
}

#[test]
fn arrays_are_not_castable_elements() {
    let inner = list(Arc::new(Int64Array::from(vec![1])), &[0, 1], None);
    let array = list(inner, &[0, 1], None);
    let args = [array.data_type().clone(), DataType::Utf8View].map(|ty| FunctionArgument::Value {
        value_type: Ty::new(ty, true),
        constant: None,
    });
    let call = CallCase::scalar(NAME, catalogue(), CallBinding::User(NAME), &args);
    assert!(matches!(
        call.bind(&CompileRecorder::new(None)),
        Err(FunctionBindingError::OperatorNotFound)
    ));
}

#[test]
fn variant_cast_skips_both_nulls_and_never_replaces_a_binary_cast_error() {
    let one = &[5, 0, 0, 0, 1, 0, 0, 12, 1][..];
    let inside_null = &[4, 0, 0, 0, 1, 0, 0, 0][..];
    let binary = &[9, 0, 0, 0, 1, 0, 0, 60, 1, 0, 0, 0, 1][..];
    let values = LargeBinaryArray::from(vec![
        Some(one),
        None,
        Some(inside_null),
        Some(one),
        Some(binary),
        Some(one),
        Some(binary),
        Some(one),
    ]);
    let array = list(Arc::new(values), &[0, 4, 5, 7, 8], None);
    let item =
        Ty::try_with_logical_type(DataType::LargeBinary, true, ValueLogicalType::Variant).unwrap();
    for (replace, first) in [(false, "1,1"), (true, "1,?,?,1")] {
        check_selected(
            item.value_type().kind().clone(),
            array.clone(),
            &[Some(first), None, Some("1")],
            &[1],
            replace,
        );
    }
}
