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
use crate::testkit::custody::{Control, Host};
use arrow_array::{
    ArrayRef, BinaryViewArray, Decimal128Array, Float32Array, ListArray, StringViewArray,
    StructArray,
};
use arrow_schema::Field;
use novarocks_function_types::kernel_failure::{INVALID_CAST_ARGUMENT, INVALID_FUNCTION_ARGUMENT};

fn nominal(domain: ValueLogicalType) -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, domain).unwrap()
}

fn cast(
    source: FunctionValueType,
    result: FunctionValueType,
    input: &ArrayRef,
    mode: TrinoCastMode,
    host: &Arc<dyn AggregateStateAllocator>,
) -> SelectedValues<'static> {
    let recipe =
        PreparedCastRecipe::try_new_trino(&source, &result, mode, crate::binding_test_control())
            .unwrap();
    recipe
        .evaluate_selected_scoped(
            EvaluatedArgument::Column(input),
            Selection::all(input.len()),
            &[],
            &Control::default(),
            Some(host),
        )
        .unwrap()
}

#[test]
fn variant_json_projected_numbers_preserve_tokens_and_semantics() {
    let owned = Arc::new(Host::default());
    let host: Arc<dyn AggregateStateAllocator> = owned.clone();
    let variant = nominal(ValueLogicalType::Variant);
    let json = nominal(ValueLogicalType::Json);

    let real: ArrayRef = Arc::new(Float32Array::from(vec![Some(0.1), Some(f32::NAN), None]));
    let through = cast(
        FunctionValueType::new(DataType::Float32, true),
        variant.clone(),
        &real,
        TrinoCastMode::Explicit,
        &host,
    );
    let rendered = cast(
        variant.clone(),
        json.clone(),
        through.values(),
        TrinoCastMode::Explicit,
        &host,
    );
    let values = rendered
        .values()
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    let node = json_value::Node::from_root(values.value(0)).unwrap();
    assert!(matches!(
        node.kind().unwrap(),
        json_value::Kind::Scalar(JsonScalar::Decimal {
            coefficient: 1,
            scale: 1,
            ..
        })
    ));
    assert!(matches!(
        json_value::Node::from_root(values.value(1))
            .unwrap()
            .kind()
            .unwrap(),
        json_value::Kind::Scalar(JsonScalar::String("NaN"))
    ));
    assert!(values.is_null(2));

    let decimal: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(1)])
            .with_precision_and_scale(8, 8)
            .unwrap(),
    );
    let decimal = cast(
        FunctionValueType::new(DataType::Decimal128(8, 8), false),
        variant.clone(),
        &decimal,
        TrinoCastMode::Explicit,
        &host,
    );
    let decimal_json = cast(
        variant.clone(),
        json.clone(),
        decimal.values(),
        TrinoCastMode::Explicit,
        &host,
    );
    let values = decimal_json
        .values()
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    let projected = json_value::Node::from_root(values.value(0)).unwrap();
    assert_eq!(projected.number_token().unwrap(), Some("1E-8"));
    assert!(
        matches!(projected.kind().unwrap(), json_value::Kind::Scalar(JsonScalar::Double(value)) if value == 1e-8)
    );

    let back = cast(
        json,
        variant,
        decimal_json.values(),
        TrinoCastMode::Explicit,
        &host,
    );
    let values = back
        .values()
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert!(
        matches!(VariantRef::from_serialized(values.value(0)).unwrap().value().kind(), novarocks_value_arrays::variant::ValueKind::Primitive(Primitive::Double(value)) if value == 1e-8)
    );
}

#[test]
fn variant_cast_uses_exact_json_integer_boundary_and_its_own_try_scope() {
    let host: Arc<dyn AggregateStateAllocator> = Arc::new(Host::default());
    let source: ArrayRef = Arc::new(json_value::test_array(&[
        Some("170141183460469231731687303715884105727"),
        Some("170141183460469231731687303715884105728"),
        Some("-170141183460469231731687303715884105728"),
        Some("-170141183460469231731687303715884105729"),
        Some(r#"{"x":1,"x":2}"#),
        Some("null"),
        None,
        Some("[100000000000000000000000000000000000000]"),
        Some("1000000000000000000000000000000000000000"),
    ]));
    let json = nominal(ValueLogicalType::Json);
    let variant = nominal(ValueLogicalType::Variant);
    let strict = cast(
        json.clone(),
        variant.clone(),
        &source,
        TrinoCastMode::Explicit,
        &host,
    );
    assert_eq!(
        strict
            .errors()
            .iter()
            .map(|error| error.selected_ordinal())
            .collect::<Vec<_>>(),
        [1, 3, 4, 8]
    );
    for error in strict.errors() {
        // Row 4 repeats an object key.
        let reason = if error.selected_ordinal() == 4 {
            INVALID_FUNCTION_ARGUMENT
        } else {
            INVALID_CAST_ARGUMENT
        };
        assert_eq!(error.reason(), DataFailureReason::Domain(reason));
    }
    let values = strict
        .values()
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert!(!values.is_null(0) && !values.is_null(2) && !values.is_null(5));
    assert!(values.is_null(6));
    assert!(matches!(
        VariantRef::from_serialized(values.value(5))
            .unwrap()
            .value()
            .kind(),
        novarocks_value_arrays::variant::ValueKind::Primitive(Primitive::Null)
    ));
    let nullable = cast(
        json.clone(),
        variant.clone(),
        &source,
        TrinoCastMode::Try,
        &host,
    );
    assert!(nullable.errors().is_empty());
    for row in [1, 3, 4, 6, 8] {
        assert!(nullable.values().is_null(row));
    }

    let rendered = cast(
        variant.clone(),
        json,
        nullable.values(),
        TrinoCastMode::Explicit,
        &host,
    );
    assert!(rendered.errors().is_empty());
    let rendered = rendered
        .values()
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    for (row, coefficient) in [(0, i128::MAX), (2, i128::MIN)] {
        let node = json_value::Node::from_root(rendered.value(row)).unwrap();
        let json_value::Kind::Scalar(value) = node.kind().unwrap() else {
            panic!("expected an integer")
        };
        let mut text = FixedText::<96>::new();
        json_value::write_scalar_text(&mut text, value).unwrap();
        assert_eq!(text.as_str(), coefficient.to_string());
    }
    let text = cast(
        variant.clone(),
        FunctionValueType::new(DataType::Utf8View, true),
        nullable.values(),
        TrinoCastMode::Try,
        &host,
    );
    let text = text
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(text.value(0), i128::MAX.to_string());
    assert_eq!(text.value(2), i128::MIN.to_string());
    let decimal = cast(
        variant,
        FunctionValueType::new(DataType::Decimal128(38, 0), true),
        nullable.values(),
        TrinoCastMode::Try,
        &host,
    );
    assert!(decimal.values().is_null(0) && decimal.values().is_null(2));
}

#[test]
fn variant_cast_nested_rows_use_named_object_fields() {
    let host: Arc<dyn AggregateStateAllocator> = Arc::new(Host::default());
    let source: ArrayRef = Arc::new(json_value::test_array(&[
        Some(r#"{"A":[true,null],"B":"bytes"}"#),
        Some(r#"{"A":[true],"a":[false]}"#),
        Some("null"),
    ]));
    let variant = nominal(ValueLogicalType::Variant);
    let intermediate = cast(
        nominal(ValueLogicalType::Json),
        variant.clone(),
        &source,
        TrinoCastMode::Explicit,
        &host,
    );
    let row = FunctionValueType::new(
        DataType::Struct(
            vec![
                Field::new(
                    "a",
                    DataType::List(Arc::new(Field::new("item", DataType::Boolean, true))),
                    true,
                ),
                Field::new("missing", DataType::Int32, true),
            ]
            .into(),
        ),
        true,
    );
    let result = cast(
        variant,
        row,
        intermediate.values(),
        TrinoCastMode::Explicit,
        &host,
    );
    let values = result
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert!(!values.is_null(0) && values.is_null(1) && values.is_null(2));
    let list = values
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap()
        .value(0);
    assert_eq!(
        list.as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(true), None]
    );
    assert!(values.column(1).is_null(0));
    assert_eq!(result.errors()[0].selected_ordinal(), 1);
}

#[test]
fn variant_binary_cast_preserves_original_bytes() {
    let host: Arc<dyn AggregateStateAllocator> = Arc::new(Host::default());
    let original: ArrayRef = Arc::new(BinaryViewArray::from(vec![
        Some(b"\x00\xff".as_slice()),
        None,
    ]));
    let binary = FunctionValueType::new(DataType::BinaryView, true);
    let variant = nominal(ValueLogicalType::Variant);
    let converted = cast(
        binary.clone(),
        variant.clone(),
        &original,
        TrinoCastMode::Explicit,
        &host,
    );
    let returned = cast(
        variant,
        binary,
        converted.values(),
        TrinoCastMode::Explicit,
        &host,
    );
    let bytes = returned
        .values()
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap();
    assert_eq!(bytes.value(0), b"\x00\xff");
    assert!(bytes.is_null(1));
}
