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

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, BinaryViewArray, StringArray, StringViewArray};
use arrow_schema::DataType;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument, FunctionArgumentType,
    FunctionBundleContributor, FunctionValueType, PreparedCastRecipe, PureEngineFunctionCatalog,
    Selection,
    testkit::{
        CallBinding, CallCase, CompileRecorder, EvaluationRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, TrinoCastMode, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use novarocks_string_functions::StringFunctions;

pub(super) fn catalogue() -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    StringFunctions.contribute(&mut builder).unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        builder.register(definition.clone()).unwrap();
    }
    builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap()
}

fn check_reverse(
    catalogue: &PureEngineFunctionCatalog,
    binding_input: FunctionValueType,
    result: &FunctionValueType,
    input: &ArrayRef,
    expected: &ArrayRef,
) {
    let arguments = [FunctionArgument::Value {
        value_type: binding_input.clone(),
        constant: None,
    }];
    let call = CallCase::scalar(
        "reverse",
        catalogue,
        CallBinding::User("reverse"),
        &arguments,
    );
    let compile = CompileRecorder::new(None);
    let bound = call.bind(&compile).unwrap();
    let [FunctionArgumentType::Value(formal)] = bound.selected.argument_types.as_ref() else {
        panic!("expected a unary scalar call");
    };
    assert_eq!(formal, &binding_input);
    let runtime = [EvaluatedArgument::Column(input)];
    let rows = (0..expected.len())
        .map(|row| {
            if expected.is_null(row) {
                ExpectedRow::SqlNull
            } else {
                ExpectedRow::Value
            }
        })
        .collect::<Vec<_>>();
    let mut case = ScalarCase::new(call, input.len(), &runtime, result, Some(expected), &rows);
    case.additional_selection = Some(&[0, 2, 3, 4]);
    check_scalar(&case).unwrap();
}

#[test]
fn varchar_reverses_unicode_codepoints_in_both_selected_carriers() {
    let catalogue = catalogue();
    let input = [Some("a\u{301}"), Some(""), None, Some("  é中👩‍💻"), None];
    let expected = [Some("\u{301}a"), Some(""), None, Some("💻‍👩中é  "), None];
    let expected = Arc::new(StringViewArray::from(expected.to_vec())) as ArrayRef;
    let result = character_type(CharacterKind::Varchar, 32, &DataType::Utf8View, true);
    for input in [
        Arc::new(StringArray::from(input.to_vec())) as ArrayRef,
        Arc::new(StringViewArray::from(input.to_vec())),
    ] {
        let ty = character_type(CharacterKind::Varchar, 32, input.data_type(), true);
        check_reverse(&catalogue, ty, &result, &input, &expected);
    }
}

#[test]
fn varbinary_preserves_arbitrary_bytes_in_both_selected_carriers() {
    let catalogue = catalogue();
    let input: [Option<&[u8]>; 5] = [
        Some(b"0123456789abcdef\0\xff"),
        Some(b""),
        None,
        Some(b"\xffa"),
        None,
    ];
    let expected: [Option<&[u8]>; 5] = [
        Some(b"\xff\0fedcba9876543210"),
        Some(b""),
        None,
        Some(b"a\xff"),
        None,
    ];
    let expected = Arc::new(BinaryViewArray::from(expected.to_vec())) as ArrayRef;
    let result = FunctionValueType::new(DataType::BinaryView, true);
    for input in [
        Arc::new(BinaryArray::from(input.to_vec())) as ArrayRef,
        Arc::new(BinaryViewArray::from(input.to_vec())),
    ] {
        let ty = FunctionValueType::new(input.data_type().clone(), true);
        check_reverse(&catalogue, ty, &result, &input, &expected);
    }
}

#[test]
fn char_arguments_follow_the_bound_varchar_conversion_at_the_original_width() {
    let catalogue = catalogue();
    for (width, stored, expected) in [
        (
            6,
            [Some("  é中"), Some("é"), None, Some(""), Some("中")],
            [Some("中é  "), Some("é"), None, Some(""), Some("中")],
        ),
        (
            0,
            [Some(""), Some(""), None, Some(""), Some("")],
            [Some(""), Some(""), None, Some(""), Some("")],
        ),
    ] {
        let layout = DataType::Utf8View;
        let char = character_type(CharacterKind::Char, width, &layout, true);
        let varchar = character_type(CharacterKind::Varchar, width, &layout, true);
        let source: ArrayRef = Arc::new(StringViewArray::from(stored.to_vec()));
        let expected: ArrayRef = Arc::new(StringViewArray::from(expected.to_vec()));

        let arguments = [FunctionArgument::Value {
            value_type: char.clone(),
            constant: None,
        }];
        let call = CallCase::scalar(
            "reverse",
            &catalogue,
            CallBinding::User("reverse"),
            &arguments,
        );
        let compile = CompileRecorder::new(None);
        let bound = call.bind(&compile).unwrap();
        let [FunctionArgumentType::Value(selected)] = bound.selected.argument_types.as_ref() else {
            panic!("expected a unary scalar call");
        };
        assert_eq!(selected, &varchar);
        let cast =
            PreparedCastRecipe::try_new_trino(&char, selected, TrinoCastMode::Implicit, &compile)
                .unwrap();
        let converted = cast
            .evaluate_selected(
                EvaluatedArgument::Column(&source),
                Selection::all(source.len()),
                &[],
                &EvaluationRecorder::new(false, None),
            )
            .unwrap();
        assert!(converted.errors().is_empty());
        check_reverse(
            &catalogue,
            varchar.clone(),
            &varchar,
            converted.values(),
            &expected,
        );
    }
}

#[test]
fn non_null_varchar_input_still_binds_the_original_nullable_result() {
    let catalogue = catalogue();
    let layout = DataType::Utf8;
    let source = character_type(CharacterKind::Varchar, 8, &layout, false);
    let result = character_type(CharacterKind::Varchar, 8, &DataType::Utf8View, true);
    let input: ArrayRef = Arc::new(StringArray::from(vec![" é", "", "a", "中", "x "]));
    let expected: ArrayRef = Arc::new(StringViewArray::from(vec!["é ", "", "a", "中", " x"]));
    check_reverse(&catalogue, source, &result, &input, &expected);
}

pub(super) fn character_type(
    kind: CharacterKind,
    width: u32,
    layout: &DataType,
    nullable: bool,
) -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let value = ValueTypeRef::try_new(
        ValueKind::BoundedCharacter(CharacterType::new(kind, width).unwrap()),
        nullable,
        storage.clone(),
    )
    .unwrap();
    FunctionValueType::try_from_value(value, ValueLayout::try_new(layout, storage).unwrap())
        .unwrap()
}
