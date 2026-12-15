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

mod binary;
mod concat;
mod predicate;
mod reverse;
mod slices;
mod text;
mod url;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, StringViewArray,
};
use arrow_schema::DataType;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument, FunctionBundleContributor,
    FunctionValueType, PureEngineFunctionCatalog,
    builtin::catalogue::LegacyBuiltinFunctions,
    testkit::{
        CallBinding, CallCase,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, OperatorFunction, ValueKind, ValueLayout, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use novarocks_string_functions::StringFunctions;
use std::sync::{Arc, LazyLock};

fn catalogue() -> &'static PureEngineFunctionCatalog {
    static CATALOG: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        let mut builder = EngineFunctionCatalogBuilder::new();
        StringFunctions.contribute(&mut builder).unwrap();
        LegacyBuiltinFunctions.contribute(&mut builder).unwrap();
        let metadata = builder.seal_bound().unwrap();
        let mut builder = EngineFunctionCatalogBuilder::new();
        for definition in metadata
            .definitions()
            .iter()
            .filter(|d| d.pure_definition_exclusion().is_none())
        {
            builder.register(definition.clone()).unwrap();
        }
        builder
            .seal_checked_pure(metadata.checked_pure_installations())
            .unwrap()
    });
    &CATALOG
}

struct Column(FunctionValueType, ArrayRef);

fn column(values: impl Array + 'static) -> Column {
    Column(
        FunctionValueType::new(values.data_type().clone(), true),
        Arc::new(values),
    )
}

// Keep one nullable input position and enough repeated rows for the sparse replay.
fn rows<T: Copy>(value: T) -> Vec<Option<T>> {
    vec![Some(value), Some(value), Some(value), Some(value), None]
}
fn text(v: &str) -> Column {
    column(StringViewArray::from(rows(v)))
}
fn binary(v: &[u8]) -> Column {
    column(BinaryViewArray::from(rows(v)))
}
fn boolean(v: bool) -> Column {
    column(BooleanArray::from(rows(v)))
}
fn int(v: i32) -> Column {
    column(Int32Array::from(rows(v)))
}
fn big(v: i64) -> Column {
    column(Int64Array::from(rows(v)))
}
fn real(v: f32) -> Column {
    column(Float32Array::from(rows(v)))
}
fn double(v: f64) -> Column {
    column(Float64Array::from(rows(v)))
}
fn bounded(v: &str, kind: CharacterKind, width: u32) -> Column {
    Column(
        character_type(kind, width, &DataType::Utf8View, true),
        text(v).1,
    )
}
fn fixed(v: &str, width: u32) -> Column {
    bounded(v, CharacterKind::Char, width)
}
fn varchar(v: &str, width: u32) -> Column {
    bounded(v, CharacterKind::Varchar, width)
}

fn check(name: &str, inputs: &[Column], expected: Column) {
    let binding = match name {
        "__operator_like" => CallBinding::Operator(OperatorFunction::Like),
        "__operator_not" => CallBinding::Operator(OperatorFunction::BooleanNot),
        _ => CallBinding::User(name),
    };
    let args = inputs
        .iter()
        .map(|v| FunctionArgument::Value {
            value_type: v.0.clone(),
            constant: None,
        })
        .collect::<Vec<_>>();
    let runtime = inputs
        .iter()
        .map(|v| EvaluatedArgument::Column(&v.1))
        .collect::<Vec<_>>();
    let call = CallCase::scalar(name, catalogue(), binding, &args);
    let rows = (0..expected.1.len())
        .map(|i| {
            if expected.1.is_null(i) {
                ExpectedRow::SqlNull
            } else {
                ExpectedRow::Value
            }
        })
        .collect::<Vec<_>>();
    let case = ScalarCase::new(
        call,
        rows.len(),
        &runtime,
        &expected.0,
        Some(&expected.1),
        &rows,
    );
    check_scalar(&case).unwrap_or_else(|error| panic!("{name}: {error:?}"));
}
fn character_type(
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
