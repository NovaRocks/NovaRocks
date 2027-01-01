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
mod format;
mod predicate;
mod reverse;
mod slices;
mod split;
mod split_to_map;
mod text;
mod url;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, StringViewArray,
};
use arrow_schema::DataType;
use novarocks_functions::{
    EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument, FunctionBundleContributor,
    FunctionId, FunctionValueType, PureEngineFunctionCatalog,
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
    let binding = binding(name);
    let args = arguments(inputs);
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

fn binding(name: &str) -> CallBinding<'_> {
    static OVERLAY: LazyLock<FunctionId> =
        LazyLock::new(|| FunctionId::try_new("builtin.scalar/$overlay/v1").unwrap());
    match name {
        "$overlay" => CallBinding::Trusted(&OVERLAY),
        "__operator_like" => CallBinding::Operator(OperatorFunction::Like),
        "__operator_not" => CallBinding::Operator(OperatorFunction::BooleanNot),
        _ => CallBinding::User(name),
    }
}
fn arguments(inputs: &[Column]) -> Vec<FunctionArgument> {
    inputs
        .iter()
        .map(|v| FunctionArgument::Value {
            value_type: v.0.clone(),
            constant: None,
        })
        .collect()
}
fn prepare(name: &str, inputs: &[Column]) -> Arc<dyn novarocks_functions::PreparedScalarKernel> {
    use novarocks_functions::{PreparedPureKernel, testkit::CompileRecorder};
    let args = arguments(inputs);
    let call = CallCase::scalar(name, catalogue(), binding(name), &args);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let PreparedPureKernel::Scalar(prepared) = call
        .prepare_fresh(&bound, &control)
        .unwrap()
        .into_prepared()
    else {
        panic!("scalar call")
    };
    prepared
}
fn invalid(name: &str, inputs: &[Column], expected: Column, message: &str) {
    use novarocks_functions::{
        DataFailureReason, authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
    };
    let args = arguments(inputs);
    let call = CallCase::scalar(name, catalogue(), binding(name), &args);
    let runtime = inputs
        .iter()
        .map(|v| EvaluatedArgument::Column(&v.1))
        .collect::<Vec<_>>();
    let error = ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    };
    let rows = [
        error.clone(),
        error.clone(),
        error.clone(),
        error,
        ExpectedRow::SqlNull,
    ];
    let case = ScalarCase::new(call, 5, &runtime, &expected.0, None, &rows);
    check_scalar(&case).unwrap_or_else(|error| panic!("{name}: {error:?}"));
}

fn cancel_long_call(name: &str, inputs: &[Column]) {
    use novarocks_functions::{
        KernelFailure, ScalarEvaluationInstance, Selection,
        testkit::{CountingAllocator, EvaluationRecorder, Injection},
    };
    let prepared = prepare(name, inputs);
    let host = Arc::new(CountingAllocator::new(16 * 1024 * 1024));
    let args = inputs
        .iter()
        .map(|v| EvaluatedArgument::Column(&v.1))
        .collect::<Vec<_>>();
    let selection = Selection::try_sparse(5, &[2]).unwrap();
    let run = |injection| {
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            prepared.clone(),
            Some(host.clone()),
        )
        .unwrap();
        let control = EvaluationRecorder::new(false, injection);
        let result = instance.evaluate(selection, &args, &control);
        if result.is_err() {
            assert!(matches!(
                instance.evaluate(selection, &args, &control),
                Err(KernelFailure::InstanceFailed)
            ));
        }
        (result, control.snapshot())
    };
    let (result, trace) = run(None);
    assert!(result.unwrap().errors().is_empty());
    assert!(trace.events.len() > 8, "{name}");
    let position = trace.events.len() / 2;
    let (cancelled, stopped) = run(Some(Injection {
        position,
        cause: KernelFailure::Cancelled,
    }));
    assert!(matches!(cancelled, Err(KernelFailure::Cancelled)), "{name}");
    assert!(
        stopped.violation.is_none() && stopped.matches_prefix(trace.prefix_at(position).unwrap()),
        "{name}"
    );
    assert_eq!(host.outstanding(), 0);
}

mod ordered_regexp;
