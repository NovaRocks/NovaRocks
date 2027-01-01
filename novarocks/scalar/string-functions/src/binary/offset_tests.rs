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
use arrow_array::{ArrayRef, BinaryArray, Int64Array, StringArray};
use novarocks_functions::{
    EvaluatedArgument, FunctionArgument, FunctionValueType, PreparedPureKernel,
    ScalarEvaluationInstance, Selection,
    authoring::{ScalarResultType, row::RowInputs},
    testkit::{CallBinding, CallCase, CompileRecorder, CountingAllocator, EvaluationRecorder},
};
use std::sync::Arc;

// The extra text argument supplies a legitimate offset target for a text
// result. Both passes use the same body as the installed unary or binary call.
struct OffsetText<R>(R);

impl<R: RowFunction<Output = Text>> RowFunction for OffsetText<R> {
    type Inputs = (Text, R::Inputs);
    type Output = Text;
    type State = R::State;
    const TEXT_PREFLIGHT: TextPreflight = R::TEXT_PREFLIGHT;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        self.0.prepare(contract, request, control)
    }
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        (_, inputs): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        self.0.measure(state, inputs, work)
    }
    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        state: &Self::State,
        (_, inputs): <Self::Inputs as RowInputs>::Values<'batch, 'row, 'control>,
        writer: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        self.0.evaluate(state, inputs, writer, work)
    }
}

fn check(
    body: impl RowFunction,
    columns: &[ArrayRef],
    capacity: usize,
    expected_error: Option<&str>,
    check_values: impl FnOnce(&ArrayRef),
) {
    let name = "offset_fixture";
    let profile = profile(name).unwrap();
    let result = if columns[0].as_any().is::<StringArray>() {
        TypeSpec::Utf8
    } else {
        TypeSpec::Binary
    };
    let mut overload = profile.row(
        vec![TypeSpec::AnyType; columns.len()],
        result,
        MayRaise,
        body,
    );
    overload.result_type = Some(|_, _, _| {
        Ok(ScalarResultType::Argument {
            index: 0,
            nullable: true,
        })
    });
    let mut builder = EngineFunctionCatalogBuilder::new();
    profile
        .install(&mut builder, Public, vec![overload])
        .unwrap();
    let metadata = builder.seal_bound().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    for definition in metadata.definitions() {
        builder.register(definition.clone()).unwrap();
    }
    let catalogue = builder
        .seal_checked_pure(metadata.checked_pure_installations())
        .unwrap();
    let args = columns
        .iter()
        .map(|c| FunctionArgument::Value {
            value_type: FunctionValueType::new(c.data_type().clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let call = CallCase::scalar(name, &catalogue, CallBinding::User(name), &args);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let PreparedPureKernel::Scalar(prepared) = call
        .prepare_fresh(&bound, &control)
        .unwrap()
        .into_prepared()
    else {
        panic!("scalar")
    };
    let host = Arc::new(CountingAllocator::new(capacity));
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone())).unwrap();
    let runtime = columns
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let rows = instance
        .evaluate(
            Selection::all(columns[0].len()),
            &runtime,
            &EvaluationRecorder::new(false, None),
        )
        .unwrap();
    assert_eq!(rows.errors().len(), usize::from(expected_error.is_some()));
    if let Some(message) = expected_error {
        assert_eq!(rows.errors()[0].selected_ordinal(), 0);
        assert_eq!(rows.errors()[0].message(), message);
        assert!(rows.values().is_null(0));
    }
    check_values(rows.values());
    let alias = rows.values().clone();
    drop(rows);
    assert!(host.outstanding() > 0);
    drop(alias);
    assert_eq!(host.outstanding(), 0);
}

#[test]
fn offset_codecs_reserve_only_the_successful_payload() {
    let invalid = format!("{}GG", "41".repeat(1_048_576));
    check(
        DecodeBytes(Format::Hex),
        &[Arc::new(BinaryArray::from(vec![invalid.as_bytes(), b"41"]))],
        65536,
        Some("Invalid hexadecimal input"),
        |values| {
            assert_eq!(
                values
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap()
                    .value(1),
                b"A"
            );
        },
    );
    let bytes = vec![0xab; 524_289];
    check(
        OffsetText(Format::Hex),
        &[
            Arc::new(StringArray::from(vec![""])),
            Arc::new(BinaryArray::from(vec![bytes.as_slice()])),
        ],
        1_048_578 + 65536,
        None,
        |values| {
            assert_eq!(
                values
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0),
                "AB".repeat(524_289)
            );
        },
    );
}

#[test]
fn offset_preflight_excludes_invalid_keys_and_replacement_points() {
    let messages: ArrayRef = Arc::new(BinaryArray::from(vec![&b"x"[..], b"y"]));
    check(
        Hmac::Sha256,
        &[
            messages.clone(),
            Arc::new(BinaryArray::from(vec![&b""[..], b"key"])),
        ],
        65536,
        Some("Empty key"),
        |values| {
            assert_eq!(
                values
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap()
                    .value(1)
                    .len(),
                32
            );
        },
    );
    let non_ascii: ArrayRef = Arc::new(BinaryArray::from(vec![&b"\xff"[..], b"y"]));
    for (messages, codes) in [(messages, [1114112, 65]), (non_ascii, [-1, -1])] {
        check(
            OffsetText(FromUtf8Point),
            &[
                Arc::new(StringArray::from(vec!["", ""])),
                messages,
                Arc::new(Int64Array::from(codes.to_vec())),
            ],
            65536,
            Some("Invalid replacement character"),
            |values| {
                assert_eq!(
                    values
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(1),
                    "y"
                );
            },
        );
    }
}
