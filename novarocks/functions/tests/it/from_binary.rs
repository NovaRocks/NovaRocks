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

use std::{sync::Arc, time::Duration};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Float32Array, Float64Array, Int32Array,
    Int64Array, StringArray, StringViewArray,
};
use novarocks_functions::{
    CallArgumentUses, CallEffectInput, DataFailureReason, EvaluatedArgument, FunctionArgument,
    FunctionBindingRequest, FunctionKind, KernelEvaluationControl, KernelFailure,
    MAX_UNOBSERVED_KERNEL_WORK, PreparedPureKernel, PureCallPreparation, RowDataError,
    ScalarEvaluationInstance, ScopedExpressionEffects, Selection,
    builtin::catalogue::build_builtin_engine_function_catalog,
};
use novarocks_type_contract::{
    CallProofScope, CompileControlError, CompilePhase, DecimalOverflowPolicy, EvaluationDemand,
    EvaluationRegionId, ExpressionEffectContext, ExpressionUseId, FunctionValueType,
    PureCompileControl, SemanticParameters,
};

struct Control;

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("Byte functions must not wait");
    }
}

fn evaluate_text(name: &str, arrays: Vec<ArrayRef>) -> Vec<Option<String>> {
    let (values, errors) = evaluate_call(name, arrays);
    assert!(errors.is_empty());
    values
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect()
}

fn evaluate_call(name: &str, arrays: Vec<ArrayRef>) -> (ArrayRef, Box<[RowDataError]>) {
    let selection = Selection::all(arrays[0].len());
    evaluate_selected(name, arrays, selection, &Control).unwrap()
}

fn evaluate_selected(
    name: &str,
    arrays: Vec<ArrayRef>,
    selection: Selection<'_>,
    control: &dyn KernelEvaluationControl,
) -> Result<(ArrayRef, Box<[RowDataError]>), KernelFailure> {
    let arguments = arrays
        .iter()
        .map(|array| FunctionArgument::Value {
            value_type: FunctionValueType::new(array.data_type().clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let catalog = build_builtin_engine_function_catalog().unwrap();
    let bound = catalog
        .resolve_bound_user(name, FunctionKind::Scalar, request, &Control)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let uses = [Some(ExpressionUseId::new(1)), Some(ExpressionUseId::new(2))];
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(3),
        region: EvaluationRegionId::new(1),
        demand: EvaluationDemand::Value,
    };
    let parameters = SemanticParameters::try_new([]).unwrap();
    let specialized = catalog
        .prepare_fresh_selected(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&uses[..arguments.len()]),
                function_id: &bound.function_id,
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Unconditional,
            },
            Arc::clone(&selected),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            &Control,
        )
        .unwrap();
    let PreparedPureKernel::Scalar(prepared) = specialized.into_prepared() else {
        panic!("{name} must prepare a scalar");
    };
    let mut instance = ScalarEvaluationInstance::instantiate(prepared).unwrap();
    let arguments = arrays
        .iter()
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    let output = instance.evaluate(selection, &arguments, control)?;
    let (_, values, errors) = output.into_parts();
    Ok((values, errors))
}

#[test]
fn trino_byte_overloads_preserve_raw_bytes_and_typed_selected_errors() {
    let raw = BinaryArray::from(vec![Some(&[0xff, 0x00][..]), None, Some(&[][..])]);
    let (values, errors) = evaluate_call("crc32", vec![Arc::new(raw)]);
    assert!(errors.is_empty());
    let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(3_539_857_293), None, Some(0)]
    );

    let text = StringArray::from(vec![Some("/wA="), Some("=a"), None, Some("")]);
    let (values, errors) = evaluate_call("from_base64", vec![Arc::new(text)]);
    let values = values.as_any().downcast_ref::<BinaryArray>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(&[0xff, 0x00][..]), None, None, Some(&[][..])]
    );
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].selected_ordinal(), 1);
    assert_eq!(
        errors[0].reason(),
        DataFailureReason::Domain(
            novarocks_function_contract::kernel_failure::INVALID_FUNCTION_ARGUMENT
        )
    );
}

#[test]
fn trino_uri_overloads_decode_values_after_matching_raw_parameter_names() {
    let sources = Arc::new(StringArray::from(vec![
        Some("/a?%71=first+name&q=second%26name"),
        Some("/a?%71=first+name&q=second%26name"),
        None,
    ]));
    let keys = Arc::new(StringArray::from(vec![Some("q"), Some("%71"), Some("q")]));
    let (values, errors) = evaluate_call("url_extract_parameter", vec![sources, keys]);
    assert!(errors.is_empty());
    let values = values.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some("second&name"), Some("first name"), None]
    );

    let (values, errors) =
        evaluate_call("url_encode", vec![Arc::new(StringArray::from(vec!["a ~"]))]);
    assert!(errors.is_empty());
    assert_eq!(
        values
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "a+%7E"
    );
}

#[test]
fn from_utf8_replacement_is_per_row_and_keeps_empty_bytes_distinct_from_null() {
    let bytes = Arc::new(BinaryArray::from(vec![
        Some(&b"\xff"[..]),
        Some(&b"\xff"[..]),
        Some(&b"\xff"[..]),
        Some(&b""[..]),
        None,
        Some("é😀".as_bytes()),
    ]));
    let replacements = Arc::new(StringArray::from(vec![
        None,
        Some(""),
        Some("中"),
        Some("�"),
        Some("�"),
        Some(""),
    ]));
    assert_eq!(
        evaluate_text("from_utf8", vec![bytes, replacements]),
        [
            None,
            Some("".into()),
            Some("中".into()),
            Some("".into()),
            None,
            Some("é😀".into())
        ]
    );
}

#[test]
fn utf8_replacement_groups_invalid_prefixes_like_trino_484() {
    // Trino 484's SliceUtf8 2.9 replaces a lead byte plus its valid
    // continuations, including invalid but complete encodings.
    let vectors: &[(&[u8], &str)] = &[
        (b"\xc0\xaf", "\u{fffd}"),                             // Overlong.
        (b"\xed\xa0\x80", "\u{fffd}"),                         // Surrogate.
        (b"\xf4\x90\x80\x80", "\u{fffd}"),                     // Above the Unicode range.
        (b"\xf8\x80\x80\x80\x80", "\u{fffd}"),                 // Obsolete five-byte sequence.
        (b"\xfc\x80\x80\x80\x80\x80", "\u{fffd}"),             // Obsolete six-byte sequence.
        (b"a\xe2\x82b\x80\x80", "a\u{fffd}b\u{fffd}\u{fffd}"), // Truncated, then stray continuations.
        (b"x\xf0\x9f\x9a", "x\u{fffd}"),                       // Truncated at the end.
        (b"\xe2\x82\xac", "€"),
    ];
    assert_eq!(
        evaluate_text(
            "from_utf8",
            vec![Arc::new(BinaryArray::from(
                vectors
                    .iter()
                    .map(|&(input, _)| Some(input))
                    .collect::<Vec<_>>()
            ))],
        ),
        vectors
            .iter()
            .map(|&(_, output)| Some(output.to_owned()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn base64_padding_applies_only_at_the_end_of_the_value() {
    let input = b"abc".repeat(65);
    let input = [input.as_slice(), b"z"].concat();
    assert_eq!(
        evaluate_text(
            "to_base64",
            vec![Arc::new(BinaryArray::from(vec![Some(input.as_slice())]))]
        ),
        [Some("YWJj".repeat(65) + "eg==")]
    );
}

#[test]
fn base32_decoders_accept_guava_padding_and_validate_the_original_alphabet() {
    let inputs = [
        Some("ME"),
        Some("MF"),
        Some("ME======="),
        Some("MZXQ"),
        Some("MZXW6"),
        Some("MZXW6YQ"),
        Some("MZXW6YTB"),
        Some(""),
        Some("====="),
        Some("me"),
        Some("M=E"),
        Some("M"),
        Some("MFR"),
        Some(" ME"),
        None,
    ];
    let expected: [Option<&[u8]>; 15] = [
        Some(b"a"),
        Some(b"a"),
        Some(b"a"),
        Some(b"fo"),
        Some(b"foo"),
        Some(b"foob"),
        Some(b"fooba"),
        Some(b""),
        Some(b""),
        None,
        None,
        None,
        None,
        None,
        None,
    ];
    assert_byte_decoder(
        "from_base32",
        inputs.as_slice(),
        &expected,
        &[9, 10, 11, 12, 13],
    );
}

#[test]
fn base64url_decoders_accept_java_tails_and_keep_the_alphabet_across_chunks() {
    let long_input = "-___".repeat(86) + "_w";
    let long_output = [0xfb, 0xff, 0xff].repeat(86);
    let long_output = [long_output.as_slice(), &[0xff]].concat();
    let misplaced_padding = "-___".repeat(63) + "_w==_w";
    let inputs = [
        Some("-_8="),
        Some("-_9"),
        Some("_x=="),
        Some(""),
        Some(long_input.as_str()),
        Some("_w="),
        Some("_w==="),
        Some("+/8="),
        Some("_"),
        Some("="),
        Some(" "),
        Some(misplaced_padding.as_str()),
        None,
    ];
    let expected: [Option<&[u8]>; 13] = [
        Some(&[0xfb, 0xff]),
        Some(&[0xfb, 0xff]),
        Some(&[0xff]),
        Some(b""),
        Some(&long_output),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    ];
    assert_byte_decoder(
        "from_base64url",
        inputs.as_slice(),
        &expected,
        &[5, 6, 7, 8, 9, 10, 11],
    );

    let standard = "+///".repeat(86) + "/x==";
    assert_byte_decoder(
        "from_base64",
        &[Some("/w"), Some("/x=="), Some(&standard), Some("-_8=")],
        &[Some(&[0xff]), Some(&[0xff]), Some(&long_output), None],
        &[3],
    );
}

fn assert_byte_decoder(
    operation: &str,
    input: &[Option<&str>],
    expected: &[Option<&[u8]>],
    error_ordinals: &[usize],
) {
    let binary = input
        .iter()
        .map(|item| item.map(str::as_bytes))
        .collect::<Vec<_>>();
    let offset_inputs: [ArrayRef; 2] = [
        Arc::new(StringArray::from(input.to_vec())),
        Arc::new(BinaryArray::from(binary.clone())),
    ];
    let view_inputs: [ArrayRef; 2] = [
        Arc::new(StringViewArray::from(input.to_vec())),
        Arc::new(BinaryViewArray::from(binary)),
    ];
    let assert_errors = |errors: Box<[RowDataError]>| {
        assert_eq!(
            errors
                .iter()
                .map(RowDataError::selected_ordinal)
                .collect::<Vec<_>>(),
            error_ordinals,
        );
        assert!(errors.iter().all(|error| error.reason()
            == DataFailureReason::Domain(
                novarocks_function_contract::kernel_failure::INVALID_FUNCTION_ARGUMENT
            )));
    };
    for input in offset_inputs {
        let (values, errors) = evaluate_call(operation, vec![input]);
        let output = values.as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(output.iter().collect::<Vec<_>>(), expected);
        assert_errors(errors);
    }
    for input in view_inputs {
        let (values, errors) = evaluate_call(operation, vec![input]);
        let output = values.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        assert_eq!(output.iter().collect::<Vec<_>>(), expected);
        assert_errors(errors);
    }
}

#[test]
fn byte_encoders_use_the_requested_alphabet_and_padded_tail() {
    let base32_inputs: Vec<Option<&[u8]>> = vec![
        Some(b""),
        Some(b"f"),
        Some(b"fo"),
        Some(b"foo"),
        Some(b"foob"),
        Some(b"fooba"),
        Some(b"foobar"),
        None,
    ];
    let base32_expected = [
        Some(""),
        Some("MY======"),
        Some("MZXQ===="),
        Some("MZXW6==="),
        Some("MZXW6YQ="),
        Some("MZXW6YTB"),
        Some("MZXW6YTBOI======"),
        None,
    ];

    let long = [0xfb, 0xff, 0xff].repeat(86);
    let long = [long.as_slice(), &[0xff]].concat();
    let long_encoded = "-___".repeat(86) + "_w==";
    let base64url_inputs: Vec<Option<&[u8]>> =
        vec![Some(b""), Some(&[0xfb, 0xff]), Some(&long), None];
    let base64url_expected = [Some(""), Some("-_8="), Some(long_encoded.as_str()), None];

    for (operation, input, expected) in [
        ("to_base32", base32_inputs, base32_expected.as_slice()),
        (
            "to_base64url",
            base64url_inputs,
            base64url_expected.as_slice(),
        ),
    ] {
        let (values, errors) =
            evaluate_call(operation, vec![Arc::new(BinaryArray::from(input.clone()))]);
        assert!(errors.is_empty());
        let output = values.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(output.iter().collect::<Vec<_>>(), expected);

        let (values, errors) =
            evaluate_call(operation, vec![Arc::new(BinaryViewArray::from(input))]);
        assert!(errors.is_empty());
        let output = values.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(output.iter().collect::<Vec<_>>(), expected);
    }
}

#[test]
fn base32_decode_observes_stop_while_scanning_trailing_padding() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct CancelDuringValue(AtomicUsize);
    impl KernelEvaluationControl for CancelDuringValue {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
            let units = units as usize;
            let observed = self.0.fetch_add(units, Ordering::Relaxed) + units;
            if observed >= MAX_UNOBSERVED_KERNEL_WORK as usize {
                return Err(KernelFailure::Cancelled);
            }
            Ok(())
        }

        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("Byte functions must not wait");
        }
    }

    let input = "ME".to_owned() + &"=".repeat(MAX_UNOBSERVED_KERNEL_WORK as usize * 2);
    let array = StringViewArray::from(vec![input.as_str()]);
    let control = CancelDuringValue(AtomicUsize::new(0));
    assert!(matches!(
        evaluate_selected(
            "from_base32",
            vec![Arc::new(array)],
            Selection::all(1),
            &control
        ),
        Err(KernelFailure::Cancelled),
    ));
}

#[test]
fn big_endian_words_use_signed_integers_of_the_declared_width() {
    let words32 = [[0xff, 0xff, 0xff, 0xfe], [0x80, 0, 0, 0], [0, 0, 0, 9]];
    let input = BinaryArray::from_iter_values(words32.iter());
    let (decoded, errors) = evaluate_call("from_big_endian_32", vec![Arc::new(input)]);
    assert!(errors.is_empty());
    let result = decoded.as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(result.values().as_ref(), &[-2, i32::MIN, 9]);

    let values = Arc::new(Int32Array::from(vec![-2, i32::MIN, 9]));
    let (encoded, errors) = evaluate_call("to_big_endian_32", vec![values]);
    assert!(errors.is_empty());
    let result = encoded.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    assert_eq!(
        result.iter().collect::<Vec<_>>(),
        words32
            .iter()
            .map(|v| Some(v.as_slice()))
            .collect::<Vec<_>>()
    );

    let words64 = [
        [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe],
        [0x80, 0, 0, 0, 0, 0, 0, 0],
        [0, 0, 0, 0, 0, 0, 0, 9],
    ];
    let input = BinaryViewArray::from_iter_values(words64.iter());
    let (decoded, errors) = evaluate_call("from_big_endian_64", vec![Arc::new(input)]);
    assert!(errors.is_empty());
    let result = decoded.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(result.values().as_ref(), &[-2, i64::MIN, 9]);
}

#[test]
fn ieee_words_preserve_decoded_bits_and_canonicalize_only_double_encoding_nan() {
    let bits32 = [
        0x0,
        0x8000_0000,
        0x1,
        0x7f80_0000,
        0xff80_0000,
        0x7fa0_0001,
        0xffc0_1234_u32,
    ];
    let input32 = BinaryArray::from_iter_values(bits32.iter().map(|v| v.to_be_bytes()));
    let (values, errors) = evaluate_call("from_ieee754_32", vec![Arc::new(input32)]);
    assert!(errors.is_empty());
    let result = values.as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!(
        result
            .values()
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        bits32
    );

    let floats = Arc::new(Float32Array::from_iter_values(
        bits32.into_iter().map(f32::from_bits),
    ));
    let (encoded, errors) = evaluate_call("to_ieee754_32", vec![floats]);
    assert!(errors.is_empty());
    let result = encoded.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    for (row, bits) in bits32.into_iter().enumerate() {
        assert_eq!(result.value(row), bits.to_be_bytes());
    }

    let bits64 = [
        0x0,
        0x8000_0000_0000_0000,
        0x1,
        0x7ff0_0000_0000_0000,
        0xfff0_0000_0000_0000,
        0x7ff0_0000_0000_0001,
        0xfff8_0000_0000_1234_u64,
    ];
    let input64 = BinaryArray::from_iter_values(bits64.iter().map(|v| v.to_be_bytes()));
    let (values, errors) = evaluate_call("from_ieee754_64", vec![Arc::new(input64)]);
    assert!(errors.is_empty());
    let result = values.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(
        result
            .values()
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        bits64
    );

    let floats = Arc::new(Float64Array::from_iter_values(
        bits64.into_iter().map(f64::from_bits),
    ));
    let (encoded, errors) = evaluate_call("to_ieee754_64", vec![floats]);
    assert!(errors.is_empty());
    let result = encoded.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    let encoded_bits = [
        0x0,
        0x8000_0000_0000_0000,
        0x1,
        0x7ff0_0000_0000_0000,
        0xfff0_0000_0000_0000,
        0x7ff8_0000_0000_0000,
        0x7ff8_0000_0000_0000_u64,
    ];
    for (row, bits) in encoded_bits.into_iter().enumerate() {
        assert_eq!(result.value(row), bits.to_be_bytes());
    }
}

#[test]
fn fixed_word_decoders_report_wrong_width_at_the_selected_ordinal() {
    for (name, width, data_type) in [
        ("from_big_endian_32", 4, arrow_schema::DataType::Int32),
        ("from_big_endian_64", 8, arrow_schema::DataType::Int64),
        ("from_ieee754_32", 4, arrow_schema::DataType::Float32),
        ("from_ieee754_64", 8, arrow_schema::DataType::Float64),
    ] {
        let bytes = [0_u8; 9];
        let source = BinaryViewArray::from(vec![
            Some(&bytes[..1]),
            Some(&bytes[..width - 1]),
            Some(&bytes[..width]),
            None,
            Some(&bytes[..width + 1]),
            Some(&bytes[..1]),
        ]);
        let selection = Selection::try_sparse(source.len(), &[1, 2, 3, 4]).unwrap();
        let (decoded, errors) =
            evaluate_selected(name, vec![Arc::new(source)], selection, &Control).unwrap();
        assert_eq!(decoded.data_type(), &data_type, "{name}");
        assert_eq!(
            (0..decoded.len())
                .map(|row| decoded.is_null(row))
                .collect::<Vec<_>>(),
            [true, false, true, true],
            "{name}"
        );
        assert_eq!(
            errors
                .iter()
                .map(|error| error.selected_ordinal())
                .collect::<Vec<_>>(),
            [0, 3],
            "{name}"
        );
        assert!(
            errors.iter().all(|error| {
                error.reason()
                    == DataFailureReason::Domain(
                        novarocks_function_contract::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                    )
            }),
            "{name}"
        );
    }
}
