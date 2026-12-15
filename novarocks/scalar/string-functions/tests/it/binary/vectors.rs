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

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Float32Array, Float64Array, Int32Array,
    Int64Array, StringArray, StringViewArray,
};
use arrow_schema::DataType;
use novarocks_functions::CallArgumentUses;
use novarocks_functions::CallEffectInput;
use novarocks_functions::DataFailureReason;
use novarocks_functions::EvaluatedArgument;
use novarocks_functions::FunctionArgument;
use novarocks_functions::FunctionBindingRequest;
use novarocks_functions::FunctionKind;
use novarocks_functions::KernelEvaluationControl;
use novarocks_functions::KernelFailure;
use novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK;
use novarocks_functions::PreparedPureKernel;
use novarocks_functions::PureCallPreparation;
use novarocks_functions::RowDataError;
use novarocks_functions::ScalarEvaluationInstance;
use novarocks_functions::ScopedExpressionEffects;
use novarocks_functions::SelectedValues;
use novarocks_functions::Selection;
use novarocks_scalar_types::{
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
        .downcast_ref::<StringViewArray>()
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
        .map(EvaluatedArgument::Column)
        .collect::<Vec<_>>();
    evaluate_selected_call(name, selection, &arguments, control)
}

fn evaluate_selected_call(
    name: &str,
    selection: Selection<'_>,
    evaluated: &[EvaluatedArgument<'_>],
    control: &dyn KernelEvaluationControl,
) -> Result<(ArrayRef, Box<[RowDataError]>), KernelFailure> {
    let arguments = evaluated
        .iter()
        .map(|argument| FunctionArgument::Value {
            value_type: FunctionValueType::new(argument.array().data_type().clone(), true),
            constant: None,
        })
        .collect::<Vec<_>>();
    let request = FunctionBindingRequest {
        expected_result_type: None,
        arguments: &arguments,
        logical_argument_count: arguments.len(),
    };
    let catalog = crate::catalogue().metadata();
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
    let output = instance.evaluate(selection, evaluated, control)?;
    let (_, values, errors) = output.into_parts();
    Ok((values, errors))
}

fn digest_hex(values: &ArrayRef) -> Vec<Option<String>> {
    match values.data_type() {
        DataType::Binary => values
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .iter()
            .map(|value| value.map(hex::encode_upper))
            .collect(),
        DataType::BinaryView => values
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap()
            .iter()
            .map(|value| value.map(hex::encode_upper))
            .collect(),
        other => panic!("expected binary digest, got {other}"),
    }
}

fn digest_vector_input(length: usize) -> Vec<u8> {
    (0..length).map(|index| (131 * index + 17) as u8).collect()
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
    let values = values.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(&[0xff, 0x00][..]), None, None, Some(&[][..])]
    );
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].selected_ordinal(), 1);
    assert_eq!(
        errors[0].reason(),
        DataFailureReason::Domain(
            novarocks_functions::authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT
        )
    );
}

#[test]
fn trino_sha1_has_exact_binary_digests_at_block_boundaries() {
    let lengths = [0, 63, 64, 65, 257];
    let inputs = lengths.map(digest_vector_input);
    let source = BinaryViewArray::from(inputs.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let (values, errors) = evaluate_call("sha1", vec![Arc::new(source)]);
    assert!(errors.is_empty());
    let actual = digest_hex(&values);
    let expected = [
        "DA39A3EE5E6B4B0D3255BFEF95601890AFD80709",
        "5274FDFF2CC6384F500028C1E794D62AED870966",
        "8477CDFFD4B543880BCF926612A161E4A08ABFBF",
        "180B0AAB8816D0EF092F1224DFC0568D08C22FE9",
        "BE8D6E648E877AF7C3C47DBB9F1A04B5DDE81400",
    ];
    assert_eq!(
        actual.iter().map(Option::as_deref).collect::<Vec<_>>(),
        expected.map(Some)
    );
}

#[test]
fn trino_hmacs_read_selected_messages_and_keys_independently() {
    let long_data = digest_vector_input(257);
    let long_key = digest_vector_input(261);
    let messages = vec![
        Some(&b"prefix"[..]),
        Some(&b"unselected"[..]),
        Some(&b"hashme"[..]),
        None,
        Some(&b"unused"[..]),
        Some(&b""[..]),
        Some(&b"key"[..]),
        Some(long_data.as_slice()),
    ];
    let compact_keys = vec![
        Some(&b"key"[..]),
        Some(&b""[..]),
        None,
        Some(&b"key"[..]),
        Some(&b"hashme"[..]),
        Some(long_key.as_slice()),
    ];
    let selection = Selection::try_sparse(7, &[1, 2, 3, 4, 5, 6]).unwrap();
    let inputs: [(ArrayRef, ArrayRef); 2] = [
        (
            Arc::new(BinaryArray::from(messages.clone()).slice(1, 7)),
            Arc::new(BinaryArray::from(compact_keys.clone())),
        ),
        (
            Arc::new(BinaryViewArray::from(messages).slice(1, 7)),
            Arc::new(BinaryViewArray::from(compact_keys)),
        ),
    ];

    // Expected bytes are from the corresponding Trino 484 binary vectors.
    for (name, reference) in [
        (
            "hmac_md5",
            [
                "0A26EBEB0E7B65F528D96F7BC631BC8F",
                "63530468A04E386459855DA0063B6596",
                "FA7D66816BB4B17DCEF718494E22D76F",
                "AFBC3B01F986C0D7735C20C163D492DB",
            ],
        ),
        (
            "hmac_sha1",
            [
                "2E7C4C6AEFA7E69F106EEE3CE21944D0046D2F3D",
                "F42BB0EEB018EBBD4597AE7213711EC60760843F",
                "A7C87A8C1FBEAAEBDC1831C8CF58DD8DE2F96940",
                "C48A3D9D36D38F29EE2186B6589A2E3DEEC563E8",
            ],
        ),
        (
            "hmac_sha256",
            [
                "D3D72F9FACDE059DA3A4EB43A9ABDD4B35118E0FEF00E6D16FB04BB332AF0484",
                "5D5D139563C95B5967B9BD9A8C9B233A9DEDB45072794CD232DC1B74832607D0",
                "3D5900E68E3F5330FD4FA8631D6FB4674F753765B51335BA660D50A140575749",
                "785A5D3FA745BE2CF443867130E044C44528209FB3985253759C07B0D3E28C56",
            ],
        ),
        (
            "hmac_sha512",
            [
                "FEFA712B67DED871E1ED987F8B20D6A69EB9FCC87974218B9A1A6D5202B54C18ECDA4839A979DED22F07E0881CF40B762691992D120408F49D6212E112509D72",
                "84FA5AA0279BBC473267D05A53EA03310A987CECC4C1535FF29B6D76B8F1444A728DF3AADB89D4A9A6709E1998F373566E8F824A8CA93B1821F0B69BC2A2F65E",
                "752C41EBEEE49E6058D713164D0C5191586CB3EA63DB47EEB5FB4FE605ADEB631656662379DFD9C84DBAEC44EB1CF6DD9F437CDBF5374162A2D80DE91BB2E085",
                "7E3A83833B5E22ABC23D8B2ACC98F31D053693CB625726F41EFE12BCEDF1FE91C658B37B0A8193F2E78A535267CD33CF2F5B520C2836AA99DB3AA9022DDE431C",
            ],
        ),
    ] {
        let [normal, empty, swapped, long] = reference;
        for (data, compact_keys) in &inputs {
            let keys = SelectedValues::try_new(
                selection,
                data.data_type(),
                Arc::clone(compact_keys),
                Box::default(),
            )
            .unwrap();
            let (values, errors) = evaluate_selected_call(
                name,
                selection,
                &[
                    EvaluatedArgument::Column(data),
                    EvaluatedArgument::SelectedColumn(&keys),
                ],
                &Control,
            )
            .unwrap();
            assert!(errors.is_empty(), "{name}");
            let actual = digest_hex(&values);
            assert_eq!(
                actual.iter().map(Option::as_deref).collect::<Vec<_>>(),
                [
                    Some(normal),
                    None,
                    None,
                    Some(empty),
                    Some(swapped),
                    Some(long)
                ],
                "{name} with {}",
                data.data_type(),
            );
        }
    }
}

#[test]
fn trino_hmac_empty_key_is_a_row_failure_without_input_diagnostics() {
    let data: ArrayRef = Arc::new(BinaryArray::from(vec![&b"private bytes"[..]]));
    let key: ArrayRef = Arc::new(BinaryArray::from(vec![&b""[..]]));
    for name in ["hmac_md5", "hmac_sha1", "hmac_sha256", "hmac_sha512"] {
        let result = evaluate_selected_call(
            name,
            Selection::all(1),
            &[
                EvaluatedArgument::Column(&data),
                EvaluatedArgument::Column(&key),
            ],
            &Control,
        );
        let (values, errors) = result.unwrap();
        assert!(values.is_null(0));
        let [error] = errors.as_ref() else {
            panic!("expected one empty key error for {name}")
        };
        assert_eq!(error.selected_ordinal(), 0);
        assert_eq!(
            error.reason(),
            DataFailureReason::Domain(
                novarocks_functions::authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT
            )
        );
        assert_eq!(error.message(), "Empty key");
    }
}

#[test]
fn trino_hmac_observes_work_while_prehashing_a_long_key() {
    struct StopDuringKey(AtomicU32);
    impl KernelEvaluationControl for StopDuringKey {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
            if self.0.fetch_add(units, Ordering::Relaxed) + units >= 1_024 {
                return Err(KernelFailure::Cancelled);
            }
            Ok(())
        }
        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("HMAC must not wait")
        }
    }
    let data: ArrayRef = Arc::new(BinaryArray::from(vec![&b""[..]]));
    let long_key = digest_vector_input(32_768);
    let key: ArrayRef = Arc::new(BinaryArray::from(vec![long_key.as_slice()]));
    let result = evaluate_selected_call(
        "hmac_sha512",
        Selection::all(1),
        &[
            EvaluatedArgument::Column(&data),
            EvaluatedArgument::Column(&key),
        ],
        &StopDuringKey(AtomicU32::new(0)),
    );
    assert!(matches!(result, Err(KernelFailure::Cancelled)));
}

#[test]
fn trino_noncryptographic_hashes_match_binary_vectors_and_selection() {
    // Trino 484 with Airlift Slice 2.9. Each row includes Murmur3, Spooky32,
    // Spooky64 and xxHash64 for the same original bytes.
    let vectors = [
        (
            0,
            [
                "00000000000000000000000000000000",
                "6BF50919",
                "232706FC6BF50919",
                "EF46DB3751D8E999",
            ],
        ),
        (
            15,
            [
                "A414FD3C778DBFFF7516DB2A2D3F886F",
                "1B24D0BD",
                "20B7117B1B24D0BD",
                "59F95BAD12D14C9D",
            ],
        ),
        (
            16,
            [
                "2AEC68238A535C02E747611F7F7FB619",
                "2217D963",
                "3230BB182217D963",
                "3A5B1165D151AA50",
            ],
        ),
        (
            17,
            [
                "1E45A7417EDBD4FAA6F6E4866F9DD682",
                "0F24ABED",
                "0CE85FAF0F24ABED",
                "C0BBB6AC5DBEFE29",
            ],
        ),
        (
            31,
            [
                "136F76DE367083F1F85121CCD87B603C",
                "5DA36361",
                "3D1A7AB25DA36361",
                "44CC9EFE5D2D0233",
            ],
        ),
        (
            32,
            [
                "FBB9B47C18F61A89EC1B6A68E20F4797",
                "ED0FBE43",
                "56009C3BED0FBE43",
                "0E1AAB1D173CF196",
            ],
        ),
        (
            33,
            [
                "E3A71437C0D667CED72E264C657E0361",
                "3544D087",
                "A2433B733544D087",
                "5C820B4B4FE28FDC",
            ],
        ),
        (
            95,
            [
                "1E3B072055C81FBE42B0F506AFC2C553",
                "682138AF",
                "57D9CB3C682138AF",
                "D8137F7D8598EB90",
            ],
        ),
        (
            96,
            [
                "CCD1610CC6E4D4B966146DC0D0753568",
                "4DF41431",
                "350363B64DF41431",
                "C0331DAE6E064E2C",
            ],
        ),
        (
            97,
            [
                "375207D2D9B6181CE92895613396AD57",
                "A1B1A69B",
                "F67F6674A1B1A69B",
                "BC3294E0954E656F",
            ],
        ),
        (
            191,
            [
                "4EDF8DDD0E2372F3CD52CD4AF1F375D4",
                "90FF804F",
                "BB42431690FF804F",
                "3DE75BA3B70809F6",
            ],
        ),
        (
            192,
            [
                "691FABE05E9352A85BBE9197282138B6",
                "7BC0E66C",
                "DFDBBE377BC0E66C",
                "4FF6EA8E1D21DD1B",
            ],
        ),
        (
            193,
            [
                "9926318CFF7CCCE6A1EADA17C3720B1F",
                "23F8F6D9",
                "9237809C23F8F6D9",
                "9D1A4FC7215CBA6D",
            ],
        ),
        (
            257,
            [
                "123F2B71370CF0D6FB5144AC836628F2",
                "6964E48F",
                "C2FABD886964E48F",
                "750F529A50862B96",
            ],
        ),
        (
            385,
            [
                "FEF6D89E08E8DD16B801E0DF6C3292B5",
                "4CA6D853",
                "40E1FDF64CA6D853",
                "EEE88B30D8E7A504",
            ],
        ),
    ];
    let inputs: Vec<_> = vectors
        .iter()
        .map(|(length, _)| digest_vector_input(*length))
        .collect();
    let mut rows = vec![Some(&b"p"[..]), None];
    rows.extend(inputs.iter().map(|bytes| Some(bytes.as_slice())));
    let sources: [ArrayRef; 2] = [
        Arc::new(BinaryArray::from(rows.clone())),
        Arc::new(BinaryViewArray::from(rows)),
    ];
    let selected: Vec<_> = (1..sources[0].len()).collect();
    for (index, name) in [
        "murmur3",
        "spooky_hash_v2_32",
        "spooky_hash_v2_64",
        "xxhash64",
    ]
    .into_iter()
    .enumerate()
    {
        let expected: Vec<_> = std::iter::once(None)
            .chain(vectors.iter().map(|(_, digests)| Some(digests[index])))
            .collect();
        for source in &sources {
            let selection = Selection::try_sparse(source.len(), &selected).unwrap();
            let (values, errors) = evaluate_selected_call(
                name,
                selection,
                &[EvaluatedArgument::Column(source)],
                &Control,
            )
            .unwrap();
            assert!(errors.is_empty(), "{name}");
            assert_eq!(
                digest_hex(&values)
                    .iter()
                    .map(Option::as_deref)
                    .collect::<Vec<_>>(),
                expected,
                "{name} on {}",
                source.data_type(),
            );
        }
    }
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
    let values = values.as_any().downcast_ref::<StringViewArray>().unwrap();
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
            .downcast_ref::<StringViewArray>()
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
                novarocks_functions::authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT
            )));
    };
    for input in offset_inputs {
        let (values, errors) = evaluate_call(operation, vec![input]);
        let output = values.as_any().downcast_ref::<BinaryViewArray>().unwrap();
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
        let output = values.as_any().downcast_ref::<StringViewArray>().unwrap();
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
                        novarocks_functions::authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT,
                    )
            }),
            "{name}"
        );
    }
}
