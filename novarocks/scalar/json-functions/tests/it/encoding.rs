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
use JsonEncoding::*;
use arrow_array::{BinaryArray, BinaryViewArray};

fn encoded(text: &str, encoding: JsonEncoding) -> Vec<u8> {
    match encoding {
        Utf8 => text.as_bytes().to_owned(),
        Utf16 => text.encode_utf16().flat_map(u16::to_le_bytes).collect(),
        Utf32 => text
            .chars()
            .flat_map(|ch| u32::from(ch).to_le_bytes())
            .collect(),
    }
}

#[test]
fn byte_readers_and_writers_replay_actual_layouts_and_all_encodings() {
    let text = r#""long binary input 雪🌕""#;
    for encoding in [Utf8, Utf16, Utf32] {
        let bytes = encoded(text, encoding);
        let bad = encoded("oops", encoding);
        let values = vec![Some(bytes.as_slice()), Some(bad.as_slice()), None];
        let inputs: [ArrayRef; 2] = [
            Arc::new(BinaryArray::from(values.clone())),
            Arc::new(BinaryViewArray::from(values)),
        ];
        for input in inputs {
            for null_on_error in [false, true] {
                let op = JsonFunction::ReadBinary {
                    encoding,
                    null_on_error,
                };
                let (result, errors) = unary(op, ty(input.data_type().clone()), &input);
                assert_eq!(texts(&result), [Some(text.to_owned()), None, None]);
                assert_eq!(errors.len(), usize::from(!null_on_error));
                if !null_on_error {
                    assert_eq!(
                        errors[0].reason(),
                        DataFailureReason::Domain(kernel_reason::JSON_INPUT_CONVERSION_ERROR)
                    );
                    assert_eq!(errors[0].selected_ordinal(), 1);
                }
                rejects(op, &[ty(DataType::LargeBinary)]);
                rejects(op, &[json(true)]);
                let _ = prepared(op, &[FunctionValueType::new(DataType::Binary, false)], None);
            }
        }
        let input = parse(vec![Some(text), None]);
        let args = [EvaluatedArgument::Column(&input)];
        for target in [
            None,
            Some(ty(DataType::Binary)),
            Some(ty(DataType::BinaryView)),
        ] {
            let kernel = prepared(
                JsonFunction::SerializeBinary(encoding),
                &[json(true)],
                target.as_ref(),
            );
            let (output, errors) = evaluate(kernel, Selection::all(2), &args);
            assert!(errors.is_empty());
            assert!(output.is_null(1));
            let actual = if let Some(view) = output.as_any().downcast_ref::<BinaryViewArray>() {
                view.value(0)
            } else {
                output
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap()
                    .value(0)
            };
            assert_eq!(actual, bytes.as_slice());
        }
    }
}

/// Required inputs need a value in every row that succeeds.
#[test]
fn required_inputs_deliver_required_documents_text_and_bytes() {
    let documents = [r#"{"a":[1,null]}"#, "null"];
    let text = FunctionValueType::new(DataType::Utf8, false);
    let written: ArrayRef = Arc::new(StringArray::from(vec![documents[0], "{]", documents[1]]));
    let parsed = parse(documents.map(Some).to_vec());
    for op in [
        JsonFunction::Parse,
        JsonFunction::ReadText {
            null_on_error: false,
        },
    ] {
        let (result, errors) = unary(op, text.clone(), &written);
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].selected_ordinal(), 1);
        assert_eq!(result.null_count(), 1);
    }
    let (result, errors) = unary(JsonFunction::Format, json(false), &parsed);
    assert!(errors.is_empty());
    assert_eq!(result.null_count(), 0);
    for encoding in [Utf8, Utf16, Utf32] {
        let (bytes, errors) = unary(
            JsonFunction::SerializeBinary(encoding),
            json(false),
            &parsed,
        );
        assert!(errors.is_empty());
        assert_eq!(bytes.null_count(), 0);
        let read = JsonFunction::ReadBinary {
            encoding,
            null_on_error: false,
        };
        let (result, errors) = unary(
            read,
            FunctionValueType::new(bytes.data_type().clone(), false),
            &bytes,
        );
        assert!(errors.is_empty());
        assert_eq!(result.to_data(), parsed.to_data());
    }
}

#[test]
fn malformed_utf8_is_replaced_before_checking_the_json_grammar() {
    let raw: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some([b'"', 0xff, b'"'].as_slice()),
        Some(b"oops".as_slice()),
        None,
    ]));
    for null_on_error in [false, true] {
        let (output, errors) = unary(
            JsonFunction::ReadBinary {
                encoding: Utf8,
                null_on_error,
            },
            ty(DataType::Binary),
            &raw,
        );
        assert_eq!(texts(&output), [Some(r#""�""#.into()), None, None]);
        assert_eq!(errors.len(), usize::from(!null_on_error));
    }
}

#[test]
fn text_view_and_offset_targets_preserve_input_error_boundaries() {
    let text = r#"{"text":"long unicode 你好"}"#;
    let input: ArrayRef = Arc::new(StringViewArray::from(vec![Some(text), Some("{]"), None]));
    for op in [
        JsonFunction::Parse,
        JsonFunction::ReadText {
            null_on_error: false,
        },
        JsonFunction::ReadText {
            null_on_error: true,
        },
    ] {
        let (documents, errors) = unary(op, ty(DataType::Utf8View), &input);
        assert_eq!(errors.len(), usize::from(!op.null_on_error()));
        if !op.null_on_error() {
            let reason = if op == JsonFunction::Parse {
                kernel_reason::INVALID_FUNCTION_ARGUMENT
            } else {
                kernel_reason::JSON_INPUT_CONVERSION_ERROR
            };
            assert_eq!(errors[0].selected_ordinal(), 1);
            assert_eq!(errors[0].reason(), DataFailureReason::Domain(reason));
        }
        let _ = prepared(op, &[FunctionValueType::new(DataType::Utf8, false)], None);
        for target in [None, Some(ty(DataType::Utf8)), Some(ty(DataType::Utf8View))] {
            let kernel = prepared(JsonFunction::Format, &[json(true)], target.as_ref());
            let (rendered, errors) = evaluate(
                kernel,
                Selection::all(3),
                &[EvaluatedArgument::Column(&documents)],
            );
            assert!(errors.is_empty());
            assert_eq!(rendered.null_count(), 2);
            let actual = if let Some(view) = rendered.as_any().downcast_ref::<StringViewArray>() {
                view.value(0)
            } else {
                rendered
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0)
            };
            assert_eq!(actual, text);
        }
    }
    rejects(JsonFunction::Format, &[ty(DataType::LargeBinary)]);
}

#[test]
fn unknown_is_accepted_without_substituting_a_document_or_byte_layout() {
    let value: ArrayRef = Arc::new(NullArray::new(2));
    for &(op, _) in novarocks_functions::json_sql::FUNCTIONS {
        if !op.constructs() {
            let (result, errors) = unary(op, ty(DataType::Null), &value);
            assert!(errors.is_empty());
            assert_eq!(result.null_count(), 2);
        }
    }
}
