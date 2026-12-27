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
use arrow::array::*;
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_result_render::{
    ArrowTrinoJsonEncoder, BoundedClientRowEncoder, RenderErrorKind as E, RenderTurnStatus,
};
use novarocks_result_types::{
    ClientRenderSchema, ClientRowProfile, ClientRowStreamCursor, NamedRenderField, RenderColumn,
    RenderField, RenderPresentation as P, RenderTimeUnit as U, RenderType as N, RootProfileV1 as V,
};
use novarocks_scalar_types::{CharacterKind, CharacterType};
use std::sync::Arc;

use crate::fixtures::json_value;

fn field(n: N, p: P, nullable: bool) -> RenderField {
    RenderField {
        render_type: n,
        presentation: p,
        nullable,
    }
}
fn input(arrays: Vec<ArrayRef>) -> RecordBatch {
    let fs = arrays
        .iter()
        .enumerate()
        .map(|(i, a)| Field::new(i.to_string(), a.data_type().clone(), true))
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fs)), arrays).unwrap()
}
fn encoder(batch: RecordBatch, fields: Vec<RenderField>) -> ArrowTrinoJsonEncoder {
    let cols = fields
        .into_iter()
        .enumerate()
        .map(|(i, field)| RenderColumn {
            source_ordinal: i as u32,
            source_slot: None,
            name: i.to_string(),
            field,
        })
        .collect();
    ArrowTrinoJsonEncoder::try_new(
        Arc::new(
            ClientRenderSchema::try_new(
                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                    novarocks_result_types::TrinoJsonFacts {
                        parametric_datetime: true,
                        parametric_interval: false,
                        variant: true,
                        variant_binary: false,
                        number: false,
                    },
                ),
                cols,
                batch.num_columns(),
            )
            .unwrap(),
        ),
        batch,
    )
    .unwrap()
}
fn string_encoder(values: Vec<&str>) -> ArrowTrinoJsonEncoder {
    encoder(
        input(vec![Arc::new(StringArray::from(values))]),
        vec![field(N::String, P::TrinoValue, true)],
    )
}
fn encode(mut e: ArrowTrinoJsonEncoder, size: usize) -> (Vec<u8>, Vec<usize>) {
    let mut out = vec![0; size];
    let mut all = Vec::new();
    let mut lengths = Vec::new();
    let mut frontier = ClientRowStreamCursor::new();
    for _ in 0..2_000_000 {
        let t = e.step(&mut out).unwrap();
        assert!(t.emitted_bytes + t.examined_bytes <= V::EMIT_BYTES_PER_TURN);
        assert!(t.visited_cells <= V::CELLS_PER_TURN);
        if t.emitted_bytes != 0 {
            frontier = frontier
                .validate_body(
                    ClientRowProfile::try_new(V::SEGMENT_BYTES, V::ROW_PAYLOAD_BYTES).unwrap(),
                    &out[..t.emitted_bytes],
                )
                .unwrap()
                .after();
            all.extend_from_slice(&out[..t.emitted_bytes]);
            lengths.push(t.emitted_bytes);
        }
        if t.status == RenderTurnStatus::InputComplete {
            frontier.validate_end().unwrap();
            return (all, lengths);
        }
    }
    panic!("cursor did not finish")
}
fn row(payload: &[u8]) -> Vec<u8> {
    let mut out = (payload.len() as u32).to_le_bytes().to_vec();
    out.extend_from_slice(payload);
    out
}

fn single_entry_map(keys: ArrayRef, values: ArrayRef) -> ArrayRef {
    let entries = StructArray::new(
        vec![
            Arc::new(Field::new("keys", keys.data_type().clone(), false)),
            Arc::new(Field::new("values", values.data_type().clone(), true)),
        ]
        .into(),
        vec![keys, values],
        None,
    );
    Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
        entries,
        None,
        false,
    ))
}

#[test]
fn qdigest_preserves_undecoded_bytes_and_nulls_in_scalar_and_nested_results() {
    // CAST(X'00' AS qdigest(T)) is valid until a digest operation reads the payload.
    for ty in [N::QDigestBigint, N::QDigestReal, N::QDigestDouble] {
        let values: ArrayRef = Arc::new(BinaryArray::from(vec![Some([0u8].as_slice()), None]));
        let list = ListArray::new(
            Arc::new(Field::new("item", DataType::Binary, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 2])),
            values.clone(),
            None,
        );
        let digest = field(ty, P::TrinoValue, true);
        let fields = vec![
            digest.clone(),
            field(N::List(Box::new(digest)), P::TrinoValue, true),
        ];
        let batch = input(vec![values, Arc::new(list)]);
        let expected = [row(br#"["AA==",["AA==",null]]"#), row(br#"[null,[]]"#)].concat();
        assert_eq!(encode(encoder(batch, fields), 7).0, expected);
    }
}

#[test]
fn hyperloglog_preserves_binary_bytes_and_nulls_in_scalar_and_nested_results() {
    // Trino 484 approx_set(BIGINT '7'). Presentation does not decode the sketch.
    let sketch = b"\x02\x0c\x01\x00\x81\x29\xe1\x30".as_slice();
    check_binary_sketch(N::HyperLogLog, sketch, "AgwBAIEp4TA=");
}

#[test]
fn tdigest_preserves_public_bytes_and_nulls_in_scalar_and_nested_results() {
    // Trino 484 tdigest_agg(7e0).
    let mut sketch = vec![0];
    for value in [7.0_f64, 7.0, 100.0, 1.0] {
        sketch.extend_from_slice(&value.to_le_bytes());
    }
    sketch.extend_from_slice(&1_i32.to_le_bytes());
    sketch.extend_from_slice(&7.0_f64.to_le_bytes());
    sketch.extend_from_slice(&1.0_f64.to_le_bytes());
    check_binary_sketch(
        N::TDigest,
        &sketch,
        "AAAAAAAAABxAAAAAAAAAHEAAAAAAAABZQAAAAAAAAPA/AQAAAAAAAAAAABxAAAAAAAAA8D8=",
    );
}

#[test]
fn setdigest_preserves_public_bytes_and_nulls_in_scalar_and_nested_results() {
    // Trino 484 make_set_digest(7).
    check_binary_sketch(
        N::SetDigest,
        &[
            0x01, 0x08, 0x00, 0x00, 0x00, 0x02, 0x0b, 0x01, 0x00, 0x81, 0x29, 0xe1, 0x30, 0x00,
            0x20, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0xb2, 0x8f, 0x7f, 0x25, 0x93, 0x29, 0xe1,
            0x30, 0x01, 0x00,
        ],
        "AQgAAAACCwEAgSnhMAAgAAABAAAAso9/JZMp4TABAA==",
    );
}

fn check_binary_sketch(ty: N, sketch: &[u8], base64: &str) {
    let values: ArrayRef = Arc::new(BinaryArray::from(vec![Some(sketch), None]));
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::Binary, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 2])),
        values.clone(),
        None,
    );
    let digest = field(ty, P::TrinoValue, true);
    let fields = vec![
        digest.clone(),
        field(N::Binary, P::TrinoValue, true),
        field(N::List(Box::new(digest)), P::TrinoValue, true),
    ];
    let batch = input(vec![values.clone(), values, Arc::new(list)]);
    let first = format!(r#"["{base64}","{base64}",["{base64}",null]]"#);
    let expected = [row(first.as_bytes()), row(br#"[null,null,[]]"#)].concat();
    assert_eq!(encode(encoder(batch, fields), 7).0, expected);
}

#[test]
fn bounded_varchar_values_write_the_evaluated_text_in_nested_json() {
    let text = format!("-1{}", "0".repeat(63));
    let values: ArrayRef = Arc::new(StringViewArray::from(vec![text.as_str()]));
    let element = Arc::new(Field::new("text", DataType::Utf8View, false));
    let list = Arc::new(ListArray::new(
        element.clone(),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
        values.clone(),
        None,
    ));
    let member = Arc::new(StructArray::new(
        vec![element].into(),
        vec![values.clone()],
        None,
    ));
    let map = single_entry_map(Arc::new(StringArray::from(vec!["k"])), values);
    let varchar = field(
        N::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 64).unwrap()),
        P::TrinoValue,
        false,
    );
    let fields = vec![
        field(N::List(Box::new(varchar.clone())), P::TrinoValue, true),
        field(
            N::Struct(vec![NamedRenderField {
                name: "text".into(),
                field: varchar.clone(),
            }]),
            P::TrinoValue,
            true,
        ),
        field(
            N::Map {
                key: Box::new(field(N::String, P::TrinoValue, false)),
                value: Box::new(RenderField {
                    nullable: true,
                    ..varchar
                }),
            },
            P::TrinoValue,
            true,
        ),
    ];
    let expected = format!(r#"[["{text}"],["{text}"],{{"k":"{text}"}}]"#);
    assert_eq!(
        encode(encoder(input(vec![list, member, map]), fields), 9).0,
        row(expected.as_bytes())
    );
}

#[test]
fn color_preserves_palette_and_rgb_identity_in_rows_lists_and_map_keys() {
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 3])),
        Arc::new(Int32Array::from(vec![Some(-1), Some(0), None])),
        None,
    );
    let map = single_entry_map(
        Arc::new(Int32Array::from(vec![0xff0000])),
        Arc::new(Int64Array::from(vec![1])),
    );
    let batch = input(vec![
        Arc::new(Int32Array::from(vec![-2])),
        Arc::new(Int32Array::from(vec![0xff0000])),
        Arc::new(Int32Array::from(vec![None::<i32>])),
        Arc::new(list),
        map,
        Arc::new(StringArray::from(vec!["\x1b[31mred\x1b[0m"])),
    ]);
    let color = field(N::Color, P::TrinoValue, true);
    let fields = vec![
        color.clone(),
        color.clone(),
        color.clone(),
        field(N::List(Box::new(color)), P::TrinoValue, true),
        field(
            N::Map {
                key: Box::new(field(N::Color, P::TrinoValue, false)),
                value: Box::new(field(N::SignedInteger(64), P::TrinoValue, true)),
            },
            P::TrinoValue,
            true,
        ),
        field(N::String, P::TrinoValue, true),
    ];
    for size in [7, 128] {
        assert_eq!(
            encode(encoder(batch.clone(), fields.clone()), size).0,
            row(br##"["red","#ff0000",null,["black","#000000",null],{"#ff0000":1},"\u001B[31mred\u001B[0m"]"##)
        );
    }
}

#[test]
fn invalid_color_payloads_do_not_render_as_integers() {
    for raw in [-9, 0x100_0000] {
        let mut e = encoder(
            input(vec![Arc::new(Int32Array::from(vec![raw]))]),
            vec![field(N::Color, P::TrinoValue, true)],
        );
        assert_eq!(e.step(&mut [0; 128]).unwrap_err().kind, E::InvalidValue);
    }
}

#[test]
fn bounded_varchar_map_keys_check_direct_and_nested_width() {
    let text = format!("-1{}", "0".repeat(63));
    let keys: ArrayRef = Arc::new(StringViewArray::from(vec![text.as_str()]));
    let member: ArrayRef = Arc::new(StructArray::new(
        vec![Arc::new(Field::new("text", DataType::Utf8View, false))].into(),
        vec![keys.clone()],
        None,
    ));
    let varchar = field(
        N::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 64).unwrap()),
        P::TrinoValue,
        false,
    );
    let composite = field(
        N::Struct(vec![NamedRenderField {
            name: "text".into(),
            field: varchar.clone(),
        }]),
        P::TrinoValue,
        false,
    );
    for (keys, key) in [(keys, varchar), (member, composite)] {
        let map = single_entry_map(keys, Arc::new(Int32Array::from(vec![1])));
        let map_field = field(
            N::Map {
                key: Box::new(key),
                value: Box::new(field(N::SignedInteger(32), P::TrinoValue, true)),
            },
            P::TrinoValue,
            true,
        );
        let error = encoder(input(vec![map]), vec![map_field])
            .step(&mut [0; 128])
            .unwrap_err();
        assert_eq!(error.kind, E::InvalidValue);
    }
}

#[test]
fn bounded_character_json_preserves_char_padding_and_varchar_streaming() {
    let character = field(
        N::BoundedCharacter(CharacterType::new(CharacterKind::Char, 2).unwrap()),
        P::TrinoValue,
        true,
    );
    let short = input(vec![Arc::new(StringViewArray::from(vec!["é"]))]);
    assert_eq!(
        encode(encoder(short, vec![character.clone()]), 5).0,
        row("[\"é \"]".as_bytes())
    );
    let long = input(vec![Arc::new(StringViewArray::from(vec!["é中a"]))]);
    let error = encoder(long, vec![character])
        .step(&mut [0; 128])
        .unwrap_err();
    assert_eq!(error.kind, E::InvalidValue);

    let text = format!("é\"\\\n{}", "x".repeat(V::SEGMENT_BYTES));
    let escaped = format!(r#"["é\"\\\n{}"]"#, "x".repeat(V::SEGMENT_BYTES));
    let varchar = field(
        N::BoundedCharacter(CharacterType::new(CharacterKind::Varchar, 64).unwrap()),
        P::TrinoValue,
        true,
    );
    let batch = input(vec![Arc::new(StringViewArray::from(vec![text.as_str()]))]);
    let (actual, turns) = encode(encoder(batch, vec![varchar]), 127);
    assert!(turns.len() > 1);
    assert_eq!(actual, row(escaped.as_bytes()));
}

#[test]
fn small_threshold_keeps_exact_json_payload_boundaries() {
    for total in [
        V::SMALL_ROW_BYTES - 1,
        V::SMALL_ROW_BYTES,
        V::SMALL_ROW_BYTES + 1,
    ] {
        let value = "x".repeat(total - 4);
        let expected = row(format!("[\"{value}\"]").as_bytes());
        let (actual, lengths) = encode(string_encoder(vec![&value]), 1 << 20);
        assert_eq!(actual, expected);
        assert!(lengths.iter().all(|n| *n > 4));
    }
}
#[test]
fn prefix_quantum_and_short_continuation() {
    let value = "x".repeat(65534);
    for size in [5, 6, 7, 255, 256, 257, 65535, 65536, 65537, 1 << 20] {
        assert_eq!(
            encode(string_encoder(vec![&value, "", &value]), size).0,
            [
                row(format!("[\"{value}\"]").as_bytes()),
                row(b"[\"\"]"),
                row(format!("[\"{value}\"]").as_bytes())
            ]
            .concat()
        );
    }
    for size in 0..5 {
        let mut e = string_encoder(vec!["x"]);
        let t = e.step(&mut vec![0; size]).unwrap();
        assert_eq!(t.emitted_bytes, 0);
        assert_eq!(t.status, RenderTurnStatus::NeedsOutput);
    }
    let mut e = string_encoder(vec![&value]);
    let mut out = vec![0; 5];
    loop {
        let t = e.step(&mut out).unwrap();
        if t.emitted_bytes != 0 {
            assert_eq!(t.emitted_bytes, 5);
            assert_eq!(
                &out,
                &[((value.len() + 4) as u32).to_le_bytes().as_slice(), b"["].concat()
            );
            break;
        }
    }
    let t = e.step(&mut [0]).unwrap();
    assert_eq!(t.emitted_bytes, 1);
}
#[test]
fn map_insertion_order_empty_map_and_null_value() {
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["z", "a"]));
    let vals: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
    let entries = StructArray::new(
        vec![
            Arc::new(Field::new("keys", DataType::Utf8, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        ]
        .into(),
        vec![keys, vals],
        None,
    );
    let entry = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    let map = MapArray::new(
        entry,
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 2])),
        entries,
        None,
        false,
    );
    let f = field(
        N::Map {
            key: Box::new(field(N::String, P::TrinoValue, false)),
            value: Box::new(field(N::SignedInteger(32), P::TrinoValue, true)),
        },
        P::TrinoValue,
        true,
    );
    assert_eq!(
        encode(encoder(input(vec![Arc::new(map)]), vec![f]), 65536).0,
        [row(br#"[{"z":1,"a":null}]"#), row(b"[{}]")].concat()
    );
}
#[test]
fn repeated_occurrences_and_dictionary() {
    let d = DictionaryArray::<Int32Type>::from_iter(vec![Some("alpha"), None, Some("alpha")]);
    let batch = input(vec![Arc::new(d)]);
    let f = field(N::String, P::TrinoValue, true);
    let cols = vec![
        RenderColumn {
            source_ordinal: 0,
            source_slot: None,
            name: "second".into(),
            field: f.clone(),
        },
        RenderColumn {
            source_ordinal: 0,
            source_slot: None,
            name: "first".into(),
            field: f,
        },
    ];
    let schema = Arc::new(
        ClientRenderSchema::try_new(
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: false,
                    number: false,
                },
            ),
            cols,
            1,
        )
        .unwrap(),
    );
    let e = ArrowTrinoJsonEncoder::try_new(schema, batch).unwrap();
    let expected = [
        row(br#"["alpha","alpha"]"#),
        row(b"[null,null]"),
        row(br#"["alpha","alpha"]"#),
    ]
    .concat();
    assert_eq!(encode(e, 65536).0, expected);
}
#[test]
fn unsupported_and_cancel() {
    let mut e = encoder(
        input(vec![Arc::new(Time64MicrosecondArray::from(vec![-1]))]),
        vec![field(
            N::Time {
                unit: U::Microsecond,
            },
            P::TrinoValue,
            true,
        )],
    );
    assert_eq!(e.step(&mut [0; 100]).unwrap_err().kind, E::InvalidValue);
    for json in [
        b"".as_slice(),
        b"\x01\x20", // Expired document version.
        b"\x02\x20\x20",
        b"\x02\x44\x02a",
        b"\x02\x44\x01\xff",
        b"\x02\x60\x02\x01\x00",
    ] {
        let mut e = encoder(
            input(vec![Arc::new(LargeBinaryArray::from(vec![json]))]),
            vec![field(N::Json, P::TrinoValue, true)],
        );
        let cause = e.step(&mut [0; 100]).unwrap_err();
        assert_eq!(cause.kind, E::InvalidJson, "{json:?}");
        use novarocks_failure_types::{FailureClass, FailureProjection};
        assert_eq!(cause.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(cause.failure_fact().reason().code(), 110);
    }
    let value = "x".repeat(1000000);
    let mut e = string_encoder(vec![&value]);
    let t = e.step(&mut [0; 100]).unwrap();
    assert_eq!(t.emitted_bytes, 0);
    assert!(t.examined_bytes <= 65536);
    e.cancel();
    assert_eq!(e.step(&mut [0; 100]).unwrap_err().kind, E::Cancelled);
}
fn variant(data: Vec<u8>) -> ArrowTrinoJsonEncoder {
    let a = LargeBinaryArray::from(vec![data.as_slice()]);
    encoder(
        input(vec![Arc::new(a)]),
        vec![field(N::Variant, P::TrinoValue, true)],
    )
}
fn serialized(meta: &[u8], value: &[u8]) -> Vec<u8> {
    let mut b = ((meta.len() + value.len()) as u32).to_le_bytes().to_vec();
    b.extend_from_slice(meta);
    b.extend_from_slice(value);
    b
}
#[test]
fn malformed_variant_payloads_keep_the_original_typed_data_cause() {
    for value in [
        vec![18 << 2],
        vec![19 << 2],
        vec![7 << 2, 0],
        vec![2, 1, 0, 2, 1, 0],
    ] {
        let mut e = variant(serialized(&[1, 0, 0], &value));
        let cause = e.step(&mut [0; 1000]).unwrap_err();
        assert_eq!(cause.kind, E::InvalidVariant);
        use novarocks_failure_types::{FailureClass, FailureProjection};
        assert_eq!(cause.failure_fact().class(), FailureClass::Data);
        assert_eq!(cause.failure_fact().reason().code(), 111);
    }
}

#[test]
fn variant_dates_keep_proleptic_calendar_values() {
    let mut v = vec![11 << 2];
    v.extend_from_slice(&(-719223i32).to_le_bytes());
    assert_eq!(
        encode(variant(serialized(&[1, 0, 0], &v)), 65536).0,
        row(br#"["0000-11-01"]"#)
    );
    let mut v = vec![11 << 2];
    v.extend_from_slice(&(-719560i32).to_le_bytes());
    assert_eq!(
        encode(variant(serialized(&[1, 0, 0], &v)), 65536).0,
        row(br#"["-0001-11-30"]"#)
    );
}
#[test]
fn json_more_than_turn_cell_limit_keeps_exact_state() {
    let value = format!(
        "{{\"a\":[{}],\"b\":{{\"c\":true}}}}",
        vec!["0"; 4096].join(",")
    );
    let json_value_bytes = json_value(&value);
    assert_eq!(
        encode(
            encoder(
                input(vec![Arc::new(LargeBinaryArray::from(vec![
                    json_value_bytes.as_slice()
                ]))]),
                vec![field(N::Json, P::TrinoValue, true)]
            ),
            65536
        )
        .0,
        row(format!("[\"{}\"]", value.replace('\\', "\\\\").replace('"', "\\\"")).as_bytes())
    );
}
fn wrap_list(array: ArrayRef, render: RenderField) -> (ArrayRef, RenderField) {
    let child = Arc::new(Field::new(
        "item",
        array.data_type().clone(),
        render.nullable,
    ));
    let out = ListArray::new(
        child,
        OffsetBuffer::new(ScalarBuffer::from(vec![0, array.len() as i32])),
        array,
        None,
    );
    (
        Arc::new(out),
        field(N::List(Box::new(render)), P::TrinoValue, true),
    )
}
fn variant_arrays(mut inner: Vec<u8>, n: usize) -> Vec<u8> {
    for _ in 0..n {
        let w = if inner.len() < 256 { 1 } else { 2 };
        let mut out = vec![3 | (((w - 1) as u8) << 2), 1];
        out.extend(std::iter::repeat_n(0, w));
        out.extend_from_slice(&(inner.len() as u32).to_le_bytes()[..w]);
        out.extend(inner);
        inner = out;
    }
    inner
}
fn run_error(e: &mut ArrowTrinoJsonEncoder) -> E {
    let mut output = vec![0; 65536];
    for _ in 0..200000 {
        match e.step(&mut output) {
            Err(e) => return e.kind,
            Ok(t) => {
                assert!(t.emitted_bytes + t.examined_bytes <= 65536);
                assert!(t.visited_cells <= 1024);
                assert_ne!(t.status, RenderTurnStatus::InputComplete, "expected error");
            }
        }
    }
    panic!("expected finite rejection")
}
#[test]
fn and_dynamic_depth_boundaries() {
    let base = Arc::new(Int32Array::from(vec![0])) as ArrayRef;
    let mut pair = (base, field(N::SignedInteger(32), P::TrinoValue, true));
    for _ in 0..63 {
        pair = wrap_list(pair.0, pair.1);
    }
    let expected = format!("{}0{}", "[".repeat(63), "]".repeat(63));
    assert_eq!(
        encode(
            encoder(input(vec![pair.0.clone()]), vec![pair.1.clone()]),
            65536
        )
        .0,
        row(format!("[{expected}]").as_bytes())
    );
    let pair = wrap_list(pair.0, pair.1);
    assert!(
        ClientRenderSchema::try_new(
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                }
            ),
            vec![RenderColumn {
                source_ordinal: 0,
                source_slot: None,
                name: "x".into(),
                field: pair.1
            }],
            1
        )
        .is_err()
    );
    for (n, ok) in [(63, true), (64, false)] {
        let value = variant_arrays(vec![3, 0, 0], n);
        let mut e = variant(serialized(&[1, 0, 0], &value));
        if ok {
            encode(e, 65536);
        } else {
            assert_eq!(run_error(&mut e), E::DepthLimit);
        }
    }
    for (n, ok) in [(62, true), (63, false)] {
        let value = serialized(&[1, 0, 0], &variant_arrays(vec![3, 0, 0], n));
        let pair = wrap_list(
            Arc::new(LargeBinaryArray::from(vec![value.as_slice()])),
            field(N::Variant, P::TrinoValue, true),
        );
        let mut e = encoder(input(vec![pair.0]), vec![pair.1]);
        if ok {
            encode(e, 65536);
        } else {
            assert_eq!(run_error(&mut e), E::DepthLimit);
        }
    }
}

#[test]
fn json_value_depth_is_independent_from_sql_container_depth() {
    let text = format!("{}null{}", "[".repeat(1024), "]".repeat(1024));
    let json_value_bytes = json_value(&text);
    let array = || Arc::new(LargeBinaryArray::from(vec![json_value_bytes.as_slice()])) as ArrayRef;
    let render = field(N::Json, P::TrinoValue, true);
    let direct = encoder(input(vec![array()]), vec![render.clone()]);
    assert_eq!(encode(direct, 7).0, row(format!("[\"{text}\"]").as_bytes()));
    let (array, nested_render) = wrap_list(array(), render);
    let nested = encoder(input(vec![array]), vec![nested_render]);
    assert_eq!(
        encode(nested, 7).0,
        row(format!("[[\"{text}\"]]").as_bytes())
    );
}
#[test]
fn row_limit_exact_and_plus_one() {
    for (extra, ok) in [(0, true), (1, false)] {
        let text = "x".repeat(V::ROW_PAYLOAD_BYTES as usize - 4 + extra);
        let mut e = string_encoder(vec![&text]);
        if !ok {
            assert_eq!(run_error(&mut e), E::RowTooLarge);
            continue;
        }
        let mut output = vec![0; 65536];
        let mut frontier = ClientRowStreamCursor::new();
        let mut total = 0;
        loop {
            let t = e.step(&mut output).unwrap();
            assert!(t.examined_bytes + t.emitted_bytes <= 65536);
            if t.emitted_bytes != 0 {
                frontier = frontier
                    .validate_body(
                        ClientRowProfile::try_new(1 << 20, V::ROW_PAYLOAD_BYTES).unwrap(),
                        &output[..t.emitted_bytes],
                    )
                    .unwrap()
                    .after();
                total += t.emitted_bytes;
            }
            if t.status == RenderTurnStatus::InputComplete {
                break;
            }
        }
        assert_eq!(total, 4 + V::ROW_PAYLOAD_BYTES as usize);
        assert_eq!(frontier.completed_rows(), 1);
        frontier.validate_end().unwrap();
    }
}
#[test]
fn elements_reset_between_passes_and_sum_occurrences() {
    for (n, ok) in [
        (V::MAX_ELEMENTS_PER_ROW - 1, true),
        (V::MAX_ELEMENTS_PER_ROW, false),
    ] {
        let array = Arc::new(Int8Array::from(vec![0; n])) as ArrayRef;
        let pair = wrap_list(array, field(N::SignedInteger(8), P::TrinoValue, true));
        let mut e = encoder(input(vec![pair.0]), vec![pair.1]);
        if ok {
            let mut out = vec![0; 65536];
            let mut rows = 0;
            loop {
                let t = e.step(&mut out).unwrap();
                assert!(t.examined_bytes + t.emitted_bytes <= 65536);
                assert!(t.visited_cells <= 1024);
                rows += t.completed_rows;
                if t.status == RenderTurnStatus::InputComplete {
                    break;
                }
            }
            assert_eq!(rows, 1);
        } else {
            assert_eq!(run_error(&mut e), E::ElementLimit);
        }
    }
    let array = Arc::new(Int8Array::from(vec![0; V::MAX_ELEMENTS_PER_ROW / 2])) as ArrayRef;
    let pair = wrap_list(array, field(N::SignedInteger(8), P::TrinoValue, true));
    let batch = input(vec![pair.0]);
    let cols = (0..2)
        .map(|i| RenderColumn {
            source_ordinal: 0,
            source_slot: None,
            name: i.to_string(),
            field: pair.1.clone(),
        })
        .collect();
    let mut e = ArrowTrinoJsonEncoder::try_new(
        Arc::new(
            ClientRenderSchema::try_new(
                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                    novarocks_result_types::TrinoJsonFacts {
                        parametric_datetime: true,
                        parametric_interval: false,
                        variant: true,
                        variant_binary: false,
                        number: false,
                    },
                ),
                cols,
                1,
            )
            .unwrap(),
        ),
        batch,
    )
    .unwrap();
    assert_eq!(run_error(&mut e), E::ElementLimit);
}
#[test]
fn wide_columns_and_many_small_rows() {
    let count = 4096;
    let batch = input(vec![Arc::new(Int8Array::from(vec![7]))]);
    let cols = (0..count)
        .map(|i| RenderColumn {
            source_ordinal: 0,
            source_slot: None,
            name: i.to_string(),
            field: field(N::SignedInteger(8), P::TrinoValue, true),
        })
        .collect();
    let e = ArrowTrinoJsonEncoder::try_new(
        Arc::new(
            ClientRenderSchema::try_new(
                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                    novarocks_result_types::TrinoJsonFacts {
                        parametric_datetime: true,
                        parametric_interval: false,
                        variant: true,
                        variant_binary: false,
                        number: false,
                    },
                ),
                cols,
                1,
            )
            .unwrap(),
        ),
        batch,
    )
    .unwrap();
    assert_eq!(
        encode(e, 65536).0,
        row(format!("[{}]", vec!["7"; count].join(",")).as_bytes())
    );
    let values = vec!["x"; 1000];
    let (actual, segments) = encode(string_encoder(values), 1 << 20);
    assert_eq!(actual, row(br#"["x"]"#).repeat(1000));
    // The sole JSON protocol has its own quoting/traversal work. Preserve
    // batching under the fixed per-turn quantum rather than the retired
    // format's incidental number of segments.
    assert!(
        segments.len() < 1000,
        "small rows must make batched progress"
    );
}
#[test]
fn timestamp_signed_units_and_gregorian_years() {
    let tests: [(ArrayRef, RenderField, &str); 4] = [
        (
            Arc::new(TimestampMillisecondArray::from(vec![-1])),
            field(
                N::Timestamp {
                    unit: U::Millisecond,
                    timezone: None,
                },
                P::TrinoValue,
                true,
            ),
            "[\"1969-12-31 23:59:59.999\"]",
        ),
        (
            Arc::new(TimestampNanosecondArray::from(vec![-1])),
            field(
                N::Timestamp {
                    unit: U::Nanosecond,
                    timezone: None,
                },
                P::TrinoValue,
                true,
            ),
            "[\"1969-12-31 23:59:59.999999999\"]",
        ),
        (
            Arc::new(Date32Array::from(vec![-719561])),
            field(N::Date, P::TrinoValue, true),
            "[\"-0001-11-29\"]",
        ),
        (
            Arc::new(TimestampSecondArray::from(vec![253402300800])),
            field(
                N::Timestamp {
                    unit: U::Second,
                    timezone: None,
                },
                P::TrinoValue,
                true,
            ),
            "[\"+10000-01-01 00:00:00\"]",
        ),
    ];
    for (a, f, expected) in tests {
        let pair = wrap_list(a, f);
        assert_eq!(
            encode(encoder(input(vec![pair.0]), vec![pair.1]), 65536).0,
            row(format!("[{expected}]").as_bytes())
        );
    }
    assert_eq!(
        encode(
            encoder(
                input(vec![Arc::new(Date32Array::from(vec![-719223]))]),
                vec![field(N::Date, P::TrinoValue, true)]
            ),
            65536
        )
        .0,
        row(br#"["0000-11-01"]"#)
    );
}
#[test]
fn trino_row_uses_declared_struct_json_children() {
    let value = json_value(r#"{"a":1,"a":2}"#);
    let array = StructArray::new(
        vec![Arc::new(Field::new("payload", DataType::LargeBinary, true))].into(),
        vec![Arc::new(LargeBinaryArray::from(vec![
            Some(value.as_slice()),
            None,
            Some(b"\x02\x20".as_slice()),
        ])) as ArrayRef],
        None,
    );
    let declared = field(
        N::Struct(vec![NamedRenderField {
            name: "payload".into(),
            field: field(N::Json, P::TrinoValue, true),
        }]),
        P::TrinoValue,
        true,
    );
    assert_eq!(
        encode(encoder(input(vec![Arc::new(array)]), vec![declared]), 1024).0,
        [
            row(br#"[["{\"a\":1,\"a\":2}"]]"#),
            row(b"[[null]]"),
            row(br#"[["null"]]"#),
        ]
        .concat(),
    );
}
