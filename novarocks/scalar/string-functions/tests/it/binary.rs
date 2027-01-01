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
mod vectors;

#[test]
fn encodings_and_utf8() {
    check("to_utf8", &[text("é")], binary("é".as_bytes()));
    check("to_utf8", &[fixed("x", 3)], binary(b"x  "));
    check("from_utf8", &[binary(b"\xff")], text("�"));
    check("from_utf8", &[binary(b"\xff"), text("?")], text("?"));
    check("from_utf8", &[binary(b"\xff"), big(65)], text("A"));
    for (encoding, encoded) in [
        ("hex", "61"),
        ("base32", "ME======"),
        ("base64", "YQ=="),
        ("base64url", "YQ=="),
    ] {
        check(&format!("to_{encoding}"), &[binary(b"a")], text(encoded));
        for input in [text(encoded), binary(encoded.as_bytes())] {
            check(&format!("from_{encoding}"), &[input], binary(b"a"));
        }
    }
}

#[test]
fn network_byte_order() {
    for (name, number, bytes) in [
        ("big_endian_32", int(-2), binary(&(-2i32).to_be_bytes())),
        ("big_endian_64", big(-2), binary(&(-2i64).to_be_bytes())),
        ("ieee754_32", real(1.25), binary(&1.25f32.to_be_bytes())),
        ("ieee754_64", double(1.25), binary(&1.25f64.to_be_bytes())),
    ] {
        check(
            &format!("to_{name}"),
            std::slice::from_ref(&number),
            Column(bytes.0.clone(), bytes.1.clone()),
        );
        check(&format!("from_{name}"), &[bytes], number);
    }
}

#[test]
fn digests_of_empty_input() {
    check("crc32", &[binary(b"")], big(0));
    check(
        "md5",
        &[binary(b"")],
        binary(b"\xd4\x1d\x8c\xd9\x8f\x00\xb2\x04\xe9\x80\x09\x98\xec\xf8\x42\x7e"),
    );
    check(
        "sha1",
        &[binary(b"")],
        binary(b"\xda\x39\xa3\xee\x5e\x6b\x4b\x0d\x32\x55\xbf\xef\x95\x60\x18\x90\xaf\xd8\x07\x09"),
    );
    check("sha256",&[binary(b"")],binary(b"\xe3\xb0\xc4\x42\x98\xfc\x1c\x14\x9a\xfb\xf4\xc8\x99\x6f\xb9\x24\x27\xae\x41\xe4\x64\x9b\x93\x4c\xa4\x95\x99\x1b\x78\x52\xb8\x55"));
    check("sha512",&[binary(b"")],binary(b"\xcf\x83\xe1\x35\x7e\xef\xb8\xbd\xf1\x54\x28\x50\xd6\x6d\x80\x07\xd6\x20\xe4\x05\x0b\x57\x15\xdc\x83\xf4\xa9\x21\xd3\x6c\xe9\xce\x47\xd0\xd1\x3c\x5d\x85\xf2\xb0\xff\x83\x18\xd2\x87\x7e\xec\x2f\x63\xb9\x31\xbd\x47\x41\x7a\x81\xa5\x38\x32\x7a\xf9\x27\xda\x3e"));
    check(
        "hmac_md5",
        &[binary(b""), binary(b"key")],
        binary(b"\x63\x53\x04\x68\xa0\x4e\x38\x64\x59\x85\x5d\xa0\x06\x3b\x65\x96"),
    );
    check(
        "hmac_sha1",
        &[binary(b""), binary(b"key")],
        binary(b"\xf4\x2b\xb0\xee\xb0\x18\xeb\xbd\x45\x97\xae\x72\x13\x71\x1e\xc6\x07\x60\x84\x3f"),
    );
    check("hmac_sha256",&[binary(b""),binary(b"key")],binary(b"\x5d\x5d\x13\x95\x63\xc9\x5b\x59\x67\xb9\xbd\x9a\x8c\x9b\x23\x3a\x9d\xed\xb4\x50\x72\x79\x4c\xd2\x32\xdc\x1b\x74\x83\x26\x07\xd0"));
    check("hmac_sha512",&[binary(b""),binary(b"key")],binary(b"\x84\xfa\x5a\xa0\x27\x9b\xbc\x47\x32\x67\xd0\x5a\x53\xea\x03\x31\x0a\x98\x7c\xec\xc4\xc1\x53\x5f\xf2\x9b\x6d\x76\xb8\xf1\x44\x4a\x72\x8d\xf3\xaa\xdb\x89\xd4\xa9\xa6\x70\x9e\x19\x98\xf3\x73\x56\x6e\x8f\x82\x4a\x8c\xa9\x3b\x18\x21\xf0\xb6\x9b\xc2\xa2\xf6\x5e"));
    check(
        "murmur3",
        &[binary(b"")],
        binary(b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"),
    );
    check(
        "spooky_hash_v2_32",
        &[binary(b"")],
        binary(b"\x6b\xf5\x09\x19"),
    );
    check(
        "spooky_hash_v2_64",
        &[binary(b"")],
        binary(b"\x23\x27\x06\xfc\x6b\xf5\x09\x19"),
    );
    check(
        "xxhash64",
        &[binary(b"")],
        binary(b"\xef\x46\xdb\x37\x51\xd8\xe9\x99"),
    );
}

#[test]
fn replacement_codepoints_follow_the_trino_check_order() {
    let rejects = |bytes: &[u8], code| {
        invalid(
            "from_utf8",
            &[binary(bytes), big(code)],
            text(""),
            "Invalid replacement character",
        );
    };
    // The upper bound applies to the original BIGINT, the surrogate range to
    // its low 32 bits. Both reject every input.
    for code in [
        55296,
        57343,
        1114112,
        4294967295,
        4294967361,
        -4294912000,
        i64::MAX,
    ] {
        for bytes in [b"".as_slice(), b"A", "é".as_bytes(), b"\xff"] {
            rejects(bytes, code);
        }
    }
    // Other unusable low bits only matter when a non-ASCII byte is present.
    for code in [-1, -4293853184] {
        check("from_utf8", &[binary(b""), big(code)], text(""));
        check("from_utf8", &[binary(b"A"), big(code)], text("A"));
        for bytes in ["é".as_bytes(), b"\xff"] {
            rejects(bytes, code);
        }
    }
    for (code, replacement) in [(-4294967231, "A"), (i64::MIN, "\0")] {
        for (bytes, expected) in [
            (b"B".as_slice(), "B"),
            ("é".as_bytes(), "é"),
            (b"\xff".as_slice(), replacement),
        ] {
            check("from_utf8", &[binary(bytes), big(code)], text(expected));
        }
    }
    for code in [0u32, 55295, 57344, 1114111] {
        let replacement = char::from_u32(code).unwrap().to_string();
        check(
            "from_utf8",
            &[binary(b"\xff"), big(i64::from(code))],
            text(&replacement),
        );
        check(
            "from_utf8",
            &[binary("é".as_bytes()), big(i64::from(code))],
            text("é"),
        );
    }
}

#[test]
fn hmac_and_replacement_calls_reuse_the_selected_rows_and_each_argument() {
    use novarocks_functions::{PreparedPureKernel, testkit::CompileRecorder};
    let control = CompileRecorder::new(None);
    for name in [
        "hmac_md5",
        "hmac_sha1",
        "hmac_sha256",
        "hmac_sha512",
        "from_utf8",
    ] {
        let inputs = if name == "from_utf8" {
            [binary(b"A"), big(-1)]
        } else {
            [binary(b"x"), binary(b"")]
        };
        let args = arguments(&inputs);
        let call = CallCase::scalar(name, catalogue(), binding(name), &args);
        let bound = call.bind(&control).unwrap();
        let fresh = call.prepare_fresh(&bound, &control).unwrap();
        let frozen = call
            .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
            .unwrap();
        for prepared in [fresh, frozen] {
            let PreparedPureKernel::Scalar(kernel) = prepared.into_prepared() else {
                panic!("scalar call")
            };
            assert!(kernel.permits_selected_row_reuse());
            assert!(kernel.supports_scalar_broadcast(0) && kernel.supports_scalar_broadcast(1));
        }
        if name != "from_utf8" {
            invalid(name, &inputs, binary(b""), "Empty key");
        }
    }
}

#[test]
fn trailing_hex_error_excludes_the_whole_invalid_prefix_from_output_funding() {
    use novarocks_functions::{
        KernelFailure, ScalarEvaluationInstance, Selection,
        testkit::{CountingAllocator, EvaluationRecorder},
    };
    let large = "41".repeat(1_048_576);
    let invalid = format!("{large}GG");
    let input = column(StringViewArray::from(vec![
        invalid.as_str(),
        "41",
        large.as_str(),
    ]));
    let prepared = prepare("from_hex", std::slice::from_ref(&input));
    let host = Arc::new(CountingAllocator::new(64 * 1024));
    let mut instance =
        ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone())).unwrap();
    let args = [EvaluatedArgument::Column(&input.1)];
    let control = EvaluationRecorder::new(false, None);
    let rows = instance
        .evaluate(Selection::try_sparse(3, &[0, 1]).unwrap(), &args, &control)
        .unwrap();
    assert_eq!(rows.errors().len(), 1);
    assert_eq!(rows.errors()[0].selected_ordinal(), 0);
    assert_eq!(rows.errors()[0].message(), "Invalid hexadecimal input");
    assert_eq!(
        rows.values()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap()
            .value(1),
        b"A"
    );
    let alias = rows.values().clone();
    drop(rows);
    assert!(host.outstanding() > 0);
    drop(alias);
    assert_eq!(host.outstanding(), 0);
    assert!(matches!(
        instance.evaluate(Selection::try_sparse(3, &[2]).unwrap(), &args, &control),
        Err(KernelFailure::ResourceExhausted)
    ));
    assert!(matches!(
        instance.evaluate(Selection::all(3), &args, &control),
        Err(KernelFailure::InstanceFailed)
    ));
    drop(instance);
    assert_eq!(host.outstanding(), 0);
}
#[test]
fn real_hash_operations_stop_inside_long_rows() {
    let input = vec![1; 16384];
    for name in [
        "md5",
        "sha1",
        "sha256",
        "sha512",
        "murmur3",
        "spooky_hash_v2_32",
        "spooky_hash_v2_64",
        "xxhash64",
        "crc32",
    ] {
        cancel_long_call(name, &[binary(&input)]);
    }
    cancel_long_call("hmac_sha256", &[binary(&input), binary(&input)]);
}

#[test]
fn fixed_decoders_charge_only_the_observed_errors_and_release_last_aliases() {
    use novarocks_functions::{
        KernelFailure, ScalarEvaluationInstance, Selection,
        testkit::{CountingAllocator, EvaluationRecorder},
    };
    for (name, width) in [
        ("from_big_endian_32", 4),
        ("from_big_endian_64", 8),
        ("from_ieee754_32", 4),
        ("from_ieee754_64", 8),
    ] {
        let bytes = [0u8; 9];
        let input = column(BinaryViewArray::from(vec![
            &bytes[..width - 1],
            &bytes[..width + 1],
            &bytes[..width],
            &bytes[..width],
        ]));
        let prepared = prepare(name, std::slice::from_ref(&input));
        let args = [EvaluatedArgument::Column(&input.1)];
        let control = EvaluationRecorder::new(false, None);
        let mut previous = 0;
        let mut clean = 0;
        for count in 0..=2 {
            let host = Arc::new(CountingAllocator::new(64 * 1024));
            let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
                prepared.clone(),
                Some(host.clone()),
            )
            .unwrap();
            let positions = [2 - count, 3 - count];
            let rows = instance
                .evaluate(
                    Selection::try_sparse(4, &positions).unwrap(),
                    &args,
                    &control,
                )
                .unwrap();
            assert_eq!(rows.errors().len(), count);
            let reserved = host.reservation_totals().0;
            if count == 0 {
                clean = reserved;
            }
            assert!(reserved > previous);
            previous = reserved;
            let alias = rows.values().clone();
            drop(rows);
            drop(instance);
            assert!(host.outstanding() > 0);
            drop(alias);
            assert_eq!(host.outstanding(), 0);
        }
        let host = Arc::new(CountingAllocator::new(clean));
        let mut denied =
            ScalarEvaluationInstance::instantiate_with_allocator(prepared, Some(host.clone()))
                .unwrap();
        assert!(matches!(
            denied.evaluate(Selection::try_sparse(4, &[0, 1]).unwrap(), &args, &control),
            Err(KernelFailure::ResourceExhausted)
        ));
        assert_eq!(host.outstanding(), 0);
    }
}

#[test]
fn argument_errors_leave_the_same_instance_usable_for_the_next_batch() {
    use novarocks_functions::{ScalarEvaluationInstance, Selection, testkit::EvaluationRecorder};
    for name in [
        "hmac_md5",
        "hmac_sha1",
        "hmac_sha256",
        "hmac_sha512",
        "from_utf8",
    ] {
        let messages = column(BinaryViewArray::from(vec![
            None,
            Some(&b"A"[..]),
            Some(b"B"),
        ]));
        let parameters = if name == "from_utf8" {
            column(Int64Array::from(vec![1114112, 1114112, 65]))
        } else {
            column(BinaryViewArray::from(vec![&b""[..], b"", b"key"]))
        };
        let inputs = [messages, parameters];
        let mut instance =
            ScalarEvaluationInstance::instantiate_with_allocator(prepare(name, &inputs), None)
                .unwrap();
        let args = inputs
            .iter()
            .map(|v| EvaluatedArgument::Column(&v.1))
            .collect::<Vec<_>>();
        let control = EvaluationRecorder::new(false, None);
        let rows = instance
            .evaluate(Selection::all(3), &args, &control)
            .unwrap();
        assert_eq!(rows.errors().len(), 1);
        assert_eq!(rows.errors()[0].selected_ordinal(), 1);
        assert!(rows.values().is_null(0) && rows.values().is_null(1) && rows.values().is_valid(2));
        let good = instance
            .evaluate(Selection::try_sparse(3, &[2]).unwrap(), &args, &control)
            .unwrap();
        assert!(good.errors().is_empty());
        assert_eq!(good.values().to_data(), rows.values().slice(2, 1).to_data());
    }
}
