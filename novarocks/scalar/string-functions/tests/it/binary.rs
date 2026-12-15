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
