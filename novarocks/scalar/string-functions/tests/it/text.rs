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
fn lengths_and_character_codes() {
    check("length", &[text("á中")], big(3));
    check("length", &[fixed("a", 7)], big(7));
    check("length", &[binary(b"\xffa")], big(2));
    check("chr", &[big(20013)], varchar("中", 1));
    check("codepoint", &[varchar("中", 1)], int(20013));
}

#[test]
fn search_and_normalization() {
    check("strpos", &[text("ébab"), text("b")], big(2));
    check("strpos", &[text("ébab"), text("b"), big(2)], big(4));
    check("normalize", &[text("é"), text("NFC")], text("é"));
}

#[test]
fn case_and_character_width() {
    for (name, out) in [("lower", "a b"), ("upper", "A B"), ("title_case", "A B")] {
        check(name, &[text("A b")], text(out));
        check(name, &[fixed("A b", 3)], fixed(out, 3));
    }
}

#[test]
fn overlap_boundaries_and_codepoint_failures() {
    for (n, position) in [(2, 2), (-2, 1), (3, 0)] {
        check("strpos", &[text("aaa"), text("aa"), big(n)], big(position));
    }
    check("strpos", &[text("aa"), text(""), big(-3)], big(1));
    for n in [0, i64::MIN] {
        invalid(
            "strpos",
            &[text("a"), text("a"), big(n)],
            big(0),
            "'instance' must be a positive or negative number.",
        );
    }
    for n in [-1, 0xd800, 0x110000, 1 << 32] {
        invalid(
            "chr",
            &[big(n)],
            varchar("", 1),
            "Not a valid Unicode code point",
        );
    }
    invalid(
        "codepoint",
        &[varchar("", 1)],
        int(0),
        "Input string must be a single character string",
    );
}

#[test]
fn unicode_normalization_and_case_mapping() {
    for (form, expected) in [
        ("NFC", "éﬃ"),
        ("NFD", "éﬃ"),
        ("NFKC", "éffi"),
        ("NFKD", "éffi"),
    ] {
        check("normalize", &[text("éﬃ"), text(form)], text(expected));
    }
    invalid(
        "normalize",
        &[text("a"), text("nfc")],
        text(""),
        "Normalization form must be one of [NFD, NFC, NFKD, NFKC]",
    );
    check("upper", &[text("ßΣ")], text("ßΣ"));
    check("lower", &[text("ΟΣ")], text("οσ"));
    check("title_case", &[text("a-B\tcd")], text("A-b\tCd"));
}

#[test]
fn long_character_work_can_stop_inside_a_single_selected_row() {
    let input = "Ab中".repeat(8192);
    for name in ["length", "lower", "upper", "title_case"] {
        cancel_long_call(name, &[text(&input)]);
    }
    cancel_long_call("strpos", &[text(&input), text("z")]);
    cancel_long_call("normalize", &[text(&input), text("NFD")]);
}
