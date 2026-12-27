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
        check(name, &[fixed("A b", 8)], fixed(out, 8));
        check(name, &[fixed("", 8)], fixed("", 8));
        check(name, &[fixed("A b\t", 6)], fixed(&format!("{out}\t"), 6));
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

#[test]
fn affixes_match_exact_text_with_independent_widths() {
    check(
        "starts_with",
        &[varchar("中文abc", 5), varchar("中", 1)],
        boolean(true),
    );
    check(
        "ends_with",
        &[varchar("中文abc", 5), varchar("abc", 3)],
        boolean(true),
    );
    for name in ["starts_with", "ends_with"] {
        check(name, &[text(""), text("")], boolean(true));
        check(name, &[text("abc"), text("")], boolean(true));
        check(name, &[text("中"), text("中文")], boolean(false));
        check(name, &[text("A"), text("a")], boolean(false));
        check(name, &[text("é"), text("é")], boolean(false));
    }
}

#[test]
fn distances_use_code_points_and_the_trino_inner_loop_bound() {
    check("hamming_distance", &[text("猫a𐐀"), text("猫b中")], big(2));
    check("hamming_distance", &[text(""), text("")], big(0));
    invalid(
        "hamming_distance",
        &[text("é"), text("é")],
        big(0),
        "The input strings to hamming_distance function must have the same length",
    );
    let edit = "levenshtein_distance";
    for (a, b, d) in [
        ("kitten", "sitting", 3),
        ("猫a", "", 2),
        ("𐐀", "𐐀猫", 1),
        ("é", "é", 2),
    ] {
        check(edit, &[text(a), text(b)], big(d));
        check(edit, &[text(b), text(a)], big(d));
    }
    invalid(
        edit,
        &[text(&"a".repeat(102)), text(&"a".repeat(9901))],
        big(0),
        "The combined inputs for Levenshtein distance are too large",
    );
    cancel_long_call(edit, &[text(&"a".repeat(600)), text(&"b".repeat(500))]);
}

#[test]
fn luhn_requires_ascii_digits_and_doubles_from_the_right() {
    for (s, valid) in [
        ("", false),
        ("0", true),
        ("18", true),
        ("79927398713", true),
        ("79927398714", false),
    ] {
        check("luhn_check", &[text(s)], boolean(valid));
    }
    for s in ["０", " 0", "12a"] {
        invalid(
            "luhn_check",
            &[text(s)],
            boolean(false),
            "Input contains non-digit character",
        );
    }
}

#[test]
fn soundex_filters_before_expansion_and_stops_at_four() {
    for (s, code) in [
        ("Robert", "R163"),
        ("Robert猫", "R163"),
        ("ß", "S000"),
        ("𐐀", ""),
        ("!", ""),
        ("Ashcraft", "A261"),
        ("BWB", "B000"),
        ("BAB", "B100"),
        ("B́B", "B000"),
        ("ﬃ", "F000"),
    ] {
        check("soundex", &[text(s)], varchar(code, 4));
    }
    invalid(
        "soundex",
        &[text("猫")],
        varchar("", 4),
        "The character is not mapped: 猫 (index=29418)",
    );
}

#[test]
fn edit_distance_scratch_refusal_stops_the_call_and_releases_memory() {
    use novarocks_functions::{
        KernelFailure, ScalarEvaluationInstance, Selection,
        testkit::{CountingAllocator, EvaluationRecorder},
    };
    let long = "猫".repeat(2000);
    let short = "猫".repeat(501);
    let inputs = [
        column(StringViewArray::from(vec!["a", &long])),
        column(StringViewArray::from(vec!["b", &short])),
    ];
    let args = inputs.each_ref().map(|v| EvaluatedArgument::Column(&v.1));
    let kernel = prepare("levenshtein_distance", &inputs);
    // Run the million-step boundary once, without replaying every control event.
    for budget in [usize::MAX, 4096] {
        let host = Arc::new(CountingAllocator::new(budget));
        let mut instance = ScalarEvaluationInstance::instantiate_with_allocator(
            kernel.clone(),
            Some(host.clone()),
        )
        .unwrap();
        let control = EvaluationRecorder::new(false, None);
        let run = |instance: &mut ScalarEvaluationInstance, row| {
            let rows = [row];
            instance
                .evaluate(Selection::try_sparse(2, &rows).unwrap(), &args, &control)
                .map(|out| {
                    assert!(out.errors().is_empty());
                    out.values()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0)
                })
        };
        assert_eq!(run(&mut instance, 0).unwrap(), 1);
        if budget == usize::MAX {
            assert_eq!(run(&mut instance, 1).unwrap(), 1499);
        } else {
            assert!(matches!(
                run(&mut instance, 1),
                Err(KernelFailure::ResourceExhausted)
            ));
        }
        drop(instance);
        assert_eq!(host.outstanding(), 0);
    }
}
