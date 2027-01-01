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
fn contiguous_substrings_and_trimming() {
    for (name, out) in [("trim", "x"), ("ltrim", "x "), ("rtrim", " x")] {
        check(name, &[text(" x ")], text(out));
        check(
            name,
            &[fixed(" x", 2)],
            varchar(if name == "rtrim" { " x" } else { "x" }, 2),
        );
    }
    for name in ["substr", "substring"] {
        check(name, &[text("中ab"), big(-2)], text("ab"));
        check(name, &[text("中ab"), big(1), big(2)], text("中a"));
        check(name, &[fixed("中ab", 3), big(-2)], varchar("ab", 3));
        check(name, &[fixed("中ab", 3), big(1), big(2)], varchar("中a", 3));
        // A VARCHAR slice keeps the virtual spaces of the CHAR argument.
        check(name, &[fixed("中", 4), big(1), big(2)], varchar("中 ", 4));
    }
    check("substr", &[binary(b"abc"), big(-2)], binary(b"bc"));
    check("substr", &[binary(b"abc"), big(1), big(2)], binary(b"ab"));
    check("split_part", &[text("a::b"), text(":"), big(2)], text(""));
}

#[test]
fn trimming_a_character_set() {
    for (name, plain, multibyte) in [
        ("trim", "ab", "好"),
        ("ltrim", "abyx", "好你"),
        ("rtrim", "xyab", "你你好"),
    ] {
        check(name, &[text("xyabyx"), text("yx")], text(plain));
        check(name, &[text("你你好你"), text("你")], text(multibyte));
        check(name, &[text("你你好你"), text("x你")], text(multibyte));
        check(name, &[text(" a "), text("")], text(" a "));
        check(name, &[text(""), text("x")], text(""));
        check(name, &[text("xx"), text("x")], text(""));
        check(
            name,
            &[
                text("xyabyx"),
                column(StringViewArray::from(vec![None::<&str>; 5])),
            ],
            column(StringViewArray::from(vec![None::<&str>; 5])),
        );
    }
    // A CHAR source ends at its last stored character.
    check("trim", &[fixed("xax", 5), text("x")], varchar("a", 5));
    check("rtrim", &[fixed("xax", 5), text("x")], varchar("xa", 5));
    check("ltrim", &[fixed("  a", 4), text("")], varchar("  a", 4));
    // The spaces that pad a CHAR set are members of it.
    check(
        "trim",
        &[varchar("xax ", 4), fixed("x", 2)],
        varchar("a", 4),
    );
    check(
        "trim",
        &[varchar("xax ", 4), fixed("x", 1)],
        varchar("ax ", 4),
    );
    check(
        "rtrim",
        &[fixed("a你 x", 6), fixed("x", 2)],
        varchar("a你", 6),
    );
    check(
        "trim",
        &[
            text("xyabyx"),
            column(StringViewArray::from(vec![
                Some("yx"),
                Some(""),
                Some("x"),
                None,
                Some("y"),
            ])),
        ],
        column(StringViewArray::from(vec![
            Some("ab"),
            Some("xyabyx"),
            Some("yaby"),
            None,
            None,
        ])),
    );
}

#[test]
fn overlay_replaces_a_range_of_code_points() {
    let name = "$overlay";
    check(
        name,
        &[varchar("abc", 3), varchar("x", 1), big(2)],
        varchar("axc", 4),
    );
    for (value, replacement, start, expected) in [
        ("你好吗", "ab", 2, "你ab"),
        ("你好吗", "吗", 1, "吗好吗"),
        ("abc", "", 2, "abc"),
        ("", "x", 1, "x"),
        ("abc", "x", 4, "abcx"),
        ("abc", "x", 9, "abcx"),
        ("abc", "x", i64::MAX, "abcx"),
    ] {
        check(
            name,
            &[text(value), text(replacement), big(start)],
            text(expected),
        );
    }
    for (start, length, expected) in [
        (2, 1, "axc"),
        (2, 0, "axbc"),
        (2, -5, "axbc"),
        (2, i64::MIN, "axbc"),
        (2, i64::MAX, "ax"),
        (1, 2, "xc"),
        (9, 1, "abcx"),
        (i64::MAX, i64::MAX, "abcx"),
        (i64::MAX, i64::MIN, "abcx"),
    ] {
        check(
            name,
            &[text("abc"), text("x"), big(start), big(length)],
            text(expected),
        );
    }
    for start in [0, -1, i64::MIN] {
        let message = format!("OVERLAY start position must be greater than 0, got: {start}");
        invalid(
            name,
            &[text("abc"), text("x"), big(start)],
            text(""),
            &message,
        );
        invalid(
            name,
            &[text("abc"), text("x"), big(start), big(1)],
            text(""),
            &message,
        );
    }
}

#[test]
fn transformed_values() {
    for (name, out) in [("lpad", "xy中"), ("rpad", "中xy")] {
        check(name, &[text("中"), big(3), text("xy")], text(out));
        check(
            name,
            &[binary(b"a"), big(3), binary(b"xy")],
            binary(if name == "lpad" { b"xya" } else { b"axy" }),
        );
    }
    check("lpad", &[fixed("x", 2), big(3), text("_")], text("_x "));
    check("replace", &[text("ababa"), text("ab")], text("a"));
    check(
        "replace",
        &[text("ababa"), text("ab"), text("中")],
        text("中中a"),
    );
    check(
        "translate",
        &[text("abbc"), text("bc"), text("x")],
        text("axx"),
    );
}

#[test]
fn padding_substring_and_split_boundaries() {
    check(
        "substring",
        &[fixed("ab", 5), big(-4), big(3)],
        varchar("b  ", 5),
    );
    check("substr", &[fixed("ab", 5), big(3)], varchar("   ", 5));
    check("substr", &[binary(b"123"), big(i64::MIN)], binary(b""));
    check("rpad", &[text("éa"), big(1), text("a")], text("é"));
    check("lpad", &[text("z"), big(4), text("xy")], text("xyxz"));
    check("split_part", &[text("éa"), text(""), big(1)], text("é"));
    check(
        "split_part",
        &[text("a"), text(":"), big(2)],
        column(StringViewArray::from(vec![None::<&str>; 5])),
    );
    invalid(
        "split_part",
        &[text("a"), text(""), big(0)],
        text(""),
        "Index must be greater than zero",
    );
    invalid(
        "lpad",
        &[text("abcdef"), big(0), text("")],
        text(""),
        "Padding must not be empty",
    );
    invalid(
        "rpad",
        &[binary(b"abc"), big(-1), binary(b"")],
        binary(b""),
        "Target length must be in the range [0..2147483647]",
    );
    check(
        "translate",
        &[text("ééa中"), text("éé中"), text("YZ")],
        text("YYa"),
    );
    check("replace", &[text("aé"), text(""), text("_")], text("_a_é_"));
}

#[test]
fn long_slices_and_transforms_observe_cancellation() {
    let input = " ".repeat(32768);
    for name in ["trim", "rtrim", "ltrim"] {
        cancel_long_call(name, &[text(&input)]);
        cancel_long_call(name, &[text(&input), text(" ")]);
    }
    cancel_long_call("rpad", &[text("z"), big(32768), text("ab")]);
    cancel_long_call("substring", &[text(&input), big(-1)]);
    cancel_long_call("$overlay", &[text(&input), text("x"), big(32768)]);
    cancel_long_call("translate", &[text(&input), text(" "), text("é")]);
    cancel_long_call("split_part", &[text(&input), text(":"), big(1)]);
    cancel_long_call("replace", &[text(&input), text(" "), text("x")]);
}
