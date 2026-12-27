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
    }
    cancel_long_call("rpad", &[text("z"), big(32768), text("ab")]);
    cancel_long_call("substring", &[text(&input), big(-1)]);
    cancel_long_call("translate", &[text(&input), text(" "), text("é")]);
    cancel_long_call("split_part", &[text(&input), text(":"), big(1)]);
    cancel_long_call("replace", &[text(&input), text(" "), text("x")]);
}
