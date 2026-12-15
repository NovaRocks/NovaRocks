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
