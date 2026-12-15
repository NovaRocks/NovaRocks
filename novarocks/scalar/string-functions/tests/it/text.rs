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
