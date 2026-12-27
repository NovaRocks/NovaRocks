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

use crate::check;

#[test]
fn matches_the_whole_input_across_branches_and_quantifiers() {
    check(&[
        ("", &[""], &["a"]),
        ("abc", &["abc"], &["abcd", "xabc", "abc\n", "ABC"]),
        ("a|ab", &["a", "ab"], &["b", "abb"]),
        ("a|", &["", "a"], &["aa"]),
        ("(?:a|b)c", &["ac", "bc"], &["a", "abc"]),
        ("a*?", &["", "aaa"], &["b"]),
        ("a+?b??", &["a", "aab"], &["b"]),
        ("a{2}", &["aa"], &["a", "aaa"]),
        ("a{2,}", &["aa", "aaaa"], &["a"]),
        ("a{1,2}?", &["a", "aa"], &["", "aaa"]),
        ("a{0}b", &["b"], &["ab"]),
        ("a]b}c", &["a]b}c"], &["abc"]),
        ("a#b c~", &["a#b c~"], &["a"]),
        (r"\.\*\-\_\ \#", &[".*-_ #"], &["a"]),
        (r"\n\r\t\f", &["\n\r\t\u{c}"], &["nrtf"]),
    ]);
}

#[test]
fn predefined_classes_contain_only_ascii_members() {
    check(&[
        (r"\d", &["0", "9"], &["\u{663}", "a"]),
        (r"\D", &["\u{663}", "a", "\n"], &["0"]),
        (r"\w", &["a", "Z", "_", "7"], &["é", "-", "\u{212a}"]),
        (r"\W", &["é", "-", "\u{212a}"], &["a", "_"]),
        (
            r"\s",
            &[" ", "\t", "\n", "\u{b}", "\u{c}", "\r"],
            &["\u{85}", "\u{a0}"],
        ),
        (r"\S", &["\u{85}", "\u{a0}", "a"], &[" ", "\u{b}"]),
        (r"[\d-]", &["5", "-"], &["a"]),
        (r"[^\d\s]", &["a", "é"], &["5", " "]),
    ]);
}

#[test]
fn dot_excludes_java_line_terminators_and_takes_one_character() {
    check(&[
        (
            ".",
            &["a", "\u{b}", "\u{c}", "é", "\u{1f600}"],
            &["\n", "\r", "\u{85}", "\u{2028}", "\u{2029}", "", "ab"],
        ),
        ("a.*", &["a", "abc"], &["a\nb", "a\n"]),
    ]);
}

#[test]
fn character_classes_keep_java_literals_and_ranges() {
    check(&[
        ("[]a]", &["]", "a"], &["b"]),
        ("[^]a]", &["b", "["], &["]", "a"]),
        ("[a-]", &["a", "-"], &["b"]),
        ("[-a]", &["a", "-"], &["b"]),
        ("[a^]", &["a", "^"], &["b"]),
        ("[a~~b]", &["a", "~", "b"], &["-"]),
        ("[--a]", &["-", "0", "Z", "a"], &["b", ","]),
        ("[a&b]", &["a", "&", "b"], &["c"]),
        (r"[a\-c]", &["a", "-", "c"], &["b"]),
        (r"[\]\[]", &["]", "["], &["\\"]),
        ("[.$*(|]", &[".", "$", "*", "(", "|"], &["a"]),
        ("[a-c]+", &["abcabc"], &["abd"]),
        ("[\u{1f600}-\u{1f602}]", &["\u{1f601}"], &["\u{1f603}", "a"]),
        ("[^a]", &["\n", "\u{1f600}"], &["a", ""]),
    ]);
}

#[test]
fn anchors_consume_nothing() {
    check(&[
        ("^a$", &["a"], &["a\n", "ba"]),
        (r"\Aa\z", &["a"], &["a\n"]),
        ("a^b", &[], &["ab"]),
        ("a$|b\n", &["a", "b\n"], &["b"]),
        ("(?:a|b$)", &["a", "b"], &["ab"]),
        ("a$b{0}", &["a"], &["ab"]),
    ]);
}
