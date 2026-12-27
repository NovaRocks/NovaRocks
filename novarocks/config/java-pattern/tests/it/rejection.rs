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

use novarocks_java_pattern::JavaPattern;

fn refused(cases: &[(&str, usize, &str)]) {
    for (raw, index, reason) in cases {
        let error = JavaPattern::compile(raw).expect_err(raw);
        assert_eq!(error.index, Some(*index), "{raw:?}: {error}");
        assert!(error.reason.contains(reason), "{raw:?}: {error}");
    }
}

#[test]
fn unbalanced_structure_is_located() {
    refused(&[
        ("abc)|(?:def", 3, "closing parenthesis"),
        ("a)", 1, "closing parenthesis"),
        ("x(a(b)", 1, "Unclosed group"),
        ("a[bc", 1, "Unclosed character class"),
        ("a[]", 1, "Unclosed character class"),
        ("ab\\", 2, "Incomplete escape"),
        (r"[a\", 2, "Incomplete escape"),
    ]);
}

#[test]
fn quantifiers_outside_the_shared_syntax_are_located() {
    refused(&[
        ("a**", 2, "nothing to repeat"),
        ("a+??", 3, "nothing to repeat"),
        ("a{2}{3}", 4, "nothing to repeat"),
        ("a{2}*", 4, "nothing to repeat"),
        ("*a", 0, "nothing to repeat"),
        ("a|+", 2, "nothing to repeat"),
        ("{2}", 0, "nothing to repeat"),
        ("a++", 2, "Possessive"),
        ("a{2}+", 4, "Possessive"),
        ("a{ 2}", 1, "repetition count"),
        ("a{2 }", 1, "repetition count"),
        ("a{,3}", 1, "repetition count"),
        ("a{}", 1, "repetition count"),
        ("a{b}", 1, "repetition count"),
        ("a{3,2}", 1, "repetition count"),
        ("a{2", 1, "repetition count"),
        ("a{2147483648}", 1, "repetition count"),
        ("a{4294967296}", 1, "repetition count"),
    ]);
}

#[test]
fn nullable_repetitions_are_refused_even_without_a_capture() {
    refused(&[
        ("(.*)*", 4, "empty string"),
        ("(a?)+", 4, "empty string"),
        ("(?:a?)*", 6, "empty string"),
        ("(.??a*)*.", 7, "empty string"),
        ("(?:a|)+", 6, "empty string"),
        ("(?:a{0}){2}", 8, "empty string"),
        ("^*", 1, "empty string"),
        ("(){2,}", 2, "empty string"),
    ]);
    for raw in ["(a?)?", "(a?){1}", "(a?){0}b", "(?:a?b)*", "(?:a?b?c)+"] {
        JavaPattern::compile(raw).unwrap_or_else(|error| panic!("{raw}: {error}"));
    }
}

#[test]
fn nothing_that_consumes_input_can_follow_the_end_anchor() {
    refused(&[
        ("a$b", 1, "follow $"),
        ("a$b?", 1, "follow $"),
        ("a$\n", 1, "follow $"),
        (r"(a$)\n", 2, "follow $"),
        ("(?:a$|b)c", 4, "follow $"),
        (r"(?:a$|\n)*", 4, "follow $"),
        ("(?:a$){2}", 4, "follow $"),
        ("(?:x(?:a$)?)[ab]", 8, "follow $"),
    ]);
}

#[test]
fn unsupported_constructs_are_located() {
    refused(&[
        ("x(?=a)", 3, "Lookahead"),
        ("x(?!a)", 3, "Lookahead"),
        ("x(?<=a)", 3, "Lookahead"),
        ("x(?<!a)", 3, "Lookahead"),
        ("x(?>a)", 3, "group syntax"),
        ("x(?P<n>a)", 3, "group syntax"),
        ("x(?", 3, "group syntax"),
        ("[a&&b]", 2, "intersection"),
        ("[a[b]]", 2, "Nested"),
        ("[[:alpha:]]", 1, "Nested"),
        ("[b-a]", 3, "range"),
        (r"[a-\d]", 3, "range"),
        (r"a\p{L}", 1, "escape"),
        (r"\Qa\E", 0, "escape"),
        (r"(a)\1", 3, "escape"),
        (r"\bword", 0, "escape"),
        (r"a\Z", 1, "escape"),
        (r"\x41", 0, "escape"),
        (r"\u0041", 0, "escape"),
        (r"\k<n>", 0, "escape"),
        (r"[\A]", 1, "escape"),
    ]);
}

#[test]
fn group_names_follow_java() {
    refused(&[
        ("(?<>a)", 3, "group name"),
        ("(?<1a>a)", 3, "group name"),
        ("(?<a_b>a)", 3, "group name"),
        ("(?<é>a)", 3, "group name"),
        ("(?<ab", 3, "group name"),
        ("(?<a>x)(?<a>y)", 7, "Duplicate"),
    ]);
    let pattern = JavaPattern::compile("(?<user>a)(b)(?<User2>c)").unwrap();
    assert_eq!(
        pattern.named_groups().collect::<Vec<_>>(),
        [("user", 1), ("User2", 3)]
    );
}

#[test]
fn index_counts_characters_and_errors_do_not_quote_the_expression() {
    let error = JavaPattern::compile("é\u{1f600}secret**").unwrap_err();
    assert_eq!(error.index, Some(9));
    assert!(!error.to_string().contains("secret"));
    let pattern = JavaPattern::compile("secret").unwrap();
    assert!(!format!("{pattern:?}").contains("secret"));
}

#[test]
fn engine_limits_have_no_position() {
    for raw in [
        format!("{}a{}", "(".repeat(5000), ")".repeat(5000)),
        "(?:a{1000}){1000}".to_owned(),
    ] {
        let error = JavaPattern::compile(&raw).unwrap_err();
        assert_eq!(error.index, None);
        assert!(error.reason.contains("capacity"));
    }
}
