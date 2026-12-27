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

use novarocks_java_pattern::{JavaPattern, Replacer, Template, TemplateError, quote};

fn replaced(raw: &str, template: &str, input: &str) -> String {
    Replacer::new(&JavaPattern::compile(raw).unwrap(), template)
        .unwrap_or_else(|error| panic!("{raw} {template}: {}", error.error()))
        .replace_all(input)
}

#[test]
fn templates_use_java_group_references_and_escapes() {
    for (raw, template, input, expected) in [
        ("(a)", "$12", "a", "a2"),
        (
            "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)",
            "$11-$12",
            "abcdefghijk",
            "k-a2",
        ),
        ("(?<user>.+)@corp", "${user}_x", "alice@corp", "alice_x"),
        ("(.+)@corp", r"\$1\\$1\x", "alice@corp", r"$1\alicex"),
        ("(a)|(b)", "[$1$2]", "ab", "[a][b]"),
        ("a+", "<$0>", "aa-a", "<aa>-<a>"),
        ("(a)", "$01", "a", "a"),
    ] {
        assert_eq!(replaced(raw, template, input), expected, "{raw} {template}");
    }
}

#[test]
fn replacement_visits_every_occurrence_and_the_last_empty_match() {
    for (raw, template, input, expected) in [
        ("(.*)", "$1_ops", "alice", "alice_ops_ops"),
        (".*", "guest", "alice", "guestguest"),
        ("(.+?).", "$1", "alice", "aie"),
        ("(.+)", "$1_ops", "alice", "alice_ops"),
        ("^(.*)$", "$1_ops", "alice", "alice_ops"),
        ("a*", "-", "baac", "-b--c-"),
        ("", "-", "a\u{1f600}b", "-a-\u{1f600}-b-"),
        ("x", "y", "a\u{1f600}xé", "a\u{1f600}yé"),
        ("x", "y", "", ""),
    ] {
        assert_eq!(replaced(raw, template, input), expected, "{raw} {template}");
    }
}

#[test]
fn a_single_fill_uses_only_the_whole_match() {
    let pattern = JavaPattern::compile("(.*)").unwrap();
    let template = Template::parse("$1_ops", &pattern).unwrap();
    let captures = pattern.captures("alice").unwrap();
    assert_eq!(template.expand(&captures), "alice_ops");
    assert_eq!(template.expand_with("x"), "x_ops");
}

#[test]
fn invalid_references_are_located_in_the_template() {
    let pattern = JavaPattern::compile("(?<user>a)").unwrap();
    for (template, index, reason) in [
        ("x$2", 1, "group number"),
        ("$", 0, "group reference"),
        ("$x", 0, "group reference"),
        ("a${missing}", 1, "group name"),
        ("${1}", 0, "group name"),
        ("${}", 0, "group name"),
        ("${", 0, "group reference"),
        ("${user", 0, "group reference"),
        (r"ab\", 2, "escape"),
    ] {
        let Err(TemplateError::Text(error)) = Template::parse(template, &pattern) else {
            panic!("{template} must be refused in the text");
        };
        assert_eq!(error.index, Some(index), "{template}");
        assert!(error.reason.contains(reason), "{template}: {error}");
    }
}

#[test]
fn a_repeated_group_is_located_in_the_expression() {
    let pattern = JavaPattern::compile("([a-z])+(b)").unwrap();
    for template in ["$1", "x$1", "$2$1"] {
        let Err(TemplateError::Capture(error)) = Template::parse(template, &pattern) else {
            panic!("{template} must be refused in the expression");
        };
        assert_eq!(error.index, Some(7), "{template}");
    }
    assert!(Template::parse("$2$0", &pattern).is_ok());
}

#[test]
fn quoted_text_matches_itself_only() {
    let text = "a.b+(c)[d]{2}$^|\\ -&&~é\u{1f600}\n";
    let pattern = JavaPattern::compile(&quote(text)).unwrap();
    assert!(pattern.is_match(text));
    assert!(!pattern.is_match("aXb+(c)[d]{2}$^|\\ -&&~é\u{1f600}\n"));
    let folded = JavaPattern::compile(&format!("(?i){}", quote("A.b"))).unwrap();
    assert!(folded.is_match("a.B") && !folded.is_match("aXb"));
}
