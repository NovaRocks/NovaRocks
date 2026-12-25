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

fn groups(raw: &str, input: &str) -> Vec<Option<String>> {
    let pattern = JavaPattern::compile(raw).unwrap_or_else(|error| panic!("{raw}: {error}"));
    let captures = pattern.captures(input).expect(raw);
    (1..=pattern.group_count())
        .map(|group| captures.get(group).map(str::to_owned))
        .collect()
}

fn some(values: &[Option<&str>]) -> Vec<Option<String>> {
    values
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect()
}

#[test]
fn absent_and_empty_captures_are_different() {
    assert_eq!(groups("(a)|(b*)", "a"), some(&[Some("a"), None]));
    assert_eq!(groups("(a)|(b*)", ""), some(&[None, Some("")]));
    assert_eq!(groups("(a)?b", "b"), some(&[None]));
    assert_eq!(groups("(.+?)(.*)", "abc"), some(&[Some("a"), Some("bc")]));
}

#[test]
fn a_group_repeated_zero_times_keeps_its_number() {
    assert_eq!(groups("(a){0}b", "b"), some(&[None]));
    assert_eq!(groups("(a){0}(b)", "b"), some(&[None, Some("b")]));
}

#[test]
fn groups_inside_a_repetition_compile_but_cannot_be_used() {
    for (raw, group, index) in [
        ("(a|b)+", 1, 5),
        ("(,*(.){1,2}){2}", 1, 12),
        ("(,*(.){1,2}){2}", 2, 6),
        ("(?:x(a))*", 1, 8),
        ("(?:(a)b){0,2}", 1, 8),
        ("(a){1}", 1, 3),
        // Java keeps the "a" that the first branch captured before it failed.
        ("(?:(.)){1}b|.*", 1, 7),
        ("(?:(.)){1,1}?b|.*", 1, 7),
    ] {
        let pattern = JavaPattern::compile(raw).unwrap();
        let error = pattern.check_capture(group).unwrap_err();
        assert_eq!(error.index, Some(index), "{raw}");
        assert!(error.reason.contains("repetition"), "{raw}");
        pattern.check_capture(0).unwrap();
    }
    assert!(JavaPattern::compile("(a|b)+").unwrap().is_match("abab"));
    for raw in [
        "([a-z]*)",
        "((?:ab)+)",
        "(a)?",
        "(a){0,1}",
        "(a){0}b",
        "(a)b*",
    ] {
        JavaPattern::compile(raw).unwrap().check_capture(1).unwrap();
    }
}

#[test]
fn a_failed_branch_leaves_no_capture_of_an_optional_part() {
    for raw in ["(?:(.))?b|.*", "(?:(.)){0,1}b|.*", "((.))??b|.*"] {
        let groups = groups(raw, "ac");
        assert!(groups.iter().all(Option::is_none), "{raw}");
    }
}

#[test]
fn branches_with_a_common_prefix_keep_their_order() {
    // regex-syntax before 0.8.12 let the second branch win here.
    assert_eq!(
        groups("[ab]?(a)b?|[ab]?(b)", "ab"),
        some(&[Some("a"), None])
    );
    assert_eq!(
        groups("[a-z]?(?<t>a)[a-z]?|[a-z]?(?<u>b)", "ab"),
        some(&[Some("a"), None])
    );
    assert_eq!(groups(".*(a).*|.*(b)", "ab"), some(&[Some("a"), None]));
}
