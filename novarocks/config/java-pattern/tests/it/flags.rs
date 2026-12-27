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
use novarocks_java_pattern::JavaPattern;

#[test]
fn leading_flag_groups_combine() {
    for flags in ["(?i)", "(?i)(?i)"] {
        check(&[(&format!("{flags}a.b"), &["AxB", "a b"], &["a\nb"])]);
    }
    check(&[("(?s)a.b", &["a\nb", "axb"], &["A\nB"])]);
    for flags in ["(?is)", "(?si)", "(?i)(?s)", "(?s)(?i)"] {
        check(&[(&format!("{flags}a.b"), &["A\nB", "axB"], &["ab"])]);
    }
}

#[test]
fn case_folding_covers_only_ascii_letters() {
    check(&[
        ("(?i)k", &["k", "K"], &["\u{212a}"]),
        ("(?i)s", &["s", "S"], &["\u{17f}"]),
        ("(?i)é", &["é"], &["É"]),
        ("(?i)[k]", &["k", "K"], &["\u{212a}"]),
        ("(?i)[^a]", &["b", "B", "\u{212a}"], &["a", "A"]),
        ("(?i)[^\u{212a}]", &["k", "K"], &["\u{212a}"]),
        ("(?i)[a-c]lice", &["Alice", "BLICE"], &["dlice"]),
        ("(?i)[X-c]", &["X", "x", "z", "_", "C", "a"], &["d", "w"]),
        (r"(?i)\w", &["a", "A"], &["\u{212a}", "\u{17f}"]),
        (r"(?i)\W", &["\u{212a}"], &["a", "A"]),
        ("(?i)(?<user>ab)+", &["aBAb"], &["a"]),
    ]);
}

#[test]
fn dot_all_matches_every_line_terminator() {
    check(&[(
        "(?s).*",
        &["", "a\nb\r\u{85}\u{2028}\u{2029}", "\u{1f600}\n"],
        &[],
    )]);
}

#[test]
fn trino_query_text_expressions_keep_their_meaning() {
    // Taken from the resource group tests of Trino 484.
    check(&[
        (
            "(?i).+FROM tableX",
            &["select * from tablex", "SELECT 1 FROM tableX"],
            &["FROM tableX", "select 1\nfrom tableX"],
        ),
        (
            r"(?i)select \* from tableX",
            &["SELECT * FROM TABLEX"],
            &["select a from tableX"],
        ),
        (
            "(?s).+FROM tableX.*",
            &["SELECT *\nFROM tableX\nWHERE a"],
            &["SELECT * from tableX"],
        ),
        (r"(?i)SELECT \d", &["select 1"], &["select a"]),
    ]);
}

#[test]
fn flags_elsewhere_and_other_flags_are_refused() {
    for (raw, index) in [
        ("a(?i)b", 3),
        ("(?m)a", 2),
        ("(?im)a", 2),
        ("(?-i)a", 2),
        ("(?i:a)", 2),
        ("(?)a", 2),
        ("((?i)a)", 3),
    ] {
        let error = JavaPattern::compile(raw).unwrap_err();
        assert_eq!(error.index, Some(index), "{raw}");
        assert!(error.reason.contains("(?i)"), "{raw}: {error}");
    }
    assert_eq!(JavaPattern::compile("(?i)*a").unwrap_err().index, Some(4));
}
