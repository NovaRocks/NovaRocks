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

use novarocks_sql_test_library::extract_case_source_definition;
use regex::Regex;

#[test]
fn case_source_definition_keeps_original_ranges_and_metadata() {
    let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let source = "-- café\r\n-- @order_sensitive=true\r\n-- query 1 local note\r\n-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR\r\nSELECT @bad;  \r\n-- query 2\r\n-- metadata only\r\n-- query 3\nSELECT 1;\n";
    let fields = extract_case_source_definition(source, &meta, &marker).unwrap();
    assert_eq!(
        &source[fields.file_preface],
        "-- café\r\n-- @order_sensitive=true\r\n"
    );
    assert_eq!(fields.file_meta.order_sensitive, Some(true));
    assert_eq!(fields.steps.len(), 3);
    let first = &fields.steps[0];
    assert_eq!(
        &source[first.source_range.clone()],
        "-- query 1 local note\r\n-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR\r\nSELECT @bad;  \r\n"
    );
    assert_eq!(first.query_number, 1);
    assert_eq!(first.sql, "SELECT @bad;");
    assert_eq!(first.meta.order_sensitive, Some(true));
    let expected = first.meta.expect_trino_error.as_ref().unwrap();
    assert_eq!(expected.name, "SYNTAX_ERROR");
    assert_eq!(expected.error_type, "USER_ERROR");
    assert_eq!(fields.steps[1].sql, "");
    assert!(fields.steps[1].meta.expect_trino_error.is_none());
    assert_eq!(fields.steps[2].sql, "SELECT 1;");
    assert_eq!(fields.steps[2].meta.order_sensitive, Some(true));
    assert!(
        extract_case_source_definition(
            "-- query 1\nSELECT 1;\n-- query 3\nSELECT 2;",
            &meta,
            &marker
        )
        .is_err()
    );
}

#[test]
fn case_source_definition_does_not_prepare_names_or_execute_shells() {
    let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let source = "-- query 1\nSELECT '${case_db}', default_catalog.${case_db}.t;\n-- query 2\nshell: echo '${case_db}'\n";
    let fields = extract_case_source_definition(source, &meta, &marker).unwrap();
    assert_eq!(
        fields.steps[0].sql,
        "SELECT '${case_db}', default_catalog.${case_db}.t;"
    );
    assert_eq!(fields.steps[1].sql, "shell: echo '${case_db}'");
    assert_eq!(
        &source[fields.steps[1].source_range.clone()],
        "-- query 2\nshell: echo '${case_db}'\n"
    );
    let decorative = "-- query 14\nSELECT 1; SELECT 2;\n";
    let fields = extract_case_source_definition(decorative, &meta, &marker).unwrap();
    assert_eq!(fields.steps.len(), 1);
    assert_eq!(fields.steps[0].query_number, 1);
    assert_eq!(fields.steps[0].sql, "SELECT 1; SELECT 2;");
}

/// Parses `source` with the runner's own marker and metadata expressions.
fn parse(source: &str) -> anyhow::Result<novarocks_sql_test_library::CaseSourceDefinition> {
    let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    extract_case_source_definition(source, &meta, &marker)
}

/// Each step's `@non_trino` reason, in script order.
fn reasons(source: &str) -> Vec<Option<String>> {
    parse(source)
        .unwrap()
        .steps
        .into_iter()
        .map(|step| step.meta.non_trino)
        .collect()
}

#[test]
fn engine_directives_inherit_from_the_preface_and_a_step_overrides_them() {
    let sectioned = "-- @non_trino=file reason\n-- query 1\nSELECT 1;\n-- query 2\n-- @non_trino=step reason\nSELECT 2;\n-- query 3\nSELECT 3;\n";
    assert_eq!(
        reasons(sectioned),
        [
            Some("file reason".into()),
            Some("step reason".into()),
            Some("file reason".into())
        ]
    );
    let unsectioned =
        "-- @non_trino=file reason\nSELECT 1;\n-- @non_trino=step reason\nSELECT 2;\n";
    assert_eq!(
        reasons(unsectioned),
        [Some("file reason".into()), Some("step reason".into())]
    );
    assert_eq!(reasons("SELECT 1;\nSELECT 2;\n"), [None, None]);
}

#[test]
fn an_engine_directive_of_one_step_is_not_a_file_default() {
    // The only marker is decorative, but what follows it belongs to a step.
    let after_marker = "-- query 1\n-- @non_trino=first step\nSELECT 1;\nSELECT 2;\n";
    assert_eq!(reasons(after_marker), [Some("first step".into()), None]);
    let before_marker = "-- @non_trino=whole file\n-- query 1\nSELECT 1;\nSELECT 2;\n";
    assert_eq!(
        reasons(before_marker),
        [Some("whole file".into()), Some("whole file".into())]
    );
    let later_step = "SELECT 1;\n-- @non_trino=second step\nSELECT 2;\nSELECT 3;\n";
    assert_eq!(
        reasons(later_step),
        [None, Some("second step".into()), None]
    );
    // Other directives keep their established reach in the same file.
    let ordered = parse("-- query 1\n-- @order_sensitive=true\nSELECT 1;\nSELECT 2;\n").unwrap();
    assert!(
        ordered
            .steps
            .iter()
            .all(|step| step.meta.order_sensitive == Some(true))
    );
}

#[test]
fn an_engine_directive_without_a_reason_is_rejected_where_it_is_written() {
    for directive in [
        "-- @non_trino",
        "-- @non_trino=",
        "-- @non_trino=   ",
        "-- @skip_trino",
        "-- @skip_trino=",
    ] {
        for source in [
            format!("{directive}\nSELECT 1;\n"),
            format!("-- query 1\nSELECT 1;\n-- query 2\n{directive}\nSELECT 2;\n"),
        ] {
            let error = format!("{:#}", parse(&source).unwrap_err());
            assert!(error.contains("requires a nonempty reason"), "{error}");
        }
    }
    for directive in ["-- @only_trino", "-- @only_trino=", "-- @only_trino=maybe"] {
        let error = format!(
            "{:#}",
            parse(&format!("{directive}\nSELECT 1;\n")).unwrap_err()
        );
        assert!(
            error.contains("@only_trino expects true or false"),
            "{error}"
        );
    }
}

#[test]
fn a_step_no_engine_can_answer_for_is_rejected() {
    for (source, conflict) in [
        (
            "-- @skip_trino=no such command\n-- @only_trino=true\nSELECT 1;\n",
            "@only_trino and @skip_trino",
        ),
        (
            "-- @non_trino=known difference\n-- @only_trino=true\nSELECT 1;\n",
            "@only_trino and @non_trino",
        ),
        // The reason comes from the file and the restriction from the step.
        (
            "-- @non_trino=known difference\n-- query 1\nSELECT 1;\n-- query 2\n-- @only_trino=true\nSELECT 2;\n",
            "@only_trino and @non_trino",
        ),
    ] {
        let error = format!("{:#}", parse(source).unwrap_err());
        assert!(error.contains(conflict), "{error}");
    }
    let both = parse("-- @non_trino=a\n-- @skip_trino=b\nSELECT 1;\n").unwrap();
    assert_eq!(both.steps[0].meta.skip_trino.as_deref(), Some("b"));
}
