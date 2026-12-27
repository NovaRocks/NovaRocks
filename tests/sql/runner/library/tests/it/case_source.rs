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
