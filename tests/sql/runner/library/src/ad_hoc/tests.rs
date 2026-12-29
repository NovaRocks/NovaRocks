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

fn prepare(sql: &str) -> Result<AdHocCase> {
    let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
    AdHocCase::new(sql, &meta, &marker)
}

#[test]
fn the_statement_becomes_one_step_without_a_result_file() {
    let case = prepare("SELECT ';' AS a -- trailing note\n;").unwrap();
    assert!(case.suite.result_dir.is_none());
    let text = std::fs::read_to_string(case.suite.sql_dir.join("statement.sql")).unwrap();
    assert_eq!(text, "-- query 1\nSELECT ';' AS a -- trailing note\n");
}

#[test]
fn several_statements_and_case_directives_are_refused() {
    for (sql, reason) in [
        ("SELECT 1; SELECT 2", "exactly one statement, found 2"),
        ("  ", "exactly one statement, found 0"),
        (
            "-- @order_sensitive=true\nSELECT 1",
            "belong to a case file",
        ),
        ("-- query 2\nSELECT 1", "belong to a case file"),
    ] {
        let error = prepare(sql).err().unwrap();
        assert!(format!("{error:#}").contains(reason), "{sql}: {error:#}");
    }
}
