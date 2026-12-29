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

fn reference(sql: &str) -> Vec<ReplayStatement> {
    prepare_step(Engine::Trino, sql, None).unwrap()
}

fn submitted(sql: &str) -> Vec<Option<String>> {
    reference(sql)
        .into_iter()
        .map(|statement| statement.submit)
        .collect()
}

#[test]
fn only_statements_known_to_read_are_read_only() {
    for sql in [
        "SELECT 1",
        "WITH t AS (SELECT 1) SELECT * FROM t",
        "VALUES 1",
        "SHOW TABLES",
        "SHOW CREATE TABLE t",
        "DESCRIBE t",
        "EXPLAIN SELECT 1",
        "EXPLAIN INSERT INTO t VALUES 1",
        "EXPLAIN ANALYZE SELECT 1",
    ] {
        assert_eq!(Effect::of(sql), Effect::ReadOnly, "{sql}");
    }
    for sql in [
        "EXPLAIN ANALYZE INSERT INTO t VALUES 1",
        "INSERT INTO t VALUES 1",
        "CREATE TABLE t AS SELECT 1 x",
        "DROP TABLE t",
        "ALTER TABLE t EXECUTE optimize",
        "SET SESSION query_max_run_time = '1s'",
        "USE a.b",
        "PREPARE p FROM SELECT 1",
        "EXECUTE p",
        "EXECUTE IMMEDIATE 'SELECT 1'",
        "SELECT FROM WHERE",
    ] {
        assert_eq!(Effect::of(sql), Effect::ChangesState, "{sql}");
    }
}

#[test]
fn an_omitted_setting_keeps_the_positions_of_the_statements_after_it() {
    let sql = "SET SESSION novarocks_sql_mode = '32';\nCREATE TABLE t (k INT);\nRESET SESSION NOVAROCKS_SQL_MODE;\nINSERT INTO t VALUES 1;";
    let prepared = reference(sql);
    assert_eq!(
        prepared
            .iter()
            .map(|statement| (statement.ordinal, statement.submit.as_deref()))
            .collect::<Vec<_>>(),
        [
            (0, None),
            (1, Some("CREATE TABLE t (k INT)")),
            (2, None),
            (3, Some("INSERT INTO t VALUES 1")),
        ]
    );
    assert_eq!(
        prepared[0].omissions,
        [Omission {
            property: "novarocks_sql_mode".into(),
            form: OmittedForm::Set
        }]
    );
    assert_eq!(prepared[2].omissions[0].form, OmittedForm::Reset);
    let target = prepare_step(Engine::NovaRocks, sql, None).unwrap();
    assert!(target.iter().all(
        |statement| statement.submit.as_ref() == Some(&statement.original)
            && statement.omissions.is_empty()
    ));
    assert_eq!(target.len(), prepared.len());
}

#[test]
fn a_mixed_session_prefix_loses_only_its_novarocks_properties() {
    for (sql, expected) in [
        (
            "WITH SESSION novarocks_a = 1, query_max_run_time = '9s', novarocks_b = 2 SELECT 1",
            "WITH SESSION query_max_run_time = '9s' SELECT 1",
        ),
        (
            "WITH SESSION a = 1, novarocks_b = 2, ice.c = 'novarocks_d = 3' SELECT 1",
            "WITH SESSION a = 1, ice.c = 'novarocks_d = 3' SELECT 1",
        ),
        ("WITH SESSION novarocks_a = 1 SELECT 1", "SELECT 1"),
        (
            "WITH SESSION novarocks_explain_detail = 'VERBOSE', task_concurrency = 4, max_drivers_per_task = 1 SELECT 1",
            "WITH SESSION task_concurrency = 4, max_drivers_per_task = 1 SELECT 1",
        ),
        (
            "/* keep */ WITH SESSION novarocks_a = 1 WITH t AS (SELECT 1 x) SELECT x FROM t -- novarocks_a",
            "/* keep */ WITH t AS (SELECT 1 x) SELECT x FROM t -- novarocks_a",
        ),
        (
            "EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' SELECT 1",
            "EXPLAIN SELECT 1",
        ),
    ] {
        let prepared = reference(sql);
        assert_eq!(prepared[0].submit.as_deref(), Some(expected), "{sql}");
        assert_eq!(prepared[0].original, sql);
        assert_eq!(prepared[0].omissions[0].form, OmittedForm::With);
        parse_statement(expected).unwrap();
    }
}

#[test]
fn standard_task_requests_are_never_omitted() {
    for sql in [
        "SET SESSION task_concurrency = 4",
        "RESET SESSION task_concurrency",
        "SET SESSION max_drivers_per_task = 1",
        "RESET SESSION max_drivers_per_task",
        "WITH SESSION task_concurrency = 1 SELECT 42",
    ] {
        assert_eq!(submitted(sql), [Some(sql.to_owned())]);
        assert!(reference(sql)[0].omissions.is_empty());
    }
}

#[test]
fn text_that_only_mentions_a_novarocks_setting_is_submitted_unchanged() {
    for sql in [
        "EXECUTE IMMEDIATE 'WITH SESSION task_concurrency = ? SELECT 42 AS value' USING 1",
        "SELECT 'SET SESSION novarocks_sql_mode = 1' AS novarocks_text",
        "SET SESSION ice_rest.novarocks_like = 1",
        "SET SESSION query_max_run_time = 'novarocks_x'",
        "SELECT /* WITH SESSION novarocks_a = 1 */ 1",
    ] {
        assert_eq!(submitted(sql), [Some(sql.to_owned())], "{sql}");
        assert!(reference(sql)[0].omissions.is_empty());
    }
    // A deliberate syntax error reaches the server exactly as written.
    let error = TrinoErrorExpectation {
        name: "SYNTAX_ERROR".into(),
        error_type: "USER_ERROR".into(),
        statement_ordinal: None,
    };
    let prepared = prepare_step(Engine::Trino, "SELECT # novarocks_a", Some(&error)).unwrap();
    assert_eq!(prepared[0].submit.as_deref(), Some("SELECT # novarocks_a"));
}

#[test]
fn reference_session_advertises_capabilities_and_time_zone() {
    let session = novarocks_test_trino_client::ClientSession::new("UTC");
    let headers = session.request_headers().unwrap();
    assert_eq!(
        headers["x-trino-client-capabilities"],
        novarocks_test_trino_client::CLIENT_CAPABILITIES
    );
    assert_eq!(headers["x-trino-time-zone"], "UTC");
}
