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

use crate::types::SqlExecutionFailure;
use novarocks_test_trino_client::StatementFailure;

use super::session_tests::{Peer, Reply, generic_user_expectation, trino_error};

/// Observes the runner's private error evaluation against the terminal protocol failure.
#[test]
fn trino_error_message_prefix_must_match_the_same_terminal_protocol_error() {
    let peer = Peer::start(vec![
        Reply::queued("/v1/statement", "/bad"),
        Reply::json("GET", "/bad", &trino_error("original marker")),
    ]);
    let mut session = peer.session();
    let outcome = session.execute_query(9, "SELECT bad", None);
    let mut expectation = generic_user_expectation();
    for (prefix, matches) in [("original", true), ("marker", false), ("wrong", false)] {
        expectation.expect_error = Some(prefix.into());
        let result =
            crate::evaluate_expected_error_outcome(&expectation, false, &outcome.2, Some(&outcome))
                .unwrap();
        assert_eq!(result.is_ok(), matches, "{result:?}");
    }
    assert_eq!(peer.finish().len(), 2);
}

/// Observes private statement submission: the caller owns whether to go on.
#[test]
fn a_refused_statement_leaves_the_next_submission_to_the_caller() {
    let peer = Peer::start(vec![
        Reply::queued("/v1/statement", "/ok"),
        Reply::json("GET", "/ok", r#"{"id":"q","updateType":"INSERT"}"#),
        Reply::queued("/v1/statement", "/bad"),
        Reply::json("GET", "/bad", &trino_error("refused")),
        Reply::queued("/v1/statement", "/more"),
        Reply::json("GET", "/more", r#"{"id":"q","updateType":"DROP TABLE"}"#),
    ]);
    let mut session = peer.session();
    let mut run =
        |ordinal, sql| session.execute_statement(ordinal, 9, sql, false, |_, _, _| Ok(()));
    let written = run(0, "INSERT INTO t VALUES 1");
    assert!(written.failures.is_empty() && written.completed);
    let refused = run(1, "SELECT bad");
    assert!(matches!(
        refused.failures.as_slice(),
        [SqlExecutionFailure::Client(StatementFailure::Trino(_))]
    ));
    assert!(refused.failure_text().contains("refused"));
    assert_eq!(refused.ordinal, 1);
    let cleaned = run(2, "DROP TABLE t");
    assert_eq!(
        cleaned.result.unwrap().update_type.as_deref(),
        Some("DROP TABLE")
    );
    // One POST and one GET each: nothing before the refusal was sent again.
    assert_eq!(peer.finish().len(), 6);
}
