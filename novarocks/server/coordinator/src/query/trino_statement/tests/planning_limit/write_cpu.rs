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

//! Stop a specific write at a private planning boundary and observe the
//! independent command, the actual dispatcher thread and the original close.

use super::super::{execute, request};
use super::{Lake, QueryServiceErrorKind, with_lake};
use crate::query_execution::dml::planning_cpu::tests::HeldJob;
use novarocks_access_control::CatalogAction;
use novarocks_access_control_testkit::Call;
use novarocks_iceberg::testkit::http::Reply;
use novarocks_query::cancellation::QueryCancellationReason;
use novarocks_query::session::QuerySession;
use novarocks_query::session_control::SessionOrigin;
use std::time::Duration;

const INSERT: &str = "INSERT INTO ice.db.target SELECT id FROM ice.db.source";
const CTAS: &str = "CREATE TABLE ice.db.created AS SELECT id FROM ice.db.source";

// RestTestCatalog implements tables and namespaces. Provide a stored Iceberg
// view at its REST boundary so the real catalog and SQL expansion both run.
pub(super) fn source_view(method: &str) -> Option<Reply> {
    match method {
        "HEAD" => Some(Reply::status(200)),
        "GET" => Some(Reply::json(
            200,
            &serde_json::json!({
                "metadata-location": "file:///db/source_view/metadata/00001.json",
                "config": {},
                "metadata": {
                    "view-uuid": "a8c16ff6-7442-46a2-b1f0-f1b1679bfac7",
                    "format-version": 1,
                    "location": "file:///db/source_view",
                    "current-version-id": 1,
                    "versions": [{
                        "version-id": 1, "schema-id": 0, "timestamp-ms": 1600000000000i64,
                        "summary": {"engine-name": "novarocks"},
                        "representations": [{
                            "type": "sql", "dialect": "trino",
                            "sql": "SELECT id FROM ice.db.source"
                        }],
                        "default-catalog": "ice", "default-namespace": ["db"]
                    }],
                    "version-log": [{"version-id": 1, "timestamp-ms": 1600000000000i64}],
                    "schemas": [{
                        "type": "struct", "schema-id": 0,
                        "fields": [{"id": 1, "name": "id", "required": false, "type": {
                            "type": "list", "element-id": 2, "element-required": false, "element": "long"
                        }}]
                    }],
                    "properties": {}
                }
            }),
        )),
        _ => None,
    }
}

async fn check_isolation(lake: &Lake<'_>, sql: &str, stage: &'static str, expected_reads: usize) {
    // Release the client sessions, result, cancellation view and polling
    // futures before checking admission and result positions.
    tokio::time::timeout(
        Duration::from_secs(60),
        exercise_pause(lake, sql, stage, expected_reads),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "{sql} at {stage} did not settle: {:?}",
            lake.workload.admission.snapshot()
        )
    });
    tokio::time::timeout(Duration::from_secs(30), lake.workload.wait_until_idle())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{sql} at {stage} retained a statement or result position: {:?}",
                lake.workload.admission.snapshot()
            )
        });
}

async fn exercise_pause(lake: &Lake<'_>, sql: &str, stage: &'static str, expected_reads: usize) {
    let session = || {
        lake.service
            .open_coordinator_statement_session(request(lake.service, lake.host))
            .unwrap()
    };
    let writer = session();
    let SessionOrigin::ClientStatement(id) = writer.origin();
    let mut pause = HeldJob::new(id.as_str(), stage);
    let before = lake.workers.reads();
    let permissions = lake.policy.calls().len();
    let writes =
        || lake.requests("POST", "/tables/target") + lake.requests("POST", "/tables/created");
    let original = writes();
    let work = execute(&writer, sql);
    tokio::pin!(work);
    let (thread, cancellation) = tokio::select! {
        started = tokio::time::timeout(Duration::from_secs(60), &mut pause.started) => {
            started.expect("write never reached planning").unwrap()
        },
        result = &mut work => panic!("write ended before {stage}: {sql}: {result:?}"),
    };
    let usage = cancellation.decision().unwrap().usage_reader();
    let charged = || usage.sample().query.planning_cpu_nanos;
    let before_exit = charged();
    drop(cancellation);
    let reads = lake.workers.reads() - before;
    let checks = lake.policy.calls();
    let checked = checks[permissions..].iter().any(|(_, call)| {
        matches!(call, Call::Catalog(_, CatalogAction::SelectFromColumns { table, .. })
            if table.table == "source")
    });
    let peer = session();
    let (result, (other, held)) = tokio::join!(&mut work, async {
        // An empty DELETE uses its own Action and needs no execution worker.
        let other = tokio::time::timeout(
            Duration::from_secs(30),
            execute(&peer, "DELETE FROM ice.db.source WHERE id IS NULL"),
        )
        .await;
        peer.close();
        let held = pause.exited.try_recv().is_err();
        writer.cancel_current(QueryCancellationReason::ClientCancelRequested);
        pause.resume().await;
        (other, held)
    });
    writer.close();
    // The computation charges its CPU when it leaves its own thread, which the
    // cancelled statement does not wait for.
    if matches!(stage, "optimize" | "delete_probe" | "encode") {
        tokio::time::timeout(Duration::from_secs(20), async {
            while charged() == before_exit {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{sql} at {stage} charged no planning CPU"));
    }
    assert!(thread.starts_with("dispatcher-query-"), "{stage}: {thread}");
    assert_eq!(reads, expected_reads, "{sql} at {stage}");
    if sql == INSERT || sql == CTAS {
        assert_eq!(checked, expected_reads == 1, "{sql} at {stage}: {checks:?}");
    }
    other
        .expect("second action blocked behind write planning")
        .unwrap();
    assert!(held);
    let error = result.unwrap_err();
    assert_eq!(
        error.kind(),
        QueryServiceErrorKind::Interrupted,
        "{sql} at {stage}: {error:?}"
    );
    assert_eq!(writes(), original, "a cancelled write must not publish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_analysis_and_optimization_leave_other_commands_runnable() {
    const PREPARED: &str = "EXECUTE IMMEDIATE 'INSERT INTO ice.db.target \
        SELECT id FROM ice.db.source_view WHERE ?' USING true";
    const SEQUENCE: &str = "INSERT INTO ice.db.target \
        SELECT CAST(NULL AS ARRAY(BIGINT)) FROM TABLE(sequence(1, CASE WHEN true THEN 2 ELSE 1 END)) AS t(i)";
    const DELETE: &str = "DELETE FROM ice.db.target WHERE id IS NULL";
    with_lake(async |lake| {
        for (sql, stage, reads) in [
            (INSERT, "query", 0),
            (PREPARED, "continue_catalog", 0),
            (INSERT, "begin_analysis", 0),
            (SEQUENCE, "resume", 0),
            (INSERT, "optimize", 1),
            (DELETE, "delete_probe", 0),
        ] {
            check_isolation(&lake, sql, stage, reads).await;
            if sql == PREPARED {
                assert!(lake.requests("GET", "/views/source_view") > 0);
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ctas_column_conversion_and_final_encoding_share_the_original_worker_wait() {
    with_lake(async |lake| {
        for stage in ["ctas_columns", "encode"] {
            check_isolation(&lake, CTAS, stage, 1).await;
        }
        assert_eq!(lake.requests("POST", "/tables/created"), 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_delete_and_ctas_refusals_do_not_start_a_write() {
    const SKIP: &str = "CREATE TABLE IF NOT EXISTS ice.db.target AS \
        SELECT missing FROM ice.db.source";
    const INVALID: &str = "CREATE TABLE ice.db.created WITH (unknown_table_property=true) AS \
        SELECT missing FROM ice.db.source";
    with_lake(async |lake| {
        let before = lake.workers.reads();
        lake.workers.set_active(0);
        lake.setup(&["DELETE FROM ice.db.target WHERE id IS NULL", SKIP])
            .await;
        assert_eq!(lake.workers.reads(), before);
        // An explicit branch takes the row-level path even on an empty table.
        let row = lake
            .run_with(
                &[("required_workers_max_wait_time", "0s")],
                "DELETE FROM ice.db.target @main WHERE id IS NULL",
            )
            .await
            .result
            .unwrap_err();
        assert!(
            row.execution_failure()
                .is_some_and(|failure| failure.is_insufficient_workers()),
            "{row:?}"
        );
        assert_eq!(lake.workers.reads(), before + 1);
        lake.workers.set_active(1);
        let unnamed = lake
            .run("10m", "CREATE TABLE ice.db.created AS SELECT 1")
            .await
            .result
            .unwrap_err();
        assert!(
            unnamed.to_string().to_lowercase().contains("name"),
            "{unnamed:?}"
        );
        let invalid = lake.run("10m", INVALID).await.result.unwrap_err();
        assert!(
            invalid.to_string().contains("unknown_table_property"),
            "{invalid:?}"
        );
        let mismatch = lake
            .run("10m", "INSERT INTO ice.db.target SELECT 1")
            .await
            .result
            .unwrap_err();
        assert_eq!(
            mismatch.user_error().unwrap().code().as_str(),
            "sql.analyze.type_mismatch",
            "{mismatch:?}"
        );
        assert_eq!(lake.requests("POST", "/tables/created"), 0);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_original_planning_clock_expires_on_the_dispatch_thread() {
    with_lake(async |lake| {
        // CTAS encodes in its second planning segment.
        for (sql, stage) in [(INSERT, "optimize"), (CTAS, "encode")] {
            let (send, receive) = tokio::sync::oneshot::channel();
            let run = lake.run_observed(&[("query_max_planning_time", "2s")], sql, move |query| {
                let _ = send.send(HeldJob::new(query.id().as_str(), stage));
            });
            let (outcome, reason) = tokio::join!(run, async {
                let mut job = receive.await.unwrap();
                let (_, cancel) = tokio::time::timeout(Duration::from_secs(30), &mut job.started)
                    .await
                    .unwrap()
                    .unwrap();
                let reason =
                    tokio::time::timeout(Duration::from_secs(15), cancel.cancelled()).await;
                drop(cancel);
                job.resume().await;
                reason
            });
            assert!(matches!(
                reason,
                Ok(QueryCancellationReason::PlanningTimeExceeded { .. })
            ));
            outcome.assert_planning_timeout("2.00s");
            assert!(outcome.planning.unwrap() >= Duration::from_secs(2), "{sql}");
            assert_eq!(lake.requests("POST", "/tables/target"), 0);
            assert_eq!(lake.requests("POST", "/tables/created"), 0);
        }
    })
    .await;
}
