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

//! Where each kind of statement waits for workers. A statement never starts
//! here: planning stops behind a gate, or the wait itself ends the statement.

use super::*;
use novarocks_query::query_control::ClientQueryState;

const NO_WAIT: (&str, &str) = ("required_workers_max_wait_time", "0s");

fn hold_planning(lake: &Lake<'_>) {
    lake.gates.metadata.set(Wait::Forever);
    lake.gates.statistics.set(Wait::Forever);
}

fn release_planning(lake: &Lake<'_>) {
    lake.gates.metadata.set(Wait::None);
    lake.gates.statistics.set(Wait::None);
}

/// The workers arrive after the whole planning limit has passed. Planning then
/// still gets its full limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_for_workers_spends_no_planning_time() {
    with_lake(async |lake| {
        for sql in [
            "SELECT id FROM ice.db.source",
            "EXPLAIN ANALYZE SELECT id FROM ice.db.source",
            "INSERT INTO ice.db.target SELECT id FROM ice.db.source",
            "CREATE TABLE ice.db.created AS SELECT id FROM ice.db.source",
        ] {
            lake.workers.set_active(0);
            hold_planning(&lake);
            let arrivals = || lake.gates.metadata.arrivals() + lake.gates.statistics.arrivals();
            let registration = std::cell::OnceCell::new();
            let properties = [("query_max_planning_time", "2s")];
            let run = lake.run_observed(&properties, sql, |query| {
                assert!(registration.set(query.clone()).is_ok());
            });
            let (outcome, ()) = tokio::join!(run, async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                assert_eq!(arrivals(), 0, "{sql}");
                let registration = registration.get().unwrap();
                assert_eq!(
                    registration.state(),
                    ClientQueryState::WaitingForResources,
                    "{sql}"
                );
                let waiting = lake.workload.admission.snapshot();
                assert_eq!(waiting.admitted_queries, 1, "{sql}");
                assert_eq!(waiting.queued_queries, 0, "{sql}");
                lake.workers.set_active(1);
            });
            assert_ne!(arrivals(), 0, "{sql}: {:?}", outcome.result);
            assert_eq!(
                lake.workload.admission.snapshot().admitted_queries,
                0,
                "{sql}"
            );
            outcome.assert_planning_timeout("2.00s");
            let planning = outcome.planning.unwrap();
            assert!(
                (Duration::from_secs(2)..Duration::from_secs(3)).contains(&planning),
                "{sql}: {planning:?}"
            );
            release_planning(&lake);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_reads_the_topology_once_before_it_is_planned() {
    with_lake(async |lake| {
        for sql in [
            "SELECT id FROM ice.db.source",
            "EXPLAIN ANALYZE SELECT id FROM ice.db.source",
            "INSERT INTO ice.db.target SELECT id FROM ice.db.source",
            "UPDATE ice.db.target SET id = NULL WHERE id IS NOT NULL",
            "MERGE INTO ice.db.target t USING ice.db.source s ON t.id IS NULL \
             WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
            // The second planning segment stages the table and plans its write.
            "CREATE TABLE ice.db.created AS SELECT id FROM ice.db.source",
        ] {
            hold_planning(&lake);
            let reads = lake.workers.reads();
            let outcome = lake.run("2s", sql).await;
            outcome.assert_planning_timeout("2.00s");
            assert_eq!(lake.workers.reads() - reads, 1, "{sql}");
            release_planning(&lake);
        }
    })
    .await;
}

/// The default wait is five minutes, so a statement that waited would outlast
/// the harness.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statements_that_need_no_worker_finish_without_one() {
    with_lake(async |lake| {
        lake.workers.set_active(0);
        for sql in [
            "EXPLAIN SELECT id FROM ice.db.source",
            "EXPLAIN DELETE FROM ice.db.target WHERE id IS NULL",
            "DELETE FROM ice.db.target",
            "TRUNCATE TABLE ice.db.target",
            "ANALYZE ice.db.source",
            "ALTER TABLE ice.db.source EXECUTE optimize",
            "ALTER TABLE ice.db.source ADD COLUMN added ARRAY(BIGINT)",
            "CREATE TABLE ice.db.extra (id ARRAY(BIGINT))",
            "DROP TABLE ice.db.extra",
        ] {
            let outcome = lake.run("10m", sql).await;
            assert!(outcome.result.is_ok(), "{sql}: {:?}", outcome.result);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_reports_its_analysis_error_before_it_waits() {
    with_lake(async |lake| {
        lake.workers.set_active(0);
        for sql in [
            "SELECT missing FROM ice.db.source",
            "EXPLAIN ANALYZE SELECT missing FROM ice.db.source",
            "INSERT INTO ice.db.target SELECT missing FROM ice.db.source",
            "UPDATE ice.db.target SET missing = NULL",
            "CREATE TABLE ice.db.created AS SELECT missing FROM ice.db.source",
        ] {
            let error = lake.run("10m", sql).await.result.unwrap_err();
            assert!(error.to_string().contains("missing"), "{sql}: {error}");
        }
    })
    .await;
}

/// `run` returns after the statement released all its work, which includes the
/// write session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_finds_too_few_workers_sends_nothing_to_the_catalog() {
    with_lake(async |lake| {
        lake.workers.set_active(0);
        let writes = || {
            lake.catalog
                .requests()
                .iter()
                .filter(|request| request.method != "GET" && request.method != "HEAD")
                .count()
        };
        let before = writes();
        for sql in [
            "INSERT INTO ice.db.target SELECT id FROM ice.db.source",
            "UPDATE ice.db.target SET id = NULL WHERE id IS NOT NULL",
            "CREATE TABLE ice.db.created AS SELECT id FROM ice.db.source",
        ] {
            let error = lake.run_with(&[NO_WAIT], sql).await.result.unwrap_err();
            assert!(
                error
                    .execution_failure()
                    .is_some_and(|failure| failure.is_insufficient_workers()),
                "{sql}: {error:?}"
            );
            assert_eq!(writes(), before, "{sql}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_query_over_an_ordinary_table_needs_the_configured_workers() {
    with_lake(async |lake| {
        lake.workers.set_active(0);
        for (sql, required) in [
            ("SELECT 1", 1),
            ("SELECT table_name FROM ice.information_schema.tables", 1),
            ("SELECT snapshot_id FROM ice.db.\"source$snapshots\"", 1),
            ("SELECT id FROM ice.db.source", 5),
            (
                "SELECT s.id FROM ice.db.source s, ice.information_schema.tables",
                5,
            ),
        ] {
            let error = lake
                .run_with(&[("required_workers_count", "5"), NO_WAIT], sql)
                .await
                .result
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("for at least {required} workers, but only 0")),
                "{sql}: {error}"
            );
        }
    })
    .await;
}
