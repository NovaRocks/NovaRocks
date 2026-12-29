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

//! Statements that need workers wait for them after their analysis.

use super::*;
use crate::scenarios::{
    mv_uea7::ManagedMvRestFixture,
    mv_uea7_documents::{commit_updates, current_mv_storage_name, load_metadata},
};
use novarocks_observation_markers::STATEMENT_WORKER_WAIT_STARTED;

const CATALOG: &str = "required_workers";
const POLL: Duration = Duration::from_millis(100);

#[derive(Default)]
pub(super) struct RequiredWorkers {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for RequiredWorkers {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "worker.membership",
            secondary: &["query.admission"],
        }
    }

    fn name(&self) -> &'static str {
        "membership/required-workers"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateMvRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::DuringExecution(
                "worker waits, immediate analysis results and completion after a worker returns",
            ))
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let (rest, launch) = ManagedMvRestFixture::start(root, CATALOG, deadline)?;
        *self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))? = Some(rest);
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let deadline = context.deadline();
        let mut client = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        for sql in [
            "CREATE SCHEMA required_workers.probe",
            "USE required_workers.probe",
            "CREATE TABLE required_workers.probe.source (v BIGINT) WITH (format_version = 3)",
            "CREATE TABLE required_workers.probe.target (v BIGINT)",
            "INSERT INTO required_workers.probe.source VALUES (41)",
            "INSERT INTO required_workers.probe.source VALUES (43)",
            "CREATE TABLE required_workers.probe.shrunk (v BIGINT, dropped BIGINT)",
            "CREATE MATERIALIZED VIEW required_workers.probe.reset_mv AS SELECT v FROM required_workers.probe.source",
            "CREATE MATERIALIZED VIEW required_workers.probe.stale_mv AS SELECT dropped FROM required_workers.probe.shrunk",
            "REFRESH MATERIALIZED VIEW required_workers.probe.reset_mv",
            "ALTER TABLE required_workers.probe.shrunk DROP COLUMN dropped",
        ] {
            client.execute(sql)?;
        }
        let rest = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .as_ref()
            .context("managed MV fixture is missing")?
            .rest_uri()
            .to_owned();
        let storage = current_mv_storage_name(context, &rest, "probe", "reset_mv")?;
        for view in ["reset_mv", "stale_mv"] {
            require_result_reset(context, &rest, view)?;
        }
        let before = load_metadata(context, &rest, "probe", &storage)?;
        for index in 0..REQUIRED_BACKENDS {
            context
                .handle()
                .drain_be_until(index, deadline)
                .with_context(|| format!("stop BE[{index}] before submitting statements"))?;
        }
        let backends = management_backends(context, "required-workers-none")?;
        ensure!(
            backends.values().all(|row| !row.eligible),
            "a BE remains eligible: {backends:?}"
        );
        let waits = waiting_queries(context)?;

        // Neither statement needs a worker, so neither waits.
        client.execute("EXPLAIN SELECT v FROM required_workers.probe.source")?;
        expect_error(
            &mut client,
            "SELECT v FROM required_workers.probe.misspelled",
            (46, "TABLE_NOT_FOUND", "USER_ERROR"),
        )?;
        expect_error(
            &mut client,
            "REFRESH MATERIALIZED VIEW required_workers.probe.stale_mv",
            (47, "COLUMN_NOT_FOUND", "USER_ERROR"),
        )?;
        ensure!(
            waiting_queries(context)? == waits,
            "EXPLAIN or a failed analysis waited for workers"
        );
        let source = load_metadata(context, &rest, "probe", "source")?;
        let mut impatient = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        impatient.execute("SET SESSION required_workers_max_wait_time = '10ms'")?;
        for sql in [
            "SELECT v FROM required_workers.probe.source",
            "INSERT INTO required_workers.probe.target SELECT v FROM required_workers.probe.source",
            "UPDATE required_workers.probe.source SET v = v + 1 WHERE v = 41",
            "DELETE FROM required_workers.probe.source WHERE v = 41",
            "CREATE TABLE required_workers.probe.copied AS SELECT v FROM required_workers.probe.source",
            "ANALYZE required_workers.probe.source",
            "ALTER TABLE required_workers.probe.source EXECUTE optimize",
            "REFRESH MATERIALIZED VIEW required_workers.probe.reset_mv",
        ] {
            let message = expect_error(
                &mut impatient,
                sql,
                (
                    131072,
                    "GENERIC_INSUFFICIENT_RESOURCES",
                    "INSUFFICIENT_RESOURCES",
                ),
            )?;
            ensure!(
                // A write adds that nothing was committed.
                message.starts_with("Insufficient active worker nodes. Waited 10.00ms for at least 1 workers, but only 0 workers are active"),
                "{sql}: unexpected wait failure: {message}"
            );
        }
        ensure!(
            load_metadata(context, &rest, "probe", "source")? == source
                && load_metadata(context, &rest, "probe", &storage)? == before,
            "a statement without workers changed a table"
        );
        expect_error(
            &mut client,
            "EXPLAIN SELECT v FROM required_workers.probe.copied",
            (46, "TABLE_NOT_FOUND", "USER_ERROR"),
        )?;
        context.action("checked immediate results and the wait failure of every statement kind");

        let waits = waiting_queries(context)?;
        let statements = [
            "SELECT v FROM required_workers.probe.source ORDER BY v",
            "INSERT INTO required_workers.probe.target SELECT v + 1 FROM required_workers.probe.source",
            "ANALYZE required_workers.probe.source",
            "REFRESH MATERIALIZED VIEW required_workers.probe.reset_mv",
        ];
        let sessions = statements
            .iter()
            .map(|_| SqlSession::new(context.sql_user(), context.trino_port(), deadline))
            .collect::<Result<Vec<_>, _>>()?;
        // One more read shows its own pages.
        let actor = membership_http_actor(context, "required-workers-pages")?;
        let post = actor.submit("SELECT count(v) FROM required_workers.probe.source")?;
        let details = actor.bind_query_details(&post)?;
        let mut uri = post.next_uri()?.context("POST omitted its next URI")?;
        let results = thread::scope(|scope| -> Result<Vec<_>> {
            let running = sessions
                .into_iter()
                .zip(statements)
                .map(|(mut session, sql)| scope.spawn(move || session.execute(sql)))
                .collect::<Vec<_>>();
            let mut waiting_page = None;
            loop {
                let queries = waiting_queries(context)?;
                if waiting_page.is_none() {
                    let page = actor.get(&uri)?;
                    let body = page.assert_success()?;
                    let next = page.next_uri()?.context("a waiting read ended")?;
                    if body["stats"]["state"] == "WAITING_FOR_RESOURCES"
                        && queries.contains(details.id())
                    {
                        waiting_page = Some(page);
                    } else {
                        uri = next;
                    }
                }
                let waiting = queries.difference(&waits).collect::<Vec<_>>();
                ensure!(
                    !running.iter().any(|statement| statement.is_finished()),
                    "a statement ended without any worker"
                );
                if waiting.len() == statements.len() + 1 && waiting_page.is_some() {
                    // Only ANALYZE plans before it waits, so it alone has
                    // started. System tables need a worker too, so read the
                    // details.
                    for id in waiting {
                        let detail = actor
                            .get(&format!("{}/v1/query/{id}", actor.base()))?
                            .assert_success()?;
                        let planned = detail["query"]
                            .as_str()
                            .is_some_and(|sql| sql.starts_with("ANALYZE"));
                        ensure!(
                            detail["state"] == "WAITING_FOR_RESOURCES"
                                && detail["nova"]["grantedAt"].is_string()
                                && detail["queryStats"]["executionStartTime"].is_string()
                                    == planned,
                            "a granted statement does not wait for resources: {detail}"
                        );
                    }
                    break;
                }
                ensure!(
                    Instant::now() < deadline,
                    "only {waiting:?} reached the worker wait"
                );
                thread::sleep(POLL);
            }
            ensure!(
                load_metadata(context, &rest, "probe", &storage)? == before,
                "the refresh reset its result before a worker was available"
            );
            context.action("observed every statement waiting for a worker");
            // The default requirement is one worker.
            context.handle().restart_be_until(0, deadline)?;
            let waited = waiting_page.context("missing the waiting page")?;
            crate::scenarios::trino_protocol::await_past_resources(&details)?;
            ensure!(
                actor.get(&uri)?.body == waited.body,
                "the waiting page changed after its statement went on"
            );
            let mut next = waited.next_uri()?;
            let mut rows = Vec::new();
            while let Some(uri) = next {
                let page = actor.get(&uri)?;
                let body = page.assert_success()?;
                rows.extend(body["data"].as_array().cloned().unwrap_or_default());
                next = page.next_uri()?;
            }
            ensure!(
                rows == [serde_json::json!([2])],
                "the waiting read returned {rows:?}"
            );
            running
                .into_iter()
                .zip(statements)
                .map(|(statement, sql)| {
                    statement
                        .join()
                        .map_err(|_| anyhow::anyhow!("client thread panicked: {sql}"))?
                        .with_context(|| format!("after a worker returned: {sql}"))
                })
                .collect()
        })?;
        ensure!(
            membership_bigint_rows(&results[0])? == [41, 43],
            "the waiting read returned other rows"
        );
        let written = client.execute("SELECT v FROM required_workers.probe.target ORDER BY v")?;
        ensure!(
            membership_bigint_rows(&written)? == [42, 44],
            "the waiting INSERT wrote other rows"
        );
        // The source is unchanged, so only a reset gives the result a new snapshot.
        let refreshed =
            client.execute("SELECT v FROM required_workers.probe.reset_mv ORDER BY v")?;
        ensure!(
            membership_bigint_rows(&refreshed)? == [41, 43]
                && load_metadata(context, &rest, "probe", &storage)?["current-snapshot-id"]
                    != before["current-snapshot-id"],
            "the waiting refresh did not rebuild its result"
        );
        for index in 1..REQUIRED_BACKENDS {
            context.handle().restart_be_until(index, deadline)?;
        }
        context.action("every waiting statement succeeded after one worker returned");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        fixture.map_or(Ok(()), |mut fixture| fixture.shutdown())
    }
}

/// Changes the stored layout behind the view, so its next refresh rebuilds it.
fn require_result_reset(context: &mut ScenarioContext, rest: &str, view: &str) -> Result<()> {
    let storage = current_mv_storage_name(context, rest, "probe", view)?;
    let base = load_metadata(context, rest, "probe", &storage)?;
    let schema = base["schemas"]
        .as_array()
        .context("result schemas are missing")?
        .iter()
        .find(|schema| schema["schema-id"] == base["current-schema-id"])
        .context("current result schema is missing")?;
    let field = &schema["fields"][0]["id"];
    commit_updates(
        context,
        rest,
        "probe",
        &storage,
        &base,
        vec![
            serde_json::json!({"action":"add-sort-order","sort-order":{"order-id":1,"fields":[
                {"transform":"identity","source-id":field,"direction":"asc","null-order":"nulls-first"}
            ]}}),
            serde_json::json!({"action":"set-default-sort-order","sort-order-id":-1}),
        ],
        &format!("change-{view}-layout"),
    )?;
    Ok(())
}

/// The queries whose wait the coordinator logged.
fn waiting_queries(context: &mut ScenarioContext) -> Result<BTreeSet<String>> {
    Ok(context
        .handle()
        .fe_log_contents()?
        .lines()
        .filter_map(|line| {
            let (_, fields) = line.split_once(STATEMENT_WORKER_WAIT_STARTED)?;
            let (_, id) = fields.split_once("query_id=")?;
            id.split_whitespace().next().map(str::to_owned)
        })
        .collect())
}

/// Requires the exact public error and returns its message.
fn expect_error(client: &mut SqlSession, sql: &str, expected: (i64, &str, &str)) -> Result<String> {
    match client.execute(sql) {
        Err(StatementFailure::Trino(error))
            if (
                error.error_code,
                error.error_name.as_str(),
                error.error_type.as_str(),
            ) == expected =>
        {
            Ok(error.message)
        }
        Err(error) => bail!("{sql}: expected {expected:?}, got {error}"),
        Ok(_) => bail!("{sql}: expected {expected:?}, but the statement succeeded"),
    }
}
