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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Explicit publication properties exercised through SQL and a real Java catalog.
//! Three independent INSERTs. The first cannot leave the FE, the second
//! reaches the service before persistence, and the third has a definite commit.

use super::*;
use crate::actors::trino_protocol::{RawResponse, TrinoClient};
use crate::scenarios::sql_execution_controls::StatementSpec;
use crate::scenarios::trino_protocol::query_observation::OriginalQuery;
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use novarocks_dev_controls::{HOLD_COMMITTED_CLEANUP, HOLD_REST_HANDOFF};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};

const BEFORE: &str = "before_transport";
const PENDING: &str = "pending_persistence";
const COMMITTED: &str = "committed_cleanup";
const EVIDENCE: Duration = Duration::from_secs(30);

pub(super) fn input() -> OwnedInput {
    crate::scenario::definition_input(file!(), InputKind::Member)
}

pub(super) fn plan(
    intent: &SqlIntentOwner,
    cluster_size: usize,
    deadline: Instant,
) -> Result<ClusterTestSessionPlan> {
    let specs = [BEFORE, PENDING, COMMITTED]
        .into_iter()
        .map(|table| StatementSpec {
            sql: format!("INSERT INTO publication_response.ns.{table} VALUES ROW(9)"),
            faults: vec![],
            observations: vec![],
        })
        .collect();
    intent.freeze_statement_work(
        specs,
        &[(0, HOLD_REST_HANDOFF), (2, HOLD_COMMITTED_CLEANUP)],
        cluster_size,
        deadline,
    )
}

pub(super) fn run(
    context: &mut ScenarioContext,
    fixture: &PublicationFixture,
    intent: &SqlIntentOwner,
) -> Result<()> {
    for table in [BEFORE, PENDING, COMMITTED] {
        sql(
            context,
            &format!("CREATE TABLE publication_setup.ns.{table} (k INT) WITH (format_version = 2)"),
        )?;
    }
    before_handoff(context, fixture, intent)?;
    pending_commit(context, fixture, intent)?;
    committed_cleanup(context, fixture, intent)
}

fn exact_rows(context: &ScenarioContext, table: &str, expected: &[i32]) -> Result<()> {
    let rows = integer_rows(execute_sql(
        &mut new_session(context)?,
        format!("SELECT k FROM publication_response.ns.{table} ORDER BY k"),
        context.deadline(),
    )?)?;
    ensure!(
        rows == expected,
        "Unexpected SQL contents of {table}: {rows:?}"
    );
    Ok(())
}

fn require_head_change(before: &Value, after: &Value) -> Result<String> {
    let snapshot = after["current-snapshot-id"]
        .as_i64()
        .context("Committed snapshot missing")?;
    ensure!(
        after["table-uuid"] == before["table-uuid"]
            && after["current-snapshot-id"] != before["current-snapshot-id"]
            && after["snapshots"]
                .as_array()
                .is_some_and(|snapshots| snapshots.len() == 1),
        "Expected exactly one new snapshot on the original table"
    );
    snapshot_list(after, snapshot)
}

fn before_handoff(
    context: &mut ScenarioContext,
    fixture: &PublicationFixture,
    intent: &SqlIntentOwner,
) -> Result<()> {
    let selected = intent.take(0)?;
    let before = table_metadata(fixture, BEFORE)?;
    let proxy = fixture.proxy()?;
    let counts = proxy.mutation_counts("ns", BEFORE);
    let baseline = context.detached_work("before-transport-baseline")?;
    let start = Instant::now();
    statement_work::with_selected(context, BEFORE, &selected, |context, actor, query, _| {
        let mut held =
            statement_work::Hold::entered(context, intent, &selected, HOLD_REST_HANDOFF)?;
        ensure!(
            proxy.mutation_counts("ns", BEFORE) == counts,
            "Mutation preceded the last local admission"
        );
        let terminal = statement_work::cancel(context, actor, query, Some("KnownUncommitted"))?;
        context.wait_detached_work(
            "before-transport-detached",
            &baseline,
            None,
            "publication",
            1,
            1,
        )?;
        ensure!(
            start.elapsed() < EVIDENCE,
            "FE waited out the REST evidence interval before detaching"
        );
        statement_work::require_ready(context)?;
        exact_rows(context, BEFORE, &[])?;
        held.release(context)?;
        context.wait_detached_work(
            "before-transport-exit",
            &baseline,
            None,
            "publication",
            0,
            1,
        )?;
        statement_work::replay(actor, query, &terminal)?;
        let after = table_metadata(fixture, BEFORE)?;
        let actual = proxy.mutation_counts("ns", BEFORE);
        ensure!(
            actual == counts && before == after,
            "A late unissued INSERT changed the table or sent a request: {actual:?}"
        );
        save(
            context,
            "before-transport.json",
            &json!({
                "query":query.id, "before":before, "after":after, "disposition":"KnownUncommitted",
                "table_commit_forwarded": actual.table_commit_forwarded - counts.table_commit_forwarded,
            }),
        )
    })
}

fn pending_commit(
    context: &mut ScenarioContext,
    fixture: &PublicationFixture,
    intent: &SqlIntentOwner,
) -> Result<()> {
    let selected = intent.take(1)?;
    let before = table_metadata(fixture, PENDING)?;
    let proxy = fixture.proxy()?;
    let counts = proxy.mutation_counts("ns", PENDING);
    proxy.observe_next_append("ns", PENDING);
    let baseline = context.detached_work("pending-commit-baseline")?;
    let mut service = fixture.service().arm(&format!("ns.{PENDING}"))?;
    let start = Instant::now();
    let outcome = statement_work::with_selected(
        context,
        PENDING,
        &selected,
        |context, actor, query, _| {
            service.wait_until_held(context.deadline())?;
            let check_held = || -> Result<()> {
                let pending = proxy.mutation_counts("ns", PENDING);
                ensure!(
                    pending.table_commit_forwarded == counts.table_commit_forwarded + 1
                        && pending.table_commit_pending == counts.table_commit_pending + 1
                        && pending.table_commit_succeeded == counts.table_commit_succeeded
                        && table_metadata(fixture, PENDING)? == before,
                    "The original commit must remain pending on the old table head: {pending:?}"
                );
                Ok(())
            };
            check_held()?;
            let manifest = proxy
                .append_manifest_list("ns", PENDING)
                .context("The pending append omitted its manifest list")?;
            let retained = fixture
                .rest()
                .read_object_digest(&manifest)?
                .context("The pending manifest list was not written")?;
            ensure!(retained.bytes > 0, "Empty append manifest list");
            let terminal = statement_work::cancel(context, actor, query, Some("CommitUnknown"))?;
            context.wait_detached_work(
                "pending-commit-detached",
                &baseline,
                None,
                "publication",
                1,
                1,
            )?;
            ensure!(
                start.elapsed() < EVIDENCE,
                "SQL cancellation depended on REST evidence expiry"
            );
            statement_work::require_ready(context)?;
            exact_rows(context, PENDING, &[])?;
            check_held()?;
            ensure!(
                fixture.rest().read_object_digest(&manifest)?.as_ref() == Some(&retained),
                "Unknown outcome removed or replaced the pending manifest list"
            );
            service.release()?;
            ensure!(
                service.wait_for_original_exit(context.deadline())? == CommitOutcome::Succeeded,
                "Original pending INSERT did not commit after release"
            );
            context.wait_detached_work(
                "pending-commit-exit",
                &baseline,
                None,
                "publication",
                0,
                1,
            )?;
            let after = table_metadata(fixture, PENDING)?;
            ensure!(
                require_head_change(&before, &after)? == manifest
                    && fixture.rest().read_object_digest(&manifest)?.as_ref() == Some(&retained),
                "Late commit did not publish the retained original manifest list"
            );
            exact_rows(context, PENDING, &[9])?;
            statement_work::replay(actor, query, &terminal)?;
            let actual = proxy.mutation_counts("ns", PENDING);
            ensure!(
                actual.table_commit_forwarded == counts.table_commit_forwarded + 1
                    && actual.table_commit_succeeded == counts.table_commit_succeeded + 1
                    && actual.table_commit_pending == counts.table_commit_pending,
                "Pending publication was replayed or lost: {actual:?}"
            );
            save(
                context,
                "pending-commit.json",
                &json!({
                    "query":query.id,"before":before,"after":after,"disposition":"CommitUnknown",
                    "manifest_list":manifest,"object":retained,
                    "table_commit_forwarded":actual.table_commit_forwarded-counts.table_commit_forwarded,
                    "table_commit_succeeded":actual.table_commit_succeeded-counts.table_commit_succeeded,
                }),
            )
        },
    );
    let release = service.release();
    let trace = service.trace().and_then(|trace| {
        fs::write(
            context.scenario_root().join("pending-commit-service.jsonl"),
            trace,
        )
        .map_err(Into::into)
    });
    both(outcome, both(release, trace)).map(|_| ())
}

fn successful_insert(
    actor: &TrinoClient,
    query: &mut OriginalQuery,
    mut page: RawResponse,
) -> Result<RawResponse> {
    let mut counted = false;
    loop {
        let body = page.assert_success()?;
        ensure!(body["id"] == query.id, "INSERT returned another query");
        if let Some(data) = body.get("data") {
            ensure!(
                !counted && *data == json!([[1]]) && query.open,
                "INSERT must return exactly one count row with an acknowledgement"
            );
            counted = true;
        }
        if counted {
            ensure!(
                body["updateType"] == "INSERT" && body["updateCount"] == 1,
                "INSERT lost its original completion count"
            );
        } else {
            ensure!(
                body.get("updateCount").is_none(),
                "INSERT exposed a count before its row"
            );
        }
        if !query.open {
            ensure!(
                counted && body["stats"]["state"] == "FINISHED",
                "Expected a successful INSERT terminal"
            );
            return Ok(page);
        }
        page = query.get(actor)?;
    }
}

fn committed_cleanup(
    context: &mut ScenarioContext,
    fixture: &PublicationFixture,
    intent: &SqlIntentOwner,
) -> Result<()> {
    let selected = intent.take(2)?;
    let before = table_metadata(fixture, COMMITTED)?;
    let proxy = fixture.proxy()?;
    let counts = proxy.mutation_counts("ns", COMMITTED);
    let baseline = context.detached_work("committed-cleanup-baseline")?;
    let start = Instant::now();
    statement_work::with_selected(
        context,
        COMMITTED,
        &selected,
        |context, actor, query, first| {
            let mut held =
                statement_work::Hold::entered(context, intent, &selected, HOLD_COMMITTED_CLEANUP)?;
            let terminal = successful_insert(actor, query, first)?;
            statement_work::replay(actor, query, &terminal)?;
            let success = context.detached_work("committed-cleanup-success")?;
            baseline.assert_delta(&success, None, "success_residual", 0, 0)?;
            let after = table_metadata(fixture, COMMITTED)?;
            let manifest = require_head_change(&before, &after)?;
            ensure!(
                fixture.rest().object_exists(&manifest)?,
                "Missing committed manifest list"
            );
            statement_work::require_ready(context)?;
            exact_rows(context, COMMITTED, &[9])?;
            context.wait_detached_work(
                "committed-cleanup-detached",
                &baseline,
                None,
                "success_residual",
                1,
                1,
            )?;
            let detached_at = start.elapsed();
            ensure!(
                detached_at >= statement_work::TERMINATION,
                "GC detached before one termination interval"
            );
            held.release(context)?;
            context.wait_detached_work(
                "committed-cleanup-exit",
                &baseline,
                None,
                "success_residual",
                0,
                1,
            )?;
            statement_work::replay(actor, query, &terminal)?;
            let actual = proxy.mutation_counts("ns", COMMITTED);
            ensure!(
                actual.table_commit_forwarded == counts.table_commit_forwarded + 1
                    && actual.table_commit_succeeded == counts.table_commit_succeeded + 1
                    && actual.table_commit_pending == counts.table_commit_pending
                    && table_metadata(fixture, COMMITTED)? == after,
                "Late GC changed the original commit: {actual:?}"
            );
            exact_rows(context, COMMITTED, &[9])?;
            save(
                context,
                "committed-cleanup.json",
                &json!({
                    "query":query.id, "before":before, "after":after, "update_count":1,
                    "table_commit_forwarded":actual.table_commit_forwarded-counts.table_commit_forwarded,
                    "table_commit_succeeded":actual.table_commit_succeeded-counts.table_commit_succeeded,
                    "observed_detached_ms_after_submission":detached_at.as_millis()
                }),
            )
        },
    )
}
