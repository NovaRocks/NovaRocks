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
use crate::actors::sql::expect_update_count;
use novarocks_cluster_harness::mv_snapshot_oracle::{RefreshState, SourceState};
use serde_json::{Value, json};

pub(super) fn verify_comment_carry_cold_exit(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    proxy: &FixtureControl,
    rest: &str,
    catalog: &str,
) -> Result<()> {
    const COMMENT: &str = "committed before result carry";
    const OLD_ROWS: &[(i32, i64)] = &[(1, 6), (2, 10), (3, 20)];
    const NEW_ROWS: &[(i32, i64)] = &[(1, 6), (2, 10), (3, 20), (4, 9)];
    let client = Client::builder()
        .no_proxy()
        .timeout(context.remaining("open comment-carry REST oracle")?)
        .build()?;
    for (case, grace, serve_old) in [
        ("zero", " GRACE PERIOD INTERVAL '0' SECOND", false),
        ("default", "", true),
        ("grace", " GRACE PERIOD INTERVAL '1' DAY", true),
    ] {
        let name = format!("comment_carry_{case}");
        let source_name = format!("comment_source_{case}");
        let view = format!("{catalog}.ns.{name}");
        let source = format!("{catalog}.ns.{source_name}");
        for sql in [
            format!(
                "CREATE TABLE {source} (id INTEGER NOT NULL, amount BIGINT) WITH (format_version = 3)"
            ),
            format!("INSERT INTO {source} VALUES (1, 6), (2, 10), (3, 20)"),
            format!("CREATE MATERIALIZED VIEW {view}{grace} AS SELECT id, amount FROM {source}"),
            format!("REFRESH MATERIALIZED VIEW {view}"),
            format!("INSERT INTO {source} VALUES (4, 9)"),
        ] {
            execute(context, conn, "prepare an old S with a newer source", &sql)?;
        }
        let current_source = load_metadata(context, rest, "ns", &source_name)?;
        let current_endpoint = window_snapshot(&current_source)?;
        let storage = current_mv_storage_name(context, rest, "ns", &name)?;
        let view_url = format!(
            "{}/v1/namespaces/ns/views/{name}",
            rest.trim_end_matches('/')
        );
        let read_view = || -> Result<Value> {
            let response: Value = client.get(&view_url).send()?.error_for_status()?.json()?;
            response
                .get("metadata")
                .cloned()
                .context("REST V lacks metadata")
        };
        let original_v = read_view()?;
        let original_version = current_version(&original_v)?;
        let old_s = load_metadata(context, rest, "ns", &storage)?;
        let old_head = window_snapshot(&old_s)?;
        let old_summary = private_aggregate::summary(&old_s, old_head)?;
        let state = RefreshState::from_summary(old_summary)?
            .context("initial S is missing the standard publication state")?;
        ensure!(i64::from(state.view_version_id) == original_version);
        ensure!(old_summary[super::super::mv_uea7_documents::wire::RECORD].is_string());
        let original_forwarded = proxy.mutation_counts("ns", &storage).table_commit_forwarded;
        let held = proxy.fault_mv_commit(
            "ns",
            &storage,
            RetainedMvCommit::VersionCarry,
            PublicationFault::BeforeDispatchHoldThenReject,
        )?;
        let sql = format!("COMMENT ON COLUMN {view}.amount IS '{COMMENT}'");
        let deadline = context.deadline();
        let mut comment_session = conn.clone();
        let actor = spawn_cancellable_sql_actor(move |cancel| {
            run_original_mv_statement(&mut comment_session, &sql, deadline, &cancel)
        });
        wait_for_retained_mv_commit(
            context,
            &actor,
            &held,
            "hold S before forwarding the version carry",
        )?;
        let committed_v = read_view()?;
        let committed_version = current_version(&committed_v)?;
        ensure!(
            original_v["view-uuid"].is_string()
                && original_v["view-uuid"] == committed_v["view-uuid"]
                && committed_version > original_version
                && current_mv_storage_name(context, rest, "ns", &name)? == storage
                && current_column_comment(&committed_v, "amount")? == Some(COMMENT),
            "the original COMMENT did not commit its new V before S carry"
        );
        ensure!(load_metadata(context, rest, "ns", &storage)? == old_s);
        ensure!(proxy.mutation_counts("ns", &storage).table_commit_forwarded == original_forwarded);
        let exit = context.handle().kill_fe_until(deadline)?;
        ensure!(
            exit.signal == Some(9)
                && exit.group_exit_observed
                && exit.cleanup_complete
                && !exit.owner_lost
                && !exit.lifetime_expired
                && exit.errors.is_empty(),
            "the FE with the original COMMENT did not have a confirmed SIGKILL exit: {exit:?}"
        );
        expect_refresh_failure_after_fe_exit(
            context,
            actor,
            "join original COMMENT after FE exit",
        )?;
        let held = held.finish()?;
        ensure!(load_metadata(context, rest, "ns", &storage)? == old_s);
        ensure!(proxy.mutation_counts("ns", &storage).table_commit_forwarded == original_forwarded);
        restart_coordinator(
            context,
            "start a cold FE after V committed and S carry was discarded",
        )?;
        *conn = connect(context)?;
        select_catalog_and_database(context, conn, catalog)?;
        ensure!(read_view()? == committed_v);
        ensure!(load_metadata(context, rest, "ns", &storage)? == old_s);

        let named_sql = format!("SELECT id, amount FROM {view} ORDER BY id");
        let direct_sql = format!("SELECT id, amount FROM {source} ORDER BY id");
        let storage_scan = format!("SCAN ns.{storage}");
        let source_scan = format!("SCAN ns.{source_name}");
        execute(
            context,
            conn,
            "isolate the named MV read policy",
            "SET SESSION novarocks_enable_materialized_view_rewrite = false",
        )?;
        let named_plan = mv_text_lines(&query(
            context,
            conn,
            &format!("EXPLAIN ANALYZE {named_sql}"),
            "check the cold named MV scan",
        )?)?;
        assert_rows(
            context,
            conn,
            &named_sql,
            if serve_old { OLD_ROWS } else { NEW_ROWS },
            "read the cold MV within its exact grace policy",
        )?;
        ensure!(
            named_plan
                .iter()
                .any(|(line,)| line.contains(&storage_scan))
                == serve_old
                && named_plan.iter().any(|(line,)| line.contains(&source_scan)) != serve_old,
            "the named MV scan ignored the old publication's eligibility: {named_plan:?}"
        );
        execute(
            context,
            conn,
            "enable transparent rewrite for the original source query",
            "SET SESSION novarocks_enable_materialized_view_rewrite = true",
        )?;
        let direct_plan = mv_text_lines(&query(
            context,
            conn,
            &format!("EXPLAIN ANALYZE {direct_sql}"),
            "exclude the old V from transparent rewrite",
        )?)?;
        ensure!(
            direct_plan
                .iter()
                .any(|(line,)| line.contains(&source_scan))
        );
        ensure!(
            direct_plan
                .iter()
                .all(|(line,)| !line.contains(&storage_scan))
        );
        assert_rows(
            context,
            conn,
            &direct_sql,
            NEW_ROWS,
            "read the actual source through the selected plan",
        )?;

        let refresh = format!("REFRESH MATERIALIZED VIEW {view}");
        let refresh_plan = mv_text_lines(&query(
            context,
            conn,
            &format!("EXPLAIN {refresh}"),
            "check recovery strategy after interrupted carry",
        )?)?;
        ensure!(
            refresh_plan
                .iter()
                .any(|(line,)| line == "MV refresh: FullReplace"),
            "a V version mismatch requires full refresh: {refresh_plan:?}"
        );
        expect_update_count(
            &query(
                context,
                conn,
                &refresh,
                "publish a complete result for the committed V",
            )?,
            NEW_ROWS.len() as u64,
        )?;
        let fresh_s = load_metadata(context, rest, "ns", &storage)?;
        let fresh_head = window_snapshot(&fresh_s)?;
        let fresh_summary = private_aggregate::summary(&fresh_s, fresh_head)?;
        let fresh = RefreshState::from_summary(fresh_summary)?
            .context("full refresh did not publish its standard state")?;
        ensure!(fresh_head != old_head && i64::from(fresh.view_version_id) == committed_version);
        ensure!(
            matches!(fresh.source_states.as_slice(),
            [SourceState::Table { uuid, snapshot_id: Some(endpoint), .. }]
            if Some(uuid.as_str()) == current_source["table-uuid"].as_str() && *endpoint == current_endpoint),
            "the full replacement did not publish the current source endpoint"
        );
        assert_rows(
            context,
            conn,
            &named_sql,
            NEW_ROWS,
            "read the fully refreshed version",
        )?;
        let refreshed_commits = proxy.mutation_counts("ns", &storage).table_commit_forwarded;
        expect_update_count(
            &query(
                context,
                conn,
                &refresh,
                "refresh again without a source or view change",
            )?,
            0,
        )?;
        ensure!(load_metadata(context, rest, "ns", &storage)? == fresh_s);
        ensure!(proxy.mutation_counts("ns", &storage).table_commit_forwarded == refreshed_commits);
        fs::write(
            context
                .scenario_root()
                .join(format!("comment-carry-cold-{case}.json")),
            serde_json::to_vec_pretty(&json!({
                "view_uuid": committed_v["view-uuid"],
                "original_view_version": original_version,
                "committed_view_version": committed_version,
                "storage_uuid": old_s["table-uuid"],
                "old_main": old_head,
                "new_main": fresh_head,
                "old_refresh_state": old_summary["refresh-state"],
                "old_publication": old_summary[super::super::mv_uea7_documents::wire::RECORD],
                "fe_signal": exit.signal,
                "fe_group_exit_observed": exit.group_exit_observed,
                "held_request": held.trace(),
                "cold_named_plan": named_plan,
                "cold_direct_plan": direct_plan,
                "refresh_plan": refresh_plan,
                "full_refresh_rows": NEW_ROWS.len(),
                "second_refresh_rows": 0,
            }))?,
        )?;
        execute(
            context,
            conn,
            "drop the recovered V9 view",
            &format!("DROP MATERIALIZED VIEW {view}"),
        )?;
        execute(
            context,
            conn,
            "drop the independent V9 source",
            &format!("DROP TABLE {source}"),
        )?;
    }
    Ok(())
}

fn current_version(view: &Value) -> Result<i64> {
    view["current-version-id"]
        .as_i64()
        .context("REST V lacks its current version")
}

fn current_column_comment<'a>(view: &'a Value, column: &str) -> Result<Option<&'a str>> {
    let version_id = current_version(view)?;
    let version = view["versions"]
        .as_array()
        .context("REST V lacks its version list")?
        .iter()
        .find(|version| version["version-id"].as_i64() == Some(version_id))
        .context("REST V lacks the current version entry")?;
    let schema = view["schemas"]
        .as_array()
        .context("REST V lacks its schema list")?
        .iter()
        .find(|schema| schema["schema-id"] == version["schema-id"])
        .context("REST V lacks the current version schema")?;
    let field = schema["fields"]
        .as_array()
        .context("REST V schema lacks fields")?
        .iter()
        .find(|field| field["name"] == column)
        .context("REST V lacks the commented column")?;
    Ok(field["doc"].as_str())
}
