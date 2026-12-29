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

//! Reuse the original cold-recovery cluster and observe both physical heads.

use super::*;
use crate::scenarios::mv_uea7_documents::commit_updates;
use serde_json::json;

const SOURCE: &str = "aggregate_orders";

pub(super) fn reorder(
    context: &ScenarioContext,
    rest: &str,
    table: &str,
    first: &str,
) -> Result<()> {
    let base = load_metadata(context, rest, "ns", table)?;
    let mut schema = base["schemas"]
        .as_array()
        .context("schemas")?
        .iter()
        .find(|s| s["schema-id"] == base["current-schema-id"])
        .context("current schema")?
        .clone();
    let next = base["current-schema-id"].as_i64().context("schema id")? + 1;
    let extra = base["last-column-id"].as_i64().context("last field")? + 1;
    schema["schema-id"] = json!(next);
    let fields = schema["fields"].as_array_mut().context("fields")?;
    let index = fields
        .iter()
        .position(|f| f["name"] == first)
        .context("field to move")?;
    ensure!(index != 0);
    let field = fields.remove(index);
    fields.insert(0, field);
    fields.push(json!({"id":extra,"name":"unrelated","required":false,"type":"int"}));
    let after = commit_updates(
        context,
        rest,
        "ns",
        table,
        &base,
        vec![
            json!({"action":"add-schema","schema":schema,"last-column-id":extra}),
            json!({"action":"set-current-schema","schema-id":-1}),
        ],
        "move-field-and-add-unrelated",
    )?;
    ensure!(
        after["current-schema-id"] == next && window_snapshot(&base)? == window_snapshot(&after)?
    );
    Ok(())
}

fn set_mapping(context: &ScenarioContext, rest: &str, alias: &str) -> Result<()> {
    let base = load_metadata(context, rest, "ns", SOURCE)?;
    let mapping =
        json!([{"field-id":1,"names":["region",alias]},{"field-id":2,"names":["amount"]}])
            .to_string();
    let after = commit_updates(
        context,
        rest,
        "ns",
        SOURCE,
        &base,
        vec![json!({
            "action":"set-properties","updates":{"schema.name-mapping.default":mapping}
        })],
        "source-alias",
    )?;
    ensure!(
        after["properties"]["schema.name-mapping.default"] == mapping
            && window_snapshot(&base)? == window_snapshot(&after)?
    );
    Ok(())
}

struct Targets {
    state: String,
    storage: String,
}

impl Targets {
    fn counts(&self, proxy: &FixtureControl) -> [MutationCounts; 2] {
        [&self.state, &self.storage].map(|table| proxy.mutation_counts("ns", table))
    }

    fn verify(
        &self,
        proxy: &FixtureControl,
        before: [MutationCounts; 2],
        expected: [usize; 2],
    ) -> Result<()> {
        for ((before, after), count) in before.into_iter().zip(self.counts(proxy)).zip(expected) {
            require_content_commit_count(before, after, count)?;
        }
        Ok(())
    }

    fn unchanged(
        &self,
        context: &mut ScenarioContext,
        conn: &mut SqlSession,
        proxy: &FixtureControl,
    ) -> Result<()> {
        let before = self.counts(proxy);
        require_no_change_refresh(context, conn, REFRESH)?;
        self.verify(proxy, before, [0, 0])
    }

    fn interrupt(
        &self,
        context: &mut ScenarioContext,
        conn: SqlSession,
        proxy: &FixtureControl,
        token: &str,
        phase: &str,
        expected: [usize; 2],
    ) -> Result<()> {
        let before = self.counts(proxy);
        let (trigger, original) = hold_original_refresh(context, token, phase)?;
        self.verify(proxy, before, expected)?;
        drop(conn);
        context.handle().kill_fe()?;
        expect_refresh_failure_after_fe_exit(
            context,
            original,
            "interrupt the original binding refresh",
        )?;
        trigger.remove()?;
        self.verify(proxy, before, expected)
    }
}

pub(super) fn interrupted(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
) -> Result<SqlSession> {
    let rest = fixture.rest_uri();
    historical_schema(context, &mut conn, rest, proxy)?;
    for expire in [false, true] {
        aligned_progress(context, &mut conn, rest, proxy, expire)?;
    }
    for phase in [
        "mapping-b",
        "mapping-forced",
        "mapping-c",
        "mapping-a",
        "group-field",
        "mapping-twice",
    ] {
        conn.execute("CREATE TABLE system_mv_external.ns.aggregate_orders (region VARCHAR, amount DECIMAL(20,0)) WITH (format_version=3)")?;
        conn.execute(
            "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east',10),('east',20)",
        )?;
        let replace_key = phase == "group-field";
        if !replace_key {
            set_mapping(context, rest, "a")?;
        }
        let (state, uuid) = create_result(context, &mut conn, rest)?;
        let targets = Targets {
            state,
            storage: current_mv_storage_name(context, rest, "ns", RESULT)?,
        };
        conn.execute(REFRESH)?;
        let old_s = load_metadata(context, rest, "ns", &targets.storage)?;
        let old_t = load_metadata(context, rest, "ns", &targets.state)?;
        if replace_key {
            conn.execute("ALTER TABLE system_mv_external.ns.aggregate_orders DROP COLUMN region")?;
            conn.execute(
                "ALTER TABLE system_mv_external.ns.aggregate_orders ADD COLUMN region VARCHAR",
            )?;
        } else {
            set_mapping(context, rest, "b")?;
        }
        targets.interrupt(
            context,
            conn,
            proxy,
            phase,
            "aggregate-state-committed",
            [1, 0],
        )?;
        let ahead = load_metadata(context, rest, "ns", &targets.state)?;
        let head = window_snapshot(&ahead)?;
        ensure!(ahead["table-uuid"] == uuid && old_t["schemas"] == ahead["schemas"]);
        ensure!(head != window_snapshot(&old_t)? && state_update(&ahead, head)? == [2]);
        if phase == "mapping-twice" {
            restart_coordinator(context, "resume T without issuing another state write")?;
            conn = connect(context)?;
            targets.interrupt(
                context,
                conn,
                proxy,
                "mapping-resume",
                "data-prepared",
                [0, 0],
            )?;
        }
        ensure!(old_s == load_metadata(context, rest, "ns", &targets.storage)?);
        match phase {
            "mapping-c" => set_mapping(context, rest, "c")?,
            "mapping-a" => set_mapping(context, rest, "a")?,
            _ => {}
        }
        with_successor(
            context,
            fixture,
            phase,
            Some(true),
            |context, _, conn, proxy, _| {
                let append = phase == "mapping-a";
                if append {
                    let lines = mv_text_lines(&conn.execute(format!("EXPLAIN {REFRESH}"))?)?;
                    ensure!(
                        lines.iter().any(|(line,)| line == "MV refresh: NoChange"),
                        "state written under mapping B cannot supersede fresh A: {lines:?}"
                    );
                    targets.unchanged(context, conn, proxy)?;
                    ensure!(ahead == load_metadata(context, rest, "ns", &targets.state)?);
                    conn.execute(
                        "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east',30)",
                    )?;
                }
                let forced = phase == "mapping-forced";
                let recompute = append || phase == "mapping-c" || forced;
                let before = targets.counts(proxy);
                if forced {
                    conn.execute(
                        "SET SESSION system_mv_external.incremental_refresh_enabled = false",
                    )?;
                    let lines = mv_text_lines(&conn.execute(format!("EXPLAIN {REFRESH}"))?)?;
                    ensure!(
                        lines
                            .iter()
                            .any(|(line,)| line == "Reason: IncrementalRefreshDisabled"),
                        "forced recomputation ignored the session: {lines:?}"
                    );
                    targets.verify(proxy, before, [0, 0])?;
                }
                conn.execute(REFRESH)?;
                targets.verify(proxy, before, [usize::from(recompute), 1])?;
                let t = load_metadata(context, rest, "ns", &targets.state)?;
                let s = load_metadata(context, rest, "ns", &targets.storage)?;
                let source = load_metadata(context, rest, "ns", SOURCE)?;
                let current = window_snapshot(&t)?;
                ensure!((current != head) == recompute && state_update(&t, current)? == [2]);
                let to = window_snapshot(&source)?;
                ensure!(state_window(&t, current, distinct_fixture::uuid(&source)?)? == (None, to));
                ensure!(publication_points(summary(&s, window_snapshot(&s)?)?)? == (current, to));
                require_full(&s, window_snapshot(&old_s)?)?;
                let rows = conn.execute("SELECT region, orders, total FROM system_mv_external.ns.aggregate_orders_mv")?.rows;
                ensure!(
                    rows == [vec![
                        if replace_key {
                            TrinoValue::Null
                        } else {
                            TrinoValue::Text("east".into())
                        },
                        TrinoValue::Integer(if append { 3 } else { 2 }),
                        TrinoValue::Text((if append { 60 } else { 30 }).to_string())
                    ]],
                    "unexpected recovered rows for {phase}: {rows:?}"
                );
                if forced {
                    conn.execute("RESET SESSION system_mv_external.incremental_refresh_enabled")?;
                }
                targets.unchanged(context, conn, proxy)?;
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("binding-{phase}.json")),
                    serde_json::to_vec_pretty(
                        &json!({"old_t":old_t,"ahead":ahead,"final_t":t,"old_s":old_s,"final_s":s,"source":source}),
                    )?,
                )?;
                Ok(())
            },
        )?;
        restart_coordinator(context, "prepare the next isolated binding case")?;
        conn = connect(context)?;
        drop_case(context, &mut conn, rest, &targets.state)?;
    }
    Ok(conn)
}

fn historical_schema(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
) -> Result<()> {
    conn.execute("CREATE TABLE system_mv_external.ns.aggregate_orders (id INT, x INT) WITH (format_version=3)")?;
    conn.execute("INSERT INTO system_mv_external.ns.aggregate_orders VALUES (1,10)")?;
    let parent = window_snapshot(&load_metadata(context, rest, "ns", SOURCE)?)?;
    conn.execute("INSERT INTO system_mv_external.ns.aggregate_orders VALUES (2,20)")?;
    let metadata = load_metadata(context, rest, "ns", SOURCE)?;
    let child = window_snapshot(&metadata)?;
    distinct_fixture::require_parent(&metadata, child, parent)?;
    let point = |id| json!({"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":id});
    commit_updates(
        context,
        rest,
        "ns",
        SOURCE,
        &metadata,
        vec![point(parent)],
        "read-parent",
    )?;
    conn.execute("ALTER TABLE system_mv_external.ns.aggregate_orders DROP COLUMN x")?;
    conn.execute("ALTER TABLE system_mv_external.ns.aggregate_orders ADD COLUMN x INTEGER")?;
    let current = load_metadata(context, rest, "ns", SOURCE)?;
    ensure!(
        current["last-column-id"] != metadata["last-column-id"]
            && window_snapshot(&current)? == parent
    );
    select_catalog_and_database(context, conn, MvExternallyTriggeredRefresh::CATALOG)?;
    conn.execute("CREATE MATERIALIZED VIEW system_mv_external.ns.aggregate_orders_mv AS SELECT count(x) AS n FROM system_mv_external.ns.aggregate_orders")?;
    conn.execute(REFRESH)?;
    let old_s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let (state, _) = state_binding(&old_s)?;
    let targets = Targets {
        state,
        storage: current_mv_storage_name(context, rest, "ns", RESULT)?,
    };
    let sql = "SELECT n FROM system_mv_external.ns.aggregate_orders_mv";
    ensure!(conn.execute(sql)?.rows == [vec![TrinoValue::Integer(0)]]);
    let moved = commit_updates(
        context,
        rest,
        "ns",
        SOURCE,
        &current,
        vec![point(child)],
        "read-child",
    )?;
    ensure!(moved["current-schema-id"] == current["current-schema-id"]);
    let before = targets.counts(proxy);
    conn.execute(REFRESH)?;
    let s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let t = load_metadata(context, rest, "ns", &targets.state)?;
    let head = window_snapshot(&t)?;
    ensure!(publication_points(summary(&s, window_snapshot(&s)?)?)? == (head, child));
    let (previous, _) = publication_points(summary(&old_s, window_snapshot(&old_s)?)?)?;
    targets.verify(proxy, before, [usize::from(previous != head), 1])?;
    ensure!(conn.execute(sql)?.rows == [vec![TrinoValue::Integer(0)]]);
    targets.unchanged(context, conn, proxy)?;
    drop_case(context, conn, rest, &targets.state)
}

fn aligned_progress(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    expire: bool,
) -> Result<()> {
    use crate::scenarios::mv_uea7_documents::wire::Graph;
    conn.execute("CREATE TABLE system_mv_external.ns.aggregate_orders (region VARCHAR, amount DECIMAL(20,0)) WITH (format_version=3)")?;
    for amount in [10, 20] {
        conn.execute(format!(
            "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east',{amount})"
        ))?;
    }
    set_mapping(context, rest, "a")?;
    let (state, _) = create_result(context, conn, rest)?;
    let targets = Targets {
        state,
        storage: current_mv_storage_name(context, rest, "ns", RESULT)?,
    };
    conn.execute(REFRESH)?;
    let s0 = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let b0 = Graph::from_metadata(&s0)?.binding;
    let (head, from) = publication_points(summary(&s0, window_snapshot(&s0)?)?)?;
    conn.execute("ALTER TABLE system_mv_external.ns.aggregate_orders ADD COLUMN unused INT")?;
    let base = load_metadata(context, rest, "ns", SOURCE)?;
    let mapping=json!([{"field-id":1,"names":["region","a"]},{"field-id":2,"names":["amount"]},{"field-id":3,"names":["unused"]}]).to_string();
    commit_updates(
        context,
        rest,
        "ns",
        SOURCE,
        &base,
        vec![json!({"action":"set-properties","updates":{"schema.name-mapping.default":mapping}})],
        "mapping-addition",
    )?;
    conn.execute("ALTER TABLE system_mv_external.ns.aggregate_orders EXECUTE optimize")?;
    let optimized = load_metadata(context, rest, "ns", SOURCE)?;
    let to = window_snapshot(&optimized)?;
    distinct_fixture::require_parent(&optimized, to, from)?;
    ensure!(summary(&optimized, to)?["operation"] == "replace");
    let status = "SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name='system_mv_external' AND schema_name='ns' AND name='aggregate_orders_mv'";
    let before = targets.counts(proxy);
    if expire {
        commit_updates(
            context,
            rest,
            "ns",
            SOURCE,
            &optimized,
            vec![json!({"action":"remove-snapshots","snapshot-ids":[from]})],
            "expire-mapping-origin",
        )?;
        ensure!(conn.execute(status)?.rows == [vec![TrinoValue::Text("STALE".into())]]);
        conn.execute(REFRESH)?;
        targets.verify(proxy, before, [1, 1])?;
        return drop_case(context, conn, rest, &targets.state);
    }
    conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;
    let mut locations = std::collections::BTreeSet::new();
    for limited in [true, false] {
        proxy.observe_snapshot_selection("ns", SOURCE, limited);
        let rows = conn
            .execute("SELECT region, orders, total FROM system_mv_external.ns.aggregate_orders_mv")?
            .rows;
        ensure!(
            rows == [vec![
                TrinoValue::Text("east".into()),
                TrinoValue::Integer(2),
                TrinoValue::Text(30.to_string())
            ]]
        );
        ensure!(conn.execute(status)?.rows == [vec![TrinoValue::Text("FRESH".into())]]);
        let lines=mv_text_lines(&conn.execute("EXPLAIN SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM system_mv_external.ns.aggregate_orders GROUP BY region")?)?;
        ensure!(
            lines
                .iter()
                .any(|(line,)| line.contains("rewritten with mv: aggregate_orders_mv")),
            "expected exact rewrite: {lines:?}"
        );
        conn.execute(format!("EXPLAIN {REFRESH}"))?;
        let responses = proxy.finish_snapshot_selection("ns", SOURCE);
        fs::write(
            context
                .scenario_root()
                .join(format!("history-refs-only-{limited}.json")),
            serde_json::to_vec_pretty(&responses)?,
        )?;
        let mut saw_limited = false;
        let mut saw_all = false;
        for response in responses {
            locations.insert(
                response["location"]
                    .as_str()
                    .context("metadata location")?
                    .to_owned(),
            );
            let ids = response["ids"].as_array().context("observed snapshots")?;
            ensure!(ids.contains(&json!(to)));
            if response["refs_only"] == true {
                ensure!(!ids.contains(&json!(from)));
                saw_limited = true;
            } else {
                ensure!(ids.contains(&json!(from)));
                saw_all = true;
            }
        }
        ensure!(saw_limited == limited && saw_all && locations.len() == 1);
        targets.verify(proxy, before, [0, 0])?;
    }
    conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    conn.execute(REFRESH)?;
    targets.verify(proxy, before, [0, 1])?;
    let s1 = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let parent = window_snapshot(&s1)?;
    ensure!(publication_points(summary(&s1, parent)?)? == (head, to));
    ensure!(Graph::from_metadata(&s1)?.binding != b0);
    set_mapping(context, rest, "a")?;
    let before = targets.counts(proxy);
    conn.execute(format!("EXPLAIN {REFRESH}"))?;
    targets.verify(proxy, before, [0, 0])?;
    conn.execute(REFRESH)?;
    targets.verify(proxy, before, [0, 1])?;
    let s2 = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    require_full(&s2, parent)?;
    ensure!(publication_points(summary(&s2, window_snapshot(&s2)?)?)? == (head, to));
    ensure!(Graph::from_metadata(&s2)?.binding == b0);
    targets.unchanged(context, conn, proxy)?;
    drop_case(context, conn, rest, &targets.state)
}
