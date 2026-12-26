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
    for phase in [
        "mapping-b",
        "mapping-c",
        "mapping-a",
        "group-field",
        "mapping-twice",
    ] {
        conn.execute("CREATE TABLE system_mv_external.ns.aggregate_orders (region VARCHAR, amount BIGINT) WITH (format_version=3)")?;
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
                    targets.unchanged(context, conn, proxy)?;
                    ensure!(ahead == load_metadata(context, rest, "ns", &targets.state)?);
                    conn.execute(
                        "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east',30)",
                    )?;
                }
                let recompute = append || phase == "mapping-c";
                let before = targets.counts(proxy);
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
                        TrinoValue::Integer(if append { 60 } else { 30 })
                    ]],
                    "unexpected recovered rows for {phase}: {rows:?}"
                );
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
