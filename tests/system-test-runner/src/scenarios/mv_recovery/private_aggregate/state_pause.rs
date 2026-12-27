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

use super::distinct_fixture::{require_parent, uuid};
use super::*;
use crate::scenarios::mv_uea7_documents::wire::{AggregateStateEvidence, Graph};
use novarocks_cluster_harness::mv_snapshot_oracle::compact_publication;
use serde_json::json;
use std::collections::BTreeSet;

const LEFT: &str = "system_mv_external.ns.sales_a";
const RIGHT: &str = "system_mv_external.ns.sales_b";
const VIEW: &str = "system_mv_external.ns.sales_mv";
const REFRESH_SQL: &str = "REFRESH MATERIALIZED VIEW system_mv_external.ns.sales_mv";
const COLD: i64 = 196_608;

struct Tables<'a> {
    rest: &'a str,
    proxy: &'a FixtureControl,
    objects: &'a S3WriteFault,
    storage: String,
    state: (String, String),
}

impl Tables<'_> {
    fn result(&self, context: &ScenarioContext) -> Result<Value> {
        load_metadata(context, self.rest, "ns", &self.storage)
    }

    fn head(&self, context: &ScenarioContext) -> Result<Value> {
        let t = load_metadata(context, self.rest, "ns", &self.state.0)?;
        ensure!(uuid(&t)? == self.state.1);
        Ok(t)
    }

    fn counts(&self) -> [MutationCounts; 2] {
        [&self.state.0, &self.storage].map(|name| self.proxy.mutation_counts("ns", name))
    }

    fn commits(&self, before: [MutationCounts; 2], expected: [usize; 2]) -> Result<()> {
        for ((old, new), n) in before.into_iter().zip(self.counts()).zip(expected) {
            require_content_commit_count(old, new, n)?;
        }
        Ok(())
    }

    fn publish(
        &self,
        context: &mut ScenarioContext,
        sql: &mut SqlSession,
        strategy: &str,
        sources: &[Value],
        files: &BTreeSet<String>,
        label: &str,
    ) -> Result<AggregateStateEvidence> {
        let before = self.counts();
        let plan = mv_text_lines(&sql.execute(format!("EXPLAIN {REFRESH_SQL}"))?)?;
        ensure!(
            plan.iter()
                .any(|(line,)| line == &format!("MV refresh: {strategy}")),
            "{plan:?}"
        );
        self.commits(before, [0, 0])?;
        let offset = self.objects.events().len();
        let log = context.handle().fe_server_info_log()?;
        query(
            context,
            sql,
            REFRESH_SQL,
            "publish the independently observed aggregate window",
        )?;
        let events = self.objects.events();
        let io = &events[offset..];
        let after = context.handle().fe_server_info_log()?;
        let plans: Vec<_> = after
            .strip_prefix(&log)
            .context("FE log was replaced")?
            .lines()
            .filter(|line| {
                line.contains(novarocks_observation_markers::MV_AGGREGATE_REFRESH_PLANNED)
                    && strict_replay_marker_field(line, "table") == Some("sales_mv")
            })
            .collect();
        ensure!(
            plans.len() == 1 && strict_replay_marker_field(plans[0], "strategy") == Some(strategy),
            "{plans:?}"
        );
        self.commits(before, [1, 1])?;
        let s = self.result(context)?;
        let t = self.head(context)?;
        ensure!(state_binding(&s)? == self.state);
        let p = window_record(&s)?;
        let t_id = window_snapshot(&t)?;
        ensure!(compact_publication(&p.payload, true)?.state_snapshot == Some(t_id));
        let mut reads = BTreeSet::new();
        let mut occurrences = Vec::new();
        let mut snapshots = Vec::new();
        for (ordinal, source) in sources.iter().enumerate() {
            reads.extend(
                data_requests(io, source, S3Operation::Get)?
                    .into_iter()
                    .map(str::to_owned),
            );
            occurrences.push((u32::try_from(ordinal)?, uuid(source)?.as_bytes()));
            snapshots.push(window_snapshot(source)?);
        }
        let record = aggregate_state_evidence(state_record_frame(&t, t_id)?, &occurrences)?;
        let graph = Graph::from_metadata(&s)?;
        ensure!(
            graph.record_snapshot_watermarks(&p)?
                == snapshots.iter().copied().map(Some).collect::<Vec<_>>()
        );
        ensure!(record.to == snapshots);
        let anchor = binding_view_anchor(
            &graph.versions[p.binding.as_ref().context("missing B")?].bytes()?,
        )?;
        ensure!(anchor.reset_operation_id == record.reset_operation_id);
        fs::write(
            context.scenario_root().join(format!("{label}.json")),
            serde_json::to_vec_pretty(
                &json!({"explain":plan, "selection":plans, "state":t, "result":s,
                "expected_files":files, "read_files":reads, "events":io}),
            )?,
        )?;
        ensure!(
            reads == *files && !reads.is_empty(),
            "unexpected source files in {label}: {reads:?}, expected {files:?}"
        );
        Ok(record)
    }

    fn pause_and_interrupt(
        &self,
        context: &mut ScenarioContext,
        sql: &mut SqlSession,
    ) -> Result<([u8; 16], BTreeSet<String>)> {
        let original = self.head(context)?;
        sql.execute(format!("DROP TABLE {RIGHT}"))?;
        create_source(sql, RIGHT, "VARCHAR", 3)?;
        let right_offset = self.objects.events().len();
        sql.execute(format!(
            "INSERT INTO {RIGHT} (id,amount) VALUES ('x',3),('y',4)"
        ))?;
        let before = self.counts();
        require_reason(sql, "StateLayoutUnsupported")?;
        sql.execute(REFRESH_SQL)?;
        self.commits(before, [0, 1])?;
        let paused = self.result(context)?;
        ensure!(
            owned_state_binding(&paused, false)? == self.state && self.head(context)? == original
        );
        ensure!(
            compact_publication(&window_record(&paused)?.payload, false)?
                .state_snapshot
                .is_none()
        );
        rows(sql, &[[1, 3], [1, 4], [2, 30], [COLD, COLD]])?;
        sql.execute(format!("DROP TABLE {LEFT}"))?;
        create_source(sql, LEFT, "VARCHAR", 2)?;
        let offset = self.objects.events().len();
        seed_left(sql, "'cold'", "'east'")?;
        let sources = inputs(context, self.rest, true)?;
        let mut files = written_files(&self.objects.events()[offset..], &sources[0])?;
        ensure!(!files.is_empty());
        let right = written_files(&self.objects.events()[right_offset..], &sources[1])?;
        ensure!(!right.is_empty());
        files.extend(right);
        let before = self.counts();
        require_reason(sql, "StateRebuildRequired")?;
        let failure = self.proxy.arm_next_for_table(
            PublicationAction::TableCommit.as_str(),
            PublicationFault::BeforeDispatchForbidden.as_str(),
            "ns",
            &self.storage,
        )?;
        let error = sql
            .execute(REFRESH_SQL)
            .expect_err("interrupted S publication must fail");
        let trace = failure.finish()?;
        mv_public_error(&error)?;
        self.commits(before, [1, 0])?;
        ensure!(self.result(context)? == paused);
        let interrupted = self.head(context)?;
        ensure!(window_snapshot(&interrupted)? != window_snapshot(&original)?);
        let evidence = aggregate_state_evidence(
            state_record_frame(&interrupted, window_snapshot(&interrupted)?)?,
            &[
                (0, uuid(&sources[0])?.as_bytes()),
                (1, uuid(&sources[1])?.as_bytes()),
            ],
        )?;
        ensure!(evidence.update == 2 && evidence.from.is_none());
        fs::write(
            context.scenario_root().join("interrupted-rebuild.json"),
            serde_json::to_vec_pretty(
                &json!({"paused":paused,"interrupted":interrupted,"trace":trace.trace()}),
            )?,
        )?;
        require_reason(sql, "StateRebuildRequired")?;
        Ok((
            evidence
                .reset_operation_id
                .context("interrupted T lacked a generation")?,
            files,
        ))
    }
}

fn require_reason(sql: &mut SqlSession, reason: &str) -> Result<()> {
    let plan = mv_text_lines(&sql.execute(format!("EXPLAIN {REFRESH_SQL}"))?)?;
    ensure!(
        plan.iter()
            .any(|(line,)| line == &format!("Reason: {reason}")),
        "{plan:?}"
    );
    Ok(())
}

fn rows(sql: &mut SqlSession, expected: &[[i64; 2]]) -> Result<()> {
    let actual = sql.execute(format!("SELECT n,total FROM {VIEW} ORDER BY n,total"))?;
    let expected: Vec<_> = expected
        .iter()
        .map(|[n, sum]| vec![TrinoValue::Integer(*n), TrinoValue::Integer(*sum)])
        .collect();
    ensure!(
        actual.rows == expected,
        "published rows {:?} differ from {expected:?}",
        actual.rows
    );
    Ok(())
}

fn create_source(sql: &mut SqlSession, table: &str, key: &str, version: u8) -> Result<()> {
    sql.execute(format!("CREATE TABLE {table} (id {key}, amount BIGINT, ballast VARBINARY) WITH (format_version={version})"))?;
    Ok(())
}

fn seed_left(sql: &mut SqlSession, cold: &str, hot: &str) -> Result<()> {
    sql.execute(format!("INSERT INTO {LEFT} SELECT {cold}, BIGINT '1', sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {COLD})) AS s(n)"))?;
    sql.execute(format!(
        "INSERT INTO {LEFT} (id,amount) VALUES ({hot},10),({hot},20)"
    ))?;
    Ok(())
}

fn inputs(context: &ScenarioContext, rest: &str, branches: bool) -> Result<Vec<Value>> {
    let mut sources = vec![load_metadata(context, rest, "ns", "sales_a")?];
    if branches {
        sources.push(load_metadata(context, rest, "ns", "sales_b")?);
    }
    Ok(sources)
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    sql.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    for branches in [false, true] {
        let case = if branches { "resume" } else { "v2" };
        create_source(&mut sql, LEFT, "BIGINT", 2)?;
        let offset = objects.events().len();
        seed_left(&mut sql, "0", "1")?;
        let mut definition =
            format!("SELECT COUNT(*) AS n, SUM(amount) AS total FROM {LEFT} GROUP BY id");
        if branches {
            create_source(&mut sql, RIGHT, "BIGINT", 3)?;
            sql.execute(format!(
                "INSERT INTO {RIGHT} (id,amount) VALUES (2,3),(2,4)"
            ))?;
            definition.push_str(&format!(
                " UNION ALL SELECT COUNT(*) AS n, SUM(amount) AS total FROM {RIGHT} GROUP BY id"
            ));
        }
        let original = inputs(context, rest, branches)?;
        let mut files = BTreeSet::new();
        for source in &original {
            let paths = written_files(&objects.events()[offset..], source)?;
            ensure!(!paths.is_empty());
            files.extend(paths);
        }
        sql.execute(format!("CREATE MATERIALIZED VIEW {VIEW} AS {definition}"))?;
        let storage = current_mv_storage_name(context, rest, "ns", "sales_mv")?;
        let state = state_binding(&load_metadata(context, rest, "ns", &storage)?)?;
        let tables = Tables {
            rest,
            proxy,
            objects,
            storage,
            state,
        };
        let first = tables.publish(
            context,
            &mut sql,
            "FullReplace",
            &original,
            &files,
            &format!("{case}-initial"),
        )?;
        ensure!(first.update == 2 && first.from.is_none());
        let (baseline, key) = if branches {
            rows(&mut sql, &[[2, 7], [2, 30], [COLD, COLD]])?;
            let (interrupted, replacement) = tables.pause_and_interrupt(context, &mut sql)?;
            files = replacement;
            let sources = inputs(context, rest, true)?;
            let resumed = tables.publish(
                context,
                &mut sql,
                "FullReplace",
                &sources,
                &files,
                "resumed",
            )?;
            ensure!(resumed.update == 2 && resumed.from.is_none());
            let new_generation = resumed
                .reset_operation_id
                .context("missing resumed T generation")?;
            ensure!(
                new_generation != interrupted && Some(new_generation) != first.reset_operation_id
            );
            rows(&mut sql, &[[1, 3], [1, 4], [2, 30], [COLD, COLD]])?;
            (resumed, "'east'")
        } else {
            rows(&mut sql, &[[2, 30], [COLD, COLD]])?;
            (first, "1")
        };
        let parent = window_snapshot(&tables.head(context)?)?;
        let offset = objects.events().len();
        sql.execute(format!("INSERT INTO {LEFT} (id,amount) VALUES ({key},5)"))?;
        let sources = inputs(context, rest, branches)?;
        let delta = written_files(&objects.events()[offset..], &sources[0])?;
        ensure!(!delta.is_empty() && files.is_disjoint(&delta));
        let next = tables.publish(
            context,
            &mut sql,
            "AggregateIncremental",
            &sources,
            &delta,
            &format!("{case}-delta"),
        )?;
        ensure!(
            next.update == 1
                && next.from == Some(baseline.to)
                && next.reset_operation_id == baseline.reset_operation_id
        );
        let t = tables.head(context)?;
        require_parent(&t, window_snapshot(&t)?, parent)?;
        let mut expected = vec![[3, 35], [COLD, COLD]];
        if branches {
            expected.splice(..0, [[1, 3], [1, 4]]);
        }
        rows(&mut sql, &expected)?;
        sql.execute("SET SESSION system_mv_external.incremental_refresh_enabled = false")?;
        require_reason(&mut sql, "IncrementalRefreshDisabled")?;
        files.extend(delta);
        let complete = tables.publish(
            context,
            &mut sql,
            "FullReplace",
            &sources,
            &files,
            &format!("{case}-forced"),
        )?;
        ensure!(
            complete.update == 2
                && complete.from.is_none()
                && complete.to == next.to
                && complete.reset_operation_id == next.reset_operation_id
        );
        rows(&mut sql, &expected)?;
        sql.execute("RESET SESSION system_mv_external.incremental_refresh_enabled")?;
        sql.execute(format!("DROP MATERIALIZED VIEW {VIEW}"))?;
        sql.execute(format!("DROP TABLE {LEFT}"))?;
        if branches {
            sql.execute(format!("DROP TABLE {RIGHT}"))?;
        }
    }
    sql.execute("DROP SCHEMA system_mv_external.ns")?;
    Ok(())
}
