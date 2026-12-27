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

//! A zero catalog batch excludes maintenance reads even with old snapshots.
use super::*;

pub(super) fn run(c: &mut ScenarioContext, conn: &mut SqlSession, lake: &Lake<'_>) -> Result<()> {
    seed(conn, "disabled", "")?;
    full(conn, true)?;
    let sql = refresh_sql("disabled");
    terminal(&conn.execute(&sql)?, 2)?;
    let [s, t] = lake.pair(c, "disabled_mv")?;
    // Capture the exact preparation boundary on the first replacement, then
    // require the same T reads up to each later state commit.
    let mut initial_reads = None;
    for round in 1..=3 {
        append(conn, "disabled")?;
        let before = [
            History::capture(c, lake, &s)?,
            History::capture(c, lake, &t)?,
        ];
        let start = lake.relays.offset()?;
        let result = if round == 1 {
            let gate = FileTrigger::create(
                &c.scenario_root()
                    .join("expiry-disabled/mv-refresh-at-aggregate-state-observed.trigger"),
                "token=expiry-disabled\n",
            )?;
            let original = Original::submit(c, conn, sql.clone());
            let prepared = (|| {
                wait_for_fe_marker(
                    c,
                    &original.actor,
                    &format!(
                        "{} phase=aggregate-state-observed token=expiry-disabled",
                        novarocks_observation_markers::MV_RECOVERY_PHASE
                    ),
                    "observe T preparation before any state write",
                )?;
                let trace = lake.relays.trace(start)?;
                let reads = trace.reads(&t)?;
                save(c, "disabled-preparation", &json!(trace))?;
                ensure!(
                    reads.iter().filter(|(_, all)| *all).count() == 1
                        && trace
                            .commits(&t, RetainedMvCommit::AggregateState)
                            .is_empty(),
                    "expected one T preparation All before T write: {reads:?}"
                );
                Ok(())
            })();
            let released = with_cleanup(prepared, gate.remove());
            let result = original.finish(c);
            with_cleanup(result, released)?
        } else {
            conn.execute(&sql)?
        };
        let trace = lake.relays.trace(start)?;
        let after = [
            History::capture(c, lake, &s)?,
            History::capture(c, lake, &t)?,
        ];
        save(
            c,
            &format!("disabled-{round}"),
            &json!({"query":result.query_id,"before":before,"after":after,"trace":trace}),
        )?;
        terminal(&result, 2)?;
        let log = c.handle().fe_log_contents()?;
        for marker in [FINAL, PREPARED, RECLAIMED] {
            ensure!(
                events(&log, marker)?.is_empty(),
                "disabled catalog emitted {marker}"
            );
        }
        let publications = trace.commits(&s, RetainedMvCommit::Publication);
        let states = trace.commits(&t, RetainedMvCommit::AggregateState);
        let ([s_write], [t_write]) = (publications.as_slice(), states.as_slice()) else {
            bail!("expected exactly one S and one T write")
        };
        complete(&trace.entry, s_write.request_id)?;
        complete(&trace.entry, t_write.request_id)?;
        ensure!(t_write.request_id < s_write.request_id);
        let reads = trace
            .reads(&t)?
            .into_iter()
            .filter_map(|(id, all)| (id < t_write.request_id).then_some(all))
            .collect::<Vec<_>>();
        let expected = initial_reads.get_or_insert_with(|| reads.clone());
        ensure!(
            reads == *expected,
            "unexpected T loads before write: {reads:?}, expected {expected:?}"
        );
        for (index, table) in [&s, &t].into_iter().enumerate() {
            let old = &before[index].metadata;
            let new = &after[index].metadata;
            ensure!(
                old["table-uuid"] == new["table-uuid"]
                    && ids(old)?.is_subset(&ids(new)?)
                    && ids(new)?.len() == ids(old)?.len() + [2, 1][index]
            );
            ensure!(new["properties"][MARKER].is_null() && expiry(&trace.entry, table).is_empty());
            let reads = trace.reads(table)?;
            ensure!(
                !reads
                    .iter()
                    .any(|(id, all)| *id > s_write.request_id && *all),
                "unexpected late full load of {table}: {reads:?}"
            );
            ensure!(
                trace
                    .entry
                    .iter()
                    .filter(|r| target(r, table, CatalogWireAction::CommitTable))
                    .count()
                    == 1
            );
        }
        ensure!(!trace.objects.iter().any(|r| matches!(
            r.operation,
            S3Operation::Delete | S3Operation::DeleteObjects
        )));
        verify_rows(conn, "disabled", &after[0].metadata, &after[1].metadata)?;
    }
    rotation(c, conn, lake, "disabled_rotation", true)
}
