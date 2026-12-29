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

//! A zero-batch peer creates the histories. The original FE performs each
//! maintenance attempt with independent request, log and object oracles.
use super::*;
use crate::scenarios::catalog_planning::await_coordinator_local_exit;
use novarocks_cluster_harness::mv_snapshot_oracle::REFRESH_STATE;
use physical_table::compact_table_at;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fault {
    None,
    Get,
    Forbidden,
    Lost,
    Hidden,
    Batch,
}
impl Fault {
    fn conclusion(self) -> &'static str {
        match self {
            Self::None | Self::Lost => "committed",
            Self::Get | Self::Forbidden => "rejected",
            Self::Hidden => "unknown",
            Self::Batch => "committed_reclamation_incomplete",
        }
    }
}

pub(super) fn run(c: &mut ScenarioContext, a: &mut SqlSession, lake: &Lake<'_>) -> Result<()> {
    a.execute("SET SESSION novarocks_enable_materialized_view_rewrite=false")?;
    full(a, true)?;
    history(a, "delegated", "", 2)?;
    authorization(c, a, lake)?;
    manual_batch(c, a, lake)?;
    missing_carrier(c, a, lake, "fail_case", "FAIL")?;
    missing_carrier(c, a, lake, "inline_case", "INLINE")?;
    log_policy(c, a, lake)?;
    rotation(c, a, lake, "retained_metadata", false)?;
    rotation(c, a, lake, "rotated_metadata", true)?;
    lake.with_peer(
        c,
        PEER,
        0,
        |_, _| Ok(()),
        |c, b, _, _| histories(c, a, b, lake),
    )
}

fn histories(
    c: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    lake: &Lake<'_>,
) -> Result<()> {
    full(b, true)?;
    progress(c, a, b, lake)?;
    full(a, true)?;
    history(b, "backlog", "", 4)?;
    let [s, t] = lake.pair(c, "backlog_mv")?;
    for name in [&s, &t] {
        let metadata = lake.load(c, name)?;
        ensure!(
            ids(&metadata)?.len() > 3
                && metadata["properties"][DELETE] == "true"
                && metadata["properties"][MAX].is_null()
        );
        let error = a
            .execute(format!(
                "ALTER TABLE {name} EXECUTE expire_snapshots(retention_threshold => '7d')"
            ))
            .expect_err("direct private maintenance must be rejected");
        ensure!(
            mv_public_error(&error)?
                .message
                .to_ascii_lowercase()
                .contains("materialized view"),
            "wrong private table rejection: {error:?}"
        );
        ensure!(lake.load(c, name)? == metadata);
    }
    // Each full replacement adds one snapshot per table.
    // Every old snapshot is eligible. The last round leaves just this publication.
    let rounds = ids(&lake.load(c, &s)?)?.len();
    for _ in 0..rounds {
        let counts = round(c, a, lake, "backlog", Fault::None, [true, true])?;
        if counts == [1, 1] {
            break;
        }
    }
    ensure!(ids(&lake.load(c, &s)?)?.len() == 1 && ids(&lake.load(c, &t)?)?.len() == 1);
    no_change(c, a, lake, "backlog")?;
    for (name, switches) in [
        ("storage_off", [false, true]),
        ("state_off", [true, false]),
        ("both_off", [false, false]),
    ] {
        let properties = if switches[0] {
            ""
        } else {
            "WITH (maintenance_enabled=false)"
        };
        history(b, name, properties, 2)?;
        let [s, t] = lake.pair(c, &format!("{name}_mv"))?;
        if !switches[1] {
            set_state(
                c,
                lake,
                &t,
                json!({"action":"set-properties","updates":{(ENABLE):"false"}}),
            )?;
        }
        round(c, a, lake, name, Fault::None, switches)?;
        if !switches[0] {
            a.execute(format!(
                "ALTER MATERIALIZED VIEW {name}_mv SET PROPERTIES maintenance_enabled=DEFAULT"
            ))?;
            ensure!(lake.load(c, &s)?["properties"][ENABLE].is_null());
        }
        if !switches[1] {
            set_state(
                c,
                lake,
                &t,
                json!({"action":"remove-properties","removals":[ENABLE]}),
            )?;
        }
        no_change(c, a, lake, name)?;
        round(c, a, lake, name, Fault::None, [true, true])?;
    }
    for (name, fault) in [
        ("get_failure", Fault::Get),
        ("denied", Fault::Forbidden),
        ("lost", Fault::Lost),
    ] {
        history(b, name, "", 2)?;
        round(c, a, lake, name, fault, [true, true])?;
        if fault == Fault::Forbidden {
            round(c, a, lake, name, Fault::None, [true, true])?;
        }
    }
    history(b, "repeated", "WITH (partitioning=ARRAY['region'])", 2)?;
    for fault in [
        Fault::Hidden,
        Fault::Batch,
        Fault::Hidden,
        Fault::Batch,
        Fault::None,
    ] {
        round(c, a, lake, "repeated", fault, [true, true])?;
    }
    Ok(())
}

fn history(conn: &mut SqlSession, name: &str, properties: &str, rounds: usize) -> Result<()> {
    seed(conn, name, properties)?;
    for _ in 0..rounds {
        append(conn, name)?;
        terminal(&conn.execute(refresh_sql(name))?, 2)?;
    }
    Ok(())
}
fn set_state(c: &ScenarioContext, lake: &Lake<'_>, table: &str, change: Value) -> Result<Value> {
    commit_updates(
        c,
        lake.rest(),
        "ns",
        table,
        &lake.load(c, table)?,
        vec![change],
        "prepare-state-properties",
    )
}
fn no_change(
    c: &mut ScenarioContext,
    a: &mut SqlSession,
    lake: &Lake<'_>,
    name: &str,
) -> Result<()> {
    let [s, t] = lake.pair(c, &format!("{name}_mv"))?;
    let before = [lake.load(c, &s)?, lake.load(c, &t)?];
    let start = lake.relays.offset()?;
    let sql = refresh_sql(name);
    let mut incremental = a.clone();
    full(&mut incremental, false)?;
    let plan = incremental.execute(format!("EXPLAIN {sql}"))?;
    let result = require_no_change_refresh(c, &mut incremental, &sql)?;
    let log = c.handle().fe_log_contents()?;
    ensure!(
        outcomes(&log, &plan.query_id)?.is_empty() && outcomes(&log, &result.query_id)?.is_empty()
    );
    require_read_only_catalog_requests(&lake.relays.proxy.entry.control()?, start.entry)?;
    ensure!(before == [lake.load(c, &s)?, lake.load(c, &t)?]);
    Ok(())
}

fn run_fault(
    c: &mut ScenarioContext,
    a: &SqlSession,
    lake: &Lake<'_>,
    name: &str,
    table: &str,
    fault: Fault,
    old: &History,
) -> Result<StatementResult> {
    let proxy = &lake.relays.proxy;
    let entry = proxy.entry.control()?;
    let sql = refresh_sql(name);
    let original;
    let guard = match fault {
        Fault::Get => {
            let trigger = FileTrigger::create(
                &c.scenario_root()
                    .join("expiry-get/mv-refresh-at-publication-committed.trigger"),
                "token=expiry-get\n",
            )?;
            original = Original::submit(c, a, sql);
            wait_for_fe_marker(
                c,
                &original.actor,
                &format!(
                    "{} phase=publication-committed token=expiry-get",
                    novarocks_observation_markers::MV_RECOVERY_PHASE
                ),
                "wait until S has published",
            )?;
            let published = lake.load(c, table)?;
            ensure!(
                window_snapshot(&published)? != window_snapshot(&old.metadata)?
                    && published["properties"][MARKER] == old.metadata["properties"][MARKER]
            );
            publication_points(summary(&published, window_snapshot(&published)?)?)?;
            let guard = entry.arm_wire_target(
                named_view_target(CatalogWireAction::LoadTable, "ns", table),
                PublicationFault::BeforeDispatchForbidden,
            )?;
            trigger.remove()?;
            Some(guard)
        }
        Fault::Forbidden | Fault::Lost | Fault::Hidden => {
            let held = proxy.forwarding.control()?.retain_mv_commit(
                "ns",
                table,
                RetainedMvCommit::Publication,
            )?;
            original = Original::submit(c, a, sql);
            wait_for_retained_mv_commit(
                c,
                &original.actor,
                &held,
                "hold original S before installing the expiry fault",
            )?;
            let guard = if fault == Fault::Hidden {
                entry.arm_next_for_table(
                    "table-commit",
                    "after-commit-before-response-hide-table-load",
                    "ns",
                    table,
                )?
            } else {
                entry.arm_wire_target(
                    named_view_target(CatalogWireAction::CommitTable, "ns", table),
                    if fault == Fault::Forbidden {
                        PublicationFault::BeforeDispatchForbidden
                    } else {
                        PublicationFault::AfterCommitBeforeResponse
                    },
                )?
            };
            held.finish()?;
            Some(guard)
        }
        Fault::None | Fault::Batch => {
            if fault == Fault::Batch {
                lake.relays.objects.deny_delete_batch(old.data.clone())?;
            }
            original = Original::submit(c, a, sql);
            None
        }
    };
    let result = original.finish(c);
    lake.relays.objects.clear_delete_fault();
    let cleanup = (|| {
        if let Some(guard) = guard {
            let observed = guard.finish()?;
            if let Ok(r) = &result {
                save(c, &format!("{}-fault", r.query_id), observed.trace())?;
            }
            if fault == Fault::Hidden {
                ensure!(
                    observed
                        .summary()
                        .contains("table-load-withheld-after-response-loss")
                );
            }
        }
        Ok(())
    })();
    let result = with_cleanup(result, cleanup)?;
    await_coordinator_local_exit(c, "release original REFRESH after expiry")?;
    Ok(result)
}

fn round(
    c: &mut ScenarioContext,
    a: &mut SqlSession,
    lake: &Lake<'_>,
    name: &str,
    fault: Fault,
    enabled: [bool; 2],
) -> Result<[usize; 2]> {
    let [s, t] = lake.pair(c, &format!("{name}_mv"))?;
    append(a, name)?;
    let before = [
        History::capture(c, lake, &s)?,
        History::capture(c, lake, &t)?,
    ];
    let start = lake.relays.offset()?;
    let result = run_fault(c, a, lake, name, &s, fault, &before[0])?;
    let trace = lake.relays.trace(start)?;
    let after = [
        History::capture(c, lake, &s)?,
        History::capture(c, lake, &t)?,
    ];
    let log = c.handle().fe_log_contents()?;
    let results = outcomes(&log, &result.query_id)?;
    save(
        c,
        &format!("{}-delta", result.query_id),
        &json!({"case":name,"fault":format!("{fault:?}"),"before":before,"after":after,"trace":trace,"results":results}),
    )?;
    ensure!(
        results.len() == 2
            && results[0]["role"] == "storage"
            && results[1]["role"] == "state"
            && results[0]["cutoff_ms"] == results[1]["cutoff_ms"],
        "missing ordered outcomes: {results:?}"
    );
    ensure!(
        trace.commits(&s, RetainedMvCommit::Publication).len() == 1
            && trace.commits(&t, RetainedMvCommit::AggregateState).len() == 1
    );
    let publication = trace.commits(&s, RetainedMvCommit::Publication)[0];
    complete(&trace.entry, publication.request_id)?;
    let mut counts = [0; 2];
    for (i, table) in [&s, &t].into_iter().enumerate() {
        let old = &before[i];
        let new = &after[i];
        let output = &results[i];
        let outcome = if i == 0 { fault } else { Fault::None };
        let is_on = old.metadata["properties"][ENABLE] != "false";
        ensure!(is_on == enabled[i] && new.metadata["table-uuid"] == old.metadata["table-uuid"]);
        ensure!(
            output["table"] == *table
                && output["catalog"] == CATALOG
                && output["namespace"] == "ns"
                && output["max_snapshots_to_expire"] == 3,
            "unexpected target: {output}"
        );
        let old_ids = ids(&old.metadata)?;
        let new_ids = ids(&new.metadata)?;
        let added = new_ids
            .difference(&old_ids)
            .copied()
            .collect::<BTreeSet<_>>();
        let removed = old_ids
            .difference(&new_ids)
            .copied()
            .collect::<BTreeSet<_>>();
        counts[i] = new_ids.len();
        let kind = if i == 0 {
            RetainedMvCommit::Publication
        } else {
            RetainedMvCommit::AggregateState
        };
        let Event::Received {
            mv_commit: Some(commit),
            ..
        } = &trace.commits(table, kind)[0].event
        else {
            bail!("missing original commit")
        };
        let selected = commit.new_main_snapshot.context("missing new main")?;
        let expected = BTreeSet::from([selected]);
        if i == 0 {
            let publication = commit
                .publication_snapshot
                .as_ref()
                .context("expected one S publication")?;
            ensure!(
                publication.snapshot_id == selected
                    && publication.parent == Some(window_snapshot(&old.metadata)?)
                    && publication.operation == "overwrite"
            );
        }
        ensure!(
            added == expected
                && old_ids.len() + added.len() == new_ids.len() + removed.len()
                && added.contains(&window_snapshot(&new.metadata)?)
        );
        if !is_on {
            closed(&log, output, table, &trace, old, new)?;
            continue;
        }
        ensure!(
            output["conclusion"] == outcome.conclusion(),
            "unexpected conclusion: {output}"
        );
        let cutoff = output["cutoff_ms"].as_i64().context("missing cutoff")?;
        ensure!(
            old.metadata["snapshots"]
                .as_array()
                .context("missing old history")?
                .iter()
                .all(|r| r["timestamp-ms"].as_i64().is_some_and(|t| t < cutoff))
        );
        let expected = old_ids.len().min(3);
        let applied = !matches!(outcome, Fault::Get | Fault::Forbidden);
        ensure!(
            removed.len() == if applied { expected } else { 0 },
            "wrong removal count for {table}: {removed:?}"
        );
        let plan = if outcome == Fault::Get {
            None
        } else {
            Some(expected)
        };
        preparation(
            &log,
            output,
            if outcome == Fault::Get {
                "load_failed"
            } else {
                "updates"
            },
            plan,
        )?;
        let known = applied && outcome != Fault::Hidden;
        ensure!(
            output["planned_removed_snapshots"] == if known { json!(expected) } else { json!("") }
        );
        verify_requests(
            &trace,
            table,
            publication.request_id,
            outcome,
            new,
            &removed,
            output,
        )?;
        let failed = if outcome == Fault::Batch {
            rejected_batch(&trace, old, new, output)?
        } else {
            BTreeSet::new()
        };
        let reports = events(&log, RECLAIMED)?
            .into_iter()
            .filter(|r| r["operation_id"] == output["operation_id"])
            .collect::<Vec<_>>();
        ensure!(
            reports.len() == usize::from(known),
            "unexpected reclamation report: {reports:?}"
        );
        if known {
            ensure!(
                reports[0]["failed_files"] == failed.len()
                    && reports[0]["deleted_files"] == output["deleted_files"]
                    && reports[0]["failed_files"] == output["failed_files"]
            );
        }
        old.check_files(new, !known, &failed)?;
    }
    verify_rows(a, name, &after[0].metadata, &after[1].metadata)?;
    Ok(counts)
}

fn verify_requests(
    trace: &Trace,
    table: &str,
    publication: u64,
    fault: Fault,
    new: &History,
    removed: &BTreeSet<i64>,
    output: &Value,
) -> Result<()> {
    let reads = trace
        .reads(table)?
        .into_iter()
        // Publication and rewrite reconciliation can still read refs here.
        // Only a complete history load may prepare or verify expiration.
        .filter(|(id, all)| *id > publication && *all)
        .collect::<Vec<_>>();
    let posts = expiry(&trace.entry, table);
    let forwarded = expiry(&trace.forwarding, table);
    let first = reads.first().context("missing maintenance All")?;
    if fault == Fault::Get {
        ensure!(posts.is_empty() && forwarded.is_empty() && reads.len() == 1);
        ensure!(matches!(
            exchange(&trace.entry, first.0).as_slice(),
            [
                Event::Received { .. },
                Event::ClientResponse { status: 403 }
            ]
        ));
        return Ok(());
    }
    complete(&trace.entry, first.0)?;
    let [post] = posts.as_slice() else {
        bail!("expected one expiry POST: {posts:?}")
    };
    let id = post.request_id;
    let changes = post.expiry.as_ref().context("missing expiry")?;
    ensure!(
        id > first.0
            && reads.iter().filter(|(read, _)| *read < id).count() == 1
            && changes.table_uuid
                == new.metadata["table-uuid"]
                    .as_str()
                    .context("missing UUID")?
            && changes.main == window_snapshot(&new.metadata)?
    );
    let events = exchange(&trace.entry, id);
    if fault == Fault::Forbidden {
        ensure!(
            forwarded.is_empty()
                && reads.len() == 1
                && matches!(
                    events.as_slice(),
                    [
                        Event::Received { .. },
                        Event::ClientResponse { status: 403 }
                    ]
                )
        );
        return Ok(());
    }
    ensure!(forwarded.len() == 1 && post.expiry == forwarded[0].expiry);
    complete(&trace.forwarding, forwarded[0].request_id)?;
    let marker = new.metadata["properties"][MARKER]
        .as_str()
        .context("missing maintenance marker")?;
    let operation: Value = serde_json::from_str(marker)?;
    ensure!(
        changes.removed_snapshots == *removed
            && changes.marker_sha256 == format!("{:x}", Sha256::digest(marker))
            && operation["operation_id_hex"] == output["operation_id"]
    );
    if matches!(fault, Fault::Lost | Fault::Hidden) {
        ensure!(
            events
                .iter()
                .filter(|r| matches!(r, Event::Forwarded))
                .count()
                == 1
                && events.iter().any(|r| matches!(
                    r,
                    Event::DownstreamResponseSuppressed { status: 200..=299 }
                ))
                && matches!(
                    events.last(),
                    Some(Event::ClientResponse { status: 500..=599 })
                )
        );
        let verification = reads
            .iter()
            .find(|(read, _)| *read > id)
            .context("missing original verification GET")?;
        if fault == Fault::Hidden {
            ensure!(
                reads
                    .iter()
                    .filter(|(read, _)| *read > id)
                    .all(|(read, _)| !exchange(&trace.entry, *read)
                        .iter()
                        .any(|r| matches!(r, Event::Forwarded)))
            );
            let location = new.metadata["location"]
                .as_str()
                .context("missing storage location")?;
            let directory = format!("{}/", location.trim_end_matches('/'));
            let path = directory
                .strip_prefix("s3:")
                .context("missing object bucket")?
                .trim_start_matches('/');
            ensure!(
                !trace.objects.iter().any(|r| match r.operation {
                    S3Operation::Delete => r.object_path.trim_start_matches('/').starts_with(path),
                    S3Operation::DeleteObjects =>
                        r.delete_objects.iter().any(|s| s.starts_with(&directory)),
                    _ => false,
                }),
                "unknown S outcome issued an object deletion"
            );
        } else {
            complete(&trace.entry, verification.0)?;
        }
    } else {
        complete(&trace.entry, id)?;
    }
    Ok(())
}
fn rejected_batch(
    trace: &Trace,
    old: &History,
    new: &History,
    output: &Value,
) -> Result<BTreeSet<String>> {
    let rejected = trace
        .objects
        .iter()
        .filter(|e| e.refused_before_forwarding)
        .collect::<Vec<_>>();
    let [batch] = rejected.as_slice() else {
        bail!("expected one real refused batch: {rejected:?}")
    };
    ensure!(
        batch.status == Some(403)
            && batch.operation == S3Operation::DeleteObjects
            && !batch.upstream_response_complete
    );
    let failed = batch
        .delete_objects
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    ensure!(
        failed.len() >= 2
            && failed.is_subset(&old.data)
            && failed.is_disjoint(&new.data)
            && failed.is_subset(&new.table_files)
            && output["failed_files"] == failed.len()
    );
    ensure!(!old.manifests.is_subset(&new.manifests) && !old.lists.is_subset(&new.lists));
    ensure!(
        trace
            .objects
            .iter()
            .filter(|r| r.delete_objects.iter().any(|name| failed.contains(name)))
            .count()
            == 1
    );
    Ok(failed)
}

fn progress(
    c: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    lake: &Lake<'_>,
) -> Result<()> {
    full(a, false)?;
    history(b, "progress", "", 2)?;
    let [s, t] = lake.pair(c, "progress_mv")?;
    let old = lake.load(c, &t)?;
    let source = lake.load(c, "progress_source")?;
    let compacted = compact_table_at(
        c,
        lake.fixture,
        "ns",
        "progress_source",
        window_snapshot(&source)?,
        "region",
        None,
    )?;
    let start = lake.relays.offset()?;
    let result = a.execute(refresh_sql("progress"))?;
    let trace = lake.relays.trace(start)?;
    let current = lake.load(c, &s)?;
    let state = lake.load(c, &t)?;
    save(
        c,
        "progress",
        &json!({"trace":trace,"result":current,"prior":old,"state":state,"compaction":compacted}),
    )?;
    terminal(&result, 0)?;
    ensure!(
        trace
            .commits(&t, RetainedMvCommit::AggregateState)
            .is_empty()
            && trace.commits(&s, RetainedMvCommit::Publication).len() == 1
    );
    ensure!(
        publication_points(summary(&current, window_snapshot(&current)?)?)?
            == (window_snapshot(&old)?, compacted.after)
    );
    let log = c.handle().fe_log_contents()?;
    let removed = committed(&log, &result.query_id, &t, &state, &trace.entry)?;
    ensure!(
        removed
            == ids(&old)?
                .difference(&ids(&state)?)
                .copied()
                .collect::<BTreeSet<_>>()
    );
    verify_rows(a, "progress", &current, &state)?;
    no_change(c, a, lake, "progress")?;

    // One more source-only step with a single T head exercises a computed
    // empty plan, independently of the uncomputed disabled case.
    let source = lake.load(c, "progress_source")?;
    compact_table_at(
        c,
        lake.fixture,
        "ns",
        "progress_source",
        window_snapshot(&source)?,
        "region",
        None,
    )?;
    let result = a.execute(refresh_sql("progress"))?;
    terminal(&result, 0)?;
    let log = c.handle().fe_log_contents()?;
    let results = outcomes(&log, &result.query_id)?;
    ensure!(
        results.len() == 2
            && results[1]["table"] == t
            && results[1]["conclusion"] == "no_op"
            && results[1]["planned_removed_snapshots"] == ""
    );
    preparation(&log, &results[1], "no_updates", Some(0))?;
    ensure!(state == lake.load(c, &t)?);

    b.execute("CREATE TABLE projection_source(k VARCHAR,v BIGINT) WITH (format_version=3)")?;
    // As in iceberg_ivm_empty_delta_metadata_only, leave an unchanged
    // file large enough to make incremental evaluation preferable.
    b.execute("INSERT INTO projection_source SELECT to_hex(sha256(to_utf8(CAST(id AS VARCHAR)))), -id FROM TABLE(sequence(1, 196608)) AS cold(id)")?;
    b.execute("INSERT INTO projection_source VALUES ('east',10),('quiet',-1)")?;
    b.execute(
        "CREATE MATERIALIZED VIEW projection_mv AS SELECT k,v FROM projection_source WHERE v>0",
    )?;
    b.execute(refresh_sql("projection"))?;
    let table = lake.storage(c, "projection_mv")?;
    let old = History::capture(c, lake, &table)?;
    a.execute("INSERT INTO projection_source VALUES ('ignored',-1)")?;
    a.execute("DELETE FROM projection_source WHERE k='quiet'")?;
    let plan = mv_text_lines(&a.execute("EXPLAIN REFRESH MATERIALIZED VIEW projection_mv")?)?;
    ensure!(
        plan.iter()
            .any(|(line,)| line.contains("MV refresh: ContentLocate")),
        "unexpected filtered projection strategy {plan:?}"
    );
    let endpoint = window_snapshot(&lake.load(c, "projection_source")?)?;
    let start = lake.relays.offset()?;
    let result = a.execute(refresh_sql("projection"))?;
    terminal(&result, 0)?;
    let trace = lake.relays.trace(start)?;
    let after = History::capture(c, lake, &table)?;
    let log = c.handle().fe_log_contents()?;
    ensure!(old.data == after.data && outcomes(&log, &result.query_id)?.len() == 1);
    committed(
        &log,
        &result.query_id,
        &table,
        &after.metadata,
        &trace.entry,
    )?;
    ensure!(
        a.execute("SELECT k,v FROM projection_mv")?.rows
            == a.execute(format!(
                "SELECT k,v FROM projection_source FOR VERSION AS OF {endpoint} WHERE v>0"
            ))?
            .rows
    );
    let start = lake.relays.offset()?;
    let result = require_no_change_refresh(c, a, &refresh_sql("projection"))?;
    require_read_only_catalog_requests(&lake.relays.proxy.entry.control()?, start.entry)?;
    ensure!(outcomes(&c.handle().fe_log_contents()?, &result.query_id)?.is_empty());
    Ok(())
}

fn manual_batch(c: &mut ScenarioContext, a: &mut SqlSession, lake: &Lake<'_>) -> Result<()> {
    a.execute(format!(
        "SET SESSION {CATALOG}.expire_snapshots_min_retention='0s'"
    ))?;
    a.execute("CREATE TABLE manual_orders(region VARCHAR,amount BIGINT) WITH (format_version=3)")?;
    for region in ["east", "west"] {
        a.execute(format!("INSERT INTO manual_orders VALUES ('{region}',7)"))?;
    }
    let old = History::capture(c, lake, "manual_orders")?;
    compact_table_at(
        c,
        lake.fixture,
        "ns",
        "manual_orders",
        window_snapshot(&old.metadata)?,
        "region",
        None,
    )?;
    let start = lake.relays.offset()?;
    lake.relays.objects.deny_delete_batch(old.data.clone())?;
    let result=a.execute("ALTER TABLE manual_orders EXECUTE expire_snapshots(retention_threshold=>'0s',retain_last=>1)");
    lake.relays.objects.clear_delete_fault();
    let result = result?;
    await_coordinator_local_exit(c, "release manual expiry with a failed delete batch")?;
    let trace = lake.relays.trace(start)?;
    let new = History::capture(c, lake, "manual_orders")?;
    save(
        c,
        "manual-batch",
        &json!({"query":result.query_id,"trace":trace,"before":old,"after":new}),
    )?;
    ensure!(ids(&new.metadata)?.len() == 1 && expiry(&trace.entry, "manual_orders").len() == 1);
    let denied = trace
        .objects
        .iter()
        .filter(|o| o.refused_before_forwarding)
        .collect::<Vec<_>>();
    ensure!(
        denied.len() == 1
            && !denied[0].upstream_response_complete
            && denied[0]
                .delete_objects
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                == old.data
            && old.data.len() >= 2
    );
    old.check_files(&new, false, &old.data)
}

fn authorization(c: &mut ScenarioContext, a: &mut SqlSession, lake: &Lake<'_>) -> Result<()> {
    append(a, "delegated")?;
    let [s, t] = lake.pair(c, "delegated_mv")?;
    let before = [lake.load(c, &s)?, lake.load(c, &t)?];
    let configure = |root: &Path, launch: &mut ScenarioLaunchConfig| -> Result<()> {
        let rules = root.join("refresh-access.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({
                "system_information":[{"user":"novarocks-test","allow":["read"]}],
                "tables":[
                    {"user":"scheduler|no_source","schema":"ns","table":"delegated_mv","privileges":["UPDATE"]},
                    {"user":"scheduler|no_target","schema":"ns","table":"delegated_source","privileges":["SELECT"]},
                    {"user":"admin|novarocks-test","privileges":["SELECT","GRANT_SELECT","INSERT","DELETE","UPDATE","OWNERSHIP"]}
                ],"procedures":[]
            }))?,
        )?;
        let path = root.join("refresh-access.properties");
        fs::write(
            &path,
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                rules.display()
            ),
        )?;
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "access-control.config-files",
            path.display().to_string(),
        );
        Ok(())
    };
    lake.with_peer(c, "expiry-auth", 3, configure, |c, _, peer, other| {
        let sql = format!("REFRESH MATERIALIZED VIEW {CATALOG}.ns.delegated_mv");
        let start = other.offset()?;
        for user in ["no_source", "no_target"] {
            let mut session = SqlSession::new(user, peer.runtime().fe_trino_port, c.deadline())?;
            let error = session
                .execute(&sql)
                .expect_err("refresh without one of its grants");
            ensure!(mv_public_error(&error)?.error_name == "PERMISSION_DENIED");
        }
        ensure!(before == [lake.load(c, &s)?, lake.load(c, &t)?]);
        require_read_only_catalog_requests(&other.proxy.entry.control()?, start.entry)?;
        ensure!(events(&peer.fe_log_contents()?, FINAL)?.is_empty());
        let mut session = SqlSession::new("scheduler", peer.runtime().fe_trino_port, c.deadline())?;
        let error = session
            .execute(format!(
                "ALTER MATERIALIZED VIEW {CATALOG}.ns.delegated_mv EXECUTE expire_snapshots"
            ))
            .expect_err("scheduler cannot run public maintenance");
        ensure!(mv_public_error(&error)?.error_name == "PERMISSION_DENIED");
        let start = other.offset()?;
        let result = session.execute(sql)?;
        let trace = other.trace(start)?;
        let after = [lake.load(c, &s)?, lake.load(c, &t)?];
        let log = peer.fe_log_contents()?;
        for (i, name) in [&s, &t].into_iter().enumerate() {
            let removed = committed(&log, &result.query_id, name, &after[i], &trace.entry)?;
            ensure!(
                removed
                    == ids(&before[i])?
                        .difference(&ids(&after[i])?)
                        .copied()
                        .collect::<BTreeSet<_>>()
            );
        }
        save(
            c,
            "delegated",
            &json!({"before":before,"after":after,"trace":trace,"query":result.query_id}),
        )?;
        verify_rows(a, "delegated", &after[0], &after[1])
    })
}

fn rewrite(conn: &mut SqlSession, name: &str, hit: bool) -> Result<()> {
    let plan = mv_text_lines(&conn.execute(format!(
        "EXPLAIN SELECT region,SUM(amount) FROM {name}_source GROUP BY region"
    ))?)?;
    ensure!(
        plan.iter()
            .any(|(line,)| line.contains(&format!("rewritten with mv: {name}_mv")))
            == hit,
        "unexpected rewrite choice {plan:?}"
    );
    Ok(())
}

fn missing_carrier(
    c: &mut ScenarioContext,
    a: &mut SqlSession,
    lake: &Lake<'_>,
    name: &str,
    mode: &str,
) -> Result<()> {
    let view = format!("{name}_mv");
    let sql = refresh_sql(name);
    a.execute(format!(
        "CREATE TABLE {name}_source(region VARCHAR,amount DECIMAL(20,0)) WITH (format_version=3)"
    ))?;
    a.execute(format!(
        "INSERT INTO {name}_source VALUES ('east',10),('west',20)"
    ))?;
    a.execute(format!("CREATE MATERIALIZED VIEW {view} GRACE PERIOD INTERVAL '0' SECOND WHEN STALE {mode} WITH (maintenance_enabled=false) AS SELECT region,COUNT(*) AS n,SUM(amount) AS total FROM {name}_source GROUP BY region"))?;
    full(a, true)?;
    a.execute(&sql)?;
    append(a, name)?;
    a.execute(&sql)?;
    full(a, false)?;
    let [s, t] = lake.pair(c, &view)?;
    let metadata = lake.load(c, &s)?;
    let p = window_snapshot(&metadata)?;
    let (_, source) = publication_points(summary(&metadata, p)?)?;
    let expected=a.execute(format!("SELECT region,COUNT(*),SUM(amount) FROM {name}_source FOR VERSION AS OF {source} GROUP BY region ORDER BY region"))?;
    let read = format!("SELECT region,n,total FROM {view} ORDER BY region");
    let r = compact_table_at(c, lake.fixture, "ns", &s, p, "region", None)?.after;
    let compacted = lake.load(c, &s)?;
    let top = summary(&compacted, r)?;
    ensure!(
        top["operation"] == "replace"
            && top[wire::RECORD].is_null()
            && top[REFRESH_STATE].is_null()
    );
    a.execute(format!("ALTER MATERIALIZED VIEW {view} EXECUTE expire_snapshots(retention_threshold=>'0s', retain_last=>1)"))?;
    let retained = lake.load(c, &s)?;
    ensure!(
        window_snapshot(&retained)? == r
            && ids(&retained)? == BTreeSet::from([p, r])
            && summary(&retained, p)? == summary(&metadata, p)?
    );
    a.execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;
    let start = lake.relays.objects.events().len();
    ensure!(a.execute(&read)?.rows == expected.rows);
    let io = lake.relays.objects.events();
    ensure!(
        !private_aggregate::data_requests(&io[start..], &retained, S3Operation::Get)?.is_empty()
    );
    rewrite(a, name, true)?;
    let broken = commit_updates(
        c,
        lake.rest(),
        "ns",
        &s,
        &retained,
        vec![json!({"action":"remove-snapshots","snapshot-ids":[p]})],
        "remove-current-carrier",
    )?;
    ensure!(window_snapshot(&broken)? == r && !ids(&broken)?.contains(&p));
    if mode == "FAIL" {
        let error = a
            .execute(&read)
            .expect_err("missing carrier must fail closed");
        ensure!(
            mv_public_error(&error)?.error_name == "VIEW_IS_STALE",
            "unexpected error: {error:?}"
        );
    } else {
        ensure!(a.execute(&read)?.rows == expected.rows);
    }
    rewrite(a, name, false)?;
    ensure!(broken == lake.load(c, &s)?);
    let start = lake.relays.offset()?;
    terminal(&a.execute(&sql)?, 2)?;
    let trace = lake.relays.trace(start)?;
    let current = lake.load(c, &s)?;
    let head = window_snapshot(&current)?;
    private_aggregate_concurrent::verify_result_topology(
        &current,
        r,
        head,
        private_aggregate_concurrent::ResultPublicationShape::Full,
    )?;
    ensure!(trace.commits(&s, RetainedMvCommit::Publication).len() == 1);
    verify_rows(a, name, &current, &lake.load(c, &t)?)?;
    CapturedStorage::capture(c, lake.rest(), &view)?.assert_aggregate_rows(
        c,
        &StorageRowOracle::new(lake.fixture),
        &current,
        "n",
        &[("east", 2, 17), ("west", 1, 20)],
        name,
    )?;
    rewrite(a, name, true)?;
    a.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    save(
        c,
        name,
        &json!({"before":retained,"missing":broken,"recovered":current,"trace":trace}),
    )
}

fn log_policy(c: &mut ScenarioContext, a: &mut SqlSession, lake: &Lake<'_>) -> Result<()> {
    seed(a, "policy", &format!("WITH ({})", properties(false, 4)))?;
    a.execute(refresh_sql("policy"))?;
    let [s, t] = lake.pair(c, "policy_mv")?;
    let original = lake.load(c, &s)?;
    let state = lake.load(c, &t)?;
    ensure!(
        original["properties"][DELETE] == "false"
            && original["properties"][MAX] == "4"
            && state["properties"][DELETE] == "true"
            && state["properties"][MAX].is_null()
    );
    let edited = set_state(
        c,
        lake,
        &t,
        json!({"action":"set-properties","updates":{(DELETE):"false",(MAX):"5"}}),
    )?;
    for (props, expected_max, expected_delete) in [
        (
            format!("WITH (extra_properties=MAP(ARRAY['{MAX}'],ARRAY['3']))"),
            "3",
            "false",
        ),
        (String::new(), "3", "false"),
        (
            format!("WITH (extra_properties=MAP(ARRAY['{DELETE}'],ARRAY['true']))"),
            "3",
            "true",
        ),
    ] {
        a.execute(format!("CREATE OR REPLACE MATERIALIZED VIEW policy_mv GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL {props} AS SELECT region,COUNT(*) AS n,SUM(amount) AS total FROM policy_source GROUP BY region"))?;
        let current = lake.load(c, &s)?;
        ensure!(
            current["table-uuid"] == original["table-uuid"]
                && current["properties"][DELETE] == expected_delete
                && current["properties"][MAX] == expected_max
                && lake.load(c, &t)? == edited
        );
    }
    a.execute(format!(
        "ALTER MATERIALIZED VIEW policy_mv SET PROPERTIES {}",
        properties(false, 2)
    ))?;
    let altered = lake.load(c, &s)?;
    ensure!(altered["properties"][DELETE] == "false" && altered["properties"][MAX] == "2");
    // Keep the new extremum eligible for signed maintenance so replacing
    // the definition exercises schema and policy changes on the same T.
    a.execute("CREATE OR REPLACE MATERIALIZED VIEW policy_mv AS SELECT region,COUNT(*) AS n,SUM(amount) AS total, MAX(CAST(amount AS BIGINT)) AS peak FROM policy_source GROUP BY region")?;
    let reset = lake.load(c, &s)?;
    let previous = lake.load(c, &t)?;
    a.execute("EXPLAIN REFRESH MATERIALIZED VIEW policy_mv")?;
    ensure!(lake.load(c, &s)? == reset && previous == lake.load(c, &t)?);
    // Restore only S's physical schema, leaving the current public definition
    // and its result binding in place. REFRESH must reset S before publishing.
    ensure!(reset["current-schema-id"] != original["current-schema-id"]);
    let drift = commit_updates(
        c,
        lake.rest(),
        "ns",
        &s,
        &reset,
        vec![json!({"action":"set-current-schema","schema-id":original["current-schema-id"]})],
        "restore-prior-physical-schema",
    )?;
    ensure!(
        drift["current-schema-id"] == original["current-schema-id"]
            && drift["current-snapshot-id"] == reset["current-snapshot-id"]
            && drift["properties"][DELETE] == "false"
            && drift["properties"][MAX] == "2"
    );
    let start = lake.relays.offset()?;
    a.execute(refresh_sql("policy"))?;
    let trace = lake.relays.trace(start)?;
    let current = lake.load(c, &s)?;
    let changed = lake.load(c, &t)?;
    save(
        c,
        "log-policy",
        &json!({"original":original,"edited":edited,"altered":altered,"reset":reset,"before":previous,"drift":drift,"trace":trace,"result":current,"state":changed}),
    )?;
    let resets = trace
        .entry
        .iter()
        .filter(|r| target(r, &s, CatalogWireAction::ResetStorage))
        .collect::<Vec<_>>();
    let publications = trace.commits(&s, RetainedMvCommit::Publication);
    let ([reset], [publication]) = (resets.as_slice(), publications.as_slice()) else {
        bail!("missing the result reset or its subsequent publication")
    };
    ensure!(reset.request_id < publication.request_id);
    complete(&trace.entry, reset.request_id)?;
    complete(&trace.entry, publication.request_id)?;
    ensure!(
        current["table-uuid"] == original["table-uuid"]
            && current["current-schema-id"] != drift["current-schema-id"]
            && current["properties"][DELETE] == "false"
            && current["properties"][MAX] == "2"
    );
    ensure!(
        changed["table-uuid"] == edited["table-uuid"]
            && changed["current-schema-id"] != edited["current-schema-id"]
            && changed["properties"][MAX] == "5"
            && changed["properties"][DELETE] == "true"
    );
    Ok(())
}
