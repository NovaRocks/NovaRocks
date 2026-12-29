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

pub(super) mod join_vector;
mod partition_isolation;
pub(super) mod rewrite_oracle;

use super::private_aggregate::{publication_points, state_binding, summary};
use super::*;
use crate::scenarios::mv_uea7_documents::{
    commit_updates,
    wire::{RECORD, aggregate_state_evidence, proto_fields, record},
};
use novarocks_cluster_harness::{
    mv_snapshot_oracle::{
        RefreshState, SourceState, compact_publication, ordered_source_states_sha256,
    },
    publication_catalog::{
        AggregateStateUpdate, CatalogRequestEvent, CatalogRequestObservation, FullRefreshStages,
        MvCommitObservation,
    },
    s3_write_fault::{S3Operation, S3WriteEvent},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const CATALOG: &str = "system_mv_concurrent";
const STATE_RECORD: &str = "novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state";
const COLD_ROWS: i64 = 196_608;
const C_BASIS_CASES: [(&str, i64); 2] = [("c_plus7", 7), ("c_plus30", 30)];

pub(super) fn state_basis_test_grants(
    root: &Path,
) -> Result<Vec<novarocks_dev_controls::session::DomainGrant>> {
    C_BASIS_CASES
        .iter()
        .map(|(label, _)| {
            let directory = root.join(format!("aggregate-{label}-gate"));
            fs::create_dir_all(&directory)?;
            control_plan::recovery(
                label,
                CATALOG,
                "ns",
                &format!("aggregate_race_{label}_mv"),
                "aggregate-state-observed",
                label,
                &directory,
            )
        })
        .collect()
}

pub(super) struct Actor<'a> {
    pub user: String,
    pub port: u16,
    pub proxy: &'a FixtureControl,
    pub object_events: &'a dyn Fn() -> Result<Vec<S3WriteEvent>>,
}

impl Actor<'_> {
    fn start(&self, target: &str, context: &ScenarioContext) -> JoinedSqlResult {
        spawn_refresh(
            self.user.clone(),
            self.port,
            CATALOG,
            target,
            context.deadline(),
        )
    }

    fn offset(&self) -> Result<Offset> {
        Ok(Offset {
            catalog: self.proxy.request_observations()?.len(),
            objects: (self.object_events)()?.len(),
        })
    }

    fn trace(&self, offset: Offset) -> Result<Trace> {
        Ok(Trace {
            catalog: self.proxy.request_observations()?.split_off(offset.catalog),
            objects: (self.object_events)()?.split_off(offset.objects),
        })
    }
}

#[derive(Clone, Copy)]
struct Offset {
    catalog: usize,
    objects: usize,
}

#[derive(serde::Serialize)]
struct Trace {
    catalog: Vec<CatalogRequestObservation>,
    objects: Vec<S3WriteEvent>,
}

struct Race {
    source: String,
    source_uuid: String,
    target: String,
    storage: String,
    state: String,
    state_uuid: String,
    source_endpoint: i64,
    original_s: i64,
    original_t: i64,
    cold_key: &'static str,
    cold_files: BTreeSet<String>,
}

impl Race {
    fn prepare(
        context: &mut ScenarioContext,
        setup: &mut SqlSession,
        rest: &str,
        actor: &Actor<'_>,
        label: &str,
    ) -> Result<Self> {
        let mut race = Self::prepare_baseline(context, setup, rest, actor, label, "west")?;
        race.source_endpoint = race.append(context, setup, rest, 30)?;
        Ok(race)
    }

    fn prepare_baseline(
        context: &mut ScenarioContext,
        setup: &mut SqlSession,
        rest: &str,
        actor: &Actor<'_>,
        label: &str,
        cold_key: &'static str,
    ) -> Result<Self> {
        let source = format!("aggregate_race_{label}_source");
        let target = format!("aggregate_race_{label}_mv");
        let source_sql = qualified(&source);
        let target_sql = qualified(&target);
        select_catalog_and_database(context, setup, CATALOG)?;
        execute(
            context,
            setup,
            "create an independent aggregate race source",
            &format!(
                "CREATE TABLE {source_sql} (region VARCHAR, amount DECIMAL(20,0)) WITH (format_version=3)"
            ),
        )?;
        let offset = actor.offset()?;
        execute(
            context,
            setup,
            "write the unchanged historical source files",
            &format!(
                "INSERT INTO {source_sql} SELECT '{cold_key}', mod(id, 8191) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(id)"
            ),
        )?;
        let cold_metadata = load_metadata(context, rest, "ns", &source)?;
        let source_uuid = cold_metadata["table-uuid"]
            .as_str()
            .context("source has no UUID")?
            .to_owned();
        let cold_files = data_writes(&actor.trace(offset)?.objects, &cold_metadata)?;
        ensure!(
            !cold_files.is_empty(),
            "actor object relay did not see the controlled historical insert"
        );
        for sql in [
            format!("INSERT INTO {source_sql} VALUES ('east', 10), ('east', 20)"),
            format!(
                "CREATE MATERIALIZED VIEW {target_sql} GRACE PERIOD INTERVAL '0' SECOND AS SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM {source_sql} GROUP BY region"
            ),
            format!("REFRESH MATERIALIZED VIEW {target_sql}"),
        ] {
            execute(
                context,
                setup,
                "prepare the exact S and T predecessor",
                &sql,
            )?;
        }
        let storage = current_mv_storage_name(context, rest, "ns", &target)?;
        let result = load_metadata(context, rest, "ns", &storage)?;
        let original_s = window_snapshot(&result)?;
        let (state, state_uuid) = state_binding(&result)?;
        let original_t = window_snapshot(&load_metadata(context, rest, "ns", &state)?)?;
        let (published_t, source_endpoint) = publication_points(summary(&result, original_s)?)?;
        ensure!(published_t == original_t);
        Ok(Self {
            source,
            source_uuid,
            target,
            storage,
            state,
            state_uuid,
            source_endpoint,
            original_s,
            original_t,
            cold_key,
            cold_files,
        })
    }

    fn append(
        &self,
        context: &mut ScenarioContext,
        writer: &mut SqlSession,
        rest: &str,
        amount: i64,
    ) -> Result<i64> {
        execute(
            context,
            writer,
            "append one separately stored source change",
            &format!(
                "INSERT INTO {} VALUES ('east', {amount})",
                qualified(&self.source)
            ),
        )?;
        window_snapshot(&load_metadata(context, rest, "ns", &self.source)?)
    }

    fn drop(&self, context: &mut ScenarioContext, conn: &mut SqlSession, rest: &str) -> Result<()> {
        execute(
            context,
            conn,
            "drop the raced MV",
            &format!("DROP MATERIALIZED VIEW {}", qualified(&self.target)),
        )?;
        ensure!(
            load_metadata(context, rest, "ns", &self.state).is_err(),
            "owned private T remains after DROP"
        );
        execute(
            context,
            conn,
            "drop the independent race source",
            &format!("DROP TABLE {}", qualified(&self.source)),
        )
    }
}

fn qualified(table: &str) -> String {
    format!("{CATALOG}.ns.{table}")
}

fn write_json(context: &ScenarioContext, name: &str, value: &impl serde::Serialize) -> Result<()> {
    fs::write(
        context.scenario_root().join(format!("{name}.json")),
        serde_json::to_vec_pretty(value)?,
    )?;
    Ok(())
}

pub(super) fn verify_state_commit_races(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    oracle: (&str, &StorageRowOracle),
    actor_a_route: (Actor<'_>, &FixtureControl),
    actor_b_route: (Actor<'_>, &FixtureControl),
    object_exists: &dyn Fn(&str) -> Result<bool>,
) -> Result<()> {
    let (rest, _) = oracle;
    let (mut actor_a, forwarding_a) = actor_a_route;
    let (actor_b, forwarding_b) = actor_b_route;
    a.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    b.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    verify_calibration(context, a, b, rest, &actor_a, &actor_b)?;
    verify_known_race(context, a, b, rest, &actor_a, &actor_b, "a_first")?;
    verify_known_race(context, b, a, rest, &actor_b, &actor_a, "b_first")?;
    verify_unknown_race(
        context,
        a,
        b,
        rest,
        (&actor_a, forwarding_a),
        &actor_b,
        object_exists,
    )?;
    for lose_t in [true, false] {
        verify_lost_receipt(context, a, oracle, &actor_a, object_exists, lose_t)?;
    }
    for variant in [
        LateFullBasis::Retained,
        LateFullBasis::Expired,
        LateFullBasis::BothExpired,
        LateFullBasis::BothExpiredFull,
    ] {
        verify_late_full(context, a, b, oracle, &actor_a, &actor_b, variant)?;
    }
    for old_first in [true, false] {
        verify_orphan_result_race(context, a, b, rest, &mut actor_a, &actor_b, old_first)?;
    }
    for (label, amount) in C_BASIS_CASES {
        verify_shifted_same_state_base(
            context,
            a,
            b,
            rest,
            &actor_a,
            (&actor_b, forwarding_b),
            (label, amount),
        )?;
    }
    Ok(())
}

fn verify_shifted_same_state_base(
    context: &mut ScenarioContext,
    primary: &mut SqlSession,
    peer: &mut SqlSession,
    rest: &str,
    later_b: &Actor<'_>,
    advancing: (&Actor<'_>, &FixtureControl),
    case: (&str, i64),
) -> Result<()> {
    let (label, amount) = case;
    let (advancing_a, forwarding) = advancing;
    let race = Race::prepare_baseline(context, primary, rest, later_b, label, "west")?;
    // A freezes W9 before C freezes W10. Keep T5 visible to C at the
    // forwarding proxy, then retain A's S request at the entry proxy.
    let w9 = race.append(context, peer, rest, 30)?;
    let a_offset = advancing_a.offset()?;
    let state_hold =
        forwarding.retain_mv_commit("ns", &race.state, RetainedMvCommit::AggregateState)?;
    let held =
        advancing_a
            .proxy
            .retain_mv_commit("ns", &race.storage, RetainedMvCommit::Publication)?;
    let a = advancing_a.start(&race.target, context);
    wait_for_retained_mv_commit(
        context,
        &a,
        &state_hold,
        "retain A's W9 state before it advances T",
    )?;
    execute(
        context,
        peer,
        "remove the only W9 addition before C freezes W10",
        &format!(
            "DELETE FROM {} WHERE region = 'east' AND amount = 30",
            qualified(&race.source)
        ),
    )?;
    let w10 = window_snapshot(&load_metadata(context, rest, "ns", &race.source)?)?;
    ensure!(w9 != race.source_endpoint && w10 != w9);
    let c_offset = later_b.offset()?;
    let gate = FileTrigger::create(
        &context.scenario_root().join(format!(
            "aggregate-{label}-gate/mv-refresh-at-aggregate-state-observed.trigger"
        )),
        &format!("token={label}\n"),
    )?;
    let c = later_b.start(&race.target, context);
    wait_for_fe_marker(
        context,
        &c,
        &format!(
            "{} phase=aggregate-state-observed token={label}",
            novarocks_observation_markers::MV_RECOVERY_PHASE
        ),
        "pause C after it observes W10 and the original S/P/T",
    )?;

    let state_receipt = state_hold.finish()?;
    wait_for_retained_mv_commit(
        context,
        &a,
        &held,
        "retain A's publication after it advances T at W9",
    )?;
    let ahead = load_metadata(context, rest, "ns", &race.state)?;
    let t6 = window_snapshot(&ahead)?;
    ensure!(snapshot_parent(&ahead, t6)? == race.original_t);
    ensure!(
        window_snapshot(&load_metadata(context, rest, "ns", &race.storage)?)? == race.original_s
    );
    gate.remove()?;
    c.recv_timeout(
        context.remaining("join C before a statement on the same deployment can write")?,
    )??;

    let c_trace = later_b.trace(c_offset)?;
    let c_result = load_metadata(context, rest, "ns", &race.storage)?;
    let c_s = window_snapshot(&c_result)?;
    ensure!(c_s != race.original_s && snapshot_parent(&c_result, c_s)? == race.original_s);
    ensure!(publication_points(summary(&c_result, c_s)?)? == (race.original_t, w10));
    ensure!(ahead == load_metadata(context, rest, "ns", &race.state)?);
    ensure!(count_commits(&c_trace, &race.state, RetainedMvCommit::AggregateState) == 0);
    let (c_id, c_request) = one_commit(&c_trace, &race.storage, RetainedMvCommit::Publication)?;
    ensure!(
        response(&c_trace, c_id)? == 200
            && c_request.expected_main_snapshot == Some(race.original_s)
    );
    ensure!(
        c_request.snapshot_record_sha256.get(RECORD)
            == Some(&hex_digest(
                summary(&c_result, c_s)?[RECORD]
                    .as_str()
                    .context("C has no exact P")?
            ))
    );
    let c_bag = verify_visible_bag(context, primary, &race, w10, (2, 30))?;

    let stale = held.finish()?;
    ensure!(stale.summary().contains("downstream-conflict"));
    let a_terminal = terminal_failure(context, &a, "join A's stale S request after C completes")?;
    let a_trace = advancing_a.trace(a_offset)?;
    let (_, a_t) = one_commit(&a_trace, &race.state, RetainedMvCommit::AggregateState)?;
    ensure!(
        a_t.expected_main_snapshot == Some(race.original_t)
            && a_t.new_main_snapshot == Some(t6)
            && a_t.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
    );

    let w11 = race.append(context, primary, rest, amount)?;
    let b_offset = later_b.offset()?;
    let sql = format!("REFRESH MATERIALIZED VIEW {}", qualified(&race.target));
    let terminal = primary.execute(&sql)?;
    let b_trace = later_b.trace(b_offset)?;
    let b_t_count = count_commits(&b_trace, &race.state, RetainedMvCommit::AggregateState);
    if amount == 7 {
        ensure!(
            b_t_count == 1,
            "W11 did not write T from its real leading head"
        );
        let (_, b_t) = one_commit(&b_trace, &race.state, RetainedMvCommit::AggregateState)?;
        ensure!(
            b_t.expected_main_snapshot == Some(t6)
                && b_t.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
        );
    } else {
        ensure!(b_t_count == 0 && ahead == load_metadata(context, rest, "ns", &race.state)?);
    }
    let landed = prove_expected_publication(
        context,
        primary,
        rest,
        &race,
        ExpectedPublication {
            parent_s: c_s,
            parent_t: if amount == 7 { t6 } else { race.original_t },
            historical_t: None,
            historical_state: None,
            source: w11,
            update: 1,
            result_shape: ResultPublicationShape::Full,
            east: if amount == 7 { (3, 37) } else { (3, 60) },
            rows: ResultRows::Public,
        },
    )?;
    ensure!(!data_writes(&b_trace.objects, &c_result)?.is_empty());
    let (_, published) = one_commit(&b_trace, &race.storage, RetainedMvCommit::Publication)?;
    assert_publication_request(&published, &landed)?;
    write_json(
        context,
        &format!("aggregate-{label}"),
        &json!({
            "c_state_basis": race.original_t, "c_result_snapshot": c_s, "c_bag": c_bag,
            "a_leading_t": t6, "w8": race.source_endpoint, "w9": w9, "w10": w10, "w11": w11,
            "c_trace": c_trace, "a_trace": a_trace, "b_trace": b_trace,
            "a_terminal": a_terminal, "a_state_gate": state_receipt.trace(), "a_rejected_catalog_response": stale.trace(), "b_published": landed,
            "b_terminal": {"query_id": terminal.query_id, "pages": terminal.pages, "update_count": terminal.update_count},
        }),
    )?;
    if amount == 30 {
        context.handle().kill_fe()?;
        restart_coordinator(context, "start a cold FE after net-zero T continuation")?;
        *primary = connect(context)?;
        let offset = later_b.offset()?;
        let no_change = require_no_change_refresh(context, primary, &sql)?;
        let trace = later_b.trace(offset)?;
        ensure!(
            count_commits(&trace, &race.state, RetainedMvCommit::AggregateState) == 0
                && count_commits(&trace, &race.storage, RetainedMvCommit::Publication) == 0
        );
        write_json(
            context,
            "aggregate-c_plus30-cold-no-change",
            &json!({
                "trace": trace, "query_id": no_change.query_id, "pages": no_change.pages, "update_count": no_change.update_count,
            }),
        )?;
    }
    race.drop(context, primary, rest)
}

pub(super) fn verify_state_lineage_races(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    peer: &novarocks_cluster_harness::CrossProcessCluster,
    primary: (Actor<'_>, &FixtureControl),
    secondary: (Actor<'_>, &FixtureControl),
) -> Result<()> {
    let (mut actor_a, forwarding_a) = primary;
    let (actor_b, forwarding_b) = secondary;
    verify_compaction_race(context, a, b, fixture, &actor_a, &actor_b)?;
    actor_a.port = context.trino_port();
    select_catalog_and_database(context, a, CATALOG)?;
    join_vector::verify(
        context,
        a,
        b,
        fixture,
        (&actor_a, forwarding_a),
        (&actor_b, forwarding_b),
    )?;
    partition_isolation::verify(context, a, b, fixture, peer, &actor_a, &actor_b)
}

/// A leaves a real incremental T ahead, an independent Iceberg writer moves
/// its group rows, and B must withdraw the old group at the compacted location.
fn verify_compaction_race(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    actor_a: &Actor<'_>,
    actor_b: &Actor<'_>,
) -> Result<()> {
    let rest = fixture.rest_uri();
    a.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    b.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let mut race = Race::prepare_baseline(
        context,
        a,
        rest,
        actor_a,
        "compacted",
        rewrite_oracle::COMPACTION_COLD_KEY,
    )?;
    race.source_endpoint = race.append(context, a, rest, 30)?;
    let a_offset = actor_a.offset()?;
    let original;
    let held =
        actor_a
            .proxy
            .retain_mv_commit("ns", &race.storage, RetainedMvCommit::Publication)?;
    original = actor_a.start(&race.target, context);
    wait_for_retained_mv_commit(
        context,
        &original,
        &held,
        "hold A after it advanced the private T",
    )?;
    let before = load_metadata(context, rest, "ns", &race.state)?;
    let old_head = window_snapshot(&before)?;
    ensure!(snapshot_parent(&before, old_head)? == race.original_t);
    let (_, request) = one_commit(
        &actor_a.trace(a_offset)?,
        &race.state,
        RetainedMvCommit::AggregateState,
    )?;
    ensure!(
        request.new_main_snapshot == Some(old_head)
            && request.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
    );
    let s_before = load_metadata(context, rest, "ns", &race.storage)?;
    ensure!(window_snapshot(&s_before)? == race.original_s);
    context.handle().kill_fe()?;
    expect_refresh_failure_after_fe_exit(
        context,
        original,
        "reap A before independent T compaction",
    )?;

    let dir = context
        .scenario_root()
        .join("aggregate-compaction-position-proof");
    fs::create_dir_all(&dir)?;
    let compaction = super::private_aggregate_maintenance::compact_state(
        context,
        fixture,
        "ns",
        &race.state,
        old_head,
        &dir,
    )?;
    let compacted = compaction.after;
    let replacement = load_metadata(context, rest, "ns", &race.state)?;
    ensure!(
        window_snapshot(&replacement)? == compacted
            && replacement["table-uuid"] == before["table-uuid"]
            && snapshot_parent(&replacement, compacted)? == old_head
            && summary(&replacement, compacted)?["operation"] == "replace"
    );
    ensure!(s_before == load_metadata(context, rest, "ns", &race.storage)?);

    let to = race.append(context, b, rest, 7)?;
    let b_offset = actor_b.offset()?;
    let terminal = b.execute(format!(
        "REFRESH MATERIALIZED VIEW {}",
        qualified(&race.target)
    ))?;
    let b_trace = actor_b.trace(b_offset)?;
    let published = prove_expected_publication(
        context,
        b,
        rest,
        &race,
        ExpectedPublication {
            parent_s: race.original_s,
            parent_t: compacted,
            historical_t: None,
            historical_state: None,
            source: to,
            update: 1,
            result_shape: ResultPublicationShape::Full,
            east: (4, 67),
            rows: ResultRows::Public,
        },
    )?;
    let (request_id, request) =
        one_commit(&b_trace, &race.state, RetainedMvCommit::AggregateState)?;
    ensure!(
        response(&b_trace, request_id)? == 200
            && request.expected_main_snapshot == Some(compacted)
            && request.expected_table_uuid.as_deref() == Some(race.state_uuid.as_str())
            && request.new_main_snapshot == Some(published.t)
            && request.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
            && request.snapshot_record_sha256.get(STATE_RECORD) == Some(&published.t_record_sha256)
    );
    let (_, publication) = one_commit(&b_trace, &race.storage, RetainedMvCommit::Publication)?;
    assert_publication_request(&publication, &published)?;

    let late = held.finish()?;
    ensure!(late.summary().contains("downstream-conflict"));
    let result_after = load_metadata(context, rest, "ns", &race.storage)?;
    let state_after = load_metadata(context, rest, "ns", &race.state)?;
    ensure!(
        window_snapshot(&result_after)? == published.s
            && window_snapshot(&state_after)? == published.t
    );
    write_json(
        context,
        "aggregate-compacted-before-oracle",
        &json!({
            "a": actor_a.trace(a_offset)?, "b": b_trace, "actual_late_a": late.trace(),
            "state_before_compaction": before, "state_after_compaction": replacement,
            "state_after_apply": state_after, "result_before": s_before, "result_after": result_after,
            "publication": published, "cold_key": race.cold_key,
            "terminal": {"query_id": terminal.query_id, "pages": terminal.pages, "update_count": terminal.update_count},
        }),
    )?;
    let position = rewrite_oracle::prove_positions(
        context,
        fixture,
        rewrite_oracle::CompactionOracle {
            state: &race.state,
            result: &race.storage,
            compaction: &compaction,
            applied_state: published.t,
            result_snapshot: published.s,
            count_column: "n",
            east_count: 4,
            east_total: 67,
            cold_key: race.cold_key,
            west_count: COLD_ROWS,
            west_total: (1..=COLD_ROWS).map(|id| id % 8191).sum(),
        },
        &dir,
    )?;
    let file = strict_replay_marker_field(&position, "file")
        .context("the position proof has no data file")?;
    ensure!(
        b_trace
            .objects
            .iter()
            .any(|event| event.completed_get_for(file)),
        "B's original read did not actually consume the independently located compacted file"
    );
    write_json(
        context,
        "aggregate-compacted",
        &json!({
            "a": actor_a.trace(a_offset)?, "b": b_trace, "actual_late_a": late.trace(),
            "t_uuid": race.state_uuid, "old_t": old_head, "compacted_t": compacted,
            "physical_dv_receipt": position, "publication": published,
            "terminal": {"query_id": terminal.query_id, "pages": terminal.pages, "update_count": terminal.update_count},
        }),
    )?;
    race.drop(context, b, rest)?;
    restart_coordinator(context, "restore the primary FE after the compaction race")?;
    *a = connect(context)?;
    Ok(())
}

fn verify_calibration(
    context: &mut ScenarioContext,
    setup: &mut SqlSession,
    reader: &mut SqlSession,
    rest: &str,
    a: &Actor<'_>,
    b: &Actor<'_>,
) -> Result<()> {
    let race = Race::prepare(context, setup, rest, a, "calibration")?;
    let offset = b.offset()?;
    let cold = query(
        context,
        reader,
        &format!(
            "SELECT SUM(amount) FROM {} WHERE region = 'west'",
            qualified(&race.source)
        ),
        "calibrate the real cold scan through B's object relay",
    )?;
    ensure!(cold.rows.len() == 1);
    let read_trace = b.trace(offset)?;
    let seen = read_trace
        .objects
        .iter()
        .filter(|event| {
            event.operation == S3Operation::Get
                && event
                    .status
                    .is_some_and(|status| (200..300).contains(&status))
        })
        .map(|event| &event.object_path)
        .collect::<BTreeSet<_>>();
    ensure!(
        race.cold_files.iter().all(|file| seen.contains(file)),
        "reference cold scan did not read every known object through B's relay"
    );
    let plan = mv_text_lines(&reader.execute(format!(
        "EXPLAIN REFRESH MATERIALIZED VIEW {}",
        qualified(&race.target)
    ))?)?;
    let offset = b.offset()?;
    let terminal = reader.execute(format!(
        "REFRESH MATERIALIZED VIEW {}",
        qualified(&race.target)
    ))?;
    let trace = b.trace(offset)?;
    let publication = prove_publication(
        context,
        reader,
        rest,
        &race,
        race.original_s,
        race.original_t,
        race.source_endpoint,
        (3, 60),
    )?;
    let (_, commit) = one_commit(&trace, &race.storage, RetainedMvCommit::Publication)?;
    assert_publication_request(&commit, &publication)?;
    ensure!(
        !trace
            .objects
            .iter()
            .any(|event| event.operation == S3Operation::Get
                && race.cold_files.contains(&event.object_path)),
        "calibration ordinary refresh scanned the unchanged cold input"
    );
    write_json(
        context,
        "aggregate-calibration",
        &json!({
            "actual_refresh": trace, "explain": plan, "cold_scan": read_trace,
            "identified_cold_paths": race.cold_files, "publication": publication,
            "statement": {"query_id": terminal.query_id, "pages": terminal.pages, "update_count": terminal.update_count},
        }),
    )?;
    race.drop(context, reader, rest)
}

fn verify_known_race(
    context: &mut ScenarioContext,
    winning_session: &mut SqlSession,
    reader: &mut SqlSession,
    rest: &str,
    winner: &Actor<'_>,
    loser: &Actor<'_>,
    label: &str,
) -> Result<()> {
    let race = Race::prepare(context, winning_session, rest, winner, label)?;
    let winner_offset = winner.offset()?;
    let loser_offset = loser.offset()?;
    let first;
    let second;
    let win = winner
        .proxy
        .retain_mv_commit("ns", &race.state, RetainedMvCommit::AggregateState)?;
    let lose = loser
        .proxy
        .retain_mv_commit("ns", &race.state, RetainedMvCommit::AggregateState)?;
    first = winner.start(&race.target, context);
    second = loser.start(&race.target, context);
    wait_for_retained_mv_commit(context, &first, &win, "retain the first exact T request")?;
    wait_for_retained_mv_commit(context, &second, &lose, "retain the rival exact T request")?;
    let first_trace = win.finish()?;
    first.recv_timeout(context.remaining("join the winning aggregate statement")?)??;
    let second_trace = lose.finish()?;
    ensure!(
        second_trace.summary().contains("downstream-conflict"),
        "the second T request did not encounter an actual conflict"
    );
    let rejected = terminal_failure(context, &second, "join the rejected fixed-parent statement")?;
    ensure!(
        matches!(&rejected, StatementFailure::Trino(error) if !error.message.contains("CommitUnknown")),
        "the direct 409 did not produce a settled statement rejection: {rejected:?}"
    );
    let winning = winner.trace(winner_offset)?;
    let losing = loser.trace(loser_offset)?;
    let published = prove_publication(
        context,
        reader,
        rest,
        &race,
        race.original_s,
        race.original_t,
        race.source_endpoint,
        (3, 60),
    )?;
    prove_same_parent(&race, &winning, &losing, &published, 409)?;
    require_no_other_publication(&race, &losing)?;
    write_json(
        context,
        &format!("aggregate-{label}"),
        &json!({
            "winner": winning, "loser": losing, "winner_fault": first_trace.trace(),
            "loser_actual_409": second_trace.trace(), "loser_terminal": rejected,
            "publication": published, "same_parent_t": race.original_t, "same_parent_s": race.original_s,
            "state_uuid": race.state_uuid, "known_uncommitted": true,
        }),
    )?;
    race.drop(context, reader, rest)
}

fn verify_unknown_race(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    rest: &str,
    actor_a_route: (&Actor<'_>, &FixtureControl),
    actor_b: &Actor<'_>,
    object_exists: &dyn Fn(&str) -> Result<bool>,
) -> Result<()> {
    let (actor_a, forwarding_a) = actor_a_route;
    let race = Race::prepare(context, a, rest, actor_a, "incomplete_history")?;
    let a_offset = actor_a.offset()?;
    let forwarding_offset = forwarding_a.request_observations()?.len();
    let b_offset = actor_b.offset()?;
    let fe_before = context.handle().fe_server_info_log()?;
    let original;
    // The forwarding proxy owns the real catalog's 409. The entry proxy
    // independently holds the original FE's first exact readback.
    let lose = forwarding_a.fault_mv_commit(
        "ns",
        &race.state,
        RetainedMvCommit::AggregateState,
        PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse,
    )?;
    original = actor_a.start(&race.target, context);
    lose.wait_until_entered(context.deadline())?;
    let staged = object_writes(
        &actor_a.trace(a_offset)?.objects,
        &load_metadata(context, rest, "ns", &race.state)?,
        "",
    )?;
    ensure!(
        !staged.is_empty(),
        "the retained original request did not stage observable private T files"
    );
    verify_retained_objects(&staged, object_exists)?;
    b.execute(format!(
        "REFRESH MATERIALIZED VIEW {}",
        qualified(&race.target)
    ))?;
    let b_first = actor_b.trace(b_offset)?;
    let first = prove_publication(
        context,
        b,
        rest,
        &race,
        race.original_s,
        race.original_t,
        race.source_endpoint,
        (3, 60),
    )?;
    let mut read = actor_a.proxy.arm_next_for_table(
        PublicationAction::TableLoad.as_str(),
        PublicationFault::BeforeDispatchHoldForConcurrentShell.as_str(),
        "ns",
        &race.state,
    )?;
    let actual = lose.finish()?;
    ensure!(
        actual.summary().contains("downstream-conflict")
            && actual.summary().contains("conflict-response-dropped")
    );
    read.wait_until_entered(context.deadline())?;

    let next_offset = actor_b.offset()?;
    b.execute(format!(
        "INSERT INTO {} VALUES ('east', 7)",
        qualified(&race.source)
    ))?;
    let to = window_snapshot(&load_metadata(context, rest, "ns", &race.source)?)?;
    let terminal = b.execute(format!(
        "REFRESH MATERIALIZED VIEW {}",
        qualified(&race.target)
    ))?;
    let b_second = actor_b.trace(next_offset)?;
    let second = prove_publication(context, b, rest, &race, first.s, first.t, to, (4, 67))?;
    let (_, b_second_publication) =
        one_commit(&b_second, &race.storage, RetainedMvCommit::Publication)?;
    assert_publication_request(&b_second_publication, &second)?;
    let s = load_metadata(context, rest, "ns", &race.storage)?;
    let t = load_metadata(context, rest, "ns", &race.state)?;
    let unretained_s = snapshot_ids(&s)?
        .into_iter()
        .filter(|id| *id != second.s)
        .collect::<Vec<_>>();
    ensure!(unretained_s.contains(&race.original_s) && unretained_s.contains(&first.s));
    let s_pruned = commit_updates(
        context,
        rest,
        "ns",
        &race.storage,
        &s,
        vec![json!({"action": "remove-snapshots", "snapshot-ids": unretained_s})],
        "prune-exact-s-references-before-state-ancestor-expiry",
    )?;
    ensure!(snapshot_ids(&s_pruned)? == [second.s]);
    ensure!(publication_points(summary(&s_pruned, second.s)?)? == (second.t, to));
    let t_pruned = commit_updates(
        context,
        rest,
        "ns",
        &race.state,
        &t,
        vec![json!({"action": "remove-snapshots", "snapshot-ids": [race.original_t, first.t]})],
        "prune-losing-state-request-ancestor-path",
    )?;
    let a_before_observation = actor_a.trace(a_offset)?;
    let (entry_id, request) = one_commit(
        &a_before_observation,
        &race.state,
        RetainedMvCommit::AggregateState,
    )?;
    let mut state_readbacks = a_before_observation.catalog.iter().filter(|event| {
        event.request_id > entry_id
            && matches!(&event.event, CatalogRequestEvent::Received {
                method, path, action: Some(PublicationAction::TableLoad), ..
            } if method == "GET" && path == &format!("/v1/namespaces/ns/tables/{}", race.state))
    });
    let readback_id = state_readbacks
        .next()
        .context("the original FE did not request the private state readback")?
        .request_id;
    ensure!(
        state_readbacks.next().is_none()
            && !a_before_observation.catalog.iter().any(|event| {
                event.request_id == readback_id
                    && matches!(event.event, CatalogRequestEvent::Forwarded)
            }),
        "the original FE's first exact readback must remain unforwarded through ancestry expiry"
    );
    ensure!(request.expected_main_snapshot == Some(race.original_t));
    ensure!(
        window_snapshot(&t_pruned)? == second.t && snapshot_parent(&t_pruned, second.t)? == first.t
    );
    let remaining = snapshot_ids(&t_pruned)?;
    ensure!(!remaining.contains(&race.original_t) && !remaining.contains(&first.t));
    let attempted = request
        .new_main_snapshot
        .context("original T request has no selected new snapshot")?;
    ensure!(!remaining.contains(&attempted));
    assert_record_absent(&t_pruned, &request)?;
    ensure!(read.release()?);
    let uncertain = terminal_failure(
        context,
        &original,
        "join the live original observer after ancestry expiry",
    )?;
    let StatementFailure::Trino(error) = &uncertain else {
        bail!("expected the actual FE's typed result, got {uncertain:?}")
    };
    ensure!(
        error.message.contains("CommitUnknown") && error.message.contains("do_not_retry=true"),
        "missing history was classified as a settled or retryable operation: {error:?}",
    );
    let fe_after = context.handle().fe_server_info_log()?;
    let decision_log = fe_after
        .strip_prefix(fe_before.as_str())
        .context("the live original FE log changed while awaiting adjudication")?;
    let attempted_label = attempted.to_string();
    let mut decisions = decision_log.lines().filter(|line| {
        line.contains(novarocks_observation_markers::MV_AGGREGATE_STATE_ADJUDICATED)
            && strict_replay_marker_field(line, "candidate_snapshot")
                == Some(attempted_label.as_str())
    });
    let decision = decisions
        .next()
        .context("the original state observer did not report its exact adjudication")?;
    ensure!(decisions.next().is_none());
    ensure!(
        strict_replay_marker_field(decision, "asserted_parent")
            == Some(format!("Some({})", race.original_t).as_str())
            && strict_replay_marker_field(decision, "observed_main")
                == Some(format!("Some({})", second.t).as_str())
            && strict_replay_marker_field(decision, "conclusion")
                == Some("InvalidatedUndetermined"),
        "actual original observer reported a different outcome: {decision}"
    );
    let readback = read.finish()?;
    let a_trace = actor_a.trace(a_offset)?;
    let a_forwarded = Trace {
        catalog: forwarding_a
            .request_observations()?
            .split_off(forwarding_offset),
        objects: Vec::new(),
    };
    let (_, forwarded_request) =
        one_commit(&a_forwarded, &race.state, RetainedMvCommit::AggregateState)?;
    let (final_entry_id, final_entry_request) =
        one_commit(&a_trace, &race.state, RetainedMvCommit::AggregateState)?;
    ensure!(
        final_entry_id == entry_id
            && final_entry_request == request
            && forwarded_request == request
            && response(&a_trace, entry_id)? == 503
            && client_response(&a_trace, entry_id)? == 503
            && response(&a_trace, readback_id)? == 200,
        "the two proxy receipts must preserve the original commit, lost response, and released readback"
    );
    prove_same_parent(&race, &b_first, &a_forwarded, &first, 503)?;
    require_no_other_publication(&race, &a_trace)?;
    ensure!(
        !a_trace
            .objects
            .iter()
            .any(|event| event.operation == S3Operation::Delete
                && staged.contains(&event.object_path)),
        "the original unknown operation deleted its staged T output"
    );
    verify_retained_objects(&staged, object_exists)?;
    ensure!(load_metadata(context, rest, "ns", &race.storage)? == s_pruned);
    ensure!(load_metadata(context, rest, "ns", &race.state)? == t_pruned);
    write_json(
        context,
        "aggregate-incomplete-history",
        &json!({
            "original": a_trace, "first_winner": b_first, "second_winner": b_second,
            "state_uuid": race.state_uuid, "observed_head": second.t, "missing_ancestors": [first.t, race.original_t],
            "actual_catalog_409_and_lost_response": actual.trace(), "original_terminal": uncertain,
            "original_catalog_forwarding": a_forwarded, "original_readback": readback.trace(),
            "original_readback_id": readback_id, "entry_before_readback_release": a_before_observation,
            "original_adjudication": decision,
            "staged_original_objects": staged, "first_publication": first, "second_publication": second,
            "winner_terminal_pages": terminal.pages, "observed_missing_positive_and_negative_evidence": true,
        }),
    )?;
    race.drop(context, b, rest)
}

fn verify_lost_receipt(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    (rest, row_reader): (&str, &StorageRowOracle),
    actor: &Actor<'_>,
    object_exists: &dyn Fn(&str) -> Result<bool>,
    lose_t: bool,
) -> Result<()> {
    let label = if lose_t { "lost_t" } else { "lost_s" };
    let race = Race::prepare(context, conn, rest, actor, label)?;
    let sql = format!("REFRESH MATERIALIZED VIEW {}", qualified(&race.target));
    let old_s = load_metadata(context, rest, "ns", &race.storage)?;
    let old_t = load_metadata(context, rest, "ns", &race.state)?;
    let offset = actor.offset()?;
    let (table, kind) = if lose_t {
        (&race.state, RetainedMvCommit::AggregateState)
    } else {
        (&race.storage, RetainedMvCommit::Publication)
    };
    let guard = actor.proxy.fault_mv_commit(
        "ns",
        table,
        kind,
        PublicationFault::AfterCommitBeforeResponseHideTableLoad,
    )?;
    let failure = conn
        .execute(&sql)
        .expect_err("unverifiable response loss must fail");
    let evidence = guard.finish()?;
    let error = mv_public_error(&failure)?;
    ensure!(
        error.message.contains("CommitUnknown"),
        "unexpected original outcome: {error:?}"
    );
    let trace = actor.trace(offset)?;
    let (id, _) = one_commit(&trace, table, kind)?;
    ensure!(response(&trace, id)? == 200 && client_response(&trace, id)? == 503);
    let (tid, t_request) = one_commit(&trace, &race.state, RetainedMvCommit::AggregateState)?;
    let state = load_metadata(context, rest, "ns", &race.state)?;
    let t = window_snapshot(&state)?;
    ensure!(
        response(&trace, tid)? == 200
            && t_request.expected_main_snapshot == Some(race.original_t)
            && t_request.expected_table_uuid.as_deref() == Some(race.state_uuid.as_str())
            && t_request.new_main_snapshot == Some(t)
            && state["table-uuid"] == old_t["table-uuid"]
            && t_request.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
    );
    let result = load_metadata(context, rest, "ns", &race.storage)?;
    if lose_t {
        require_no_other_publication(&race, &trace)?;
        ensure!(result == old_s);
    } else {
        ensure!(
            publication_points(summary(&result, window_snapshot(&result)?)?)?
                == (t, race.source_endpoint)
        );
    }
    let retained = object_writes(&trace.objects, if lose_t { &state } else { &result }, "")?;
    ensure!(
        !retained.is_empty()
            && trace
                .objects
                .iter()
                .all(|e| e.operation != S3Operation::Delete || !retained.contains(&e.object_path))
    );
    verify_retained_objects(&retained, object_exists)?;
    let retry_offset = actor.offset()?;
    if lose_t {
        let lines = mv_text_lines(&conn.execute(format!("EXPLAIN {sql}"))?)?;
        ensure!(
            lines
                .iter()
                .any(|(line,)| line == "Aggregate state write: None")
                && lines
                    .iter()
                    .any(|(line,)| line == "Aggregate result publication: Replace")
        );
        crate::actors::sql::expect_update_count(&conn.execute(&sql)?, 2)?;
    } else {
        require_no_change_refresh(context, conn, &sql)?;
    }
    let retry = actor.trace(retry_offset)?;
    ensure!(
        count_commits(&retry, &race.state, RetainedMvCommit::AggregateState) == 0
            && count_commits(&retry, &race.storage, RetainedMvCommit::Publication)
                == usize::from(lose_t)
    );
    ensure!(state == load_metadata(context, rest, "ns", &race.state)?);
    let storage = CapturedStorage::capture(context, rest, &race.target)?;
    ensure!(storage.name == race.storage);
    let applied = prove_expected_publication(
        context,
        conn,
        rest,
        &race,
        ExpectedPublication {
            parent_s: race.original_s,
            parent_t: race.original_t,
            historical_t: None,
            historical_state: None,
            source: race.source_endpoint,
            update: 1,
            result_shape: if lose_t {
                ResultPublicationShape::Full
            } else {
                ResultPublicationShape::Direct
            },
            east: (3, 60),
            rows: ResultRows::Physical {
                storage: &storage,
                reader: row_reader,
                label,
            },
        },
    )?;
    let (_, submitted) = one_commit(
        if lose_t { &retry } else { &trace },
        &race.storage,
        RetainedMvCommit::Publication,
    )?;
    assert_publication_request(&submitted, &applied)?;
    let noop = actor.offset()?;
    require_no_change_refresh(context, conn, &sql)?;
    require_read_only_catalog_requests(actor.proxy, noop.catalog)?;
    write_json(
        context,
        label,
        &json!({"error":failure,"events":evidence.trace(),"original":trace,"retained":retained,"retry":retry,"applied":applied}),
    )?;
    race.drop(context, conn, rest)
}

#[derive(Clone, Copy)]
pub(super) enum LateFullBasis<'a> {
    AutoExpired(&'a novarocks_cluster_harness::CrossProcessCluster),
    Retained,
    Expired,
    BothExpired,
    BothExpiredFull,
}

pub(super) fn verify_late_full(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    oracle: (&str, &StorageRowOracle),
    actor_a: &Actor<'_>,
    actor_b: &Actor<'_>,
    variant: LateFullBasis<'_>,
) -> Result<()> {
    let (rest, row_reader) = oracle;
    let label = match variant {
        LateFullBasis::AutoExpired(_) => "late_auto_expired",
        LateFullBasis::Retained => "late_full",
        LateFullBasis::Expired => "late_expired",
        LateFullBasis::BothExpired => "late_expired_both",
        LateFullBasis::BothExpiredFull => "late_expired_both_full",
    };
    let race = Race::prepare(context, a, rest, actor_a, label)?;
    let a_offset = actor_a.offset()?;
    let refresh = format!("REFRESH MATERIALIZED VIEW {}", qualified(&race.target));
    let full = format!("SET SESSION {CATALOG}.incremental_refresh_enabled = false");
    let reset = format!("RESET SESSION {CATALOG}.incremental_refresh_enabled");
    let original;
    let old = actor_a
        .proxy
        .retain_mv_commit("ns", &race.storage, RetainedMvCommit::Publication)?;
    let user = actor_a.user.clone();
    let port = actor_a.port;
    let deadline = context.deadline();
    let old_sql = refresh.clone();
    let old_strategy = full.clone();
    original = spawn_cancellable_sql_actor(move |cancellation| {
        let mut session = SqlSession::new(&user, port, deadline)?;
        session.execute(old_strategy)?;
        run_original_mv_statement(&mut session, &old_sql, deadline, &cancellation)
    });
    wait_for_retained_mv_commit(
        context,
        &original,
        &old,
        "hold a live full S request for W9 after its T commit",
    )?;
    let state_t6 = load_metadata(context, rest, "ns", &race.state)?;
    let t6 = window_snapshot(&state_t6)?;
    ensure!(
        window_snapshot(&load_metadata(context, rest, "ns", &race.storage)?)? == race.original_s
    );
    let b_offset = actor_b.offset()?;
    b.execute(format!(
        "INSERT INTO {} VALUES ('east', 7)",
        qualified(&race.source)
    ))?;
    let to = window_snapshot(&load_metadata(context, rest, "ns", &race.source)?)?;
    b.execute(&full)?;
    let first_terminal = b.execute(&refresh)?;
    b.execute(&reset)?;
    let first_trace = actor_b.trace(b_offset)?;
    let first = prove_expected_publication(
        context,
        b,
        rest,
        &race,
        ExpectedPublication {
            parent_s: race.original_s,
            parent_t: t6,
            historical_t: None,
            historical_state: None,
            source: to,
            update: 2,
            result_shape: ResultPublicationShape::Full,
            east: (4, 67),
            rows: ResultRows::Public,
        },
    )?;
    let (_, first_request) =
        one_commit(&first_trace, &race.storage, RetainedMvCommit::Publication)?;
    assert_publication_request(&first_request, &first)?;

    let historical_state = if let LateFullBasis::AutoExpired(peer) = variant {
        let current = load_metadata(context, rest, "ns", &race.state)?;
        let removed = super::snapshot_expiration::committed(
            &peer.fe_log_contents()?,
            &first_terminal.query_id,
            &race.state,
            &current,
            &first_trace.catalog,
        )?;
        let old = snapshot_ids(&state_t6)?
            .into_iter()
            .collect::<BTreeSet<_>>();
        let new = snapshot_ids(&current)?.into_iter().collect::<BTreeSet<_>>();
        write_json(
            context,
            "late-auto-expired-before-release",
            &json!({
                "before": state_t6,"after":current,"removed":removed,
                "query":first_terminal.query_id,"requests":first_trace,
            }),
        )?;
        ensure!(
            removed == old.difference(&new).copied().collect::<BTreeSet<_>>()
                && removed.contains(&t6)
                && new.contains(&first.t)
                && window_snapshot(&current)? == first.t
        );
        Some(&state_t6)
    } else if matches!(variant, LateFullBasis::Expired) {
        let s = load_metadata(context, rest, "ns", &race.storage)?;
        let old_results = snapshot_ids(&s)?
            .into_iter()
            .filter(|id| *id != first.s)
            .collect::<Vec<_>>();
        let retained = commit_updates(
            context,
            rest,
            "ns",
            &race.storage,
            &s,
            vec![json!({"action":"remove-snapshots","snapshot-ids":old_results})],
            "remove-old-s-before-late-full-expiry",
        )?;
        ensure!(snapshot_ids(&retained)? == [first.s]);
        ensure!(publication_points(summary(&retained, first.s)?)? == (first.t, to));
        let state = load_metadata(context, rest, "ns", &race.state)?;
        let pruned = commit_updates(
            context,
            rest,
            "ns",
            &race.state,
            &state,
            vec![json!({"action":"remove-snapshots","snapshot-ids":[race.original_t,t6]})],
            "remove-old-t-before-late-full-retry",
        )?;
        ensure!(window_snapshot(&pruned)? == first.t && !snapshot_ids(&pruned)?.contains(&t6));
        Some(&state_t6)
    } else {
        None
    };

    let stale = old.finish()?;
    ensure!(stale.summary().contains("downstream-conflict"));
    original.recv_timeout(context.remaining("join the live full S retry")?)??;
    let storage = CapturedStorage::capture(context, rest, &race.target)?;
    ensure!(
        storage.name == race.storage,
        "the public view changed its S"
    );
    let read_offset = actor_b.proxy.request_observations()?.len();
    let late = prove_expected_publication(
        context,
        b,
        rest,
        &race,
        ExpectedPublication {
            parent_s: first.s,
            parent_t: race.original_t,
            historical_t: Some(t6),
            historical_state,
            source: race.source_endpoint,
            update: 2,
            result_shape: ResultPublicationShape::Full,
            east: (3, 60),
            rows: ResultRows::Physical {
                storage: &storage,
                reader: row_reader,
                label,
            },
        },
    )?;
    let public_while_stale = verify_visible_bag(context, b, &race, to, (4, 67))?;
    require_read_only_catalog_requests(actor_b.proxy, read_offset)?;
    ensure!(window_snapshot(&load_metadata(context, rest, "ns", &race.state)?)? == first.t);
    let late_trace = actor_a.trace(a_offset)?;
    ensure!(
        count_commits(&late_trace, &race.state, RetainedMvCommit::AggregateState) == 1
            && count_commits(&late_trace, &race.storage, RetainedMvCommit::Publication) == 2
    );
    let rebased = late_trace
        .catalog
        .iter()
        .filter_map(|event| match &event.event {
            CatalogRequestEvent::Received {
                mv_commit: Some(request),
                ..
            } if is_commit(&event.event, &race.storage, RetainedMvCommit::Publication)
                && request.expected_main_snapshot == Some(first.s) =>
            {
                Some(request)
            }
            _ => None,
        })
        .next()
        .context("missing A's actual rebased publication dispatch")?;
    assert_publication_request(rebased, &late)?;

    let force = matches!(variant, LateFullBasis::BothExpiredFull);
    if matches!(
        variant,
        LateFullBasis::BothExpired | LateFullBasis::BothExpiredFull
    ) {
        for (table, expired, head) in [
            (&race.state, t6, first.t),
            (&race.source, race.source_endpoint, to),
        ] {
            let before = load_metadata(context, rest, "ns", table)?;
            ensure!(snapshot_ids(&before)?.contains(&expired));
            let after = commit_updates(
                context,
                rest,
                "ns",
                table,
                &before,
                vec![json!({"action":"remove-snapshots","snapshot-ids":[expired]})],
                &format!("{label}-expire-{table}"),
            )?;
            ensure!(window_snapshot(&after)? == head && !snapshot_ids(&after)?.contains(&expired));
        }
    }
    if force {
        b.execute(&full)?;
    }
    let before_repair = if matches!(variant, LateFullBasis::AutoExpired(_)) {
        snapshot_ids(&storage.load(context, rest)?)?
            .into_iter()
            .collect::<BTreeSet<_>>()
    } else {
        BTreeSet::new()
    };
    let after_offset = actor_b.offset()?;
    let plan = mv_text_lines(&b.execute(format!("EXPLAIN {refresh}"))?)?;
    let write = if force { "Complete" } else { "None" };
    ensure!(
        plan.iter()
            .any(|(line,)| line == &format!("Aggregate state write: {write}"))
            && plan
                .iter()
                .any(|(line,)| line == "Aggregate result publication: Replace"),
        "unexpected follow-up plan: {plan:?}"
    );
    require_read_only_catalog_requests(actor_b.proxy, after_offset.catalog)?;
    let after_terminal = b.execute(&refresh)?;
    crate::actors::sql::expect_update_count(&after_terminal, 2)?;
    let after_trace = actor_b.trace(after_offset)?;
    let source = load_metadata(context, rest, "ns", &race.source)?;
    let t = load_metadata(context, rest, "ns", &race.state)?;
    let files =
        super::private_aggregate::data_requests(&after_trace.objects, &source, S3Operation::Get)?;
    ensure!(
        files.is_empty() != force
            && !super::private_aggregate::data_requests(
                &after_trace.objects,
                &t,
                S3Operation::Get
            )?
            .is_empty()
    );
    if force {
        ensure!(
            race.cold_files
                .iter()
                .all(|path| files.contains(path.as_str()))
        );
    }
    let after = prove_expected_publication(
        context,
        b,
        rest,
        &race,
        ExpectedPublication {
            parent_s: late.s,
            parent_t: if force { first.t } else { t6 },
            historical_t: (!force).then_some(first.t),
            historical_state: None,
            source: to,
            update: 2,
            result_shape: ResultPublicationShape::Full,
            east: (4, 67),
            rows: ResultRows::Public,
        },
    )?;
    let current = storage.load(context, rest)?;
    storage.assert_aggregate_rows(
        context,
        row_reader,
        &current,
        "n",
        &fixture_bag(&race, (4, 67)),
        &format!("{label}-repaired"),
    )?;
    let (_, after_request) =
        one_commit(&after_trace, &race.storage, RetainedMvCommit::Publication)?;
    assert_publication_request(&after_request, &after)?;
    ensure!(
        count_commits(&after_trace, &race.state, RetainedMvCommit::AggregateState)
            == usize::from(force)
    );
    if let LateFullBasis::AutoExpired(peer) = variant {
        ensure!(
            after.t == first.t
                && after.source == to
                && after.view_version_id == first.view_version_id
                && after.binding == first.binding
        );
        ensure!(count_commits(&after_trace, &race.storage, RetainedMvCommit::Publication) == 1);
        let removed = super::snapshot_expiration::committed(
            &peer.fe_log_contents()?,
            &after_terminal.query_id,
            &race.storage,
            &current,
            &after_trace.catalog,
        )?;
        let remaining = snapshot_ids(&current)?.into_iter().collect::<BTreeSet<_>>();
        ensure!(
            removed == before_repair
                && removed.contains(&late.s)
                && removed.is_disjoint(&remaining),
            "repair expired {removed:?}, previous S history {before_repair:?}, retained {remaining:?}"
        );
    }
    if force {
        b.execute(&reset)?;
    }
    let done = actor_b.offset()?;
    require_no_change_refresh(context, b, &refresh)?;
    require_read_only_catalog_requests(actor_b.proxy, done.catalog)?;
    write_json(
        context,
        &format!("aggregate-{label}"),
        &json!({
            "first": first, "late": late, "public_while_stale": public_while_stale,
            "follow_up": after, "stale_original_response": stale.trace(),
            "first_trace": first_trace, "late_trace": late_trace, "next_trace": after_trace,
            "first_terminal": {"query_id": first_terminal.query_id, "pages": first_terminal.pages, "update_count": first_terminal.update_count},
            "next_terminal": {"query_id": after_terminal.query_id, "pages": after_terminal.pages, "update_count": after_terminal.update_count},
        }),
    )?;
    race.drop(context, b, rest)
}

fn verify_orphan_result_race(
    context: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    rest: &str,
    actor_a: &mut Actor<'_>,
    actor_b: &Actor<'_>,
    old_first: bool,
) -> Result<()> {
    let label = if old_first {
        "dead_a_first"
    } else {
        "dead_b_first"
    };
    let race = Race::prepare(context, a, rest, actor_a, label)?;
    let a_offset = actor_a.offset()?;
    let b_offset = actor_b.offset()?;
    let original;
    let held_a =
        actor_a
            .proxy
            .retain_mv_commit("ns", &race.storage, RetainedMvCommit::Publication)?;
    original = actor_a.start(&race.target, context);
    wait_for_retained_mv_commit(
        context,
        &original,
        &held_a,
        "retain the original aggregate S request",
    )?;
    let head = window_snapshot(&load_metadata(context, rest, "ns", &race.state)?)?;
    ensure!(
        snapshot_parent(&load_metadata(context, rest, "ns", &race.state)?, head)?
            == race.original_t
    );
    ensure!(
        window_snapshot(&load_metadata(context, rest, "ns", &race.storage)?)? == race.original_s
    );
    context.handle().kill_fe()?;
    expect_refresh_failure_after_fe_exit(
        context,
        original,
        "reap the original aggregate FE and SQL reader",
    )?;

    let successor;
    let held_b =
        actor_b
            .proxy
            .retain_mv_commit("ns", &race.storage, RetainedMvCommit::Publication)?;
    successor = actor_b.start(&race.target, context);
    wait_for_retained_mv_commit(
        context,
        &successor,
        &held_b,
        "retain the successor's S request from the same T",
    )?;
    let (a_result, b_result) = if old_first {
        (held_a.finish()?, held_b.finish()?)
    } else {
        let b_result = held_b.finish()?;
        (held_a.finish()?, b_result)
    };
    let outcome = successor.recv_timeout(context.remaining("join the surviving S requester")?)?;
    outcome
        .as_ref()
        .map_err(|e| anyhow::anyhow!("surviving full S publication failed: {e:#}"))?;
    ensure!(
        if old_first {
            b_result.summary()
        } else {
            a_result.summary()
        }
        .contains("downstream-conflict"),
        "the delayed S request did not encounter an actual conflict",
    );
    let a_trace = actor_a.trace(a_offset)?;
    let b_trace = actor_b.trace(b_offset)?;
    let (_, a_s) = one_commit(&a_trace, &race.storage, RetainedMvCommit::Publication)?;
    let b_requests = b_trace
        .catalog
        .iter()
        .filter_map(|e| match &e.event {
            CatalogRequestEvent::Received {
                mv_commit: Some(commit),
                ..
            } if is_commit(&e.event, &race.storage, RetainedMvCommit::Publication) => {
                Some((e.request_id, commit.as_ref()))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    ensure!(b_requests.len() == if old_first { 2 } else { 1 });
    let b_s = b_requests[0].1;
    let (winning_id, winner) = *b_requests.last().context("missing full S request")?;
    let parent = if old_first {
        ensure!(response(&b_trace, b_requests[0].0)? == 409);
        a_s.new_main_snapshot.context("original A omitted S")?
    } else {
        race.original_s
    };
    ensure!(
        winner.expected_main_snapshot == Some(parent)
            && response(&b_trace, winning_id)? == 200
            && winner.aggregate_publication == b_s.aggregate_publication
    );
    let published = prove_expected_publication(
        context,
        b,
        rest,
        &race,
        ExpectedPublication {
            parent_s: parent,
            parent_t: race.original_t,
            historical_t: None,
            historical_state: None,
            source: race.source_endpoint,
            update: 1,
            result_shape: ResultPublicationShape::Full,
            east: (3, 60),
            rows: ResultRows::Public,
        },
    )?;
    ensure!(published.t == head);
    let a_p = a_s
        .aggregate_publication
        .as_ref()
        .context("A did not dispatch a private aggregate publication")?;
    let b_p = b_s
        .aggregate_publication
        .as_ref()
        .context("B did not dispatch a private aggregate publication")?;
    ensure!(
        a_s.expected_main_snapshot == Some(race.original_s)
            && a_s.expected_main_snapshot == b_s.expected_main_snapshot
            && a_s.expected_table_uuid == b_s.expected_table_uuid
            && a_p.binding == b_p.binding
            && a_p.state_snapshot == b_p.state_snapshot
            && a_p.view_version_id == b_p.view_version_id
            && a_p.ordered_inputs_sha256 == b_p.ordered_inputs_sha256
            && a_p.publication_id != b_p.publication_id
    );
    assert_publication_request(winner, &published)?;
    ensure!(count_commits(&b_trace, &race.state, RetainedMvCommit::AggregateState) == 0);
    write_json(
        context,
        &format!("aggregate-{label}"),
        &json!({
            "actor_a": a_trace, "actor_b": b_trace, "a_reaped_before_either_result_request": true,
            "actual_a_result": a_result.trace(), "actual_b_result": b_result.trace(),
            "b_terminal": outcome.err().map(|err| format!("{err:#}")), "publication": published,
            "state_uuid": race.state_uuid, "winner": "B", "rebased":old_first,
        }),
    )?;
    race.drop(context, b, rest)?;
    restart_coordinator(context, "restart actor A for the next independent race")?;
    *a = connect(context)?;
    a.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    actor_a.port = context.trino_port();
    Ok(())
}

#[derive(serde::Serialize)]
struct Publication {
    s: i64,
    t: i64,
    source: i64,
    s_uuid: String,
    binding: String,
    publication_uuid: String,
    view_version_id: i32,
    refresh_start_timestamp_ms: u64,
    record_sha256: String,
    t_record_sha256: String,
    ordered_inputs_sha256: String,
    full_refresh_stages: Option<FullRefreshStages>,
    bag: Vec<(String, i64, i64)>,
}

fn prove_publication(
    context: &mut ScenarioContext,
    reader: &mut SqlSession,
    rest: &str,
    race: &Race,
    parent_s: i64,
    parent_t: i64,
    source: i64,
    east: (i64, i64),
) -> Result<Publication> {
    prove_expected_publication(
        context,
        reader,
        rest,
        race,
        ExpectedPublication {
            parent_s,
            parent_t,
            historical_t: None,
            historical_state: None,
            source,
            update: 1,
            result_shape: ResultPublicationShape::Direct,
            east,
            rows: ResultRows::Public,
        },
    )
}

pub(super) enum ResultPublicationShape {
    Direct,
    Full,
}

enum ResultRows<'a> {
    Public,
    Physical {
        storage: &'a CapturedStorage,
        reader: &'a StorageRowOracle,
        label: &'a str,
    },
}

struct ExpectedPublication<'a> {
    parent_s: i64,
    parent_t: i64,
    historical_t: Option<i64>,
    historical_state: Option<&'a Value>,
    source: i64,
    update: u8,
    result_shape: ResultPublicationShape,
    east: (i64, i64),
    rows: ResultRows<'a>,
}

fn prove_expected_publication(
    context: &mut ScenarioContext,
    reader: &mut SqlSession,
    rest: &str,
    race: &Race,
    expected: ExpectedPublication<'_>,
) -> Result<Publication> {
    let ExpectedPublication {
        parent_s,
        parent_t,
        historical_t,
        historical_state,
        source,
        update,
        result_shape,
        east,
        rows,
    } = expected;
    let metadata = load_metadata(context, rest, "ns", &race.storage)?;
    let state = load_metadata(context, rest, "ns", &race.state)?;
    let s = window_snapshot(&metadata)?;
    let t = match historical_t {
        Some(snapshot) => snapshot,
        None => window_snapshot(&state)?,
    };
    let state_evidence = historical_state.unwrap_or(&state);
    let full_refresh_stages = verify_result_topology(&metadata, parent_s, s, result_shape)?;
    ensure!(
        snapshot_parent(state_evidence, t)? == parent_t
            && children(state_evidence, parent_t)? == [t],
        "private state snapshot {t} must be the only direct child of {parent_t}"
    );
    ensure!(
        state["table-uuid"].as_str() == Some(race.state_uuid.as_str())
            && state_evidence["table-uuid"] == state["table-uuid"]
    );
    let s_summary = summary(&metadata, s)?;
    let t_summary = summary(state_evidence, t)?;
    ensure!(publication_points(s_summary)? == (t, source));
    let p_frame = s_summary[RECORD]
        .as_str()
        .context("missing exact S publication record")?;
    let published = record(p_frame)?;
    let t_frame = t_summary[STATE_RECORD]
        .as_str()
        .context("missing exact T state record")?;
    let t_record = record(t_frame)?;
    let fields = proto_fields(&t_record.payload)?;
    ensure!(
        fields
            .iter()
            .any(|(tag, bytes)| *tag == 4 && bytes == &[update])
            && fields.iter().any(|(tag, bytes)| {
                *tag == 5 && published.binding.as_deref() == Some(hex_bytes(bytes).as_str())
            }),
        "the race did not write the declared update kind under P's exact binding",
    );
    let bag = match rows {
        ResultRows::Public => verify_visible_bag(context, reader, race, source, east)?,
        ResultRows::Physical {
            storage,
            reader: row_reader,
            label,
        } => {
            let expected = fixture_bag(race, east);
            let independent = source_bag(context, reader, race, source)?;
            let bag = require_fixture_bag(&independent.rows, &expected)?;
            storage.assert_aggregate_rows(context, row_reader, &metadata, "n", &expected, label)?;
            bag
        }
    };
    let compact = compact_publication(&published.payload, true)?;
    let refresh =
        RefreshState::from_summary(s_summary)?.context("S has no standard refresh-state")?;
    ensure!(
        refresh.source_states
            == [SourceState::Table {
                catalog: CATALOG.into(),
                namespace: vec!["ns".into()],
                name: race.source.clone(),
                uuid: race.source_uuid.clone(),
                snapshot_id: Some(source),
                reference: Some("main".into()),
            }],
        "standard S publication changed the exact source selection"
    );
    let state_record = aggregate_state_evidence(t_frame, &[(0, race.source_uuid.as_bytes())])?;
    ensure!(
        state_record.view_version_id == refresh.view_version_id,
        "S and its original T computation disagree about V's version"
    );
    ensure!(
        RefreshState::from_summary(t_summary)?.is_none(),
        "private T contains a public refresh-state"
    );
    Ok(Publication {
        s,
        t,
        source,
        s_uuid: metadata["table-uuid"]
            .as_str()
            .context("S has no UUID")?
            .to_owned(),
        binding: published.binding.context("S P does not bind B")?,
        publication_uuid: format_uuid(&compact.id),
        view_version_id: refresh.view_version_id,
        refresh_start_timestamp_ms: refresh.refresh_start_timestamp_ms,
        record_sha256: hex_digest(p_frame),
        t_record_sha256: hex_digest(t_frame),
        ordered_inputs_sha256: ordered_source_states_sha256(&refresh.source_states)?,
        full_refresh_stages,
        bag,
    })
}

pub(super) fn verify_result_topology(
    metadata: &Value,
    parent: i64,
    selected: i64,
    shape: ResultPublicationShape,
) -> Result<Option<FullRefreshStages>> {
    let immediate = snapshot_parent(metadata, selected)?;
    match shape {
        ResultPublicationShape::Direct => {
            ensure!(
                immediate == parent && children(metadata, parent)? == [selected],
                "result snapshot {selected} must be the only direct child of {parent}, observed parent {immediate}"
            );
            Ok(None)
        }
        ResultPublicationShape::Full => {
            let snapshots = metadata["snapshots"]
                .as_array()
                .context("result has no snapshot history")?;
            let get = |id| {
                snapshots
                    .iter()
                    .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(id))
                    .with_context(|| format!("missing result snapshot {id}"))
            };
            let delete = get(immediate)?;
            let append = get(selected)?;
            let uuid = metadata["table-uuid"]
                .as_str()
                .context("result has no table UUID")?;
            let stages = FullRefreshStages::observe(uuid, Some(parent), selected, delete, append)
                .with_context(|| format!("result refresh must attach witnessed Delete {immediate} and Append {selected} to parent {parent}"))?;
            ensure!(
                children(metadata, parent)? == [immediate]
                    && children(metadata, immediate)? == [selected]
                    && delete["summary"].get(RECORD).is_none(),
                "the actual result parent must have a single full replacement with P only on its Append"
            );
            Ok(Some(stages))
        }
    }
}

fn verify_visible_bag(
    context: &mut ScenarioContext,
    reader: &mut SqlSession,
    race: &Race,
    source: i64,
    east: (i64, i64),
) -> Result<Vec<(String, i64, i64)>> {
    let visible = query(
        context,
        reader,
        &format!(
            "SELECT region, n, total FROM {} ORDER BY region",
            qualified(&race.target)
        ),
        "read the complete binding-backed visible bag",
    )?;
    let independent = source_bag(context, reader, race, source)?;
    ensure!(
        visible.rows == independent.rows,
        "the public result disagrees with the definition at the expected source endpoint"
    );
    require_fixture_bag(&visible.rows, &fixture_bag(race, east))
}

fn source_bag(
    context: &mut ScenarioContext,
    reader: &mut SqlSession,
    race: &Race,
    source: i64,
) -> Result<StatementResult> {
    query(
        context,
        reader,
        &format!(
            "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM {} FOR VERSION AS OF {source} GROUP BY region ORDER BY region",
            qualified(&race.source)
        ),
        "evaluate the definition with rewrite disabled at the recorded source endpoint",
    )
}

fn fixture_bag(race: &Race, east: (i64, i64)) -> [(&str, i64, i64); 2] {
    [
        ("east", east.0, east.1),
        (
            race.cold_key,
            COLD_ROWS,
            (1..=COLD_ROWS).map(|id| id % 8191).sum(),
        ),
    ]
}

fn require_fixture_bag(
    rows: &[Vec<TrinoValue>],
    expected: &[(&str, i64, i64)],
) -> Result<Vec<(String, i64, i64)>> {
    let bag = rows
        .iter()
        .map(|row| match row.as_slice() {
            [
                TrinoValue::Text(region),
                TrinoValue::Integer(count),
                TrinoValue::Text(total),
            ] => Ok((region.clone(), *count, total.parse::<i64>()?)),
            _ => bail!("unexpected aggregate bag member {row:?}"),
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        bag.iter()
            .map(|(region, count, total)| (region.as_str(), *count, *total))
            .eq(expected.iter().copied()),
        "the complete bag differs from the independently generated oracle: {bag:?}"
    );
    Ok(bag)
}

fn terminal_failure(
    context: &ScenarioContext,
    actor: &JoinedSqlResult,
    action: &str,
) -> Result<StatementFailure> {
    let Err(error) = actor.recv_timeout(context.remaining(action)?)? else {
        bail!("the competing statement did not fail")
    };
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<StatementFailure>().cloned())
        .with_context(|| format!("preserve the original typed failure: {error:#}"))
}

fn snapshot_ids(metadata: &Value) -> Result<Vec<i64>> {
    metadata["snapshots"]
        .as_array()
        .context("missing snapshot list")?
        .iter()
        .map(|snapshot| {
            snapshot["snapshot-id"]
                .as_i64()
                .context("missing exact snapshot id")
        })
        .collect()
}

fn snapshot_parent(metadata: &Value, id: i64) -> Result<i64> {
    metadata["snapshots"]
        .as_array()
        .context("missing snapshot list")?
        .iter()
        .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(id))
        .and_then(|snapshot| snapshot["parent-snapshot-id"].as_i64())
        .context("missing exact published parent")
}

fn children(metadata: &Value, parent: i64) -> Result<Vec<i64>> {
    metadata["snapshots"]
        .as_array()
        .context("missing snapshot list")?
        .iter()
        .filter(|snapshot| snapshot["parent-snapshot-id"].as_i64() == Some(parent))
        .map(|snapshot| {
            snapshot["snapshot-id"]
                .as_i64()
                .context("missing child snapshot id")
        })
        .collect()
}

fn is_commit(event: &CatalogRequestEvent, table: &str, kind: RetainedMvCommit) -> bool {
    matches!(
        event, CatalogRequestEvent::Received {
            path,
            mv_commit: Some(commit),
            ..
        } if path.ends_with(&format!("/tables/{table}")) && commit.kinds.contains(&kind)
    )
}

fn count_commits(trace: &Trace, table: &str, kind: RetainedMvCommit) -> usize {
    trace
        .catalog
        .iter()
        .filter(|event| is_commit(&event.event, table, kind))
        .count()
}

fn one_commit(
    trace: &Trace,
    table: &str,
    kind: RetainedMvCommit,
) -> Result<(u64, MvCommitObservation)> {
    let mut requests = trace
        .catalog
        .iter()
        .filter(|event| is_commit(&event.event, table, kind));
    let event = requests
        .next()
        .with_context(|| format!("no recorded {kind:?} request for {table}"))?;
    ensure!(
        requests.next().is_none(),
        "the original {kind:?} was dispatched again"
    );
    let CatalogRequestEvent::Received {
        mv_commit: Some(commit),
        ..
    } = &event.event
    else {
        unreachable!()
    };
    Ok((event.request_id, commit.as_ref().clone()))
}

fn response(trace: &Trace, request: u64) -> Result<u16> {
    trace
        .catalog
        .iter()
        .find_map(|event| match event.event {
            CatalogRequestEvent::DownstreamResponse { status } if event.request_id == request => {
                Some(status)
            }
            _ => None,
        })
        .context("retained request has no actual catalog response")
}

fn client_response(trace: &Trace, request: u64) -> Result<u16> {
    trace
        .catalog
        .iter()
        .find_map(|event| match event.event {
            CatalogRequestEvent::ClientResponse { status } if event.request_id == request => {
                Some(status)
            }
            _ => None,
        })
        .context("retained request has no response through the live client handler")
}

fn prove_same_parent(
    race: &Race,
    winner: &Trace,
    loser: &Trace,
    published: &Publication,
    loser_status: u16,
) -> Result<()> {
    let (request_w, w) = one_commit(winner, &race.state, RetainedMvCommit::AggregateState)?;
    let (request_l, l) = one_commit(loser, &race.state, RetainedMvCommit::AggregateState)?;
    ensure!(
        response(winner, request_w)? == 200
            && response(loser, request_l)? == 409
            && client_response(winner, request_w)? == 200
            && client_response(loser, request_l)? == loser_status
    );
    ensure!(
        w.expected_main_snapshot == Some(race.original_t)
            && w.expected_main_snapshot == l.expected_main_snapshot
            && w.expected_table_uuid.as_deref() == Some(race.state_uuid.as_str())
            && w.expected_table_uuid == l.expected_table_uuid
            && w.new_main_snapshot == Some(published.t)
            && l.new_main_snapshot != w.new_main_snapshot
            && w.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
            && l.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
            && w.snapshot_record_sha256.get(STATE_RECORD) == Some(&published.t_record_sha256)
    );
    let (_, request) = one_commit(winner, &race.storage, RetainedMvCommit::Publication)?;
    assert_publication_request(&request, published)?;
    Ok(())
}

fn assert_publication_request(
    request: &MvCommitObservation,
    published: &Publication,
) -> Result<()> {
    let observed = request
        .aggregate_publication
        .as_ref()
        .context("dispatch has no private aggregate publication")?;
    ensure!(
        request.expected_table_uuid.as_deref() == Some(published.s_uuid.as_str())
            && request.new_main_snapshot == Some(published.s)
            && request.full_refresh_stages == published.full_refresh_stages
            && observed.binding == published.binding
            && observed.state_snapshot == published.t
            && observed.view_version_id == published.view_version_id
            && observed.refresh_start_timestamp_ms == published.refresh_start_timestamp_ms
            && format_uuid(&observed.publication_id) == published.publication_uuid
            && observed.ordered_inputs_sha256 == published.ordered_inputs_sha256
            && request.snapshot_record_sha256.get(RECORD) == Some(&published.record_sha256),
        "the operative publication is not the winner's exact requested record",
    );
    Ok(())
}

fn require_no_other_publication(race: &Race, original: &Trace) -> Result<()> {
    ensure!(
        original.catalog.iter().all(|event|!matches!(&event.event,CatalogRequestEvent::Received{path,method,..} if method=="POST" && path.ends_with(&format!("/namespaces/ns/tables/{}",race.storage)))),
        "the losing T request authorized an extra S dispatch",
    );
    Ok(())
}

fn assert_record_absent(metadata: &Value, request: &MvCommitObservation) -> Result<()> {
    let digest = request
        .snapshot_record_sha256
        .get(STATE_RECORD)
        .context("the original T has no recorded payload digest")?;
    for id in snapshot_ids(metadata)? {
        if let Some(frame) = summary(metadata, id)?[STATE_RECORD].as_str() {
            ensure!(
                &hex_digest(frame) != digest,
                "the original T record remains directly observable"
            );
        }
    }
    Ok(())
}

fn data_writes(events: &[S3WriteEvent], storage: &Value) -> Result<BTreeSet<String>> {
    object_writes(events, storage, "data/")
}

fn object_writes(
    events: &[S3WriteEvent],
    storage: &Value,
    suffix: &str,
) -> Result<BTreeSet<String>> {
    let location = storage["location"]
        .as_str()
        .context("table location required for object evidence")?;
    let (_, path) = location
        .split_once("://")
        .context("object-store table location has no scheme")?;
    let prefix = format!("/{}/{suffix}", path.trim_end_matches('/'));
    Ok(events
        .iter()
        .filter(|event| {
            matches!(event.operation, S3Operation::Put | S3Operation::Complete)
                && event.object_path.starts_with(&prefix)
                && event
                    .status
                    .is_some_and(|status| (200..300).contains(&status))
        })
        .map(|event| event.object_path.clone())
        .collect())
}

fn verify_retained_objects(
    staged: &BTreeSet<String>,
    object_exists: &dyn Fn(&str) -> Result<bool>,
) -> Result<()> {
    for path in staged {
        ensure!(
            object_exists(&S3WriteEvent::object_location(path)?)?,
            "the independent object reader could not locate original staged file {path}"
        );
    }
    Ok(())
}

fn hex_digest(frame: &str) -> String {
    format!("{:x}", Sha256::digest(frame))
}

fn hex_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn format_uuid(bytes: &[u8]) -> String {
    let hex = hex_bytes(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}
