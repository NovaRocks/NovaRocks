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

//! Independent coordinators publish to the same lake. A held POST is released
//! only after the competing change has been verified directly in the catalog.
use super::*;
use private_aggregate_concurrent::{Actor, LateFullBasis, verify_late_full};

pub(super) fn run(c: &mut ScenarioContext, a: &mut SqlSession, lake: &Lake<'_>) -> Result<()> {
    lake.with_peer(
        c,
        PEER,
        // The repair sees two complete S replacements (four old snapshots).
        // Use the default batch so it reaches the late publication as well.
        200,
        |_, _| Ok(()),
        |c, b, peer, other| {
            for sql in [&mut *a, &mut *b] {
                sql.execute("SET SESSION novarocks_enable_materialized_view_rewrite=false")?;
            }
            let actor_a = Actor {
                user: c.sql_user().into(),
                port: c.trino_port(),
                proxy: &lake.relays.proxy.entry.control()?,
                object_events: &|| Ok(lake.relays.objects.events()),
            };
            let actor_b = Actor {
                user: peer.sql_user().into(),
                port: peer.runtime().fe_trino_port,
                proxy: &other.proxy.entry.control()?,
                object_events: &|| Ok(other.objects.events()),
            };
            verify_late_full(
                c,
                a,
                b,
                (lake.rest(), &StorageRowOracle::new(lake.fixture)),
                &actor_a,
                &actor_b,
                LateFullBasis::AutoExpired(peer),
            )?;
            property_race(c, a, b, lake)
        },
    )
}

fn property_race(
    c: &mut ScenarioContext,
    a: &mut SqlSession,
    b: &mut SqlSession,
    lake: &Lake<'_>,
) -> Result<()> {
    let label = "property_race";
    seed(a, label, "")?;
    full(a, true)?;
    let sql = refresh_sql(label);
    terminal(&a.execute(&sql)?, 2)?;
    let [s, t] = lake.pair(c, "property_race_mv")?;
    let before = History::capture(c, lake, &s)?;
    append(a, label)?;
    let start = lake.relays.offset()?;
    let entry = lake.relays.proxy.entry.control()?;
    let original;
    let publication = lake.relays.proxy.forwarding.control()?.retain_mv_commit(
        "ns",
        &s,
        RetainedMvCommit::Publication,
    )?;
    original = Original::submit(c, a, sql.clone());
    wait_for_retained_mv_commit(
        c,
        &original.actor,
        &publication,
        "hold A publication before forwarding",
    )?;
    let held = entry.arm_next_for_table(
        PublicationAction::TableCommit.as_str(),
        PublicationFault::BeforeRequirementCheckHoldForConcurrentShell.as_str(),
        "ns",
        &s,
    )?;
    publication.finish()?;
    wait_for_publication_event(
        c,
        &original.actor,
        &held,
        "before-requirement-check-hold",
        "hold A expiry before evaluating requirements",
    )?;
    let prepared = lake.load(c, &s)?;
    let held_trace = lake.relays.trace(start)?;
    let requests = expiry(&held_trace.entry, &s);
    let [post] = requests.as_slice() else {
        bail!("missing exact retained expiry POST")
    };
    let changes = post.expiry.as_ref().context("missing held expiry")?;
    ensure!(
        changes.main == window_snapshot(&prepared)?
            && prepared["table-uuid"] == changes.table_uuid
            && changes
                .removed_snapshots
                .contains(&window_snapshot(&before.metadata)?)
    );
    b.execute("ALTER MATERIALIZED VIEW property_race_mv SET PROPERTIES maintenance_enabled=false")?;
    let disabled = lake.load(c, &s)?;
    ensure!(
        disabled["properties"][ENABLE] == "false"
            && disabled["table-uuid"] == prepared["table-uuid"]
            && disabled["refs"] == prepared["refs"]
            && ids(&disabled)? == ids(&prepared)?
    );
    let released = held.finish()?;
    let result = original.finish(c)?;
    let trace = lake.relays.trace(start)?;
    let after = History::capture(c, lake, &s)?;
    let log = c.handle().fe_log_contents()?;
    save(
        c,
        "property-race",
        &json!({"prepared":prepared,"disabled":disabled,"after":after,"hold":released.trace(),"trace":trace}),
    )?;
    let removed = committed(&log, &result.query_id, &s, &after.metadata, &trace.entry)?;
    ensure!(
        removed == changes.removed_snapshots
            && removed
                == ids(&prepared)?
                    .difference(&ids(&after.metadata)?)
                    .copied()
                    .collect::<BTreeSet<_>>()
    );
    preparation(
        &log,
        &outcomes(&log, &result.query_id)?[0],
        "updates",
        Some(removed.len()),
    )?;
    before.check_files(&after, false, &BTreeSet::new())?;
    verify_rows(a, label, &after.metadata, &lake.load(c, &t)?)?;

    append(a, label)?;
    let start = lake.relays.offset()?;
    let next = a.execute(sql)?;
    terminal(&next, 2)?;
    let trace = lake.relays.trace(start)?;
    let current = History::capture(c, lake, &s)?;
    let log = c.handle().fe_log_contents()?;
    let results = outcomes(&log, &next.query_id)?;
    ensure!(results.len() == 2 && current.metadata["properties"][ENABLE] == "false");
    closed(&log, &results[0], &s, &trace, &after, &current)?;
    verify_rows(a, label, &current.metadata, &lake.load(c, &t)?)
}
