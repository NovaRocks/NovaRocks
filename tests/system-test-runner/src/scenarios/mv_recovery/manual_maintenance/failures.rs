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

fn submit(context: &ScenarioContext, conn: &SqlSession, sql: impl Into<String>) -> JoinedSqlResult {
    let sql = sql.into();
    let mut session = conn.clone();
    let deadline = context.deadline();
    spawn_cancellable_sql_actor(move |cancel| {
        run_original_mv_statement(&mut session, &sql, deadline, &cancel)
    })
}

fn table_commit(table: &str) -> CatalogWireTarget {
    named_view_target(CatalogWireAction::CommitTable, "ns", table)
}

fn lose_commit_and_hide_verification(
    proxy: &FixtureControl,
    table: &str,
) -> Result<FixtureFaultGuard> {
    proxy.arm_next_for_table(
        PublicationAction::TableCommit.as_str(),
        PublicationFault::AfterCommitBeforeResponseHideTableLoad.as_str(),
        "ns",
        table,
    )
}

// Discover the random storage name from the original held CREATE. A second
// relay can now address exactly that table's first metadata-only mutation.
pub(super) fn create_receipts(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    forwarding: &FixtureControl,
) -> Result<()> {
    let rest = fixture.rest_uri();
    conn.execute("CREATE TABLE receipt_orders(k bigint) WITH (format_version=3)")?;
    for (name, hide) in [("verified_binding_mv", false), ("unknown_binding_mv", true)] {
        let start = forwarding.request_observations()?.len();
        let held = proxy.arm_wire_target(
            named_view_target(CatalogWireAction::CreateView, "ns", name),
            PublicationFault::AfterCommitHoldForCoordinatorKill,
        )?;
        let original = submit(
            context,
            conn,
            format!("CREATE MATERIALIZED VIEW {name} AS SELECT k FROM receipt_orders"),
        );
        wait_for_publication_event(
            context,
            &original,
            &held,
            "response-held-after-downstream-success",
            "inspect CREATE before its storage binding",
        )?;
        let storage = current_mv_storage_name(context, rest, "ns", name)?;
        let pending = load_metadata(context, rest, "ns", &storage)?;
        let graph = wire::Graph::from_metadata(&pending)?;
        let view = view_metadata(context, rest, name)?;
        let anchor = wire::binding_view_anchor(&graph.versions[&graph.binding].bytes()?)?;
        ensure!(graph.current.is_none() && anchor.view_uuid.is_none());
        let reads = proxy.request_observations()?.len();
        for sql in [
            format!("ALTER MATERIALIZED VIEW {name} EXECUTE optimize_manifests"),
            format!("REFRESH MATERIALIZED VIEW {name}"),
        ] {
            let denied = conn
                .execute(sql)
                .expect_err("the pending binding cannot authorize mutations");
            mv_public_error(&denied)?;
        }
        require_read_only_catalog_requests(proxy, reads)?;
        ensure!(load_metadata(context, rest, "ns", &storage)? == pending);
        let fault = if hide {
            lose_commit_and_hide_verification(forwarding, &storage)?
        } else {
            forwarding.arm_wire_target(
                table_commit(&storage),
                PublicationFault::AfterCommitBeforeResponse,
            )?
        };
        held.finish()?;
        let response = original
            .recv_timeout(context.remaining("join original CREATE after lost binding response")?)?;
        let evidence = fault.finish()?;
        if hide {
            let error = response.expect_err("CREATE cannot confirm the storage binding");
            save(
                context,
                "unverified-create",
                &json!({"failure":format!("{error:#}"),"receipt":evidence.summary()}),
            )?;
        } else {
            response?;
        }
        let requests = forwarding.request_observations()?;
        let trace = &requests[start..];
        ensure!(
            !trace.iter().any(
                |r| matches!(&r.event,CatalogRequestEvent::Received{method,..} if method=="DELETE")
            ),
            "CREATE compensated a published object"
        );
        let bound = load_metadata(context, rest, "ns", &storage)?;
        ensure!(
            bound["table-uuid"] == pending["table-uuid"]
                && view_metadata(context, rest, name)? == view
                && current_mv_storage_name(context, rest, "ns", name)? == storage
        );
        require_bound_create(context, rest, forwarding, name, &storage, &bound)?;
        save(
            context,
            &format!("pending-{name}"),
            &json!({"pending":pending,"view":view,"trace":trace}),
        )?;
    }
    Ok(())
}

pub(super) fn run(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
    tables: &Tables,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let before = tables.load(context, rest)?;
    let counts = tables.counts(proxy);
    let denied = proxy.arm_wire_target(
        table_commit(&tables.result),
        PublicationFault::BeforeDispatchForbidden,
    )?;
    let failure = conn
        .execute(MANIFESTS)
        .expect_err("S refusal must stop the whole statement");
    mv_public_error(&failure)?;
    ensure!(
        denied
            .finish()?
            .summary()
            .contains("forbidden-not-dispatched")
    );
    ensure!(tables.load(context, rest)? == before && tables.counts(proxy) == counts);
    let offset = proxy.request_observations()?.len();
    let fault = lose_commit_and_hide_verification(proxy, &tables.state)?;
    let failure = conn
        .execute(MANIFESTS)
        .expect_err("an unverified T must not return partial metrics");
    let error = mv_public_error(&failure)?;
    let evidence = fault.finish()?;
    let events = proxy.request_observations()?;
    let trace = &events[offset..];
    let after = tables.load(context, rest)?;
    save(
        context,
        "lost-state-receipt",
        &json!({"before":before,"after":after,"trace":trace,"receipt":evidence.summary(),"error":error.message}),
    )?;
    ensure!(
        error
            .message
            .contains("external effect disposition=KnownCommitted do_not_retry=true"),
        "lost S's confirmed effect: {error:?}"
    );
    let commit_id = trace
        .iter()
        .find(|r| {
            r.wire
                .as_ref()
                .is_some_and(|w| w.target == table_commit(&tables.state))
        })
        .context("missing T commit request")?
        .request_id;
    let lost = trace
        .iter()
        .position(|r| {
            matches!(
                r.event,
                CatalogRequestEvent::DownstreamResponseSuppressed { status: 200..=299 }
            ) && r.request_id == commit_id
        })
        .context("missing successful suppressed T response")?;
    ensure!(
        trace[lost + 1..].iter().any(|r| r
            .wire
            .as_ref()
            .is_some_and(|w| w.target
                == named_view_target(CatalogWireAction::LoadTable, "ns", &tables.state))),
        "T was never reloaded"
    );
    for (i, now) in tables.counts(proxy).into_iter().enumerate() {
        require_content_commit_count(counts[i], now, 1)?;
        let head = window_snapshot(&after[i])?;
        ensure!(
            head != window_snapshot(&before[i])?
                && summary(&after[i], head)?["operation"] == "replace"
        );
    }
    let counts = tables.counts(proxy);
    require_metrics(&conn.execute(MANIFESTS)?, &[])?;
    ensure!(
        counts == tables.counts(proxy) && after == tables.load(context, rest)?,
        "a new command repeated committed work"
    );
    concurrent_expiry(context, conn, fixture, proxy, tables)?;
    cancel_after_result(context, conn, fixture, proxy, tables)?;
    broken_equivalence(context, conn, fixture, objects, tables)
}

fn concurrent_expiry(
    context: &mut ScenarioContext,
    conn: &SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    tables: &Tables,
) -> Result<()> {
    private_aggregate::with_successor(
        context,
        fixture,
        "manual-peer",
        Some(true),
        |context, _, peer, peer_proxy, _| {
            peer.execute(format!("USE {CATALOG}.ns"))?;
            let rest = fixture.rest_uri();
            let before = tables.load(context, rest)?;
            let rewritten = window_snapshot(&before[0])?;
            let carrier = wire::Graph::from_metadata(&before[0])?
                .publication
                .context("missing publication before concurrent expiry")?;
            let basis = tables.counts(proxy)[0];
            let held = proxy.arm_next_for_table(
                PublicationAction::TableCommit.as_str(),
                PublicationFault::BeforeRequirementCheckHoldForConcurrentShell.as_str(),
                "ns",
                &tables.result,
            )?;
            let original = submit(context, conn, EXPIRE);
            wait_for_publication_event(
                context,
                &original,
                &held,
                "before-requirement-check-hold",
                "let a second coordinator advance the original expiry basis",
            )?;
            ensure!(tables.load(context, rest)? == before);
            let advanced = publication::optimize(context, peer, fixture, peer_proxy, tables)?;
            let head = window_snapshot(&advanced[0])?;
            let evidence = held.finish()?;
            original.recv_timeout(
                context.remaining("join the competing expiry after reloading the current head")?,
            )??;
            let after = tables.load(context, rest)?;
            let retried = tables.counts(proxy)[0];
            ensure!(
                retried.table_commit_forwarded == basis.table_commit_forwarded + 2
                    && retried.table_commit_succeeded == basis.table_commit_succeeded + 1
                    && retried.table_commit_pending == 0,
                "expected one conflict and one recomputed expiry: {basis:?} -> {retried:?}"
            );
            let table = TableReader::new(fixture).open(context, "ns", &tables.result)?;
            table.require_window(head, rewritten)?;
            table.require_parent(rewritten, carrier)?;
            ensure!(
                summary(&after[0], carrier)? == summary(&before[0], carrier)?
                    && summary(&after[0], rewritten)? == summary(&before[0], rewritten)?
                    && after[0]["table-uuid"] == before[0]["table-uuid"]
            );
            let graph = wire::Graph::from_metadata(&after[0])?;
            ensure!(
                graph.publication == Some(carrier) && graph.snapshots.len() == 3,
                "the retry must retain only the original publication and both rewrites"
            );
            save(
                context,
                "concurrent-expiry",
                &json!({"before":before,"competing":advanced,"after":after,"receipt":evidence.summary()}),
            )
        },
    )
}

fn cancel_after_result(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    tables: &Tables,
) -> Result<()> {
    // Start a new generation of candidates after the competing compaction.
    // Expiration can break the state equivalence chain, so the first refresh
    // may replace all of S. A second delta gives S a separate live manifest.
    for row in ["('north', 4)", "('south', 5)"] {
        conn.execute(format!("INSERT INTO aggregate_orders VALUES {row}"))?;
        conn.execute(REFRESH)?;
    }
    let rest = fixture.rest_uri();
    let before = tables.load(context, rest)?;
    let counts = tables.counts(proxy);
    let held = proxy.arm_wire_target(
        table_commit(&tables.result),
        PublicationFault::AfterCommitHoldForCoordinatorKill,
    )?;
    let actor = submit(context, conn, MANIFESTS);
    wait_for_publication_event(
        context,
        &actor,
        &held,
        "response-held-after-downstream-success",
        "cancel while the original S receipt is still in flight",
    )?;
    let landed = tables.load(context, rest)?;
    ensure!(window_snapshot(&landed[0])? != window_snapshot(&before[0])? && before[1] == landed[1]);
    actor.cancel_original()?;
    held.finish()?;
    let failure = actor
        .recv_timeout(context.remaining("join cancelled maintenance")?)?
        .expect_err("cancelled command returned metrics");
    ensure!(tables.load(context, rest)? == landed);
    let cancelled = tables.counts(proxy);
    require_content_commit_count(counts[0], cancelled[0], 1)?;
    require_content_commit_count(counts[1], cancelled[1], 0)?;
    let new = conn.execute(MANIFESTS)?;
    let completed = tables.counts(proxy);
    require_content_commit_count(cancelled[0], completed[0], 0)?;
    require_content_commit_count(cancelled[1], completed[1], 1)?;
    save(
        context,
        "cancelled",
        &json!({"before":before,"landed":landed,"error":format!("{failure:#}"),"retry":new.query_id,"after":tables.load(context,rest)?}),
    )
}

// Keep the original published state and an equivalent grandchild, but remove
// the only snapshot which can prove the two generations are connected.
fn broken_equivalence(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    objects: &S3WriteFault,
    tables: &Tables,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let [s, t] = tables.load(context, rest)?;
    let original = window_snapshot(&s)?;
    let carrier = wire::Graph::from_metadata(&s)?
        .publication
        .context("missing publication after manifest rewrite")?;
    let (published, _) = publication_points(summary(&s, carrier)?)?;
    let first = window_snapshot(&t)?;
    ensure!(published != first && summary(&t, first)?["operation"] == "replace");
    let last = physical_table::compact_table(context, fixture, "ns", &tables.state, first)?.after;
    let full = load_metadata(context, rest, "ns", &tables.state)?;
    let broken = commit_updates(
        context,
        rest,
        "ns",
        &tables.state,
        &full,
        vec![json!({"action":"remove-snapshots","snapshot-ids":[first]})],
        "drop-state-bridge",
    )?;
    ensure!(
        window_snapshot(&broken)? == last
            && summary(&broken, first).is_err()
            && summary(&broken, published).is_ok()
    );
    conn.execute("UPDATE aggregate_orders SET amount=26 WHERE region='east' AND amount=20")?;
    let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let plan = mv_text_lines(&conn.execute(format!("EXPLAIN {REFRESH}"))?)?;
    let offset = objects.events().len();
    conn.execute(REFRESH)?;
    let trace = objects.events();
    let io = &trace[offset..];
    let [result, state] = tables.load(context, rest)?;
    private_aggregate::require_full(&result, original)?;
    let (target, endpoint) = publication_points(summary(&result, window_snapshot(&result)?)?)?;
    ensure!(target == window_snapshot(&state)? && endpoint == window_snapshot(&source)?);
    let reads = private_aggregate::data_requests(io, &source, S3Operation::Get)?;
    let state_reads = private_aggregate::data_requests(io, &state, S3Operation::Get)?;
    ensure!(
        !state_reads.is_empty()
            || tables
                .cold_files
                .iter()
                .any(|file| reads.contains(file.as_str())),
        "the rebuild consumed neither T nor the full source"
    );
    conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let expected = conn.execute(
        "SELECT region,COUNT(*),SUM(amount) FROM aggregate_orders GROUP BY region ORDER BY region",
    )?;
    let visible =
        conn.execute("SELECT region,orders,total FROM aggregate_orders_mv ORDER BY region")?;
    ensure!(visible.rows == expected.rows);
    save(
        context,
        "broken-state-chain",
        &json!({"original":t,"full":full,"missing":first,"broken":broken,"S":result,"T":state,"source":source,"reads":io,"explain":plan,"visible":format!("{:?}",visible.rows)}),
    )
}
