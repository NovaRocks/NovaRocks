// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

//! External creation and deletion, followed by both orders of reader-local DROP.

use super::*;

pub(super) const FILE: &str = file!();
const NS: &str = "ns";
const NAME: &str = "external_total";

pub(super) fn run(
    context: &mut ScenarioContext,
    lake: &Lake,
    writer: &mut SqlSession,
) -> Result<()> {
    let proxy = lake.reader.control()?;
    let scan = Scan::new(context, "external");
    context.action("start with an empty lake on an admitted reader");
    scan.ready(context.handle(), &[A])?;
    let start = proxy.request_observations()?.len();
    scan.release("first")?;
    let events = scan.merge(context.handle(), 2)?;
    publication(&events, 1, "regular", "complete", &[])?;
    check_scan(&events, 2, None)?;
    context.action("publish a new MV after the reader has finished discovery");
    let mv = Target::create(context, writer, lake, NS, NAME)?;
    scan.release("merge-2")?;
    let events = scan.merge(context.handle(), 4)?;
    publication(&events, 2, "regular", "complete", &[])?;
    entries(detail(&events, 3, "begin")?, &[])?;
    check_scan(&events, 3, Some(&mv))?;
    publication(&events, 3, "regular", "complete", &[&mv])?;
    check_scan(&events, 4, Some(&mv))?;
    background(&proxy, start)?;
    mv.verify(context, lake, "external-hit", true)?;

    // No reader SQL between this offset and the complete empty publication.
    context.action("drop externally while the reader still has a complete old observation");
    let start = proxy.request_observations()?.len();
    writer.execute(format!("DROP MATERIALIZED VIEW {A}.{NS}.{NAME}"))?;
    scan.release("merge-4")?;
    let events = scan.merge(context.handle(), 6)?;
    publication(&events, 4, "regular", "complete", &[&mv])?;
    entries(detail(&events, 5, "begin")?, &[&mv])?;
    check_scan(&events, 5, None)?;
    publication(&events, 5, "regular", "complete", &[])?;
    check_scan(&events, 6, None)?;
    background(&proxy, start)?;
    mv.verify(context, lake, "external-miss", false)?;

    context.action("drop on this FE after reading the old UUID but before merging it");
    let replacement = Target::publish(context, writer, lake, NS, NAME)?;
    ensure!(
        replacement.uuid != mv.uuid,
        "external replacement retained the old UUID"
    );
    let start = proxy.request_observations()?.len();
    scan.release("merge-6")?;
    let events = scan.merge(context.handle(), 8)?;
    publication(&events, 6, "regular", "complete", &[])?;
    publication(&events, 7, "regular", "complete", &[&replacement])?;
    entries(detail(&events, 8, "begin")?, &[&replacement])?;
    check_scan(&events, 8, Some(&replacement))?;
    background(&proxy, start)?;
    let mut reader = connect(context)?;
    reader.execute(format!("DROP MATERIALIZED VIEW {A}.{NS}.{NAME}"))?;
    drop(reader);
    let events = scan.wait(context.handle(), "before-merge", |events| {
        events.iter().any(|e| e["event"] == "drop")
    })?;
    removed(&events, 8, &replacement)?;
    ensure!(
        !events
            .iter()
            .any(|e| e["event"] == "published" && e["round"] == 8),
        "DROP did not precede the merge"
    );
    scan.release("merge-8")?;
    let events = scan.published(context.handle(), 8)?;
    publication(&events, 8, "regular", "complete", &[])?;
    ensure!(
        events
            .iter()
            .all(|e| e["event"] != "admitted" || e["round"] == 0),
        "unexpected readmission: {events:?}"
    );
    replacement.verify(context, lake, "local-miss", false)?;

    let cold = Target::publish(context, writer, lake, NS, NAME)?;
    ensure!(cold.uuid != replacement.uuid && cold.uuid != mv.uuid);
    restart_with_interval(context, FAST, SLOW)?;
    reverse(context, lake, &proxy, &cold)
}

fn check_scan(events: &[Value], round: u64, mv: Option<&Target>) -> Result<()> {
    let coverage = catalog(events, round, "coverage", A)?;
    let expected = mv.into_iter().map(|v| &v.uuid).collect::<Vec<_>>();
    ensure!(
        coverage["views"] == json!(expected)
            && coverage["failed_views"] == json!([])
            && coverage["failed_namespaces"] == json!([]),
        "unexpected scan at round {round}: {coverage}"
    );
    Ok(())
}

fn removed(events: &[Value], round: u64, mv: &Target) -> Result<()> {
    let drop = detail(events, round, "drop")?;
    ensure!(
        drop["catalog"] == A && drop["view"] == NAME && drop["uuid"] == mv.uuid,
        "wrong DROP observation: {drop}"
    );
    entries(drop, &[])
}

fn gauge(context: &mut ScenarioContext, scan: &Scan, stage: &str, expected: f64) -> Result<()> {
    let timeout = context.remaining("read current MV index size")?;
    let response = context
        .handle()
        .coordinator_management_get("/metrics", timeout)?;
    ensure!(response.status == 200, "metrics status {}", response.status);
    let samples = response
        .body
        .lines()
        .filter_map(|line| line.strip_prefix("novarocks_mv_reconciliation_index_entries "))
        .collect::<Vec<_>>();
    scan.evidence(stage, &json!({"index_entries":samples}))?;
    ensure!(
        matches!(samples.as_slice(),[v] if v.trim().parse::<f64>()==Ok(expected)),
        "unexpected MV index gauge at {stage}: {samples:?}"
    );
    Ok(())
}

fn reverse(
    context: &mut ScenarioContext,
    lake: &Lake,
    proxy: &FixtureControl,
    mv: &Target,
) -> Result<()> {
    context.action("hold the reader's DELETE after verification while the reader index is empty");
    let scan = Scan::new(context, "reverse");
    scan.ready(context.handle(), &[A])?;
    gauge(context, &scan, "cold", 0.0)?;
    let mut reader = connect(context)?;
    let deadline = context.deadline();
    let start = proxy.request_observations()?.len();
    let deletion = named_view_target(CatalogWireAction::DropView, NS, NAME);
    let hold = proxy.arm_wire_target(
        deletion.clone(),
        PublicationFault::BeforeDispatchHoldForConcurrentShell,
    )?;
    let actor = spawn_cancellable_sql_actor(move |cancel| {
        run_original_mv_statement(
            &mut reader,
            &format!("DROP MATERIALIZED VIEW {A}.{NS}.{NAME}"),
            deadline,
            &cancel,
        )
    });
    let phase = (|| {
        wait_for_publication_event(
            context,
            &actor,
            &hold,
            "before-requirement-check-hold",
            "wait for the exact verified public DELETE",
        )?;
        let log = proxy.request_observations()?;
        let before = &log[start..];
        let ids = received(before, &deletion);
        let [id] = ids.as_slice() else {
            bail!("expected one held DELETE, got {ids:?}")
        };
        ensure!(
            !before
                .iter()
                .any(|r| r.request_id == *id && matches!(r.event, CatalogRequestEvent::Forwarded)),
            "DELETE escaped the hold"
        );
        let loads = received(
            before,
            &named_view_target(CatalogWireAction::LoadView, NS, NAME),
        );
        ensure!(before.iter().any(|r|r.request_id<*id && loads.contains(&r.request_id) &&
            matches!(&r.event,CatalogRequestEvent::DownstreamObject{object} if object.uuid==mv.uuid)),
            "DELETE was not preceded by a load of the original UUID");
        gauge(context, &scan, "held", 0.0)?;
        scan.release("first")?;
        let events = scan.published(context.handle(), 1)?;
        entries(detail(&events, 1, "begin")?, &[])?;
        check_scan(&events, 1, Some(mv))?;
        publication(&events, 1, "regular", "complete", &[mv])?;
        ensure!(
            !events.iter().any(|e| e["event"] == "drop"),
            "DELETE completed during hold"
        );
        background(proxy, log.len())?;
        gauge(context, &scan, "published", 1.0)
    })();
    let release = scan.finish(hold, "held-delete", "before-requirement-check-hold");
    let result = actor
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .and_then(|statement| statement);
    control_plan::with_cleanup(phase, control_plan::with_cleanup(release, result))?;
    let events = scan.wait(context.handle(), "removed", |events| {
        events.iter().any(|e| e["event"] == "drop")
    })?;
    removed(&events, 1, mv)?;
    let order = events
        .iter()
        .filter_map(|e| e["event"].as_str())
        .filter(|kind| matches!(*kind, "begin" | "published" | "drop"))
        .collect::<Vec<_>>();
    ensure!(
        order == ["begin", "published", "drop"],
        "unexpected intervening publication: {events:?}"
    );
    let log = proxy.request_observations()?;
    responses(&log[start..], &deletion, &[(Some(204), 204)])?;
    gauge(context, &scan, "after-delete", 0.0)?;
    mv.verify(context, lake, "reverse-miss", false)
}
