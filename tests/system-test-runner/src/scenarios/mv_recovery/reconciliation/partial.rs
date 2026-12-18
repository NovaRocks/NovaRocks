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

//! Distinguish a binding retry, an admission wake and two fine-grained failures.

use super::*;

pub(super) const FILE: &str = file!();

pub(super) fn run(
    context: &mut ScenarioContext,
    a: &Lake,
    b: &Lake,
    writer: &mut SqlSession,
) -> Result<()> {
    let scan = Scan::new(context, "dual");
    context.action("wait for both reader catalog admissions before taking startup notifications");
    scan.ready(context.handle(), &[A, B])?;
    let mut reader = connect(context)?;
    let sales = Target::create(context, &mut reader, a, "sales", "sales_old")?;
    let old = Target::create(context, &mut reader, b, "sales", "other_old")?;
    let finance = Target::create(context, writer, a, "finance", "finance_total")?;
    let new = Target::create(context, writer, b, "finance", "other_new")?;
    drop(reader);
    let all = [&sales, &finance, &old, &new];
    let first = a.reader.control()?;
    let second = b.reader.control()?;
    context.action(
        "replace only lake A's first namespace response and await the original binding retry",
    );
    let start_a = first.request_observations()?.len();
    let start_b = second.request_observations()?.len();
    let fault = first.arm_wire_target(namespace_list(), PublicationFault::IncompleteDiscovery)?;
    scan.release("first")?;
    let events = scan.published(context.handle(), 2)?;
    scan.finish(fault, "replaced", "discovery-response-replaced")?;
    let log_a = background(&first, start_a)?;
    let log_b = background(&second, start_b)?;
    responses(
        &log_a,
        &namespace_list(),
        &[(Some(200), 503), (Some(200), 200)],
    )?;
    responses(&log_b, &namespace_list(), &[(Some(200), 200)])?;
    let begin = detail(&events, 1, "begin")?;
    entries(begin, &[&sales, &old])?;
    let failed = catalog(&events, 1, "catalog", A)?;
    let success = catalog(&events, 1, "catalog", B)?;
    ensure!(failed["status"] == "failed" && success["status"] == "covered");
    let partial = [&sales, &old, &new];
    publication(&events, 1, "regular", "partial", &partial)?;
    let retry = detail(&events, 2, "begin")?;
    entries(retry, &partial)?;
    let id = &failed["runtime"];
    ensure!(
        id.is_string()
            && retry["targets"] == json!([{"catalog":A,"start":id,"pending":false,"due":[id]}]),
        "retry was not solely due to lake A's original binding: {retry}"
    );
    let recovered = catalog(&events, 2, "catalog", A)?;
    ensure!(recovered["runtime"] == *id && recovered["status"] == "covered");
    publication(&events, 2, "catch_up", "complete", &all)?;
    for round in [1, 2] {
        let published = detail(&events, round, "published")?;
        for entry in published["entries"]
            .as_array()
            .context("missing published entries")?
        {
            let expected = if entry["catalog"] == A {
                id
            } else {
                &success["runtime"]
            };
            ensure!(
                entry["runtime"] == *expected,
                "changed binding during retry: {entry}"
            );
        }
    }
    ensure!(
        events.iter().all(|e| !matches!(
            e["event"].as_str(),
            Some("admitted" | "install" | "drop")
        ) || e["round"] == 0),
        "the retry overlapped another admission or withdrawal: {events:?}"
    );
    verify_all(context, a, b, "retry", &all)?;
    late(context, a, b, &all)?;
    scoped(context, a, b, writer, &all)
}

fn verify_all(
    context: &mut ScenarioContext,
    a: &Lake,
    b: &Lake,
    stage: &str,
    all: &[&Target],
) -> Result<()> {
    for target in all {
        let lake = if target.catalog == A { a } else { b };
        target.verify(context, lake, stage, true)?;
    }
    Ok(())
}

fn late(context: &mut ScenarioContext, a: &Lake, b: &Lake, all: &[&Target; 4]) -> Result<()> {
    context.action("hold lake A before its first installation and serve an ordinary query");
    restart_coordinator(context, "restart only the reader for delayed installation")?;
    let scan = Scan::new(context, "late");
    scan.held(context.handle(), "install", 0)?;
    scan.ready(context.handle(), &[B])?;
    let proxy = a.reader.control()?;
    let other = b.reader.control()?;
    let start = proxy.request_observations()?.len();
    let start_other = other.request_observations()?.len();
    scan.release("first")?;
    let mut sql = connect(context)?;
    let result = sql.execute("SELECT 1")?;
    ensure!(
        matches!(result.rows.as_slice(),[row] if matches!(row.as_slice(),[TrinoValue::Integer(1)])),
        "ordinary query failed during installation"
    );
    let first = scan.published(context.handle(), 1)?;
    ensure!(
        catalog(&first, 1, "catalog", A)?["status"] == "unavailable"
            && !first
                .iter()
                .any(|e| e["event"] == "admitted" && e["detail"]["catalog"] == A),
        "first scan waited for lake A"
    );
    publication(&first, 1, "regular", "partial", &[all[2], all[3]])?;
    scan.release("install")?;
    let events = scan.wait(context.handle(), "admission-recovery", |events| {
        events
            .iter()
            .any(|e| e["event"] == "admitted" && e["detail"]["catalog"] == A)
            && events
                .iter()
                .any(|e| e["event"] == "published" && e["round"] == 2)
    })?;
    for kind in ["install", "admitted"] {
        let attempts: Vec<_> = events
            .iter()
            .filter(|e| e["event"] == kind && e["detail"]["catalog"] == A)
            .collect();
        ensure!(
            matches!(attempts.as_slice(),[e] if e["detail"]["attempt"]==0),
            "installation was retried: {attempts:?}"
        );
    }
    let retry = detail(&events, 2, "begin")?;
    let targets = retry["targets"]
        .as_array()
        .context("no admission targets")?;
    ensure!(
        matches!(targets.as_slice(),[target] if target["catalog"]==A && target["pending"]==true && target["due"]==json!([])),
        "recovery did not use the original admission: {retry}"
    );
    publication(&events, 2, "catch_up", "complete", all)?;
    responses(
        &background(&proxy, start)?,
        &namespace_list(),
        &[(Some(200), 200)],
    )?;
    responses(
        &background(&other, start_other)?,
        &namespace_list(),
        &[(Some(200), 200)],
    )?;
    all[0].verify(context, a, "admitted", true)
}

fn scoped(
    context: &mut ScenarioContext,
    a: &Lake,
    b: &Lake,
    writer: &mut SqlSession,
    all: &[&Target; 4],
) -> Result<()> {
    restart_with_interval(context, SLOW, FAST)?;
    let scan = Scan::new(context, "denied");
    scan.ready(context.handle(), &[A, B])?;
    scan.release("first")?;
    let events = scan.merge(context.handle(), 2)?;
    publication(&events, 1, "regular", "complete", all)?;
    let [sales, finance, old, new] = *all;
    let proxy = a.reader.control()?;

    context.action("retain finance during one ListViews refusal and adopt the new sales MV");
    let added = Target::create(context, writer, a, "sales", "sales_added")?;
    let scope = CatalogWireTarget {
        action: CatalogWireAction::ListViews,
        namespace: vec!["finance".into()],
        name: None,
        destination: None,
    };
    let events = deny(context, &scan, &proxy, scope, 2)?;
    publication(&events, 2, "regular", "complete", all)?;
    let five = [sales, finance, old, new, &added];
    publication(&events, 3, "regular", "partial", &five)?;
    let coverage = catalog(&events, 3, "coverage", A)?;
    ensure!(
        coverage["failed_namespaces"] == json!(["finance"])
            && coverage["failed_views"] == json!([]),
        "wrong namespace retained: {coverage}"
    );
    finance.verify(context, a, "namespace-retained", true)?;
    added.verify(context, a, "namespace-adopted", true)?;

    context.action("retain the old sales MV during one LoadView refusal and adopt its sibling");
    let sibling = Target::create(context, writer, a, "sales", "sales_sibling")?;
    let target = named_view_target(CatalogWireAction::LoadView, sales.ns, sales.name);
    let events = deny(context, &scan, &proxy, target, 4)?;
    publication(&events, 4, "regular", "complete", &five)?;
    let six = [sales, finance, old, new, &added, &sibling];
    publication(&events, 5, "regular", "partial", &six)?;
    let coverage = catalog(&events, 5, "coverage", A)?;
    ensure!(
        coverage["failed_namespaces"] == json!([])
            && coverage["failed_views"] == json!([[sales.ns, sales.name]]),
        "wrong view retained: {coverage}"
    );
    sales.verify(context, a, "view-retained", true)?;
    sibling.verify(context, a, "view-adopted", true)?;

    scan.release("merge-6")?;
    let events = scan.published(context.handle(), 6)?;
    publication(&events, 6, "regular", "complete", &six)?;
    verify_all(context, a, b, "recovered", &six)
}

// Arm only after the previous scan has finished every GET. The following
// healthy scan also pauses before merging, so it cannot repair the evidence
// before a query has exercised the partial publication.
fn deny(
    context: &mut ScenarioContext,
    scan: &Scan,
    proxy: &FixtureControl,
    target: CatalogWireTarget,
    previous: u64,
) -> Result<Vec<Value>> {
    let start = proxy.request_observations()?.len();
    let guard = proxy.arm_wire_target(target.clone(), PublicationFault::BeforeDispatchForbidden)?;
    scan.release(&format!("merge-{previous}"))?;
    let events = scan.merge(context.handle(), previous + 2)?;
    scan.finish(
        guard,
        &format!("forbidden-{}", previous + 1),
        "forbidden-not-dispatched",
    )?;
    let log = background(proxy, start)?;
    responses(&log, &target, &[(None, 403), (Some(200), 200)])?;
    Ok(events)
}
