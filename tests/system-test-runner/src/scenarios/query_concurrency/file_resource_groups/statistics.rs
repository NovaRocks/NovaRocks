// SPDX-License-Identifier: Apache-2.0

use super::{ScenarioContext, Trial};
use crate::scenarios::trino_protocol::query_observation::{observe, with_original_query};
use anyhow::{Context, Result, ensure};
use serde_json::json;

pub(super) const SOURCE: &str = file!();
const PREFIX: &str = "novarocks_coordinator_resource_group_";

fn scrape(context: &mut ScenarioContext) -> Result<String> {
    let timeout = context.remaining("read resource group metrics")?;
    let response = context
        .handle()
        .coordinator_management_get("/metrics", timeout)?;
    ensure!(
        response.status == 200,
        "management scrape failed: {}",
        response.status
    );
    Ok(response
        .body
        .lines()
        .filter(|s| s.starts_with(PREFIX))
        .collect::<Vec<_>>()
        .join("\n"))
}

fn check(lines: &str, id: &str, name: &str, value: u64) -> Result<()> {
    let expected = format!("{PREFIX}{name}{{group_id=\"{id}\"}} {value}");
    ensure!(
        lines.lines().any(|line| line == expected),
        "missing {expected}: {lines}"
    );
    Ok(())
}

fn query(t: &mut Trial<'_>, source: &str, expected: &[&str]) -> Result<Vec<String>> {
    let actor = t.source(source);
    with_original_query(&actor, "SELECT 484", |query| {
        let mut rows = Vec::new();
        let mut terminal = None;
        while query.open {
            let uri = query.uri.clone();
            let page = query.get(&actor)?.assert_success()?;
            if let Some(data) = page["data"].as_array() {
                rows.extend_from_slice(data);
            }
            if !query.open {
                terminal = Some((uri, page));
            }
        }
        let (uri, page) = terminal.context("missing terminal")?;
        ensure!(
            rows == [json!([484])] && page == actor.get(&uri)?.assert_success()?,
            "unexpected result or replay"
        );
        let detail = t.observer.get(query.details.uri())?.assert_success()?;
        ensure!(
            detail["resourceGroupId"] == json!(expected)
                && detail["nova"]["resourceGroupWaitMillis"] == 0
                && detail["nova"]["claimedAt"].is_string(),
            "wrong grant: {detail}"
        );
        ensure!(
            t.blind.get(query.details.uri())?.status == 403
                && t.observer.get(&format!("{}/metrics", actor.base()))?.status == 403,
            "view and management permissions were not separated"
        );
        let row = observe(&t.observer, &query.id)?.context("missing completed query")?;
        let millis = page["stats"]["queuedTimeMillis"]
            .as_u64()
            .context("missing queue time")?;
        ensure!(
            row["queued_time_ms"] == millis
                && detail["queryStats"]["queuedTime"] == format!("{millis}ms"),
            "different queue durations"
        );
        detail["nova"]["resourceGroupGrant"]["groups"]
            .as_array()
            .context("missing grant levels")?
            .iter()
            .map(|g| Ok(g["groupId"].as_str().context("group id")?.to_owned()))
            .collect()
    })
}
pub(super) fn verify(context: &mut ScenarioContext, directory: &str) -> Result<String> {
    let mut trial = Trial::new(context, directory)?;
    ensure!(
        scrape(trial.context)?.is_empty(),
        "uninstantiated groups exported"
    );
    let path = ["exported", "hidden.value"];
    let groups = query(&mut trial, "count-hidden.value", &path)?;
    let [parent, leaf] = groups.as_slice() else {
        anyhow::bail!("path: {groups:?}")
    };
    let before = scrape(trial.context)?;
    ensure!(
        groups == query(&mut trial, "count-hidden.value", &path)?,
        "actual group not reused"
    );
    let after = scrape(trial.context)?;
    for id in [parent, leaf] {
        for (body, total) in [(&before, 1), (&after, 2)] {
            check(body, id, "running_queries", 0)?;
            check(body, id, "started_queries_total", total)?;
            check(body, id, "queued_queries", 0)?;
            check(body, id, "waiting_queued_queries", 0)?;
            check(body, id, "max_queued_queries", 0)?;
            check(
                body,
                id,
                "hard_concurrency_limit",
                if id == parent { 3 } else { 2 },
            )?;
            check(
                body,
                id,
                "soft_concurrency_limit",
                if id == parent { 3 } else { 2 },
            )?;
            check(body, id, "memory_usage_bytes", 0)?;
        }
    }
    check(&after, parent, "scheduling_weight", 1)?;
    check(&after, leaf, "scheduling_weight", 7)?;
    ensure!(
        after.lines().any(|l| l.contains("scheduling_policy_info")
            && l.contains(parent)
            && l.contains("policy=\"weighted\""))
            && !after.contains("hidden.value"),
        "unexpected policy or dynamic label"
    );
    let outer = query(&mut trial, "outer", &["exported", "hidden"])?;
    let inner = query(&mut trial, "inner", &["private", "public"])?;
    let final_metrics = scrape(trial.context)?;
    check(&final_metrics, parent, "started_queries_total", 3)?;
    check(&final_metrics, &inner[1], "started_queries_total", 1)?;
    for id in [&outer[1], &inner[0]] {
        ensure!(
            !final_metrics.contains(&format!("group_id=\"{id}\"")),
            "disabled group exported"
        );
    }
    check(&scrape(trial.context)?, parent, "started_queries_total", 3)?;
    trial
        .context
        .action(format!("group metrics after release:\n{final_metrics}"));
    Ok(parent.clone())
}
