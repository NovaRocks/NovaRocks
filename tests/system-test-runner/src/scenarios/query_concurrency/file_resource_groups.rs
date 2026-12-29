// SPDX-License-Identifier: Apache-2.0

//! Admission across HTTP, coordinator policy and real Worker executions.
//! One private cluster exercises successive requests against the same tree.
//! The scenario owns all cursors and the harness owns the role processes.

pub(super) mod client;
pub(super) mod configuration;
mod scheduling;
mod statistics;

use super::{
    REQUIRED_BACKENDS, Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures,
    ScenarioLaunchConfig, TestClusterOwner, await_convergence, await_resource_convergence,
    query_resources, require_three_backends,
};
use crate::failures::{self, Source};
use crate::scenarios::trino_protocol::query_observation::observe;
use anyhow::{Context, Result, ensure};
use client::{Code, FULL, FULL_MESSAGE, Group, INTERNAL, ONE, Trial};
use serde_json::json;
use std::path::Path;

pub(super) struct FileResourceGroups;

impl Scenario for FileResourceGroups {
    fn name(&self) -> &'static str {
        "query-concurrency/file-resource-groups"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.admission",
            secondary: &[
                "role.configuration",
                "role.health",
                "trino.protocol",
                "query.cancel",
                "sql.session",
                "sql.prepared",
            ],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        configuration::declare(ScenarioDeclaration::member(file!()).with_workers(REQUIRED_BACKENDS))
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        configuration::launch(root)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        configuration::rejected_preview(context)?;
        context.action(
            "verified rejection and process exit for an independent invalid memory percentage",
        );
        let before = statistics::verify(context, "before-restart")?;
        context
            .handle()
            .restart_fe_with_after_exit_hook(&mut || Ok(()))?;
        let after = statistics::verify(context, "after-restart")?;
        ensure!(before != after, "group id reused after coordinator restart");
        let baseline = query_resources(context)?;
        let mut trial = Trial::new(context, "http")?;
        let primary = exercise(&mut trial);
        let cursors = trial.cleanup();
        drop(trial);
        let coordinator = await_convergence(context);
        let workers = await_resource_convergence(context, &baseline);
        let mut result = primary;
        for (step, cleanup) in [
            ("Trino cursors", cursors),
            ("coordinator", coordinator),
            ("workers", workers),
        ] {
            context.action(format!("{step} cleanup: {cleanup:?}"));
            result = failures::combine(result, cleanup, Source::Cleanup.at(step));
        }
        result
    }
}

fn exercise(t: &mut Trial<'_>) -> Result<()> {
    t.empty()?;
    original_input(t).context("prepared SQL and tags")?;
    before_submission(t).context("selection before property validation and authorization")?;
    errors(t).context("selection and priority error precedence")?;
    attachment(t).context("parent attachment and first successful configuration")?;
    scheduling::run(t).context("segmented paths and policy-specific grants")?;
    scheduling::management(t).context("last data, replay, cancellation and internal work")?;
    privacy(t).context("dynamic group visibility")?;
    t.empty()
}

fn original_input(t: &mut Trial<'_>) -> Result<()> {
    let prepared = t.source("prepared").with_session(&[(
        "x-trino-prepared-statement",
        "p=WITH+SESSION+query_priority+%3D+7+SELECT+1",
    )]);
    t.select(&prepared, "EXECUTE p", &["text"])?;
    t.select(&prepared, "EXPLAIN (TYPE VALIDATE) EXECUTE p", &["text"])?;
    t.select(&prepared, "EXPLAIN (TYPE VALIDATE) EXECUTE p  ", &["other"])?;
    t.select(&prepared, "EXECUTE p  ", &["other"])?;
    t.select(&prepared, "EXECUTE p\n", &["other"])?;
    let cases: [(&str, Group); 5] = [
        ("b,a,b,A,, a", &["tags"]),
        ("A,b,a", &["tags"]),
        ("a,A,A,a", &["tags"]),
        ("a,b,a", &["other"]),
        ("b,A", &["other"]),
    ];
    for (tags, group) in cases {
        let tagged = t
            .source("tagged")
            .with_session(&[("x-trino-client-tags", tags)]);
        t.select(&tagged, ONE, group)?;
    }
    Ok(())
}

const INVALID: Code = (14, "INVALID_SESSION_PROPERTY", "USER_ERROR");
const NON_LEAF: Code = (65561, "INVALID_RESOURCE_GROUP", "INTERNAL_ERROR");
const LEAF_MESSAGE: &str = "Cannot submit a query to a non-leaf resource group";
const NULL_PROPERTY: &str = "WITH SESSION required_workers_count = NULL SELECT 1";

fn before_submission(t: &mut Trial<'_>) -> Result<()> {
    let before = t.rejected()?;
    let child = t.source("child");
    let parent = t.source("parent");
    t.refuse(&child, NULL_PROPERTY, &[], INVALID, None)?;
    t.select(&parent, ONE, &["g"])?;
    t.select(&child, ONE, &["g", "child"])?;
    t.refuse(&parent, ONE, &["g"], NON_LEAF, Some(LEAF_MESSAGE))?;
    ensure!(
        t.rejected()? == before + 1,
        "expected only the non-leaf refusal"
    );

    let restricted = |source| t.restricted.with_session(&[("x-trino-source", source)]);
    let ordinary = restricted("tagged");
    let child = restricted("acl-child");
    let parent = restricted("acl-parent");
    t.select(&ordinary, ONE, &["other"])?;
    t.refuse(
        &child,
        "WITH SESSION join_distribution_type = 'BROADCAST' SELECT 1",
        &[],
        (4, "PERMISSION_DENIED", "USER_ERROR"),
        None,
    )?;
    t.select(&parent, ONE, &["acl"])?;
    ensure!(
        t.rejected()? == before + 1,
        "authorization was counted as an admission refusal"
    );
    Ok(())
}

fn errors(t: &mut Trial<'_>) -> Result<()> {
    for (source, code, message) in [
        (
            "no-match",
            (31, "QUERY_REJECTED", "USER_ERROR"),
            "No matching resource group found",
        ),
        ("expand", INTERNAL, "Missing resource group capture"),
        ("expand#", INTERNAL, "Empty resource group segment"),
    ] {
        for sql in [ONE, NULL_PROPERTY] {
            let before = t.rejected()?;
            t.refuse(&t.source(source), sql, &[], code, Some(message))?;
            ensure!(
                t.rejected()? == before,
                "{source} changed the rejection counter"
            );
        }
    }
    let client = t.source("zero");
    let mixed = "WITH SESSION query_priority = 0, required_workers_count = NULL SELECT 1";
    let zero = "WITH SESSION query_priority = 0 SELECT 1";
    let group = &["zero"];
    let before = t.rejected()?;
    t.refuse(&client, mixed, &[], INVALID, None)?;
    t.select(&client, zero, group)?;
    t.hold("running", "zero", group)?;
    t.refuse(&client, mixed, &[], INVALID, None)?;
    t.refuse(
        &client,
        zero,
        group,
        INTERNAL,
        Some("Query priority must be positive"),
    )?;
    ensure!(
        t.rejected()? == before + 1,
        "priority refusal not counted once"
    );
    t.queue("waiting", "zero", group)?;
    t.refuse(&client, mixed, &[], INVALID, None)?;
    t.full("zero", zero, group)?;
    ensure!(
        t.rejected()? == before + 2,
        "full queue refusal not counted once"
    );
    t.finish("running")?;
    t.grant("waiting")?;
    t.finish("waiting")?;
    t.empty()
}

fn attachment(t: &mut Trial<'_>) -> Result<()> {
    let fixed = t.source("fixed");
    let parent = t.source("retry-parent");
    let path = &["retry", "alice"];
    let conflict = "The parent group requires query priority scheduling";
    let before = t.rejected()?;
    let first = t.refuse(&fixed, ONE, path, INTERNAL, Some(conflict))?;
    ensure!(
        t.rejected()? == before + 1,
        "first conflict not counted once"
    );
    first.replay(&fixed)?;
    ensure!(
        t.rejected()? == before + 1,
        "failure replay changed rejection count"
    );
    t.refuse(&parent, ONE, &["retry"], NON_LEAF, Some(LEAF_MESSAGE))?;
    ensure!(
        t.rejected()? == before + 2,
        "non-leaf refusal not counted once"
    );
    t.refuse(&fixed, ONE, path, INTERNAL, Some(conflict))?;
    t.hold("dynamic", "dynamic", path)?;
    t.full("dynamic", ONE, path)?;
    t.finish("dynamic")?;
    t.select(&fixed, ONE, path)?;
    t.refuse(&parent, ONE, &["retry"], NON_LEAF, Some(LEAF_MESSAGE))?;
    ensure!(
        t.rejected()? == before + 5,
        "unexpected refusal count after retry"
    );

    t.hold("parent", "busy", &["busy"])?;
    t.queue("local", "busy", &["busy"])?;
    t.refuse(
        &t.source("busy-child"),
        ONE,
        &["busy", "child"],
        INTERNAL,
        Some("Cannot add a subgroup while queries are queued in the parent"),
    )?;
    ensure!(t.rejected()? == before + 6, "missing parent-local refusal");
    t.full("busy", ONE, &["busy"])?;
    ensure!(t.rejected()? == before + 7, "missing parent queue refusal");
    t.finish("parent")?;
    t.grant("local")?;
    t.finish("local")?;
    t.empty()
}

fn privacy(t: &mut Trial<'_>) -> Result<()> {
    const SQL: &str = "SELECT 'private-marker'";
    const MARKER: &str = "private-marker";
    let baseline = t.rejected()?;
    let terminal = t.refuse(
        &t.source("privacy"),
        SQL,
        &["privacy", SQL],
        FULL,
        Some(FULL_MESSAGE),
    )?;
    let id = &terminal.id;
    let uri = format!("{}/v1/query/{id}", t.observer.base());
    let detail = t.observer.get(&uri)?.assert_success()?;
    ensure!(
        detail["queryId"] == *id
            && detail["resourceGroupId"] == json!(["privacy", SQL])
            && detail["failureInfo"]["message"] == FULL_MESSAGE
            && !detail["failureInfo"].to_string().contains(MARKER),
        "dynamic capture missing from authorized path or disclosed by failure details"
    );
    let denied = t.blind.get(&uri)?;
    ensure!(
        denied.status == 403
            && !String::from_utf8_lossy(&denied.body).contains(MARKER)
            && observe(&t.blind, id)?.is_none(),
        "restricted observer saw the dynamic group"
    );
    ensure!(
        t.rejected()? == baseline + 1,
        "privacy refusal not counted once"
    );

    // Short diagnostics may not produce a log line. Check actual records
    // for this ID without treating the authorized SQL projection as an error.
    let mut log = t.context.handle().fe_log_contents()?;
    if t.context.launch_profile() == novarocks_cluster_harness::LaunchProfile::FaultScenario {
        log.push('\n');
        log.push_str(&t.context.handle().fe_server_info_log()?);
    }
    let mut checked = 0;
    for line in log.lines().filter(|line| line.contains(id)) {
        let lower = line.to_ascii_lowercase();
        if ["fail", "error", "admission", "queue", "reject"]
            .iter()
            .any(|word| lower.contains(word))
        {
            ensure!(
                !line.contains(MARKER),
                "admission log disclosed the dynamic capture for {id}"
            );
            checked += 1;
        }
    }
    t.context.action(format!(
        "{id} checked {checked} related failure log lines, protected views and metrics"
    ));
    Ok(())
}
