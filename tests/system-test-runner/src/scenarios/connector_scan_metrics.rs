// SPDX-License-Identifier: Apache-2.0

//! Observe both scans on the original client continuations. A node-wide
//! counter cannot distinguish the two simultaneous statements.
use super::connector_control_plan::{self as controls, GRPC, READER, Spec};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use crate::scenarios::trino_protocol::{
    query_detail_tasks,
    query_observation::{OriginalQuery, with_original_query},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path};

const DIRECT: &str =
    "SELECT sum(v) FROM typed_read_catalog.typed_read_db.typed_read_data WHERE v <= 250000";
const HOT: &str =
    "SELECT sum(v) FROM typed_read_catalog.typed_read_db.typed_read_data WHERE v > 50000";

pub(super) fn specs() -> [Spec; 3] {
    [
        DIRECT.into(),
        HOT.into(),
        format!("EXPLAIN ANALYZE VERBOSE {HOT}"),
    ]
    .map(|sql| Spec::observed(sql, &[READER, GRPC]))
}

pub(super) fn policy(root: &Path, launch: &mut ScenarioLaunchConfig) -> Result<()> {
    fs::create_dir_all(root)?;
    let rules = root.join("scans.json");
    fs::write(
        &rules,
        json!({
            "catalogs":[{"allow":"owner"}],
            "system_information":[{"allow":["read"]}],
            "queries":[{"user":"scan_observer","allow":["execute","view"]},{"allow":["execute"]}]
        })
        .to_string(),
    )?;
    let properties = root.join("scans.properties");
    fs::write(
        &properties,
        format!(
            "access-control.name=file\nsecurity.config-file={}\n",
            rules.display()
        ),
    )?;
    launch.config_overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "access-control.config-files",
        properties.display().to_string(),
    );
    Ok(())
}

#[derive(Default, Debug, PartialEq)]
struct Reads {
    workers: BTreeSet<String>,
    cached: u64,
    external: u64,
}

fn reads(info: &Value) -> Result<Reads> {
    let mut result = Reads::default();
    for task in query_detail_tasks(info) {
        for scan in task["operatorSummaries"]
            .as_array()
            .context("missing operator summaries")?
            .iter()
            .filter(|op| op["operatorKind"] == "scan")
        {
            let metrics = &scan["metrics"];
            let cached = metrics["bytesReadFromCache"]
                .as_u64()
                .context("missing cache input")?;
            let external = metrics["bytesReadExternally"]
                .as_u64()
                .context("missing source input")?;
            if cached > 0 || external > 0 {
                result.workers.insert(
                    task["workerProcessId"]
                        .as_str()
                        .context("worker")?
                        .to_owned(),
                );
            }
            result.cached += cached;
            result.external += external;
        }
    }
    Ok(result)
}

fn observed<T>(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    selected: controls::Selected,
    body: impl FnOnce(&mut ScenarioContext, &mut OriginalQuery) -> Result<T>,
) -> Result<T> {
    let deadline = context.deadline();
    let mut observation = None;
    let run = with_original_query(actor, &selected.statement.sql, |query| {
        observation = Some(selected.statement.arm_client_query(
            context,
            &query.id,
            &selected.statement.sql,
        )?);
        body(context, query)
    });
    if let Some(obs) = observation {
        let cleanup = controls::settle_statement_observation(context, &obs, run.is_ok(), deadline);
        controls::with_cleanup(run, cleanup)
    } else {
        run
    }
}

fn finish(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    query: &mut OriginalQuery,
    expected: Option<u64>,
) -> Result<Reads> {
    let mut rows = Vec::new();
    let mut physical = None;
    let mut column = None;
    while query.open {
        let page = query.get(actor)?.assert_success()?;
        if let Some(columns) = page["columns"].as_array() {
            ensure!(columns.len() == 1, "unexpected projection");
            column = columns[0]["type"].as_str().map(str::to_owned);
        }
        if let Some(data) = page["data"].as_array() {
            rows.extend_from_slice(data);
        }
        if !query.open {
            physical = page["stats"]["physicalInputBytes"].as_u64();
        }
    }
    let info = query.details.read(None)?.assert_success()?;
    let source = reads(&info)?;
    let bytes = physical.context("missing physical input")?;
    ensure!(
        bytes > 0 && info["queryStats"]["physicalInputDataSize"] == format!("{bytes}B"),
        "terminal page disagrees with query detail"
    );
    context.action(format!("{} physical={bytes} {source:?}", query.id));
    if let Some(total) = expected {
        ensure!(
            column.as_deref() == Some("bigint") && rows == [json!([total])],
            "incorrect aggregate"
        );
    } else {
        let line = format!(
            "bytesReadFromCache={}B, bytesReadExternally={}B",
            source.cached, source.external
        );
        let reported = rows
            .iter()
            .filter_map(|row| row[0].as_str())
            .flat_map(str::lines)
            .map(str::trim)
            .filter(|s| s.starts_with("bytesReadFromCache="))
            .collect::<Vec<_>>();
        ensure!(
            reported == [line.as_str()],
            "verbose scan differs from original Task summaries: {reported:?}, expected {line}"
        );
    }
    Ok(source)
}

pub(super) fn verify(context: &mut ScenarioContext, controls: &controls::Owner) -> Result<()> {
    let (user, port) = super::sql_endpoint(context);
    let root = context.scenario_root().join("scan-metrics");
    let deadline = context.deadline();
    let client = |name: &str| TrinoClient::new(port, name, deadline, &root.join(name));
    let hot = client(&user)?;
    let direct = hot.with_session(&[(
        "x-trino-session",
        "novarocks_enable_scan_datacache=false,novarocks_enable_populate_datacache=false",
    )]);
    observed(context, &direct, controls.take(2)?, |context, first| {
        observed(context, &hot, controls.take(3)?, |context, second| {
            let cold = finish(context, &direct, first, Some(250000_u64 * 250001 / 2))?;
            let cached = finish(
                context,
                &hot,
                second,
                Some(45000150000 - 50000_u64 * 50001 / 2),
            )?;
            ensure!(
                cold.cached == 0
                    && cold.external > 0
                    && cached.cached > 0
                    && !cold.workers.is_disjoint(&cached.workers),
                "missing colocated direct and cached reads"
            );
            let uri = second.details.uri();
            let allowed = client("scan_observer")?.get(uri)?.assert_success()?;
            ensure!(
                allowed["queryId"] == second.id && reads(&allowed)? == cached,
                "observer lost the original metrics"
            );
            let denied = client("scan_blind")?.get(uri)?;
            ensure!(denied.status == 403, "unprivileged user read another query");
            Ok(())
        })
    })?;
    observed(context, &hot, controls.take(4)?, |context, query| {
        finish(context, &hot, query, None)
    })
    .map(drop)
}

/// Compare adjacent planning passes on an unchanged table. These samples
/// cover the coordinator, independently of the original worker scan totals.
pub(super) fn metadata(context: &mut ScenarioContext, catalog: &str) -> Result<(u64, u64, u64)> {
    let port = context.handle().runtime().fe_http_port;
    let body = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()?
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .header("X-Trino-User", "scan_observer")
        .send()?
        .error_for_status()?
        .text()?;
    let read = |metric: &str, label: &str, kind: &str| -> Result<u64> {
        let sample = body.lines().find(|line| {
            line.starts_with(&format!("novarocks_file_system_cache_{metric}{{"))
                && line.contains("manager=\"memory\"")
                && line.contains(&format!("catalog=\"{catalog}\""))
                && line.contains(&format!("{label}=\"{kind}\""))
        });
        let Some(sample) = sample else { return Ok(0) };
        Ok(sample
            .split_whitespace()
            .nth(1)
            .context("missing metadata sample")?
            .parse()?)
    };
    let result = (
        read("bytes", "kind", "cache")?,
        read("bytes", "kind", "external")?,
        read("operations", "outcome", "hit")?,
    );
    context.action(format!(
        "FE memory {catalog} cached={} external={} hits={}",
        result.0, result.1, result.2
    ));
    Ok(result)
}
