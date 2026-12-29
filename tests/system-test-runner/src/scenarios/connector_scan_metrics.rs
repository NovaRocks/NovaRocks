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
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner};
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path};

const DIRECT: &str =
    "SELECT sum(v) FROM typed_read_uncached.typed_read_db.typed_read_data WHERE v <= 250000";
const HOT: &str =
    "SELECT sum(v) FROM typed_read_catalog.typed_read_db.typed_read_data WHERE v > 50000";

const FULL_SUM: u64 = 45_000_150_000;
const VERBOSE: usize = 2;
const COLD: usize = VERBOSE + 1;
// Each non-hot pass must populate at least one new file on a worker.
// Three source files, one page each, plus one pass to observe reuse.
const PASSES: usize = 3 * super::ACCEPTANCE_WORKERS + 1;
const DIRECT_SUM: usize = COLD + PASSES;
const PAIRED: usize = DIRECT_SUM + 2;

pub(super) fn specs() -> impl Iterator<Item = Spec> {
    std::iter::once(format!("EXPLAIN ANALYZE VERBOSE {HOT}"))
        .chain(
            (COLD..DIRECT_SUM).map(|_| {
                controls::sum_sql("typed_read_catalog", "typed_read_db", "typed_read_data")
            }),
        )
        .chain(
            (DIRECT_SUM..PAIRED).map(|_| {
                controls::sum_sql("typed_read_uncached", "typed_read_db", "typed_read_data")
            }),
        )
        .chain((0..PASSES).flat_map(|_| [DIRECT.to_owned(), HOT.to_owned()]))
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
    tasks: BTreeSet<(String, u64)>,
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
                let worker = task["workerProcessId"].as_str().context("worker")?;
                result
                    .tasks
                    .insert((worker.to_owned(), task["taskId"].as_u64().context("task")?));
                result.workers.insert(worker.to_owned());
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
    ensure!(
        source.cached <= bytes && !source.workers.is_empty(),
        "invalid scan counters {source:?}"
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

fn aggregate(
    context: &mut ScenarioContext,
    selected: controls::Selected,
    expected: u64,
) -> Result<Reads> {
    let root = context
        .scenario_root()
        .join(format!("aggregate-{}", selected.index));
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &root,
    )?;
    observed(context, &actor, selected, |context, query| {
        finish(context, &actor, query, Some(expected))
    })
}

/// A new query may start on a different worker. Accept a fully warm pass
/// on its actual participants, regardless of unused replicas elsewhere.
pub(super) fn warm(
    context: &mut ScenarioContext,
    controls: &controls::Owner,
    catalog: &str,
) -> Result<()> {
    let cold = aggregate(context, controls.take(COLD)?, FULL_SUM)?;
    ensure!(
        cold.external > 0,
        "fresh catalog did not read data from the source"
    );
    let mut participants = cold.workers;
    let before = metadata(context, catalog, "alluxio")?;
    for index in COLD + 1..DIRECT_SUM {
        let pass = aggregate(context, controls.take(index)?, FULL_SUM)?;
        if pass.external == 0 && pass.cached > 0 && pass.workers.is_subset(&participants) {
            let after = metadata(context, catalog, "alluxio")?;
            ensure!(
                before.1 > 0 && after.0 > before.0 && after.2 > before.2,
                "repeated planning did not reuse disk metadata: {before:?} -> {after:?}"
            );
            ensure!(
                metadata(context, catalog, "memory")? == (0, 0, 0),
                "memory served a disk catalog"
            );
            return Ok(());
        }
        participants.extend(pass.workers);
    }
    anyhow::bail!("no fully cached pass on a previously observed worker set")
}

pub(super) fn pinned_sum(
    context: &mut ScenarioContext,
    selected: controls::Selected,
    expected: u64,
    cold: bool,
) -> Result<u64> {
    let process = context.handle().worker_process_id(0)?.to_string();
    let source = aggregate(context, selected, expected)?;
    ensure!(
        source.workers == BTreeSet::from([process]),
        "collision scan moved to another worker"
    );
    if cold {
        ensure!(
            source.external > 0,
            "cold scan served without a source read"
        );
    } else {
        ensure!(
            source.cached > 0 && source.external == 0,
            "warm scan fetched data: {source:?}"
        );
    }
    Ok(source.external)
}

pub(super) fn verify(context: &mut ScenarioContext, controls: &controls::Owner) -> Result<()> {
    let (user, port) = super::sql_endpoint(context);
    let root = context.scenario_root().join("scan-metrics");
    let deadline = context.deadline();
    let client = |name: &str| TrinoClient::new(port, name, deadline, &root.join(name));
    let hot = client(&user)?;
    for index in DIRECT_SUM..PAIRED {
        let direct = aggregate(context, controls.take(index)?, FULL_SUM)?;
        ensure!(
            direct.cached == 0 && direct.external > 0 && direct.workers.len() > 1,
            "missing direct distributed scan: {direct:?}"
        );
    }
    let direct = TrinoClient::new(port, &user, deadline, &root.join("direct"))?;
    let observer = client("scan_observer")?;
    let blind = client("scan_blind")?;
    // Concurrent placement can select a process that has never opened this
    // file. Reobserve each pair independently, including access checks.
    for pass in 0..PASSES {
        let index = PAIRED + pass * 2;
        let colocated = observed(context, &direct, controls.take(index)?, |context, first| {
            observed(
                context,
                &hot,
                controls.take(index + 1)?,
                |context, second| {
                    let cold = finish(context, &direct, first, Some(250000_u64 * 250001 / 2))?;
                    let cached = finish(
                        context,
                        &hot,
                        second,
                        Some(45000150000 - 50000_u64 * 50001 / 2),
                    )?;
                    ensure!(
                        cold.cached == 0 && cold.external > 0,
                        "direct catalog used cache"
                    );
                    let uri = second.details.uri();
                    let allowed = observer.get(uri)?.assert_success()?;
                    ensure!(
                        allowed["queryId"] == second.id && reads(&allowed)? == cached,
                        "observer lost the original metrics"
                    );
                    let denied = blind.get(uri)?;
                    ensure!(denied.status == 403, "unprivileged user read another query");
                    Ok(cached.cached > 0
                        && cached.external == 0
                        && !cold.workers.is_disjoint(&cached.workers))
                },
            )
        })?;
        if colocated {
            return observed(context, &hot, controls.take(VERBOSE)?, |context, query| {
                finish(context, &hot, query, None)
            })
            .map(drop);
        }
    }
    anyhow::bail!("no colocated direct and warm scan pair")
}

/// Compare adjacent planning passes independently of the worker totals.
pub(super) fn metadata(
    context: &mut ScenarioContext,
    catalog: &str,
    manager: &str,
) -> Result<(u64, u64, u64)> {
    let body = super::coordinator_metrics(context)?;
    let read = |metric: &str, label: &str, kind: &str| -> Result<u64> {
        let sample = body.lines().find(|line| {
            line.starts_with(&format!("novarocks_file_system_cache_{metric}{{"))
                && line.contains(&format!("manager=\"{manager}\""))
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
        "FE {manager} {catalog} cached={} external={} hits={}",
        result.0, result.1, result.2
    ));
    Ok(result)
}
