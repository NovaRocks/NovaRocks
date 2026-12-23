// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

use crate::actors::trino_protocol::TrinoClient;
use crate::failures::{self, Source};
use crate::scenario::ScenarioContext;

#[derive(Debug)]
struct BeforeBegin;
impl std::fmt::Display for BeforeBegin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original client exited before begin")
    }
}
impl std::error::Error for BeforeBegin {}
use crate::scenarios::{result_delivery_support, trino_protocol::query_observation};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const POLL: Duration = Duration::from_millis(100);

#[derive(Deserialize)]
struct Statement {
    source: String,
    sql: String,
}

#[derive(Deserialize)]
struct ClientAction {
    id: String,
    error: Option<String>,
}

pub(super) fn run<T: Send>(
    context: &mut ScenarioContext,
    root: &Path,
    deadline: Instant,
    python: bool,
    client: impl FnOnce() -> Result<T> + Send,
) -> Result<T> {
    supervise(root, client, |exited| {
        observe(context, root, deadline, python, exited)
    })
}

fn supervise<T: Send>(
    root: &Path,
    client: impl FnOnce() -> Result<T> + Send,
    observer: impl FnOnce(&AtomicBool) -> Result<()>,
) -> Result<T> {
    fs::create_dir(root).context("create original client cancellation handoff")?;
    let exited = AtomicBool::new(false);
    thread::scope(|scope| {
        let child = scope.spawn(|| {
            let result = client();
            exited.store(true, Ordering::Release);
            result
        });
        let observation = observer(&exited);
        let released = observation.as_ref().err().map_or(Ok(()), |error| {
            // Persist the failed first attempt before authorizing cleanup.
            publish(root, "abort", &json!({"cause":format!("{error:#}")}))
        });
        let result = child
            .join()
            .map_err(|_| anyhow::anyhow!("client capture panicked"))?;
        let skipped = result.is_err() && observation.as_ref().is_err_and(|e| e.is::<BeforeBegin>());
        let record = publish(
            root,
            "observer",
            &json!({
                "status": if skipped { "client-exited-before-begin" } else if observation.is_ok() { "completed" } else { "failed" },
                "handoff": released.is_ok(), "client_ok": result.is_ok(),
            }),
        );
        let result = if skipped {
            result
        } else {
            failures::combine(
                result,
                observation,
                Source::Observation.at("client cancellation"),
            )
        };
        let result = failures::combine(result, released, Source::Observation.at("cancel handoff"));
        failures::combine(result, record, Source::Observation.at("observer receipt"))
    })
}

fn observe(
    context: &mut ScenarioContext,
    root: &Path,
    deadline: Instant,
    python: bool,
    exited: &AtomicBool,
) -> Result<()> {
    let statement: Statement = wait_json(root, "begin", deadline, exited)?;
    ensure!(
        !statement.source.is_empty() && !statement.sql.is_empty(),
        "empty cancellation source or SQL"
    );
    result_delivery_support::await_idle(context, "trino", "client-before-submit", Instant::now())?;
    publish(root, "submit", &json!({"source":statement.source}))?;
    let supplied_id = if python {
        let cursor: Value = wait_json(root, "cursor", deadline, exited)?;
        Some(
            cursor["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .context("Python cursor did not supply its original query ID")?
                .to_owned(),
        )
    } else {
        None
    };
    let deadline = deadline.min(Instant::now() + Duration::from_secs(30));
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        deadline,
        &root.join("history-http"),
    )?
    .with_session(&[("x-trino-source", "trc9-cancellation-observer")])
    .with_status_only_evidence();
    let backend_http = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(1))
        .build()?;
    let mut sample = 0;
    let id = loop {
        require_live(deadline, exited, "original query execution")?;
        let row = match &supplied_id {
            Some(id) => query_observation::observe(&actor, id)?,
            None => query_observation::observe_client_statement(
                &actor,
                context.sql_user(),
                &statement.source,
                &statement.sql,
            )?,
        };
        if let Some(row) = row {
            check_statement(&row, context.sql_user(), &statement)?;
            ensure_unsettled(&row)?;
            if row["state"] == "RUNNING" && row["started"].is_string() {
                let id = row["query_id"]
                    .as_str()
                    .context("missing running query ID")?;
                sample += 1;
                let (backend, _) = result_delivery_support::idle_snapshot(
                    context,
                    &backend_http,
                    &format!("client-running-{sample:03}"),
                )?;
                // No observer SQL runs across this pair of snapshots. This
                // distinguishes retained execution from the observation's
                // own short-lived system-table reads.
                if !original_be_work(&backend, python) {
                    thread::sleep(POLL);
                    continue;
                }
                thread::sleep(POLL);
                require_live(deadline, exited, "original backend activity")?;
                let (continued, _) = result_delivery_support::idle_snapshot(
                    context,
                    &backend_http,
                    &format!("client-running-{sample:03}-continued"),
                )?;
                let after = query_observation::observe(&actor, id)?
                    .context("original query disappeared during backend observation")?;
                publish(
                    root,
                    &format!("running-{sample:03}"),
                    &json!({"before":row,"after":after,"owners":backend,"continued":continued}),
                )?;
                ensure_unsettled(&after)?;
                if after["state"] == "RUNNING" && original_be_work(&continued, python) {
                    break id.to_owned();
                }
            }
        }
        thread::sleep(POLL);
    };
    publish(root, "cancel", &json!({"id":id}))?;
    let action: ClientAction = wait_json(root, "action", deadline, exited)?;
    ensure!(action.id == id, "client action belongs to another query");
    ensure!(
        action.error.is_none(),
        "original client cancellation returned an error: {:?}",
        action.error
    );
    loop {
        require_live(deadline, exited, "first terminal observation")?;
        let row = query_observation::observe(&actor, &id)?
            .context("original query disappeared after client action")?;
        if terminal(&row) {
            publish(root, "first-terminal", &json!(row))?;
            query_observation::expect_terminal(&row, "FAILED", Some("USER_CANCELED"))?;
            publish(root, "confirmed", &json!({"id":id}))?;
            return Ok(());
        }
        thread::sleep(POLL);
    }
}

fn check_statement(
    row: &query_observation::QueryRow,
    user: &str,
    statement: &Statement,
) -> Result<()> {
    ensure!(
        row["user"] == user && row["source"] == statement.source && row["query"] == statement.sql,
        "original client identity or SQL changed: {row:?}"
    );
    Ok(())
}

fn original_be_work(snapshot: &Value, python: bool) -> bool {
    let Some(backends) = snapshot["backends"].as_array() else {
        return false;
    };
    // The completed observation can still own a statement root while its
    // terminal HTTP response retires. It no longer holds an execution permit.
    snapshot["coordinator_governance"]["admitted_queries"] == 1
        && snapshot["coordinator_active"]["background"] == 0
        && backends.len() == 3
        && backends
            .iter()
            .all(|backend| backend["execution_quiescence_available"] == 1)
        && backends.iter().any(|backend| {
            let execution = &backend["execution_quiescence"];
            let occupied = |resource: &str| {
                execution[resource]
                    .as_u64()
                    .is_some_and(|amount| amount > 0)
            };
            if python {
                occupied("root_producers_running") && occupied("root_data_positions")
            } else {
                occupied("active_tasks")
            }
        })
}

fn terminal(row: &query_observation::QueryRow) -> bool {
    matches!(row["state"].as_str(), Some("FINISHED" | "FAILED"))
}

fn ensure_unsettled(row: &query_observation::QueryRow) -> Result<()> {
    ensure!(
        !terminal(row) && row["state"] != "FINISHING",
        "original query completed its computation before the client cancellation: {row:?}"
    );
    Ok(())
}

fn require_live(deadline: Instant, exited: &AtomicBool, phase: &str) -> Result<()> {
    ensure!(
        Instant::now() < deadline,
        "client cancellation work deadline expired before {phase}"
    );
    ensure!(
        !exited.load(Ordering::Acquire),
        "original client exited before {phase}"
    );
    Ok(())
}

fn wait_json<T: serde::de::DeserializeOwned>(
    root: &Path,
    event: &str,
    deadline: Instant,
    exited: &AtomicBool,
) -> Result<T> {
    let path = root.join(format!("{event}.json"));
    loop {
        if let Err(error) = require_live(deadline, exited, event) {
            if event == "begin" && Instant::now() < deadline && !path.try_exists()? {
                return Err(BeforeBegin.into());
            }
            return Err(error);
        }
        match fs::read(&path) {
            Ok(bytes) => {
                return serde_json::from_slice(&bytes)
                    .with_context(|| format!("read client event {event}"));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => thread::sleep(POLL),
            Err(error) => bail!("cannot read client event {event}: {error}"),
        }
    }
}

fn publish(root: &Path, event: &str, value: &Value) -> Result<()> {
    let path = root.join(format!("{event}.json"));
    let pending = path.with_extension("pending");
    fs::write(&pending, serde_json::to_vec(value)?)?;
    fs::rename(pending, path).context("publish client cancellation evidence")
}

#[cfg(test)]
mod tests;
