// SPDX-License-Identifier: Apache-2.0

use super::super::file_resource_groups::client::await_queued;
use super::super::{IO_TIMEOUT_CAP, SelectedStatement, drain_timed_hold, node_execution};
use super::{Quota, ScenarioContext, TrinoClient, await_convergence, replay};
use crate::failures::{self, Source};
use crate::scenarios::statement_usage::{self, Check, Summary};
use crate::scenarios::trino_protocol::{
    await_settled_detail,
    query_observation::{OriginalQuery, with_original_query},
    require_error,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{QueryLifecycleStatementObservation, TestClusterOwner};
use novarocks_observation_markers::ObservationAction;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

pub(super) const SOURCE: &str = file!();

pub(super) fn overflow(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    const MESSAGE: &str =
        "[query.execution.invariant] Resource group quota duration exceeds the millisecond range";
    let actor = actor.with_session(&[("x-trino-source", "overflow-hiddenValue")]);
    with_original_query(&actor, "SELECT 1", |query| {
        let response = loop {
            let reply = query.get(&actor)?;
            if !query.open {
                break reply;
            }
            let page = reply.assert_success()?;
            ensure!(
                page["id"] == query.id && page.get("data").is_none(),
                "overflow delivered data"
            );
        };
        let page = require_error(
            &response,
            (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR"),
        )?;
        let detail = query.details.read(None)?.assert_success()?;
        ensure!(
            page["id"] == query.id
                && detail["state"] == "FAILED"
                && page["error"]["message"] == MESSAGE
                && detail["failureInfo"]["message"] == MESSAGE
                && detail["errorCode"]["name"] == "GENERIC_INTERNAL_ERROR"
                && detail["nova"]["grantedAt"].is_null(),
            "unexpected quota configuration failure"
        );
        for error in [&page["error"], &detail["failureInfo"]] {
            let text = error.to_string();
            for private in [
                "groups.json",
                "resource-groups.properties",
                "rootGroups",
                "hardCpuLimit",
                "1e20ms",
                "private_",
                "hiddenValue",
                "${part}",
                &context.scenario_root().display().to_string(),
            ] {
                ensure!(
                    !text.contains(private),
                    "quota failure disclosed protected input"
                );
            }
        }
        context.action(format!(
            "{} failed at first use with the public quota duration error",
            query.id
        ));
        Ok(())
    })
}

#[derive(Debug, Default, serde::Serialize)]
pub(super) struct Sources {
    pub cached: u64,
    pub external: u64,
    pub external_by_worker: BTreeMap<String, u64>,
    pub cached_by_worker: BTreeMap<String, u64>,
}

fn sources(info: &serde_json::Value) -> Result<Sources> {
    let mut bytes = Sources::default();
    for task in crate::scenarios::trino_protocol::query_detail_tasks(info) {
        for op in task["operatorSummaries"]
            .as_array()
            .context("missing final operator summaries")?
        {
            if op["operatorKind"] == "scan" {
                let metrics = &op["metrics"];
                let process = task["workerProcessId"].as_str().context("scan process")?;
                let cached = metrics["bytesReadFromCache"]
                    .as_u64()
                    .context("missing cache input")?;
                let external = metrics["bytesReadExternally"]
                    .as_u64()
                    .context("missing external input")?;
                if cached > 0 {
                    *bytes.cached_by_worker.entry(process.into()).or_default() += cached;
                }
                if external > 0 {
                    *bytes.external_by_worker.entry(process.into()).or_default() += external;
                }
                bytes.cached += cached;
                bytes.external += external;
            }
        }
    }
    ensure!(
        bytes.external > 0 || bytes.cached > 0,
        "no scan source: {bytes:?}"
    );
    Ok(bytes)
}

pub(super) fn warm(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    selected: SelectedStatement,
) -> Result<Sources> {
    let actor = actor.with_session(&[("x-trino-source", "control")]);
    let mut observation = None;
    let run = with_original_query(&actor, &selected.sql, |query| {
        observation = Some(selected.arm_client_query(context, &query.id, &selected.sql)?);
        let mut rows = 0;
        while query.open {
            holder_page(query, &actor, &mut rows)?;
        }
        ensure!(rows == 4, "incomplete control read");
        let info = await_settled_detail(context, &query.details)?;
        ensure!(
            info["resourceGroupId"] == json!(["control"]),
            "warmup charged a metered group"
        );
        let bytes = sources(&info)?;
        context.action(format!("control query {} read {bytes:?}", query.id));
        Ok(bytes)
    });
    let Some(observation) = observation else {
        return run;
    };
    let result = run.and_then(|bytes| {
        await_convergence(context)?;
        let usage = evidence(context, &selected, &observation, Check::Scan)?;
        ensure!(
            bytes
                .external_by_worker
                .keys()
                .chain(bytes.cached_by_worker.keys())
                .all(|id| usage.workers.contains(id)),
            "control scan sources do not belong to this execution"
        );
        Ok(bytes)
    });
    failures::combine(
        result,
        drain_timed_hold(context, &observation),
        Source::Cleanup.at("drain control read"),
    )
}

pub(super) fn exercise(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    quota: Quota,
    populated: &BTreeMap<String, u64>,
    [first, second]: [SelectedStatement; 2],
) -> Result<()> {
    let actor = actor.with_session(&[("x-trino-source", quota.source())]);
    ensure!(first.token != second.token, "shared statement nomination");
    let mut observations = Vec::new();
    let mut measured = None;
    // Keep both observers until the cursors have closed, including on failure.
    // The inner cursor is withdrawn first if the holder is still open.
    let run = with_original_query(&actor, &first.sql, |holder| {
        observations.push(first.arm_client_query(context, &holder.id, &first.sql)?);
        let mut rows = 0;
        while rows == 0 {
            holder_page(holder, &actor, &mut rows)?;
            ensure!(holder.open, "holder ended before its first data page");
        }
        ensure!(rows < 4, "holder did not retain any data");
        let deadline = context.deadline() - IO_TIMEOUT_CAP;
        while !replay::applied(context, quota, &first.token)? {
            ensure!(
                Instant::now() < deadline,
                "no effective refresh while holding {}",
                holder.id
            );
            holder.heartbeat(&actor)?;
            node_execution::wait(context, "observe effective quota refresh")?;
        }
        let info = holder.details.read(None)?.assert_success()?;
        ensure!(
            info["resourceGroupId"] == json!([quota.source()])
                && info["nova"]["grantedAt"].is_string()
                && info["nova"]["releasedAt"].is_null()
                && info["nova"]["queuedAt"].is_null(),
            "holder lost its direct grant: {info}"
        );
        context.action(format!(
            "{} held {rows}/4 delivered rows at the {quota:?} limit",
            holder.id
        ));

        with_original_query(&actor, &second.sql, |waiter| {
            observations.push(second.arm_client_query(context, &waiter.id, &second.sql)?);
            let first_page = waiter.get(&actor)?.assert_success()?;
            ensure!(
                waiter.open && first_page["id"] == waiter.id && first_page.get("data").is_none(),
                "successor did not wait: {first_page}"
            );
            let queued = await_queued(waiter, &waiter.id, deadline)?;
            ensure!(
                queued["resourceGroupId"] == json!([quota.source()])
                    && queued["queryStats"]["executionStartTime"].is_null(),
                "wrong queue: {queued}"
            );
            while holder.open {
                holder_page(holder, &actor, &mut rows)?;
            }
            ensure!(rows == 4, "unexpected holder row count: {rows}");
            finished(holder, quota, false)?;
            if quota == Quota::Scan {
                let bytes = sources(&await_settled_detail(context, &holder.details)?)?;
                ensure!(
                    bytes
                        .cached_by_worker
                        .keys()
                        .all(|worker| populated.contains_key(worker)),
                    "holder used data on a process without a control read: {bytes:?}"
                );
                measured = Some(bytes);
            }
            let idle = await_queued(waiter, &waiter.id, deadline)?;
            ensure!(
                idle["resourceGroupId"] == queued["resourceGroupId"]
                    && idle["nova"]["queuedAt"] == queued["nova"]["queuedAt"],
                "successor changed queue after release: {idle}"
            );
            context.action(format!(
                "{} still queued after {} returned",
                waiter.id, holder.id
            ));

            // Advancing the existing continuation also keeps the client live.
            // Actual admission is verified separately from the grant snapshot.
            let mut output = Vec::new();
            while waiter.open {
                ensure!(Instant::now() < deadline, "successor did not recover");
                let page = waiter.get(&actor)?.assert_success()?;
                ensure!(page["id"] == waiter.id, "unexpected successor ID");
                if let Some(data) = page["data"].as_array() {
                    output.extend_from_slice(data);
                }
            }
            ensure!(
                output == [json!([quota.successor().1])],
                "wrong successor output: {output:?}"
            );
            finished(waiter, quota, true)?;
            Ok([holder.id.clone(), waiter.id.clone()])
        })
    });
    let mut result = run.and_then(|ids| {
        await_convergence(context)?;
        let holder = evidence(context, &first, &observations[0], Check::Scan)?;
        let waiter = evidence(context, &second, &observations[1], Check::Complete)?;
        replay::verify(
            context,
            quota,
            ids,
            [&first.token, &second.token],
            [holder, waiter],
            measured,
        )
    });
    for observation in observations {
        let drain = drain_timed_hold(context, &observation);
        context.action(format!("drain {quota:?} statement binding: {drain:?}"));
        result = failures::combine(result, drain, Source::Cleanup.at("drain statement binding"));
    }
    result
}

fn holder_page(query: &mut OriginalQuery, actor: &TrinoClient, rows: &mut usize) -> Result<()> {
    let page = query.get(actor)?.assert_success()?;
    ensure!(page["id"] == query.id, "unexpected holder ID");
    for row in page["data"].as_array().into_iter().flatten() {
        *rows += 1;
        ensure!(
            row[0] == *rows
                && row[1] == 300_000
                && row[2] == 45_000_150_000_u64
                && row[3]
                    .as_str()
                    .is_some_and(|s| s.len() == 600_000 && s.bytes().all(|b| b == b'z')),
            "missing or damaged aggregate row {} for {}",
            *rows,
            query.id
        );
    }
    Ok(())
}

fn finished(query: &OriginalQuery, quota: Quota, waited: bool) -> Result<()> {
    let info = query.details.read(None)?.assert_success()?;
    ensure!(
        info["resourceGroupId"] == json!([quota.source()])
            && info["state"] == "FINISHED"
            && info["nova"]["queuedAt"].is_string() == waited
            && info["nova"]["dequeuedAt"].is_string() == waited
            && info["nova"]["grantedAt"].is_string()
            && info["nova"]["releasedAt"].is_string(),
        "missing actual grant or return: {info}"
    );
    Ok(())
}

fn evidence(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    observation: &QueryLifecycleStatementObservation,
    check: Check<'_>,
) -> Result<Summary> {
    let deadline = context.deadline();
    let usage = statement_usage::reconcile(context, &selected.token, check)?;
    let handle = context.handle();
    ensure!(
        handle.query_lifecycle_statement_token(observation, deadline)? == usage.statement,
        "counters belong to a different statement"
    );
    let mut bindings = Vec::new();
    let mut workers = BTreeSet::new();
    for index in 0..handle.be_count() {
        let Some(binding) = handle.selected_execution_observation_binding(
            index,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            Some(1),
        )?
        else {
            continue;
        };
        ensure!(
            binding.process()? == handle.worker_process_id(index)?
                && usage.execution
                    == format!(
                        "{}:{}:{}",
                        binding.query_id_hi, binding.query_id_lo, binding.attempt_id
                    ),
            "Task usage does not match BE[{index}] or its execution"
        );
        workers.insert(binding.worker_process_id.clone());
        bindings.push(binding);
    }
    handle.verify_statement_execution(observation, &bindings, deadline)?;
    ensure!(
        workers.is_superset(&usage.workers),
        "Task usage missing a selected Worker: {:?}",
        usage.workers
    );
    Ok(usage)
}
