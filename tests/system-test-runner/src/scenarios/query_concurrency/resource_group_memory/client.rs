// SPDX-License-Identifier: Apache-2.0

use super::super::SelectedStatement;
use super::super::{drain_timed_hold, file_resource_groups::client::await_queued};
use super::*;
use crate::scenarios::trino_protocol::{
    query_observation::{OriginalQuery, with_original_query},
    require_detail_error, require_error,
};
use novarocks_cluster_harness::QueryLifecycleStatementObservation;
use novarocks_dev_controls::memory::Signal;
use serde_json::{Value, json};

pub(super) const SOURCE: &str = file!();

fn start_query(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    query: &mut OriginalQuery,
    selected: &SelectedStatement,
    observations: &mut Vec<QueryLifecycleStatementObservation>,
) -> Result<()> {
    observations.push(selected.arm_client_query(context, &query.id, &selected.sql)?);
    let page = query.get(actor)?.assert_success()?;
    ensure!(
        query.open && page["id"] == query.id && page.get("data").is_none(),
        "expected a pending original query: {page}"
    );
    Ok(())
}

fn finish(query: &mut OriginalQuery, actor: &TrinoClient, expected: u64) -> Result<Value> {
    let mut rows = Vec::new();
    while query.open {
        let page = query.get(actor)?.assert_success()?;
        ensure!(page["id"] == query.id, "unexpected result identity");
        if let Some(data) = page["data"].as_array() {
            rows.extend_from_slice(data);
        }
    }
    ensure!(rows == [json!([expected])], "unexpected result: {rows:?}");
    query.details.read(Some(false))?.assert_success()
}

fn failure(
    query: &mut OriginalQuery,
    actor: &TrinoClient,
    code: (i64, &str, &str),
) -> Result<Value> {
    loop {
        let uri = query.uri.clone();
        let page = query.get(actor)?;
        if !query.open {
            let error = require_error(&page, code)?;
            ensure!(
                error["id"] == query.id && require_error(&actor.get(&uri)?, code)? == error,
                "terminal replay changed"
            );
            return Ok(error);
        }
        page.assert_success()?;
    }
}

fn full(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    holder: &mut OriginalQuery,
    selected: &SelectedStatement,
) -> Result<()> {
    for sql in [
        "SELECT 99".to_owned(),
        format!(
            "CALL system.runtime.kill_query(query_id => '{}')",
            holder.id
        ),
        format!(
            "EXECUTE IMMEDIATE 'CALL system.runtime.kill_query(query_id => ?)' USING '{}'",
            holder.id
        ),
    ] {
        with_original_query(actor, &sql, |query| {
            failure(
                query,
                actor,
                (131074, "QUERY_QUEUE_FULL", "INSUFFICIENT_RESOURCES"),
            )
            .map(drop)
        })?;
    }
    let same_user = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("admin"),
    )?;
    let current = holder.details.read(Some(false))?.assert_success()?;
    let group = &current["nova"]["resourceGroupCurrent"]["groups"][0];
    ensure!(
        group["queued"] == 2 && group["blocked"]["memory"] == true && group["running"] == 1,
        "not full at cancellation: {group}"
    );
    let response = same_user.request(
        reqwest::Method::PUT,
        &format!("{}/killed", holder.details.uri()),
        Some("stop batch"),
        &[],
    )?;
    ensure!(
        response.status == 202,
        "management cancellation returned {}",
        response.status
    );
    let page = failure(holder, actor, (38, "ADMINISTRATIVELY_KILLED", "USER_ERROR"))?;
    ensure!(
        page["error"]["message"]
            == format!(
                "Query killed by user '{}'. Message: stop batch",
                context.sql_user()
            ),
        "wrong kill message: {page}"
    );
    let pending = require_detail_error(&holder.details, &page)?;
    evidence::exit(context, selected, &pending, || {
        require_detail_error(&holder.details, &page)
    })
}

pub(super) fn exercise(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    intent: &SqlIntentOwner,
    index: usize,
) -> Result<()> {
    let main = intent.take(index)?;
    let second = intent.take(index + if index == 6 { 1 } else { 2 })?;
    let a = intent.task_signals(&main, 0)?;
    let b = if index == 3 {
        None
    } else {
        Some(intent.task_signals(&main, 1)?)
    };
    let mut observed = Vec::new();
    let mut withdrawn = Vec::new();
    let mut result = with_original_query(actor, &main.sql, |holder| {
        start_query(context, actor, holder, &main, &mut observed)?;
        while !a.received(Signal::Arrived)?
            || b.as_ref()
                .map(|b| b.received(Signal::Arrived))
                .transpose()?
                == Some(false)
        {
            let detail = holder.details.read(Some(false))?.assert_success()?;
            ensure!(
                !matches!(detail["state"].as_str(), Some("FAILED" | "FINISHED")),
                "holder terminated before input: {detail}"
            );
            node_execution::wait(context, "waiting for original projection")?;
        }
        for &(worker, kind) in &main.faults {
            if kind == HOLD {
                ensure!(
                    context.handle().selected_query_lifecycle_fault_hit(
                        worker,
                        kind,
                        &main.token
                    )?,
                    "unconfirmed input hold on Worker {worker}"
                );
            }
        }
        if index == 3 {
            evidence::held(context, &main.token)?;
        }
        let key = evidence::high(context, &main.token, index == 6)?;
        if index == 6 {
            with_original_query(actor, &second.sql, |successor| {
                observed.push(second.arm_client_query(context, &successor.id, &second.sql)?);
                let info = finish(successor, actor, ROWS * 4096)?;
                ensure!(
                    info["resourceGroupId"] == json!(["global"])
                        && info["nova"]["queuedAt"].is_null()
                        && info["nova"]["resourceGroupGrant"]["memory"].is_null(),
                    "expected default direct grant: {info}"
                );
                Ok(())
            })?;
            a.publish(Signal::Advance)?;
        } else {
            let first = intent.take(index + 1)?;
            with_original_query(actor, &first.sql, |cancelled| {
                // A withdrawn waiter never binds an execution. Its admission
                // record and the absence of Worker bindings are checked in recovery.
                let target = if index == 3 {
                    &mut observed
                } else {
                    &mut withdrawn
                };
                start_query(context, actor, cancelled, &first, target)?;
                await_queued(cancelled, &cancelled.id, context.deadline())?;
                with_original_query(actor, &second.sql, |successor| {
                    start_query(context, actor, successor, &second, &mut observed)?;
                    let queued = await_queued(successor, &successor.id, context.deadline())?;
                    let group = &queued["nova"]["resourceGroupCurrent"]["groups"][0];
                    ensure!(
                        queued["resourceGroupId"] == json!(["batch"])
                            && group["queued"] == 2
                            && group["running"] == 1
                            && group["blocked"]["memory"] == true,
                        "expected two memory waiters: {queued}"
                    );
                    evidence::unstarted(context, &first.token)?;
                    evidence::unstarted(context, &second.token)?;
                    if index == 3 {
                        full(context, actor, holder, &main)?;
                        finish(cancelled, actor, ROWS * 8192)?;
                        finish(successor, actor, ROWS * 4096)?;
                        return Ok(());
                    }
                    cancelled.cancel(actor)?;
                    cancelled.open = false;
                    loop {
                        let info = await_queued(successor, &successor.id, context.deadline())?;
                        if info["nova"]["resourceGroupCurrent"]["groups"][0]["queued"] == 1 {
                            break;
                        }
                        node_execution::wait(context, "waiting for withdrawal")?;
                    }
                    a.publish(Signal::Advance)?;
                    let grant = finish(successor, actor, ROWS * 4096)?;
                    evidence::recovery(
                        context,
                        [&main.token, &first.token, &second.token],
                        &key,
                        &grant,
                    )
                })
            })?;
        }
        if let Some(b) = &b {
            b.publish(Signal::Advance)?;
            finish(holder, actor, ROWS * 2)?;
            evidence::progress(context, &key)?;
        }
        Ok(())
    });
    for &(worker, kind) in &main.faults {
        if kind == CLOSE && result.is_ok() {
            continue;
        }
        let cleanup =
            context
                .handle()
                .end_selected_query_lifecycle_fault(worker, kind, &main.token);
        result = failures::combine(
            result,
            cleanup,
            Source::Cleanup.at("release original input"),
        );
    }
    for observation in withdrawn {
        let drain = context
            .handle()
            .drain_query_lifecycle_statement_observation(&observation);
        result = failures::combine(result, drain, Source::Cleanup.at("drain withdrawn waiter"));
    }
    for observation in observed {
        let drain = drain_timed_hold(context, &observation);
        result = failures::combine(result, drain, Source::Cleanup.at("drain memory statement"));
    }
    result
}
