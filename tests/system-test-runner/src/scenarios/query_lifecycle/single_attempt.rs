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

//! Correlate one client submission with its actual execution and worker.
//! Only for single-execution statements. Multi-step statements have other
//! legitimate executions and cannot use this detail oracle.

use super::{
    QueryDetails, QueryLifecycleStructuredSnapshot as Terminal, RESOURCE_POLL_INTERVAL, Result,
    ScenarioContext, SelectedStatement, TestClusterOwner, Value,
};
use anyhow::{Context, bail, ensure};
use novarocks_cluster_harness::{
    QueryLifecycleFailureSite, process_resources::recheck_process_launch_identity,
};
use novarocks_dev_controls::target_binding::StatementExecutionBinding;
use novarocks_execution_types::{
    QueryId,
    failure::{FailureClass, FailureEvidence, FailureFact, domain},
};
use novarocks_observation_markers::{ObservationAction, TASK_CREATE_APPLIED};
use novarocks_test_trino_client::{
    StatementDetailFailure, StatementDetailHandle, StatementDetailView, StatementFailure,
    TrinoError,
};

fn query_id(terminal: &Terminal) -> Result<QueryId> {
    let query = QueryId::new(
        terminal.process_namespace as i64,
        i64::try_from(terminal.local_sequence)?,
    );
    let expected = format!("{}:{}:1", query.high(), query.low());
    ensure!(
        terminal.attempt_id == 1
            && terminal.local_sequence > 0
            && terminal.execution_id.as_deref() == Some(expected.as_str()),
        "unexpected original execution or attempt: {terminal:?}"
    );
    Ok(query)
}

pub fn check_binding(binding: &StatementExecutionBinding, terminal: &Terminal) -> Result<()> {
    ensure!(
        binding.attempt_id == 1 && binding.execution()?.query_id() == query_id(terminal)?,
        "terminal differs from the original binding: {binding:?}, {terminal:?}"
    );
    Ok(())
}

/// A hit alone can precede Task creation. Require the original worker's own
/// admission marker, including its process and execution on the same line.
pub fn participant(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    index: usize,
) -> Result<Option<StatementExecutionBinding>> {
    let Some(binding) = context.handle().selected_execution_observation_binding(
        index,
        ObservationAction::TaskProtocol.as_str(),
        &selected.token,
        None,
    )?
    else {
        return Ok(None);
    };
    ensure!(
        binding.attempt_id == 1,
        "unexpected Task attempt: {binding:?}"
    );
    let execution = format!(
        "execution_id={}:{}:1",
        binding.query_id_hi, binding.query_id_lo
    );
    let backend = format!("backend={}", binding.worker_process_id);
    let log = context.handle().be_current_log_contents(index)?;
    let Some(marker) = log.lines().find(|line| {
        let mut fields = line.split_ascii_whitespace();
        fields.next() == Some(TASK_CREATE_APPLIED)
            && fields.clone().any(|field| field == execution)
            && fields.any(|field| field == backend)
    }) else {
        return Ok(None);
    };
    let rows = context.handle().launched_worker_topology()?;
    let (_, launches) = context.process_launch_identities();
    let launch = launches.get(index).context("Task target has no launch")?;
    recheck_process_launch_identity(launch)?;
    let ready = launch
        .ready
        .as_ref()
        .context("original worker omitted READY")?;
    let row = rows
        .get(index)
        .context("Task target has no eligible registration")?;
    ensure!(
        ready.process_id == binding.worker_process_id
            && row.verified_process_id()? == binding.process()?
            && ready.control_endpoint.as_ref() == Some(&row.control_endpoint),
        "Task binding, original READY and live registration disagree for BE[{index}]"
    );
    context.action(format!(
        "verified original BE[{index}] binding for {marker}"
    ));
    Ok(Some(binding))
}

pub fn await_survivors(
    context: &mut ScenarioContext,
    binding: &StatementExecutionBinding,
) -> Result<()> {
    loop {
        let rows = context.handle().coordinator_worker_topology()?;
        let (fe, launches) = context.process_launch_identities();
        recheck_process_launch_identity(fe)?;
        let mut survivors = vec![];
        for (index, launch) in launches.iter().enumerate() {
            let ready = launch.ready.as_ref().context("worker omitted READY")?;
            if index == binding.backend_index {
                ensure!(
                    ready.process_id == binding.worker_process_id,
                    "faulted worker was restored before resubmission"
                );
                continue;
            }
            recheck_process_launch_identity(launch)?;
            survivors.push(ready.process_id.clone());
        }
        let mut eligible: Vec<_> = rows
            .iter()
            .filter(|row| row.is_eligible_live())
            .map(|row| row.verified_process_id().map(|id| id.to_string()))
            .collect::<Result<_>>()?;
        survivors.sort();
        eligible.sort();
        if eligible == survivors && !survivors.is_empty() {
            let pid = fe.pid;
            context.action(format!(
                "original FE pid={pid} serves surviving eligible workers {eligible:?}"
            ));
            return Ok(());
        }
        std::thread::sleep(RESOURCE_POLL_INTERVAL.min(context.remaining(&format!(
            "await eligible workers {survivors:?}, observed {eligible:?}"
        ))?));
    }
}

// Independent expectations for QueryFailureReason and the Trino wire mapping.
// A timeout is distinct from loss of a backend or its observation channel.
fn check_public_error(fact: FailureFact, error: &TrinoError) -> Result<()> {
    ensure!(
        fact.class() == FailureClass::Dependency
            && fact.evidence() == FailureEvidence::Originating
            && fact.reason().domain() == domain::QUERY.get(),
        "worker exit produced an unrelated failure: {fact:?}"
    );
    let (code, name) = match fact.reason().code() {
        3 | 8 => (65558, "REMOTE_HOST_GONE"),
        4 => (65540, "PAGE_TRANSPORT_TIMEOUT"),
        _ => bail!("unexpected worker exit reason: {fact:?}"),
    };
    ensure!(
        error.error_code == code
            && error.error_name == name
            && error.error_type == "INTERNAL_ERROR",
        "Trino error differs from {fact:?}: {error:?}"
    );
    Ok(())
}

pub fn check_failure(
    context: &mut ScenarioContext,
    binding: &StatementExecutionBinding,
    terminal: &Terminal,
    error: &TrinoError,
) -> Result<()> {
    check_binding(binding, terminal)?;
    context.action(format!(
        "original execution terminal={terminal:?} public error={error:?}"
    ));
    let fact = terminal
        .failure_fact
        .context("original execution had no failure")?;
    if let Some(QueryLifecycleFailureSite::Backend { process }) = &terminal.failure_site {
        ensure!(
            *process == binding.process()?,
            "failed backend {process} differs from selected worker {}",
            binding.worker_process_id
        );
    }
    check_public_error(fact, error)
}

pub fn check_resubmission(
    context: &mut ScenarioContext,
    original_id: &str,
    original: &Terminal,
    new_id: &str,
    next: &Terminal,
) -> Result<()> {
    let first = query_id(original)?;
    let second = query_id(next)?;
    ensure!(
        !original_id.is_empty()
            && !new_id.is_empty()
            && original_id != new_id
            && first.high() == second.high()
            && first != second
            && original.failure_fact.is_some()
            && next.failure_fact.is_none(),
        "expected a distinct successful submission on the same FE: {original_id}/{original:?}, {new_id}/{next:?}"
    );
    context.action(format!(
        "independent submission {original_id}/{first} -> {new_id}/{second} terminal={next:?}"
    ));
    Ok(())
}

fn detail_matches(detail: &Value, expected: QueryId) -> Result<bool> {
    let Some(executions) = detail["nova"].get("executions") else {
        ensure!(
            detail["pruned"] == true,
            "unpruned detail omitted nova.executions"
        );
        return Ok(false);
    };
    let executions = executions.as_array().context("invalid nova.executions")?;
    if executions.is_empty() {
        return Ok(false);
    }
    ensure!(
        executions.len() == 1
            && executions[0]["executionId"] == expected.to_string()
            && executions[0]["attempts"]
                .as_array()
                .is_some_and(|attempts| attempts.len() == 1 && attempts[0]["attemptId"] == 1),
        "single-execution query detail contradicts the original execution {expected}: {executions:?}"
    );
    Ok(true)
}

fn record_detail(
    context: &mut ScenarioContext,
    client: &str,
    terminal: &Terminal,
    detail: &Value,
) -> Result<()> {
    let execution = query_id(terminal)?;
    if detail_matches(detail, execution)? {
        context.action(format!(
            "client {client} detail confirms execution {execution} attempt 1"
        ));
    } else {
        context.action(format!(
            "client {client} has no installed execution detail, pruned={} observation={}",
            detail["pruned"], detail["nova"]["observation"]
        ));
    }
    Ok(())
}

pub fn check_details(
    context: &mut ScenarioContext,
    details: &QueryDetails,
    terminal: &Terminal,
) -> Result<()> {
    let response = details.read(Some(false))?;
    if response.status == 410 {
        context.action(format!(
            "client {} detail is no longer available",
            details.id()
        ));
        return Ok(());
    }
    ensure!(
        response.status == 200,
        "query detail returned HTTP {}",
        response.status
    );
    record_detail(context, details.id(), terminal, &response.json()?)
}

pub fn check_pending_details(
    context: &mut ScenarioContext,
    details: &StatementDetailHandle,
    terminal: &Terminal,
) -> Result<()> {
    match details.get(StatementDetailView::Full, context.deadline()) {
        Ok(bytes) => record_detail(
            context,
            details.query_id(),
            terminal,
            &serde_json::from_slice(&bytes)?,
        ),
        Err(StatementDetailFailure::Request(StatementFailure::Http { status: 410, .. })) => {
            context.action(format!(
                "client {} detail is no longer available",
                details.query_id()
            ));
            Ok(())
        }
        Err(error) => bail!("read original query detail: {error:?}"),
    }
}

pub fn resubmit_read(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    sql: &str,
    client_id: &str,
    original: &Terminal,
) -> Result<(super::StatementResult, Terminal)> {
    use crate::scenarios::{
        execution_failure::run_original_pending, paimon::scan_statement_actor::combine,
    };

    let deadline = context.deadline();
    let mut session = super::SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(sql)?;
    let details = pending.submission_observation().detail.cloned();
    let (pending, observation) = selected.arm_pending(context, pending, sql)?;
    let primary = (|| -> Result<_> {
        let result = run_original_pending(&mut session, pending, deadline)?;
        let stats = result
            .terminal_stats
            .as_ref()
            .context("independent read omitted its terminal page")?;
        let raw = stats
            .raw_stats
            .as_deref()
            .context("independent read omitted terminal stats")?;
        ensure!(
            stats.query_id == result.query_id
                && serde_json::from_str::<Value>(raw.get())?["state"] == "FINISHED"
                && result.update_type.is_none()
                && result.update_count.is_none(),
            "independent read did not finish with a result set: {result:?}"
        );
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
        check_resubmission(context, client_id, original, &result.query_id, &terminal)?;
        check_pending_details(
            context,
            &details.context("new read POST omitted infoUri")?,
            &terminal,
        )?;
        Ok((result, terminal))
    })();
    combine(
        primary,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::failure::FailureReason;
    use serde_json::json;
    use std::num::NonZeroU16;

    #[test]
    fn original_terminal_must_match_the_full_bound_execution() {
        use novarocks_cluster_harness::{
            RuntimeFilterTerminalRollup, RuntimeFilterTerminalRollupUnavailable,
        };
        let binding = StatementExecutionBinding {
            schema_version: 1,
            target_session_id: "original-session".into(),
            statement_run_token: "original-statement".into(),
            backend_index: 0,
            worker_process_id: novarocks_cluster_types::testkit::worker_process_id().to_string(),
            query_id_hi: -11,
            query_id_lo: 12,
            attempt_id: 1,
        };
        let mut terminal = Terminal {
            execution_id: Some("-11:12:1".into()),
            process_namespace: (-11_i64) as u64,
            local_sequence: 12,
            attempt_id: 1,
            failure_fact: None,
            failure_detail: None,
            failure_site: None,
            worker_node_executions_converged: false,
            runtime_filter: RuntimeFilterTerminalRollup::Unavailable {
                reason: RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            },
        };
        check_binding(&binding, &terminal).unwrap();
        terminal.execution_id = None;
        assert!(check_binding(&binding, &terminal).is_err());
        terminal.execution_id = Some("-11:13:1".into());
        terminal.local_sequence = 13;
        assert!(check_binding(&binding, &terminal).is_err());
        terminal.execution_id = Some("-11:12:2".into());
        terminal.local_sequence = 12;
        terminal.attempt_id = 2;
        assert!(check_binding(&binding, &terminal).is_err());
    }

    #[test]
    fn original_query_detail_distinguishes_gaps_from_contradictions() {
        let query = QueryId::new(-11, 12);
        let execution = json!({"executionId":query.to_string(),"attempts":[{"attemptId":1}]});
        let mut detail = json!({"pruned":false,"nova":{"executions":[execution.clone()]}});
        assert!(detail_matches(&detail, query).unwrap());
        assert!(detail_matches(&detail, QueryId::new(-11, 13)).is_err());
        detail["nova"]["executions"][0]["attempts"] = json!([{"attemptId":1},{"attemptId":2}]);
        assert!(detail_matches(&detail, query).is_err());
        detail["nova"]["executions"] = json!([execution.clone(), execution]);
        assert!(detail_matches(&detail, query).is_err());
        detail["nova"]["executions"] = json!([]);
        assert!(!detail_matches(&detail, query).unwrap());
        assert!(!detail_matches(&json!({"pruned":true,"nova":{}}), query).unwrap());
    }

    #[test]
    fn worker_exit_requires_the_public_error_for_the_original_reason() {
        let dependency = |reason| {
            FailureFact::new(
                FailureClass::Dependency,
                FailureReason::new(domain::QUERY, NonZeroU16::new(reason).unwrap()),
            )
        };
        let error = |code: i64, name: &str| -> TrinoError {
            serde_json::from_value(json!({
                "errorName":name,"errorCode":code,"errorType":"INTERNAL_ERROR","message":"test"
            }))
            .unwrap()
        };
        let gone = error(65558, "REMOTE_HOST_GONE");
        let timeout = error(65540, "PAGE_TRANSPORT_TIMEOUT");
        for reason in [3, 8] {
            check_public_error(dependency(reason), &gone).unwrap();
            assert!(check_public_error(dependency(reason), &timeout).is_err());
        }
        check_public_error(dependency(4), &timeout).unwrap();
        assert!(check_public_error(dependency(4), &gone).is_err());
        assert!(check_public_error(dependency(5), &gone).is_err());
    }
}
