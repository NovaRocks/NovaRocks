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

//! The client row, return of the sole permit, counter cutoff and remote
//! cleanup have independent witnesses. A real terminal replay closes each case.
use super::node_execution::{field, marked, wait};
use super::*;
use crate::scenarios::paimon::scan_statement_actor::combine;
use crate::scenarios::statement_usage::{self, Check};
use novarocks_cluster_harness::test_sessions::{
    ClusterTestSessionPlan, RoleLaunchReference, RoleSlot,
};
use novarocks_observation_markers as mark;
use serde_json::json;

const COUNTERS: &str = "task-final-counters-hold";
const ACK: &str = "node-execution-release-ack-hold";
const DROP: &str = "node-execution-release-ack-drop";
const CLEANUP_MS: u64 = 5_000;
const SQL: &str = "SELECT sleep(1) FROM TABLE(sequence(1, 1))";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    AfterGather,
    /// Every reply to the Release is lost until the budget is spent.
    Complete,
    /// Only the first replies are lost, and a later one confirms the closure.
    Resent,
    Cutoff,
    Deadline,
    Lost,
}
const CASES: [Case; 6] = [
    Case::AfterGather,
    Case::Complete,
    Case::Resent,
    Case::Cutoff,
    Case::Deadline,
    Case::Lost,
];

impl Case {
    fn drops(self) -> bool {
        matches!(self, Self::Complete | Self::Resent)
    }

    /// Its last counter arrives before the terminal page is read.
    fn complete(self) -> bool {
        matches!(self, Self::AfterGather | Self::Complete | Self::Resent)
    }

    fn statement(self) -> StatementSpec {
        // The ordered stream holds the last stop. For a distributed
        // sequence that can be an upstream Task whose terminal need not
        // reach the FE before success. Depend on the final count to
        // place the sleep after the gather, then check the actual
        // withheld identity against the terminals accepted before return.
        let mut query = spec(if self == Self::AfterGather {
            "SELECT sleep(count(*)) FROM TABLE(sequence(1, 1))"
        } else {
            SQL
        });
        if self == Self::Deadline {
            query.sql = format!("WITH SESSION query_max_run_time = '2s' {SQL}");
        }
        for index in 0..REQUIRED_BACKENDS {
            query.faults.push((index, COUNTERS));
            query
                .faults
                .push((index, if self.drops() { DROP } else { ACK }));
        }
        query
    }
}

#[derive(Default)]
pub(super) struct SuccessBeforeReleaseAck {
    intent: SqlIntentOwner,
    replacements: std::sync::Mutex<Vec<RoleLaunchReference>>,
}

impl Scenario for SuccessBeforeReleaseAck {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.admission",
            secondary: &["task.lifecycle", "trino.protocol"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch("Authorize versioned Task usage, exact counter and release reply barriers and a replacement for the lost process"))
            .with_observation(ScenarioObservation::DuringExecution("Observe the released permit, typed successor, statistics cutoff, stable replay and retired cleanup attempts"));
        for path in [
            "src/scenarios/query_concurrency.rs",
            "src/scenarios/query_concurrency/node_execution.rs",
        ] {
            declaration
                .owned_inputs
                .push(crate::scenario::definition_input(
                    path,
                    novarocks_test_functional_catalog::InputKind::Container,
                ));
        }
        statement_work::declare(&mut declaration);
        statement_usage::declare(declaration)
    }
    fn name(&self) -> &'static str {
        "query-concurrency/success-before-release-ack"
    }
    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = fault_launch_config(1, CLEANUP_MS);
        statement_work::configure(&mut launch);
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut plan = self.intent.freeze_subscription_liveness(
            CASES.into_iter().map(Case::statement).collect(),
            cluster_size,
            deadline,
        )?;
        let mut saved = self
            .replacements
            .lock()
            .map_err(|_| anyhow::anyhow!("replacement lock failed"))?;
        for index in 0..cluster_size {
            let replacement = plan.reserve_launch(RoleSlot::Backend(index))?;
            plan.authorize_ordinary_launch(&replacement)?;
            saved.push(replacement);
        }
        plan.validate_selected_intents(cluster_size)?;
        Ok(Some(plan))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let saved = std::mem::take(
            &mut *self
                .replacements
                .lock()
                .map_err(|_| anyhow::anyhow!("replacement lock failed"))?,
        );
        let mut result = (|| {
            require_three_backends(context)?;
            ensure!(
                saved.len() == REQUIRED_BACKENDS,
                "missing reserved replacements"
            );
            let baseline = query_resources(context)?;
            for (i, case) in CASES.into_iter().enumerate() {
                exercise(context, case, &self.intent.take(i)?)?;
                await_resource_convergence(context, &baseline)?;
            }
            execute_follow_up_query(context)
        })();
        for (index, reference) in saved.into_iter().enumerate() {
            result = combine(
                result,
                context
                    .handle()
                    .retire_unissued_role_launch_if_reserved(RoleSlot::Backend(index), &reference)
                    .map(|_| ()),
            );
        }
        result
    }
}

fn hits(log: &str, marker: &str, stream: &Stream, selected: &SelectedStatement) -> usize {
    log.lines()
        .filter(|l| {
            marked(l, marker)
                && field(l, "execution_id") == Some(stream.execution.as_str())
                && field(l, "token") == Some(selected.token.as_str())
                && field(l, "backend_index").and_then(|s| s.parse().ok()) == Some(stream.index)
        })
        .count()
}

fn end(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    active: &mut Vec<(usize, &'static str)>,
    kind: &'static str,
) -> Result<()> {
    while let Some(i) = active.iter().position(|(_, k)| *k == kind) {
        let (index, k) = active[i];
        context
            .handle()
            .end_selected_query_lifecycle_fault(index, k, &selected.token)?;
        active.remove(i);
    }
    Ok(())
}

fn exercise(context: &mut ScenarioContext, case: Case, selected: &SelectedStatement) -> Result<()> {
    // The preceding case can release all Worker resources before its
    // outstanding Release reply reaches the coordinator.
    let baseline = await_coordinator_state(
        context,
        "retire preceding remote cleanup before measuring the next case",
        |s| s.workload.governance.remote_tracking.active == 0,
    )?
    .workload
    .governance;
    let before = task_create_counts(context)?;
    let mut active = selected.faults.clone();
    let mut lost = None;
    let name = format!("success-{case:?}");
    let result = statement_work::with_selected(
        context,
        &name,
        selected,
        |context, actor, query, first| {
            let mut data = first;
            loop {
                let body = data.assert_success()?;
                ensure!(
                    query.open && body["id"] == query.id,
                    "missing independent terminal cursor: {body}"
                );
                if let Some(rows) = body.get("data") {
                    ensure!(*rows == json!([[true]]), "unexpected original data: {body}");
                    break;
                }
                data = query.get(actor)?;
            }
            let published = Instant::now();
            let index = await_fresh_task_create(context, &before, selected, Some(1))?;
            let stream = Stream::counter_stream(context, index, selected)?;
            let marker = if case.drops() {
                mark::NODE_EXECUTION_RELEASE_ACK_DROPPED
            } else {
                mark::NODE_EXECUTION_RELEASE_ACK_HELD
            };
            // Deduplicate exact Task evidence across the original stream and
            // any reconciliation snapshot that repeats an earlier stop.
            let counters = |log: &str| -> Result<std::collections::BTreeSet<(u32, u32)>> {
                log.lines()
                    .filter(|line| {
                        stream.matches(line, mark::NODE_EXECUTION_SUBSCRIPTION)
                            && field(line, "event") == Some("final_counters")
                    })
                    .map(|line| {
                        Ok((
                            field(line, "stage")
                                .context("missing counter stage")?
                                .parse()?,
                            field(line, "task")
                                .context("missing counter task")?
                                .parse()?,
                        ))
                    })
                    .collect()
            };
            let withheld = loop {
                let log = context.handle().be_log_contents(index)?;
                ensure!(
                    !log.lines()
                        .any(|l| stream.matches(l, mark::NODE_EXECUTION_ABORT_APPLIED)),
                    "original node execution aborted before successful closure: {stream:?}"
                );
                if hits(&log, marker, &stream, selected) > 0
                    && hits(&log, mark::TASK_FINAL_COUNTERS_HELD, &stream, selected) > 0
                    && log
                        .lines()
                        .any(|l| stream.matches(l, mark::NODE_EXECUTION_RELEASE_APPLIED))
                {
                    let tasks = log
                        .lines()
                        .filter(|l| stream.matches(l, mark::TASK_CREATE_APPLIED))
                        .count();
                    let delivered = counters(&log)?;
                    ensure!(
                        delivered.len() + 1 == tasks,
                        "expected one withheld counter for {tasks} Tasks, delivered {delivered:?}"
                    );
                    break delivered;
                }
                wait(
                    context,
                    "observe exact Release and original stopped Task behind both barriers",
                )?;
            };
            // A status reconciliation may have replaced the first stream
            // while we awaited the Release barrier. Follow the same owner.
            let current = Stream::counter_stream(context, index, selected)?;
            ensure!(
                current.execution == stream.execution
                    && current.backend == stream.backend
                    && current.generation >= stream.generation,
                "counter ownership changed from {stream:?} to {current:?}"
            );
            let stream = current;
            let state = loop {
                let state = coordinator_state(context)?;
                let governance = &state.workload.governance;
                if governance.admitted_queries == 0
                    && governance.remote_tracking.active > baseline.remote_tracking.active
                {
                    break state;
                }
                ensure!(
                    published.elapsed() < statement_work::TERMINATION,
                    "{case:?} missed the permit return during counter observation: {}",
                    state.diagnostic()
                );
                wait(
                    context,
                    "observe sole permit returned while original cleanup is pending",
                )?;
            };
            ensure!(
                state.workload.governance.queued_queries == 0,
                "unexpected queue: {}",
                state.diagnostic()
            );
            statement_usage::verify(
                context,
                &selected.token,
                Check::Held {
                    execution: &stream.execution,
                    backend: &stream.backend,
                    delivered: &withheld,
                    after_gather: case == Case::AfterGather,
                },
            )?;
            let observation = query
                .observation
                .clone()
                .context("missing original statement observation")?;
            // After the gather no report but the held stop remains, so the
            // settled summary has exactly the work of the accepted ones.
            let settled = statement_usage::verify_settled_summary(
                context,
                &observation,
                &selected.token,
                "FINISHED",
                case == Case::AfterGather,
            )?;
            let detail = query.details.read(None)?.assert_success()?;
            ensure!(
                detail["nova"]["releasedAt"].is_string(),
                "missing original permit release: {detail}"
            );
            context.action(format!(
                "{case:?} returned the permit while both replies were pending: {stream:?}, {}",
                state.diagnostic()
            ));
            match case {
                Case::AfterGather | Case::Complete | Case::Resent => {
                    execute_follow_up_query(context)?;
                    let current = coordinator_state(context)?.workload.governance;
                    ensure!(
                        current.remote_tracking.active > baseline.remote_tracking.active
                            && current.remote_tracking.ended_unknown
                                == baseline.remote_tracking.ended_unknown
                            && !stream.exited(&context.handle().be_log_contents(index)?)?,
                        "original observation or cleanup stopped before successor finished: {stream:?}, {current:?}"
                    );
                    end(context, selected, &mut active, COUNTERS)?;
                }
                Case::Cutoff | Case::Deadline => {
                    // No GET or HEAD. The original stream must actually close
                    // before the late counter is unblocked and the terminal is read.
                    stream.await_exit(context)?;
                    let observed = published.elapsed();
                    if case == Case::Deadline {
                        ensure!(
                            observed < statement_work::TERMINATION,
                            "earlier statement deadline did not bound observation: {observed:?}"
                        );
                    } else {
                        ensure!(
                            observed + SAMPLE_INTERVAL >= statement_work::TERMINATION,
                            "counter observation closed early after {observed:?}"
                        );
                    }
                    ensure!(
                        counters(&context.handle().be_log_contents(index)?)? == withheld,
                        "held counter escaped before cutoff"
                    );
                    context.action(format!("{case:?} closed the original counter stream after {observed:?} without a continuation GET"));
                    end(context, selected, &mut active, COUNTERS)?;
                }
                Case::Lost => {
                    let old = context.handle().worker_process_id(index)?;
                    ensure!(
                        old.to_string() == stream.backend,
                        "process changed before loss"
                    );
                    context.handle().kill_be(index)?;
                    lost = Some((index, old));
                    active.retain(|(i, _)| *i != index);
                }
            }
            let terminal = loop {
                let page = query.get(actor)?;
                let body = page.assert_success()?;
                ensure!(
                    body["id"] == query.id && body.get("data").is_none(),
                    "extra rows or wrong identity: {body}"
                );
                if !query.open {
                    break page;
                }
            };
            let body = terminal.assert_success()?;
            let stats = &body["stats"];
            ensure!(
                stats["state"] == "FINISHED",
                "success changed during settlement: {body}"
            );
            if case.complete() {
                statement_usage::verify(context, &selected.token, Check::Complete)?;
                let deadline = context.deadline();
                let kept = context
                    .handle()
                    .statement_usage_summary(&observation, deadline)?;
                ensure!(
                    kept == settled,
                    "a late stop changed the settled summary: {settled:?} -> {kept:?}"
                );
                ensure!(
                    stats["physicalWrittenBytes"] == 0
                        && stats["completedSplits"].is_u64()
                        && counters(&context.handle().be_log_contents(index)?)?.len()
                            == withheld.len() + 1,
                    "original counter or known zero omitted: {body}"
                );
                ensure!(
                    published.elapsed() < statement_work::TERMINATION,
                    "success waited for unavailable Release confirmation"
                );
            } else {
                for key in [
                    "physicalInputBytes",
                    "physicalWrittenBytes",
                    "processedBytes",
                    "completedSplits",
                ] {
                    ensure!(
                        stats.get(key).is_none(),
                        "incomplete aggregate filled {key}: {body}"
                    );
                }
            }
            statement_work::replay(actor, query, &terminal)?;
            if case == Case::Complete {
                let retired = await_coordinator_state(
                    context,
                    "await exhausted normal cleanup budget",
                    |state| {
                        let g = &state.workload.governance;
                        g.remote_tracking.active <= baseline.remote_tracking.active
                            && g.remote_tracking.ended_unknown
                                > baseline.remote_tracking.ended_unknown
                    },
                )?;
                let count = stream.sends(context, "Release", CLEANUP_MS)?;
                let drops = hits(
                    &context.handle().be_log_contents(index)?,
                    marker,
                    &stream,
                    selected,
                );
                ensure!(
                    count >= 2 && drops >= 2 && drops <= count,
                    "insufficient real retries: sends={count}, dropped={drops}"
                );
                execute_follow_up_query(context)?;
                ensure!(
                    count == stream.sends(context, "Release", CLEANUP_MS)?,
                    "normal Release retried after remote retirement"
                );
                ensure!(
                    context
                        .handle()
                        .i4_node_execution_records(index, &selected.token, 1)?[0]
                        .is_none(),
                    "accepted Release was treated as abandonment"
                );
                context.action(format!(
                    "original Release retired with {count} sends, {drops} dropped replies, {}",
                    retired.diagnostic()
                ));
            }
            if case == Case::Resent {
                let lost = hits(
                    &context.handle().be_log_contents(index)?,
                    marker,
                    &stream,
                    selected,
                );
                end(context, selected, &mut active, DROP)?;
                let confirmed = await_coordinator_state(
                    context,
                    "await a Release reply after the lost ones",
                    |state| {
                        state.workload.governance.remote_tracking.active
                            <= baseline.remote_tracking.active
                    },
                )?;
                ensure!(
                    confirmed.workload.governance.remote_tracking.ended_unknown
                        == baseline.remote_tracking.ended_unknown,
                    "a confirmed closure ended as unknown: {}",
                    confirmed.diagnostic()
                );
                let count = stream.sends(context, "Release", CLEANUP_MS)?;
                ensure!(
                    lost >= 1 && count > lost,
                    "no Release was sent again: sends={count}, lost={lost}"
                );
                let log = context.handle().be_log_contents(index)?;
                let applied = log
                    .lines()
                    .filter(|line| stream.matches(line, mark::NODE_EXECUTION_RELEASE_APPLIED))
                    .count();
                ensure!(applied == 1, "a repeated Release closed again: {applied}");
                context.action(format!(
                    "the original Release was confirmed after {lost} lost replies and {count} sends"
                ));
            }
            for kind in [ACK, DROP] {
                end(context, selected, &mut active, kind)?;
            }
            statement_work::replay(actor, query, &terminal)?;
            context.action(format!(
                "stable success {case:?}, query={}, stats={stats}",
                query.id
            ));
            Ok(())
        },
    );
    let mut cleanup = Ok(());
    for (i, k) in active {
        cleanup = combine(
            cleanup,
            context
                .handle()
                .end_selected_query_lifecycle_fault(i, k, &selected.token),
        );
    }
    if let Some((target, before)) = lost {
        let deadline = context.deadline();
        cleanup = combine(
            cleanup,
            context
                .handle()
                .restart_be_until(target, deadline)
                .and_then(|()| {
                    ensure!(
                        context.handle().worker_process_id(target)? != before,
                        "replacement reused original process"
                    );
                    Ok(())
                }),
        );
    }
    combine(result, cleanup)
}
