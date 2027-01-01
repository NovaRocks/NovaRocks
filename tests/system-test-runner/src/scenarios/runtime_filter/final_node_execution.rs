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

//! Exercise the actual delivery and collection order for the same partitioned query.
use super::*;
use crate::scenarios::trino_protocol::marker_value;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_observation_markers as markers;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};

const TARGET: usize = 0;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    NoFilter,
    Shared,
    CountsFirst,
    ClosureFirst,
    Retry,
    DelayedSeal,
    DelayedCleanup,
    OrdinaryPage,
    NoClosure,
    MissingCounters,
    SealTimeout,
    ReadTimeout,
}

const PHASES: &[Phase] = &[
    Phase::NoFilter,
    Phase::Shared,
    Phase::CountsFirst,
    Phase::ClosureFirst,
    Phase::Retry,
    Phase::DelayedSeal,
    Phase::DelayedCleanup,
    Phase::OrdinaryPage,
    Phase::NoClosure,
    Phase::MissingCounters,
    Phase::SealTimeout,
    Phase::ReadTimeout,
];

impl Phase {
    fn fault(self) -> Option<(&'static str, &'static str)> {
        Some(match self {
            Self::NoFilter | Self::Shared => return None,
            Self::CountsFirst => (
                "node-execution-release-ack-hold",
                markers::NODE_EXECUTION_RELEASE_ACK_HELD,
            ),
            Self::ClosureFirst | Self::MissingCounters => (
                "task-final-counters-hold",
                markers::TASK_FINAL_COUNTERS_HELD,
            ),
            Self::Retry | Self::NoClosure => (
                "node-execution-release-ack-drop",
                markers::NODE_EXECUTION_RELEASE_ACK_DROPPED,
            ),
            Self::DelayedSeal | Self::SealTimeout => (
                "runtime-filter-seal-hold",
                markers::NODE_EXECUTION_RUNTIME_FILTER_SEAL_HELD,
            ),
            Self::DelayedCleanup => (
                "node-execution-cleanup-hold",
                markers::NODE_EXECUTION_CLEANUP_HELD,
            ),
            Self::OrdinaryPage | Self::ReadTimeout => (
                "final-node-execution-read-hold",
                markers::FINAL_NODE_EXECUTION_READ_HELD,
            ),
        })
    }

    fn unavailable(self) -> bool {
        matches!(
            self,
            Self::NoClosure | Self::MissingCounters | Self::SealTimeout | Self::ReadTimeout
        )
    }

    fn matches_unavailable_reads(self, reads: &[&str]) -> bool {
        match self {
            Self::NoClosure | Self::MissingCounters => reads.is_empty(),
            // EXPLAIN ANALYZE asks again until the cleanup deadline. Both ends
            // use the remaining budget of each request, so the FE can drop a
            // call first, or the BE can report OperationTimedOut first.
            Self::SealTimeout => {
                let mut open = 0usize;
                reads.iter().all(|read| match *read {
                    "started" => {
                        open += 1;
                        true
                    }
                    "wait_timeout" if open > 0 => {
                        open -= 1;
                        true
                    }
                    _ => false,
                }) && retried(reads)
            }
            Self::ReadTimeout => reads.iter().all(|read| *read == "started") && retried(reads),
            _ => false,
        }
    }

    fn spec(self) -> StatementSpec {
        let query = runtime_filter_count_query(&runtime_filter_tables("terminal"));
        StatementSpec {
            sql: if self == Self::OrdinaryPage {
                query
            } else {
                format!("EXPLAIN ANALYZE {query}")
            },
            faults: self
                .fault()
                .into_iter()
                .map(|(kind, _)| (TARGET, kind))
                .collect(),
            observations: observe_tasks(),
        }
    }
}

fn retried(reads: &[&str]) -> bool {
    reads.iter().filter(|read| **read == "started").count() > 1
}

pub(super) fn observe_tasks() -> Vec<(usize, &'static str, Option<u64>)> {
    (0..REQUIRED_BACKENDS)
        .map(|i| (i, markers::ObservationAction::TaskProtocol.as_str(), None))
        .collect()
}

#[derive(Default)]
pub(super) struct Diagnostics {
    intent: SqlIntentOwner,
}

impl Scenario for Diagnostics {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "selected original node execution closure, counters and Runtime Filter reads",
            ));
        declaration.owned_inputs.push(OwnedInput {
            path: "tests/system-test-runner/src/scenarios/runtime_filter.rs".into(),
            kind: InputKind::Container,
        });
        declaration
    }

    fn name(&self) -> &'static str {
        "runtime-filter/final-node-execution-diagnostics"
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        // NoClosure and MissingCounters wait until the FE stops asking for
        // final statistics. The window still fits several short reads.
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "query.remote-task.max-error-duration",
            "10s",
        );
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_subscription_liveness(
            PHASES.iter().map(|phase| phase.spec()).collect(),
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let mut control = connect_control(context, "connect RF terminal diagnostic session")?;
        let deadline = context.deadline();
        let (tables, _warehouse) =
            create_partitioned_tables(context, &mut control, "terminal", true)?;
        configure_partitioned_runtime_filter(&mut control, deadline)?;
        assert_partitioned_runtime_filter_plan(&mut control, &tables, deadline)?;
        // An ordinary query with no selected observer has no diagnostic reader.
        let baseline = resource_snapshot(context)?;
        let before = be_marker_counts(context, markers::NODE_EXECUTION_FINAL_READ)?;
        let rows = integer_rows(rf_execute(
            &mut control,
            runtime_filter_count_query(&tables),
            deadline,
        )?)?;
        ensure!(rows == [1000], "unobserved query returned {rows:?}");
        context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline)?;
        ensure!(
            before == be_marker_counts(context, markers::NODE_EXECUTION_FINAL_READ)?,
            "unobserved query started an RF read"
        );
        for (index, &phase) in PHASES.iter().enumerate() {
            let selected = self.intent.take(index)?;
            run_phase(context, control.clone(), phase, &selected)
                .with_context(|| format!("RF diagnostic phase {phase:?}"))?;
            context.action(format!(
                "verified original RF reads and outcome for {phase:?}"
            ));
        }
        Ok(())
    }
}

fn scoped<'a>(log: &'a str, marker: &str, execution: &str) -> Vec<&'a str> {
    log.lines()
        .filter(|line| {
            line.contains(marker) && marker_value(line, "execution_id=").ok() == Some(execution)
        })
        .collect()
}

fn events(log: &str, execution: &str, marker: &str, event: &str) -> usize {
    scoped(log, marker, execution)
        .iter()
        .filter(|line| marker_value(line, "event=").ok() == Some(event))
        .count()
}

fn execution(snapshot: &QueryLifecycleStructuredSnapshot) -> Result<&str> {
    snapshot
        .execution_id
        .as_deref()
        .context("selected RF statement omitted the original execution")
}

fn wait_evidence(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    phase: Phase,
    job: &thread::JoinHandle<Result<StatementResult>>,
) -> Result<String> {
    let Some((kind, marker)) = phase.fault() else {
        bail!("no selected fault")
    };
    loop {
        let log = context.handle().be_log_contents(TARGET)?;
        let hit = log.lines().find(|line| {
            line.contains(marker)
                && marker_value(line, "token=").ok() == Some(selected.token.as_str())
        });
        if let Some(hit) = hit {
            ensure!(
                context.handle().selected_query_lifecycle_fault_hit(
                    TARGET,
                    kind,
                    &selected.token
                )?,
                "fault marker lacks an authorized hit: {hit}"
            );
            let id = marker_value(hit, "execution_id=")?;
            let starts = events(&log, id, markers::NODE_EXECUTION_FINAL_READ, "started");
            let replies = events(&log, id, markers::NODE_EXECUTION_FINAL_READ, "reply");
            let closed = !scoped(&log, markers::NODE_EXECUTION_RELEASE_APPLIED, id).is_empty();
            let sealed =
                !scoped(&log, markers::NODE_EXECUTION_RUNTIME_FILTERS_SEALED, id).is_empty();
            let ready = match phase {
                Phase::CountsFirst => {
                    let frames = scoped(&log, markers::NODE_EXECUTION_SUBSCRIPTION, id);
                    let sent = frames
                        .iter()
                        .filter(|line| marker_value(line, "event=").ok() == Some("final_counters"))
                        .count();
                    let created = scoped(&log, markers::TASK_CREATE_APPLIED, id).len();
                    let exited = frames
                        .iter()
                        .any(|line| marker_value(line, "event=").ok() == Some("exited"));
                    ensure!(
                        starts == 0,
                        "started an RF read without closure confirmation"
                    );
                    created > 0 && created == sent && exited
                }
                Phase::ClosureFirst | Phase::MissingCounters => {
                    ensure!(starts == 0, "started an RF read without counters");
                    closed
                }
                Phase::Retry | Phase::NoClosure => {
                    ensure!(
                        starts == 0,
                        "started an RF read despite the dropped closure receipts"
                    );
                    closed && scoped(&log, marker, id).len() >= 2
                }
                Phase::DelayedSeal | Phase::SealTimeout => {
                    ensure!(
                        !sealed && replies == 0,
                        "RF read completed before its original seal"
                    );
                    closed && starts >= 1
                }
                // The reply and even the profile can precede the start of
                // physical cleanup. Require both before releasing its gate.
                Phase::DelayedCleanup => closed && sealed && replies == 1 && job.is_finished(),
                Phase::ReadTimeout | Phase::OrdinaryPage => {
                    closed && sealed && starts >= 1 && replies == 0
                }
                _ => unreachable!(),
            };
            if ready {
                return Ok(id.to_owned());
            }
        }
        ensure!(
            !job.is_finished() || matches!(phase, Phase::OrdinaryPage | Phase::DelayedCleanup),
            "profile completed before {phase:?} evidence: {hit:?}"
        );
        thread::sleep(
            context
                .remaining("observe selected RF ordering")?
                .min(RESOURCE_POLL_INTERVAL),
        );
    }
}

fn run_phase(
    context: &mut ScenarioContext,
    mut control: SqlSession,
    phase: Phase,
    selected: &SelectedStatement,
) -> Result<()> {
    let deadline = selected.deadline;
    if phase == Phase::NoFilter {
        rf_execute(
            &mut control,
            "SET SESSION novarocks_disable_optimizer_rules = 'RuntimeFilterPushDown'",
            deadline,
        )?;
    }
    let (pending, observation) = arm_selected(context, &control, selected, &selected.sql)?;
    let job = thread::spawn(move || rf_run_pending(&mut control, pending, deadline));
    let mut armed = phase.fault();
    let mut end = |ctx: &mut ScenarioContext| -> Result<()> {
        if let Some((kind, _)) = armed.take() {
            ctx.handle()
                .end_selected_query_lifecycle_fault(TARGET, kind, &selected.token)?;
        }
        Ok(())
    };
    let mut original = None;
    let order: Result<()> = (|| {
        if phase.fault().is_some() {
            original = Some(wait_evidence(context, selected, phase, &job)?);
            if phase == Phase::OrdinaryPage {
                while !job.is_finished() {
                    thread::sleep(
                        context
                            .remaining("ordinary page during held RF read")?
                            .min(RESOURCE_POLL_INTERVAL),
                    );
                }
                let log = context.handle().be_log_contents(TARGET)?;
                ensure!(
                    events(
                        &log,
                        original.as_deref().unwrap(),
                        markers::NODE_EXECUTION_FINAL_READ,
                        "reply"
                    ) == 0,
                    "ordinary page waited for RF reply"
                );
            }
            if !phase.unavailable() {
                end(context)?;
            }
        }
        Ok(())
    })();
    let order = if order.is_err() {
        merge_cleanup(order, end(context))
    } else {
        order
    };
    let result = job
        .join()
        .map_err(|_| anyhow::anyhow!("RF diagnostic query actor panicked"))
        .and_then(|r| r);
    let phase_result: Result<()> = (|| {
        order?;
        let result = result?;
        if phase == Phase::OrdinaryPage {
            ensure!(
                integer_rows(result)? == [1000],
                "held RF changed public query result"
            );
        } else {
            let profile = text_rows(result)?.join("\n");
            ensure!(
                profile.contains("Profile: tasks=") && profile.contains("HASH JOIN (PARTITIONED"),
                "missing distributed profile: {profile}"
            );
            if phase.unavailable() {
                ensure!(
                    profile.contains("RuntimeFilter diagnostics unavailable"),
                    "missing RF not disclosed: {profile}"
                );
            } else if phase == Phase::NoFilter {
                ensure!(
                    !profile.contains("RuntimeFilterApply:"),
                    "unexpected RF metrics on disabled query"
                );
            } else {
                ensure!(
                    profile.contains("dynamic filter channel")
                        && !profile.contains("RuntimeFilter diagnostics unavailable"),
                    "lost RF terminal profile: {profile}"
                );
                // Each batch reads the filter published by then, so the number of
                // evaluated rows varies. It never exceeds the 2000 probe rows
                // unless one Task's terminal facts were counted twice.
                if let Some((_, applied)) = profile.split_once("RuntimeFilterApply: ") {
                    let input = profile_counter(applied, "input_rows")?;
                    let output = profile_counter(applied, "output_rows")?;
                    ensure!(
                        input <= 2000 && output <= input.min(1000),
                        "duplicated RF terminal profile: {profile}"
                    );
                }
            }
        }
        let snapshot = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        if let Some(original) = original {
            ensure!(
                execution(&snapshot)? == original,
                "RF evidence belongs to another execution"
            );
        }
        if phase.unavailable() {
            ensure!(matches!(snapshot.runtime_filter,RuntimeFilterTerminalRollup::Unavailable{
                reason:novarocks_cluster_harness::RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete
            }),"partial RF rollup published as complete: {snapshot:?}");
            let log = context.handle().be_log_contents(TARGET)?;
            let id = execution(&snapshot)?;
            let reads = scoped(&log, markers::NODE_EXECUTION_FINAL_READ, id)
                .into_iter()
                .map(|line| marker_value(line, "event="))
                .collect::<Result<Vec<_>>>()?;
            ensure!(
                phase.matches_unavailable_reads(&reads),
                "unexpected short-read progress during {phase:?}: {reads:?}"
            );
            if phase == Phase::SealTimeout {
                ensure!(
                    scoped(&log, markers::NODE_EXECUTION_RUNTIME_FILTERS_SEALED, id).is_empty(),
                    "RF telemetry was sealed while the original seal was held"
                );
            }
            context.action(format!(
                "{phase:?} short-read events on BE[{TARGET}]: {reads:?}"
            ));
        } else if phase == Phase::NoFilter {
            for index in 0..REQUIRED_BACKENDS {
                let log = context.handle().be_log_contents(index)?;
                ensure!(
                    scoped(
                        &log,
                        markers::NODE_EXECUTION_FINAL_READ,
                        execution(&snapshot)?
                    )
                    .is_empty(),
                    "queried absent RF on BE[{index}]"
                );
            }
        } else {
            assert_remote_contribution_candidate(&snapshot)?;
            let (_, totals) = available_rollup(&snapshot)?;
            ensure!(
                totals.channels.completed_count > 0
                    && totals.producer_streams.accepted_count > 0
                    && totals.transport_routes.acked_count > 0
                    && totals.consumers.input_rows == 2000
                    && totals.consumers.output_rows == 1000,
                "incomplete RF terminal contribution: {totals:?}"
            );
            verify_reads(context, &snapshot)?;
        }
        Ok(())
    })();
    let release = end(context);
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    merge_cleanup(phase_result, merge_cleanup(release, drain))
}

/// The profile and the lifecycle observer consume the same original report.
/// Independently bind every accepted contribution to its worker and wire call.
pub(super) fn verify_reads(
    context: &mut ScenarioContext,
    snapshot: &QueryLifecycleStructuredSnapshot,
) -> Result<()> {
    let (participants, _) = available_rollup(snapshot)?;
    let id = execution(snapshot)?;
    let mut shared = false;
    for index in 0..REQUIRED_BACKENDS {
        let worker = context.handle().worker_process_id(index)?.to_string();
        let log = context.handle().be_log_contents(index)?;
        let tasks = scoped(&log, markers::TASK_CREATE_APPLIED, id);
        let applied = scoped(&log, markers::NODE_EXECUTION_HEADER_APPLIED, id);
        let batches = scoped(&log, markers::NODE_EXECUTION_FIRST_BATCH, id);
        let starts = events(&log, id, markers::NODE_EXECUTION_FINAL_READ, "started");
        let replies = events(&log, id, markers::NODE_EXECUTION_FINAL_READ, "reply");
        let sealed = scoped(&log, markers::NODE_EXECUTION_RUNTIME_FILTERS_SEALED, id);
        let contributions = participants
            .iter()
            .filter(|p| p.participant.process_id == worker)
            .count();
        if tasks.is_empty() {
            ensure!(
                applied.is_empty()
                    && batches.is_empty()
                    && starts == 0
                    && replies == 0
                    && contributions == 0,
                "unplaced BE[{index}] received RF work for {id}"
            );
            continue;
        }
        shared |= tasks.len() > 1;
        ensure!(
            applied.len() == 1
                && batches.len() == 1
                && marker_value(batches[0], "outcome=")? == "Accepted",
            "BE[{index}] did not receive exactly one first batch: {batches:?} {applied:?}"
        );
        let sent = marker_value(batches[0], "tasks=")?.parse::<usize>()?;
        ensure!(
            sent > 0
                && sent <= tasks.len()
                && marker_value(batches[0], "accepted=")?.parse::<usize>()? == sent,
            "first header was split from its eligible Tasks: {batches:?}"
        );
        ensure!(
            starts == 1
                && scoped(&log, markers::NODE_EXECUTION_FINAL_READ, id).len() == 2
                && replies == 1
                && contributions == 1
                && sealed.len() == 1
                && marker_value(sealed[0], "runtime_filter=")? == "available"
                && marker_value(sealed[0], "backend=")? == worker,
            "BE[{index}] {worker} for {id} reads={starts}, replies={replies}, contributions={contributions}, seals={sealed:?}"
        );
    }
    ensure!(
        shared,
        "RF fixture did not place multiple Tasks on any participant"
    );
    Ok(())
}

#[test]
fn a_held_rf_read_is_retried_but_never_answered() {
    let seal = Phase::SealTimeout;
    assert!(seal.matches_unavailable_reads(&["started", "started"]));
    assert!(seal.matches_unavailable_reads(&["started", "wait_timeout", "started"]));
    assert!(!seal.matches_unavailable_reads(&[]));
    assert!(!seal.matches_unavailable_reads(&["started", "wait_timeout"]));
    assert!(!seal.matches_unavailable_reads(&["wait_timeout", "started", "started"]));
    assert!(!seal.matches_unavailable_reads(&["started", "started", "reply"]));
    let read = Phase::ReadTimeout;
    assert!(read.matches_unavailable_reads(&["started", "started"]));
    assert!(!read.matches_unavailable_reads(&["started"]));
    assert!(!read.matches_unavailable_reads(&["started", "wait_timeout", "started"]));
    for blocked in [Phase::NoClosure, Phase::MissingCounters] {
        assert!(blocked.matches_unavailable_reads(&[]));
        assert!(!blocked.matches_unavailable_reads(&["started"]));
    }
}
