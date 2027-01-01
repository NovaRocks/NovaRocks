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

use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::DOCKER_ENVIRONMENT;
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::native_fault::{NativeFaultWindow, Requirement};
use novarocks_cluster_harness::{
    QueryExecutionResourceSnapshot, QueryLifecycleStatementObservation,
    QueryLifecycleStructuredSnapshot, RpcTrustFixture, RuntimeFilterParticipantTerminalDetails,
    RuntimeFilterParticipantTerminalTelemetry, RuntimeFilterParticipantTerminalTelemetryValue,
    RuntimeFilterTerminalRollup, RuntimeFilterTerminalTotals, RuntimeFilterTerminalTotalsTelemetry,
    TestClusterOwner,
};
use novarocks_dev_controls::target_binding::{FeedbackRejection, TaskObservationKind};
use novarocks_test_trino_client::{CancelHandle, Column, PendingStatement, TrinoError};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread;
use std::time::{Duration, Instant};

use crate::scenarios::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};

const REQUIRED_BACKENDS: usize = 3;
const ACK_DROP_RENDEZVOUS_FAULT_KIND: &str = "runtime-filter-contribution-ack-drop-rendezvous";
const RESOURCE_POLL_INTERVAL: Duration = Duration::from_millis(50);
const QUERY_ACTIVE_TASKS_RESOURCE: &str = "native_query_active_tasks";

/// The task protocol's terminal acknowledgement loss: the split delivery that
/// closed a plan node was applied and only its answer is dropped.
const TASK_UPDATE_TERMINAL_ACK_DROP: &str = "task-update-terminal-ack-drop";
const FEEDBACK_UNAVAILABLE: &str = "runtime-filter-feedback-unavailable";
const DIGEST_CORRUPT: &str = "runtime-filter-feedback-contract-digest-corrupt";
const FOREIGN_ATTEMPT: &str = "runtime-filter-feedback-foreign-attempt";

mod feedback_channels;
mod final_node_execution;
mod late_filter;
mod membership_delivery;

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(AcceptedAfterAckDrop::default()),
        Box::new(CancelWithTerminalAckReplay::default()),
        Box::new(FeedbackContractDigestCorrupt::default()),
        Box::new(FeedbackUnavailable::default()),
        Box::new(ForeignAttemptRejection::default()),
        Box::new(PartitionedFeedbackPruning::default()),
        Box::new(final_node_execution::Diagnostics::default()),
        Box::new(late_filter::LateFilter::default()),
    ]
}

/// Trust acceptance needs directional evidence from the same 1FE+3BE
/// launcher: FE-to-BE task admission and control, and BE-to-BE Runtime Filter
/// transport.  Keep this as one scenario per transport profile so no alternate
/// orchestration owns those assertions.
///
/// The BE-to-FE unary terminal fallback is no longer among them. That direction
/// belonged to the retired lifecycle's terminal report; on the task protocol
/// every operation is coordinator-initiated, so a distributed SELECT opens no
/// BE-to-FE call for this profile to exercise. Asserting it here would have
/// meant asserting a direction the protocol does not use.
pub fn rpc_trust_directional_scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(RpcTrustDirectional {
            name: "rpc-trust/directional-plaintext-ip",
            fixture: RpcTrustFixture::plaintext_ip(),
            intent: SqlIntentOwner::default(),
        }),
        Box::new(RpcTrustDirectional {
            name: "rpc-trust/directional-automatic-dns",
            fixture: RpcTrustFixture::automatic_dns(),
            intent: SqlIntentOwner::default(),
        }),
        Box::new(RpcTrustDirectional {
            name: "rpc-trust/directional-pem-ip",
            fixture: RpcTrustFixture::pem_ip(),
            intent: SqlIntentOwner::default(),
        }),
    ]
}

#[derive(Default)]
struct AcceptedAfterAckDrop {
    intent: SqlIntentOwner,
}

impl Scenario for AcceptedAfterAckDrop {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "runtime filter acknowledgements scoped to the selected SQL",
            ));
        membership_delivery::declare(&mut declaration);
        declaration
    }

    fn name(&self) -> &'static str {
        "runtime-filter/accepted-after-ack-drop"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        // Partition zero holds 500 on the first launched Worker. Give the last
        // Worker the lowest Data endpoint so aggregation uses a remote hop.
        let plan = self.intent.freeze(
            vec![
                retry_spec(),
                candidate_spec(),
                membership_delivery::retry_spec(),
            ],
            &[],
            cluster_size,
            deadline,
        )?;
        Ok(Some(plan.with_descending_data_ports()))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_accepted_after_ack_drop(
            context,
            &self.intent.take(0)?,
            &self.intent.take(1)?,
            Some(&self.intent.take(2)?),
        )
    }
}

#[derive(Default)]
struct CancelWithTerminalAckReplay {
    intent: SqlIntentOwner,
}

impl Scenario for CancelWithTerminalAckReplay {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "runtime filter cancellation scoped to the original acknowledgement",
            ))
    }

    fn name(&self) -> &'static str {
        "runtime-filter/cancel-terminal-ack-replay"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_terminal_split_replay(
            vec![cancel_spec()],
            0,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_cancel_with_terminal_ack_replay(context, &self.intent.take(0)?)
    }
}

#[derive(Default)]
struct PartitionedFeedbackPruning {
    intent: SqlIntentOwner,
}

impl Scenario for PartitionedFeedbackPruning {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "observe original broadcast feedback and hold the first selected Task read",
            ));
        feedback_channels::declare(&mut declaration);
        membership_delivery::declare(&mut declaration);
        declaration
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut specs = vec![
            feedback_channels::spec(),
            feedback_channels::spec(),
            StatementSpec {
                sql: runtime_filter_blocking_query(&pruning_tables()),
                ..feedback_channels::spec()
            },
        ];
        specs.extend(membership_delivery::specs());
        // Partition zero holds 500 on the first launched Worker. Give the last
        // Worker the lowest Data endpoint so aggregation uses a remote hop.
        let plan = self.intent.freeze_statement_work(
            specs,
            &[
                (1, novarocks_dev_controls::HOLD_FEEDBACK_READ),
                (2, novarocks_dev_controls::HOLD_FEEDBACK_READ),
            ],
            cluster_size,
            deadline,
        )?;
        Ok(Some(plan.with_descending_data_ports()))
    }

    fn name(&self) -> &'static str {
        "runtime-filter/partitioned-feedback-pruning"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_partitioned_feedback_pruning(context, &self.intent)
    }
}

#[derive(Default)]
struct FeedbackContractDigestCorrupt {
    intent: SqlIntentOwner,
}

impl Scenario for FeedbackContractDigestCorrupt {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "broadcast feedback rejection on the selected statement",
            ))
    }

    fn name(&self) -> &'static str {
        "runtime-filter/feedback-contract-digest-corrupt"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_feedback_rejection(
            feedback_spec(DIGEST_CORRUPT, true),
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_rejected_feedback(
            context,
            &self.intent.take(0)?,
            FeedbackRejection::ContractDigest,
        )
    }
}

#[derive(Default)]
struct FeedbackUnavailable {
    intent: SqlIntentOwner,
}

impl Scenario for FeedbackUnavailable {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "independent unavailable feedback for the profile and count queries",
            ))
    }

    fn name(&self) -> &'static str {
        "runtime-filter/feedback-unavailable"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![
                feedback_spec(FEEDBACK_UNAVAILABLE, true),
                feedback_spec(FEEDBACK_UNAVAILABLE, false),
            ],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_feedback_unavailable(context, &self.intent.take(0)?, &self.intent.take(1)?)
    }
}

#[derive(Default)]
struct ForeignAttemptRejection {
    intent: SqlIntentOwner,
}

impl Scenario for ForeignAttemptRejection {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("runtime-filter")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "runtime filter attempt identity fault scoped to the original SQL",
            ))
    }

    fn name(&self) -> &'static str {
        "runtime-filter/foreign-attempt-rejection"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_feedback_rejection(
            feedback_spec(FOREIGN_ATTEMPT, true),
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_rejected_feedback(
            context,
            &self.intent.take(0)?,
            FeedbackRejection::ForeignAttempt,
        )
    }
}

struct RpcTrustDirectional {
    name: &'static str,
    fixture: RpcTrustFixture,
    intent: SqlIntentOwner,
}

impl Scenario for RpcTrustDirectional {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "rpc.trust",
            secondary: &["runtime-filter"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
        .with_workers(REQUIRED_BACKENDS)
        .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
        .with_environment(DOCKER_ENVIRONMENT)
        .with_observation(ScenarioObservation::Prelaunch("original directional Task and Runtime Filter observations under the selected RPC trust fixture"))
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn launch_config(&self, _scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            rpc_trust_fixture: self.fixture.clone(),
            ..Default::default()
        })
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_terminal_split_replay(
            vec![retry_spec(), cancel_spec(), candidate_spec()],
            1,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_accepted_after_ack_drop(context, &self.intent.take(0)?, &self.intent.take(2)?, None)?;
        run_cancel_with_terminal_ack_replay(context, &self.intent.take(1)?)?;
        context.action("proved FE-to-BE task admission and control, and BE-to-BE Runtime Filter transport, using the same 1FE+3BE RPC trust profile");
        Ok(())
    }
}

/// Preserve the statement failure if the evidence or teardown also fails.
fn finish_selected(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    observation: &QueryLifecycleStatementObservation,
    window: NativeFaultWindow,
    rejection: Option<FeedbackRejection>,
    phase: Result<()>,
) -> Result<()> {
    let evidence = window.finish(context.handle()).and_then(|hits| {
        if let Some(expected) = rejection {
            let rejected = context.handle().selected_feedback_rejection(
                observation,
                &hits,
                selected.deadline,
            )?;
            ensure!(
                rejected.reason == expected,
                "expected FE rejection {expected:?}, got {rejected:?}"
            );
            context.action(format!("FE rejected the selected publisher: {rejected:?}"));
        } else {
            context
                .handle()
                .verify_statement_execution(observation, &hits, selected.deadline)?;
        }
        let targets = hits
            .iter()
            .map(|hit| (hit.backend_index, &hit.worker_process_id))
            .collect::<Vec<_>>();
        context.action(format!(
            "verified selected action on {:?} for {:?}: {targets:?}",
            selected.faults,
            hits[0].execution()?
        ));
        Ok(())
    });
    let clear = context.handle().clear_query_lifecycle_faults();
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(observation, selected.deadline);
    merge_cleanup(merge_cleanup(phase, evidence), merge_cleanup(clear, drain))
}

fn fault_window(
    selected: &SelectedStatement,
    requirement: Requirement,
) -> Result<NativeFaultWindow> {
    let &(_, action) = selected.faults.first().context("missing selected action")?;
    ensure!(
        selected.faults.iter().all(|(_, kind)| *kind == action),
        "expected one action across candidates"
    );
    Ok(NativeFaultWindow::new(
        action,
        &selected.token,
        selected.faults.iter().map(|&(index, _)| index),
        requirement,
    ))
}

fn run_accepted_after_ack_drop(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    candidate: &SelectedStatement,
    tail: Option<&SelectedStatement>,
) -> Result<()> {
    require_three_backends(context)?;
    context.handle().require_successful_worker_exits()?;
    let mut control = connect_control(context, "connect retry scenario control session")?;
    let deadline = context.deadline();
    (|| {
        let control = &mut control;
        let (tables, _warehouse) = create_runtime_filter_tables(context, control, "retry")?;
        configure_partitioned_runtime_filter(control, deadline)?;
        assert_partitioned_runtime_filter_plan(control, &tables, deadline)?;
        let candidate_query = runtime_filter_count_query(&tables);
        let (pending, candidate_observation) =
            arm_selected(context, control, candidate, &candidate_query)?;
        let candidate_phase = (|| {
            let candidate_rows = integer_rows(rf_run_pending(control, pending, deadline)?)?;
            ensure!(
                candidate_rows == [30],
                "Runtime Filter candidate query returned unexpected rows: {candidate_rows:?}"
            );
            // The public result can precede the original Worker contributions.
            // Await this exact statement's terminal facts before reading them.
            let candidate_snapshot = context
                .handle()
                .await_query_lifecycle_statement_observation(
                    &candidate_observation,
                    true,
                    candidate.deadline,
                )?;
            assert_remote_contribution_candidate(&candidate_snapshot)?;
            final_node_execution::verify_reads(context, &candidate_snapshot)?;
            context.action(
                "typed terminal oracle verified a multi-backend Runtime Filter contribution candidate",
            );
            Ok(())
        })();
        let candidate_drain = context
            .handle()
            .drain_query_lifecycle_statement_binding(&candidate_observation, candidate.deadline);
        merge_cleanup(candidate_phase, candidate_drain)?;
        let baseline = resource_snapshot(context)?;
        let mut window = fault_window(selected, Requirement::MatchedReplay)?;

        context.action(
            "armed one Accepted-after-ACK-drop Runtime Filter fault for every backend participant",
        );

        let query = runtime_filter_held_count_query(&tables);
        let mut target_connection =
            connect_control(context, "connect selected Runtime Filter session")?;
        configure_partitioned_runtime_filter(&mut target_connection, deadline)?;
        let (pending, observation) = arm_selected(context, &target_connection, selected, &query)?;
        let selected_phase = (|| {
            let target =
                start_held_runtime_filter_count_query(target_connection, pending, deadline)?;
            let phase = (|| -> Result<Vec<(i64, bool)>> {
                target
                    .ready
                    .recv_timeout(context.remaining("receive RF retry query id")?)
                    .context("RF retry terminated before publishing its query id")?;
                context.action("started a held Runtime Filter retry query through public Trino");
                await_ack_drop_while_query_active(
                    context,
                    &mut window,
                    &baseline,
                    false,
                    &target.done,
                )?;
                context.action(
                    "observed the accepted Task membership ACK drop while the query was active",
                );

                let rows = target
                    .done
                    .recv_timeout(
                        context.remaining("await held Runtime Filter retry query completion")?,
                    )
                    .context(
                        "held Runtime Filter retry query did not complete before scenario deadline",
                    )?
                    .context("execute partitioned Runtime Filter query with ACK-drop fault")?;
                Ok(rows)
            })();
            let rows = settle_query(target.thread, &target.done, phase)?;
            ensure!(
                rows == [(30, true)],
                "Runtime Filter retry query returned unexpected rows: {rows:?}"
            );
            context
                .action("completed the partitioned Runtime Filter query with expected row count");

            let snapshot = context
                .handle()
                .await_query_lifecycle_statement_observation(
                    &observation,
                    true,
                    selected.deadline,
                )?;
            assert_retry_sender_conformance(&snapshot)?;
            context.action("verified a retried and acknowledged sender route");
            Ok(())
        })();
        let result = finish_selected(
            context,
            selected,
            &observation,
            window,
            None,
            selected_phase,
        );
        merge_cleanup(
            result,
            context
                .handle()
                .await_query_execution_resource_convergence(&baseline, deadline),
        )?;
        if let Some(selected) = tail {
            membership_delivery::verify_retry(context, control, selected)?;
        }
        Ok(())
    })()
}

/// DELETE requires the actual Task replay while the query is active.
/// A completed join may leave only the root available for Abort.
fn run_cancel_with_terminal_ack_replay(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
) -> Result<()> {
    require_three_backends(context)?;
    context.handle().require_successful_worker_exits()?;
    let mut control = connect_control(context, "connect cancellation scenario control session")?;
    let deadline = context.deadline();
    (|| {
        let control = &mut control;
        let (tables, _warehouse) = create_runtime_filter_tables(context, control, "cancel")?;
        let baseline = resource_snapshot(context)?;
        let mut window = fault_window(selected, Requirement::MatchedReplay)?;
        let query = runtime_filter_blocking_query(&tables);
        let mut target_connection =
            connect_control(context, "connect selected Runtime Filter session")?;
        configure_partitioned_runtime_filter(&mut target_connection, deadline)?;
        let (pending, observation) = arm_selected(context, &target_connection, selected, &query)?;
        let selected_phase = (|| {
            let target = start_blocking_runtime_filter_query(target_connection, pending, deadline)?;
            let phase = (|| -> Result<()> {
                let _client_query_id = target
                    .ready
                    .recv_timeout(context.remaining("receive Runtime Filter query id")?)
                    .context(
                        "Runtime Filter query terminated before publishing its actual query id",
                    )?;
                context.action("started an in-flight Runtime Filter query through public Trino");
                await_ack_drop_while_query_active(
                    context,
                    &mut window,
                    &baseline,
                    true,
                    &target.done,
                )?;
                context.action("confirmed the original terminal split ACK drop and matched Task replay before DELETE");
                target
                    .thread
                    .delete()
                    .context("cancel Runtime Filter query through same Trino continuation")?;
                assert_cancelled_query(
                    &target.done,
                    context.remaining("await Runtime Filter query cancellation")?,
                )?;
                Ok(())
            })();
            settle_query(target.thread, &target.done, phase)?;
            context.action("cancelled the active Runtime Filter query through public Trino");

            loop {
                for index in 0..REQUIRED_BACKENDS {
                    if let Some(record) = context.handle().selected_task_observation(
                        index,
                        &selected.token,
                        TaskObservationKind::AbortApplied,
                    )? {
                        context.handle().verify_statement_execution(
                            &observation,
                            &[record.binding],
                            deadline,
                        )?;
                        context.action(format!("confirmed Abort on the original live BE[{index}]"));
                        return Ok(());
                    }
                }
                thread::sleep(
                    context
                        .remaining("observe cancellation on the original worker")?
                        .min(RESOURCE_POLL_INTERVAL),
                );
            }
        })();
        let result = finish_selected(
            context,
            selected,
            &observation,
            window,
            None,
            selected_phase,
        );
        merge_cleanup(
            result,
            context
                .handle()
                .await_query_execution_resource_convergence(&baseline, deadline),
        )
    })()
}

fn run_partitioned_feedback_pruning(
    context: &mut ScenarioContext,
    intent: &SqlIntentOwner,
) -> Result<()> {
    require_three_backends(context)?;
    context.handle().require_successful_worker_exits()?;
    let mut control = connect_control(context, "connect profile control session")?;
    let deadline = context.deadline();
    (|| {
        let control = &mut control;
        let (tables, _warehouse) = create_pruning_tables(context, control)?;
        configure_partitioned_runtime_filter(control, deadline)?;
        assert_partitioned_runtime_filter_plan(control, &tables, deadline)?;
        let query = runtime_filter_count_query(&tables);

        rf_execute(
            control,
            "SET SESSION enable_dynamic_filtering = false",
            deadline,
        )
        .context("disable Runtime Filter for baseline")?;
        let disabled: Vec<i64> = rf_execute(control, &query, deadline)
            .and_then(integer_rows)
            .context("execute Runtime Filter disabled baseline")?;

        rf_execute(
            control,
            "SET SESSION enable_dynamic_filtering = true",
            deadline,
        )
        .context("enable Runtime Filter for candidate")?;
        let enabled: Vec<i64> = rf_execute(control, &query, deadline)
            .and_then(integer_rows)
            .context("execute Runtime Filter candidate")?;
        ensure!(
            enabled == disabled && enabled == [1000],
            "Runtime Filter changed query correctness: disabled={disabled:?}, enabled={enabled:?}"
        );
        context.action("proved Runtime Filter on/off row fingerprint equivalence");

        // PARTITIONED coverage above is the aggregation/correctness gate. The
        // wait graph may refuse to let that source wait for the filter, so the
        // direct-source BROADCAST phase proves pruning after the bounded wait.
        configure_broadcast_runtime_filter(control, deadline)?;
        assert_broadcast_pruning(control, &query, deadline)?;
        context.action(
            "EXPLAIN ANALYZE proved broadcast FE feedback reached Iceberg whole-file dynamic pruning",
        );
        feedback_channels::verify(context, control, intent)?;
        membership_delivery::verify(context, control, intent)
    })()
}

fn assert_broadcast_pruning(
    control: &mut SqlSession,
    query: &str,
    deadline: Instant,
) -> Result<()> {
    let profile = text_rows(rf_execute(
        control,
        format!("EXPLAIN ANALYZE {query}"),
        deadline,
    )?)?
    .join("\n");
    for name in [
        "ConnectorFilesConsidered",
        "ConnectorWholeFilesPruned",
        "ConnectorFileRowGroupsPruned",
    ] {
        ensure!(
            profile_counter(&profile, name)? > 0,
            "expected positive {name}: {profile}"
        );
    }
    Ok(())
}

fn run_rejected_feedback(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    reason: FeedbackRejection,
) -> Result<()> {
    require_three_backends(context)?;
    context.handle().require_successful_worker_exits()?;
    let deadline = context.deadline();
    let mut control = connect_control(context, "connect feedback rejection session")?;
    let (tables, _warehouse) = create_pruning_tables(context, &mut control)?;
    configure_broadcast_runtime_filter(&mut control, deadline)?;
    let baseline = resource_snapshot(context)?;
    let query = format!("EXPLAIN ANALYZE {}", runtime_filter_count_query(&tables));
    let window = fault_window(selected, Requirement::Hit)?;
    let (pending, observation) = arm_selected(context, &control, selected, &query)?;
    let phase = (|| {
        let error = rf_run_pending(&mut control, pending, deadline)
            .err()
            .context("corrupt feedback must fail the selected query")?;
        public_sql_error(&error)?;
        context.action(format!("selected Trino query failed: {error}"));
        Ok(())
    })();
    let result = finish_selected(context, selected, &observation, window, Some(reason), phase);
    merge_cleanup(
        result,
        context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline),
    )
}

fn run_feedback_unavailable(
    context: &mut ScenarioContext,
    profile: &SelectedStatement,
    count: &SelectedStatement,
) -> Result<()> {
    require_three_backends(context)?;
    context.handle().require_successful_worker_exits()?;
    let deadline = context.deadline();
    let mut control = connect_control(context, "connect unavailable feedback session")?;
    let (tables, _warehouse) = create_pruning_tables(context, &mut control)?;
    configure_broadcast_runtime_filter(&mut control, deadline)?;
    let query = runtime_filter_count_query(&tables);
    assert_broadcast_pruning(&mut control, &query, deadline)?;
    context.action("verified whole-file and row-group pruning on the original tables");
    let baseline = resource_snapshot(context)?;
    let result = (|| {
        let window = fault_window(profile, Requirement::Hit)?;
        let (pending, observation) = arm_selected(
            context,
            &control,
            profile,
            &format!("EXPLAIN ANALYZE {query}"),
        )?;
        let phase = (|| {
            let output = text_rows(rf_run_pending(&mut control, pending, deadline)?)?.join("\n");
            ensure!(
                profile_counter(&output, "ConnectorFilesConsidered")? > 0
                    && profile_counter(&output, "ConnectorWholeFilesPruned")? == 0,
                "expected considered files and no whole-file pruning with unavailable feedback: {output}"
            );
            context.action("verified files were considered and no whole file was pruned");
            Ok(())
        })();
        finish_selected(context, profile, &observation, window, None, phase)?;

        let window = fault_window(count, Requirement::Hit)?;
        let (pending, observation) = arm_selected(context, &control, count, &query)?;
        let phase = (|| {
            let rows = integer_rows(rf_run_pending(&mut control, pending, deadline)?)?;
            ensure!(
                rows == [1000],
                "expected exactly one count of 1000, got {rows:?}"
            );
            context.action("verified the independent SELECT returned exactly 1000");
            Ok(())
        })();
        finish_selected(context, count, &observation, window, None, phase)
    })();
    merge_cleanup(
        result,
        context
            .handle()
            .await_query_execution_resource_convergence(&baseline, deadline),
    )
}

#[derive(Clone)]
struct RuntimeFilterTables {
    catalog: String,
    database: String,
    probe: String,
    build: String,
}

fn runtime_filter_tables(suffix: &str) -> RuntimeFilterTables {
    RuntimeFilterTables {
        catalog: format!("rf_system_{suffix}_catalog"),
        database: format!("rf_system_{suffix}_db"),
        probe: "probe".into(),
        build: "build".into(),
    }
}
pub(super) fn control_rpc_profile_query() -> String {
    let tables = pruning_tables();
    format!(
        "EXPLAIN ANALYZE SELECT SUM(id) FROM {}.{}.{}",
        tables.catalog, tables.database, tables.probe
    )
}

pub(super) fn control_rpc_filter_query() -> String {
    runtime_filter_count_query(&pruning_tables())
}
pub(super) fn control_rpc_tables(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
) -> Result<novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture> {
    let (_, warehouse) = create_pruning_tables(context, session)?;
    configure_partitioned_runtime_filter(session, context.deadline())?;
    Ok(warehouse)
}
fn pruning_tables() -> RuntimeFilterTables {
    RuntimeFilterTables {
        catalog: "rf_catalog".into(),
        database: "rf_db".into(),
        probe: "probe".into(),
        build: "build".into(),
    }
}
fn candidate_spec() -> StatementSpec {
    StatementSpec {
        sql: runtime_filter_count_query(&runtime_filter_tables("retry")),
        faults: vec![],
        observations: final_node_execution::observe_tasks(),
    }
}
fn retry_spec() -> StatementSpec {
    StatementSpec {
        sql: runtime_filter_held_count_query(&runtime_filter_tables("retry")),
        faults: (0..REQUIRED_BACKENDS)
            .map(|i| (i, ACK_DROP_RENDEZVOUS_FAULT_KIND))
            .collect(),
        observations: final_node_execution::observe_tasks(),
    }
}
fn cancel_spec() -> StatementSpec {
    StatementSpec {
        sql: runtime_filter_blocking_query(&runtime_filter_tables("cancel")),
        faults: vec![(0, TASK_UPDATE_TERMINAL_ACK_DROP)],
        observations: final_node_execution::observe_tasks(),
    }
}
fn feedback_spec(kind: &'static str, explain: bool) -> StatementSpec {
    let query = runtime_filter_count_query(&pruning_tables());
    StatementSpec {
        sql: if explain {
            format!("EXPLAIN ANALYZE {query}")
        } else {
            query
        },
        faults: (0..REQUIRED_BACKENDS).map(|i| (i, kind)).collect(),
        observations: vec![],
    }
}

fn rf_execute(
    control: &mut SqlSession,
    query: impl AsRef<str>,
    deadline: Instant,
) -> Result<StatementResult> {
    let pending = control.submit(query)?;
    rf_run_pending(control, pending, deadline)
}
fn rf_run_pending(
    control: &mut SqlSession,
    pending: PendingStatement,
    deadline: Instant,
) -> Result<StatementResult> {
    let cancel = pending.cancel_handle();
    let response = control.run_pending(pending);
    let cleanup = if matches!(&response, Err(error) if !matches!(error, StatementFailure::Trino(_)))
    {
        cancel.delete(deadline).map_err(anyhow::Error::from)
    } else {
        Ok(())
    };
    merge_cleanup(response.map_err(anyhow::Error::from), cleanup)
}
fn arm_selected(
    context: &mut ScenarioContext,
    control: &SqlSession,
    selected: &SelectedStatement,
    query: &str,
) -> Result<(PendingStatement, QueryLifecycleStatementObservation)> {
    let pending = control.submit(query)?;
    let cancel = pending.cancel_handle();
    match selected.arm_client_query(context, &pending.query_id, query) {
        Ok(observation) => Ok((pending, observation)),
        Err(primary) => {
            let cancel = cancel.delete(selected.deadline).map_err(Into::into);
            let clear = context.handle().clear_query_lifecycle_faults();
            merge_cleanup(Err(primary), merge_cleanup(cancel, clear))
        }
    }
}
fn public_sql_error(error: &anyhow::Error) -> Result<&TrinoError> {
    match error
        .chain()
        .find_map(|source| source.downcast_ref::<StatementFailure>())
    {
        Some(StatementFailure::Trino(error)) => Ok(error),
        Some(actual) => Err(anyhow::Error::new(actual.clone())
            .context("Runtime Filter expected original Trino SQL failure")),
        None => bail!("Runtime Filter failure has no original Trino SQL source: {error:#}"),
    }
}
fn require_column(columns: &[Column], index: usize, expected: &str) -> Result<()> {
    let column = columns
        .get(index)
        .context("Runtime Filter result column missing")?;
    // String's Trino signature carries the protocol's unbounded VARCHAR
    // length. Integer/boolean scalars carry no type arguments. Keep the
    // original nominal type and its full declared signature separate.
    let arguments_match = if expected == "varchar" {
        column.type_signature.arguments.as_slice()
            == [novarocks_test_trino_client::TypeArgument::Long(
                2_147_483_647,
            )]
    } else {
        column.type_signature.arguments.is_empty()
    };
    ensure!(
        column.type_signature.raw_type == expected && arguments_match,
        "Runtime Filter expected {expected} result column, got {column:?}"
    );
    Ok(())
}
fn integer_rows(result: StatementResult) -> Result<Vec<i64>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 1,
        "Runtime Filter COUNT requires one result column"
    );
    require_column(&result.columns, 0, "bigint")?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(value)] => Ok(*value),
            _ => bail!("Runtime Filter COUNT requires one non-null BIGINT: {row:?}"),
        })
        .collect()
}
fn text_rows(result: StatementResult) -> Result<Vec<String>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 1,
        "Runtime Filter profile requires one result column"
    );
    require_column(&result.columns, 0, "varchar")?;
    result
        .rows
        .into_iter()
        .map(|row| {
            let mut cells = row.into_iter();
            match (cells.next(), cells.next()) {
                (Some(TrinoValue::Text(value)), None) => Ok(value),
                actual => {
                    bail!("Runtime Filter profile requires one non-null text value: {actual:?}")
                }
            }
        })
        .collect()
}
fn held_count_rows(result: StatementResult) -> Result<Vec<(i64, bool)>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 2,
        "held Runtime Filter query requires two result columns"
    );
    require_column(&result.columns, 0, "bigint")?;
    require_column(&result.columns, 1, "boolean")?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(value), TrinoValue::Boolean(complete)] => Ok((*value, *complete)),
            _ => bail!("held Runtime Filter query requires BIGINT and BOOLEAN values: {row:?}"),
        })
        .collect()
}
fn blocking_rows(result: StatementResult) -> Result<Vec<bool>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 1,
        "blocking Runtime Filter query requires one result column"
    );
    require_column(&result.columns, 0, "boolean")?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Boolean(value)] => Ok(*value),
            _ => bail!("blocking Runtime Filter SLEEP requires a non-null BOOLEAN: {row:?}"),
        })
        .collect()
}

fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let actual = context.handle().be_count();
    ensure!(
        actual == REQUIRED_BACKENDS,
        "{} requires 1FE+3BE, but the runner launched 1FE+{actual}BE",
        context.name()
    );
    context.action("verified 1FE+3BE topology");
    Ok(())
}

fn connect_control(context: &ScenarioContext, operation: &str) -> Result<SqlSession> {
    context.remaining(operation)?;
    Ok(SqlSession::new(
        context.sql_user(),
        context.trino_port(),
        context.deadline(),
    )?)
}

fn create_runtime_filter_tables(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    suffix: &str,
) -> Result<(
    RuntimeFilterTables,
    novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture,
)> {
    create_partitioned_tables(context, control, suffix, false)
}

fn create_partitioned_tables(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    suffix: &str,
    even_keys: bool,
) -> Result<(
    RuntimeFilterTables,
    novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture,
)> {
    let deadline = context.deadline();
    let warehouse =
        super::connector::create_warehouse(context, &format!("runtime-filter-{suffix}"))?;
    let tables = runtime_filter_tables(suffix);
    rf_execute(
        control,
        super::connector::local_rest_catalog_sql(&tables.catalog, &warehouse),
        deadline,
    )
    .context("create Runtime Filter scenario catalog")?;
    rf_execute(
        control,
        format!("CREATE SCHEMA {}.{}", tables.catalog, tables.database),
        deadline,
    )
    .context("create Runtime Filter scenario database")?;
    rf_execute(
        control,
        format!(
            "CREATE TABLE {}.{}.{} (id INT NOT NULL, k INT)",
            tables.catalog, tables.database, tables.probe
        ),
        deadline,
    )
    .context("create Runtime Filter probe table")?;
    let build_columns = if even_keys {
        "(k INT, flag VARCHAR(8))"
    } else {
        "(k INT, flag VARCHAR(8), part INT) WITH (partitioning = ARRAY['part'])"
    };
    rf_execute(
        control,
        format!(
            "CREATE TABLE {}.{}.{} {build_columns}",
            tables.catalog, tables.database, tables.build
        ),
        deadline,
    )
    .context("create Runtime Filter build table")?;
    if even_keys {
        // Same 2,000-row probe and three build files as the distributed SQL case.
        rf_execute(
            control,
            format!(
                "INSERT INTO {}.{}.{} SELECT sequential_number, sequential_number % 200 FROM TABLE(sequence(1, 2000))",
                tables.catalog, tables.database, tables.probe
            ),
            deadline,
        )?;
        for (first, last) in [(1, 67), (68, 134), (135, 200)] {
            rf_execute(
                control,
                format!(
                    "INSERT INTO {}.{}.{} SELECT sequential_number % 200, CASE WHEN (sequential_number % 200) % 2 = 0 THEN 'Y' ELSE 'N' END FROM TABLE(sequence({first}, {last}))",
                    tables.catalog, tables.database, tables.build
                ),
                deadline,
            )?;
        }
    } else {
        rf_execute(control, format!(
            "INSERT INTO {}.{}.{} SELECT sequential_number, sequential_number % 600 FROM TABLE(sequence(1, 6000))",
            tables.catalog, tables.database, tables.probe
        ), deadline)
        .context("write Runtime Filter probe rows")?;
        // One INSERT keeps the file of every partition in one manifest. Files
        // from separate manifests can arrive in separate split batches, and a
        // Worker sealed by an empty update never drops the terminal ACK.
        rf_execute(control, format!(
            "INSERT INTO {}.{}.{} SELECT sequential_number % 600, CASE WHEN sequential_number <= 5 THEN 'Y' ELSE 'N' END, sequential_number % {REQUIRED_BACKENDS} FROM TABLE(sequence(3, 602))",
            tables.catalog, tables.database, tables.build
        ), deadline)
        .context("write Runtime Filter build rows")?;
    }
    rf_execute(
        control,
        format!(
            "ANALYZE {}.{}.{}",
            tables.catalog, tables.database, tables.probe
        ),
        deadline,
    )
    .context("analyze Runtime Filter probe table")?;
    rf_execute(
        control,
        format!(
            "ANALYZE {}.{}.{}",
            tables.catalog, tables.database, tables.build
        ),
        deadline,
    )
    .context("analyze Runtime Filter build table")?;
    context.action("created and analyzed a local Iceberg Runtime Filter join fixture");
    Ok((tables, warehouse))
}

/// Write three disjoint `k` ranges as separate Iceberg commits. The build
/// side exposes only `k = 3`, so a completed feedback domain can retain the
/// first range and prove the other two whole files impossible from manifest
/// statistics before they are expanded into splits.
fn create_pruning_tables(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
) -> Result<(
    RuntimeFilterTables,
    novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture,
)> {
    let deadline = context.deadline();
    let warehouse = super::connector::create_warehouse(context, "feedback")?;
    let tables = pruning_tables();
    rf_execute(
        control,
        super::connector::local_rest_catalog_sql(&tables.catalog, &warehouse),
        deadline,
    )
    .context("create catalog")?;
    rf_execute(
        control,
        format!("CREATE SCHEMA {}.{}", tables.catalog, tables.database),
        deadline,
    )
    .context("create database")?;
    rf_execute(
        control,
        format!(
            "CREATE TABLE {}.{}.{} (id INT NOT NULL, k INT)",
            tables.catalog, tables.database, tables.probe
        ),
        deadline,
    )
    .context("create probe table")?;
    rf_execute(
        control,
        format!(
            "ALTER TABLE {}.{}.{} SET PROPERTIES parquet_writer_row_group_size = '1024B'",
            tables.catalog, tables.database, tables.probe
        ),
        deadline,
    )
    .context("set probe row-group size")?;
    rf_execute(
        control,
        format!(
            "CREATE TABLE {}.{}.{} (k INT, flag VARCHAR(8))",
            tables.catalog, tables.database, tables.build
        ),
        deadline,
    )
    .context("create build table")?;
    for range in 0..REQUIRED_BACKENDS {
        let lower = range * 200;
        rf_execute(control, format!(
                "INSERT INTO {}.{}.{} SELECT {} + sequential_number, {} + FLOOR((sequential_number - 1) / 1000) FROM TABLE(sequence(1, 200000))",
                tables.catalog,
                tables.database,
                tables.probe,
                range * 10_000,
                lower,
            ), deadline)
            .with_context(|| format!("write probe range {range}"))?;
    }
    rf_execute(
        control,
        format!(
            "INSERT INTO {}.{}.{} VALUES ROW(3, 'Y'), ROW(3, 'N'), ROW(4, 'N')",
            tables.catalog, tables.database, tables.build
        ),
        deadline,
    )
    .context("write selective build rows")?;
    rf_execute(
        control,
        format!(
            "ANALYZE {}.{}.{}",
            tables.catalog, tables.database, tables.probe
        ),
        deadline,
    )
    .context("analyze probe table")?;
    rf_execute(
        control,
        format!(
            "ANALYZE {}.{}.{}",
            tables.catalog, tables.database, tables.build
        ),
        deadline,
    )
    .context("analyze build table")?;
    context.action("created three disjoint Iceberg probe ranges for whole-file pruning");
    Ok((tables, warehouse))
}

fn configure_broadcast_runtime_filter(control: &mut SqlSession, deadline: Instant) -> Result<()> {
    configure_runtime_filter(
        control,
        "SET SESSION join_distribution_type = 'BROADCAST'",
        deadline,
    )
}

fn configure_partitioned_runtime_filter(control: &mut SqlSession, deadline: Instant) -> Result<()> {
    configure_runtime_filter(
        control,
        "SET SESSION join_distribution_type = 'PARTITIONED'",
        deadline,
    )
}

fn configure_runtime_filter(
    control: &mut SqlSession,
    join_distribution: &str,
    deadline: Instant,
) -> Result<()> {
    for setting in [
        "SET SESSION novarocks_global_runtime_filter_build_max_size = 10737418240",
        "SET SESSION novarocks_global_runtime_filter_probe_min_selectivity = 0.0",
        join_distribution,
        "SET SESSION novarocks_disable_optimizer_rules = ''",
    ] {
        rf_execute(control, setting, deadline)
            .with_context(|| format!("configure Runtime Filter setting {setting}"))?;
    }
    Ok(())
}

fn runtime_filter_count_query(tables: &RuntimeFilterTables) -> String {
    format!(
        "SELECT COUNT(*) FROM {catalog}.{database}.{probe} p JOIN {catalog}.{database}.{build} b ON p.k = b.k WHERE b.flag = 'Y'",
        catalog = tables.catalog,
        database = tables.database,
        probe = tables.probe,
        build = tables.build,
    )
}

fn assert_partitioned_runtime_filter_plan(
    control: &mut SqlSession,
    tables: &RuntimeFilterTables,
    deadline: Instant,
) -> Result<()> {
    let explain: Vec<String> = rf_execute(
        control,
        format!(
            "EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE' {}",
            runtime_filter_count_query(tables)
        ),
        deadline,
    )
    .and_then(text_rows)
    .context("explain partitioned Runtime Filter candidate query")?;
    let explain = explain.join("\n");
    ensure!(
        explain.contains("HASH JOIN (PARTITIONED"),
        "Runtime Filter candidate did not select a partitioned hash join: {explain}"
    );
    for key in ["p.k", "b.k"] {
        let partition = format!("PARTITION: HASH_PARTITIONED ({key})");
        ensure!(
            explain.lines().any(|line| line.trim() == partition),
            "Runtime Filter candidate did not expose a hash partition on {key}: {explain}"
        );
    }
    ensure!(
        explain.contains("producer binding") && explain.contains("consumer binding"),
        "Runtime Filter candidate did not expose producer and consumer bindings: {explain}"
    );
    Ok(())
}

fn profile_counter(profile: &str, name: &str) -> Result<u64> {
    let marker = format!("{name}=");
    let value = profile
        .split(&marker)
        .nth(1)
        .and_then(|tail| {
            tail.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse::<u64>()
                .ok()
        })
        .context(format!("profile is missing {marker}; profile={profile}"))?;
    Ok(value)
}

fn runtime_filter_blocking_query(tables: &RuntimeFilterTables) -> String {
    format!(
        "SELECT sleep(completed_join.matched_rows - completed_join.matched_rows + 10) FROM (SELECT COUNT(*) AS matched_rows FROM ({join}) filtered) completed_join WHERE completed_join.matched_rows > 0",
        join = runtime_filter_counting_join(tables),
    )
}

fn runtime_filter_held_count_query(tables: &RuntimeFilterTables) -> String {
    format!(
        "SELECT completed_join.matched_rows, sleep(completed_join.matched_rows - completed_join.matched_rows + 3) AS hold_complete FROM (SELECT COUNT(*) AS matched_rows FROM ({join}) filtered) completed_join WHERE completed_join.matched_rows > 0",
        join = runtime_filter_counting_join(tables),
    )
}

fn runtime_filter_counting_join(tables: &RuntimeFilterTables) -> String {
    format!(
        "SELECT p.id FROM {catalog}.{database}.{probe} p JOIN {catalog}.{database}.{build} b ON p.k = b.k WHERE b.flag = 'Y'",
        catalog = tables.catalog,
        database = tables.database,
        probe = tables.probe,
        build = tables.build,
    )
}

fn resource_snapshot(context: &mut ScenarioContext) -> Result<QueryExecutionResourceSnapshot> {
    context
        .handle()
        .query_execution_resource_snapshot()?
        .context("cross-process Runtime Filter scenario requires resource oracle")
}

/// One marker's count in each backend's log.
///
/// Every assertion below compares against a captured vector of these rather
/// than against an absolute number. A scenario's own setup already runs
/// distributed statements, so an absolute count would credit this step with
/// evidence an earlier one produced.
fn be_marker_counts(context: &mut ScenarioContext, marker: &str) -> Result<Vec<usize>> {
    let be_count = context.handle().be_count();
    let mut counts = Vec::with_capacity(be_count);
    for index in 0..be_count {
        counts.push(
            context
                .handle()
                .be_log_count(index, marker)
                .with_context(|| format!("count {marker} in BE[{index}] log"))?,
        );
    }
    Ok(counts)
}

/// RF retry may progress on the first hit. Cancellation must wait for a
/// matching replay. Both paths verify every hit before retiring the action.
fn await_ack_drop_while_query_active<T: std::fmt::Debug>(
    context: &mut ScenarioContext,
    window: &mut NativeFaultWindow,
    baseline: &QueryExecutionResourceSnapshot,
    require_match: bool,
    done: &mpsc::Receiver<Result<Vec<T>>>,
) -> Result<()> {
    let active_client = || -> Result<()> {
        match done.try_recv() {
            Ok(Err(error)) => Err(error.context("query failed before active ACK-drop observation")),
            Ok(Ok(rows)) => bail!("query completed before active ACK-drop observation: {rows:?}"),
            Err(mpsc::TryRecvError::Disconnected) => {
                bail!("query actor disconnected before ACK-drop observation")
            }
            Err(mpsc::TryRecvError::Empty) => Ok(()),
        }
    };
    loop {
        active_client()?;
        let matched = window.poll(context.handle())?;
        if matched || (!require_match && window.has_hit()) {
            let current = resource_snapshot(context)?;
            ensure!(
                current.backends.len() == baseline.backends.len(),
                "backend membership changed during ACK drop"
            );
            let mut active = false;
            for (now, before) in current.backends.iter().zip(&baseline.backends) {
                ensure!(
                    now.index == before.index && now.process_running,
                    "original worker unavailable during ACK drop"
                );
                let count = now
                    .resources
                    .get(QUERY_ACTIVE_TASKS_RESOURCE)
                    .context("missing active Task count")?;
                let previous = before
                    .resources
                    .get(QUERY_ACTIVE_TASKS_RESOURCE)
                    .context("missing baseline Task count")?;
                active |= count > previous;
            }
            if active {
                return active_client();
            }
        }
        thread::sleep(
            context
                .remaining("observe ACK drop on active query")?
                .min(RESOURCE_POLL_INTERVAL),
        );
    }
}

fn merge_cleanup<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => {
            Err(RuntimeFilterCleanupFailure { primary, cleanup }.into())
        }
    }
}
struct RuntimeFilterCleanupFailure {
    primary: anyhow::Error,
    cleanup: anyhow::Error,
}
impl std::fmt::Display for RuntimeFilterCleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Runtime Filter operation failed: {:#}; actual cleanup also failed: {:#}",
            self.primary, self.cleanup
        )
    }
}
impl std::fmt::Debug for RuntimeFilterCleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for RuntimeFilterCleanupFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}

/// All returned actor phases settle the exact query and actually join the same
/// original worker. Raw non-Trino refusal remains nonterminal after Join.
fn settle_query<T, R>(
    mut actor: JoinedClientThread,
    done: &mpsc::Receiver<Result<Vec<T>>>,
    primary: Result<R>,
) -> Result<R> {
    let cancellation = if primary.is_err() {
        actor.cancel_active()
    } else {
        Ok(())
    };
    let joined = merge_cleanup(actor.join(), cancellation);
    let pending = match done.try_recv() {
        Ok(Err(error)) => {
            Err(error.context("original Runtime Filter SQL result failed during cleanup"))
        }
        _ => Ok(()),
    };
    merge_cleanup(merge_cleanup(primary, joined), pending)
}
struct RuntimeFilterActorPanic(std::sync::Mutex<Box<dyn std::any::Any + Send>>);
impl std::fmt::Display for RuntimeFilterActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("original Runtime Filter SQL actor panicked; payload retained")
    }
}
impl std::fmt::Debug for RuntimeFilterActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for RuntimeFilterActorPanic {}

enum RuntimeFilterCancellation {
    Submitted {
        cancel: Box<CancelHandle>,
        deadline: Instant,
    },
    #[cfg(test)]
    NoSubmission,
}
struct JoinedClientThread {
    thread: Option<thread::JoinHandle<Result<()>>>,
    cancellation: RuntimeFilterCancellation,
    nonterminal: Arc<AtomicBool>,
}
impl JoinedClientThread {
    fn delete(&self) -> Result<()> {
        match &self.cancellation {
            RuntimeFilterCancellation::Submitted { cancel, deadline } => {
                Ok(cancel.delete(*deadline)?)
            }
            #[cfg(test)]
            RuntimeFilterCancellation::NoSubmission => Ok(()),
        }
    }
    fn cancel_active(&self) -> Result<()> {
        if self.nonterminal.load(Ordering::Acquire)
            && self
                .thread
                .as_ref()
                .is_some_and(|worker| !worker.is_finished())
        {
            self.delete()?;
        }
        Ok(())
    }
    fn join(&mut self) -> Result<()> {
        let joined = self
            .thread
            .take()
            .context("Runtime Filter SQL client already joined")?
            .join()
            .map_err(|payload| {
                anyhow::Error::from(RuntimeFilterActorPanic(std::sync::Mutex::new(payload)))
            })
            .and_then(|outcome| outcome);
        let cancellation = if self.nonterminal.load(Ordering::Acquire) {
            self.delete()
        } else {
            Ok(())
        };
        merge_cleanup(joined, cancellation)
    }
    #[cfg(test)]
    fn unsubmitted_worker(thread: thread::JoinHandle<Result<()>>) -> Self {
        Self {
            thread: Some(thread),
            cancellation: RuntimeFilterCancellation::NoSubmission,
            nonterminal: Arc::new(AtomicBool::new(false)),
        }
    }
}
impl Drop for JoinedClientThread {
    fn drop(&mut self) {
        if self.thread.is_some() {
            let cancellation = self.cancel_active();
            let joined = self.join();
            if let Err(error) = merge_cleanup(joined, cancellation) {
                eprintln!("Original Runtime Filter SQL actor cleanup failed: {error:#}");
            }
        }
    }
}
struct BlockingQuery {
    ready: mpsc::Receiver<String>,
    done: mpsc::Receiver<Result<Vec<bool>>>,
    thread: JoinedClientThread,
}
struct HeldCountQuery {
    ready: mpsc::Receiver<String>,
    done: mpsc::Receiver<Result<Vec<(i64, bool)>>>,
    thread: JoinedClientThread,
}
fn publish_result<T>(sender: &mpsc::SyncSender<Result<T>>, outcome: Result<T>) -> Result<()> {
    match sender.send(outcome) {
        Ok(()) => Ok(()),
        Err(mpsc::SendError(Err(actual))) => {
            Err(actual.context("original Runtime Filter query failed after result owner closed"))
        }
        Err(mpsc::SendError(Ok(_))) => {
            bail!("original Runtime Filter result owner closed before delivery")
        }
    }
}
type StartedRuntimeFilterQuery<T> = (
    mpsc::Receiver<String>,
    mpsc::Receiver<Result<Vec<T>>>,
    JoinedClientThread,
);

fn start_runtime_filter_query<T: Send + 'static>(
    mut session: SqlSession,
    pending: PendingStatement,
    deadline: Instant,
    decode: fn(StatementResult) -> Result<Vec<T>>,
) -> Result<StartedRuntimeFilterQuery<T>> {
    let (ready_tx, ready) = mpsc::sync_channel(1);
    let (done_tx, done) = mpsc::sync_channel(1);
    let cancel = pending.cancel_handle();
    // Before the first GET, no server terminal has been observed.
    let nonterminal = Arc::new(AtomicBool::new(true));
    let worker_nonterminal = nonterminal.clone();
    let thread = thread::Builder::new()
        .name("runtime-filter-sql".into())
        .spawn(move || -> Result<()> {
            ready_tx
                .send(pending.query_id.clone())
                .context("publish actual Runtime Filter Pending query id")?;
            let response = session.run_pending(pending);
            worker_nonterminal.store(
                matches!(&response, Err(error) if !matches!(error, StatementFailure::Trino(_))),
                Ordering::Release,
            );
            publish_result(
                &done_tx,
                response.map_err(anyhow::Error::from).and_then(decode),
            )
        });
    match thread {
        Ok(thread) => Ok((
            ready,
            done,
            JoinedClientThread {
                thread: Some(thread),
                cancellation: RuntimeFilterCancellation::Submitted {
                    cancel: Box::new(cancel),
                    deadline,
                },
                nonterminal,
            },
        )),
        Err(primary) => merge_cleanup(
            Err(primary.into()),
            cancel.delete(deadline).map_err(Into::into),
        ),
    }
}
fn start_held_runtime_filter_count_query(
    session: SqlSession,
    pending: PendingStatement,
    deadline: Instant,
) -> Result<HeldCountQuery> {
    let (ready, done, thread) =
        start_runtime_filter_query(session, pending, deadline, held_count_rows)?;
    Ok(HeldCountQuery {
        ready,
        done,
        thread,
    })
}
fn start_blocking_runtime_filter_query(
    session: SqlSession,
    pending: PendingStatement,
    deadline: Instant,
) -> Result<BlockingQuery> {
    let (ready, done, thread) =
        start_runtime_filter_query(session, pending, deadline, blocking_rows)?;
    Ok(BlockingQuery {
        ready,
        done,
        thread,
    })
}
fn assert_cancelled_query(
    done: &mpsc::Receiver<Result<Vec<bool>>>,
    timeout: Duration,
) -> Result<()> {
    let result = done
        .recv_timeout(timeout)
        .context("Runtime Filter query did not terminate before scenario deadline")?;
    let error = match result {
        Ok(rows) => bail!("Runtime Filter query unexpectedly succeeded after DELETE: {rows:?}"),
        Err(error) => error,
    };
    let wire = public_sql_error(&error)?;
    if wire.error_code == 3 && wire.error_name == "USER_CANCELED" && wire.error_type == "USER_ERROR"
    {
        Ok(())
    } else {
        Err(error.context("expected original Trino USER_CANCELED (3, USER_ERROR)"))
    }
}

fn assert_retry_sender_conformance(snapshot: &QueryLifecycleStructuredSnapshot) -> Result<()> {
    let (participants, _) = available_rollup(snapshot)?;
    assert_complete_nonduplicated_rollup(participants)?;
    // The receiver proves a duplicate of the original Task result in
    // finish_selected via Requirement::MatchedReplay. A Task result has
    // no producer partition or sequence to include in producer_streams.
    let retried_and_acked = participants
        .iter()
        .flat_map(available_details)
        .flat_map(|details| details.transport_routes.iter())
        .any(|route| route.sent_count >= 1 && route.retried_count >= 1 && route.acked_count >= 1);
    ensure!(
        retried_and_acked,
        "ACK-drop retry terminal facts contained no sender route with sent, retried, and ACKed counts: {snapshot:?}"
    );
    Ok(())
}

fn assert_remote_contribution_candidate(snapshot: &QueryLifecycleStructuredSnapshot) -> Result<()> {
    let (participants, totals) = available_rollup(snapshot)?;
    assert_complete_nonduplicated_rollup(participants)?;
    let producer_backends = participants
        .iter()
        .filter(|participant| {
            available_details(participant)
                .is_some_and(|details| details.transport_routes.iter().any(|r| r.sent_count > 0))
        })
        .count();
    ensure!(
        producer_backends >= 2,
        "partitioned Runtime Filter candidate did not place producers on multiple backends: {snapshot:?}"
    );
    ensure!(
        totals.transport_routes.sent_count >= 1,
        "partitioned Runtime Filter candidate retained no Runtime Filter transport route: {snapshot:?}"
    );
    Ok(())
}

fn available_rollup(
    snapshot: &QueryLifecycleStructuredSnapshot,
) -> Result<(
    &[RuntimeFilterParticipantTerminalTelemetry],
    &RuntimeFilterTerminalTotals,
)> {
    let RuntimeFilterTerminalRollup::Available {
        participants,
        totals,
    } = &snapshot.runtime_filter
    else {
        bail!("Runtime Filter terminal rollup was unavailable: {snapshot:?}");
    };
    let RuntimeFilterTerminalTotalsTelemetry::Available(totals) = totals else {
        bail!("Runtime Filter terminal totals were unavailable: {snapshot:?}");
    };
    Ok((participants, totals))
}

fn assert_complete_nonduplicated_rollup(
    participants: &[RuntimeFilterParticipantTerminalTelemetry],
) -> Result<()> {
    ensure!(
        participants.len() == REQUIRED_BACKENDS,
        "expected one Runtime Filter terminal contribution per backend, got {participants:?}"
    );
    let identities = participants
        .iter()
        .map(|participant| participant.participant.clone())
        .collect::<BTreeSet<_>>();
    ensure!(
        identities.len() == participants.len(),
        "Runtime Filter rollup retained duplicate participant identities: {participants:?}"
    );
    for participant in participants {
        let RuntimeFilterParticipantTerminalTelemetryValue::Available(_) = participant.telemetry
        else {
            bail!(
                "terminal ACK replay must retain complete Runtime Filter telemetry, found unavailable participant {participant:?}"
            );
        };
    }
    Ok(())
}

fn available_details(
    participant: &RuntimeFilterParticipantTerminalTelemetry,
) -> Option<&RuntimeFilterParticipantTerminalDetails> {
    match &participant.telemetry {
        RuntimeFilterParticipantTerminalTelemetryValue::Available(details) => Some(details),
        RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(_) => None,
    }
}

#[cfg(test)]
mod returned_error_cleanup_tests {
    use super::*;

    #[test]
    fn string_signature_keeps_unbounded_varchar_length_and_scalar_nominal_types() {
        let column = |raw: &str, arguments: serde_json::Value| -> Column {
            serde_json::from_value(serde_json::json!({
                "name":"catalog", "type":raw,
                "typeSignature":{"rawType":raw,"arguments":arguments}
            }))
            .unwrap()
        };
        // Independent protocol literal already protected by columns.rs;
        // neither a SHOW result nor a client parser supplies this expectation.
        let string = column(
            "varchar",
            serde_json::json!([{"kind":"LONG","value":2147483647}]),
        );
        require_column(&[string], 0, "varchar").unwrap();
        for arguments in [
            serde_json::json!([]),
            serde_json::json!([{"kind":"LONG","value":64}]),
        ] {
            assert!(require_column(&[column("varchar", arguments)], 0, "varchar").is_err());
        }
        assert!(require_column(&[column("bigint", serde_json::json!([]))], 0, "varchar").is_err());
        for raw in ["bigint", "boolean"] {
            require_column(&[column(raw, serde_json::json!([]))], 0, raw).unwrap();
            assert!(
                require_column(
                    &[column(raw, serde_json::json!([{"kind":"LONG","value":1}]))],
                    0,
                    raw
                )
                .is_err()
            );
        }
    }

    #[test]
    fn failed_phase_retains_actual_join_and_unconsumed_sql_failures() {
        let (sender, done) = mpsc::sync_channel::<Result<Vec<i64>>>(1);
        let actor = JoinedClientThread::unsubmitted_worker(thread::spawn(move || -> Result<()> {
            publish_result(
                &sender,
                Err(anyhow::Error::from(StatementFailure::Transport(
                    "pending SQL failure".into(),
                ))),
            )?;
            Err(anyhow::anyhow!("actual worker cleanup failure"))
        }));
        let phase: Result<()> = Err(anyhow::anyhow!("original observation failure"));
        let error = settle_query(actor, &done, phase).unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains("original observation failure"));
        assert!(text.contains("actual worker cleanup failure"));
        assert!(text.contains("pending SQL failure"));
        // join completed before returning: no producer remains to hide an error.
        assert!(matches!(
            done.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn consumed_expected_query_error_is_not_reintroduced_by_settle() {
        let (sender, done) = mpsc::sync_channel::<Result<Vec<i64>>>(1);
        let actor = JoinedClientThread::unsubmitted_worker(thread::spawn(move || -> Result<()> {
            publish_result(
                &sender,
                Err(anyhow::Error::from(StatementFailure::Transport(
                    "already checked cancellation".into(),
                ))),
            )
        }));
        assert!(done.recv().unwrap().is_err());
        settle_query(actor, &done, Ok(())).unwrap();
    }
    #[test]
    fn cancellation_requires_actual_trino_user_canceled() {
        let (sender, done) = mpsc::sync_channel(1);
        let wire: TrinoError = serde_json::from_value(serde_json::json!({
            "message":"original cancellation", "errorCode":3,
            "errorName":"USER_CANCELED", "errorType":"USER_ERROR"
        }))
        .unwrap();
        sender
            .send(Err(anyhow::Error::from(StatementFailure::Trino(wire))))
            .unwrap();
        assert_cancelled_query(&done, Duration::ZERO).unwrap();
        sender
            .send(Err(anyhow::Error::from(StatementFailure::Http {
                status: 503,
                body: "USER_CANCELED code=3".into(),
            })))
            .unwrap();
        assert!(assert_cancelled_query(&done, Duration::ZERO).is_err());
    }
}
