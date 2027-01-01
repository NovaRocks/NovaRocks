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

//! Bounded query concurrency evidence. One sleeping row keeps each admitted
//! driver in a cancellation-aware query without an unbounded CPU or memory
//! allocation. Every session uses a five-second statement deadline, so timeout
//! cancellation stops both active and queued roots; single-query KILL QUERY
//! protocol conformance is covered by its dedicated scenarios.

use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use crate::actors::sql::{
    self, PendingStatement, SqlSession, StatementFailure, StatementResult, TrinoValue,
};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::process_resources::{
    ProcessResourceMonitor, ProcessResourceSampler,
};
use novarocks_cluster_harness::{
    CrossProcessConfigOverlay, CrossProcessRpcFaultProxyConfig, QueryExecutionResourceSnapshot,
    TestClusterOwner,
    rpc_fault_proxy::{ProxyDirection, ProxyMode, RpcFaultProxyControl},
};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};
#[path = "query_concurrency_controls.rs"]
mod concurrency_controls;
#[path = "query_concurrency_trino.rs"]
mod concurrency_trino;
mod file_resource_groups;
pub(super) use file_resource_groups::{
    client::await_queued as await_metered,
    configuration::{shared_inputs as quota_inputs, template as quota_template},
};
mod node_execution;
mod resource_group_memory;
mod resource_group_quotas;
pub(super) mod statement_work;
mod subscription_liveness;
mod success_before_release;
use concurrency_controls::{JoinedThread, created_for};
use concurrency_trino::TierClient;
use node_execution::{Stream, spec};
use tokio::runtime::{Builder as TokioRuntimeBuilder, Runtime as TokioRuntime};
use tokio::sync::Barrier;
use tokio::task::JoinHandle;

const REQUIRED_BACKENDS: usize = 3;
const TIERS: [usize; 3] = [16, 64, 256];
const CONCURRENCY_LIMIT: usize = 3;
const WAITING_LIMIT: usize = 512;
const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);
// The role can start a small bounded worker wave as its network fan-in grows.
// Keep a platform-safe absolute allowance while asserting that the 256-root
// tier does not grow proportionally to client roots.
const FIXED_RUNTIME_THREAD_ALLOWANCE: u64 = 12;
const IO_TIMEOUT_CAP: Duration = Duration::from_secs(10);
const QUERY_TIMEOUT_SECONDS: u64 = 5;
// Expire waiters well before the end of the holders' window. Equal relative
// deadlines can admit a waiter with less than one wire millisecond left,
// making an RPC failure the legitimate first cause instead of its deadline.
const QUEUED_TIMEOUT_SECONDS: u64 = QUERY_TIMEOUT_SECONDS / 2;
const TERMINAL_TIMEOUT_SECONDS: u64 = 1;
const REMOTE_CLEANUP_TIMEOUT_MS: u64 = 500;
/// A worker accepts no shorter wait for its coordinator.
const MIN_CLIENT_TIMEOUT_MS: u64 = 5_000;

/// How long a worker waits here before it gives an execution up.
const fn client_timeout_ms(cleanup_timeout_ms: u64) -> u64 {
    let after_cleanup = cleanup_timeout_ms + 2_000;
    if after_cleanup > MIN_CLIENT_TIMEOUT_MS {
        after_cleanup
    } else {
        MIN_CLIENT_TIMEOUT_MS
    }
}
// One bounded async runtime drives every client through its first GET and
// continuation pages while preserving the original sixteen-worker bound.
const CLIENT_RUNTIME_THREADS: usize = 16;
// `sleep` evaluates in the BE after the one-row source is distributed. It is
// deliberately a one-row source so each of the three admitted drivers uses
// bounded memory while queued roots demonstrate the actual governance limit.
const HELD_QUERY: &str = "SELECT sleep(10) FROM TABLE(sequence(1, 1))";

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(QueryConcurrency),
        Box::new(WarehouseAdmission),
        Box::new(file_resource_groups::FileResourceGroups),
        Box::new(resource_group_memory::ResourceGroupMemory::default()),
        Box::new(resource_group_quotas::ResourceGroupQuotas::default()),
        Box::new(GroupAdmission::Single),
        Box::new(GroupAdmission::Many),
        Box::new(TerminalReleasesSlot::default()),
        Box::new(RemoteCleanupRetires::default()),
        Box::new(LateNodeExecutionAbandonment::default()),
        Box::new(subscription_liveness::SubscriptionLiveness::default()),
        Box::new(success_before_release::SuccessBeforeReleaseAck::default()),
    ]
}

struct QueryConcurrency;

/// A compact, functional companion to the 16/64/256 fan-in measurement.
///
/// It uses the same public Trino and 1FE+3BE path, but stops once the
/// warehouse queue has been observed. This makes the single warehouse permit
/// an independently runnable product acceptance case rather than an inferred
/// property of the larger thread-growth experiment.
struct WarehouseAdmission;

impl Scenario for WarehouseAdmission {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.admission")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }

    fn name(&self) -> &'static str {
        "query-concurrency/warehouse-admission"
    }

    fn launch_config(&self, scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        QueryConcurrency.launch_config(scenario_root)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let monitor = ProcessResourceMonitor::start_with_identities(
            context.process_resource_identities()?,
            context.name(),
            SAMPLE_INTERVAL,
        )?;
        let result = run_tier(context, &monitor, CONCURRENCY_LIMIT + 1, true);
        let resource_path = context.scenario_root().join("process-resources.json");
        let _resources = monitor.finish(&resource_path)?;
        result?;
        context.action(format!(
            "observed one warehouse queue behind {CONCURRENCY_LIMIT} admitted queries in 1FE+3BE"
        ));
        Ok(())
    }
}

/// A query's terminal result must wake the next logical query even when the
/// first query's Worker has not yet received its stop request.
#[derive(Default)]
struct TerminalReleasesSlot {
    intent: SqlIntentOwner,
}

const LOCAL_COMMAND: &str = "SHOW CREATE TABLE system.runtime.queries";

impl Scenario for TerminalReleasesSlot {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.admission",
            secondary: &["query.cancel", "trino.protocol"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the remote dispatch fault and the independent FE command hold",
            ))
            .with_observation(ScenarioObservation::DuringExecution(
                "Observe the sole permit, terminal replay, successor rows and original FE work exit",
            ));
        statement_work::declare(&mut declaration);
        node_execution::declare(declaration)
    }

    fn name(&self) -> &'static str {
        "query-concurrency/terminal-releases-slot"
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = fault_launch_config(1, REMOTE_CLEANUP_TIMEOUT_MS);
        statement_work::configure(&mut launch);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let statement = StatementSpec {
            sql: HELD_QUERY.into(),
            faults: vec![],
            observations: (0..REQUIRED_BACKENDS)
                .map(|index| {
                    (
                        index,
                        novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                        Some(1),
                    )
                })
                .collect(),
        };
        let local = StatementSpec {
            sql: LOCAL_COMMAND.into(),
            faults: vec![],
            observations: vec![],
        };
        Ok(Some(self.intent.freeze_subscription_with_holds(
            vec![statement, local, spec(HELD_QUERY)],
            &[(1, novarocks_dev_controls::HOLD_FE_COMMAND)],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline_resources = query_resources(context)?;
        let creates = task_create_counts(context)?;
        let selected = self.intent.take(0)?;
        let started = Instant::now();
        let (first, observation) = start_timed_hold(context, &selected)?;
        let target = await_partition_point(context, &creates, &selected)?.index;
        let process_id = context.process_ids().backends[target];
        let proxy = native_proxy(context, target)?;
        await_proxy_connection(context, &proxy, target)?;
        pause(&proxy);
        let restore = Restore(proxy.clone());
        await_resource_activity(context, &baseline_resources)?;
        context.action(format!(
            "paused an admitted q1 on BE[{target}] while retaining process identity {process_id}"
        ));

        let second = start_follow_up_query(context)?;
        let _restore = restore;
        await_coordinator_state(context, "observe q2 waiting behind q1", |state| {
            state.workload.active.statement == 2
                && state.workload.governance.admitted_queries == 1
                && state.workload.governance.queued_queries > 0
        })?;
        context.action("observed q2 in the sole warehouse admission queue");

        assert_trino_timeout(first.finish(context)?, "q1")?;
        ensure!(
            started.elapsed() < statement_work::TERMINATION,
            "failure waited for a counter window while the original BE remained isolated"
        );
        let state =
            await_coordinator_state(context, "observe q1 terminal releases its slot", |state| {
                state.workload.governance.admitted_queries == 1
                    && state.workload.governance.queued_queries == 0
            })?;
        ensure!(
            query_resources(context)? != baseline_resources,
            "q1 Worker resources disappeared before q2 could use q1's terminal release: {}",
            state.diagnostic()
        );
        context.action(
            "received q1 terminal and observed q2 hold the released permit while q1 BE work remained live",
        );

        assert_follow_up(&second.finish(context)??)?;
        ensure!(
            query_resources(context)? != baseline_resources,
            "q1 physical work ended before the scenario could prove the terminal/physical overlap"
        );

        resume(&proxy);
        await_resource_convergence(context, &baseline_resources)?;
        ensure!(
            context.process_ids().backends[target] == process_id,
            "BE[{target}] was replaced while terminal-release scenario only partitioned it"
        );
        context.action(
            "q2 completed before q1's delayed Worker cleanup; restoring RPC transport then converged real resources",
        );
        drain_timed_hold(context, &observation)?;
        self.remote_cancel(context, &baseline_resources)?;
        self.local_command(context)
    }
}

impl TerminalReleasesSlot {
    fn remote_cancel(
        &self,
        context: &mut ScenarioContext,
        baseline: &QueryExecutionResourceSnapshot,
    ) -> Result<()> {
        let selected = self.intent.take(2)?;
        let before = task_create_counts(context)?;
        statement_work::with_selected(
            context,
            "remote-cancel",
            &selected,
            |context, actor, query, _| {
                let target = await_fresh_task_create(context, &before, &selected, Some(1))?;
                let proxy = native_proxy(context, target)?;
                await_proxy_connection(context, &proxy, target)?;
                pause(&proxy);
                let _restore = Restore(proxy.clone());
                await_resource_activity(context, baseline)?;
                let started = Instant::now();
                let terminal = statement_work::cancel(context, actor, query, None)?;
                let stats = terminal.json()?;
                ensure!(
                    started.elapsed() < statement_work::TERMINATION
                        && stats["stats"].get("physicalWrittenBytes").is_none()
                        && query_resources(context)? != *baseline,
                    "remote cancellation waited for or fabricated physical counters: {stats}"
                );
                resume(&proxy);
                await_resource_convergence(context, baseline)?;
                statement_work::replay(actor, query, &terminal)
            },
        )
    }

    fn local_command(&self, context: &mut ScenarioContext) -> Result<()> {
        let selected = self.intent.take(1)?;
        let baseline = context.detached_work("command-baseline")?;
        statement_work::with_selected(
            context,
            "local-command",
            &selected,
            |context, actor, query, _| {
                let mut hold = statement_work::Hold::entered(
                    context,
                    &self.intent,
                    &selected,
                    novarocks_dev_controls::HOLD_FE_COMMAND,
                )?;
                let successor = start_follow_up_query(context)?;
                await_coordinator_state(
                    context,
                    "observe the sole slot occupied by the FE command",
                    |state| {
                        state.workload.active.statement == 2
                            && state.workload.governance.admitted_queries == 1
                            && state.workload.governance.queued_queries == 1
                    },
                )?;
                context.wait_detached_work("command-queued", &baseline, None, "statement", 0, 0)?;
                let terminal = statement_work::cancel(context, actor, query, None)?;
                context.wait_detached_work(
                    "command-detached",
                    &baseline,
                    None,
                    "statement",
                    1,
                    1,
                )?;
                assert_follow_up(&successor.finish(context)??)?;
                statement_work::require_ready(context)?;
                hold.require_pending()?;
                context.action("The queued query returned its complete row while the cancelled FE command remained held");
                hold.release(context)?;
                context.wait_detached_work("command-exit", &baseline, None, "statement", 0, 1)?;
                statement_work::replay(actor, query, &terminal)
            },
        )
    }
}

/// The Coordinator may end its local remote-observation record after the cleanup
/// deadline, but it must not fabricate a Worker stop or require endpoint
/// replacement to make that local retirement possible.
#[derive(Default)]
struct RemoteCleanupRetires {
    intent: SqlIntentOwner,
}

impl Scenario for RemoteCleanupRetires {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        node_execution::declare(ScenarioDeclaration::container(file!()))
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "original SQL and remote cleanup fault for the retiring permit",
            ))
    }

    fn name(&self) -> &'static str {
        "query-concurrency/remote-cleanup-retires"
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(fault_launch_config(1, REMOTE_CLEANUP_TIMEOUT_MS))
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_subscription_liveness(
            vec![spec(HELD_QUERY)],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline_resources = query_resources(context)?;
        let baseline_governance = coordinator_state(context)?.workload.governance;
        let creates = task_create_counts(context)?;
        let selected = self.intent.take(0)?;
        let (query, observation) = start_timed_hold(context, &selected)?;
        let stream = await_partition_point(context, &creates, &selected)?;
        let target = stream.index;
        let process_id = context.process_ids().backends[target];
        let proxy = native_proxy(context, target)?;
        await_proxy_connection(context, &proxy, target)?;
        pause(&proxy);
        let _restore = Restore(proxy.clone());
        await_resource_activity(context, &baseline_resources)?;
        assert_trino_timeout(query.finish(context)?, "partitioned query")?;

        let retired = await_coordinator_state(
            context,
            "await finite remote tracking retirement",
            |state| {
                let governance = &state.workload.governance;
                governance.admitted_queries == 0
                    && governance.remote_tracking.active
                        <= baseline_governance.remote_tracking.active
                    && governance.remote_tracking.ended_unknown
                        > baseline_governance.remote_tracking.ended_unknown
            },
        )?;
        ensure!(
            query_resources(context)? != baseline_resources,
            "remote cleanup reported tracking-ended only after BE resources had already converged: {}",
            retired.diagnostic()
        );
        ensure!(
            context.process_ids().backends[target] == process_id,
            "finite FE retirement required replacing BE[{target}]"
        );
        context.action(format!(
            "retired q1 remote observation with active_remote_tracking={} and remote_unknown_endings={} while BE[{target}] remained live",
            retired.workload.governance.remote_tracking.active,
            retired.workload.governance.remote_tracking.ended_unknown,
        ));

        stream.retired_abort(context, &selected)?;
        await_backend_revoked_for_future_admission(context, target, process_id)?;
        execute_follow_up_query(context)?;
        context.action("completed a new query after finite FE retirement without replacing the unreachable endpoint");

        resume(&proxy);
        drain_timed_hold(context, &observation)?;
        await_resource_convergence(context, &baseline_resources)
    }
}

/// A BE can accept already-issued work after the FE has become terminal. The
/// Worker must retire orphaned work after its last valid access, even when
/// the original FE cannot deliver the terminal Abort.
#[derive(Default)]
struct LateNodeExecutionAbandonment {
    intent: SqlIntentOwner,
}

impl Scenario for LateNodeExecutionAbandonment {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        node_execution::declare(ScenarioDeclaration::container(file!()))
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "original SQL and abandonment observation for the held node execution",
            ))
    }

    fn name(&self) -> &'static str {
        "query-concurrency/late-node-execution-abandonment"
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(fault_launch_config(1, REMOTE_CLEANUP_TIMEOUT_MS))
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze_subscription_liveness(
            vec![spec(HELD_QUERY)],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline_resources = query_resources(context)?;
        let baseline_governance = coordinator_state(context)?.workload.governance;
        let creates = task_create_counts(context)?;
        let selected = self.intent.take(0)?;
        let (query, observation) = start_timed_hold(context, &selected)?;
        let stream = await_partition_point(context, &creates, &selected)?;
        let target = stream.index;
        let process_id = context.process_ids().backends[target];
        let proxy = native_proxy(context, target)?;
        await_proxy_connection(context, &proxy, target)?;
        pause(&proxy);
        let _restore = Restore(proxy.clone());
        await_resource_activity(context, &baseline_resources)?;
        assert_trino_timeout(query.finish(context)?, "late-work query")?;
        await_coordinator_state(
            context,
            "await FE retirement before BE abandonment",
            |state| {
                let governance = &state.workload.governance;
                governance.admitted_queries == 0
                    && governance.remote_tracking.ended_unknown
                        > baseline_governance.remote_tracking.ended_unknown
            },
        )?;
        ensure!(
            query_resources(context)? != baseline_resources,
            "BE resources converged before the scenario observed the post-terminal unobserved interval"
        );
        context.action(
            "kept both RPC directions paused after FE terminal so no new valid access could arrive",
        );

        stream.retired_abort(context, &selected)?;
        await_resource_convergence(context, &baseline_resources)?;
        ensure!(
            context.process_ids().backends[target] == process_id,
            "BE[{target}] exited or was replaced instead of ending orphaned work by local abandonment"
        );
        context.action(
            "observed BE resource convergence while its FE RPC endpoint remained paused, after the original BE abandoned the node execution",
        );

        resume(&proxy);
        let state = coordinator_state(context)?;
        ensure!(
            state.workload.active.statement == 0 && state.workload.governance.admitted_queries == 0,
            "late RPC traffic revived a retired query: {}",
            state.diagnostic()
        );
        execute_follow_up_query(context)?;
        context.action("restored delayed RPC traffic and completed a fresh query after the original query timed out");
        drain_timed_hold(context, &observation)?;
        Ok(())
    }
}

impl Scenario for QueryConcurrency {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.admission")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }

    fn name(&self) -> &'static str {
        "query-concurrency/16-64-256-governance"
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            config_overlay: workload_overlay(CONCURRENCY_LIMIT),
            ..ScenarioLaunchConfig::default()
        })
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "{} requires 1FE+3BE",
            context.name()
        );
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        ensure!(
            sql::single_integer(&control.execute("SELECT 1")?)? == 1,
            "invalid control query"
        );
        let monitor = ProcessResourceMonitor::start_with_identities(
            context.process_resource_identities()?,
            context.name(),
            SAMPLE_INTERVAL,
        )?;
        let execution = (|| {
            let mut windows = Vec::with_capacity(TIERS.len());
            for tier in TIERS {
                windows.push(run_tier(context, &monitor, tier, false)?);
                ensure!(
                    sql::single_integer(&control.execute("SELECT 1")?)? == 1,
                    "control query did not return 1 after tier {tier}"
                );
            }
            Ok::<_, anyhow::Error>(windows)
        })();
        let resource_path = context.scenario_root().join("process-resources.json");
        let resources = monitor.finish(&resource_path)?;
        let windows = execution?;
        assert_thread_growth(&resources, &windows)?;
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
struct CoordinatorState {
    schema_version: u8,
    workload: CoordinatorWorkload,
}

#[derive(Debug, Deserialize)]
struct CoordinatorWorkload {
    active: ActiveWorkloads,
    governance: Governance,
}

#[derive(Debug, Deserialize)]
struct ActiveWorkloads {
    statement: usize,
    background: usize,
}

#[derive(Debug, Deserialize)]
struct RemoteTracking {
    active: usize,
    settled_with_evidence: u64,
    ended_unknown: u64,
}

#[derive(Debug, Deserialize)]
struct Governance {
    admitted_queries: usize,
    active_executions: usize,
    pending_terminal_deliveries: usize,
    remote_tracking: RemoteTracking,
    queued_queries: usize,
    peak_queued_queries: usize,
    result_window_positions: [usize; 4],
    result_bytes: [u64; 5],
    peak_result_bytes: [u64; 5],
}

impl CoordinatorState {
    fn diagnostic(&self) -> String {
        let workload = &self.workload;
        let governance = &workload.governance;
        format!(
            "active_statement={} active_background={} admitted={} pending_terminal={} executions={} remote_active={} evidence_endings={} remote_unknown_endings={} waiting={} result_window_positions={:?}",
            workload.active.statement,
            workload.active.background,
            governance.admitted_queries,
            governance.pending_terminal_deliveries,
            governance.active_executions,
            governance.remote_tracking.active,
            governance.remote_tracking.settled_with_evidence,
            governance.remote_tracking.ended_unknown,
            governance.queued_queries,
            governance.result_window_positions,
        )
    }
}

struct TierWindow {
    tier: usize,
    start_millis: u128,
    end_millis: u128,
}

fn run_tier(
    context: &mut ScenarioContext,
    monitor: &ProcessResourceMonitor,
    tier: usize,
    verify_zero_timeout: bool,
) -> Result<TierWindow> {
    let timeout = bounded_io_timeout(context, "connect held query clients")?;
    let runtime = bounded_client_runtime()?;
    let mut clients = runtime.block_on(prepare_tier_clients(
        context.sql_user(),
        context.trino_port(),
        timeout,
        context.deadline(),
        context.scenario_root().join(format!("tier-{tier}-http")),
        tier,
    ))?;
    let waiting = clients.split_off(CONCURRENCY_LIMIT);
    let start_millis = monitor.elapsed_millis();
    let mut readers = runtime.block_on(start_held_query_readers(clients));
    // Establish the owners before starting the entire queued wave. Join all
    // readers below even if either admission observation fails.
    let admission = (|| -> Result<()> {
        await_governance(context, CONCURRENCY_LIMIT, &readers)?;
        readers.extend(runtime.block_on(start_held_query_readers(waiting)));
        let observed = await_governance(context, tier, &readers)?;
        assert_bounds(&observed, tier)?;
        context.action(format!(
            "tier {tier} reached exact statement admission with execution={} waiting={} peak_waiting={} result_window_positions={:?}",
            observed.active_executions, observed.queued_queries, observed.peak_queued_queries, observed.result_window_positions
        ));
        if verify_zero_timeout {
            verify_zero_timeout_with_occupied_permits(context, &runtime, &readers, tier)?;
        }
        Ok(())
    })();
    let outcomes = runtime.block_on(read_timeout_outcomes(readers));
    let mut terminal_failures = Vec::new();
    for (index, outcome) in outcomes.iter().enumerate() {
        if let Err(error) = outcome {
            terminal_failures.push(format!(
                "client {index} did not observe a typed deadline terminal: {error:#}"
            ));
        }
    }
    if let Err(error) = admission {
        terminal_failures.push(format!("exact admission failed: {error:#}"));
    }

    if !terminal_failures.is_empty() {
        let state = coordinator_state(context)
            .map(|state| state.diagnostic())
            .unwrap_or_else(|error| format!("unavailable: {error:#}"));
        bail!(
            "tier {tier} did not deliver deadline terminals: {}; FE workload state: {state}",
            terminal_failures.join("; ")
        );
    }
    context.action(format!(
        "tier {tier} deadline terminals received: {}",
        outcomes.len()
    ));
    // The raw readers run continuously while these roots are live. Once all
    // of them have observed the expected deadline terminal, governance still
    // owns the separate responsibility/queue/byte convergence assertion.
    await_convergence(context)?;
    Ok(TierWindow {
        tier,
        start_millis,
        end_millis: monitor.elapsed_millis(),
    })
}

fn verify_zero_timeout_with_occupied_permits(
    context: &mut ScenarioContext,
    runtime: &TokioRuntime,
    readers: &[TierReader],
    tier: usize,
) -> Result<()> {
    let queue_occupied = |state: &CoordinatorState| {
        state.workload.active.statement == tier
            && state.workload.governance.admitted_queries == CONCURRENCY_LIMIT
            && state.workload.governance.queued_queries == tier - CONCURRENCY_LIMIT
    };
    let reader_exited = || readers.iter().any(|reader| reader.is_finished());
    let await_queue = |context: &mut ScenarioContext, operation| {
        await_coordinator_state(context, operation, |state| {
            queue_occupied(state) || reader_exited()
        })
    };
    let before = await_queue(context, "observe the occupied warehouse query queue")?;
    ensure!(
        queue_occupied(&before) && !reader_exited(),
        "the original queries did not hold the warehouse queue before the zero-timeout probe: {}",
        before.diagnostic()
    );

    let timeout = bounded_io_timeout(context, "submit the explicit zero-timeout query")?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(timeout)
        .build()?;
    let mut actor = TierClient::new(
        client,
        context.trino_port(),
        context.sql_user().to_owned(),
        timeout,
        context.deadline(),
        context.scenario_root().join("queued-zero-timeout-http"),
    )?;
    let result = runtime.block_on(async {
        let result = actor.run_timeout("SELECT 1", 0).await;
        settle_tier_actor(&mut actor, result).await
    });
    super::paimon::scan_statement_actor::combine(result, actor.persist())?;

    let after = await_queue(
        context,
        "observe zero-timeout exit while permits remain occupied",
    )?;
    ensure!(
        queue_occupied(&after) && !reader_exited(),
        "the original queries did not hold the warehouse queue through the zero-timeout terminal: {}",
        after.diagnostic()
    );
    context.action(format!(
        "explicit HTTP 0s returned EXCEEDED_TIME_LIMIT with all permits occupied (before: {}; after: {})",
        before.diagnostic(),
        after.diagnostic()
    ));
    Ok(())
}

fn bounded_client_runtime() -> Result<TokioRuntime> {
    TokioRuntimeBuilder::new_multi_thread()
        .worker_threads(CLIENT_RUNTIME_THREADS)
        .enable_io()
        .enable_time()
        .build()
        .context("build bounded async concurrency client runtime")
}

type TierReader = JoinHandle<(TierClient, Result<()>)>;

async fn prepare_tier_clients(
    user: &str,
    port: u16,
    timeout: Duration,
    deadline: Instant,
    root: std::path::PathBuf,
    tier: usize,
) -> Result<Vec<(TierClient, u64)>> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(timeout)
        .build()?;
    let mut clients = Vec::with_capacity(tier);
    // Per-client SET receipts are preparation. Complete them before the
    // workload barrier so they do not add concurrent control roots to this
    // fixture's exact query-root tier.
    for index in 0..tier {
        let mut actor = TierClient::new(
            client.clone(),
            port,
            user.to_owned(),
            timeout,
            deadline,
            root.join(format!("{index:03}")),
        )?;
        let seconds = if index < CONCURRENCY_LIMIT {
            QUERY_TIMEOUT_SECONDS
        } else {
            QUEUED_TIMEOUT_SECONDS
        };
        let result = actor.prepare(seconds).await;
        let result = settle_tier_actor(&mut actor, result).await;
        super::paimon::scan_statement_actor::combine(result, actor.persist())?;
        clients.push((actor, seconds));
    }
    Ok(clients)
}

async fn start_held_query_readers(clients: Vec<(TierClient, u64)>) -> Vec<TierReader> {
    let gate = Arc::new(Barrier::new(clients.len() + 1));
    let reads = clients
        .into_iter()
        .map(|(mut actor, seconds)| {
            let gate = Arc::clone(&gate);
            tokio::spawn(async move {
                gate.wait().await;
                let result = actor.run_timeout(HELD_QUERY, seconds).await;
                let result = settle_tier_actor(&mut actor, result).await;
                (actor, result)
            })
        })
        .collect();
    gate.wait().await;
    reads
}

async fn settle_tier_actor(actor: &mut TierClient, primary: Result<()>) -> Result<()> {
    if primary.is_ok() {
        return Ok(());
    }
    let cancelled = actor.cancel().await;
    super::paimon::scan_statement_actor::combine(
        primary,
        super::paimon::scan_statement_actor::combine(cancelled, actor.persist()),
    )
}

async fn read_timeout_outcomes(reads: Vec<TierReader>) -> Vec<Result<()>> {
    let mut outcomes = Vec::with_capacity(reads.len());
    for read in reads {
        outcomes.push(match read.await {
            Ok((actor, result)) => {
                super::paimon::scan_statement_actor::combine(result, actor.persist())
            }
            Err(error) => {
                Err(anyhow::Error::new(error).context("concurrent Trino reader did not join"))
            }
        });
    }
    outcomes
}

fn coordinator_state(context: &mut ScenarioContext) -> Result<CoordinatorState> {
    let timeout = bounded_io_timeout(context, "read Coordinator workload state")?;
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/cluster", timeout)?;
    ensure!(
        response.status == 200,
        "Coordinator workload state returned HTTP {}",
        response.status
    );
    let state: CoordinatorState = serde_json::from_str(&response.body)?;
    ensure!(
        state.schema_version == 8,
        "unexpected cluster management schema {}",
        state.schema_version
    );
    Ok(state)
}

fn await_governance(
    context: &mut ScenarioContext,
    tier: usize,
    readers: &[TierReader],
) -> Result<Governance> {
    let mut peak_active = 0;
    let mut peak_running = 0;
    loop {
        let state = coordinator_state(context).with_context(|| {
            format!(
                "observe admission of {tier} statements (peak_active={peak_active}, peak_running={peak_running}, finished_readers={})",
                readers.iter().filter(|reader| reader.is_finished()).count()
            )
        })?;
        peak_active = peak_active.max(state.workload.active.statement);
        peak_running = peak_running.max(state.workload.governance.active_executions);
        if state.workload.active.statement == tier
            && state.workload.governance.admitted_queries == CONCURRENCY_LIMIT
            && state.workload.governance.active_executions == CONCURRENCY_LIMIT
            && state.workload.governance.queued_queries == tier - CONCURRENCY_LIMIT
        {
            return Ok(state.workload.governance);
        }
        let finished_readers = readers.iter().filter(|reader| reader.is_finished()).count();
        ensure!(
            finished_readers == 0,
            "tier {tier} reached a client terminal before exact statement admission: finished_readers={finished_readers}, peak_active={peak_active}, peak_running={peak_running}, FE workload state: {}",
            state.diagnostic()
        );
        thread::sleep(
            context
                .remaining("observe exact governed query roots")?
                .min(Duration::from_millis(25)),
        );
    }
}

fn assert_bounds(snapshot: &Governance, tier: usize) -> Result<()> {
    ensure!(
        snapshot.admitted_queries <= CONCURRENCY_LIMIT,
        "tier {tier} exceeded warehouse concurrency limit: {}",
        snapshot.admitted_queries
    );
    ensure!(
        snapshot.queued_queries <= WAITING_LIMIT && snapshot.peak_queued_queries <= WAITING_LIMIT,
        "tier {tier} exceeded resource group queue limit"
    );
    ensure!(
        snapshot.peak_queued_queries > 0,
        "tier {tier} created no governed wait"
    );
    ensure!(
        snapshot
            .result_bytes
            .iter()
            .zip(snapshot.peak_result_bytes)
            .all(|(held, peak)| *held <= peak),
        "tier {tier} observed more retained bytes than its peak"
    );
    Ok(())
}

fn await_convergence(context: &mut ScenarioContext) -> Result<()> {
    loop {
        let state = coordinator_state(context)?;
        if state.workload.active.statement == 0
            && state.workload.governance.active_executions == 0
            && state.workload.governance.pending_terminal_deliveries == 0
            && state.workload.governance.queued_queries == 0
            && state.workload.governance.remote_tracking.active == 0
            && state.workload.governance.result_window_positions == [0; 4]
            && state.workload.governance.admitted_queries == 0
        {
            return Ok(());
        }
        let remaining = match context.remaining("await workload convergence after cancellation") {
            Ok(remaining) => remaining,
            Err(error) => {
                context.action(format!(
                    "cancellation convergence timed out with Coordinator workload state: {:?}",
                    state.workload
                ));
                return Err(error).context("await workload convergence after cancellation");
            }
        };
        thread::sleep(remaining.min(Duration::from_millis(25)));
    }
}

fn assert_thread_growth(resources: &ProcessResourceSampler, windows: &[TierWindow]) -> Result<()> {
    let first = windows.first().context("missing 16-query sample window")?;
    let mut roles = resources
        .samples()
        .iter()
        .map(|sample| sample.role.as_str())
        .collect::<Vec<_>>();
    roles.sort_unstable();
    roles.dedup();
    ensure!(
        !roles.is_empty(),
        "process resource monitor recorded no process identities"
    );
    for role in roles {
        let baseline = peak_threads(resources, role, first)?;
        for window in windows.iter().skip(1) {
            ensure!(
                peak_threads(resources, role, window)? <= baseline + FIXED_RUNTIME_THREAD_ALLOWANCE,
                "{role} thread peak grew beyond bound at tier {}",
                window.tier
            );
        }
    }
    Ok(())
}

fn peak_threads(
    resources: &ProcessResourceSampler,
    role: &str,
    window: &TierWindow,
) -> Result<u64> {
    resources
        .samples()
        .iter()
        .filter(|sample| {
            sample.role == role
                && sample.elapsed_millis >= window.start_millis
                && sample.elapsed_millis <= window.end_millis
        })
        .filter_map(|sample| sample.threads)
        .max()
        .context("missing process thread sample")
}

fn bounded_io_timeout(context: &ScenarioContext, operation: &str) -> Result<Duration> {
    Ok(context.remaining(operation)?.min(IO_TIMEOUT_CAP))
}

fn workload_overlay(concurrency_limit: usize) -> CrossProcessConfigOverlay {
    group_overlay(concurrency_limit, WAITING_LIMIT)
}
fn group_overlay(concurrency_limit: usize, queue_limit: usize) -> CrossProcessConfigOverlay {
    let mut overlay = CrossProcessConfigOverlay::default();
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "query.max-concurrent-queries",
        concurrency_limit.to_string(),
    );
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "query.max-queued-queries",
        queue_limit.to_string(),
    );
    // One cooperative driver per BE keeps the production 1FE+3BE boundary
    // while isolating queue and credit behavior from host CPU saturation.
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "task.max-worker-threads",
        "1",
    );
    overlay
}

fn fault_launch_config(concurrency_limit: usize, cleanup_timeout_ms: u64) -> ScenarioLaunchConfig {
    let mut overlay = workload_overlay(concurrency_limit);
    // Short test windows preserve max(E, C) + R < A < H. The extra second
    // between the longest request budget and A lets us sample retirement
    // before BE abandonment, even if no driver remains on the client.
    for (key, value) in [
        (
            "novarocks.runtime.task-operation-create-wait-cap-ms",
            "1000",
        ),
        ("novarocks.runtime.task-operation-update-wait-cap-ms", "500"),
    ] {
        overlay.set(RoleTarget::Fe, RoleFile::Sidecar, key, value);
    }
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "task.client.timeout",
        format!("{}ms", client_timeout_ms(cleanup_timeout_ms)),
    );
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "task.info.max-age",
        "20s",
    );
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "query.remote-task.max-error-duration",
        format!("{cleanup_timeout_ms}ms"),
    );
    ScenarioLaunchConfig {
        config_overlay: overlay,
        fault_proxies: CrossProcessRpcFaultProxyConfig {
            backend_retained_byte_limits: BTreeMap::from([
                (0, 64 * 1024),
                (1, 64 * 1024),
                (2, 64 * 1024),
            ]),
        },
        ..ScenarioLaunchConfig::default()
    }
}

fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let actual = context.handle().be_count();
    ensure!(
        actual == REQUIRED_BACKENDS,
        "{} requires 1FE+{REQUIRED_BACKENDS}BE, but runner launched 1FE+{actual}BE",
        context.name()
    );
    context.action("verified 1FE+3BE topology");
    Ok(())
}

fn query_resources(context: &mut ScenarioContext) -> Result<QueryExecutionResourceSnapshot> {
    context
        .handle()
        .query_execution_resource_snapshot()?
        .context("cross-process harness did not expose the query-resource oracle")
}

fn await_resource_activity(
    context: &mut ScenarioContext,
    baseline: &QueryExecutionResourceSnapshot,
) -> Result<()> {
    loop {
        if query_resources(context)? != *baseline {
            return Ok(());
        }
        thread::sleep(
            context
                .remaining("observe live Worker resources")?
                .min(Duration::from_millis(25)),
        );
    }
}

fn await_resource_convergence(
    context: &mut ScenarioContext,
    baseline: &QueryExecutionResourceSnapshot,
) -> Result<()> {
    let deadline = context.deadline();
    context
        .handle()
        .await_query_execution_resource_convergence(baseline, deadline)
        .context("await real Worker resource convergence")?;
    context.action("observed real Worker resource convergence");
    Ok(())
}

fn task_create_counts(context: &mut ScenarioContext) -> Result<Vec<usize>> {
    (0..context.handle().be_count())
        .map(|index| {
            context
                .handle()
                .be_log_count(index, novarocks_observation_markers::TASK_CREATE_APPLIED)
        })
        .collect()
}

fn await_fresh_task_create(
    context: &mut ScenarioContext,
    before: &[usize],
    selected: &SelectedStatement,
    attempt: Option<u64>,
) -> Result<usize> {
    loop {
        for (index, count) in before.iter().copied().enumerate() {
            let Some(binding) = context.handle().selected_execution_observation_binding(
                index,
                novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                &selected.token,
                attempt,
            )?
            else {
                continue;
            };
            let log = context.handle().be_log_contents(index)?;
            let mut total = 0;
            let mut exact = false;
            for line in log.lines() {
                if line.contains(novarocks_observation_markers::TASK_CREATE_APPLIED) {
                    total += 1;
                    if total > count && created_for(line, &binding)? {
                        exact = true;
                    }
                }
            }
            if exact {
                return Ok(index);
            }
        }
        thread::sleep(
            context
                .remaining("observe q1 exact admitted TaskCreate")?
                .min(Duration::from_millis(25)),
        );
    }
}

fn await_partition_point(
    context: &mut ScenarioContext,
    before: &[usize],
    selected: &SelectedStatement,
) -> Result<Stream> {
    let target = await_fresh_task_create(context, before, selected, Some(1))?;
    let stream = Stream::selected(context, target, selected)?;
    await_exchange_open(
        context,
        &stream,
        Duration::from_secs(TERMINAL_TIMEOUT_SECONDS),
    )?;
    Ok(stream)
}

fn await_exchange_open(
    context: &mut ScenarioContext,
    stream: &Stream,
    budget: Duration,
) -> Result<()> {
    // A caught-up subscription can precede the opening UpdateTask reply.
    // Pausing that reply would test the shorter RPC timeout instead.
    let started = Instant::now();
    loop {
        let log = context.handle().fe_log_contents()?;
        if log
            .lines()
            .any(|line| stream.matches(line, novarocks_observation_markers::TASK_EXCHANGE_OPEN_ACK))
        {
            context.action(format!(
                "observed the exchange opening reply before pausing BE[{}] for {}",
                stream.index, stream.execution
            ));
            return Ok(());
        }
        ensure!(
            started.elapsed() < budget,
            "no exchange opening receipt before the original SQL deadline: {stream:?}"
        );
        node_execution::wait(context, "observe original exchange opening reply")?;
    }
}

fn native_proxy(context: &mut ScenarioContext, target: usize) -> Result<RpcFaultProxyControl> {
    context
        .handle()
        .rpc_fault_proxy(target)
        .with_context(|| format!("obtain fault proxy for BE[{target}]"))
}

fn await_proxy_connection(
    context: &ScenarioContext,
    proxy: &RpcFaultProxyControl,
    target: usize,
) -> Result<()> {
    loop {
        if proxy.active_connections() > 0 {
            return Ok(());
        }
        thread::sleep(
            context
                .remaining(&format!(
                    "observe RPC connection through BE[{target}] proxy"
                ))?
                .min(Duration::from_millis(25)),
        );
    }
}

fn pause(proxy: &RpcFaultProxyControl) {
    proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Paused);
    proxy.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Paused);
}

fn resume(proxy: &RpcFaultProxyControl) {
    proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
    proxy.set_mode(ProxyDirection::UpstreamToClient, ProxyMode::Forward);
}

struct Restore(RpcFaultProxyControl);
impl Drop for Restore {
    fn drop(&mut self) {
        resume(&self.0);
    }
}

fn start_timed_hold(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
) -> Result<(
    PendingConcurrencyQuery,
    novarocks_cluster_harness::QueryLifecycleStatementObservation,
)> {
    let deadline = context.deadline();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let completion = session.execute(format!(
        "SET SESSION query_max_run_time = '{TERMINAL_TIMEOUT_SECONDS}s'"
    ))?;
    ensure!(
        completion.update_type.as_deref() == Some("SET SESSION")
            && completion.update_count.is_none()
            && completion.columns.is_empty()
            && completion.rows.is_empty()
            && session
                .session()
                .properties
                .get("query_max_run_time")
                .is_some_and(|value| value == &format!("{TERMINAL_TIMEOUT_SECONDS}s"),),
        "timed hold omitted its exact query_max_run_time SessionEffect"
    );
    let pending = session.submit(HELD_QUERY)?;
    let (pending, observation) = selected.arm_pending(context, pending, HELD_QUERY)?;
    Ok((
        PendingConcurrencyQuery::start(session, pending, deadline)?,
        observation,
    ))
}

fn drain_timed_hold(
    context: &mut ScenarioContext,
    observation: &novarocks_cluster_harness::QueryLifecycleStatementObservation,
) -> Result<()> {
    let deadline = context.deadline();
    context
        .handle()
        .drain_query_lifecycle_statement_binding(observation, deadline)
}

type QueryResponse = std::result::Result<StatementResult, StatementFailure>;

struct PendingConcurrencyQuery {
    thread: Option<JoinedThread<Result<()>>>,
    done: mpsc::Receiver<QueryResponse>,
    cancel: novarocks_test_trino_client::CancelHandle,
    deadline: Instant,
}

impl PendingConcurrencyQuery {
    fn start(
        mut session: SqlSession,
        pending: PendingStatement,
        deadline: Instant,
    ) -> Result<Self> {
        use super::paimon::scan_statement_actor::combine;

        let cancel = pending.cancel_handle();
        let (done_tx, done) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("query-concurrency-trino".to_owned())
            .spawn(move || -> Result<()> {
                match done_tx.send(session.run_pending(pending)) {
                    Ok(()) => Ok(()),
                    Err(mpsc::SendError(Err(error))) => Err(error.into()),
                    Err(mpsc::SendError(Ok(_))) => bail!("Trino result receiver closed"),
                }
            });
        match worker {
            Ok(worker) => Ok(Self {
                thread: Some(JoinedThread::new(worker)),
                done,
                cancel,
                deadline,
            }),
            Err(error) => combine(
                Err(error.into()),
                cancel.delete(deadline).map_err(Into::into),
            ),
        }
    }

    fn finish(mut self, context: &ScenarioContext) -> Result<QueryResponse> {
        use super::paimon::scan_statement_actor::combine;

        let received = self
            .done
            .recv_timeout(context.remaining("await original Trino query")?)
            .context("original Trino query did not return a result");
        let cancelled = if !matches!(&received, Ok(Ok(_) | Err(StatementFailure::Trino(_)))) {
            self.cancel
                .delete(self.deadline)
                .map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        combine(received, combine(cancelled, self.join()))
    }

    fn join(&mut self) -> Result<()> {
        self.thread
            .take()
            .expect("Trino query thread exists")
            .join()
            .map_err(|_| anyhow::anyhow!("Trino query actor panicked"))?
    }
}

impl Drop for PendingConcurrencyQuery {
    fn drop(&mut self) {
        if self.thread.is_some() {
            if let Err(error) = self.cancel.delete(self.deadline) {
                eprintln!("Cancel original concurrency query failed: {error}");
            }
            if let Err(error) = self.join() {
                eprintln!("Join original concurrency query failed: {error:#}");
            }
        }
    }
}

const FOLLOW_UP_QUERY: &str = "SELECT sleep(1) FROM TABLE(sequence(1, 1))";

fn start_follow_up_query(context: &ScenarioContext) -> Result<PendingConcurrencyQuery> {
    let deadline = context.deadline();
    let session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(FOLLOW_UP_QUERY)?;
    PendingConcurrencyQuery::start(session, pending, deadline)
}

fn execute_follow_up_query(context: &ScenarioContext) -> Result<()> {
    assert_follow_up(&start_follow_up_query(context)?.finish(context)??)
}

fn assert_follow_up(result: &StatementResult) -> Result<()> {
    ensure!(
        result.is_result_set()
            && result.columns.len() == 1
            && result.columns[0].type_signature.raw_type == "boolean"
            && result.columns[0].type_signature.arguments.is_empty()
            && result.rows == [vec![TrinoValue::Boolean(true)]],
        "follow-up query returned unexpected typed result: {result:?}"
    );
    Ok(())
}

fn assert_trino_timeout(response: QueryResponse, query: &str) -> Result<()> {
    match response {
        Err(StatementFailure::Trino(error))
            if error.error_code == 131075
                && error.error_name == "EXCEEDED_TIME_LIMIT"
                && error.error_type == "INSUFFICIENT_RESOURCES" =>
        {
            Ok(())
        }
        Err(error) => Err(anyhow::Error::new(error).context(format!(
            "{query} returned an unexpected terminal instead of timeout"
        ))),
        Ok(result) => bail!("{query} completed instead of timing out: {result:?}"),
    }
}

fn await_coordinator_state(
    context: &mut ScenarioContext,
    operation: &str,
    mut predicate: impl FnMut(&CoordinatorState) -> bool,
) -> Result<CoordinatorState> {
    loop {
        let state = coordinator_state(context)?;
        if predicate(&state) {
            return Ok(state);
        }
        thread::sleep(context.remaining(operation)?.min(Duration::from_millis(25)));
    }
}

fn await_backend_revoked_for_future_admission(
    context: &mut ScenarioContext,
    target: usize,
    expected_process_id: u32,
) -> Result<()> {
    let advertised_port = context.handle().rpc_be_endpoint(target)?.port();
    loop {
        ensure!(
            context.process_ids().backends[target] == expected_process_id,
            "BE[{target}] process identity changed while its endpoint was permanently unreachable"
        );
        let eligible = context
            .handle()
            .coordinator_worker_topology()?
            .iter()
            .any(|row| row.grpc_port == Some(advertised_port) && row.is_eligible_live());
        if !eligible {
            return Ok(());
        }
        thread::sleep(
            context
                .remaining(&format!(
                    "observe BE[{target}] revoked for future admission"
                ))?
                .min(Duration::from_millis(25)),
        );
    }
}

enum GroupAdmission {
    Single,
    Many,
}
const OPEN_QUERIES: usize = 257;

impl Scenario for GroupAdmission {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.admission")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!()).with_workers(REQUIRED_BACKENDS)
    }
    fn name(&self) -> &'static str {
        match self {
            Self::Single => "query-concurrency/full-queue-management",
            Self::Many => "query-concurrency/257-admitted-statements",
        }
    }
    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut overlay = match self {
            Self::Single => group_overlay(1, 1),
            Self::Many => group_overlay(OPEN_QUERIES, 1),
        };
        if matches!(self, Self::Single) {
            overlay.set(
                RoleTarget::Fe,
                RoleFile::Config,
                "query.client.timeout",
                "6s",
            );
        }
        Ok(ScenarioLaunchConfig {
            config_overlay: overlay,
            ..Default::default()
        })
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let actor = crate::actors::trino_protocol::TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &context.scenario_root().join("group"),
        )?;
        let result = match self {
            Self::Single => single_group(context, &actor),
            Self::Many => many_statements(context, &actor),
        };
        result?;
        await_convergence(context)?;
        let retired = coordinator_state(context)?;
        context.action(format!("after group retirement: {}", retired.diagnostic()));
        super::trino_protocol::success(&actor, "SELECT 1")?;
        context
            .action("observed statement and queue retirement, followed by independent SQL success");
        Ok(())
    }
}

/// Verify the error and history of the same submission while the holder stays live.
fn check_priority_refusal(
    client: &crate::actors::trino_protocol::TrinoClient,
    sql: &str,
    expected: (i64, &str, &str),
) -> Result<()> {
    use super::trino_protocol::{query_observation::with_original_query, require_error};
    with_original_query(client, sql, |query| {
        let page = loop {
            let response = query.get(client)?;
            if !query.open {
                break require_error(&response, expected)?;
            }
            response.assert_success()?;
        };
        ensure!(page["id"] == query.id, "refusal changed query ID");
        let info = query.details.read(None)?.assert_success()?;
        ensure!(
            info["state"] == "FAILED" && info["errorCode"]["code"] == expected.0,
            "refusal was not retained in query history: {info}"
        );
        let nova = &info["nova"];
        if expected.1 == "INVALID_SESSION_PROPERTY" {
            ensure!(
                page["error"]["message"].as_str().is_some_and(|message| {
                    message.contains(
                        "Session property 'required_workers_count' value must not be null",
                    )
                }),
                "the second assignment should have failed: {page}"
            );
            ensure!(
                info.get("resourceGroupId").is_none()
                    && nova.get("resourceGroupWaitMillis").is_none(),
                "invalid properties reached resource admission: {info}"
            );
        } else {
            ensure!(
                info["resourceGroupId"] == serde_json::json!(["global"])
                    && nova["resourceGroupWaitMillis"] == 0,
                "wrong group or wait duration: {info}"
            );
            if expected.1 == "GENERIC_INTERNAL_ERROR" {
                ensure!(
                    page["error"]["message"] == "Query priority must be positive",
                    "unexpected refusal: {page}"
                );
            }
        }
        for event in ["queuedAt", "dequeuedAt", "grantedAt", "releasedAt"] {
            ensure!(
                nova.get(event).is_none(),
                "refused query recorded {event}: {info}"
            );
        }
        Ok(())
    })
}

fn single_group(
    context: &mut ScenarioContext,
    actor: &crate::actors::trino_protocol::TrinoClient,
) -> Result<()> {
    use super::trino_protocol::{query_observation::with_original_query, require_error, terminal};
    use serde_json::json;
    const MISSING: &str = "SELECT * FROM system.runtime.cpa_missing";
    const MULTI: &str = "SELECT sequential_number, rpad('', 600000, 'z') FROM TABLE(sequence(1, 4)) ORDER BY sequential_number";
    let full = |sql: &str| -> Result<()> {
        let pages = actor.execute(sql)?;
        require_error(
            terminal(&pages)?,
            (131074, "QUERY_QUEUE_FULL", "INSUFFICIENT_RESOURCES"),
        )?;
        Ok(())
    };
    let occupied = |context: &mut ScenarioContext, queued| -> Result<()> {
        await_coordinator_state(context, "observe exact group occupancy", |state| {
            let g = &state.workload.governance;
            g.admitted_queries == 1 && g.queued_queries == queued
        })?;
        Ok(())
    };
    let zero = actor.with_session(&[("x-trino-session", "query_priority=0")]);
    let mixed = || {
        check_priority_refusal(
            actor,
            "WITH SESSION query_priority = 0, required_workers_count = NULL SELECT 1",
            (14, "INVALID_SESSION_PROPERTY", "USER_ERROR"),
        )
    };
    let direct = [
        (&zero, "SELECT 1"),
        (actor, "WITH SESSION query_priority = 0 SELECT 1"),
        (actor, "WITH SESSION query_priority = -1 SELECT 1"),
    ];
    mixed()?;
    for (client, sql) in direct {
        let pages = super::trino_protocol::success(client, sql)?;
        let mut rows = Vec::new();
        for page in pages {
            if let Some(data) = page.json()?["data"].as_array() {
                rows.extend_from_slice(data);
            }
        }
        ensure!(rows == [json!([1])], "unexpected direct result for {sql}");
    }
    with_original_query(actor, MULTI, |holder| {
        let mut count = 0usize;
        let consume =
            |page: serde_json::Value, count: &mut usize| -> Result<()> {
                if let Some(rows) = page["data"].as_array() {
                    for row in rows {
                        *count += 1;
                        ensure!(
                            row[0] == *count
                                && row[1].as_str().is_some_and(|value| value.len() == 600000
                                    && value.bytes().all(|b| b == b'z')),
                            "missing or damaged row {}",
                            *count
                        );
                    }
                }
                Ok(())
            };
        while count == 0 {
            consume(holder.get(actor)?.assert_success()?, &mut count)?;
            ensure!(holder.open, "holder ended before pause");
        }
        ensure!(count < 4);
        occupied(context, 0)?;
        mixed()?;
        occupied(context, 0)?;
        for (client, sql) in direct.into_iter().chain([
            (
                actor,
                "EXECUTE IMMEDIATE 'WITH SESSION query_priority = ? SELECT 1' USING 0",
            ),
            (
                &actor.with_session(&[(
                    "x-trino-prepared-statement",
                    "p=WITH+SESSION+query_priority%3D0+SELECT+1",
                )]),
                "EXECUTE p",
            ),
        ]) {
            holder.heartbeat(actor)?;
            check_priority_refusal(
                client,
                sql,
                (65536, "GENERIC_INTERNAL_ERROR", "INTERNAL_ERROR"),
            )?;
            occupied(context, 0)?;
        }
        holder.heartbeat(actor)?;
        with_original_query(actor, MISSING, |waiting| {
            let queued = waiting.get(actor)?.assert_success()?;
            ensure!(queued["stats"]["state"] == "QUEUED" && waiting.open);
            occupied(context, 1)?;
            let info = waiting.details.read(None)?.assert_success()?;
            ensure!(
                info["resourceGroupId"] == json!(["global"])
                    && info["nova"]["queuedAt"].is_string()
                    && info["nova"]["grantedAt"].is_null()
                    && info["queryStats"]["executionStartTime"].is_null(),
                "queued statement was already running: {info}"
            );
            mixed()?;
            occupied(context, 1)?;
            for (client, sql) in direct {
                holder.heartbeat(actor)?;
                waiting.heartbeat(actor)?;
                check_priority_refusal(
                    client,
                    sql,
                    (131074, "QUERY_QUEUE_FULL", "INSUFFICIENT_RESOURCES"),
                )?;
                occupied(context, 1)?;
            }
            full(MISSING)?;
            full(&format!(
                "CALL system.runtime.kill_query(query_id => '{}')",
                holder.id
            ))?;
            holder.heartbeat(actor)?;
            ensure!(
                actor
                    .request(
                        reqwest::Method::PUT,
                        &format!("{}/killed", waiting.details.uri()),
                        Some("full queue"),
                        &[]
                    )?
                    .status
                    == 202
            );
            require_error(
                &waiting.get(actor)?,
                (38, "ADMINISTRATIVELY_KILLED", "USER_ERROR"),
            )?;
            occupied(context, 0)
        })?;
        context.action("queued an unresolved table, refused both SQL and CALL with 131074 and killed the waiter through management");
        with_original_query(actor, "SELECT 2", |withdrawn| {
            withdrawn.get(actor)?.assert_success()?;
            occupied(context, 1)?;
            ensure!(actor.delete(withdrawn.details.uri())?.status == 204);
            require_error(&withdrawn.get(actor)?, (3, "USER_CANCELED", "USER_ERROR"))?;
            occupied(context, 0)
        })?;
        holder.heartbeat(actor)?;
        let timed = actor.with_session(&[("x-trino-session", "query_max_run_time=2s")]);
        with_original_query(&timed, "SELECT 3", |expired| {
            expired.get(&timed)?.assert_success()?;
            occupied(context, 1)?;
            loop {
                let page = expired.get(&timed)?;
                if !expired.open {
                    require_error(
                        &page,
                        (131075, "EXCEEDED_TIME_LIMIT", "INSUFFICIENT_RESOURCES"),
                    )?;
                    break;
                }
            }
            occupied(context, 0)
        })?;
        holder.heartbeat(actor)?;
        with_original_query(actor, "SELECT 4", |abandoned| {
            abandoned.get(actor)?.assert_success()?;
            occupied(context, 1)?;
            loop {
                context.remaining("wait for original uncontacted queued query")?;
                holder.heartbeat(actor)?;
                let detail = abandoned.details.read(None)?.json()?;
                if detail["state"] == "FAILED" {
                    ensure!(
                        detail["errorCode"]["name"] == "ABANDONED_QUERY",
                        "wrong waiter failure: {detail}"
                    );
                    break;
                }
                thread::sleep(Duration::from_millis(200));
            }
            // The first GET claimed this cursor. Its original terminal
            // failure remains available even though the waiting slot is gone.
            require_error(&abandoned.get(actor)?, (2, "ABANDONED_QUERY", "USER_ERROR"))?;
            occupied(context, 0)
        })?;
        context.action("withdrew, timed out and abandoned three queued statements while HEAD retained the multi-page holder");
        with_original_query(actor, MISSING, |waiting| {
            waiting.get(actor)?.assert_success()?;
            occupied(context, 1)?;
            while count < 4 {
                consume(holder.get(actor)?.assert_success()?, &mut count)?;
                ensure!(holder.open, "expected the separate terminal URI");
            }
            ensure!(count == 4);
            loop {
                let reply = waiting.get(actor)?;
                if !waiting.open {
                    require_error(&reply, (46, "TABLE_NOT_FOUND", "USER_ERROR"))?;
                    break;
                }
                reply.assert_success()?;
            }
            let detail = waiting.details.read(None)?.json()?;
            ensure!(
                detail["nova"]["grantedAt"].is_string()
                    && detail["nova"]["releasedAt"].is_string()
                    && detail["nova"]["resourceGroupWaitMillis"]
                        .as_u64()
                        .is_some_and(|ms| ms > 0)
            );
            let history = holder.details.read(None)?.assert_success()?;
            ensure!(
                history["state"] == "FINISHED" && history["nova"]["releasedAt"].is_string(),
                "last data page did not release the group: {history}"
            );
            context.action("observed queued lookup and original TABLE_NOT_FOUND after all four complete rows and before the terminal GET");
            Ok(())
        })?;
        let end = holder.get(actor)?.assert_success()?;
        ensure!(end["stats"]["state"] == "FINISHED" && !holder.open);
        Ok(())
    })
}

fn many_statements(
    context: &mut ScenarioContext,
    actor: &crate::actors::trino_protocol::TrinoClient,
) -> Result<()> {
    let runtime = bounded_client_runtime()?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()?;
    let mut clients = Vec::new();
    for index in 0..OPEN_QUERIES {
        clients.push(TierClient::new(
            client.clone(),
            context.trino_port(),
            context.sql_user().to_owned(),
            context.remaining("admit all held statements")?,
            context.deadline(),
            context.scenario_root().join(format!("admitted-{index:03}")),
        )?);
    }
    let mut held = runtime.block_on(async move {
        let mut jobs = tokio::task::JoinSet::new();
        let mut held = Vec::new();
        // Match the eight ordinary running RPCs in the deployed BE defaults.
        // Only the initial POST and GET are paced. Every granted statement
        // stays open until both full-occupancy samples have been collected.
        const STARTS_IN_FLIGHT: usize = 8;
        for mut client in clients {
            if jobs.len() == STARTS_IN_FLIGHT {
                held.push(jobs.join_next().await.expect("a first GET is pending"));
            }
            jobs.spawn(async move {
                let result = client.start_hold().await;
                (client, result)
            });
        }
        while let Some(joined) = jobs.join_next().await {
            held.push(joined);
        }
        held
    });
    let check = (|| -> Result<()> {
        let mut ids = std::collections::BTreeSet::new();
        for entry in &held {
            let (_, result) = entry.as_ref().map_err(|e| anyhow::anyhow!("{e}"))?;
            let id = result.as_ref().map_err(|e| anyhow::anyhow!("{e:#}"))?;
            ensure!(ids.insert(id));
        }
        ensure!(ids.len() == OPEN_QUERIES);
        let occupancy = |context: &mut ScenarioContext| -> Result<()> {
            let state = coordinator_state(context)?;
            ensure!(
                state.workload.governance.admitted_queries == OPEN_QUERIES
                    && state.workload.governance.queued_queries == 0,
                "expected 257 simultaneous grants, got {}",
                state.diagnostic()
            );
            Ok(())
        };
        occupancy(context)?;
        for id in ids {
            let info = actor
                .get(&format!("{}/v1/query/{id}", actor.base()))?
                .assert_success()?;
            ensure!(
                info["queryId"] == id.as_str()
                    && info["resourceGroupId"] == serde_json::json!(["global"])
                    && info["nova"]["grantedAt"].is_string()
                    && info["nova"]["releasedAt"].is_null(),
                "missing original active grant for {id}: state={}, error={}",
                info["state"],
                info["errorCode"]
            );
        }
        occupancy(context)?;
        context
            .action("verified all 257 distinct original grants between two full occupancy samples");
        Ok(())
    })();
    let mut errors = Vec::new();
    for (client, _) in held.iter_mut().flatten() {
        for outcome in [runtime.block_on(client.cancel()), client.persist()] {
            if let Err(error) = outcome {
                errors.push(format!("{error:#}"));
            }
        }
    }
    super::paimon::scan_statement_actor::combine(
        check,
        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!("held query cleanup: {errors:?}"))
        },
    )
}
