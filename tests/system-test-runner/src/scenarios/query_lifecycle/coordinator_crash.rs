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

use super::super::exchange_flow::{QueryJob, explain_partitioned_join_streams, settings};
use super::super::mv_uea7::install_role_local_catalogs;
use super::super::native_stages::NativeStages;
use super::super::paimon::scan_statement_actor::combine;
use super::super::trino_protocol::query_observation::with_original_query;
use super::*;
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::ScenarioFeatures;
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::DOCKER_ENVIRONMENT;
use crate::scenarios::static_catalog_placement::StaticRestCatalogs;
use novarocks_cluster_harness::process_resources::{
    ProcessLaunchIdentity, recheck_process_launch_identity,
};
use novarocks_cluster_harness::test_sessions::{
    ClusterTestSessionPlan, RoleLaunchReference, RoleSlot,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::QueryExecutionId;
use novarocks_observation_markers::{
    EXCHANGE_GRANT_ONLY_PROBE, NODE_EXECUTION_ABANDONED, NODE_EXECUTION_HEADER_APPLIED,
    NODE_EXECUTION_SUBSCRIPTION, NODE_EXECUTION_TERMINATION_COMPLETED, ObservationAction,
    TASK_CREATE_APPLIED, TASK_TERMINAL_RETAINED,
};
use serde_json::{Value, json};
use std::sync::Mutex;

const SCHEMA: &str = "i4_catalog.crash_schema";
const CRASH_TABLE: &str = "i4_catalog.crash_schema.fe_crash";
const RETAINED_TABLE: &str = "i4_catalog.crash_schema.fe_terminal_retained";
const SLOW_READ: &str =
    "SELECT COUNT(*) FROM i4_catalog.crash_schema.fe_crash WHERE sleep(delay_s)";
const RETAINED_JOIN: &str = "SELECT SUM(probe.payload) AS total
FROM i4_catalog.crash_schema.fe_terminal_retained probe
JOIN i4_catalog.crash_schema.fe_terminal_retained build
  ON probe.id = build.id
WHERE sleep(probe.delay_s)";
const PROBE_HOLD: &str = "exchange-deliver-before-rpc-hold";
const ATTEMPT: u64 = 1;
const READY_LIMIT: Duration = Duration::from_secs(40);
const OFFLINE_LIMIT: Duration = Duration::from_secs(30);

pub(super) struct CoordinatorCrash {
    rest_catalogs: StaticRestCatalogs,
    retained_build: bool,
    intent: SqlIntentOwner,
    successor: Mutex<Option<RoleLaunchReference>>,
}

impl CoordinatorCrash {
    pub(super) fn slow_read() -> Self {
        Self {
            retained_build: false,
            rest_catalogs: StaticRestCatalogs::default(),
            intent: SqlIntentOwner::default(),
            successor: Mutex::new(None),
        }
    }

    pub(super) fn retained_build() -> Self {
        Self {
            retained_build: true,
            ..Self::slow_read()
        }
    }

    fn sql(&self) -> &'static str {
        if self.retained_build {
            RETAINED_JOIN
        } else {
            SLOW_READ
        }
    }

    fn table(&self) -> &'static str {
        if self.retained_build {
            RETAINED_TABLE
        } else {
            CRASH_TABLE
        }
    }

    fn prepare_data(&self, context: &mut ScenarioContext) -> Result<()> {
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        control.execute(format!("CREATE SCHEMA {SCHEMA}"))?;
        let table = self.table();
        let columns = if self.retained_build {
            "id BIGINT, payload BIGINT, delay_s BIGINT"
        } else {
            "id BIGINT, delay_s BIGINT"
        };
        control.execute(format!(
            "CREATE TABLE {table} ({columns}) WITH (format_version = 3)"
        ))?;
        for (id, payload) in [(1, 10), (2, 20), (3, 30)] {
            let fields = if self.retained_build {
                format!("{id}, {payload}, 15")
            } else {
                format!("{id}, 15")
            };
            control.execute(format!("INSERT INTO {table} VALUES ROW({fields})"))?;
        }
        context.action("created the private Iceberg v3 table with three independent writes");
        Ok(())
    }

    fn run_original(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        record_phase_budget(context, "prepare", context.deadline())?;
        let idle = resource_snapshot(context)?;
        retain(context, "resources-idle.json", &idle)?;
        self.prepare_data(context)?;
        let join_streams = if self.retained_build {
            let [build, probe] = explain_partitioned_join_streams(context, self.sql())?;
            let stages = planned_stages(context, self.sql())?;
            await_resource_convergence(context, &idle)?;
            Some([stages.stream(&build)?, stages.stream(&probe)?])
        } else {
            None
        };
        await_resource_convergence(context, &idle)?;
        let baseline = resource_snapshot(context)?;
        ensure!(
            baseline.fe_running
                && baseline
                    .backends
                    .iter()
                    .all(|backend| backend.process_running),
            "a role exited before the quiet baseline"
        );
        retain(context, "resources-quiet.json", &baseline)?;

        let roles = OriginalRoles::capture(context)?;
        retain(
            context,
            "original-roles.json",
            &json!({
                "coordinator_launch": roles.coordinator_launch,
                "coordinator_native": roles.coordinator,
                "worker_launches": roles.worker_launches,
                "backend_native": roles.backend.iter().map(ToString::to_string).collect::<Vec<_>>(),
            }),
        )?;
        let selected = self.intent.take(0)?;
        let token = selected.token.clone();
        if let Some([_, probe]) = join_streams {
            for index in 0..REQUIRED_BACKENDS {
                context
                    .handle()
                    .publish_i4_probe_selector(index, &token, probe)?;
            }
        }
        // Keep the P00 settings for the join. The ordinary read keeps its
        // existing query placement and only gets the same query work budget.
        let session_settings = if self.retained_build {
            settings(true, 120)
        } else {
            vec!["SET SESSION query_max_run_time = '120s'".into()]
        };
        let mut query = QueryJob::start(context, selected, session_settings)?;
        let ready_deadline = (Instant::now() + READY_LIMIT).min(context.deadline());
        record_phase_budget(context, "before-kill", ready_deadline)?;
        let mut coordinator_exit_deadline = None;
        let primary = (|| -> Result<()> {
            let ready = loop {
                wait_available(
                    ready_deadline,
                    "prove the original attempt and its in-flight work",
                )?;
                ensure!(query.is_in_flight(), "selected query ended before FE kill");
                if let Some(ready) = witness_readiness(context, &roles, &token, join_streams)? {
                    break ready;
                }
                pause_until(ready_deadline);
            };
            let active = roles.sample_resources(context, true)?;
            ensure!(
                active
                    .backends
                    .iter()
                    .zip(&baseline.backends)
                    .any(|(now, before)| {
                        now.resources.iter().any(|(key, value)| {
                            before.resources.get(key).is_some_and(|idle| value > idle)
                        })
                    }),
                "the selected query did not hold any observed query resource before kill"
            );
            retain(context, "resources-active.json", &active)?;
            retain(context, "attempt-before-kill.json", &ready.evidence())?;
            context.recheck_live_process_launch_identities()?;
            ensure!(query.is_in_flight(), "selected query exited before FE kill");
            ensure_no_early_close(context, &token)?;
            for (index, subscription) in ready.subscriptions.iter().enumerate() {
                let log = context.handle().be_log_contents(index)?;
                ensure!(
                    !subscription_exited(&log, subscription)?,
                    "BE[{index}] current stream exited before FE kill"
                );
            }
            wait_available(ready_deadline, "issue the prepared coordinator fault")?;

            let offline = (Instant::now() + OFFLINE_LIMIT).min(context.deadline());
            record_phase_budget(context, "kill-and-offline", offline)?;
            let (final_record, coordinator_session_exit) = context
                .handle()
                .kill_original_coordinator_until(&roles.coordinator_launch, offline)?;
            coordinator_exit_deadline = Some(offline);
            retain(
                context,
                "original-coordinator-final.json",
                &json!({
                    "launch": roles.coordinator_launch,
                    "pid": final_record.pid,
                    "status_raw": final_record.status_raw,
                    "signal": final_record.signal,
                    "group_exit_observed": final_record.group_exit_observed,
                    "cleanup_complete": final_record.cleanup_complete,
                    "owner_lost": final_record.owner_lost,
                    "lifetime_expired": final_record.lifetime_expired,
                    "errors": final_record.errors,
                    "role_session_exit": coordinator_session_exit.as_ref().err().map(|error| format!("{error:#}")),
                }),
            )?;
            coordinator_session_exit?;
            ensure!(
                final_record.pid == roles.coordinator_launch.pid
                    && final_record.signal == Some(9)
                    && final_record.group_exit_observed
                    && final_record.cleanup_complete
                    && !final_record.owner_lost
                    && !final_record.lifetime_expired
                    && final_record.errors.is_empty(),
                "original coordinator did not have a clean, observed SIGKILL exit"
            );
            if let Some(join) = &ready.join {
                let exit = observe_probe(context, join)?;
                verify_probe_held_after_coordinator_exit(&exit)?;
                retain(
                    context,
                    "probe-held-after-coordinator-exit.json",
                    &join.probe,
                )?;
            }
            let transport = query.finish_after_coordinator_exit(offline)?;
            retain(context, "client-exit.json", &transport)?;
            await_offline_convergence(context, &roles, &ready, &token, &baseline, offline)?;

            let deadline = context.deadline();
            record_phase_budget(context, "successor", deadline)?;
            context.handle().restart_fe_until(deadline)?;
            let newest = context.process_launch_identities().0.clone();
            ensure!(
                newest != roles.coordinator_launch,
                "the readback coordinator did not have a new process launch identity"
            );
            context.recheck_live_process_launch_identities()?;
            roles.recheck_backends(context)?;
            let mut reader = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
            let result = reader.execute(format!("SELECT COUNT(*) FROM {}", self.table()))?;
            let count = sql::single_integer(&result)?;
            ensure!(
                count == 3,
                "readback returned {count} rows instead of exactly three"
            );
            retain(
                context,
                "successor-readback.json",
                &json!({"launch": newest, "count": count}),
            )?;
            context.action("observed actual original FE exit, offline BE convergence, and exact successor readback");
            Ok(())
        })();

        let mut cleanup = record_phase_budget(context, "scenario-cleanup", context.deadline());
        if self.retained_build {
            for index in 0..REQUIRED_BACKENDS {
                cleanup = combine(
                    cleanup,
                    context
                        .handle()
                        .end_selected_query_lifecycle_fault(index, PROBE_HOLD, &token),
                );
            }
        }
        if let Some(deadline) = coordinator_exit_deadline {
            if query.has_unjoined_client() {
                cleanup = combine(
                    cleanup,
                    query
                        .finish_after_coordinator_exit(deadline)
                        .and_then(|transport| retain(context, "client-exit.json", &transport)),
                );
            }
        } else {
            cleanup = combine(cleanup, query.settle(context));
        }
        combine(primary, cleanup)
    }
}

impl Scenario for CoordinatorCrash {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("coordinator.lifecycle")
    }

    fn name(&self) -> &'static str {
        if self.retained_build {
            "coordinator-lifecycle/crash-with-retained-terminal"
        } else {
            "coordinator-lifecycle/crash-during-slow-read"
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
        .with_workers(REQUIRED_BACKENDS)
        .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
        .with_environment(DOCKER_ENVIRONMENT)
        .with_observation(ScenarioObservation::Prelaunch("original SQL and role-scoped crash witnesses, with the selected coordinator replacement"))
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let catalog =
            self.rest_catalogs
                .catalog(scenario_root, deadline, "i4_catalog", "i4-warehouse")?;
        let mut launch = ScenarioLaunchConfig::default();
        install_role_local_catalogs(scenario_root, &mut launch, &[catalog])?;
        // One original clock per role. E + R = 6s < A = 8s < H = 20s.
        use novarocks_cluster_harness::{RoleFile, RoleTarget};
        for (role, file, key, value) in [
            (
                RoleTarget::Fe,
                RoleFile::Config,
                "query.remote-task.max-error-duration",
                "4s",
            ),
            (
                RoleTarget::Fe,
                RoleFile::Sidecar,
                "novarocks.runtime.task-operation-create-wait-cap-ms",
                "2000",
            ),
            (
                RoleTarget::Fe,
                RoleFile::Sidecar,
                "novarocks.runtime.task-operation-update-wait-cap-ms",
                "1000",
            ),
            (
                RoleTarget::AllBe,
                RoleFile::Config,
                "task.client.timeout",
                "8s",
            ),
            (
                RoleTarget::AllBe,
                RoleFile::Config,
                "task.info.max-age",
                "20s",
            ),
        ] {
            launch.config_overlay.set(role, file, key, value);
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut actions = vec![
            ObservationAction::TaskProtocol,
            ObservationAction::NodeExecutionLifecycle,
        ];
        if self.retained_build {
            actions.push(ObservationAction::ExchangeSnapshot);
        }
        let observations = (0..cluster_size)
            .flat_map(|index| {
                actions
                    .iter()
                    .map(move |action| (index, action.as_str(), Some(ATTEMPT)))
            })
            .collect();
        let faults = (0..cluster_size)
            .filter(|_| self.retained_build)
            .map(|index| (index, PROBE_HOLD))
            .collect();
        let mut plan = self.intent.freeze_subscription_liveness(
            vec![StatementSpec {
                sql: self.sql().into(),
                faults,
                observations,
            }],
            cluster_size,
            deadline,
        )?;
        let successor = plan.reserve_launch(RoleSlot::Coordinator)?;
        plan.authorize_ordinary_launch(&successor)?;
        plan.validate_selected_intents(cluster_size)?;
        let mut saved = self
            .successor
            .lock()
            .map_err(|_| anyhow::anyhow!("successor intent lock failed"))?;
        ensure!(saved.is_none(), "ordinary successor already reserved");
        *saved = Some(successor);
        Ok(Some(plan))
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let successor = self
            .successor
            .lock()
            .map_err(|_| anyhow::anyhow!("successor intent lock failed"))?
            .take()
            .context("ordinary successor intent was not reserved before the original launch")?;
        let result = self.run_original(context);
        let settlement = context
            .handle()
            .retire_unissued_role_launch_if_reserved(RoleSlot::Coordinator, &successor);
        if matches!(&settlement, Ok(true)) {
            context.action("retired the original unissued ordinary successor intent");
        }
        combine(result, settlement.map(|_| ()))
    }
}

struct OriginalRoles {
    coordinator_launch: ProcessLaunchIdentity,
    coordinator: String,
    worker_launches: Vec<ProcessLaunchIdentity>,
    backend: Vec<WorkerProcessId>,
}

impl OriginalRoles {
    fn capture(context: &mut ScenarioContext) -> Result<Self> {
        let (coordinator, backends) = context.process_launch_identities();
        let coordinator_launch = coordinator.clone();
        let worker_launches = backends.to_owned();
        let coordinator = context
            .handle()
            .authenticated_role_process(RoleSlot::Coordinator)?
            .process_id;
        let backend = (0..REQUIRED_BACKENDS)
            .map(|index| context.handle().worker_process_id(index))
            .collect::<Result<Vec<_>>>()?;
        let roles = Self {
            coordinator_launch,
            coordinator,
            worker_launches,
            backend,
        };
        context.recheck_live_process_launch_identities()?;
        roles.recheck_backends(context)?;
        Ok(roles)
    }

    fn recheck_backends(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.process_launch_identities().1 == self.worker_launches.as_slice(),
            "a backend launch changed during original attempt observation"
        );
        for (index, original) in self.worker_launches.iter().enumerate() {
            recheck_process_launch_identity(original)?;
            let current = context
                .handle()
                .authenticated_role_process(RoleSlot::Backend(index))?
                .worker_process()?;
            ensure!(
                current == self.backend[index],
                "BE[{index}] Process differs from the original launch"
            );
        }
        Ok(())
    }

    fn sample_resources(
        &self,
        context: &mut ScenarioContext,
        fe_running: bool,
    ) -> Result<QueryExecutionResourceSnapshot> {
        self.recheck_backends(context)?;
        let sample = resource_snapshot(context)?;
        self.recheck_backends(context)?;
        ensure!(
            sample.fe_running == fe_running
                && sample.backends.len() == self.worker_launches.len()
                && sample
                    .backends
                    .iter()
                    .enumerate()
                    .all(|(index, be)| be.index == index && be.process_running),
            "resource observation lost the required coordinator/backend liveness: {sample:?}"
        );
        Ok(sample)
    }
}

struct ReadyWitness {
    execution: String,
    subscriptions: Vec<String>,
    join: Option<JoinWitness>,
}

impl ReadyWitness {
    fn evidence(&self) -> Value {
        json!({"execution_id": self.execution, "subscriptions": self.subscriptions, "join": self.join})
    }
}

/// Run the plan of the selected join once and stop it. The hold must exist
/// before the selected query starts, and equal plans get equal native stages.
fn planned_stages(context: &ScenarioContext, sql: &str) -> Result<NativeStages> {
    let root = context.scenario_root().join("planned-stages");
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &root,
    )?;
    // The properties of `settings(true, _)` that shape the plan.
    let sql = format!(
        "WITH SESSION join_distribution_type = 'PARTITIONED', \
         enable_dynamic_filtering = false, distributed_sort = false {sql}"
    );
    with_original_query(&actor, &sql, |query| {
        query.get(&actor)?.assert_success()?;
        let stages = NativeStages::read(context, &query.details)?;
        query.cancel(&actor)?;
        while query.open {
            query.get(&actor)?;
        }
        Ok(stages)
    })
}

fn witness_readiness(
    context: &mut ScenarioContext,
    roles: &OriginalRoles,
    token: &str,
    join_streams: Option<[[u32; 3]; 2]>,
) -> Result<Option<ReadyWitness>> {
    let mut execution = None::<QueryExecutionId>;
    let mut subscriptions = Vec::with_capacity(REQUIRED_BACKENDS);
    let mut logs = Vec::with_capacity(REQUIRED_BACKENDS);
    for (index, backend) in roles.backend.iter().enumerate() {
        let Some(binding) = context.handle().selected_execution_observation_binding(
            index,
            ObservationAction::TaskProtocol.as_str(),
            token,
            Some(ATTEMPT),
        )?
        else {
            return Ok(None);
        };
        let id = binding.execution()?;
        ensure!(
            binding.process()? == *backend,
            "selected statement bound to another backend"
        );
        ensure!(
            *execution.get_or_insert(id) == id,
            "the same Trino statement bound to different original executions"
        );
        let execution = execution_text(id);
        let backend = backend.to_string();
        let log = context.handle().be_stdout_contents(index, usize::MAX)?;
        let same_node_execution =
            |fields: &Fields<'_>| same_identity(fields, &execution, &roles.coordinator, &backend);
        let established = log.lines().any(|line| {
            marker_fields(line, NODE_EXECUTION_HEADER_APPLIED)
                .is_some_and(|fields| same_node_execution(&fields))
        });
        let task = log.lines().any(|line| {
            marker_fields(line, TASK_CREATE_APPLIED).is_some_and(|fields| {
                fields.get("execution_id").copied() == Some(execution.as_str())
                    && fields.get("backend").copied() == Some(backend.as_str())
                    && nonzero(&fields, "stage")
                    && nonzero(&fields, "task")
            })
        });
        if !established || !task {
            return Ok(None);
        }
        // The connection witness is emitted on the authenticated server's
        // error stream. Existing Task and Exchange witnesses stay on stdout.
        let transport = context.handle().be_log_contents(index)?;
        let Some(subscription) = transport.lines().rev().find(|line| {
            marker_fields(line, NODE_EXECUTION_SUBSCRIPTION).is_some_and(|fields| {
                fields.get("backend") == Some(&backend.as_str())
                    && fields.get("execution_id") == Some(&execution.as_str())
                    && fields.get("event") == Some(&"caught_up")
                    && nonzero(&fields, "generation")
                    && fields
                        .get("connection_id")
                        .is_some_and(|v| v.parse::<u64>().is_ok())
                    && fields
                        .get("peer")
                        .is_some_and(|v| v.parse::<std::net::SocketAddr>().is_ok())
            })
        }) else {
            return Ok(None);
        };
        if subscription_exited(&transport, subscription)? {
            return Ok(None);
        }
        subscriptions.push(subscription.to_owned());
        logs.push(log);
    }
    let execution = execution_text(execution.context("missing original execution identity")?);
    let join = match join_streams {
        Some([build, probe]) => {
            let Some(join) = witness_join(&logs, &execution, &roles.backend, build, probe)? else {
                return Ok(None);
            };
            Some(join)
        }
        None => None,
    };
    Ok(Some(ReadyWitness {
        execution,
        subscriptions,
        join,
    }))
}

fn execution_text(id: QueryExecutionId) -> String {
    format!(
        "{}:{}:{}",
        id.query_id().high(),
        id.query_id().low(),
        id.attempt_id().get()
    )
}

fn subscription_exited(log: &str, caught_up: &str) -> Result<bool> {
    let expected = marker_fields(caught_up, NODE_EXECUTION_SUBSCRIPTION)
        .context("invalid original subscription witness")?;
    let exits = log
        .lines()
        .filter(|line| {
            marker_fields(line, NODE_EXECUTION_SUBSCRIPTION).is_some_and(|actual| {
                actual.get("event") == Some(&"exited")
                    && [
                        "backend",
                        "execution_id",
                        "generation",
                        "connection_id",
                        "peer",
                    ]
                    .iter()
                    .all(|key| actual.contains_key(key) && actual.get(key) == expected.get(key))
            })
        })
        .count();
    ensure!(exits <= 1, "duplicate original subscription exit");
    Ok(exits == 1)
}

fn ensure_no_early_close(context: &mut ScenarioContext, token: &str) -> Result<()> {
    for index in 0..REQUIRED_BACKENDS {
        ensure!(
            context
                .handle()
                .i4_node_execution_records(index, token, ATTEMPT)?
                .iter()
                .all(Option::is_none),
            "BE[{index}] already published original node execution close evidence before FE kill"
        );
    }
    Ok(())
}

fn await_offline_convergence(
    context: &mut ScenarioContext,
    roles: &OriginalRoles,
    ready: &ReadyWitness,
    token: &str,
    baseline: &QueryExecutionResourceSnapshot,
    deadline: Instant,
) -> Result<()> {
    let mut probe_complete = ready.join.is_none();
    let mut expired = [false; REQUIRED_BACKENDS];
    let mut completed = [false; REQUIRED_BACKENDS];
    loop {
        wait_available(
            deadline,
            &format!(
                "observe original BE closure and resource convergence, node_execution={completed:?}, probe_exit={probe_complete}"
            ),
        )?;
        let sample = roles.sample_resources(context, false)?;
        retain(context, "resources-offline-latest.json", &sample)?;
        if let Some(join) = &ready.join
            && !probe_complete
        {
            let exit = observe_probe(context, join)?;
            if exit.stopped.is_some() && exit.task_retired.is_some() {
                retain(context, "probe-cancelled-and-retired.json", &exit)?;
                probe_complete = true;
            }
        }
        for (index, backend) in roles.backend.iter().enumerate() {
            if completed[index] {
                continue;
            }
            let records = context
                .handle()
                .i4_node_execution_records(index, token, ATTEMPT)?;
            if let Some(abandonment) = records[0].as_deref()
                && !expired[index]
            {
                retain(context, &format!("be-{index}-abandoned.json"), abandonment)?;
                expired[index] = true;
            }
            if let Some(termination) = records[1].as_deref() {
                retain(
                    context,
                    &format!("be-{index}-termination-completed.json"),
                    termination,
                )?;
            }
            let log = context.handle().be_log_contents(index)?;
            if !subscription_exited(&log, &ready.subscriptions[index])? {
                continue;
            }
            if let Some(join) = &ready.join {
                let build = marker_fields(&join.build, EXCHANGE_GRANT_ONLY_PROBE)
                    .context("missing retained build identity")?;
                if build.get("source") == Some(&backend.to_string().as_str()) {
                    let terminal = log
                        .lines()
                        .filter(|line| {
                            marker_fields(line, TASK_TERMINAL_RETAINED)
                                .is_some_and(|fields| same_source_task(&build, &fields))
                        })
                        .collect::<Vec<_>>();
                    ensure!(
                        terminal == [join.build_terminal.as_str()],
                        "a retained build Task was terminated again: {terminal:?}"
                    );
                }
            }
            completed[index] = verify_abandonment_pair(
                &records,
                &ready.execution,
                &roles.coordinator,
                &backend.to_string(),
            )?;
        }
        let resources_released = resources_at_or_below(&sample, baseline)?;
        if probe_complete && completed.into_iter().all(|observed| observed) && resources_released {
            roles.recheck_backends(context)?;
            wait_available(deadline, "finish the original offline evidence window")?;
            retain(context, "resources-released-while-fe-offline.json", &sample)?;
            return Ok(());
        }
        pause_until(deadline);
    }
}

fn resources_at_or_below(
    current: &QueryExecutionResourceSnapshot,
    baseline: &QueryExecutionResourceSnapshot,
) -> Result<bool> {
    ensure!(
        current.backends.len() == baseline.backends.len(),
        "resource evidence changed backend cardinality"
    );
    let mut at_baseline = true;
    for (now, before) in current.backends.iter().zip(&baseline.backends) {
        ensure!(
            now.process_running
                && before.process_running
                && now.index == before.index
                && now.resources.keys().eq(before.resources.keys())
                && now
                    .resources
                    .values()
                    .chain(before.resources.values())
                    .all(|value| value.is_finite() && *value >= 0.0),
            "resource evidence changed its live BE or metric coverage: before={before:?} now={now:?}"
        );
        at_baseline &= now
            .resources
            .iter()
            .all(|(key, value)| *value <= before.resources[key]);
    }
    Ok(at_baseline)
}

fn record_phase_budget(context: &ScenarioContext, phase: &str, deadline: Instant) -> Result<()> {
    retain(
        context,
        &format!("budget-{phase}.json"),
        &json!({"remaining_ms": deadline.saturating_duration_since(Instant::now()).as_millis()}),
    )
}

fn wait_available(deadline: Instant, operation: &str) -> Result<()> {
    ensure!(
        Instant::now() < deadline,
        "original phase deadline expired: {operation}"
    );
    Ok(())
}

fn pause_until(deadline: Instant) {
    thread::sleep(RESOURCE_POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())));
}

fn retain(
    context: &ScenarioContext,
    name: &str,
    value: &(impl serde::Serialize + ?Sized),
) -> Result<()> {
    std::fs::write(
        context.scenario_root().join(name),
        serde_json::to_vec_pretty(value)?,
    )?;
    Ok(())
}

type Fields<'line> = BTreeMap<&'line str, &'line str>;

fn marker_fields<'line>(line: &'line str, marker: &str) -> Option<Fields<'line>> {
    let mut words = line.split_ascii_whitespace();
    if words.next()? != marker {
        return None;
    }
    let mut fields = BTreeMap::new();
    for word in words {
        let (key, value) = word.split_once('=')?;
        if key.is_empty() || value.is_empty() || fields.insert(key, value).is_some() {
            return None;
        }
    }
    Some(fields)
}

fn same_identity(fields: &Fields<'_>, execution: &str, coordinator: &str, backend: &str) -> bool {
    fields.get("execution_id").copied() == Some(execution)
        && fields.get("coordinator").copied() == Some(coordinator)
        && fields.get("backend").copied() == Some(backend)
}

fn nonzero(fields: &Fields<'_>, name: &str) -> bool {
    fields
        .get(name)
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|value| value > 0)
}

fn parse_abandonment_record(
    record: &str,
    marker: &str,
    execution: &str,
    coordinator: &str,
    backend: &str,
) -> Result<u64> {
    let line = record
        .strip_suffix('\n')
        .context("node execution record lacks its complete final line")?;
    ensure!(
        !line.contains(['\n', '\r']),
        "node execution record contains multiple or conflicting lines"
    );
    let fields = marker_fields(line, marker)
        .context("malformed or duplicate node execution observation fields")?;
    ensure!(
        same_identity(&fields, execution, coordinator, backend),
        "node execution observation names another execution, coordinator or backend"
    );
    if marker == NODE_EXECUTION_TERMINATION_COMPLETED {
        ensure!(
            fields.len() == 5 && fields.get("cause") == Some(&"ABANDONED"),
            "original node execution completion did not report the exact ABANDONED cause"
        );
    } else {
        ensure!(
            fields.len() == 4,
            "local abandonment contains fields beyond its contract"
        );
    }
    let epoch = fields
        .get("close_epoch")
        .context("node execution observation lacks a close epoch")?
        .parse::<u64>()?;
    ensure!(
        epoch > 0,
        "node execution observation has a zero close epoch"
    );
    Ok(epoch)
}

fn verify_abandonment_pair(
    records: &[Option<String>; 2],
    execution: &str,
    coordinator: &str,
    backend: &str,
) -> Result<bool> {
    let [expired, terminated] = records;
    let abandonment = expired
        .as_deref()
        .map(|record| {
            parse_abandonment_record(
                record,
                NODE_EXECUTION_ABANDONED,
                execution,
                coordinator,
                backend,
            )
        })
        .transpose()?;
    // The publisher commits the local abandonment before the second immutable file.
    // Seeing termination without its predecessor is a failed observation.
    let Some(termination) = terminated else {
        return Ok(false);
    };
    let abandonment =
        abandonment.context("observed termination without its original local abandonment")?;
    let termination = parse_abandonment_record(
        termination,
        NODE_EXECUTION_TERMINATION_COMPLETED,
        execution,
        coordinator,
        backend,
    )?;
    ensure!(
        abandonment == termination,
        "abandonment and termination name different close epochs"
    );
    Ok(true)
}

#[derive(serde::Serialize)]
struct JoinWitness {
    build: String,
    build_terminal: String,
    probe: String,
    probe_backend_index: usize,
}

fn witness_join(
    logs: &[String],
    execution: &str,
    backends: &[WorkerProcessId],
    build: [u32; 3],
    probe: [u32; 3],
) -> Result<Option<JoinWitness>> {
    let backend_ids = backends.iter().map(ToString::to_string).collect::<Vec<_>>();
    let mut build_witness = None;
    let mut probe_witness = None;
    for (index, log) in logs.iter().enumerate() {
        let backend = backend_ids[index].as_str();
        let original_streams = log
            .lines()
            .filter_map(|line| {
                let fields = marker_fields(line, EXCHANGE_GRANT_ONLY_PROBE)?;
                let destination = fields.get("destination")?;
                (fields.get("execution_id").copied() == Some(execution)
                    && fields.get("source").copied() == Some(backend)
                    && backend_ids.iter().any(|id| id.as_str() == *destination)
                    && nonzero(&fields, "source_task")
                    && nonzero(&fields, "destination_task")
                    && fields
                        .get("sender_ordinal")
                        .is_some_and(|ordinal| ordinal.parse::<u32>().is_ok()))
                .then_some((line, fields))
            })
            .collect::<Vec<_>>();
        for (line, stream) in &original_streams {
            let candidate = ["source_stage", "destination_stage", "node_id"]
                .map(|key| stream.get(key).and_then(|value| value.parse::<u32>().ok()));
            let event = stream.get("event").copied();
            if candidate == build.map(Some)
                && matches!(event, Some("data_custody_received" | "deliver_started"))
                && let Some(terminal) = log.lines().find(|line| {
                    marker_fields(line, TASK_TERMINAL_RETAINED).is_some_and(|terminal| {
                        same_source_task(stream, &terminal)
                            && terminal.get("state") == Some(&"FINISHED")
                    })
                })
            {
                build_witness = Some(((*line).to_owned(), terminal.to_owned()));
            }
            if candidate == probe.map(Some) && event == Some("dispatch_parked") {
                let released = original_streams.iter().any(|(_, entry)| {
                    same_stream(stream, entry)
                        && matches!(
                            entry.get("event").copied(),
                            Some("dispatch_unparked" | "parked_dispatch_stopped")
                        )
                });
                if !released {
                    probe_witness = Some(((*line).to_owned(), index));
                }
            }
        }
    }
    let Some(((build, build_terminal), (probe, probe_backend_index))) =
        build_witness.zip(probe_witness)
    else {
        return Ok(None);
    };
    let build_fields = marker_fields(&build, EXCHANGE_GRANT_ONLY_PROBE)
        .context("invalid original build stream")?;
    let probe_fields = marker_fields(&probe, EXCHANGE_GRANT_ONLY_PROBE)
        .context("invalid original probe stream")?;
    ensure!(
        build_fields.get("destination_stage") == probe_fields.get("destination_stage")
            && build_fields.get("source_stage") != probe_fields.get("source_stage"),
        "original build and probe do not name distinct inputs of the same join stage"
    );
    Ok(Some(JoinWitness {
        build,
        build_terminal,
        probe,
        probe_backend_index,
    }))
}

fn same_source_task(stream: &Fields<'_>, terminal: &Fields<'_>) -> bool {
    [
        ("execution_id", "execution_id"),
        ("source", "backend"),
        ("source_stage", "stage"),
        ("source_task", "task"),
    ]
    .iter()
    .all(|(source, task)| {
        stream
            .get(source)
            .is_some_and(|expected| terminal.get(task) == Some(expected))
    })
}

fn same_stream(expected: &Fields<'_>, observed: &Fields<'_>) -> bool {
    [
        "execution_id",
        "source",
        "source_stage",
        "source_task",
        "destination",
        "destination_stage",
        "destination_task",
        "node_id",
        "sender_ordinal",
    ]
    .iter()
    .all(|key| {
        expected
            .get(key)
            .is_some_and(|value| observed.get(key) == Some(value))
    })
}

#[derive(Default, serde::Serialize)]
struct ProbeExit {
    stopped: Option<String>,
    task_retired: Option<String>,
}

fn observe_probe(context: &mut ScenarioContext, join: &JoinWitness) -> Result<ProbeExit> {
    let log = context
        .handle()
        .be_stdout_contents(join.probe_backend_index, usize::MAX)?;
    probe_exit(&log, &join.probe)
}

fn probe_exit(log: &str, parked_line: &str) -> Result<ProbeExit> {
    let expected = marker_fields(parked_line, EXCHANGE_GRANT_ONLY_PROBE)
        .context("invalid original probe wait marker")?;
    let mut exit = ProbeExit::default();
    let mut original_parked = false;
    for line in log.lines() {
        if let Some(fields) = marker_fields(line, EXCHANGE_GRANT_ONLY_PROBE)
            && same_stream(&expected, &fields)
        {
            match fields.get("event").copied() {
                Some("dispatch_parked") => {
                    ensure!(
                        line == parked_line && !original_parked,
                        "conflicting probe park publication"
                    );
                    original_parked = true;
                }
                Some("dispatch_unparked") => {
                    bail!("original probe left its wait without cancellation")
                }
                Some("parked_dispatch_stopped") => {
                    ensure!(
                        original_parked && exit.stopped.is_none(),
                        "probe stop repeated or preceded its park"
                    );
                    exit.stopped = Some(line.to_owned());
                }
                _ => {}
            }
        }
        if let Some(fields) = marker_fields(line, TASK_TERMINAL_RETAINED)
            && same_source_task(&expected, &fields)
        {
            ensure!(
                fields.get("state") == Some(&"ABORTED")
                    && exit.stopped.is_some()
                    && exit.task_retired.is_none(),
                "original probe task retirement preceded its cancellation or repeated: {line}"
            );
            exit.task_retired = Some(line.to_owned());
        }
    }
    ensure!(
        original_parked,
        "original probe wait is absent from its backend log"
    );
    Ok(exit)
}

fn verify_probe_held_after_coordinator_exit(exit: &ProbeExit) -> Result<()> {
    ensure!(
        exit.stopped.is_none() && exit.task_retired.is_none(),
        "original probe was no longer held after the managed coordinator exit was observed"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
