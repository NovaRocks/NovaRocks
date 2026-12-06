// SPDX-License-Identifier: Apache-2.0

use super::{
    BACKENDS, Context, QueryLifecycleFailureSite, Result, SelectedStatement, SqlIntentOwner,
    SqlSession, StatementSpec, TrinoValue, assert_healthy_terminal, assert_node_query_memory_error,
    assert_node_query_memory_terminal, await_resource_convergence, ensure, resource_snapshot,
    run_original_pending, terminal_json, write_artifact,
};
use crate::actors::sql::{PendingStatement, StatementFailure, expect_update_count};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use crate::scenarios::static_catalog_placement::StaticRestCatalogs;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_cluster_harness::{
    TestClusterOwner, preconfigured_catalog::PreparedRoleCatalogDirectory,
};
use novarocks_failpoint::observation_marker::{ObservationAction, TASK_PREPARED_DOP};
use novarocks_test_trino_client::{ClientConfig, TrinoClient};
use serde_json::json;
use std::{path::Path, time::Instant};

const MIB: u64 = 1024 * 1024;
const CATALOGS: [&str; BACKENDS] = ["memory_narrow", "memory_wide", "memory_default"];
const ADMIN_LIMITS: [u64; 2] = [64, 128];
const OVERRIDE: u64 = 96;
const REQUEST_BYTES: u64 = 136 * MIB;
const DEFAULT_BACKEND: usize = 2;
const DEFAULT_BACKEND_CAPACITY: u64 = 384 * MIB + 7;
const DEFAULT_LIMIT_BYTES: u64 = DEFAULT_BACKEND_CAPACITY / 4;
const SESSION_LIMIT: u64 = 16;
const SESSION_PROBE_DIVISOR: u64 = 8;
const PROPERTY: &str = "query_max_memory_per_node";
const ALL_BACKENDS: [usize; BACKENDS] = [0, 1, DEFAULT_BACKEND];
const REJECTIONS: [(usize, Option<u64>, u64); 4] = [
    (0, Some(OVERRIDE), ADMIN_LIMITS[0] * MIB),
    (1, Some(OVERRIDE), OVERRIDE * MIB),
    (1, None, ADMIN_LIMITS[1] * MIB),
    (DEFAULT_BACKEND, None, DEFAULT_LIMIT_BYTES),
];

#[derive(Default)]
pub(super) struct NodeQueryLimits {
    rest_catalogs: StaticRestCatalogs,
    intent: SqlIntentOwner,
}

fn read_width(backend: usize, statement_limit: Option<u64>, divisor: u64) -> String {
    let hint = statement_limit.map_or_else(String::new, |limit| {
        format!("WITH SESSION query_max_memory_per_node = '{limit}MB' ")
    });
    let catalog = CATALOGS[backend];
    format!("{hint}SELECT length(rpad('x', width / {divisor}, 'x')) FROM {catalog}.ns.input")
}

fn observe_sql(sql: String, backends: &[usize]) -> StatementSpec {
    StatementSpec {
        sql,
        faults: vec![],
        observations: backends
            .iter()
            .map(|&backend| (backend, ObservationAction::TaskProtocol.as_str(), Some(1)))
            .collect(),
    }
}

impl Scenario for NodeQueryLimits {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.memory",
            secondary: &["sql.session"],
        }
    }

    fn name(&self) -> &'static str {
        "execution-failure/heterogeneous-node-query-limits"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration =
            super::super::declarations::for_module("execution_failure", self.name(), true);
        declaration.impact.paths.extend([
            "novarocks/resource/memory/src/node_query.rs".into(),
            "novarocks/worker/src/control_runtime/participation_host/*".into(),
            "novarocks-server/library/src/app_config*".into(),
            "tests/cluster-harness/src/role_directory.rs".into(),
            "tests/system-test-runner/src/scenarios/execution_failure/heterogeneous.rs".into(),
        ]);
        declaration.basis = Some("Disjoint role catalogs pin the original scan to each BE");
        declaration
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &novarocks_cluster_harness::fixture_run::RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let catalogs = [
            self.rest_catalogs
                .catalog(root, budget, CATALOGS[0], "memory-narrow")?,
            self.rest_catalogs
                .catalog(root, budget, CATALOGS[1], "memory-wide")?,
            self.rest_catalogs.catalog(
                root,
                budget,
                CATALOGS[DEFAULT_BACKEND],
                "memory-default",
            )?,
        ];
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("catalogs-fe"), &catalogs)?;
        let mut launch = ScenarioLaunchConfig::default();
        fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for (index, catalog) in catalogs.iter().enumerate() {
            let be = PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("catalogs-be-{index}")),
                std::slice::from_ref(catalog),
            )?;
            let target = RoleTarget::Be(index);
            match ADMIN_LIMITS.get(index) {
                Some(limit) => launch.config_overlay.set(
                    target,
                    RoleFile::Config,
                    "query.max-memory-per-node",
                    format!("{limit}MB"),
                ),
                None => {
                    launch.config_overlay.set(
                        target,
                        RoleFile::Sidecar,
                        "novarocks.runtime.mem-limit",
                        "1G",
                    );
                    launch.config_overlay.set(
                        target,
                        RoleFile::Sidecar,
                        "novarocks.runtime.memory.capacity-bytes",
                        DEFAULT_BACKEND_CAPACITY.to_string(),
                    );
                }
            }
            be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(index));
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut statements = REJECTIONS
            .into_iter()
            .map(|(backend, hint, _)| observe_sql(read_width(backend, hint, 1), &[backend]))
            .collect::<Vec<_>>();
        let probe = read_width(DEFAULT_BACKEND, None, SESSION_PROBE_DIVISOR);
        statements.extend([
            observe_sql(probe.clone(), &[DEFAULT_BACKEND]),
            observe_sql(probe.clone(), &[DEFAULT_BACKEND]),
            observe_sql(probe, &ALL_BACKENDS),
        ]);
        Ok(Some(self.intent.freeze(
            statements,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(context.handle().be_count() == BACKENDS, "expected 1FE+3BE");
        let deadline = context.deadline();
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        for catalog in CATALOGS {
            session.execute(format!("CREATE SCHEMA {catalog}.ns"))?;
            session.execute(format!("CREATE TABLE {catalog}.ns.input (width BIGINT)"))?;
            expect_update_count(
                &session.execute(format!(
                    "INSERT INTO {catalog}.ns.input VALUES ({REQUEST_BYTES})"
                ))?,
                1,
            )?;
        }
        let baseline = resource_snapshot(context)?;
        for (slot, (backend, hint, expected)) in REJECTIONS.into_iter().enumerate() {
            let selected = self.intent.take(slot)?;
            let pending = session.submit(&selected.sql)?;
            observe_rejection(
                context,
                &selected,
                pending,
                &[backend],
                expected,
                hint.map(|value| value * MIB),
                &format!("node-query-limit-{slot}.json"),
            )?;
        }
        for backend in 0..ADMIN_LIMITS.len() {
            let divisor = MIB;
            let read = session.execute(read_width(backend, Some(OVERRIDE), divisor))?;
            ensure!(
                read.rows == [vec![TrinoValue::Integer((REQUEST_BYTES / divisor) as i64)]],
                "exact read on backend {backend} failed after memory rejection: {:?}",
                read.rows
            );
        }
        self.verify_session_limits(context, &mut session)?;
        await_resource_convergence(context, &baseline)
    }
}

impl NodeQueryLimits {
    fn verify_session_limits(
        &self,
        context: &mut ScenarioContext,
        session: &mut SqlSession,
    ) -> Result<()> {
        let deadline = context.deadline();
        let set = session.execute(format!("SET SESSION {PROPERTY} = '{SESSION_LIMIT}MB'"))?;
        ensure!(
            set.is_completion() && session.session().properties.contains_key(PROPERTY),
            "SET did not return a session effect for {PROPERTY}"
        );
        let set_probe = self.intent.take(REJECTIONS.len())?;
        observe_rejection(
            context,
            &set_probe,
            session.submit(&set_probe.sql)?,
            &[DEFAULT_BACKEND],
            SESSION_LIMIT * MIB,
            Some(SESSION_LIMIT * MIB),
            "node-query-limit-session-set.json",
        )?;

        let reset = session.execute(format!("RESET SESSION {PROPERTY}"))?;
        ensure!(
            reset.is_completion() && !session.session().properties.contains_key(PROPERTY),
            "RESET did not clear the session effect for {PROPERTY}"
        );
        let reset_probe = self.intent.take(REJECTIONS.len() + 1)?;
        let pending = session.submit(&reset_probe.sql)?;
        let (pending, binding) = reset_probe.arm_pending(context, pending, &reset_probe.sql)?;
        let result = (|| -> Result<()> {
            let observed = run_original_pending(session, pending, deadline)?;
            ensure!(
                observed.rows
                    == [vec![TrinoValue::Integer(
                        (REQUEST_BYTES / SESSION_PROBE_DIVISOR) as i64
                    )]],
                "RESET did not restore the default BE's complete padding read: {:?}",
                observed.rows
            );
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&binding, true, deadline)?;
            assert_healthy_terminal(&terminal)?;
            let process = observer_process(context, DEFAULT_BACKEND, &reset_probe)?;
            let execution = terminal
                .execution_id
                .as_deref()
                .context("missing execution")?;
            let execution_field = format!("execution_id={execution}");
            let backend_field = format!("backend={process}");
            let log = context.handle().be_log_contents(DEFAULT_BACKEND)?;
            ensure!(
                log.lines().any(|line| {
                    line.contains(TASK_PREPARED_DOP)
                        && line
                            .split_whitespace()
                            .any(|field| field == execution_field)
                        && line.split_whitespace().any(|field| field == backend_field)
                }),
                "the BE with the derived limit never prepared the original RESET probe"
            );
            write_artifact(
                context,
                "node-query-limit-session-reset.json",
                &json!({
                    "backend_index": DEFAULT_BACKEND,
                    "backend_process": process.to_string(),
                    "configured_capacity_bytes": DEFAULT_BACKEND_CAPACITY,
                    "admin_limit_bytes": DEFAULT_LIMIT_BYTES,
                    "terminal": terminal_json(&terminal),
                }),
            )
        })();
        crate::scenarios::paimon::scan_statement_actor::combine(
            result,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&binding, deadline),
        )?;

        let header_probe = self.intent.take(REJECTIONS.len() + 2)?;
        let client = TrinoClient::new(ClientConfig {
            host: "127.0.0.1".into(),
            port: context.trino_port(),
            user: context.sql_user().into(),
            source: "novarocks-system-tests".into(),
        })?;
        let mut headers = session.session().clone();
        headers.properties.insert(PROPERTY.into(), "0B".into());
        observe_rejection(
            context,
            &header_probe,
            client.submit(&headers, &header_probe.sql, deadline)?,
            &ALL_BACKENDS,
            0,
            Some(0),
            "node-query-limit-http-zero.json",
        )
    }
}

fn observer_process(
    context: &mut ScenarioContext,
    backend: usize,
    selected: &SelectedStatement,
) -> Result<novarocks_types::BackendProcessId> {
    Ok(context
        .handle()
        .selected_execution_observation_binding(
            backend,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            Some(1),
        )?
        .context("missing selected BE process")?
        .process()?)
}

fn observe_rejection(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    pending: PendingStatement,
    backends: &[usize],
    expected_limit_bytes: u64,
    session_limit_bytes: Option<u64>,
    artifact: &str,
) -> Result<()> {
    let deadline = context.deadline();
    let cancel = pending.cancel_handle();
    let (pending, binding) = selected.arm_pending(context, pending, &selected.sql)?;
    let result = (|| -> Result<()> {
        let error = match pending.run(deadline) {
            Err(StatementFailure::Trino(error)) => error,
            Err(other) => return Err(other.into()),
            Ok((result, _)) => {
                anyhow::bail!("oversized read returned {} rows", result.rows.len())
            }
        };
        assert_node_query_memory_error(&error)?;
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&binding, false, deadline)?;
        assert_node_query_memory_terminal(&terminal, expected_limit_bytes)?;
        let process = match terminal.failure_site.as_ref() {
            Some(
                QueryLifecycleFailureSite::Task { identity, .. }
                | QueryLifecycleFailureSite::TaskControl { identity }
                | QueryLifecycleFailureSite::RootRead { root: identity },
            ) => identity.backend_process_id(),
            Some(QueryLifecycleFailureSite::Operation { participation, .. }) => {
                participation.backend_process_id()
            }
            Some(QueryLifecycleFailureSite::Backend { process }) => *process,
            site => anyhow::bail!("node memory failure omitted the BE process: {site:?}"),
        };
        let mut matched_backend = None;
        for &backend in backends {
            if observer_process(context, backend, selected)? == process {
                matched_backend = Some(backend);
                break;
            }
        }
        let backend = matched_backend.with_context(|| {
            format!(
                "node memory failure came from {process}, outside the selected BEs {backends:?}"
            )
        })?;
        let configured_capacity = (backend == DEFAULT_BACKEND).then_some(DEFAULT_BACKEND_CAPACITY);
        let admin_limit = ADMIN_LIMITS
            .get(backend)
            .map_or(DEFAULT_LIMIT_BYTES, |limit| limit * MIB);
        write_artifact(
            context,
            artifact,
            &json!({
                "backend_index": backend,
                "backend_process": process.to_string(),
                "configured_capacity_bytes": configured_capacity,
                "admin_limit_bytes": admin_limit,
                "statement_limit_bytes": session_limit_bytes,
                "terminal": terminal_json(&terminal),
            }),
        )
    })();
    let result = result.map_err(|primary| match cancel.delete(deadline) {
        Ok(()) => primary,
        Err(cleanup) => primary.context(format!("cancel original padding statement: {cleanup}")),
    });
    crate::scenarios::paimon::scan_statement_actor::combine(
        result,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&binding, deadline),
    )
}
