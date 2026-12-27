// SPDX-License-Identifier: Apache-2.0

use super::{
    BACKENDS, Context, QueryLifecycleFailureSite, Result, SelectedStatement, SqlIntentOwner,
    SqlSession, StatementSpec, TrinoValue, assert_healthy_terminal,
    assert_query_memory_per_node_error, assert_query_memory_per_node_terminal,
    await_resource_convergence, ensure, resource_snapshot, run_original_pending, terminal_json,
    write_artifact,
};
use crate::actors::sql::{PendingStatement, StatementFailure, expect_update_count};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use crate::scenario::{ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::scenarios::sql_execution_controls::MemorySchedule;
use crate::scenarios::static_catalog_placement::StaticRestCatalogs;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_cluster_harness::{
    TestClusterOwner, preconfigured_catalog::PreparedRoleCatalogDirectory,
};
use novarocks_dev_controls::{
    QueryLifecycleFaultKind,
    memory::{MemoryPoint, TaskHold},
};
use novarocks_observation_markers::{ObservationAction, TASK_PREPARED_DOP};
use novarocks_test_trino_client::{ClientConfig, StatementDetailView, TrinoClient, TrinoError};
use serde_json::json;
use std::{path::Path, time::Instant};

const MIB: u64 = 1024 * 1024;
const CATALOGS: [&str; BACKENDS] = ["memory_narrow", "memory_wide", "memory_default"];
const ADMIN_LIMITS: [u64; 2] = [64, 128];
const OVERRIDE: u64 = 96;
const INPUT_ROWS: usize = 136;
const REQUEST_BYTES: u64 = INPUT_ROWS as u64 * MIB;
const DEFAULT_BACKEND: usize = 2;
// The existing process memory resolver uses 90% of the absolute mem-limit.
const DEFAULT_PROCESS_LIMIT: u64 = 384 * MIB * 9 / 10;
const DEFAULT_LIMIT_BYTES: u64 = DEFAULT_PROCESS_LIMIT * 30 / 100;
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
pub(super) struct QueryMemoryLimitsPerNode {
    rest_catalogs: StaticRestCatalogs,
    intent: SqlIntentOwner,
}

fn read_width(backend: usize, statement_limit: Option<u64>, divisor: u64) -> String {
    let hint = statement_limit.map_or_else(String::new, |limit| {
        format!("WITH SESSION query_max_memory_per_node = '{limit}MB' ")
    });
    let catalog = CATALOGS[backend];
    format!("{hint}SELECT sum(length(rpad('x', width / {divisor}, 'x'))) FROM {catalog}.ns.input")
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

impl Scenario for QueryMemoryLimitsPerNode {
    fn memory_trial_inputs(&self) -> Result<Vec<(&'static str, u64)>> {
        // One full-width request may overlap a successful narrow read.
        Ok(vec![
            ("wide input", REQUEST_BYTES),
            ("concurrent read", REQUEST_BYTES / SESSION_PROBE_DIVISOR),
        ])
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.memory",
            secondary: &["sql.session"],
        }
    }

    fn name(&self) -> &'static str {
        "execution-failure/heterogeneous-query-memory-limits-per-node"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
        .with_workers(BACKENDS)
        .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
        .with_environment(DOCKER_ENVIRONMENT)
        .with_heavy(PRIVATE_REST)
        .with_observation(ScenarioObservation::Prelaunch("Task and query-work observations for the selected narrow and wide worker statements"))
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let catalogs = [
            self.rest_catalogs
                .catalog(root, deadline, CATALOGS[0], "memory-narrow")?,
            self.rest_catalogs
                .catalog(root, deadline, CATALOGS[1], "memory-wide")?,
            self.rest_catalogs.catalog(
                root,
                deadline,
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
                        "384M",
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
            observe_sql(read_width(0, Some(32), MIB), &[0]),
        ]);
        let mut schedule = MemorySchedule::default();
        schedule.tasks.insert(
            (0, 0),
            TaskHold {
                point: MemoryPoint::Input,
                reserve_bytes: 0,
            },
        );
        Ok(Some(self.intent.freeze_memory(
            statements,
            &schedule,
            None,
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
        let input = (1..=INPUT_ROWS)
            .map(|row| format!("({row}, {MIB})"))
            .collect::<Vec<_>>()
            .join(", ");
        for catalog in CATALOGS {
            session.execute(format!("CREATE SCHEMA {catalog}.ns"))?;
            session.execute(format!(
                "CREATE TABLE {catalog}.ns.input (row_no INTEGER, width BIGINT)"
            ))?;
            expect_update_count(
                &session.execute(format!("INSERT INTO {catalog}.ns.input VALUES {input}"))?,
                INPUT_ROWS as u64,
            )?;
        }
        crate::scenarios::warm_memory(
            context,
            &format!("{}.ns.input", CATALOGS[0]),
            "row_no",
            INPUT_ROWS as i64,
        )?;
        let baseline = resource_snapshot(context)?;
        for (slot, (backend, hint, expected)) in REJECTIONS.into_iter().enumerate() {
            let selected = self.intent.take(slot)?;
            let pending = session.submit(&selected.sql)?;
            let overlap = if slot == 0 {
                Some(self.intent.take(REJECTIONS.len() + 3)?)
            } else {
                None
            };
            observe_rejection(
                context,
                &selected,
                pending,
                &[backend],
                expected,
                hint.map(|value| value * MIB),
                &format!("query-memory-limit-per-node-{slot}.json"),
                overlap,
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

impl QueryMemoryLimitsPerNode {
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
            "query-memory-limit-per-node-session-set.json",
            None,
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
                "query-memory-limit-per-node-session-reset.json",
                &json!({
                    "backend_index": DEFAULT_BACKEND,
                    "worker_process": process.to_string(),
                    "configured_process_bound_bytes": DEFAULT_PROCESS_LIMIT,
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
            "query-memory-limit-per-node-http-zero.json",
            None,
        )
    }
}

fn observer_process(
    context: &mut ScenarioContext,
    backend: usize,
    selected: &SelectedStatement,
) -> Result<novarocks_cluster_types::WorkerProcessId> {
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
    overlap: Option<SelectedStatement>,
) -> Result<()> {
    let deadline = context.deadline();
    let cancel = pending.cancel_handle();
    let (pending, binding) = selected.arm_pending(context, pending, &selected.sql)?;
    let result = (|| -> Result<()> {
        let error = match overlap {
            Some(probe) => observe_overlapping_read(context, selected, pending, &probe)?,
            None => run_rejected_read(pending, deadline)?,
        };
        assert_query_memory_per_node_error(&error)?;
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&binding, false, deadline)?;
        assert_query_memory_per_node_terminal(&terminal, expected_limit_bytes)?;
        let process = match terminal.failure_site.as_ref() {
            Some(
                QueryLifecycleFailureSite::Task { identity, .. }
                | QueryLifecycleFailureSite::TaskControl { identity }
                | QueryLifecycleFailureSite::RootRead { root: identity },
            ) => identity.worker_process_id(),
            Some(QueryLifecycleFailureSite::Operation { node_execution, .. }) => {
                node_execution.worker_process_id()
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
        let process_bound = (backend == DEFAULT_BACKEND).then_some(DEFAULT_PROCESS_LIMIT);
        let admin_limit = ADMIN_LIMITS
            .get(backend)
            .map_or(DEFAULT_LIMIT_BYTES, |limit| limit * MIB);
        write_artifact(
            context,
            artifact,
            &json!({
                "backend_index": backend,
                "worker_process": process.to_string(),
                "configured_process_bound_bytes": process_bound,
                "admin_limit_bytes": admin_limit,
                "statement_limit_bytes": session_limit_bytes,
                "wire_error": {"errorCode": error.error_code, "errorName": error.error_name, "errorType": error.error_type, "message": error.message},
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

fn run_rejected_read(pending: PendingStatement, deadline: Instant) -> Result<TrinoError> {
    match pending.run(deadline) {
        Err(StatementFailure::Trino(error)) => Ok(error),
        Err(other) => Err(other.into()),
        Ok((result, _)) => anyhow::bail!("oversized read returned {} rows", result.rows.len()),
    }
}

fn has_live_memory(snapshot: &serde_json::Value) -> bool {
    snapshot["state"] == "RUNNING"
        && snapshot["queryStats"]["userMemoryReservation"]
            .as_str()
            .and_then(|value| value.strip_suffix('B'))
            .and_then(|bytes| bytes.parse::<u64>().ok())
            .is_some_and(|bytes| bytes > 0)
}

fn observe_overlapping_read(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    pending: PendingStatement,
    probe: &SelectedStatement,
) -> Result<TrinoError> {
    use crate::scenarios::paimon::scan_statement_actor::combine;

    let deadline = context.deadline();
    let action = QueryLifecycleFaultKind::TaskMemoryHold.as_str();
    let detail = pending
        .submission_observation()
        .detail
        .cloned()
        .context("pressure query omitted infoUri")?;
    let cancel = pending.cancel_handle();
    std::thread::scope(|scope| -> Result<_> {
        let pressure = scope.spawn(move || run_rejected_read(pending, deadline));
        let observed = (|| -> Result<_> {
            let read_pressure = || -> Result<serde_json::Value> {
                let response =
                    detail
                        .get(StatementDetailView::Full, deadline)
                        .map_err(|error| {
                            anyhow::anyhow!("read original pressure query detail: {error:?}")
                        })?;
                Ok(serde_json::from_slice(&response)?)
            };
            let before = loop {
                let snapshot = read_pressure()?;
                if context.handle().selected_query_lifecycle_fault_hit(
                    0,
                    action,
                    &selected.token,
                )? && has_live_memory(&snapshot)
                {
                    break snapshot;
                }
                ensure!(
                    !pressure.is_finished(),
                    "pressure query exited before live memory was observed"
                );
                std::thread::sleep(
                    context
                        .remaining("observe pressure query memory")?
                        .min(std::time::Duration::from_millis(20)),
                );
            };
            context.paired_work("heterogeneous", || {
                ensure!(
                    !pressure.is_finished() && has_live_memory(&read_pressure()?),
                    "lost original active query"
                );
                Ok(())
            })?;
            let backend = observer_process(context, 0, selected)?;
            let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
            let probe_pending = session.submit(&probe.sql)?;
            let probe_query_id = probe_pending.query_id.clone();
            ensure!(
                probe_query_id != detail.query_id(),
                "independent read reused the pressure query ID"
            );
            let probe_cancel = probe_pending.cancel_handle();
            let (probe_pending, binding) = probe.arm_pending(context, probe_pending, &probe.sql)?;
            let primary = (|| -> Result<_> {
                let rows = run_original_pending(&mut session, probe_pending, deadline)?;
                ensure!(
                    rows.rows == [vec![TrinoValue::Integer(INPUT_ROWS as i64)]],
                    "wrong overlapping read rows: {:?}",
                    rows.rows
                );
                let after = read_pressure()?;
                ensure!(
                    !pressure.is_finished() && has_live_memory(&after),
                    "pressure query exited before the independent read completed"
                );
                let terminal = context
                    .handle()
                    .await_query_lifecycle_statement_observation(&binding, true, deadline)?;
                assert_healthy_terminal(&terminal)?;
                ensure!(
                    observer_process(context, 0, probe)? == backend,
                    "overlapping read selected a different Worker"
                );
                let log = context.handle().be_log_contents(0)?;
                let probe_execution = terminal
                    .execution_id
                    .as_deref()
                    .context("probe execution identity missing")?;
                ensure!(
                    log.lines().any(|line| line.contains(TASK_PREPARED_DOP)
                        && line.split_whitespace().any(
                            |part| part.strip_prefix("execution_id=") == Some(probe_execution)
                        )),
                    "the overlapping read did not prepare a Task on the pressure Worker's process"
                );
                write_artifact(
                    context,
                    "query-memory-limit-per-node-overlap.json",
                    &json!({
                        "pressure_query": detail.query_id(),
                        "probe_query": probe_query_id,
                        "worker_process": backend.to_string(),
                        "pressure_before_probe": before,
                        "pressure_after_probe": after,
                        "probe_rows": INPUT_ROWS,
                        "probe_terminal": terminal_json(&terminal),
                    }),
                )
            })();
            let primary = primary.map_err(|error| match probe_cancel.delete(deadline) {
                Ok(()) => error,
                Err(cleanup) => error.context(format!("cancel overlapping read: {cleanup}")),
            });
            combine(
                primary,
                context
                    .handle()
                    .drain_query_lifecycle_statement_binding(&binding, deadline),
            )
        })();
        let observed = combine(
            observed,
            context
                .handle()
                .end_selected_query_lifecycle_fault(0, action, &selected.token),
        );
        let observed = observed.map_err(|error| match cancel.delete(deadline) {
            Ok(()) => error,
            Err(cleanup) => error.context(format!(
                "cancel pressure query after overlap failure: {cleanup}"
            )),
        });
        let pressure = pressure
            .join()
            .map_err(|_| anyhow::anyhow!("pressure query reader panicked"))
            .and_then(|result| result);
        match observed {
            Ok(()) => pressure,
            Err(error) => combine(Err(error), pressure.map(|_| ())),
        }
    })
}
