#[path = "storage_control_plan.rs"]
mod storage_control_plan;

#[path = "connector_scan_metrics.rs"]
mod scan_metrics;

#[path = "connector_control_plan.rs"]
pub(super) mod connector_control_plan;

use super::declarations::{CONNECTOR_FIXTURE, DOCKER_ENVIRONMENT, PRIVATE_REST};
use super::statement_usage::{self, Check};
use crate::scenario::{ScenarioFixture, ScenarioObservation};
pub(super) use connector_control_plan::with_cleanup;
use connector_control_plan::{
    FAILURE, GRPC, HOLD, LIFECYCLE, MATERIAL, READER, Recipe, Spec, count_sql, held_sql,
    materialized_inserts, sum_sql, summary_sql,
};

fn observe_reader(sql: String) -> Spec {
    Spec::observed(sql, &[READER])
}

use super::mv_uea7::{install_role_local_catalogs, require_preconfigured_catalog};
use super::static_catalog_placement::StaticRestCatalogs;
use novarocks_cluster_harness::{RoleFile, RoleTarget};

use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::isolated_iceberg_rest::{
    IsolatedIcebergRestEndpoints, IsolatedIcebergRestFixture, LocalWarehouseRestFixture,
    LoopbackS3RestStorage,
};
use novarocks_cluster_harness::loopback_s3::{
    LoopbackS3Config, LoopbackS3Fixture, LoopbackS3Object, LoopbackS3Request,
};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_cluster_harness::vended_rest_catalog::{
    VendedMutationRequest, VendedRefreshBehavior, VendedRefreshTarget, VendedReplacementAnswer,
    VendedResponseReplacement, VendedRestCatalogConfig, VendedRestCatalogFixture,
    VendedS3Credential, VendedTableCommitResponseBehavior,
};
use novarocks_cluster_harness::{
    CrossProcessChildEnvironment, CrossProcessConfigOverlay, QueryExecutionResourceSnapshot,
    RpcTrustFixture, TestClusterOwner,
};
use novarocks_secret::SecretValue;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::path::Path;
use std::sync::Mutex;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const CONNECTOR_READER_OPEN: &str = novarocks_observation_markers::CONNECTOR_UNIT_READER_OPEN;
/// The task protocol's abort marker, emitted where the abort actually
/// applied. It replaces `NOVAROCKS_QUERY_LIFECYCLE_ABORT`, which only the
/// retired chain emits and which a production query no longer reaches.
const NODE_EXECUTION_ABORT_APPLIED: &str =
    novarocks_observation_markers::NODE_EXECUTION_ABORT_APPLIED;
const VENDED_BEARER_ENV: &str = "NOVAROCKS_VENDED_REST_BEARER";
const VENDED_COORDINATOR_BEARER: &str = "novarocks-vending-coordinator";
const VENDED_READ_WRITE_CATALOG: &str = "vended_rest_catalog";
const VENDED_WRITE_OUTCOME_CATALOG: &str = "vended_write_outcome_catalog";
const VENDED_REFRESH_CATALOG: &str = "vended_refresh_catalog";
const VENDED_TARGET_CATALOG: &str = "vended_target_catalog";
const VENDED_FAULT_CATALOG: &str = "cad2_vended_catalog";
const VENDED_FAULT_SETUP_CATALOG: &str = "cad2_setup_catalog";
/// The execution node's own catalog identity (CAD-1 D1).
///
/// It is a different reference from the coordinator's, which is the point: the
/// two roles must never share a principal, and the configuration layer refuses
/// a deployment where they do.
/// A Backend is about to build at least one catalog runtime for one attempt.
///
/// The task protocol's successor of `NOVAROCKS_CATALOG_LOADING`, and the only
/// point at which a cold install is observably in flight: the install runs
/// inside the establish that carries the catalog bindings, not in a background
/// pass with its own Loading/Ready progression.
const CATALOG_INSTALL_STARTED: &str = novarocks_observation_markers::CATALOG_INSTALL_STARTED;
/// One selected Backend's cold install was failed by the runner's trigger.
const CATALOG_INSTALL_FAILED: &str = novarocks_observation_markers::CATALOG_INSTALL_FAILED;
/// A connector bind produced one catalog runtime. Protocol-neutral and live:
/// it is emitted by the catalog manager's factory set, which both the retired
/// chain and the task protocol drive, and it is the fact "this catalog is
/// usable here" actually consists of.
const CATALOG_RUNTIME_MATERIALIZED: &str =
    novarocks_observation_markers::CATALOG_RUNTIME_MATERIALIZED;
/// One task was admitted on a Backend. The successor of
/// `NOVAROCKS_CATALOG_STAGE_ADMITTED` for ordering claims: a task is the
/// smallest thing a Backend admits, and it cannot exist before the establish
/// that installed its context's catalogs returned.
const TASK_CREATE_APPLIED: &str = novarocks_observation_markers::TASK_CREATE_APPLIED;
/// The task protocol's establish acknowledgement drop, and the marker its
/// claim prints. It replaces the retired `InitAck` drop: `NodeExecutionCreationHeader`
/// is where a query's catalog bindings cross the boundary, so it is the
/// operation whose lost answer could make one Backend install twice.
const NODE_EXECUTION_HEADER_ACK_DROP: &str = "node-execution-creation-header-ack-drop";
const NODE_EXECUTION_HEADER_ACK_DROPPED_MARKER: &str =
    novarocks_observation_markers::NODE_EXECUTION_HEADER_ACK_DROPPED;
/// The one Backend the injected catalog-install failure and the dropped
/// establish acknowledgement are armed on.
///
/// A Backend index, never a count: it is fixed so the scenario can name the
/// process its evidence must come from, and nothing here assumes how many
/// Backends a plan reaches.
const CATALOG_FAILURE_BACKEND: usize = 1;
use novarocks_observation_markers::{
    CONNECTOR_PAGE_SOURCE_CLOSE, CONNECTOR_PAGE_SOURCE_OPEN, TASK_SPLIT_ASSIGNMENT_ACCEPTED,
    TASK_SPLIT_NO_MORE,
};
const CONNECTOR_READER_CLOSE: &str = novarocks_observation_markers::CONNECTOR_UNIT_READER_CLOSE;
const MANAGER_FILES: &str = "cache-manager.config-files";

pub(super) mod cache_affinity;

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    let mut scenarios: Vec<Box<dyn Scenario>> = vec![
        Box::new(DistributedReaderCancel::default()),
        Box::new(DistributedReaderKillConnection::default()),
        Box::new(CatalogFeRestartCache::default()),
        Box::new(CatalogReadyLifecycle::default()),
        Box::new(CatalogReadWriteRuntime::default()),
        Box::new(VendedRestReadWritePem::default()),
        Box::new(VendedRestRefreshPem::default()),
        Box::new(VendedCredentialFaultPem::new(
            VendedCredentialFault::TargetedDeadline,
        )),
        Box::new(VendedCredentialFaultPem::new(
            VendedCredentialFault::LateClose,
        )),
        Box::new(VendedCredentialFaultPem::new(
            VendedCredentialFault::Unreachable,
        )),
        Box::new(VendedRestWriteOutcomePem::default()),
        Box::new(VendedRestPostPublishAnswerPem::new(
            PostPublishAnswerCase::InsertNotFound,
        )),
        Box::new(VendedRestPostPublishAnswerPem::new(
            PostPublishAnswerCase::InsertBadRequest,
        )),
        Box::new(VendedRestPostPublishAnswerPem::new(
            PostPublishAnswerCase::CreateDatabaseNotFound,
        )),
        Box::new(CatalogVersionDrain::default()),
        Box::new(StaticCredentialGeneration::default()),
        Box::new(AccessDomainCacheIsolation::default()),
        Box::new(PredicatePageIndexPruning),
        Box::new(StaticPageIndexDefaults::default()),
        Box::new(IcebergScanData::default()),
        Box::new(MultiSplitDop::default()),
    ];
    scenarios.extend(cache_affinity::scenarios());
    scenarios
}

/// A D00 correctness receipt for real Iceberg splits at two requested driver
/// widths. It does not time queries or stand in for performance evidence.
#[derive(Default)]
struct MultiSplitDop {
    controls: connector_control_plan::Owner,
}

#[derive(Serialize)]
struct Uea5dDopObservation {
    requested_dop: i32,
    rows: (i64, i64),
    backend_markers: Vec<Vec<String>>,
}

impl MultiSplitDop {
    fn control_recipe() -> Recipe {
        Recipe::statements(
            (0..3)
                .map(|_| {
                    Spec::observed(
                        summary_sql("uea5d_dop_catalog", "uea5d_dop_db", "uea5d_dop_data"),
                        &[READER, GRPC],
                    )
                    .with_split_windows()
                })
                .chain(std::iter::once(Spec::observed(
                    super::result_delivery_progress::SCAN_SQL.to_string(),
                    &[READER, GRPC],
                )))
                .collect(),
        )
    }
}

impl Scenario for MultiSplitDop {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("scan.parallelism")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        statement_usage::declare(
            crate::scenario::ScenarioDeclaration::container(file!())
                .with_workers(ACCEPTANCE_WORKERS)
                .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
                .with_environment(DOCKER_ENVIRONMENT)
                .with_heavy(PRIVATE_REST)
                .with_observation(ScenarioObservation::Prelaunch(
                    "reader and versioned Task usage for each DOP statement",
                )),
        )
    }

    fn name(&self) -> &'static str {
        "scan/multi-split-dop"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = connector_control_plan::launch_config();
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "task.max-drivers-per-task",
            "4",
        );
        for key in [
            "task.max-local-exchange-buffer-size",
            "sink.max-buffer-size",
            "exchange.max-buffer-size",
        ] {
            launch
                .config_overlay
                .set(RoleTarget::AllBe, RoleFile::Config, key, "128kB");
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            const CATALOG: &str = "uea5d_dop_catalog";
            const DATABASE: &str = "uea5d_dop_db";
            const TABLE: &str = "uea5d_dop_data";
            let warehouse = create_warehouse(context, "uea5d-multi-split-dop")?;
            context.action("create three independent Iceberg data files for UEA-5D DOP reads");
            create_catalog_table_and_data(&mut control, CATALOG, DATABASE, TABLE, &warehouse)?;

            let mut observations = Vec::new();
            for (index, dop) in [1, 4].into_iter().enumerate() {
                control
                    .execute(format!("SET SESSION task_concurrency = {dop}"))
                    .map(|_| ())
                    .with_context(|| format!("select requested read DOP {dop}"))?;
                let before = backend_log_snapshots(context)?;
                context.action(format!(
                    "read three Iceberg splits with requested DOP {dop}"
                ));
                let selected = self.controls.take(index)?;
                let rows: Vec<(i64, i64)> = connector_control_plan::query(
                    context,
                    &selected,
                    &mut control,
                    &format!("SELECT count(*), sum(v) FROM {CATALOG}.{DATABASE}.{TABLE}"),
                )
                .and_then(|result| connector_integer_pairs(result).map_err(anyhow::Error::from))
                .with_context(|| format!("read UEA-5D multi-split fixture at DOP {dop}"))?;
                ensure!(
                    rows == [(300_000, 45_000_150_000)],
                    "DOP {dop} connector read returned {rows:?}, expected count and sum"
                );

                let logs = wait_for_backend_logs_while(
                    context,
                    &format!("observe DOP {dop} split completion on multiple backends"),
                    None,
                    |logs| {
                        let added = appended_since(logs, &before, "UEA-5D DOP read")?;
                        let added = added
                            .iter()
                            .map(|log| (*log).to_owned())
                            .collect::<Vec<_>>();
                        Ok(assert_connector_split_evidence(&added).is_ok())
                    },
                )?;
                let added = appended_since(&logs, &before, "UEA-5D DOP read")?
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                assert_connector_split_evidence(&added)?;
                let actual_dop_marker = format!("dop={dop}");
                ensure!(
                    added.iter().any(|log| {
                        let scan_instances = log
                            .lines()
                            .filter(|line| line.contains(TASK_SPLIT_ASSIGNMENT_ACCEPTED))
                            .filter_map(|line| line.split_once("task_key=").map(|(_, rest)| rest))
                            .filter_map(|rest| rest.split_whitespace().next())
                            .collect::<Vec<_>>();
                        log.lines().any(|line| {
                            line.contains(novarocks_observation_markers::TASK_PREPARED_DOP)
                                && line.contains(&actual_dop_marker)
                                && scan_instances
                                    .iter()
                                    .any(|instance| line.contains(&format!("task_key={instance} ")))
                        })
                    }),
                    "DOP {dop} read produced no split-owning prepared task with {actual_dop_marker}"
                );
                super::iceberg_large_read::verify_dop(context, &selected.statement, &added, dop)?;
                statement_usage::verify(context, &selected.statement.token, Check::Scan)?;
                observations.push(Uea5dDopObservation {
                    requested_dop: dop,
                    rows: rows[0],
                    backend_markers: added
                        .iter()
                        .map(|log| {
                            log.lines()
                                .filter(|line| {
                                    line.contains(TASK_SPLIT_ASSIGNMENT_ACCEPTED)
                                        || line.contains(TASK_SPLIT_NO_MORE)
                                        || line.contains(CONNECTOR_PAGE_SOURCE_OPEN)
                                        || line.contains(CONNECTOR_PAGE_SOURCE_CLOSE)
                                        || line.contains(
                                            novarocks_observation_markers::TASK_PREPARED_DOP,
                                        )
                                })
                                .map(str::to_owned)
                                .collect()
                        })
                        .collect(),
                });
            }
            std::fs::write(
                context.scenario_root().join("uea5d-multi-split-dop.json"),
                serde_json::to_vec_pretty(&observations)?,
            )
            .context("persist exact UEA-5D multi-split DOP observations")?;
            // Keep this extra scan outside both controlled Task log windows.
            let profile = control
                .execute(format!(
                    "EXPLAIN ANALYZE VERBOSE {}",
                    sum_sql(CATALOG, DATABASE, TABLE)
                ))
                .and_then(connector_text_rows)?
                .join("\n");
            assert_positive_profile_counter(&profile, "ConnectorFileRowGroupsRead")?;
            ensure!(
                profile.lines().map(str::trim).any(|line| {
                    line.strip_prefix("bytesReadFromCache=0B, bytesReadExternally=")
                        .and_then(|value| value.strip_suffix('B'))
                        .and_then(|value| value.parse::<u64>().ok())
                        .is_some_and(|n| n > 0)
                }),
                "unconfigured scan did not read directly: {profile}"
            );
            extend_scan_input(&mut control, CATALOG, DATABASE, TABLE)?;
            let query = summary_sql(CATALOG, DATABASE, TABLE);
            control.execute("SET SESSION task_concurrency = 1")?;
            control.execute("SET SESSION max_drivers_per_task = 4")?;
            let selected = self.controls.take(2)?;
            let before = backend_log_snapshots(context)?;
            let rows = connector_integer_pairs(connector_control_plan::query(
                context,
                &selected,
                &mut control,
                &query,
            )?)?;
            ensure!(
                rows == [(1_200_000, 720_000_600_000)],
                "unexpected multi-reader result {rows:?}"
            );
            let logs = backend_log_snapshots(context)?;
            let added = appended_since(&logs, &before, "overlapping readers")?
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            assert_connector_split_evidence(&added)?;
            ensure!(
                all_readers_overlapped(&added, CATALOG),
                "missing two distinct reader deliveries on a single scan per Worker"
            );
            super::iceberg_large_read::verify_dop(context, &selected.statement, &added, 1)?;
            statement_usage::verify(context, &selected.statement.token, Check::Scan)?;
            for (compute, requested, scan) in [(1, 8, 4), (4, 1, 1)] {
                control.execute(format!("SET SESSION task_concurrency = {compute}"))?;
                control.execute(format!("SET SESSION max_drivers_per_task = {requested}"))?;
                let profile = static_catalog_profile(&mut control, &query)?;
                let tasks = profile
                    .lines()
                    .filter(|line| line.contains("ScanParallelism:"))
                    .collect::<Vec<_>>();
                ensure!(
                    tasks.len() >= ACCEPTANCE_WORKERS,
                    "missing per-Task scan observations: {profile}"
                );
                for line in tasks {
                    for (name, expected) in [
                        ("ConnectorScanWidth", scan),
                        ("ConnectorComputeWidth", compute),
                        ("ConnectorDriverThreads", 4),
                        ("ConnectorTaskLimit", scan),
                        ("ConnectorSessionScanLimit", requested),
                        ("ConnectorSessionConcurrency", compute),
                        ("ConnectorWorkerScanLimit", 4),
                    ] {
                        ensure!(
                            line.split_whitespace()
                                .any(|v| v == format!("{name}={expected}")),
                            "incorrect scan settings: {line}"
                        );
                    }
                    if scan == 1 {
                        ensure!(
                            line.contains("ConnectorTaskPeakActiveSplits=1"),
                            "scan exceeded the Task limit: {line}"
                        );
                    }
                }
                std::fs::write(
                    context
                        .scenario_root()
                        .join(format!("scan-s{scan}-d{compute}.txt")),
                    profile,
                )?;
            }
            control.execute("RESET SESSION max_drivers_per_task")?;
            control.execute("RESET SESSION task_concurrency")?;
            super::result_delivery_progress::verify_paused_scan(
                context,
                &self.controls.take(3)?,
                &mut control,
            )?;
            await_resource_convergence(context, &baseline, "UEA-5D multi-split DOP reads")?;
            let logs = backend_log_snapshots(context)?;
            check_worker_pools(context, &logs)?;
            Ok(())
        })()
    }
}

/// Proves a connector read works on the real 1FE+3BE topology, and that
/// its splits are delivered at runtime rather than frozen into the plan.
///
/// A correct result alone would not show that: a single backend reading every
/// file would produce exactly the same rows. The evidence that distinguishes
/// the two is which processes accepted split assignments.
#[derive(Default)]
struct IcebergScanData {
    cache: Mutex<Option<tempfile::TempDir>>,
    controls: connector_control_plan::Owner,
}

impl IcebergScanData {
    fn control_recipe() -> Recipe {
        let mut specs = vec![
            Spec::observed(
                count_sql("typed_read_catalog", "typed_read_db", "typed_read_data"),
                &[READER, GRPC],
            ),
            Spec::observed(
                sum_sql("typed_read_catalog", "typed_read_db", "typed_read_data"),
                &[READER, GRPC],
            ),
        ];
        specs.extend(scan_metrics::specs());
        Recipe::statements(specs)
    }
}

impl Scenario for IcebergScanData {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.read")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        let mut declaration = crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader and Task protocol for the Iceberg scan",
            ));
        use novarocks_test_functional_catalog::InputKind;
        for (file, kind) in [
            (
                "src/scenarios/connector_scan_metrics.rs",
                InputKind::Container,
            ),
            ("src/scenarios/trino_protocol.rs", InputKind::Container),
            (
                "src/scenarios/trino_protocol/query_observation.rs",
                InputKind::Container,
            ),
            (
                "src/scenarios/connector_control_plan.rs",
                InputKind::Container,
            ),
            (
                "src/scenarios/sql_execution_controls.rs",
                InputKind::Container,
            ),
        ] {
            declaration
                .owned_inputs
                .push(crate::scenario::definition_input(file, kind));
        }
        declaration
    }

    fn name(&self) -> &'static str {
        "connector/iceberg-scan-data"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config(&self, scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = connector_control_plan::launch_config();
        let directory = tempfile::tempdir_in(scenario_root)?;
        apply_reader_cache(directory.path(), &mut launch.config_overlay)?;
        cache_affinity::disable_preference(&mut launch.config_overlay);
        *self
            .cache
            .lock()
            .map_err(|_| anyhow::anyhow!("scan cache lock poisoned"))? = Some(directory);
        scan_metrics::policy(scenario_root, &mut launch)?;
        Ok(launch)
    }

    fn teardown(&self) -> Result<()> {
        if let Some(cache) = self
            .cache
            .lock()
            .map_err(|_| anyhow::anyhow!("scan cache lock poisoned"))?
            .take()
        {
            cache.close()?;
        }
        Ok(())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            const CATALOG: &str = "typed_read_catalog";
            const DATABASE: &str = "typed_read_db";
            const TABLE: &str = "typed_read_data";
            let warehouse = create_warehouse(context, "iceberg-scan-data")?;

            check_disk_managers(context)?;
            let direct = "typed_read_uncached";
            for (catalog, enabled) in [(CATALOG, true), (direct, false)] {
                let create = local_rest_catalog_sql(catalog, &warehouse);
                let options = create.strip_suffix(')').context("catalog options")?;
                control.execute(format!(r#"{options}, "iceberg.metadata-cache.enabled" = '{enabled}', "fs.cache.enabled" = '{enabled}')"#))?;
            }
            // The same three files are visible through both development catalogs.
            create_table_and_data(&mut control, CATALOG, DATABASE, TABLE)?;
            let query = sum_sql(CATALOG, DATABASE, TABLE);
            scan_metrics::warm(context, &self.controls, CATALOG)?;
            let counted_query = count_sql(CATALOG, DATABASE, TABLE);
            context.action("read every row through the connector stack");
            let counted: Vec<i64> = connector_control_plan::query(
                context,
                &self.controls.take(0)?,
                &mut control,
                &counted_query,
            )
            .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))
            .context("count rows through the connector read")?;
            if counted != [300_000] {
                bail!("connector read returned {counted:?} rows, expected [300000]");
            }
            // A count alone can be right while the values are not; the sum pins
            // which rows were read, not just how many.
            let summed: Vec<i64> = connector_control_plan::query(
                context,
                &self.controls.take(1)?,
                &mut control,
                &query,
            )
            .and_then(|rows| connector_bigint_rows(rows).map_err(anyhow::Error::from))
            .context("sum values through the connector read")?;
            if summed != [45_000_150_000] {
                bail!("connector read summed {summed:?}, expected [45000150000]");
            }

            scan_metrics::verify(context, &self.controls)?;

            for manager in ["memory", "alluxio"] {
                ensure!(
                    scan_metrics::metadata(context, direct, manager)? == (0, 0, 0),
                    "disabled metadata reads entered {manager}"
                );
            }
            context.action("assert splits reached more than one backend process");
            let logs =
                wait_for_backend_logs(context, "observe connector split assignments", |logs| {
                    logs.iter()
                        .filter(|log| log.contains(TASK_SPLIT_ASSIGNMENT_ACCEPTED))
                        .count()
                        >= 2
                })?;
            assert_connector_split_evidence(&logs)?;

            context.action("compare file columns to the private warehouse");
            let files = control.execute(format!(
                r#"SELECT "$path", CAST(round(to_unixtime("$file_modified_time") * 1000) AS BIGINT), count(*)
                   FROM {direct}.{DATABASE}.{TABLE} GROUP BY 1, 2"#,
            ))?;
            ensure!(files.rows.len() == 3, "expected one group per input file");
            let mut observed = std::collections::BTreeSet::new();
            for row in files.rows {
                let [
                    TrinoValue::Text(uri),
                    TrinoValue::Integer(millis),
                    TrinoValue::Integer(100_000),
                ] = row.as_slice()
                else {
                    bail!("unexpected file group {row:?}");
                };
                let path = reqwest::Url::parse(uri)?
                    .to_file_path()
                    .map_err(|_| anyhow::anyhow!("expected private data file"))?
                    .canonicalize()?;
                ensure!(
                    path.starts_with(warehouse.warehouse_path()),
                    "data file outside private warehouse"
                );
                let modified = path
                    .metadata()?
                    .modified()?
                    .duration_since(std::time::UNIX_EPOCH)?;
                ensure!(
                    i64::try_from(modified.as_millis())? == *millis,
                    "modification time mismatch for {uri}"
                );
                ensure!(observed.insert(path), "duplicate file {uri}");
            }

            await_resource_convergence(context, &baseline, "connector read")?;
            check_worker_pools(context, &logs)?;
            Ok(())
        })()
    }
}

pub(super) fn worker_memory_sample(text: &str, name: &str) -> Result<Option<i64>> {
    let mut rows = text.lines().filter_map(|line| {
        let (key, value) = line.split_once(' ')?;
        (key.split('{').next() == Some(name)).then_some(value)
    });
    let value = rows.next().map(str::parse::<i64>).transpose()?;
    ensure!(rows.next().is_none(), "duplicate Worker sample {name}");
    Ok(value)
}

fn check_worker_pool(
    worker: &serde_json::Value,
    index: usize,
    visible: u64,
    pool: u64,
) -> Result<()> {
    use crate::scenario::{effective_property, effective_unsigned};
    // The fixture inherits the percentage mem-limit. Apply its configured
    // percentage and the process soft limit separately, rounding at each step.
    let percent = effective_property(worker, "novarocks.runtime.mem-limit")?["value"]["text"]
        .as_str()
        .and_then(|value| value.strip_suffix('%'))
        .context("expected a percentage process memory limit")?
        .parse::<u64>()?;
    let configured = ((percent as f64 / 100.0) * visible as f64) as u64;
    let process = ((configured as f64 * 0.9) as u64).min(visible);
    let headroom = effective_unsigned(worker, "memory.heap-headroom-per-node")?;
    let reported_pool =
        effective_unsigned(worker, "novarocks.effective.memory.pool-capacity-bytes")?;
    ensure!(
        pool == reported_pool && process.checked_sub(headroom) == Some(pool),
        "BE[{index}] pool={pool}, prepared={reported_pool}, process={process}, headroom={headroom}"
    );
    Ok(())
}

/// Disk capacity is independent of the query pool, including on idle workers.
fn check_worker_pools(context: &mut ScenarioContext, logs: &[String]) -> Result<()> {
    let evidence: serde_json::Value =
        serde_json::from_slice(context.effective_launch_config_evidence().artifact_bytes())?;
    let workers = evidence["semantics"]["roles"]
        .as_array()
        .context("missing role inventory")?
        .iter()
        .filter(|role| role["role"] == "worker")
        .collect::<Vec<_>>();
    let count = context.handle().be_count();
    ensure!(
        workers.len() == count && logs.len() == count,
        "worker inventory differs from the live cluster"
    );
    for (index, log) in logs.iter().enumerate() {
        let worker = workers
            .iter()
            .find(|role| role["backend_index"] == index)
            .with_context(|| format!("missing configuration for BE[{index}]"))?;
        let text = context.handle().worker_metrics_text(index)?;
        let sample = |name: &str| {
            worker_memory_sample(&text, name).with_context(|| format!("read BE[{index}] {name}"))
        };
        let unsigned = |name: &str| -> Result<u64> {
            let value =
                sample(name)?.with_context(|| format!("missing BE[{index}] sample {name}"))?;
            u64::try_from(value).with_context(|| format!("negative BE[{index}] sample {name}"))
        };
        let pool = unsigned("novarocks_memory_pool_capacity_bytes")?;
        let accounted =
            sample("novarocks_memory_pool_accounted_bytes")?.context("missing pool accounting")?;
        let residual =
            sample("novarocks_memory_pool_residual_bytes")?.context("missing pool residual")?;
        let splits = log.matches(TASK_SPLIT_ASSIGNMENT_ACCEPTED).count();
        context.action(format!(
            "BE[{index}] split_assignments={splits} pool={pool} accounted={accounted} residual={residual}"
        ));

        check_worker_pool(
            worker,
            index,
            unsigned("novarocks_process_visible_memory_bytes")?,
            pool,
        )?;
    }
    Ok(())
}

/// Every backend that accepted a split must have opened a page source for it
/// and closed it, and must have been told the assignment is terminal.
///
/// Counting opens against closes is what separates "read and released" from
/// "read and leaked"; counting accepted backends is what separates a
/// distributed read from one backend doing all of it.
fn assert_connector_split_evidence(logs: &[String]) -> Result<()> {
    let mut accepting_backends = 0_usize;
    for (index, log) in logs.iter().enumerate() {
        let accepted = log.matches(TASK_SPLIT_ASSIGNMENT_ACCEPTED).count();
        if accepted == 0 {
            continue;
        }
        accepting_backends += 1;
        if !log.contains(TASK_SPLIT_NO_MORE) {
            bail!(
                "BE[{index}] accepted {accepted} split assignments but was never told the \
                 assignment is terminal, so its scan could still be waiting"
            );
        }
        let opens = log.matches(CONNECTOR_PAGE_SOURCE_OPEN).count();
        let closes = log.matches(CONNECTOR_PAGE_SOURCE_CLOSE).count();
        if opens == 0 {
            bail!(
                "BE[{index}] accepted {accepted} split assignments and opened no page source: \
                 the splits arrived and were never read"
            );
        }
        if opens != closes {
            bail!("BE[{index}] opened {opens} page sources and closed {closes}");
        }
    }
    if accepting_backends < 2 {
        bail!(
            "only {accepting_backends} backend accepted a split assignment; a read served by one \
             backend cannot show that assignment is distributed at runtime"
        );
    }
    Ok(())
}

#[derive(Default)]
struct DistributedReaderCancel {
    controls: connector_control_plan::Owner,
}

impl DistributedReaderCancel {
    fn control_recipe() -> Recipe {
        Recipe::statements(vec![Spec::observed(
            held_sql(
                "connector_cancel_catalog",
                "connector_cancel_db",
                "connector_cancel_data",
            ),
            &[READER, GRPC],
        )])
    }
}

impl Scenario for DistributedReaderCancel {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.cancel")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        statement_usage::declare(
            crate::scenario::ScenarioDeclaration::container(file!())
                .with_workers(ACCEPTANCE_WORKERS)
                .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
                .with_environment(DOCKER_ENVIRONMENT)
                .with_observation(ScenarioObservation::Prelaunch(
                    "reader and versioned Task usage before and after cancellation",
                )),
        )
    }

    fn name(&self) -> &'static str {
        "connector/distributed-reader-cancel"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(connector_control_plan::launch_config())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            let warehouse = create_warehouse(context, "distributed-reader-cancel")?;
            context
                .action("create twelve independent data files for overlapping reader cancellation");
            create_catalog_table_and_data(
                &mut control,
                "connector_cancel_catalog",
                "connector_cancel_db",
                "connector_cancel_data",
                &warehouse,
            )?;

            extend_scan_input(
                &mut control,
                "connector_cancel_catalog",
                "connector_cancel_db",
                "connector_cancel_data",
            )?;
            context.action("start a distributed read that retains connector readers");
            let baseline_logs = backend_log_snapshots(context)?;
            let selected = self.controls.take(0)?;
            let owned =
                connector_control_plan::Reader::start(context, &selected, &user, port, None)?;
            let target = &owned.read;
            let phase = (|| -> Result<()> {
                let client_query_id = target
                    .ready
                    .recv_timeout(context.remaining("receive connector read connection id")?)
                    .context("connector read terminated before publishing its connection id")?;
                ensure!(
                    client_query_id == owned.client_query_id,
                    "reader ready changed the original Pending query identity"
                );

                wait_for_backend_logs_while(
                    context,
                    "observe overlapping split deliveries before cancellation",
                    Some(AwaitedRead::new(target, "the connector read")),
                    |logs| {
                        let added = appended_since(logs, &baseline_logs, "cancellation input")?;
                        Ok(all_readers_overlapped(&added, "connector_cancel_catalog"))
                    },
                )?;
                while !statement_usage::running(context, &selected.statement.token)? {
                    AwaitedRead::new(target, "the connector read").still_running()?;
                    let remaining =
                        context.remaining("observe running Task CPU and physical input")?;
                    thread::sleep(remaining.min(Duration::from_millis(50)));
                }
                // The held readers keep every counter still.
                let running = statement_usage::verify_running_summary(
                    context,
                    &owned.observation,
                    &selected.statement.token,
                )?;
                // Kept alongside the barrier's own liveness check rather than folded
                // into it: the barrier covers the wait, this covers the instant
                // between its last poll and the cancellation below.
                if let Ok(result) = target.done.try_recv() {
                    bail!("connector read completed before cancellation was issued: {result:?}");
                }

                context.action(format!(
                    "cancel connector read through its original DELETE handle {client_query_id}"
                ));
                owned
                    .cancel
                    .delete(context.deadline())
                    .context("issue public MySQL KILL QUERY for connector read")?;
                assert_cancelled_query(
                    &target.done,
                    context.remaining("await connector read cancellation")?,
                )?;
                let settled = statement_usage::verify_settled_summary(
                    context,
                    &owned.observation,
                    &selected.statement.token,
                    "FAILED",
                    false,
                )?;
                ensure!(
                    statement_usage::covers(&settled, &running),
                    "cancellation lost work: {running:?} -> {settled:?}"
                );
                assert_target_connection_remains_usable(
                    target,
                    context.remaining("verify KILL QUERY target connection remains usable")?,
                )?;
                assert_completed_query_cancellation(&owned.cancel, context.deadline())?;
                release_connector_read(target)?;
                Ok(())
            })();
            owned.finish_after(context, &mut control, phase)?;

            let reader_logs = wait_for_balanced_reader_lifecycle(
                context,
                "wait for connector reader close after cancellation",
            )?;
            assert_no_reader_open_after_abort(&reader_logs)?;
            await_resource_convergence(context, &baseline, "cancelled connector read")?;
            statement_usage::verify(context, &selected.statement.token, Check::Canceled)?;

            context
                .action("verify a subsequent distributed query succeeds after connector cleanup");
            let rows: Vec<i64> = control
                .execute("SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2) t ORDER BY v")
                .and_then(connector_integer_rows)
                .context("run post-cancellation distributed query")?;
            if rows != [1, 2] {
                bail!("post-cancellation distributed query returned {rows:?}, expected [1, 2]");
            }
            Ok(())
        })()
    }
}

#[derive(Default)]
struct DistributedReaderKillConnection {
    controls: connector_control_plan::Owner,
}

impl DistributedReaderKillConnection {
    fn control_recipe() -> Recipe {
        Recipe::statements(vec![Spec::observed(
            held_sql(
                "connector_kill_connection_catalog",
                "connector_kill_connection_db",
                "connector_kill_connection_data",
            ),
            &[READER, GRPC],
        )])
    }
}

impl Scenario for DistributedReaderKillConnection {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.cancel")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader and Task protocol before client disconnect",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/distributed-reader-kill-connection"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(connector_control_plan::launch_config())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            let warehouse = create_warehouse(context, "distributed-reader-kill-connection")?;
            context.action("create private REST Iceberg catalog and three independent data files");
            create_catalog_table_and_data(
                &mut control,
                "connector_kill_connection_catalog",
                "connector_kill_connection_db",
                "connector_kill_connection_data",
                &warehouse,
            )?;

            context.action("start a distributed read that retains connector readers");
            let baseline_logs = backend_log_snapshots(context)?;
            let selected = self.controls.take(0)?;
            let owned =
                connector_control_plan::Reader::start(context, &selected, &user, port, None)?;
            let target = &owned.read;
            let phase = (|| -> Result<()> {
                let client_query_id = target
                    .ready
                    .recv_timeout(context.remaining("receive KILL CONNECTION target id")?)
                    .context(
                        "KILL CONNECTION target terminated before publishing its connection id",
                    )?;
                ensure!(
                    client_query_id == owned.client_query_id,
                    "reader ready changed the original Pending query identity"
                );
                wait_for_new_reader_on_every_backend(
                    context,
                    "connector_kill_connection_catalog",
                    "wait for every BE to open a KILL CONNECTION target reader",
                    &baseline_logs,
                    AwaitedRead::new(target, "the KILL CONNECTION target read"),
                )?;

                context.action(format!(
                    "cancel the original active connector reader through DELETE {client_query_id}"
                ));
                owned
                    .cancel
                    .delete(context.deadline())
                    .context("issue public MySQL KILL CONNECTION for connector read")?;
                assert_cancelled_query(
                    &target.done,
                    context.remaining("await KILL CONNECTION target query termination")?,
                )?;
                // The old socket non-reentry property retires with MySQL in P08.
                // DELETE proves cancellation; original reader exit and
                // resource convergence below remain independent obligations.

                Ok(())
            })();
            owned.finish_after_retiring_socket_probe(context, phase)?;

            let reader_logs = wait_for_balanced_reader_lifecycle(
                context,
                "wait for connector reader close after KILL CONNECTION",
            )?;
            assert_no_reader_open_after_abort(&reader_logs)?;
            await_resource_convergence(context, &baseline, "KILL CONNECTION connector read")?;

            // P08 retires bare KILL/idle MySQL registration. An idle typed
            // HTTP session has no FE-owned connection to kill or assert closed.
            context
                .action("verify the KILL requester remains usable after both target terminations");
            let rows: Vec<i64> = control
                .execute("SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2) t ORDER BY v")
                .and_then(connector_integer_rows)
                .context("run requester query after KILL CONNECTION and bare KILL")?;
            if rows != [1, 2] {
                bail!("post-KILL requester query returned {rows:?}, expected [1, 2]");
            }
            Ok(())
        })()
    }
}

#[derive(Default)]
struct CatalogVersionDrain {
    controls: connector_control_plan::Owner,
}

/// Drives one CatalogSet through its observable cold and warm lifecycle on
/// the real control stream, including cancellation while installation is held.
#[derive(Default)]
struct CatalogReadyLifecycle {
    controls: connector_control_plan::Owner,
}

impl CatalogReadyLifecycle {
    fn control_recipe() -> Recipe {
        let catalog = "catalog_ready_lifecycle";
        let database = "catalog_ready_db";
        let table = "catalog_ready_data";
        Recipe::statements(vec![
            Spec::observed(
                held_sql(catalog, database, table),
                &[READER, GRPC, MATERIAL, LIFECYCLE, HOLD],
            ),
            Spec::observed(count_sql(catalog, database, table), &[])
                .on_backend(1, READER)
                .on_backend(1, LIFECYCLE)
                .on_backend(1, FAILURE),
            Spec::observed(count_sql(catalog, database, table), &[]).on_backend(1, MATERIAL),
            Spec::observed(
                held_sql(catalog, database, table),
                &[READER, GRPC, MATERIAL, LIFECYCLE, HOLD],
            ),
            Spec::observed(count_sql(catalog, database, table), &[MATERIAL, LIFECYCLE]),
            Spec::observed(count_sql(catalog, database, table), &[MATERIAL])
                .fault(1, NODE_EXECUTION_HEADER_ACK_DROP),
        ])
    }
}

impl Scenario for CatalogReadyLifecycle {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "ordered catalog readiness observations and the selected establish fault",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/catalog-ready-lifecycle"
    }

    fn launch_config(&self, _scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(connector_control_plan::launch_config())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            const CATALOG: &str = "catalog_ready_lifecycle";
            const DATABASE: &str = "catalog_ready_db";
            const TABLE: &str = "catalog_ready_data";
            let warehouse = create_warehouse(context, "catalog-ready-lifecycle")?;
            create_catalog_table_and_data(&mut control, CATALOG, DATABASE, TABLE, &warehouse)?;

            // A cold install that is cancelled while it is still held.
            //
            // The task protocol installs a query context's catalogs inside the
            // establish that carries them, so "the install is in flight" lasts a
            // few milliseconds and cancellation would otherwise always land
            // before or after it. The hold is what makes that instant long enough
            // to act on, and the marker is what proves this backend is inside it.
            control
                .execute(format!("DROP CATALOG {CATALOG}"))
                .map(|_| ())
                .context("replace warm catalog before held cancellation")?;
            create_catalog(&mut control, CATALOG, &warehouse)?;
            let before_cancel = backend_log_snapshots(context)?;
            let held_selection = self.controls.take(0)?;
            held_selection.trigger(connector_control_plan::HOLD, "hold\n")?;
            context
                .action("hold a cold catalog install, then cancel it before any runtime is built");
            // The scenario-bounded connection form, because this statement is
            // parked before it produces a single row: its first response byte is
            // the cancellation itself, so a socket read timeout would turn any
            // server latency into EAGAIN and destroy the measurement below.
            let cancelled_owner = connector_control_plan::Reader::start_with_hold(
                context,
                &held_selection,
                &user,
                port,
            )?;
            let cancelled = &cancelled_owner.read;
            let phase = (|| -> Result<()> {
                let client_query_id = cancelled
                    .ready
                    .recv_timeout(context.remaining("receive held catalog query connection id")?)
                    .context("held catalog query terminated before publishing connection id")?;
                ensure!(
                    client_query_id == cancelled_owner.client_query_id,
                    "reader ready changed the original Pending query identity"
                );
                let installing = wait_for_cold_catalog_install(
                    context,
                    &before_cancel,
                    cancelled,
                    "observe a held cold catalog install",
                )?;
                // The hold is before the connector bind, so nothing may be usable yet.
                // This is the assertion that gives the whole phase its meaning: it is
                // checked against a marker this same scenario later observes
                // appearing, so it cannot pass because the marker has no emitter.
                assert_no_appended_catalog_runtime(
                    context,
                    &before_cancel,
                    CATALOG,
                    "while the cold catalog install is held",
                )?;
                // And nothing may execute against a catalog that is not usable. On
                // the retired chain this was `no Stage was admitted`; a task cannot be
                // created before its context's establish returns, so the observable
                // form of the same claim is that no reader for this catalog opened.
                assert_no_appended_reader_open(
                    context,
                    &before_cancel,
                    CATALOG,
                    "while the cold catalog install is held",
                )?;
                cancelled_owner
                    .cancel
                    .delete(context.deadline())
                    .context("cancel query while catalog install is held")?;
                let killed_at = std::time::Instant::now();
                // Delivery of the abort is asserted before the client's error code,
                // and the order is load-bearing twice over.
                //
                // It is the more primitive fact: the backend standing its held
                // install down is what has to happen for the client to be owed
                // anything at all. Asserting it first splits a single opaque failure
                // into two different diagnoses -- an abort that never reached a
                // backend parked in its establish, versus one that did while the
                // coordinator still failed to report the interrupt.
                //
                // And it must precede lifting the hold: the held install ends on
                // either the abort or the hold file, so lifting the file first would
                // let a cancellation that had not arrived yet race a connector bind
                // that then really would make the catalog usable.
                wait_for_node_execution_abort_on(
                    context,
                    &before_cancel,
                    &installing,
                    "observe the abort reach every Backend holding a cold catalog install",
                )?;
                // Original query cancellation owes this client typed USER_CANCELED, and owes it only once the
                // coordinator's worker has unwound: the coordinator deliberately
                // withholds the interrupt until the statement generation is released,
                // so that the probe below can reuse this connection
                // (`cancellation_requires_statement_fence` in
                // `novarocks/server/coordinator/src/query.rs`). By this line the abort has
                // already reached every installing Backend, so anything other than a
                // prompt USER_CANCELED is the coordinator failing to report an interrupt it owes,
                // never the expectation being wrong.
                assert_held_query_interrupted(
                    &cancelled.done,
                    killed_at,
                    HELD_QUERY_INTERRUPT_BUDGET
                        .min(context.remaining("await held catalog query cancellation")?),
                )?;
                assert_target_connection_remains_usable(
                    cancelled,
                    context.remaining("verify KILL QUERY preserves held client connection")?,
                )?;
                held_selection.release(connector_control_plan::HOLD)?;
                release_connector_read(cancelled)?;
                Ok(())
            })();
            cancelled_owner.finish_after(context, &mut control, phase)?;
            await_resource_convergence(context, &baseline, "cancelled catalog install")?;
            // Re-checked over the whole cancelled window, after convergence: the
            // attempt is fully unwound by now, so a runtime that appeared here
            // would be one the cancelled install left behind.
            assert_no_appended_catalog_runtime(
                context,
                &before_cancel,
                CATALOG,
                "as a result of the cancelled catalog install",
            )?;
            assert_no_appended_reader_open(
                context,
                &before_cancel,
                CATALOG,
                "as a result of the cancelled catalog install",
            )?;

            // One backend's cold install fails, and the retry after the trigger is
            // cleared has to succeed on that same backend.
            control
                .execute(format!("DROP CATALOG {CATALOG}"))
                .map(|_| ())
                .context("replace cancelled catalog before injected install failure")?;
            create_catalog(&mut control, CATALOG, &warehouse)?;
            let failure_selection = self.controls.take(1)?;
            let before_failure = backend_log_snapshots(context)?;
            failure_selection.trigger(connector_control_plan::FAILURE, "fail\n")?;
            context.action("fail the cold catalog install on one Backend and reject the query");
            let failed = connector_control_plan::outcome(
                context,
                &failure_selection,
                &mut control,
                &format!("SELECT count(*) FROM {CATALOG}.{DATABASE}.{TABLE}"),
            );
            let failed_query = connector_control_plan::with_cleanup(
                failed,
                failure_selection.release(connector_control_plan::FAILURE),
            )?;
            match failed_query {
                Err(StatementFailure::Trino(_)) => {}
                Ok(rows) => bail!("catalog install failure query unexpectedly succeeded: {rows:?}"),
                Err(error) => {
                    bail!("catalog install failure did not return a public SQL error: {error}")
                }
            }
            wait_for_catalog_lifecycle_marker_on_backend(
                context,
                &before_failure,
                CATALOG_FAILURE_BACKEND,
                CATALOG_INSTALL_FAILED,
                "observe the injected catalog install failure from the selected Backend",
            )?;
            // Only on the Backend the failure was injected into, and deliberately
            // not cluster-wide: the task protocol has no cross-Backend establish
            // barrier, so a Backend whose own install succeeded may create its
            // task and open its reader while this one is still failing. What the
            // refusal has to mean is that *this* Backend never held usable
            // catalog facts, and therefore never read through them.
            assert_no_appended_reader_open_on_backend(
                context,
                &before_failure,
                CATALOG_FAILURE_BACKEND,
                CATALOG,
                "after the injected catalog install failure",
            )?;
            let before_retry = backend_log_snapshots(context)?;
            context
                .action("retry the failed catalog version after clearing the one-Backend failure");
            let rows: Vec<i64> = connector_control_plan::query(
                context,
                &self.controls.take(2)?,
                &mut control,
                &format!("SELECT count(*) FROM {CATALOG}.{DATABASE}.{TABLE}"),
            )
            .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))
            .context("retry catalog query after clearing injected install failure")?;
            if rows != [300_000] {
                bail!("catalog install retry returned {rows:?}, expected [300000]");
            }
            // Asserted on the one backend the failure was injected into, because
            // it is the only one whose cell was never built: the others took the
            // whole-set ready fast path on the retry and correctly rebuild
            // nothing. A cluster-wide count here would be asserting that.
            wait_for_catalog_runtime_on_backend(
                context,
                &before_retry,
                CATALOG_FAILURE_BACKEND,
                CATALOG,
                "observe the formerly failing Backend build this catalog's runtime on retry",
            )?;

            // A cold install that is released rather than cancelled: the runtime
            // has to exist on a backend before that backend admits any task of the
            // query that asked for it.
            control
                .execute(format!("DROP CATALOG {CATALOG}"))
                .map(|_| ())
                .context("replace retried catalog before cold ready path")?;
            create_catalog(&mut control, CATALOG, &warehouse)?;
            let before_cold = backend_log_snapshots(context)?;
            let cold_selection = self.controls.take(3)?;
            cold_selection.trigger(connector_control_plan::HOLD, "hold\n")?;
            context.action("hold a cold catalog install until every installing Backend reports it");
            let cold_owner = connector_control_plan::Reader::start_with_hold(
                context,
                &cold_selection,
                &user,
                port,
            )?;
            let cold = &cold_owner.read;
            let phase = (|| -> Result<()> {
                let cold_client_query_id = cold
                    .ready
                    .recv_timeout(context.remaining("receive cold catalog query connection id")?)
                    .context("cold catalog query terminated before publishing connection id")?;
                ensure!(
                    cold_client_query_id == cold_owner.client_query_id,
                    "reader ready changed the original Pending query identity"
                );
                let installing = wait_for_cold_catalog_install(
                    context,
                    &before_cold,
                    cold,
                    "observe the cold catalog install before releasing it",
                )?;
                assert_no_appended_catalog_runtime(
                    context,
                    &before_cold,
                    CATALOG,
                    "before the cold catalog install is released",
                )?;
                context.action(
                    "release the cold catalog install and require the runtime before any task",
                );
                cold_selection.release(connector_control_plan::HOLD)?;
                let after_cold = wait_for_open_reader_on(
                    context,
                    &before_cold,
                    CATALOG,
                    &installing,
                    "observe a reader on every Backend that installed the cold catalog",
                )?;
                assert_catalog_runtime_precedes_task_create(
                    &before_cold,
                    &after_cold,
                    &installing,
                    CATALOG,
                )?;
                cold_owner
                    .cancel
                    .delete(context.deadline())
                    .context("cancel cold catalog reader after its runtime exists")?;
                assert_cancelled_query(
                    &cold.done,
                    context.remaining("await cold catalog reader cancellation")?,
                )?;
                assert_target_connection_remains_usable(
                    cold,
                    context.remaining("verify cold catalog KILL QUERY connection")?,
                )?;
                release_connector_read(cold)?;
                Ok(())
            })();
            cold_owner.finish_after(context, &mut control, phase)?;

            // A warm query reuses the runtime the cold one built.
            let before_warm = backend_log_snapshots(context)?;
            context.action("execute a warm query without another catalog install");
            let rows: Vec<i64> = connector_control_plan::query(
                context,
                &self.controls.take(4)?,
                &mut control,
                &format!("SELECT count(*) FROM {CATALOG}.{DATABASE}.{TABLE}"),
            )
            .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))
            .context("run warm catalog query")?;
            if rows != [300_000] {
                bail!("warm catalog query returned {rows:?}, expected [300000]");
            }
            let after_warm = backend_log_snapshots(context)?;
            assert_no_appended_marker(
                &before_warm,
                &after_warm,
                CATALOG_INSTALL_STARTED,
                "during a warm catalog query",
            )?;
            assert_no_appended_catalog_runtime(
                context,
                &before_warm,
                CATALOG,
                "during a warm catalog query",
            )?;

            // A dropped establish acknowledgement is recovered by replaying the
            // exact establish, and the replay must not build a second runtime.
            //
            // This replaced the retired InitAck drop: `NodeExecutionCreationHeader` is
            // where the task protocol carries a query's catalog bindings, so it is
            // the operation whose lost answer can make a backend install twice.
            control
                .execute(format!("DROP CATALOG {CATALOG}"))
                .map(|_| ())
                .context("replace warm catalog before establish-replay coverage")?;
            create_catalog(&mut control, CATALOG, &warehouse)?;
            let before_replay = backend_log_snapshots(context)?;
            let before_ack_drop = context.handle().be_log_count(
                CATALOG_FAILURE_BACKEND,
                NODE_EXECUTION_HEADER_ACK_DROPPED_MARKER,
            )?;
            context.action("retry the exact cold establish after its acknowledgement is dropped");
            let rows: Vec<i64> = connector_control_plan::query(
                context,
                &self.controls.take(5)?,
                &mut control,
                &format!("SELECT count(*) FROM {CATALOG}.{DATABASE}.{TABLE}"),
            )
            .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))
            .context("execute cold catalog query with a dropped establish acknowledgement")?;
            context
                .handle()
                .clear_query_lifecycle_faults()
                .context("clear the establish acknowledgement drop")?;
            if rows != [300_000] {
                bail!("establish replay catalog query returned {rows:?}, expected [300000]");
            }
            let after_replay = backend_log_snapshots(context)?;
            // The fault has to have fired. Without this the phase passes on a
            // query whose acknowledgement was never dropped, which is the shape a
            // retired fault leaves behind.
            // Fault claims print on stderr, unlike the authorized catalog
            // observers on stdout. The owner counts each raw stream separately;
            // no byte cursor or ordering across the two streams is inferred.
            let after_ack_drop = context.handle().be_log_count(
                CATALOG_FAILURE_BACKEND,
                NODE_EXECUTION_HEADER_ACK_DROPPED_MARKER,
            )?;
            ensure!(
                after_ack_drop.checked_sub(before_ack_drop) == Some(1),
                "BE[{CATALOG_FAILURE_BACKEND}] must emit exactly one {NODE_EXECUTION_HEADER_ACK_DROPPED_MARKER} in the selected replay window; before={before_ack_drop}, after={after_ack_drop}",
            );
            assert_catalog_runtime_built_at_most_once(&before_replay, &after_replay, CATALOG)?;
            // A prepared task with no registered fragment must release its query
            // context at terminal settlement, not wait for the 300-second query
            // timeout. Allow ample scheduling slack while enforcing that owner.
            let release_deadline = context
                .deadline()
                .min(std::time::Instant::now() + Duration::from_secs(30));
            context.action("await catalog ready lifecycle resource release within 30 seconds");
            context
                .handle()
                .await_query_execution_resource_convergence(&baseline, release_deadline)
                .context("catalog ready lifecycle resource release")?;
            // This scenario never kills a Backend. Resource convergence alone
            // treats process exit as release, so also require every process to
            // survive the complete catalog lifecycle.
            let final_resources = resource_baseline(context)?;
            if !final_resources.fe_running
                || final_resources
                    .backends
                    .iter()
                    .any(|backend| !backend.process_running)
            {
                bail!("catalog ready lifecycle lost a process: {final_resources:?}");
            }
            Ok(())
        })()
    }
}

/// Exercises distributed writes and reads through one exact catalog runtime,
/// then proves a replacement Backend can rebuild that runtime from the frozen
/// catalog properties.
#[derive(Default)]
struct CatalogReadWriteRuntime {
    controls: connector_control_plan::Owner,
}

impl CatalogReadWriteRuntime {
    fn control_recipe() -> Recipe {
        let (catalog, database, table) = (
            "catalog_read_write_runtime",
            "catalog_read_write_db",
            "catalog_read_write_data",
        );
        let mut statements = materialized_inserts(
            catalog,
            database,
            table,
            ["1, 1000", "1001, 2000", "2001, 3000"],
        );
        statements.extend([
            Spec::observed(summary_sql(catalog, database, table), &[READER, MATERIAL]),
            Spec::observed(
                format!("INSERT INTO {catalog}.{database}.{table} VALUES ROW(1001)"),
                &[],
            )
            .on_backend(0, MATERIAL)
            .after_be_restart(0),
            Spec::observed(summary_sql(catalog, database, table), &[READER, MATERIAL])
                .after_be_restart(0),
        ]);
        Recipe::statements(statements).with_worker_restarts(&[0])
    }
}

impl Scenario for CatalogReadWriteRuntime {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "read and write materialization including the replacement worker",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/catalog-read-write-runtime"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(connector_control_plan::launch_config())
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            const CATALOG: &str = "catalog_read_write_runtime";
            const DATABASE: &str = "catalog_read_write_db";
            const TABLE: &str = "catalog_read_write_data";
            let warehouse = create_warehouse(context, "catalog-read-write-runtime")?;
            create_catalog(&mut control, CATALOG, &warehouse)?;
            control
                .execute(format!("CREATE SCHEMA {CATALOG}.{DATABASE}"))
                .map(|_| ())
                .context("create catalog read-write database")?;
            control
                .execute(format!(
                    "CREATE TABLE {CATALOG}.{DATABASE}.{TABLE} (v BIGINT)"
                ))
                .map(|_| ())
                .context("create catalog read-write table")?;

            context.action("write and read through the catalog runtime on every Backend");
            for (index, range) in ["1, 1000", "1001, 2000", "2001, 3000"]
                .into_iter()
                .enumerate()
            {
                connector_control_plan::execute(context, &self.controls.take(index)?, &mut control,
                &format!("INSERT INTO {CATALOG}.{DATABASE}.{TABLE} SELECT sequential_number FROM TABLE(sequence({range}))"))
                .with_context(|| format!("distributed insert range {range} through catalog writer runtime"))?;
            }
            let rows: Vec<(i64, i64)> = connector_control_plan::query(
                context,
                &self.controls.take(3)?,
                &mut control,
                &format!("SELECT count(*), sum(v) FROM {CATALOG}.{DATABASE}.{TABLE}"),
            )
            .and_then(|result| connector_integer_pairs(result).map_err(anyhow::Error::from))?;
            ensure!(
                rows == [(3_000, 4_501_500)],
                "catalog read-write summary returned {rows:?}, expected [(3000,4501500)]"
            );
            let before_restart_logs = wait_for_open_reader_on_every_backend(
                context,
                CATALOG,
                "observe catalog readers after distributed write",
            )?;
            let before_restart_versions = reader_catalog_versions(&before_restart_logs, CATALOG)?;
            let before_restart_materializations =
                catalog_materialization_counts(&before_restart_logs);

            context.action(
                "replace one Backend and rebuild its catalog runtime from CatalogProperties",
            );
            let original_process = context.handle().worker_process_id(0)?;
            let deadline = context.deadline();
            context
                .handle()
                .restart_be_until(0, deadline)
                .context("restart BE[0] for catalog runtime reconstruction")?;
            let replacement_process = context.handle().worker_process_id(0)?;
            if replacement_process == original_process {
                bail!("replacement BE[0] retained its previous process identity");
            }

            connector_control_plan::execute(
                context,
                &self.controls.take(4)?,
                &mut control,
                &format!("INSERT INTO {CATALOG}.{DATABASE}.{TABLE} VALUES ROW(1001)"),
            )
            .context("distributed insert after BE replacement")?;
            let rows: Vec<(i64, i64)> = connector_control_plan::query(
                context,
                &self.controls.take(5)?,
                &mut control,
                &format!("SELECT count(*), sum(v) FROM {CATALOG}.{DATABASE}.{TABLE}"),
            )
            .and_then(|result| connector_integer_pairs(result).map_err(anyhow::Error::from))?;
            ensure!(
                rows == [(3_001, 4_502_501)],
                "catalog read-write summary returned {rows:?}, expected [(3001,4502501)]"
            );
            let after_restart_logs = wait_for_backend_logs(
                context,
                "observe rebuilt catalog runtime after BE replacement",
                |logs| {
                    let counts = catalog_materialization_counts(logs);
                    counts[0] > 0
                        && counts[1] == before_restart_materializations[1]
                        && counts[2] == before_restart_materializations[2]
                },
            )?;
            let after_restart_versions = reader_catalog_versions(&after_restart_logs, CATALOG)?;
            if after_restart_versions != before_restart_versions {
                bail!(
                    "BE replacement changed catalog versions: before={before_restart_versions:?}, after={after_restart_versions:?}"
                );
            }

            await_resource_convergence(context, &baseline, "catalog read-write runtime")?;
            Ok(())
        })()
    }
}

/// Reserved M2 acceptance entrypoint for the real REST-vended read/write
/// path. It is explicit-only because the fixture must own its isolated REST
/// catalog and S3 credential authority rather than consuming shared Docker
/// state.
#[derive(Default)]
struct VendedRestReadWritePem {
    fixture: Mutex<Option<VendedRestSystemFixture>>,
    controls: connector_control_plan::Owner,
}

struct VendedRestSystemFixture {
    rest: IsolatedIcebergRestFixture,
    proxy: VendedRestCatalogFixture,
}

impl VendedRestReadWritePem {
    fn control_recipe() -> Recipe {
        Recipe::statements(vec![observe_reader(summary_sql(
            "vended_rest_catalog",
            "vended_rest_db",
            "vended_rest_data",
        ))])
    }
}

impl Scenario for VendedRestReadWritePem {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.rest")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(CONNECTOR_FIXTURE)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader for the vended credential read-back",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/vended-credential-read-write"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        IsolatedIcebergRestFixture::check_private_inputs()
    }

    fn launch_config_until(
        &self,
        scenario_root: &std::path::Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut rest = IsolatedIcebergRestFixture::start_until(scenario_root, deadline)
            .context("start isolated REST and MinIO fixture for vended credentials")?;
        // Bootstrap the namespace and target table with the fixture's private
        // catalog authority before the vended proxy exists. NovaRocks must
        // observe and use that table solely through a per-attempt lease.
        rest.provision_empty_table("vended_rest_db", "vended_rest_data")
            .context("provision isolated vended REST source table")?;
        let endpoints = rest.endpoints().clone();
        let identities = rest
            .provision_vended_s3_identities()
            .context("provision isolated initial and rotated vended S3 identities")?;
        let proxy = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: VendedS3Credential::new(
                identities.initial.access_key_id,
                SecretValue::new(identities.initial.secret_access_key),
                SecretValue::new(identities.initial.session_token),
            )
            .and_then(|credential| {
                credential.with_not_after_unix_ms(identities.initial.not_after_unix_ms)
            })
            .context("build initial vended S3 credential")?,
            rotated: VendedS3Credential::new(
                identities.rotated.access_key_id,
                SecretValue::new(identities.rotated.secret_access_key),
                SecretValue::new(identities.rotated.session_token),
            )
            .and_then(|credential| {
                credential.with_not_after_unix_ms(identities.rotated.not_after_unix_ms)
            })
            .context("build rotated vended S3 credential")?,
            // This read/write scenario proves normal use of the initial
            // leased credential. Refresh uses a dedicated short-TTL scenario.
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        })
        .context("start bounded REST vended-credential proxy")?;
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended REST fixture lock poisoned"))?;
        if fixture.is_some() {
            bail!("vended REST fixture was initialized more than once");
        }
        let catalog = connector_vended_catalog(VENDED_READ_WRITE_CATALOG, proxy.uri(), &endpoints)?;
        *fixture = Some(VendedRestSystemFixture { rest, proxy });

        let mut config = connector_control_plan::launch_config();
        configure_connector_vended_callers(&mut config);
        // Keep this scenario on its independent PEM transport profile.
        config.rpc_trust_fixture = RpcTrustFixture::pem_ip();
        install_role_local_catalogs(scenario_root, &mut config, &[catalog])?;
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            const CATALOG: &str = VENDED_READ_WRITE_CATALOG;
            const DATABASE: &str = "vended_rest_db";
            const TABLE: &str = "vended_rest_data";
            const CTAS: &str = "vended_rest_ctas";
            require_preconfigured_catalog(&mut control, CATALOG, context.deadline())?;
            context.action("observe the preconfigured vended REST catalog");
            context.action("write three vended REST data files through the 1FE+3BE path");
            // Three committed files give the three-backend read enough independent
            // work to prove that every Backend uses the vended data-plane lease.
            for range in ["1, 1000", "1001, 2000", "2001, 3000"] {
                control
                .execute(format!(
                    "INSERT INTO {CATALOG}.{DATABASE}.{TABLE} SELECT sequential_number FROM TABLE(sequence({range}))"
                )).map(|_| ())
                .with_context(|| format!("insert vended REST data range {range}"))?;
            }
            let rows: Vec<(i64, i64)> = connector_control_plan::query(
                context,
                &self.controls.take(0)?,
                &mut control,
                &format!("SELECT count(*), sum(v) FROM {CATALOG}.{DATABASE}.{TABLE}"),
            )
            .and_then(|result| connector_integer_pairs(result).map_err(anyhow::Error::from))
            .context("read vended REST data")?;
            if rows != [(3_000, 4_501_500)] {
                bail!("vended REST read returned {rows:?}, expected [(3000, 4501500)]");
            }
            wait_for_open_reader_on_every_backend(
                context,
                CATALOG,
                "observe a vended REST reader on every Backend",
            )?;
            context.action("create a vended REST CTAS target through staged publication");
            control
            .execute(format!(
                "CREATE TABLE {CATALOG}.{DATABASE}.{CTAS} AS SELECT v FROM {CATALOG}.{DATABASE}.{TABLE} WHERE v <= 1000"
            )).map(|_| ())
            .with_context(|| {
                self.vended_proxy_audit()
                    .map(|audit| format!("create vended REST CTAS target; proxy audit: {audit:?}"))
                    .unwrap_or_else(|error| {
                        format!("create vended REST CTAS target; read proxy audit: {error}")
                    })
            })?;
            let ctas_rows: Vec<(i64, i64)> = control
                .execute(format!(
                    "SELECT count(*), sum(v) FROM {CATALOG}.{DATABASE}.{CTAS}"
                ))
                .and_then(connector_integer_pairs)
                .context("read vended REST CTAS target")?;
            if ctas_rows != [(1_000, 500_500)] {
                bail!("vended REST CTAS returned {ctas_rows:?}, expected [(1000, 500500)]");
            }
            let audit = self.vended_proxy_audit()?;
            if audit.table_loads == 0 || audit.staged_creates < 1 {
                bail!(
                    "vended REST fixture did not observe expected table-load/staged-create calls: {audit:?}"
                );
            }
            // A normal read/write acquires rather than being handed material: each
            // consumer asks the catalog for itself now (CAD-1 D1), so "the quiet
            // path never calls the credentials endpoint" is no longer the
            // invariant. What still holds is that nothing asks more than the
            // consumers that ran: one authority per (catalog, prefix) per process,
            // so at most the coordinator plus each backend.
            let ceiling =
                u64::try_from(context.handle().be_count().saturating_add(1)).unwrap_or(u64::MAX);
            if audit.refreshes == 0 || audit.refreshes > ceiling {
                bail!(
                    "a normal vended read/write must acquire once per consumer and no more; ceiling={ceiling}, audit={audit:?}"
                );
            }
            if audit.refresh_failures != 0 {
                bail!("a normal vended read/write must not be refused: {audit:?}");
            }
            context.action(
                "verify every consumer acquired its own vended credential in normal read/write",
            );
            await_resource_convergence(context, &baseline, "vended REST read/write")?;
            Ok(())
        })()
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended REST fixture lock poisoned"))?
            .take();
        let Some(VendedRestSystemFixture { mut rest, proxy }) = fixture else {
            return Ok(());
        };
        drop(proxy);
        rest.shutdown()
            .context("shutdown isolated vended REST fixture")
    }
}

impl VendedRestReadWritePem {
    fn vended_proxy_audit(
        &self,
    ) -> Result<novarocks_cluster_harness::vended_rest_catalog::VendedRestCatalogAudit> {
        self.fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended REST fixture lock poisoned"))?
            .as_ref()
            .map(|fixture| fixture.proxy.audit())
            .ok_or_else(|| anyhow::anyhow!("vended REST fixture is missing"))
    }
}

/// Exercises the write outcome boundary after a catalog-side effect exists but
/// before its response reaches NovaRocks. The fixture reports response loss
/// after the one durable commit; the statement must resolve the committed
/// outcome without replaying it.
#[derive(Default)]
struct VendedRestWriteOutcomePem {
    fixture: Mutex<Option<VendedRestSystemFixture>>,
}

impl Scenario for VendedRestWriteOutcomePem {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.publication",
            secondary: &["iceberg.rest"],
        }
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(CONNECTOR_FIXTURE)
    }

    fn name(&self) -> &'static str {
        "connector/vended-credential-write-outcome"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        IsolatedIcebergRestFixture::check_private_inputs()
    }

    fn launch_config_until(
        &self,
        scenario_root: &std::path::Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut rest = IsolatedIcebergRestFixture::start_until(scenario_root, deadline)
            .context("start isolated REST fixture for vended write outcome")?;
        rest.provision_empty_table("vended_write_outcome_db", "vended_write_outcome_data")
            .context("provision isolated vended write-outcome table")?;
        let endpoints = rest.endpoints().clone();
        let identities = rest
            .provision_vended_s3_identities()
            .context("provision isolated vended write-outcome identities")?;
        let proxy = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: VendedS3Credential::new(
                identities.initial.access_key_id,
                SecretValue::new(identities.initial.secret_access_key),
                SecretValue::new(identities.initial.session_token),
            )
            .context("build short-lived initial vended write-outcome credential")?,
            rotated: VendedS3Credential::new(
                identities.rotated.access_key_id,
                SecretValue::new(identities.rotated.secret_access_key),
                SecretValue::new(identities.rotated.session_token),
            )
            .context("build rotated vended write-outcome credential")?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior:
                VendedTableCommitResponseBehavior::FailUnavailableAfterSideEffect,
            hold_first_table_commit_response: false,
        })
        .context("start response-loss vended REST catalog proxy")?;
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended write-outcome fixture lock poisoned"))?;
        if fixture.is_some() {
            bail!("vended write-outcome fixture was initialized more than once");
        }
        let catalog =
            connector_vended_catalog(VENDED_WRITE_OUTCOME_CATALOG, proxy.uri(), &endpoints)?;
        *fixture = Some(VendedRestSystemFixture { rest, proxy });

        let mut config = connector_control_plan::launch_config();
        configure_connector_vended_callers(&mut config);
        config.rpc_trust_fixture = RpcTrustFixture::pem_ip();
        install_role_local_catalogs(scenario_root, &mut config, &[catalog])?;
        Ok(config)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            const CATALOG: &str = VENDED_WRITE_OUTCOME_CATALOG;
            const DATABASE: &str = "vended_write_outcome_db";
            const TABLE: &str = "vended_write_outcome_data";
            require_preconfigured_catalog(&mut control, CATALOG, context.deadline())?;

            let (done_tx, done) = mpsc::sync_channel(1);
            let query_user = user.clone();
            let insert = format!("INSERT INTO {CATALOG}.{DATABASE}.{TABLE} SELECT 1 AS v");
            let deadline = context.deadline();
            let mut connection = SqlSession::new(&query_user, port, deadline)
                .context("connect vended write-outcome writer")?;
            let pending = connection.submit(insert)?;
            let cancel = pending.cancel_handle();
            let saved_outcome = std::sync::Arc::new(Mutex::new(None));
            let actor_outcome = saved_outcome.clone();
            let writer = thread::Builder::new()
                .name("connector-vended-write-outcome".into())
                .spawn(move || {
                    let result = connection.run_pending(pending).map(|_| ());
                    *actor_outcome
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                        Some(connector_sql_outcome(&result));
                    publish_connector_result(&done_tx, result)
                        .context("publish vended write-outcome result")
                });
            let writer = match writer {
                Ok(writer) => writer,
                Err(primary) => {
                    return connector_control_plan::with_cleanup(
                        Err(primary.into()),
                        cancel.delete(deadline).map_err(anyhow::Error::from),
                    );
                }
            };
            context.action("inject catalog response loss after one durable vended table commit");
            let received = (|| {
                done.recv_timeout(
                    context.remaining("await failed write after held response release")?,
                )
                .context("vended write-outcome writer did not finish")
            })();
            let before = *saved_outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let attempted = received.is_err()
                && !matches!(
                    before,
                    Some(ConnectorSqlOutcome::Success | ConnectorSqlOutcome::PublicFailure)
                );
            let mut cancelled = if attempted {
                cancel.delete(deadline).map_err(anyhow::Error::from)
            } else {
                Ok(())
            };
            if cancelled.is_err() {
                cancelled = connector_control_plan::with_cleanup(cancelled, context.shutdown());
            }
            let joined = writer
                .join()
                .map_err(|_| anyhow::anyhow!("vended write-outcome writer panicked"))
                .and_then(|result| result);
            let after = *saved_outcome
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !attempted
                && !matches!(
                    after,
                    Some(ConnectorSqlOutcome::Success | ConnectorSqlOutcome::PublicFailure)
                )
            {
                let deleted = cancel.delete(deadline).map_err(anyhow::Error::from);
                cancelled = connector_control_plan::with_cleanup(
                    cancelled,
                    if deleted.is_err() {
                        connector_control_plan::with_cleanup(deleted, context.shutdown())
                    } else {
                        deleted
                    },
                );
            }
            let received = received.and_then(|result| result.map_err(anyhow::Error::from));
            connector_control_plan::with_cleanup(
                received,
                connector_control_plan::with_cleanup(cancelled, joined),
            )
            .context("response-lost vended write must reconcile the already-committed outcome")?;
            let audit = self.vended_proxy_audit()?;
            ensure!(
                audit.table_commits == 1,
                "vended write must not replay the catalog commit after response loss; audit={audit:?}"
            );
            ensure!(
                audit.refresh_failures == 0,
                "response-loss write must not manufacture a refused refresh; audit={audit:?}"
            );
            let rows: Vec<i64> = control
                .execute(format!("SELECT count(*) FROM {CATALOG}.{DATABASE}.{TABLE}"))
                .and_then(connector_bigint_rows)
                .context("read the already-applied vended write outcome")?;
            ensure!(
                rows == vec![1],
                "response-loss write side effect must be visible exactly once, got {rows:?}"
            );
            await_resource_convergence(context, &baseline, "vended write-outcome failure")?;
            Ok(())
        })()
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended write-outcome fixture lock poisoned"))?
            .take();
        let Some(VendedRestSystemFixture { mut rest, proxy }) = fixture else {
            return Ok(());
        };
        drop(proxy);
        rest.shutdown()
            .context("shutdown isolated vended write-outcome REST fixture")
    }
}

impl VendedRestWriteOutcomePem {
    fn vended_proxy_audit(
        &self,
    ) -> Result<novarocks_cluster_harness::vended_rest_catalog::VendedRestCatalogAudit> {
        self.fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended write-outcome fixture lock poisoned"))?
            .as_ref()
            .map(|fixture| fixture.proxy.audit())
            .ok_or_else(|| anyhow::anyhow!("vended write-outcome fixture is missing"))
    }
}

/// The statement and the replaced answer of one post-publish scenario.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PostPublishAnswerCase {
    InsertNotFound,
    InsertBadRequest,
    CreateDatabaseNotFound,
}

impl PostPublishAnswerCase {
    #[cfg(test)]
    const ALL: [Self; 3] = [
        Self::InsertNotFound,
        Self::InsertBadRequest,
        Self::CreateDatabaseNotFound,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::InsertNotFound => "connector/vended-credential-write-outcome-post-publish-404",
            Self::InsertBadRequest => "connector/vended-credential-write-outcome-post-publish-400",
            Self::CreateDatabaseNotFound => {
                "connector/vended-credential-create-database-post-publish-404"
            }
        }
    }

    const fn replacement(self) -> VendedResponseReplacement {
        match self {
            Self::InsertNotFound => VendedResponseReplacement {
                request: VendedMutationRequest::TableCommit,
                answer: VendedReplacementAnswer::NotFound,
            },
            Self::InsertBadRequest => VendedResponseReplacement {
                request: VendedMutationRequest::TableCommit,
                answer: VendedReplacementAnswer::BadRequest,
            },
            Self::CreateDatabaseNotFound => VendedResponseReplacement {
                request: VendedMutationRequest::NamespaceCreate,
                answer: VendedReplacementAnswer::NotFound,
            },
        }
    }

    const fn status(self) -> u16 {
        match self {
            Self::InsertNotFound | Self::CreateDatabaseNotFound => 404,
            Self::InsertBadRequest => 400,
        }
    }
}

const POST_PUBLISH_CATALOG: &str = "vended_post_publish_catalog";
const POST_PUBLISH_DATABASE: &str = "vended_post_publish_db";
const POST_PUBLISH_TABLE: &str = "vended_post_publish_data";
const POST_PUBLISH_CREATED_DATABASE: &str = "vended_post_publish_created_db";

/// Exercises a 404 or 400 that arrives after the catalog already applied the
/// mutation. A reference REST server commits first and then re-reads the
/// object to build its answer, so a concurrent rename or drop turns an applied
/// mutation into 404, and a failed re-read validation into 400. The fixture
/// lets the real downstream catalog apply the request and only then replaces
/// its answer. Neither status proves the mutation absent: an INSERT must
/// verify its commit as applied and succeed without replaying it or deleting
/// its data, and CREATE DATABASE must report an unknown outcome while the
/// namespace exists downstream.
struct VendedRestPostPublishAnswerPem {
    case: PostPublishAnswerCase,
    fixture: Mutex<Option<VendedRestSystemFixture>>,
}

impl VendedRestPostPublishAnswerPem {
    fn new(case: PostPublishAnswerCase) -> Self {
        Self {
            case,
            fixture: Mutex::new(None),
        }
    }
}

impl Scenario for VendedRestPostPublishAnswerPem {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.publication")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(CONNECTOR_FIXTURE)
    }

    fn name(&self) -> &'static str {
        self.case.name()
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        connector_reader_environment()
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        IsolatedIcebergRestFixture::check_private_inputs()
    }

    fn launch_config_until(
        &self,
        scenario_root: &std::path::Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut rest = IsolatedIcebergRestFixture::start_until(scenario_root, deadline)
            .context("start isolated REST fixture for a post-publish answer")?;
        rest.provision_empty_table(POST_PUBLISH_DATABASE, POST_PUBLISH_TABLE)
            .context("provision isolated post-publish answer table")?;
        let endpoints = rest.endpoints().clone();
        let identities = rest
            .provision_vended_s3_identities()
            .context("provision isolated post-publish answer identities")?;
        let proxy = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: VendedS3Credential::new(
                identities.initial.access_key_id,
                SecretValue::new(identities.initial.secret_access_key),
                SecretValue::new(identities.initial.session_token),
            )
            .context("build initial post-publish answer credential")?,
            rotated: VendedS3Credential::new(
                identities.rotated.access_key_id,
                SecretValue::new(identities.rotated.secret_access_key),
                SecretValue::new(identities.rotated.session_token),
            )
            .context("build rotated post-publish answer credential")?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior:
                VendedTableCommitResponseBehavior::ReplaceAfterSideEffect(self.case.replacement()),
            hold_first_table_commit_response: false,
        })
        .context("start post-publish answer vended REST catalog proxy")?;
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("post-publish answer fixture lock poisoned"))?;
        if fixture.is_some() {
            bail!("post-publish answer fixture was initialized more than once");
        }
        let catalog = connector_vended_catalog(POST_PUBLISH_CATALOG, proxy.uri(), &endpoints)?;
        *fixture = Some(VendedRestSystemFixture { rest, proxy });

        let mut config = connector_launch_config();
        configure_connector_vended_callers(&mut config);
        config.rpc_trust_fixture = RpcTrustFixture::pem_ip();
        install_role_local_catalogs(scenario_root, &mut config, &[catalog])?;
        Ok(config)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let rest_uri = self.downstream_rest_uri()?;
        let (user, port) = sql_endpoint(context);
        let mut control = {
            context.remaining("connect post-publish answer control session")?;
            SqlSession::new(&user, port, context.deadline())
        }?;
        require_preconfigured_catalog(&mut control, POST_PUBLISH_CATALOG, context.deadline())?;
        match self.case {
            PostPublishAnswerCase::InsertNotFound | PostPublishAnswerCase::InsertBadRequest => {
                self.run_insert(context, &mut control, &user, port, &rest_uri)?
            }
            PostPublishAnswerCase::CreateDatabaseNotFound => {
                self.run_create_database(context, &user, port, &rest_uri)?
            }
        }
        await_resource_convergence(context, &baseline, self.case.name())?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("post-publish answer fixture lock poisoned"))?
            .take();
        let Some(VendedRestSystemFixture { mut rest, proxy }) = fixture else {
            return Ok(());
        };
        drop(proxy);
        rest.shutdown()
            .context("shutdown isolated post-publish answer REST fixture")
    }
}

impl VendedRestPostPublishAnswerPem {
    fn run_insert(
        &self,
        context: &mut ScenarioContext,
        control: &mut SqlSession,
        user: &str,
        port: u16,
        rest_uri: &str,
    ) -> Result<()> {
        let status = self.case.status();
        let qualified =
            format!("{POST_PUBLISH_CATALOG}.{POST_PUBLISH_DATABASE}.{POST_PUBLISH_TABLE}");
        context.action(format!(
            "insert one row; the proxy answers the applied table commit with HTTP {status}"
        ));
        let mut writer = {
            context.remaining("bound the post-publish answer INSERT")?;
            SqlSession::new(user, port, context.deadline())
        }
        .context("connect post-publish answer writer")?;
        let outcome = writer
            .execute(format!("INSERT INTO {qualified} SELECT 1 AS v"))
            .map(|_| ());
        let audit = self.vended_proxy_audit()?;
        outcome.map_err(anyhow::Error::from).with_context(|| format!(
            "an applied INSERT whose commit was answered with HTTP {status} must be verified as committed and succeed; audit={audit:?}"
        ))?;
        ensure!(
            audit.replacement_class_requests == 1
                && audit.replaced_responses == 1
                && audit.table_commits == 1,
            "the INSERT must dispatch its table commit exactly once and never replay it; \
             audit={audit:?}"
        );
        ensure!(
            audit.refresh_failures == 0,
            "a post-publish answer must not manufacture a refused refresh; audit={audit:?}"
        );

        context
            .action("verify the applied snapshot downstream and read its data through NovaRocks");
        let (catalog_status, table) = downstream_catalog_get(
            rest_uri,
            &format!("/v1/namespaces/{POST_PUBLISH_DATABASE}/tables/{POST_PUBLISH_TABLE}"),
        )?;
        ensure!(
            catalog_status == reqwest::StatusCode::OK,
            "downstream catalog could not load the INSERT target: HTTP {catalog_status}"
        );
        let metadata = table
            .as_ref()
            .and_then(|table| table.get("metadata"))
            .context("downstream load-table answer has no metadata")?;
        let snapshots = metadata
            .get("snapshots")
            .and_then(serde_json::Value::as_array)
            .context("downstream table metadata has no snapshots")?;
        let [snapshot] = snapshots.as_slice() else {
            bail!(
                "downstream must hold exactly the one applied INSERT snapshot, found {}",
                snapshots.len()
            );
        };
        let snapshot_id = snapshot
            .get("snapshot-id")
            .and_then(serde_json::Value::as_i64)
            .context("downstream snapshot has no snapshot-id")?;
        ensure!(
            metadata
                .get("current-snapshot-id")
                .and_then(serde_json::Value::as_i64)
                == Some(snapshot_id),
            "downstream current snapshot is not the applied INSERT snapshot {snapshot_id}"
        );
        ensure!(
            snapshot
                .pointer("/summary/operation")
                .and_then(serde_json::Value::as_str)
                == Some("append"),
            "downstream snapshot {snapshot_id} is not the INSERT append"
        );
        // Reading the row opens the data file the applied snapshot references,
        // so a successful read also proves no cleanup deleted that file.
        let rows: Vec<(i64, i64)> = control
            .execute(format!("SELECT count(*), sum(v) FROM {qualified}"))
            .and_then(connector_integer_pairs)
            .context("read the applied post-publish answer INSERT")?;
        ensure!(
            rows == [(1, 1)],
            "the applied INSERT must be readable exactly once under its snapshot, got {rows:?}"
        );
        Ok(())
    }

    fn run_create_database(
        &self,
        context: &mut ScenarioContext,
        user: &str,
        port: u16,
        rest_uri: &str,
    ) -> Result<()> {
        let namespace_path = format!("/v1/namespaces/{POST_PUBLISH_CREATED_DATABASE}");
        let (before, _) = downstream_catalog_get(rest_uri, &namespace_path)?;
        ensure!(
            before == reqwest::StatusCode::NOT_FOUND,
            "post-publish answer namespace must not exist before CREATE DATABASE, got HTTP {before}"
        );
        context.action(format!(
            "create a database; the proxy answers the applied namespace creation with HTTP {}",
            self.case.status()
        ));
        let mut writer = {
            context.remaining("bound the post-publish answer CREATE DATABASE")?;
            SqlSession::new(user, port, context.deadline())
        }
        .context("connect post-publish answer DDL session")?;
        let outcome = writer
            .execute(format!(
                "CREATE SCHEMA {POST_PUBLISH_CATALOG}.{POST_PUBLISH_CREATED_DATABASE}"
            ))
            .map(|_| ());
        let audit = self.vended_proxy_audit()?;
        let error = match outcome {
            Ok(()) => bail!(
                "CREATE DATABASE answered with HTTP {} after it was applied must report an \
                 unknown outcome, but it succeeded; audit={audit:?}",
                self.case.status()
            ),
            Err(error) => error,
        };
        let StatementFailure::Trino(server) = &error else {
            return Err(anyhow::Error::new(error)
                .context("post-publish CREATE DATABASE must return its actual SQL refusal"));
        };
        let lowered = server.message.to_ascii_lowercase();
        if !(lowered.contains("unknown") || lowered.contains("cannot be attributed")) {
            return Err(anyhow::Error::new(error).context(format!(
                "CREATE DATABASE answered with HTTP {} after it was applied must report an unknown outcome", self.case.status()
            )));
        }
        ensure!(
            audit.replacement_class_requests == 1 && audit.replaced_responses == 1,
            "CREATE DATABASE must send exactly one namespace creation and never replay it; \
             audit={audit:?}"
        );
        let (after, namespace) = downstream_catalog_get(rest_uri, &namespace_path)?;
        ensure!(
            after == reqwest::StatusCode::OK,
            "the applied namespace must exist downstream, got HTTP {after}"
        );
        ensure!(
            namespace.as_ref().and_then(|value| value.get("namespace"))
                == Some(&serde_json::json!([POST_PUBLISH_CREATED_DATABASE])),
            "downstream namespace answer does not name {POST_PUBLISH_CREATED_DATABASE}"
        );
        Ok(())
    }

    /// Direct REST endpoint for the independent post-publish oracle.
    fn downstream_rest_uri(&self) -> Result<String> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("post-publish answer fixture lock poisoned"))?;
        let fixture = fixture
            .as_ref()
            .context("post-publish answer fixture is missing")?;
        Ok(fixture.rest.endpoints().rest_uri.clone())
    }

    fn vended_proxy_audit(
        &self,
    ) -> Result<novarocks_cluster_harness::vended_rest_catalog::VendedRestCatalogAudit> {
        self.fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("post-publish answer fixture lock poisoned"))?
            .as_ref()
            .map(|fixture| fixture.proxy.audit())
            .ok_or_else(|| anyhow::anyhow!("post-publish answer fixture is missing"))
    }
}

/// Reads one resource directly from the fixture's own REST Catalog. The body
/// is decoded only when it is JSON; catalog answers carry no credentials.
fn downstream_catalog_get(
    rest_uri: &str,
    path: &str,
) -> Result<(reqwest::StatusCode, Option<serde_json::Value>)> {
    let response = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .context("build downstream catalog oracle client")?
        .get(format!("{}{path}", rest_uri.trim_end_matches('/')))
        .send()
        .with_context(|| format!("read downstream catalog resource {path}"))?;
    let status = response.status();
    let bytes = response
        .bytes()
        .with_context(|| format!("read downstream catalog answer for {path}"))?;
    Ok((status, serde_json::from_slice(&bytes).ok()))
}

/// Exercises consumer-driven renewal on one identified BE, then verifies
/// three-BE reader liveness and cancellation on the production TLS path. The
/// source lease has a synthetic short expiry while its real STS material
/// remains valid, so the test can prove renewal without invalid S3 secrets.
#[derive(Default)]
struct VendedRestRefreshPem {
    fixture: Mutex<Option<VendedRestSystemFixture>>,
    controls: Mutex<Option<storage_control_plan::Inputs>>,
}

impl Scenario for VendedRestRefreshPem {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.rest")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(CONNECTOR_FIXTURE)
            .with_observation(ScenarioObservation::Prelaunch(
                "scoped refresh, write and read statements",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/vended-credential-refresh"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        IsolatedIcebergRestFixture::check_private_inputs()
    }

    fn launch_config_until(
        &self,
        scenario_root: &std::path::Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut rest = IsolatedIcebergRestFixture::start_until(scenario_root, deadline)
            .context("start isolated REST and MinIO fixture for vended credential refresh")?;
        rest.provision_empty_table("vended_refresh_db", "vended_refresh_data")
            .context("provision isolated vended refresh source table")?;
        rest.provision_empty_table("vended_refresh_db", "vended_refresh_target")
            .context("provision one-file target consumer table")?;
        let endpoints = rest.endpoints().clone();
        let identities = rest
            .provision_vended_s3_identities()
            .context("provision isolated vended refresh S3 identities")?;
        let proxy = VendedRestCatalogFixture::start(VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            // Deliberately omit the STS-issued expiration from the fixture
            // response. The proxy instead advertises this bounded synthetic
            // TTL, while MinIO continues to validate the real STS material.
            initial: VendedS3Credential::new(
                identities.initial.access_key_id,
                SecretValue::new(identities.initial.secret_access_key),
                SecretValue::new(identities.initial.session_token),
            )
            .context("build short-lived initial vended S3 credential")?,
            rotated: VendedS3Credential::new(
                identities.rotated.access_key_id,
                SecretValue::new(identities.rotated.secret_access_key),
                SecretValue::new(identities.rotated.session_token),
            )
            .context("build rotated vended S3 credential")?,
            // Catalog responses supply FE metadata material. Each BE obtains
            // its own six-second material from the credentials endpoint.
            initial_ttl: Duration::from_secs(300),
            refresh_ttl: Duration::from_secs(6),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        })
        .context("start short-TTL REST vended-credential proxy")?;
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended refresh REST fixture lock poisoned"))?;
        if fixture.is_some() {
            bail!("vended refresh REST fixture was initialized more than once");
        }
        let catalog = connector_vended_catalog(VENDED_REFRESH_CATALOG, proxy.uri(), &endpoints)?;
        let target = connector_vended_catalog(VENDED_TARGET_CATALOG, proxy.uri(), &endpoints)?;
        *fixture = Some(VendedRestSystemFixture { rest, proxy });

        let mut config = connector_launch_config();
        // Preserve normal credentials/config while removing inherited marker activation.
        config.child_environment = CrossProcessChildEnvironment::default();
        configure_connector_vended_callers(&mut config);
        config.rpc_trust_fixture = RpcTrustFixture::pem_ip();
        install_vended_catalogs(scenario_root, &mut config, &[catalog], target)?;
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _scenario_root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let (scope, endpoint) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("vended refresh fixture lock poisoned"))?;
            let fixture = fixture
                .as_ref()
                .context("vended refresh fixture not prepared")?;
            (
                format!(
                    "{}/",
                    fixture
                        .rest
                        .endpoints()
                        .rest_warehouse
                        .trim_end_matches('/')
                ),
                format!(
                    "{}/_fixture/vended-credentials/refresh",
                    fixture.proxy.uri()
                ),
            )
        };
        let authority = storage_control_plan::AuthorityIntent {
            catalog: VENDED_TARGET_CATALOG.into(),
            namespace: "vended_refresh_db".into(),
            table: "vended_refresh_target".into(),
            scope,
            endpoint,
            close: false,
        };
        let queries = vec![storage_control_plan::QueryIntent {
            run_token: storage_control_plan::REFRESH_HELD_TOKEN,
            sql: storage_control_plan::held_sql(
                "vended_refresh_catalog",
                "vended_refresh_db",
                "vended_refresh_data",
            ),
            task_protocol_markers: true,
        }];
        let (plan, inputs) =
            storage_control_plan::plan(cluster_size, original_deadline, authority, &queries)?;
        let mut controls = self
            .controls
            .lock()
            .map_err(|_| anyhow::anyhow!("Storage consumer input lock poisoned"))?;
        ensure!(controls.is_none(), "Storage consumer input prepared twice");
        *controls = Some(inputs);
        Ok(Some(plan))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let storage_inputs = self.control_inputs()?;
        let baseline = resource_baseline(context)?;
        let (proxy_uri, warehouse) = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("vended refresh REST fixture lock poisoned"))?;
            let fixture = fixture.as_ref().ok_or_else(|| {
                anyhow::anyhow!("vended refresh REST fixture is missing after cluster launch")
            })?;
            (
                fixture.proxy.uri().to_string(),
                fixture.rest.endpoints().rest_warehouse.clone(),
            )
        };
        let (user, port) = sql_endpoint(context);
        let mut control = {
            context.remaining("connect vended credential refresh control session")?;
            SqlSession::new(&user, port, context.deadline())
        }?;

        const CATALOG: &str = VENDED_REFRESH_CATALOG;
        const DATABASE: &str = "vended_refresh_db";
        const TABLE: &str = "vended_refresh_data";
        for catalog in [CATALOG, VENDED_TARGET_CATALOG] {
            require_preconfigured_catalog(&mut control, catalog, context.deadline())?;
        }
        context.action("write three independent vended data files for the 1FE+3BE long read");
        for range in ["1, 100000", "100001, 200000", "200001, 300000"] {
            control
                .execute(format!(
                    "INSERT INTO {CATALOG}.{DATABASE}.{TABLE} SELECT sequential_number FROM TABLE(sequence({range}))"
                )).map(|_| ())
                .with_context(|| format!("insert vended refresh data range {range}"))?;
        }
        // Each setup write is itself a legitimate short-TTL attempt and can
        // independently refresh. Drain them before taking the audit baseline
        // so the assertion below is attributable to the one long read.
        await_resource_convergence(context, &baseline, "short-TTL vended setup writes")?;

        // Only BE[0] installs the target catalog, so its scan runs there. Observe
        // that worker's real authority before arming the fixture, then make only
        // that consumer request new material.
        const TARGET_TABLE: &str = "vended_refresh_target";
        control
            .execute(format!(
                "INSERT INTO {VENDED_TARGET_CATALOG}.{DATABASE}.{TARGET_TABLE} SELECT sequential_number FROM TABLE(sequence(1, 1000))"
            )).map(|_| ())
            .context("write one targeted vended data file")?;
        let target_sql = format!(
            "SELECT count(*) FROM {VENDED_TARGET_CATALOG}.{DATABASE}.{TARGET_TABLE} WHERE v % 100 = 0"
        );
        let primed: Vec<i64> = control
            .execute(&target_sql)
            .and_then(connector_bigint_rows)
            .context("prime one identified BE authority through a real data read")?;
        ensure!(
            primed == [10],
            "unexpected target priming result: {primed:?}"
        );
        let scope = format!("{}/", warehouse.trim_end_matches('/'));
        let identity = storage_control_plan::identity(context, &storage_inputs)?;
        context.action(format!(
            "BE[0] authority {} at catalog generation {} primed by one-file read",
            identity.key, identity.version
        ));
        await_resource_convergence(context, &baseline, "vended target priming read")?;

        context.action("let the target consumer's material expire between two binary reads");
        thread::sleep(Duration::from_secs(7).min(context.remaining("age vended material")?));
        let renewal_baseline = self.vended_proxy_audit()?;
        {
            let slot = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("vended refresh REST fixture lock poisoned"))?;
            let fixture = slot.as_ref().context("vended refresh fixture missing")?;
            fixture.proxy.arm_targeted_refresh_hold(
                VendedRefreshTarget::new(
                    0,
                    identity.key.clone(),
                    identity.version.clone(),
                    scope,
                    format!("{proxy_uri}/_fixture/vended-credentials/refresh"),
                    SecretValue::new(vended_execution_bearer(0)),
                )?,
                VendedRefreshBehavior::IssueRotatedCredential,
            )?;
        }
        let renewal =
            storage_control_plan::SimpleRead::start_ordinary(context, &user, port, &target_sql)?;
        let phase =
            (|| -> Result<()> {
                let observed = {
                    let slot = self.fixture.lock().map_err(|_| {
                        anyhow::anyhow!("vended refresh REST fixture lock poisoned")
                    })?;
                    let fixture = slot.as_ref().context("vended refresh fixture missing")?;
                    fixture.proxy.wait_for_targeted_refresh(
                        context.remaining("observe identified BE consumer acquisition")?,
                    )?
                };
                ensure!(
                    observed.be_index == 0
                        && observed.authority_id == identity.key
                        && observed.catalog_generation == identity.version
                        && observed.request_sequence.is_some()
                        && observed.mismatched_requests == 0
                        && observed.ambiguous_requests == 0,
                    "vended renewal was not attributable to the selected consumer: {observed:?}"
                );
                {
                    let slot = self.fixture.lock().map_err(|_| {
                        anyhow::anyhow!("vended refresh REST fixture lock poisoned")
                    })?;
                    slot.as_ref()
                        .context("vended refresh fixture missing")?
                        .proxy
                        .release_targeted_refresh()?;
                }
                let renewed = renewal
                    .result
                    .recv_timeout(context.remaining("await target BE renewed data read")?)
                    .context("target BE renewed read did not finish")?
                    .context("target BE renewed read failed")?;
                ensure!(renewed == [10], "renewed target read returned {renewed:?}");
                Ok(())
            })();
        let released = {
            let slot = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("vended refresh REST fixture lock poisoned"));
            slot.and_then(|slot| {
                slot.as_ref()
                    .context("vended refresh fixture missing")?
                    .proxy
                    .release_targeted_refresh()
            })
        };
        renewal.finish_after(
            context,
            &mut control,
            storage_control_plan::with_cleanup(phase, released),
        )?;
        let targeted = {
            let slot = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("vended refresh REST fixture lock poisoned"))?;
            slot.as_ref()
                .context("vended refresh fixture missing")?
                .proxy
                .finish_targeted_refresh_hold()?
        };
        let renewal_audit = self.vended_proxy_audit()?;
        ensure!(
            targeted.response_issued
                && renewal_audit.refreshes > renewal_baseline.refreshes
                && renewal_audit.issued_key_ids.len() == 2,
            "identified consumer did not receive and use rotated material: target={targeted:?}, before={renewal_baseline:?}, after={renewal_audit:?}"
        );
        context.record_phase_observation(
            "identified_consumer_renewal",
            1,
            1,
            1,
            "credentials-endpoint",
            targeted.request_sequence.expect("observed above"),
            "read-succeeded",
            BTreeMap::from([
                ("target_be_index", 0),
                (
                    "target_request_sequence",
                    targeted.request_sequence.expect("observed above"),
                ),
                (
                    "issued_credential_generations",
                    renewal_audit.issued_key_ids.len() as u64,
                ),
            ]),
        )?;
        await_resource_convergence(context, &baseline, "consumer credential renewal read")?;

        // The three-file read retains the original cross-process liveness and
        // reader-cleanup witness. It makes no fixed REST request-count claim:
        // each BE may reuse or refresh its own process-lived authority.
        context.action("start one long-running vended read on all three Backends");
        let read_baseline_logs = backend_log_snapshots(context)?;
        let subscription_baseline = subscription_logs(context)?;
        let held_sql = storage_control_plan::held_sql(CATALOG, DATABASE, TABLE);
        let observed_read = storage_control_plan::HeldRead::start(
            context,
            &storage_inputs,
            &user,
            port,
            storage_control_plan::REFRESH_HELD_TOKEN,
            &held_sql,
        )?;
        let target = &observed_read.read;
        let phase = (|| -> Result<()> {
            let client_query_id = target
                .ready
                .recv_timeout(context.remaining("receive vended read connection id")?)
                .context("vended read ended before publishing its connection id")?;
            ensure!(
                client_query_id == observed_read.client_query_id,
                "reader ready changed the original Pending query identity"
            );
            wait_for_new_reader_on_every_backend(
                context,
                CATALOG,
                "observe a vended unit reader on every Backend",
                &read_baseline_logs,
                AwaitedRead::new(target, "the three-BE vended read"),
            )?;
            let reader_opened = backend_log_snapshots(context)?;
            wait_for_subscription_progress_on_every_backend(
                context,
                "verify every Backend continues the same vended read",
                &read_baseline_logs,
                &reader_opened,
                &subscription_baseline,
                AwaitedRead::new(target, "the three-BE vended read"),
            )?;
            if let Ok(result) = target.done.try_recv() {
                bail!("three-BE vended read terminated before cancellation: {result:?}");
            }
            context.action(format!(
                "cancel the long vended read through its original DELETE handle {client_query_id}"
            ));
            observed_read
                .cancel
                .delete(context.deadline())
                .context("cancel three-BE vended reader")?;
            assert_cancelled_query(
                &target.done,
                context.remaining("await three-BE vended read cancellation")?,
            )?;
            assert_target_connection_remains_usable(
                target,
                context.remaining("verify post-cancellation connection behavior")?,
            )?;
            assert_completed_query_cancellation(&observed_read.cancel, context.deadline())?;
            release_connector_read(target)?;
            Ok(())
        })();
        observed_read.finish_after(context, &mut control, phase)?;
        let reader_logs = wait_for_balanced_reader_lifecycle(
            context,
            "wait for three-BE vended reader close after cancellation",
        )?;
        assert_no_reader_open_after_abort(&reader_logs)?;
        await_resource_convergence(context, &baseline, "short-TTL vended credential refresh")?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended refresh REST fixture lock poisoned"))?
            .take();
        let Some(VendedRestSystemFixture { mut rest, proxy }) = fixture else {
            return Ok(());
        };
        drop(proxy);
        rest.shutdown()
            .context("shutdown isolated vended credential refresh fixture")
    }
}

impl VendedRestRefreshPem {
    fn control_inputs(&self) -> Result<storage_control_plan::Inputs> {
        self.controls
            .lock()
            .map_err(|_| anyhow::anyhow!("Storage consumer input lock poisoned"))?
            .clone()
            .context("Storage consumer plan was not prepared before launch")
    }

    fn vended_proxy_audit(
        &self,
    ) -> Result<novarocks_cluster_harness::vended_rest_catalog::VendedRestCatalogAudit> {
        self.fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended refresh REST fixture lock poisoned"))?
            .as_ref()
            .map(|fixture| fixture.proxy.audit())
            .ok_or_else(|| anyhow::anyhow!("vended refresh REST fixture is missing"))
    }
}

#[derive(Clone, Copy)]
enum VendedCredentialFault {
    TargetedDeadline,
    LateClose,
    Unreachable,
}

struct VendedFaultFixture {
    rest: IsolatedIcebergRestFixture,
    proxy: VendedRestCatalogFixture,
    target_proxy: Option<VendedRestCatalogFixture>,
}

struct VendedCredentialFaultPem {
    kind: VendedCredentialFault,
    fixture: Mutex<Option<VendedFaultFixture>>,
    controls: Mutex<Option<storage_control_plan::Inputs>>,
    unreachable: Mutex<Option<storage_control_plan::UnreachableEndpoint>>,
}

impl VendedCredentialFaultPem {
    fn new(kind: VendedCredentialFault) -> Self {
        Self {
            kind,
            fixture: Mutex::new(None),
            controls: Mutex::new(None),
            unreachable: Mutex::new(None),
        }
    }

    fn control_inputs(&self) -> Result<storage_control_plan::Inputs> {
        self.controls
            .lock()
            .map_err(|_| anyhow::anyhow!("Storage consumer input lock poisoned"))?
            .clone()
            .context("Storage consumer plan was not prepared before launch")
    }

    fn with_fixture<T>(&self, action: impl FnOnce(&VendedFaultFixture) -> Result<T>) -> Result<T> {
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended credential fault fixture lock poisoned"))?;
        action(slot.as_ref().ok_or_else(|| {
            anyhow::anyhow!("vended credential fault fixture is missing after cluster launch")
        })?)
    }
}

impl Scenario for VendedCredentialFaultPem {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.rest")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(CONNECTOR_FIXTURE)
            .with_observation(ScenarioObservation::Prelaunch(
                "selected vended credential fault phase",
            ))
    }

    fn name(&self) -> &'static str {
        match self.kind {
            VendedCredentialFault::TargetedDeadline => {
                "connector/vended-credential-targeted-deadline"
            }
            VendedCredentialFault::LateClose => "connector/vended-credential-late-close",
            VendedCredentialFault::Unreachable => "connector/vended-credential-unreachable",
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        IsolatedIcebergRestFixture::check_private_inputs()
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        const DATABASE: &str = "cad2_vended_db";
        const TABLE: &str = "cad2_vended_data";
        let mut rest = IsolatedIcebergRestFixture::start_until(scenario_root, deadline)
            .context("start isolated REST and MinIO fixture for credential fault")?;
        rest.provision_empty_table(DATABASE, TABLE)
            .context("provision isolated credential fault table")?;
        let endpoints = rest.endpoints().clone();
        let identities = rest
            .provision_vended_s3_identities()
            .context("provision credential fault S3 identities")?;
        let proxy_config = VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: VendedS3Credential::new(
                identities.initial.access_key_id,
                SecretValue::new(identities.initial.secret_access_key),
                SecretValue::new(identities.initial.session_token),
            )?,
            rotated: VendedS3Credential::new(
                identities.rotated.access_key_id,
                SecretValue::new(identities.rotated.secret_access_key),
                SecretValue::new(identities.rotated.session_token),
            )?,
            // Keep the FE metadata grant valid while aging the separate
            // six-second credential obtained by the targeted BE.
            initial_ttl: Duration::from_secs(300),
            refresh_ttl: Duration::from_secs(6),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        };
        let proxy = VendedRestCatalogFixture::start(proxy_config.clone())?;
        let observe_callers = |proxy: &VendedRestCatalogFixture| {
            proxy.observe_callers(
                std::iter::once(VENDED_COORDINATOR_BEARER.to_owned())
                    .chain((0..3).map(vended_execution_bearer))
                    .map(SecretValue::new)
                    .collect(),
            )
        };
        observe_callers(&proxy)?;
        let (reservation, target_proxy) = if matches!(self.kind, VendedCredentialFault::Unreachable)
        {
            let reservation = storage_control_plan::UnreachableEndpoint::prepare()?;
            let target_proxy = VendedRestCatalogFixture::start(proxy_config)?;
            observe_callers(&target_proxy)?;
            target_proxy.advertise_external_refresh_endpoint(reservation.endpoint.clone())?;
            (Some(reservation), Some(target_proxy))
        } else {
            (None, None)
        };
        let (shared, pinned) = if let (Some(target), Some(reservation)) =
            (&target_proxy, &reservation)
        {
            (
                vec![connector_vended_catalog(
                    VENDED_FAULT_SETUP_CATALOG,
                    proxy.uri(),
                    &endpoints,
                )?],
                role_local_vended_catalog(
                    VENDED_FAULT_CATALOG,
                    target.uri(),
                    &endpoints,
                    VENDED_BEARER_ENV,
                    Some(&reservation.endpoint),
                )?,
            )
        } else {
            let pinned = connector_vended_catalog(VENDED_FAULT_CATALOG, proxy.uri(), &endpoints)?;
            (vec![], pinned)
        };
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended credential fault fixture lock poisoned"))?;
        ensure!(
            slot.is_none(),
            "vended credential fault fixture initialized twice"
        );
        *slot = Some(VendedFaultFixture {
            rest,
            proxy,
            target_proxy,
        });

        if let Some(reservation) = reservation {
            let mut endpoint = self
                .unreachable
                .lock()
                .map_err(|_| anyhow::anyhow!("unreachable endpoint input lock poisoned"))?;
            ensure!(endpoint.is_none(), "unreachable endpoint prepared twice");
            *endpoint = Some(reservation);
        }

        let mut config = connector_launch_config();
        // Preserve normal credentials/config while removing inherited marker activation.
        config.child_environment = CrossProcessChildEnvironment::default();
        configure_connector_vended_callers(&mut config);
        config.rpc_trust_fixture = RpcTrustFixture::pem_ip();
        install_vended_catalogs(scenario_root, &mut config, &shared, pinned)?;
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _scenario_root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let (scope, mut endpoint) = self.with_fixture(|fixture| {
            Ok((
                format!(
                    "{}/",
                    fixture
                        .rest
                        .endpoints()
                        .rest_warehouse
                        .trim_end_matches('/')
                ),
                format!(
                    "{}/_fixture/vended-credentials/refresh",
                    fixture.proxy.uri()
                ),
            ))
        })?;
        if matches!(self.kind, VendedCredentialFault::Unreachable) {
            endpoint = self
                .unreachable
                .lock()
                .map_err(|_| anyhow::anyhow!("unreachable endpoint input lock poisoned"))?
                .as_ref()
                .context("unreachable endpoint was not prepared before launch")?
                .endpoint
                .clone();
        }
        let authority = storage_control_plan::AuthorityIntent {
            catalog: VENDED_FAULT_CATALOG.into(),
            namespace: "cad2_vended_db".into(),
            table: "cad2_vended_data".into(),
            scope,
            endpoint,
            close: matches!(self.kind, VendedCredentialFault::LateClose),
        };
        let sql = "SELECT count(*) FROM cad2_vended_catalog.cad2_vended_db.cad2_vended_data WHERE v % 100 = 0".to_string();
        let mut queries = Vec::new();
        if !matches!(self.kind, VendedCredentialFault::Unreachable) {
            queries.push(storage_control_plan::QueryIntent {
                run_token: storage_control_plan::FAULT_PRIME_TOKEN,
                sql: sql.clone(),
                task_protocol_markers: false,
            });
        }
        queries.push(storage_control_plan::QueryIntent {
            run_token: storage_control_plan::FAULT_READ_TOKEN,
            sql: sql.clone(),
            task_protocol_markers: false,
        });
        if matches!(self.kind, VendedCredentialFault::LateClose) {
            queries.push(storage_control_plan::QueryIntent {
                run_token: storage_control_plan::FAULT_FOLLOWUP_TOKEN,
                sql,
                task_protocol_markers: false,
            });
        }
        let (plan, inputs) =
            storage_control_plan::plan(cluster_size, original_deadline, authority, &queries)?;
        let mut controls = self
            .controls
            .lock()
            .map_err(|_| anyhow::anyhow!("Storage consumer input lock poisoned"))?;
        ensure!(controls.is_none(), "Storage consumer input prepared twice");
        *controls = Some(inputs);
        Ok(Some(plan))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let storage_inputs = self.control_inputs()?;
        let baseline = resource_baseline(context)?;
        let (proxy_uri, scope) = self.with_fixture(|fixture| {
            Ok((
                fixture.proxy.uri().to_string(),
                format!(
                    "{}/",
                    fixture
                        .rest
                        .endpoints()
                        .rest_warehouse
                        .trim_end_matches('/')
                ),
            ))
        })?;
        let (user, port) = sql_endpoint(context);
        let mut control = {
            context.remaining("connect credential fault control session")?;
            SqlSession::new(&user, port, context.deadline())
        }?;
        const CATALOG: &str = VENDED_FAULT_CATALOG;
        const DATABASE: &str = "cad2_vended_db";
        const TABLE: &str = "cad2_vended_data";
        let setup_catalog = if matches!(self.kind, VendedCredentialFault::Unreachable) {
            VENDED_FAULT_SETUP_CATALOG
        } else {
            CATALOG
        };
        require_preconfigured_catalog(&mut control, setup_catalog, context.deadline())?;
        control
            .execute(format!(
                "INSERT INTO {setup_catalog}.{DATABASE}.{TABLE} SELECT sequential_number FROM TABLE(sequence(1, 1000))"
            )).map(|_| ())
            .context("write one CAD-2 vended data file")?;
        await_resource_convergence(context, &baseline, "credential fault setup write")?;

        let read_sql =
            format!("SELECT count(*) FROM {CATALOG}.{DATABASE}.{TABLE} WHERE v % 100 = 0");
        if matches!(self.kind, VendedCredentialFault::Unreachable) {
            let endpoint = self
                .unreachable
                .lock()
                .map_err(|_| anyhow::anyhow!("unreachable endpoint input lock poisoned"))?
                .take()
                .context("unreachable endpoint reservation was already consumed")?
                .release_and_verify(context)?;
            ensure!(
                endpoint == storage_inputs.intent.endpoint,
                "runtime endpoint differs from frozen Storage intent"
            );
            require_preconfigured_catalog(&mut control, CATALOG, context.deadline())?;
            context.action(format!(
                "target catalog announces an unavailable loopback endpoint {endpoint}"
            ));
            let before = self.with_fixture(|fixture| Ok(fixture.proxy.audit()))?;
            let observed = storage_control_plan::observed_outcome(
                context,
                &storage_inputs,
                &mut control,
                storage_control_plan::FAULT_READ_TOKEN,
                &read_sql,
            )?;
            let error = observed
                .result
                .err()
                .context("target BE cannot connect to its advertised endpoint")?;
            storage_control_plan::assert_acquisition_failure(
                context,
                &observed.snapshot,
                3,
                &error,
            )?;
            let identity = storage_control_plan::identity(context, &storage_inputs)?;
            context.action(format!(
                "BE[0] authority {} uses the target catalog generation {}",
                identity.key, identity.version
            ));
            let (after, target) = self.with_fixture(|fixture| {
                let target = fixture
                    .target_proxy
                    .as_ref()
                    .context("unreachable catalog has no independent REST origin")?;
                Ok((fixture.proxy.audit(), target.audit()))
            })?;
            ensure!(
                target.table_loads > 0 && target.refreshes == 0,
                "the target REST origin must announce credentials without accepting a refresh: {target:?}"
            );
            ensure!(
                after.refreshes == before.refreshes,
                "connect-refusal case unexpectedly reached the working fixture endpoint: before={before:?}, after={after:?}"
            );
            context.record_phase_observation(
                "target_catalog_unreachable",
                1,
                1,
                1,
                "credentials-endpoint",
                0,
                "connect-refused",
                BTreeMap::from([
                    ("target_be_index", 0),
                    (
                        "working_endpoint_refreshes",
                        after.refreshes - before.refreshes,
                    ),
                ]),
            )?;
            await_resource_convergence(context, &baseline, "unreachable target BE catalog")?;
            wait_for_backend_logs(
                context,
                "settle unreachable-case connector readers",
                |logs| {
                    logs.iter().all(|log| {
                        let (opens, closes) = reader_counts(log);
                        opens == closes
                    })
                },
            )?;
            return Ok(());
        }
        let first: Vec<i64> = storage_control_plan::query(
            context,
            &storage_inputs,
            &mut control,
            storage_control_plan::FAULT_PRIME_TOKEN,
            &read_sql,
        )
        .context("prime BE authority with one real file read")?;
        ensure!(first == [10], "unexpected priming read result: {first:?}");
        let identity = storage_control_plan::identity(context, &storage_inputs)?;
        context.action(format!(
            "target BE[0] authority {} catalog generation {}",
            identity.key, identity.version
        ));
        await_resource_convergence(context, &baseline, "credential fault priming read")?;

        context.action("let target BE material expire before its next data request");
        thread::sleep(Duration::from_secs(7).min(context.remaining("age target material")?));
        let endpoint = format!("{proxy_uri}/_fixture/vended-credentials/refresh");
        self.with_fixture(|fixture| {
            let target = VendedRefreshTarget::new(
                0,
                identity.key.clone(),
                identity.version.clone(),
                scope.clone(),
                endpoint,
                SecretValue::new(vended_execution_bearer(0)),
            )?;
            if matches!(self.kind, VendedCredentialFault::TargetedDeadline) {
                fixture.proxy.arm_targeted_refresh_retry_hold(target)
            } else {
                fixture.proxy.arm_targeted_refresh_hold(
                    target,
                    VendedRefreshBehavior::IssueRotatedCredential,
                )
            }
        })?;

        let started = std::time::Instant::now();
        let read = storage_control_plan::SimpleRead::start(
            context,
            &storage_inputs,
            &user,
            port,
            storage_control_plan::FAULT_READ_TOKEN,
            &read_sql,
        )?;
        let read_result = &read.result;
        let phase = (|| {
            let observed = self.with_fixture(|fixture| {
                fixture
                    .proxy
                    .wait_for_targeted_refresh(context.remaining("observe BE[0] acquisition")?)
                    .with_context(|| format!(
                        "REST caller counts in FE, BE[0], BE[1], BE[2] order with unknown count: {:?}",
                        fixture.proxy.caller_audit(),
                    ))
            })?;
            ensure!(
                observed.be_index == 0
                    && observed.authority_id == identity.key
                    && observed.catalog_generation == identity.version
                    && observed.request_sequence.is_some()
                    && observed.mismatched_requests == 0
                    && observed.ambiguous_requests == 0,
                "targeted fixture request was not attributable to BE[0]: {observed:?}"
            );
            context.action(format!(
                "BE[0] targeted refresh request sequence {} entered",
                observed.request_sequence.expect("checked")
            ));

            match self.kind {
                VendedCredentialFault::TargetedDeadline => {
                    let error = read_result
                        .recv_timeout(context.remaining("await bounded BE acquisition failure")?)
                        .context("held acquisition did not return within scenario budget")?
                        .err()
                        .context("held acquisition must fail its own deadline")?;
                    let original_read_elapsed = started.elapsed();
                    ensure!(
                        original_read_elapsed < Duration::from_secs(50),
                        "targeted acquisition exceeded its D5 combined bound"
                    );
                    let terminal = read.terminal_snapshot(context, &error)?;
                    storage_control_plan::assert_acquisition_failure(
                        context, &terminal, 1, &error,
                    )?;
                    self.with_fixture(|fixture| fixture.proxy.release_targeted_refresh())?;
                    context.record_phase_observation(
                        "targeted_connector_deadline",
                        1,
                        1,
                        1,
                        "credentials-endpoint",
                        observed.request_sequence.expect("checked"),
                        "bounded-failure",
                        BTreeMap::from([
                            ("target_be_index", 0),
                            (
                                "target_request_sequence",
                                observed.request_sequence.expect("checked"),
                            ),
                        ]),
                    )?;
                }
                VendedCredentialFault::LateClose => {
                    let closed =
                        storage_control_plan::close(context, &storage_inputs, &identity.key)?;
                    self.with_fixture(|fixture| fixture.proxy.release_targeted_refresh())?;
                    let late = storage_control_plan::late(context, &storage_inputs, &identity.key)?;
                    let applied_before = debug_close_counter(&closed, "refreshes_applied")?;
                    let applied_after = debug_close_counter(&late, "refreshes_applied")?;
                    let discarded_before = debug_close_counter(&closed, "late_results_discarded")?;
                    let discarded_after = debug_close_counter(&late, "late_results_discarded")?;
                    ensure!(
                        applied_after == applied_before && discarded_after > discarded_before,
                        "closed authority did not fence its late connector result: closed={closed:?}, late={late:?}"
                    );
                    let error = read_result
                        .recv_timeout(context.remaining("await closed authority waiter")?)
                        .context("closed authority waiter did not return")?
                        .err()
                        .context("closed authority waiter must not use late success")?;
                    let terminal = read.terminal_snapshot(context, &error)?;
                    storage_control_plan::assert_acquisition_failure(
                        context, &terminal, 2, &error,
                    )?;
                    let subsequent = storage_control_plan::observed_outcome(
                        context,
                        &storage_inputs,
                        &mut control,
                        storage_control_plan::FAULT_FOLLOWUP_TOKEN,
                        &read_sql,
                    )?;
                    let subsequent_error = subsequent
                        .result
                        .err()
                        .context("closed authority must reject a later read")?;
                    storage_control_plan::assert_acquisition_failure(
                        context,
                        &subsequent.snapshot,
                        2,
                        &subsequent_error,
                    )?;
                    context.record_phase_observation(
                        "late_success_after_close",
                        1,
                        1,
                        1,
                        "credentials-endpoint",
                        observed.request_sequence.expect("checked"),
                        "discarded",
                        BTreeMap::from([
                            ("target_be_index", 0),
                            (
                                "target_request_sequence",
                                observed.request_sequence.expect("checked"),
                            ),
                            (
                                "refreshes_applied_after_close",
                                applied_after - applied_before,
                            ),
                            (
                                "late_results_discarded_delta",
                                discarded_after - discarded_before,
                            ),
                        ]),
                    )?;
                }
                VendedCredentialFault::Unreachable => unreachable!("handled before targeted hold"),
            }
            Ok(observed)
        })();
        let released = self.with_fixture(|fixture| fixture.proxy.release_targeted_refresh());
        let phase = storage_control_plan::with_cleanup(phase, released);
        let observed = read.finish_after(context, &mut control, phase)?;
        let final_audit = self.with_fixture(|fixture| {
            fixture
                .proxy
                .targeted_refresh_audit()
                .ok_or_else(|| anyhow::anyhow!("target audit missing"))
        })?;
        ensure!(
            final_audit.request_sequence == observed.request_sequence
                && final_audit.matching_requests >= 1
                && final_audit.mismatched_requests == 0
                && final_audit.ambiguous_requests == 0
                && final_audit.released
                && (matches!(self.kind, VendedCredentialFault::TargetedDeadline)
                    || final_audit.response_issued)
                && (!matches!(self.kind, VendedCredentialFault::TargetedDeadline)
                    || !final_audit.response_issued),
            "targeted fixture lost its exact consumer witness: {final_audit:?}"
        );
        context.action(format!(
            "BE[0] acquisition stayed attributable across {} matching HTTP request(s); fixture issued credential={}",
            final_audit.matching_requests, final_audit.response_issued
        ));
        await_resource_convergence(context, &baseline, "credential fault read")?;
        wait_for_backend_logs(
            context,
            "settle credential-fault connector readers",
            |logs| {
                logs.iter().all(|log| {
                    let (opens, closes) = reader_counts(log);
                    opens == closes
                })
            },
        )?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        // Release a prelaunch-only reservation even if startup/run failed.
        self.unreachable
            .lock()
            .map_err(|_| anyhow::anyhow!("unreachable endpoint input lock poisoned"))?
            .take();
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("vended credential fault fixture lock poisoned"))?
            .take();
        let Some(VendedFaultFixture {
            mut rest,
            proxy,
            target_proxy,
        }) = fixture
        else {
            return Ok(());
        };
        drop(target_proxy);
        drop(proxy);
        rest.shutdown()
            .context("shutdown CAD-2 vended credential fault fixture")
    }
}

fn debug_close_counter(record: &BTreeMap<String, String>, field: &str) -> Result<u64> {
    record
        .get(field)
        .ok_or_else(|| anyhow::anyhow!("debug close record omitted {field}"))?
        .parse::<u64>()
        .with_context(|| format!("parse debug close {field}"))
}

/// Proves a Coordinator restart reloads the same role-local catalog
/// without invalidating catalog runtimes retained by the live Backends.
#[derive(Default)]
struct CatalogFeRestartCache {
    rest_catalogs: StaticRestCatalogs,
    controls: connector_control_plan::Owner,
}

impl CatalogFeRestartCache {
    const CATALOG: &str = "catalog_fe_restart_cache";
}

impl CatalogFeRestartCache {
    fn control_recipe() -> Recipe {
        let (catalog, database, table) = (
            "catalog_fe_restart_cache",
            "catalog_fe_restart_db",
            "catalog_fe_restart_data",
        );
        let mut statements = materialized_inserts(
            catalog,
            database,
            table,
            ["1, 100000", "100001, 200000", "200001, 300000"],
        );
        statements.extend([
            Spec::observed(count_sql(catalog, database, table), &[READER, MATERIAL]),
            observe_reader(held_sql(catalog, database, table)),
            Spec::observed(count_sql(catalog, database, table), &[READER, MATERIAL])
                .after_fe_restart(),
        ]);
        Recipe::statements(statements).with_coordinator_restart()
    }
}

impl Scenario for CatalogFeRestartCache {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "catalog reads including the replacement coordinator",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/catalog-fe-restart-cache"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let catalog = self.rest_catalogs.catalog(
            scenario_root,
            deadline,
            Self::CATALOG,
            "catalog-fe-restart-warehouse",
        )?;
        let mut launch = connector_control_plan::launch_config();
        // The exited coordinator's Tasks stay until each worker gives up on it.
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "task.client.timeout",
            "10s",
        );
        install_role_local_catalogs(scenario_root, &mut launch, &[catalog])?;
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            let catalog = Self::CATALOG;
            const DATABASE: &str = "catalog_fe_restart_db";
            const TABLE: &str = "catalog_fe_restart_data";
            require_preconfigured_catalog(&mut control, catalog, context.deadline())?;
            connector_control_plan::populate_observed_fixture(
                context,
                &self.controls,
                &mut control,
                catalog,
                DATABASE,
                TABLE,
            )?;

            context.action("warm the exact catalog runtime on every Backend");
            let warm_rows: Vec<i64> = connector_control_plan::query(
                context,
                &self.controls.take(3)?,
                &mut control,
                &format!("SELECT count(*) FROM {catalog}.{DATABASE}.{TABLE}"),
            )
            .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))
            .context("warm catalog runtime before FE restart")?;
            if warm_rows != [300_000] {
                bail!("warm catalog read returned {warm_rows:?}, expected [300000]");
            }
            let warm_logs = wait_for_open_reader_on_every_backend(
                context,
                catalog,
                "observe warm catalog readers on every Backend",
            )?;
            let warm_versions = reader_catalog_versions(&warm_logs, catalog)?;
            let materializations_before = catalog_materialization_counts(&warm_logs);

            context.action("start an in-flight query before the Coordinator restart");
            let selected = self.controls.take(4)?;
            let owned =
                connector_control_plan::Reader::start(context, &selected, &user, port, None)?;
            let target = &owned.read;
            let mut fe_exited = false;
            let phase = (|| -> Result<()> {
                target
                    .ready
                    .recv_timeout(context.remaining("receive in-flight reader connection id")?)
                    .context("in-flight reader terminated before FE restart")?;
                wait_for_new_reader_on_every_backend(
                    context,
                    catalog,
                    "observe in-flight readers before FE restart",
                    &warm_logs,
                    AwaitedRead::new(target, "the in-flight FE restart reader"),
                )?;

                context.action(
                    "restart the Coordinator and require its in-flight client query to fail",
                );
                let deadline = context.deadline();
                context
                    .handle()
                    .restart_fe_until(deadline)
                    .context("restart FE while catalog reader is in flight")?;
                fe_exited = true;
                assert_connection_killed_query(
                    &target.done,
                    context.remaining("await in-flight query failure after FE restart")?,
                )?;
                // P08 retires the old same-socket reentry assertion. A fresh
                // HTTP POST can reach the restored FE and is not that socket.
                // Original in-flight failure, real FE exit and all RPC data
                // restoration oracles remain independently checked.

                release_connector_read(target)?;
                Ok(())
            })();
            if fe_exited {
                owned.finish_after_fe_exit(context, &mut control, phase)?;
            } else {
                owned.finish_after(context, &mut control, phase)?;
            }

            context.action("read through the restored Coordinator catalog projection");
            let before_restored_read = backend_log_snapshots(context)?;
            let mut restored = SqlSession::new(&user, port, context.deadline())?;
            (|| -> Result<()> {
                let restored_rows: Vec<i64> = connector_control_plan::query(
                    context,
                    &self.controls.take(5)?,
                    &mut restored,
                    &format!("SELECT count(*) FROM {catalog}.{DATABASE}.{TABLE}"),
                )
                .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))
                .context("read catalog after FE restart")?;
                if restored_rows != [300_000] {
                    bail!("restored catalog read returned {restored_rows:?}, expected [300000]");
                }
                let restored_logs = wait_for_backend_logs(
                    context,
                    "observe post-restart readers on every Backend",
                    |logs| {
                        logs.iter()
                            .zip(&before_restored_read)
                            .all(|(current, previous)| {
                                reader_open_lines(current, catalog).count()
                                    > reader_open_lines(previous, catalog).count()
                            })
                    },
                )?;
                let restored_versions =
                    reader_catalog_versions_after(&restored_logs, &before_restored_read, catalog)?;
                if restored_versions != warm_versions {
                    bail!(
                        "FE restart changed retained catalog versions: before={warm_versions:?}, after={restored_versions:?}"
                    );
                }
                let materializations_after = catalog_materialization_counts(&restored_logs);
                if materializations_after != materializations_before {
                    bail!(
                        "FE restart rematerialized retained catalog runtimes: before={materializations_before:?}, after={materializations_after:?}"
                    );
                }

                await_resource_convergence(context, &baseline, "FE restart catalog cache")?;
                Ok(())
            })()
        })()
    }
}

/// Two role-local catalog files with simultaneously active
/// object-store credential generations. The two fixtures deliberately accept
/// different key IDs, so a successful read plus their request logs proves that
/// each catalog stayed on its exact declared credential generation.
#[derive(Default)]
struct StaticCredentialGeneration {
    fixtures: Mutex<Option<StaticCredentialFixtures>>,
    controls: connector_control_plan::Owner,
}

/// Exercises the cache key boundary on the same topology as static
/// credentials, but is independently selectable by the M1 acceptance gate.
#[derive(Default)]
struct AccessDomainCacheIsolation {
    fixtures: Mutex<Option<StaticCredentialFixtures>>,
    controls: connector_control_plan::Owner,
}

struct StaticCredentialFixtures {
    cache: Option<tempfile::TempDir>,
    rest: [LocalWarehouseRestFixture; 2],
    blue: LoopbackS3Fixture,
    green: LoopbackS3Fixture,
}

const STATIC_BLUE_CATALOG: &str = "cca_static_blue";
const STATIC_GREEN_CATALOG: &str = "cca_static_green";
const STATIC_BLUE_KEY_ID: &str = "cca-static-blue-key";
const STATIC_GREEN_KEY_ID: &str = "cca-static-green-key";
const STATIC_BLUE_KEY_SECRET: &str = "cca-static-blue-secret";
const STATIC_GREEN_KEY_SECRET: &str = "cca-static-green-secret";
const COLLISION_BLUE_CATALOG: &str = "cca_cache_domain_blue";
const COLLISION_GREEN_CATALOG: &str = "cca_cache_domain_green";
const COLLISION_DATABASE: &str = "cache_domain_db";
const COLLISION_TABLE: &str = "cache_domain_data";
const COLLISION_WAREHOUSE: &str = "s3://cca-cache-domain-collision/warehouse";

impl StaticCredentialGeneration {
    fn control_recipe() -> Recipe {
        Recipe::statements(vec![
            observe_reader(sum_sql(
                "cca_static_blue",
                "static_blue_db",
                "static_blue_data",
            )),
            observe_reader(sum_sql(
                "cca_static_green",
                "static_green_db",
                "static_green_data",
            )),
        ])
    }
}

impl Scenario for StaticCredentialGeneration {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("object-storage")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader for each credential generation",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/static-credential-generation"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        static_credential_launch_config(&self.fixtures, root, deadline, false, None)
    }

    fn teardown(&self) -> Result<()> {
        shutdown_static_credentials(&self.fixtures)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            run_static_credential_generation(
                context,
                &mut control,
                &self.controls,
                &self.fixtures,
            )?;
            await_resource_convergence(context, &baseline, "static credential generation reads")?;
            Ok(())
        })()
    }
}

impl AccessDomainCacheIsolation {
    fn control_recipe() -> Recipe {
        Recipe::statements(
            [
                COLLISION_BLUE_CATALOG,
                COLLISION_BLUE_CATALOG,
                COLLISION_GREEN_CATALOG,
                COLLISION_BLUE_CATALOG,
            ]
            .into_iter()
            .map(|catalog| {
                Spec::observed(
                    sum_sql(catalog, COLLISION_DATABASE, COLLISION_TABLE),
                    &[READER, GRPC],
                )
                .with_split_windows()
            })
            .collect(),
        )
    }
}

impl Scenario for AccessDomainCacheIsolation {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("object-storage")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        let mut declaration = crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize cold, warm and retained reads on the preferred workers",
            ));
        for path in [
            "src/scenarios/connector/cache_affinity.rs",
            "src/scenarios/connector_scan_metrics.rs",
            "src/scenarios/connector_control_plan.rs",
            "src/scenarios/trino_protocol.rs",
            "src/scenarios/trino_protocol/query_observation.rs",
            "src/scenarios/sql_execution_controls.rs",
        ] {
            declaration
                .owned_inputs
                .push(crate::scenario::definition_input(
                    path,
                    novarocks_test_functional_catalog::InputKind::Container,
                ));
        }
        declaration
    }

    fn name(&self) -> &'static str {
        "connector/access-domain-cache-isolation"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        static_credential_launch_config(&self.fixtures, root, deadline, true, None)
    }

    fn teardown(&self) -> Result<()> {
        shutdown_static_credentials(&self.fixtures)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            run_access_domain_cache_isolation(
                context,
                &mut control,
                &self.controls,
                &self.fixtures,
            )?;
            await_resource_convergence(context, &baseline, "access-domain cache isolation")?;
            Ok(())
        })()
    }
}

fn shutdown_static_credentials(fixtures: &Mutex<Option<StaticCredentialFixtures>>) -> Result<()> {
    let fixtures = fixtures
        .lock()
        .map_err(|_| anyhow::anyhow!("static credential fixture lock poisoned"))?
        .take();
    if let Some(mut fixtures) = fixtures {
        let [blue, green] = &mut fixtures.rest;
        let rest = with_cleanup(blue.shutdown(), green.shutdown());
        let cache = fixtures
            .cache
            .map_or(Ok(()), |tree| tree.close().map_err(Into::into));
        with_cleanup(rest, cache)?;
    }
    Ok(())
}

fn static_credential_launch_config(
    fixtures: &Mutex<Option<StaticCredentialFixtures>>,
    root: &Path,
    deadline: std::time::Instant,
    colliding: bool,
    case: Option<cache_affinity::Case>,
) -> Result<ScenarioLaunchConfig> {
    let mut fixtures = fixtures
        .lock()
        .map_err(|_| anyhow::anyhow!("static credential fixture lock poisoned"))?;
    ensure!(
        fixtures.is_none(),
        "static credential fixtures were already initialized"
    );
    let definitions = if colliding {
        [
            (COLLISION_BLUE_CATALOG, COLLISION_WAREHOUSE),
            (COLLISION_GREEN_CATALOG, COLLISION_WAREHOUSE),
        ]
    } else {
        [
            (STATIC_BLUE_CATALOG, "s3://cca-static-blue/warehouse"),
            (STATIC_GREEN_CATALOG, "s3://cca-static-green/warehouse"),
        ]
    };
    let start_s3 = |key: &str| {
        let config = if colliding {
            collision_loopback_s3_config(key)
        } else {
            LoopbackS3Config::for_access_key(key)
        };
        LoopbackS3Fixture::start(config)
    };
    let blue = start_s3(STATIC_BLUE_KEY_ID).context("start blue loopback S3 fixture")?;
    let green = start_s3(STATIC_GREEN_KEY_ID).context("start green loopback S3 fixture")?;
    let [blue_definition, green_definition] = definitions;
    let rest = [
        LocalWarehouseRestFixture::start_loopback_s3(
            root,
            "static-blue",
            deadline,
            LoopbackS3RestStorage {
                warehouse_uri: blue_definition.1,
                endpoint: blue.endpoint(),
                access_key_id: STATIC_BLUE_KEY_ID,
                secret_access_key: STATIC_BLUE_KEY_SECRET,
            },
        )?,
        LocalWarehouseRestFixture::start_loopback_s3(
            root,
            "static-green",
            deadline,
            LoopbackS3RestStorage {
                warehouse_uri: green_definition.1,
                endpoint: green.endpoint(),
                access_key_id: STATIC_GREEN_KEY_ID,
                secret_access_key: STATIC_GREEN_KEY_SECRET,
            },
        )?,
    ];
    let mut launch = static_credential_role_config(
        root,
        [
            (blue_definition.0, &rest[0], blue.endpoint()),
            (green_definition.0, &rest[1], green.endpoint()),
        ],
        colliding,
        case,
    )?;
    let cache = if colliding {
        let tree = tempfile::tempdir_in(root)?;
        reader_cache(
            tree.path(),
            &mut launch.config_overlay,
            case.is_some_and(cache_affinity::Case::zero_ttl),
        )?;
        cache_affinity::configure(case, &mut launch.config_overlay);
        Some(tree)
    } else {
        None
    };
    *fixtures = Some(StaticCredentialFixtures {
        blue,
        green,
        rest,
        cache,
    });
    Ok(launch)
}

fn collision_loopback_s3_config(access_key_id: &str) -> LoopbackS3Config {
    let mut config = LoopbackS3Config::for_access_key(access_key_id);
    // The source corpus and its same-length canonical copies are both kept
    // only for this bounded collision setup. The default 128-object ceiling
    // cannot retain both graphs after three Iceberg commits.
    config.max_objects = 256;
    config
}

fn run_static_credential_generation(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    controls: &connector_control_plan::Owner,
    fixtures: &Mutex<Option<StaticCredentialFixtures>>,
) -> Result<()> {
    context.action("write three blue and three green S3 Iceberg files through StaticFile catalogs");
    create_static_catalog_table_and_data(
        control,
        STATIC_BLUE_CATALOG,
        "static_blue_db",
        "static_blue_data",
        ["1, 100000", "100001, 200000", "200001, 300000"],
    )?;
    create_static_catalog_table_and_data(
        control,
        STATIC_GREEN_CATALOG,
        "static_green_db",
        "static_green_data",
        ["300001, 400000", "400001, 500000", "500001, 600000"],
    )?;

    context.action("read the blue static credential catalog through every backend");
    let _blue_profile = static_catalog_profile(
        control,
        &count_sql(STATIC_BLUE_CATALOG, "static_blue_db", "static_blue_data"),
    )?;
    let rows: Vec<i64> = connector_control_plan::query(
        context,
        &controls.take(0)?,
        control,
        &connector_control_plan::sum_sql(STATIC_BLUE_CATALOG, "static_blue_db", "static_blue_data"),
    )
    .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))?;
    ensure!(
        rows == [45_000_150_000],
        "static credential catalog sum returned {rows:?}, expected [45_000_150_000]"
    );
    let blue_logs = wait_for_open_reader_on_every_backend(
        context,
        STATIC_BLUE_CATALOG,
        "observe every BE read the blue static credential generation",
    )?;
    assert_static_reader_opened_on_every_backend(&blue_logs, STATIC_BLUE_CATALOG)?;

    context.action("read the green static credential catalog through every backend");
    let _green_profile = static_catalog_profile(
        control,
        &count_sql(STATIC_GREEN_CATALOG, "static_green_db", "static_green_data"),
    )?;
    let rows: Vec<i64> = connector_control_plan::query(
        context,
        &controls.take(1)?,
        control,
        &connector_control_plan::sum_sql(
            STATIC_GREEN_CATALOG,
            "static_green_db",
            "static_green_data",
        ),
    )
    .and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))?;
    ensure!(
        rows == [135_000_150_000],
        "static credential catalog sum returned {rows:?}, expected [135_000_150_000]"
    );
    let green_logs = wait_for_open_reader_on_every_backend(
        context,
        STATIC_GREEN_CATALOG,
        "observe every BE read the green static credential generation",
    )?;
    assert_static_reader_opened_on_every_backend(&green_logs, STATIC_GREEN_CATALOG)?;

    let fixtures = fixtures
        .lock()
        .map_err(|_| anyhow::anyhow!("static credential fixture lock poisoned"))?;
    let fixtures = fixtures
        .as_ref()
        .context("static credential fixtures were not retained through scenario execution")?;
    assert_fixture_used_only_expected_key(
        "blue",
        &fixtures.blue.request_log(),
        STATIC_BLUE_KEY_ID,
    )?;
    assert_fixture_used_only_expected_key(
        "green",
        &fixtures.green.request_log(),
        STATIC_GREEN_KEY_ID,
    )?;
    context.action("proved blue/v1 and green/v2 reads used distinct exact role-local S3 keys");
    Ok(())
}

fn run_access_domain_cache_isolation(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    controls: &connector_control_plan::Owner,
    fixtures: &Mutex<Option<StaticCredentialFixtures>>,
) -> Result<()> {
    check_disk_managers(context)?;
    context.action("write colliding blue and green Iceberg corpora at one S3 URI");
    create_static_catalog_table_and_data(
        control,
        STATIC_BLUE_CATALOG,
        COLLISION_DATABASE,
        COLLISION_TABLE,
        ["100001, 200000", "200001, 300000", "300001, 400000"],
    )?;
    create_static_catalog_table_and_data(
        control,
        STATIC_GREEN_CATALOG,
        COLLISION_DATABASE,
        COLLISION_TABLE,
        ["100002, 200001", "200002, 300001", "300002, 400001"],
    )?;

    let fixtures = fixtures
        .lock()
        .map_err(|_| anyhow::anyhow!("static credential fixture lock poisoned"))?;
    let fixtures = fixtures
        .as_ref()
        .context("static credential fixtures were not retained through scenario execution")?;
    let canonical_data_paths = canonicalize_collision_corpus(&fixtures.blue, &fixtures.green)?;

    ensure!(
        fixtures.blue.endpoint_id() != fixtures.green.endpoint_id(),
        "shared S3 endpoint"
    );
    let blue = (&fixtures.blue, STATIC_BLUE_KEY_ID, 75_000_150_000);
    let green = (&fixtures.green, STATIC_GREEN_KEY_ID, 75_000_450_000);
    // Both tables are fully committed before the first cacheable manifest read.
    // Keep this window free of writes and independent reads of canonical data.
    for (index, (label, (store, key, expected), cold)) in [
        ("blue cold", blue, true),
        ("blue warm", blue, false),
        ("green cold", green, true),
        ("blue retained", blue, false),
    ]
    .into_iter()
    .enumerate()
    {
        let other = if store.endpoint_id() == fixtures.blue.endpoint_id() {
            &fixtures.green
        } else {
            &fixtures.blue
        };
        let offset = store.request_count();
        let inactive = other.request_count();
        context.action(label);
        let selected = controls.take(index)?;
        let token = selected.statement.token.clone();
        let source = scan_metrics::aggregate(context, selected, expected)?;
        let catalog = if index == 2 {
            COLLISION_GREEN_CATALOG
        } else {
            COLLISION_BLUE_CATALOG
        };
        let inventory = cache_affinity::inventory(store, &canonical_data_paths)?;
        let workers =
            cache_affinity::verify(context, &token, catalog, &inventory, &[0, 1, 2], Some(1))?;
        ensure!(
            source.workers == workers,
            "chosen workers did not read the collision data"
        );
        let external = source.external;
        ensure!(
            if cold {
                external > 0
            } else {
                source.cached > 0 && external == 0
            },
            "unexpected cache reads: {source:?}"
        );
        let delivered =
            observe_collision(context, store, offset, key, &canonical_data_paths, cold)?;
        ensure!(
            delivered == external,
            "{label} delivered={delivered}, Task external={external}"
        );
        ensure!(
            !other
                .request_log()
                .iter()
                .any(|r| r.ordinal > inactive && r.method == "GET" && r.path.ends_with(".parquet")),
            "{label} used the wrong endpoint"
        );
        for worker in 0..ACCEPTANCE_WORKERS {
            if !workers.contains(&context.handle().worker_process_id(worker)?.to_string()) {
                continue;
            }
            let metrics = context.handle().worker_metrics_text(worker)?;
            ensure!(
                disk_stat(&metrics, "retained")? > 0
                    && disk_stat(&metrics, "evictions")? == 0
                    && disk_stat(&metrics, "fill_failures")? == 0,
                "{label} did not retain all pages"
            );
        }
    }
    assert_fixture_used_only_expected_key(
        "blue collision",
        &fixtures.blue.request_log(),
        STATIC_BLUE_KEY_ID,
    )?;
    assert_fixture_used_only_expected_key(
        "green collision",
        &fixtures.green.request_log(),
        STATIC_GREEN_KEY_ID,
    )?;
    context.action(
        "proved a same-URI, same-size, same-mtime cross-endpoint corpus did not reuse blue cache data",
    );
    Ok(())
}

fn canonicalize_collision_corpus(
    blue: &LoopbackS3Fixture,
    green: &LoopbackS3Fixture,
) -> Result<BTreeMap<String, usize>> {
    let blue_objects = blue.object_snapshot_for_test();
    let green_objects = green.object_snapshot_for_test();
    let mappings = collision_data_path_mapping(&blue_objects, &green_objects)?;
    for blue_object in blue_objects
        .iter()
        .filter(|object| object.key.ends_with(".avro"))
    {
        let bytes = rewrite_fixed_width_paths(&blue_object.bytes, &mappings.replacements)?;
        blue.replace_object_for_test(LoopbackS3Object {
            bucket: blue_object.bucket.clone(),
            key: blue_object.key.clone(),
            bytes,
        })?;
    }
    for blue_object in blue_objects
        .iter()
        .filter(|object| object.key.ends_with(".parquet"))
    {
        let target_key = mappings
            .replacements
            .get(&blue_object.key)
            .context("blue collision data object has no green canonical path")?;
        blue.replace_object_for_test(LoopbackS3Object {
            bucket: blue_object.bucket.clone(),
            key: target_key.clone(),
            bytes: blue_object.bytes.clone(),
        })?;
    }
    Ok(mappings.canonical_paths)
}

struct CollisionDataPathMapping {
    replacements: BTreeMap<String, String>,
    canonical_paths: BTreeMap<String, usize>,
}

fn collision_data_path_mapping(
    blue_objects: &[LoopbackS3Object],
    green_objects: &[LoopbackS3Object],
) -> Result<CollisionDataPathMapping> {
    let blue_data = parquet_objects_by_bucket_and_length(blue_objects);
    let green_data = parquet_objects_by_bucket_and_length(green_objects);
    let blue_count = blue_data.values().map(Vec::len).sum::<usize>();
    let green_count = green_data.values().map(Vec::len).sum::<usize>();
    if blue_data.is_empty() || blue_count != green_count {
        bail!(
            "collision corpus must contain equal non-empty blue and green Parquet data files, got {} and {}",
            blue_count,
            green_count
        );
    }
    if blue_data.keys().collect::<Vec<_>>() != green_data.keys().collect::<Vec<_>>() {
        bail!(
            "collision Parquet `(bucket, byte_length)` multisets differ: blue={:?}, green={:?}",
            parquet_length_multiset(&blue_data),
            parquet_length_multiset(&green_data)
        );
    }

    let mut replacements = BTreeMap::new();
    let mut canonical_paths = BTreeMap::new();
    let mut distinct_payloads = 0;
    for ((bucket, byte_length), mut blue_group) in blue_data {
        let mut green_group = green_data
            .get(&(bucket.clone(), byte_length))
            .cloned()
            .expect("validated collision Parquet multiset has green group");
        // UUID suffixes are fixed-width. Sorting within equal-length groups makes
        // the fixture-only rewriting deterministic without changing any bytes.
        blue_group.sort_by_key(|object| &object.key);
        green_group.sort_by_key(|object| &object.key);
        if blue_group.len() != green_group.len() {
            bail!(
                "collision Parquet `(bucket, byte_length)` multiplicity differs for {bucket}/{byte_length}: blue={}, green={}",
                blue_group.len(),
                green_group.len()
            );
        }
        for (blue_object, green_object) in blue_group.into_iter().zip(green_group) {
            if blue_object.key.len() != green_object.key.len() {
                bail!(
                    "collision data file paths must have equal width: {}/{} vs {}/{}",
                    blue_object.bucket,
                    blue_object.key,
                    green_object.bucket,
                    green_object.key
                );
            }
            if blue_object.bytes != green_object.bytes {
                distinct_payloads += 1;
            }
            replacements.insert(blue_object.key.clone(), green_object.key.clone());
            ensure!(
                (1..=1024 * 1024).contains(&byte_length),
                "collision object must fit page zero"
            );
            canonical_paths.insert(
                format!("/{}/{}", green_object.bucket, green_object.key),
                byte_length,
            );
        }
    }
    if distinct_payloads != blue_count {
        bail!("collision Parquet corpora have no distinct blue and green payloads");
    }
    Ok(CollisionDataPathMapping {
        replacements,
        canonical_paths,
    })
}

fn parquet_objects_by_bucket_and_length(
    objects: &[LoopbackS3Object],
) -> BTreeMap<(String, usize), Vec<&LoopbackS3Object>> {
    let mut groups = BTreeMap::new();
    for object in objects
        .iter()
        .filter(|object| object.key.ends_with(".parquet"))
    {
        groups
            .entry((object.bucket.clone(), object.bytes.len()))
            .or_insert_with(Vec::new)
            .push(object);
    }
    groups
}

fn parquet_length_multiset(
    groups: &BTreeMap<(String, usize), Vec<&LoopbackS3Object>>,
) -> Vec<((String, usize), usize)> {
    groups
        .iter()
        .map(|(group, objects)| (group.clone(), objects.len()))
        .collect()
}

/// Each object has one page. Require a union covering the data as well as the
/// footer, and never count a selected range whose response write failed.
fn observe_collision(
    context: &mut ScenarioContext,
    store: &LoopbackS3Fixture,
    offset: u64,
    key: &str,
    files: &BTreeMap<String, usize>,
    cold: bool,
) -> Result<u64> {
    let requests = store.request_log();
    let mut coverage = BTreeMap::<&str, Vec<std::ops::Range<usize>>>::new();
    let mut bytes = 0;
    for event in requests
        .iter()
        .filter(|r| r.ordinal > offset && r.method == "GET" && r.path.ends_with(".parquet"))
    {
        ensure!(
            cold && event.endpoint_id == store.endpoint_id()
                && event.credential_key_id.as_deref() == Some(key),
            "unexpected collision data GET"
        );
        let size = files
            .get(&event.path)
            .context("non-canonical collision data GET")?;
        let range = event.delivered().context("incomplete collision data GET")?;
        ensure!(
            range.end <= *size && !range.is_empty(),
            "out-of-bounds collision GET"
        );
        context.action(format!(
            "endpoint={} request={} key={} object={} page=0 requested={:?} delivered={range:?} status={} bytes={}",
            event.endpoint_id, event.ordinal, key, event.object_tag(), event.requested, event.status, event.bytes_written));
        bytes += event.bytes_written as u64;
        coverage.entry(&event.path).or_default().push(range);
    }
    if cold {
        for (path, size) in files {
            let ranges = coverage
                .get_mut(path.as_str())
                .context("missing cold page")?;
            ranges.sort_by_key(|r| r.start);
            let mut end = 0;
            for range in ranges {
                ensure!(
                    range.start <= end,
                    "gap before cold response at {}",
                    range.start
                );
                end = end.max(range.end);
            }
            ensure!(end == *size, "partial cold page, observed {end}/{size}");
        }
    }
    Ok(bytes)
}

fn rewrite_fixed_width_paths(
    input: &[u8],
    mappings: &std::collections::BTreeMap<String, String>,
) -> Result<Vec<u8>> {
    let mut output = input.to_vec();
    for (source, target) in mappings {
        if source.len() != target.len() {
            bail!("collision path replacement changes byte width: {source} -> {target}");
        }
        let source = source.as_bytes();
        let target = target.as_bytes();
        let mut offset = 0;
        while let Some(relative) = output[offset..]
            .windows(source.len())
            .position(|window| window == source)
        {
            let start = offset + relative;
            output[start..start + source.len()].copy_from_slice(target);
            offset = start + source.len();
        }
    }
    Ok(output)
}

struct PredicatePageIndexPruning;

#[derive(Default)]
struct StaticPageIndexDefaults {
    rest_catalogs: StaticRestCatalogs,
    controls: connector_control_plan::Owner,
}

const PAGE_INDEX_CATALOG: &str = "cfg3e_page_index";
const PAGE_INDEX_ENV: &str = "CFG3E_PAGE_INDEX";
const PAGE_INDEX_TABLE: &str = "cfg3e_page_index.ns.dense";
/// One row group whose columns run in opposite directions.
const OPPOSED_TABLE: &str = "cfg3e_page_index.ns.opposed";
/// One ordered file of many row groups.
const ROW_GROUP_TABLE: &str = "cfg3e_page_index.ns.grouped";
const PAGE_INDEX_SESSION: &str = "cfg3e_page_index.parquet_use_column_index";
const STATIC_PUSHDOWN_SESSION: &str = "novarocks_enable_connector_static_predicate_pushdown";

/// One statement of the scenario and what its readers may decode.
struct PageIndexRound {
    label: &'static str,
    settings: Vec<String>,
    sql: String,
    rows: Vec<Vec<i64>>,
    /// Columns whose condition must reach the scan.
    constrained_columns: usize,
    readers: PageIndexReaders,
    /// The preceding round reads the same rows without the pruning under test.
    decodes_less_than_previous: bool,
}

enum PageIndexReaders {
    /// Which of the two reading Backends prune pages.
    Backends([bool; 2]),
    /// How many splits decode rows, and how many rows pages exclude.
    Splits {
        decoding: DecodingSplits,
        page_rows_pruned: u64,
    },
}

#[derive(Clone, Copy)]
enum DecodingSplits {
    EveryRowGroup,
    Exactly(usize),
}

impl StaticPageIndexDefaults {
    fn rounds() -> Vec<PageIndexRound> {
        let page_index = |enabled| format!("SET SESSION {PAGE_INDEX_SESSION} = {enabled}");
        let pushdown = |enabled| format!("SET SESSION {STATIC_PUSHDOWN_SESSION} = {enabled}");
        let summary = |label, settings, predicate: Option<&str>, pruning| {
            let filter = predicate.map_or(String::new(), |predicate| format!(" WHERE {predicate}"));
            PageIndexRound {
                label,
                settings,
                sql: format!("SELECT count(*), sum(v) FROM {PAGE_INDEX_TABLE}{filter}"),
                rows: vec![if predicate.is_some() {
                    vec![3_003, 599_098_500]
                } else {
                    vec![600_000, 60_000_300_000]
                }],
                constrained_columns: usize::from(predicate.is_some()),
                readers: PageIndexReaders::Backends(pruning),
                decodes_less_than_previous: false,
            }
        };
        let tail = Some("v >= 199000");
        let reset = format!("RESET SESSION {PAGE_INDEX_SESSION}");
        let mut rounds = vec![
            summary("default", vec![], tail, [true, false]),
            summary("off", vec![page_index(false)], tail, [false; 2]),
            summary("on", vec![page_index(true)], tail, [true; 2]),
            summary("reset", vec![reset], tail, [true, false]),
            summary("unfiltered", vec![page_index(true)], None, [false; 2]),
        ];
        // Statistics prove that every row satisfies the condition, so there
        // is no page to look for.
        for (label, enabled) in [("covered-off", false), ("covered-on", true)] {
            rounds.push(PageIndexRound {
                label,
                settings: vec![page_index(enabled)],
                sql: format!(
                    "SELECT count(*), min(n), max(n) FROM (SELECT v, count(*) AS n \
                     FROM {PAGE_INDEX_TABLE} WHERE v >= 1 GROUP BY v) AS per_value"
                ),
                rows: vec![vec![200_000, 3, 3]],
                constrained_columns: 1,
                readers: PageIndexReaders::Backends([false; 2]),
                decodes_less_than_previous: false,
            });
        }
        const TWO_RANGES: &str = "v BETWEEN 1 AND 3 OR v BETWEEN 199998 AND 200000";
        const TWO_RANGE_VALUES: [i64; 6] = [1, 2, 3, 199_998, 199_999, 200_000];
        for (label, enabled) in [("two-ranges-off", false), ("two-ranges-on", true)] {
            rounds.push(PageIndexRound {
                label,
                settings: vec![page_index(enabled)],
                sql: format!(
                    "SELECT v, count(*) FROM {PAGE_INDEX_TABLE} \
                     WHERE {TWO_RANGES} GROUP BY v ORDER BY v"
                ),
                rows: TWO_RANGE_VALUES.map(|value| vec![value, 3]).to_vec(),
                constrained_columns: 1,
                readers: PageIndexReaders::Backends([enabled; 2]),
                decodes_less_than_previous: enabled,
            });
        }
        // Either column alone leaves pages; together they leave no row.
        for (label, enabled) in [("opposed-off", false), ("opposed-on", true)] {
            rounds.push(PageIndexRound {
                label,
                settings: vec![page_index(enabled)],
                sql: format!("SELECT v, w FROM {OPPOSED_TABLE} WHERE v <= 1000 AND w <= 1000"),
                rows: vec![],
                constrained_columns: 2,
                readers: PageIndexReaders::Splits {
                    decoding: DecodingSplits::Exactly(usize::from(!enabled)),
                    page_rows_pruned: if enabled { 200_000 } else { 0 },
                },
                decodes_less_than_previous: enabled,
            });
        }
        // The result holds the first and the last value of the ordered file,
        // so the two decoding splits are the first and the last row group.
        for (label, enabled) in [("row-groups-off", false), ("row-groups-on", true)] {
            rounds.push(PageIndexRound {
                label,
                settings: vec![page_index(false), pushdown(enabled)],
                sql: format!("SELECT v FROM {ROW_GROUP_TABLE} WHERE {TWO_RANGES} ORDER BY v"),
                rows: TWO_RANGE_VALUES.map(|value| vec![value]).to_vec(),
                constrained_columns: usize::from(enabled),
                readers: PageIndexReaders::Splits {
                    decoding: if enabled {
                        DecodingSplits::Exactly(2)
                    } else {
                        DecodingSplits::EveryRowGroup
                    },
                    page_rows_pruned: 0,
                },
                decodes_less_than_previous: enabled,
            });
        }
        rounds
    }
}

impl Scenario for StaticPageIndexDefaults {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.pruning",
            secondary: &["sql.session"],
        }
    }

    fn name(&self) -> &'static str {
        "connector/static-page-index-defaults"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader for each page-index scan",
            ))
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        use novarocks_cluster_harness::preconfigured_catalog::PreparedRoleCatalogDirectory;

        let mut catalog =
            self.rest_catalogs
                .catalog(root, deadline, PAGE_INDEX_CATALOG, "warehouse")?;
        catalog.properties.insert(
            "parquet.use-column-index".into(),
            format!("${{ENV:{PAGE_INDEX_ENV}}}"),
        );
        let shared =
            PreparedRoleCatalogDirectory::prepare(&root.join("shared-page-index"), &[catalog])?;
        let empty = PreparedRoleCatalogDirectory::prepare(&root.join("empty-be-catalogs"), &[])?;
        let mut launch = connector_control_plan::launch_config();
        shared.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        empty.apply_to_overlay(&mut launch.config_overlay, RoleTarget::AllBe);
        launch
            .child_environment
            .fe
            .insert(PAGE_INDEX_ENV.into(), "false".into());
        for (index, enabled) in ["true", "false"].into_iter().enumerate() {
            shared.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(index));
            launch
                .child_environment
                .be_by_index
                .entry(index)
                .or_default()
                .insert(PAGE_INDEX_ENV.into(), enabled.into());
        }
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let specs = Self::rounds()
            .into_iter()
            .map(|round| {
                connector_control_plan::Spec::observed(round.sql, &[connector_control_plan::READER])
            })
            .collect();
        Ok(Some(self.controls.freeze(
            specs,
            false,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut actor = SqlSession::new(&user, port, context.deadline())?;
        create_static_catalog_table_and_data(
            &mut actor,
            PAGE_INDEX_CATALOG,
            "ns",
            "dense",
            ["1, 200000"; 3],
        )?;
        actor.execute(format!("CREATE TABLE {OPPOSED_TABLE} (v BIGINT, w BIGINT)"))?;
        actor.execute(format!(
            "INSERT INTO {OPPOSED_TABLE} SELECT sequential_number, 200001 - sequential_number \
             FROM TABLE(sequence(1, 200000))"
        ))?;
        actor.execute(format!(
            "CREATE TABLE {ROW_GROUP_TABLE} (v BIGINT) WITH (parquet_writer_row_group_size = '64kB')"
        ))?;
        actor.execute(format!(
            "INSERT INTO {ROW_GROUP_TABLE} SELECT sequential_number FROM TABLE(sequence(1, 200000))"
        ))?;
        let opposed = single_file_row_groups(&mut actor, "opposed")?;
        ensure!(opposed == 1, "opposed columns take {opposed} row groups");
        let row_groups = single_file_row_groups(&mut actor, "grouped")?;
        ensure!(
            row_groups >= 3,
            "ordered file has only {row_groups} row groups"
        );

        let mut failures = Vec::new();
        let mut previous_decoded = 0;
        for (index, round) in Self::rounds().into_iter().enumerate() {
            let label = round.label;
            for command in &round.settings {
                actor.execute(command)?;
            }
            let before = backend_log_snapshots(context)?;
            let result = connector_control_plan::query(
                context,
                &self.controls.take(index)?,
                &mut actor,
                &round.sql,
            )?;
            let logs = backend_log_snapshots(context)?;
            let closed: Vec<Vec<&str>> = appended_since(&logs, &before, label)?
                .into_iter()
                .map(|suffix| {
                    suffix
                        .lines()
                        .filter(|line| {
                            line.contains(CONNECTOR_READER_CLOSE)
                                && line
                                    .split_whitespace()
                                    .any(|part| part == "catalog_name=cfg3e_page_index")
                        })
                        .collect()
                })
                .collect();
            let receipt = serde_json::json!({
                "client_query_id": result.query_id,
                "backends": context.process_ids().backends.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "settings": round.settings,
                "sql": round.sql,
                "file_row_groups": {"opposed": opposed, "grouped": row_groups},
                "reader_close_markers": closed,
            });
            std::fs::write(
                context
                    .scenario_root()
                    .join(format!("page-index-{label}.json")),
                serde_json::to_vec_pretty(&receipt)?,
            )?;
            let expected: Vec<Vec<TrinoValue>> = round
                .rows
                .iter()
                .map(|row| row.iter().copied().map(TrinoValue::Integer).collect())
                .collect();
            if result.rows != expected {
                failures.push(format!("{label} returned {:?}", result.rows));
            }
            let constrained = constrained_scan_columns(&mut actor, &round.sql)?;
            if constrained != round.constrained_columns {
                failures.push(format!(
                    "{label} constrains {constrained} scan columns, expected {}",
                    round.constrained_columns
                ));
            }
            let checked = match round.readers {
                PageIndexReaders::Backends(expected) => {
                    check_static_page_index_readers(&closed, expected, label)
                }
                PageIndexReaders::Splits {
                    decoding,
                    page_rows_pruned,
                } => {
                    let decoding = match decoding {
                        DecodingSplits::EveryRowGroup => row_groups,
                        DecodingSplits::Exactly(splits) => splits,
                    };
                    check_decoding_splits(&closed, decoding, page_rows_pruned, label)
                }
            };
            failures.extend(checked.err().map(|error| error.to_string()));
            let decoded = closed
                .iter()
                .flatten()
                .map(|line| reader_close_count(line, "rows_decoded"))
                .sum::<Result<u64>>()?;
            if round.decodes_less_than_previous && decoded >= previous_decoded {
                failures.push(format!(
                    "{label} decoded {decoded} rows, no fewer than {previous_decoded} without pruning"
                ));
            }
            previous_decoded = decoded;
        }
        await_resource_convergence(context, &baseline, "static page-index defaults")?;
        ensure!(failures.is_empty(), "{}", failures.join("\n"));
        Ok(())
    }
}

/// Row groups of the only data file of a table in the page-index catalog.
fn single_file_row_groups(control: &mut SqlSession, table: &str) -> Result<usize> {
    let files = control
        .execute(format!(
            "SELECT CAST(cardinality(split_offsets) AS BIGINT) \
             FROM {PAGE_INDEX_CATALOG}.ns.\"{table}$files\" WHERE content = 0"
        ))
        .and_then(connector_bigint_rows)
        .with_context(|| format!("list the row groups of {table}"))?;
    ensure!(
        files.len() == 1,
        "{table} takes {} data files, expected one",
        files.len()
    );
    Ok(usize::try_from(files[0])?)
}

/// Columns whose condition the plan hands to the scan.
fn constrained_scan_columns(control: &mut SqlSession, sql: &str) -> Result<usize> {
    let plan = control
        .execute(format!("EXPLAIN {sql}"))
        .and_then(connector_text_rows)
        .context("explain the scan condition")?;
    Ok(plan
        .iter()
        .flat_map(|text| text.lines())
        .filter(|line| line.contains("connector-constraint") && line.contains(" column="))
        .count())
}

fn reader_close_count(line: &str, key: &str) -> Result<u64> {
    let value = line
        .split_whitespace()
        .find_map(|part| {
            part.split_once('=')
                .and_then(|(name, value)| (name == key).then_some(value))
        })
        .with_context(|| format!("reader close omitted {key} in {line}"))?;
    Ok(value.parse()?)
}

/// Splits may share a Backend, so only the splits themselves are counted. A
/// split's sequence is unique within its Backend's Task, not across Backends.
fn check_decoding_splits(
    closed: &[Vec<&str>],
    decoding: usize,
    page_rows_pruned: u64,
    label: &str,
) -> Result<()> {
    let mut decoded = BTreeMap::<(usize, u64), u64>::new();
    let mut pruned = 0;
    for (backend, lines) in closed.iter().enumerate() {
        for line in lines {
            let split = reader_close_count(line, "scheduled_split_sequence_id")?;
            *decoded.entry((backend, split)).or_default() +=
                reader_close_count(line, "rows_decoded")?;
            pruned += reader_close_count(line, "page_index_rows_pruned")?;
        }
    }
    let splits = decoded.values().filter(|rows| **rows > 0).count();
    ensure!(
        splits == decoding && pruned == page_rows_pruned,
        "{label} decoded rows in {splits} splits and pruned {pruned} rows by page, \
         expected {decoding} and {page_rows_pruned}: {decoded:?}"
    );
    Ok(())
}

fn check_static_page_index_readers(
    closed: &[Vec<&str>],
    expected: [bool; 2],
    label: &str,
) -> Result<()> {
    ensure!(
        closed.len() == 3 && closed[2].is_empty(),
        "{label} reader placement changed: {closed:?}"
    );
    let mut versions = BTreeSet::new();
    for (index, (lines, pruning)) in closed[..2].iter().zip(expected).enumerate() {
        ensure!(
            !lines.is_empty(),
            "{label} BE[{index}] did not complete an original reader"
        );
        let mut totals = [0u64; 3];
        for line in lines {
            versions.insert(
                reader_catalog_version(line).context("reader close omitted its catalog version")?,
            );
            for (key, total) in [
                "rows_decoded",
                "page_index_attempts",
                "page_index_rows_pruned",
            ]
            .into_iter()
            .zip(&mut totals)
            {
                *total += reader_close_count(line, key)?;
            }
        }
        let [decoded, attempts, pruned] = totals;
        ensure!(
            decoded > 0,
            "{label} BE[{index}] reader did not decode rows"
        );
        ensure!(
            if pruning {
                attempts > 0 && pruned > 0
            } else {
                attempts == 0 && pruned == 0
            },
            "{label} BE[{index}] page-index attempts={attempts}, pruned rows={pruned}, expected pruning={pruning}"
        );
    }
    ensure!(
        versions.len() == 1,
        "{label} readers used different catalog binding versions: {versions:?}"
    );
    Ok(())
}

impl Scenario for PredicatePageIndexPruning {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.pruning")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
    }

    fn name(&self) -> &'static str {
        "connector/predicate-page-index-pruning"
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        Ok(connector_control_plan::launch_config())
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            let warehouse = create_warehouse(context, "predicate-page-index-pruning")?;
            const CATALOG: &str = "page_index_catalog";
            const DATABASE: &str = "page_index_db";
            const TABLE: &str = "page_index_data";
            const PREDICATE: &str = "v >= 199000";

            context.action("create three dense Iceberg files that each require page-level pruning");
            create_catalog_table_and_dense_data(
                &mut control,
                CATALOG,
                DATABASE,
                TABLE,
                &warehouse,
            )?;

            let select =
                format!("SELECT count(*) FROM {CATALOG}.{DATABASE}.{TABLE} WHERE {PREDICATE}");
            context.action("run the static predicate with page-index reader disabled");
            control
                .execute(format!(
                    "SET SESSION {CATALOG}.parquet_use_column_index = false"
                ))
                .map(|_| ())
                .context("disable predicate-driven page-index pruning")?;
            let disabled: Vec<i64> = control
                .execute(&select)
                .and_then(connector_bigint_rows)
                .context("query dense Iceberg files with page-index disabled")?;

            context.action("run the same static predicate with page-index reader enabled");
            control
                .execute(format!(
                    "SET SESSION {CATALOG}.parquet_use_column_index = true"
                ))
                .map(|_| ())
                .context("enable predicate-driven page-index pruning")?;
            let enabled: Vec<i64> = control
                .execute(&select)
                .and_then(connector_bigint_rows)
                .context("query dense Iceberg files with page-index enabled")?;
            if enabled != disabled || enabled != [3_003] {
                bail!(
                    "page-index toggle changed query correctness: disabled={disabled:?}, enabled={enabled:?}, expected=[3003]"
                );
            }

            context.action("assert EXPLAIN ANALYZE surfaces connector scan activity");
            let explain: Vec<String> = control
                .execute(format!("EXPLAIN ANALYZE {select}"))
                .and_then(connector_text_rows)
                .context("collect connector EXPLAIN ANALYZE profile")?;
            let explain = explain.join("\n");
            if !explain.contains("ConnectorMetrics:") {
                bail!("page-index EXPLAIN ANALYZE has no connector metrics; profile={explain}");
            }
            assert_positive_profile_counter(&explain, "ConnectorPageSourcesOpened")?;
            Ok(())
        })()
    }
}

impl CatalogVersionDrain {
    fn control_recipe() -> Recipe {
        Recipe::statements(vec![
            observe_reader(held_sql(
                "connector_generation_catalog",
                "connector_generation_db",
                "connector_generation_data",
            )),
            observe_reader(count_sql(
                "connector_generation_catalog",
                "connector_generation_db",
                "connector_generation_data",
            )),
        ])
    }
}

impl Scenario for CatalogVersionDrain {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader in original and successor catalog generations",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/catalog-version-drain"
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config(&self, _scenario_root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = connector_control_plan::launch_config();
        // The old reader's scan-side filter holds its driver in SLEEP.
        // Reserve a second driver worker so the replacement query can run before
        // cancellation; this scenario verifies concurrent catalog versions.
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "task.max-worker-threads",
            "2",
        );

        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        original_deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Self::control_recipe()
            .freeze(&self.controls, cluster_size, original_deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let (user, port) = sql_endpoint(context);
        let mut control = SqlSession::new(&user, port, context.deadline())?;
        (|| -> Result<()> {
            control
                .execute("SET SESSION task_concurrency = 1")
                .map(|_| ())
                .context("bound catalog version drain control driver parallelism")?;

            let warehouse = create_warehouse(context, "catalog-version-drain")?;
            context.action("create the first Iceberg catalog version and three data files");
            create_catalog_table_and_data(
                &mut control,
                "connector_generation_catalog",
                "connector_generation_db",
                "connector_generation_data",
                &warehouse,
            )?;

            context.action("start a read pinned to the first catalog version");
            let baseline_logs = backend_log_snapshots(context)?;
            let selected = self.controls.take(0)?;
            let owned = connector_control_plan::Reader::start(
                context,
                &selected,
                &user,
                port,
                Some(NonZeroU32::new(1).expect("nonzero reader DOP")),
            )?;
            let target = &owned.read;
            let phase = (|| -> Result<Vec<String>> {
                let client_query_id = target
                    .ready
                    .recv_timeout(context.remaining("receive old-version connection id")?)
                    .context(
                        "old-version connector read terminated before publishing its connection id",
                    )?;
                ensure!(
                    client_query_id == owned.client_query_id,
                    "reader ready changed the original Pending query identity"
                );
                let old_logs = wait_for_new_reader_on_every_backend(
                    context,
                    "connector_generation_catalog",
                    "wait for every BE to open an old-version connector reader",
                    &baseline_logs,
                    AwaitedRead::new(target, "the old-version connector read"),
                )?;
                let old_versions =
                    reader_catalog_versions(&old_logs, "connector_generation_catalog")?;
                if let Ok(result) = target.done.try_recv() {
                    bail!(
                        "old-version connector read completed before replacement was published: {result:?}"
                    );
                }

                context.action("drop and recreate the catalog while old readers remain in flight");
                control
                    .execute("DROP CATALOG connector_generation_catalog")
                    .map(|_| ())
                    .context("retire first catalog version")?;
                create_catalog(&mut control, "connector_generation_catalog", &warehouse)?;

                context
                    .action("read the replacement catalog version while the old version is leased");
                let replacement_rows: Vec<i64> = connector_control_plan::query(context, &self.controls.take(1)?, &mut control, "SELECT count(*) FROM connector_generation_catalog.connector_generation_db.connector_generation_data").and_then(|result| connector_bigint_rows(result).map_err(anyhow::Error::from))
            .context("read table through replacement catalog version while old version is leased")?;
                if replacement_rows != [300_000] {
                    bail!(
                        "replacement catalog version returned {replacement_rows:?}, expected [300000]"
                    );
                }
                wait_for_replacement_reader_on_every_backend(
                    context,
                    "connector_generation_catalog",
                    &old_versions,
                )?;
                if let Ok(result) = target.done.try_recv() {
                    bail!(
                        "old-version connector read completed while replacement was being verified: {result:?}"
                    );
                }

                context.action(format!(
                    "cancel old-version reader through its original DELETE handle {client_query_id}"
                ));
                owned
                    .cancel
                    .delete(context.deadline())
                    .context("issue public MySQL KILL QUERY for old-generation reader")?;
                assert_cancelled_query(
                    &target.done,
                    context.remaining("await old-version reader cancellation")?,
                )?;
                assert_target_connection_remains_usable(
                    target,
                    context.remaining("verify old-generation KILL QUERY target remains usable")?,
                )?;
                assert_completed_query_cancellation(&owned.cancel, context.deadline())?;
                release_connector_read(target)?;
                Ok(old_versions)
            })();
            let old_versions = owned.finish_after(context, &mut control, phase)?;

            wait_for_retired_catalog_version_close(
                context,
                "connector_generation_catalog",
                &old_versions,
            )?;

            await_resource_convergence(context, &baseline, "catalog version drain")?;
            Ok(())
        })()
    }
}

fn connector_integer_rows(
    result: StatementResult,
) -> std::result::Result<Vec<i64>, StatementFailure> {
    sql::integer_column(&result)
        .map_err(|error| StatementFailure::Protocol(format!("connector integer result: {error:#}")))
}
fn connector_bigint_rows(
    result: StatementResult,
) -> std::result::Result<Vec<i64>, StatementFailure> {
    if !result.is_result_set()
        || result.columns.len() != 1
        || result.columns[0].type_signature.raw_type != "bigint"
        || !result.columns[0].type_signature.arguments.is_empty()
    {
        return Err(StatementFailure::Protocol(format!(
            "connector expected one declared BIGINT column: {:?}",
            result.columns
        )));
    }
    connector_integer_rows(result)
}
fn connector_integer_pairs(
    result: StatementResult,
) -> std::result::Result<Vec<(i64, i64)>, StatementFailure> {
    if !result.is_result_set()
        || result.columns.len() != 2
        || result.columns.iter().any(|column| {
            column.type_signature.raw_type != "bigint"
                || !column.type_signature.arguments.is_empty()
        })
    {
        return Err(StatementFailure::Protocol(format!(
            "connector expected two integer columns: {:?}",
            result.columns
        )));
    }
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(left), TrinoValue::Integer(right)] => Ok((*left, *right)),
            _ => Err(StatementFailure::Protocol(format!(
                "connector expected two non-null integer cells: {row:?}"
            ))),
        })
        .collect()
}
fn connector_text_rows(
    result: StatementResult,
) -> std::result::Result<Vec<String>, StatementFailure> {
    if !result.is_result_set()
        || result.columns.len() != 1
        || result.columns[0].type_signature.raw_type != "varchar"
    {
        return Err(StatementFailure::Protocol(format!(
            "connector expected one declared text column: {:?}",
            result.columns
        )));
    }
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(text)] => Ok(text.clone()),
            _ => Err(StatementFailure::Protocol(format!(
                "connector expected a non-null text cell: {row:?}"
            ))),
        })
        .collect()
}
fn publish_connector_result<T>(
    sender: &mpsc::SyncSender<std::result::Result<T, StatementFailure>>,
    result: std::result::Result<T, StatementFailure>,
) -> Result<()> {
    match sender.send(result) {
        Ok(()) => Ok(()),
        Err(mpsc::SendError(Err(primary))) => {
            Err(anyhow::Error::new(primary).context("original connector result receiver closed"))
        }
        Err(mpsc::SendError(Ok(_))) => bail!("original connector result receiver closed"),
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ConnectorSqlOutcome {
    Success,
    PublicFailure,
    NonTerminalFailure,
}
fn connector_sql_outcome<T>(
    result: &std::result::Result<T, StatementFailure>,
) -> ConnectorSqlOutcome {
    match result {
        Ok(_) => ConnectorSqlOutcome::Success,
        Err(StatementFailure::Trino(_)) => ConnectorSqlOutcome::PublicFailure,
        Err(_) => ConnectorSqlOutcome::NonTerminalFailure,
    }
}
fn run_original_connector_pending(
    session: &mut SqlSession,
    pending: novarocks_test_trino_client::PendingStatement,
    deadline: std::time::Instant,
) -> Result<std::result::Result<StatementResult, StatementFailure>> {
    let cancel = pending.cancel_handle();
    let result = session.run_pending(pending);
    let cleanup = if connector_sql_outcome(&result) == ConnectorSqlOutcome::NonTerminalFailure {
        cancel.delete(deadline).map_err(anyhow::Error::from)
    } else {
        Ok(())
    };
    match (result, cleanup) {
        (result, Ok(())) => Ok(result),
        (Ok(_), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => Err(anyhow::Error::new(primary)
            .context(format!("original connector DELETE failed: {cleanup:#}"))),
    }
}

struct ConnectorRead {
    ready: mpsc::Receiver<String>,
    done: mpsc::Receiver<std::result::Result<Vec<i64>, StatementFailure>>,
    probe: mpsc::SyncSender<()>,
    probe_result: mpsc::Receiver<std::result::Result<Option<i64>, StatementFailure>>,
    release: mpsc::Sender<()>,
    thread: thread::JoinHandle<Result<()>>,
}

pub(super) fn connector_reader_environment() -> CrossProcessChildEnvironment {
    CrossProcessChildEnvironment::default()
}

pub(super) fn connector_launch_config() -> ScenarioLaunchConfig {
    let mut launch = ScenarioLaunchConfig::default();
    launch.config_overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "task.max-local-exchange-buffer-size",
        "1B",
    );
    launch
}

/// The caller owns this temporary tree for the lifetime of all four roles.
/// No node shares a page store or a manager file, even on a single test host.
pub(super) fn apply_reader_cache(
    root: &Path,
    overlay: &mut CrossProcessConfigOverlay,
) -> Result<()> {
    reader_cache(root, overlay, false)
}

fn reader_cache(
    root: &Path,
    overlay: &mut CrossProcessConfigOverlay,
    zero_ttl: bool,
) -> Result<()> {
    let ttl = if zero_ttl { "fs.cache.ttl=0s\n" } else { "" };
    let root = root.canonicalize()?;
    for (role, name) in std::iter::once((RoleTarget::Fe, "fe".to_owned()))
        .chain((0..ACCEPTANCE_WORKERS).map(|i| (RoleTarget::Be(i), format!("be-{i}"))))
    {
        let directory = root.join(format!("cache-{name}"));
        std::fs::create_dir(&directory)?;
        let pages = directory.join("pages");
        std::fs::create_dir(&pages)?;
        let config = directory.join("cache-manager-alluxio.properties");
        std::fs::write(
            &config,
            format!(
                "cache-manager.name=alluxio\nfs.cache.directories={}\nfs.cache.max-sizes=128MB\n{ttl}",
                pages.display()
            ),
        )?;
        overlay.set(
            role,
            RoleFile::Config,
            MANAGER_FILES,
            config.to_str().context("manager file path")?,
        );
    }
    Ok(())
}

pub(super) fn disk_stat(metrics: &str, statistic: &str) -> Result<u64> {
    let mut rows = metrics.lines().filter(|line| {
        line.starts_with("novarocks_file_system_cache_manager{")
            && line.contains("manager=\"alluxio\"")
            && line.contains(&format!("statistic=\"{statistic}\""))
    });
    let sample = rows
        .next()
        .with_context(|| format!("missing Alluxio {statistic}"))?;
    ensure!(rows.next().is_none(), "duplicate Alluxio {statistic}");
    Ok(sample
        .split_whitespace()
        .nth(1)
        .context("manager value")?
        .parse()?)
}

fn coordinator_metrics(context: &mut ScenarioContext) -> Result<String> {
    let port = context.handle().runtime().fe_http_port;
    let body = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()?
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .header("X-Trino-User", "scan_observer")
        .send()?
        .error_for_status()?
        .text()?;
    Ok(body)
}

pub(super) fn check_disk_managers(context: &mut ScenarioContext) -> Result<()> {
    check_managers(context, false)
}

fn check_managers(context: &mut ScenarioContext, zero_ttl: bool) -> Result<()> {
    let ttl = if zero_ttl { "fs.cache.ttl=0s\n" } else { "" };
    use crate::scenario::effective_property;
    let evidence: serde_json::Value =
        serde_json::from_slice(context.effective_launch_config_evidence().artifact_bytes())?;
    let roles = evidence["semantics"]["roles"]
        .as_array()
        .context("role inventory")?;
    let mut stores = BTreeSet::new();
    for role in roles {
        let property = effective_property(role, MANAGER_FILES)?;
        let config = Path::new(property["value"]["text"].as_str().context("manager file")?);
        ensure!(
            property["origin"] == "explicit" && config.is_absolute(),
            "missing private cache manager file"
        );
        let pages = config.parent().context("manager directory")?.join("pages");
        ensure!(
            std::fs::read_to_string(config)?
                == format!(
                    "cache-manager.name=alluxio\nfs.cache.directories={}\nfs.cache.max-sizes=128MB\n{ttl}",
                    pages.display()
                )
                && stores.insert(pages.canonicalize()?),
            "incorrect or shared cache store"
        );
    }
    let count = context.handle().be_count();
    ensure!(stores.len() == count + 1, "missing role-local cache stores");
    // A zero TTL installs the manager but never opens its directory for fills.
    let expected = u64::from(!zero_ttl);
    loop {
        let mut ready = disk_stat(&coordinator_metrics(context)?, "ready")? == expected;
        for index in 0..count {
            let metrics = context.handle().worker_metrics_text(index)?;
            ready &= disk_stat(&metrics, "ready")? == expected;
        }
        if ready {
            context.action(format!(
                "{} private Alluxio managers ready={expected}",
                stores.len()
            ));
            return Ok(());
        }
        thread::sleep(
            context
                .remaining("role cache initialization")?
                .min(Duration::from_millis(50)),
        );
    }
}

pub(super) fn role_local_vended_catalog(
    name: &str,
    uri: &str,
    endpoints: &IsolatedIcebergRestEndpoints,
    bearer_environment: &str,
    credential_endpoint: Option<&str>,
) -> Result<RoleCatalogFixture> {
    let extension = credential_endpoint
        .map(|endpoint| {
            reqwest::Url::parse(endpoint)
                .context("parse the fixture's exact extra credential origin")
                .map(|url| {
                    BTreeMap::from([(
                        "iceberg.rest.allowed-credential-origins".into(),
                        url.origin().ascii_serialization(),
                    )])
                })
        })
        .transpose()?;
    Ok(RoleCatalogFixture {
        name: name.into(),
        properties: BTreeMap::from([
            ("connector.name".into(), "iceberg".into()),
            ("iceberg.catalog.type".into(), "rest".into()),
            ("iceberg.rest-catalog.uri".into(), uri.into()),
            (
                "iceberg.rest-catalog.warehouse".into(),
                endpoints.rest_warehouse.clone(),
            ),
            ("iceberg.rest-catalog.security".into(), "OAUTH2".into()),
            (
                "iceberg.rest-catalog.oauth2.token".into(),
                format!("${{ENV:{bearer_environment}}}"),
            ),
            (
                "iceberg.rest-catalog.oauth2.token-refresh-enabled".into(),
                "false".into(),
            ),
            (
                "iceberg.rest-catalog.oauth2.token-exchange-enabled".into(),
                "false".into(),
            ),
            (
                "iceberg.rest-catalog.vended-credentials-enabled".into(),
                "true".into(),
            ),
            ("fs.s3.enabled".into(), "true".into()),
            ("s3.endpoint".into(), endpoints.minio_endpoint.clone()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.path-style-access".into(), "true".into()),
        ]),
        extension,
        trino_compatible: true,
    })
}

fn connector_vended_catalog(
    name: &str,
    proxy_uri: &str,
    endpoints: &IsolatedIcebergRestEndpoints,
) -> Result<RoleCatalogFixture> {
    role_local_vended_catalog(name, proxy_uri, endpoints, VENDED_BEARER_ENV, None)
}

pub(super) fn configure_vended_callers(
    config: &mut ScenarioLaunchConfig,
    bearer_environment: &str,
    coordinator: &str,
    backends: impl IntoIterator<Item = String>,
) {
    config
        .child_environment
        .fe
        .insert(bearer_environment.into(), coordinator.into());
    for (index, bearer) in backends.into_iter().enumerate() {
        config
            .child_environment
            .be_by_index
            .entry(index)
            .or_default()
            .insert(bearer_environment.into(), bearer);
    }
}

/// Installs `pinned` on the coordinator and BE[0] only, so its scans have one
/// possible worker. `shared` goes to every role.
fn install_vended_catalogs(
    root: &Path,
    launch: &mut ScenarioLaunchConfig,
    shared: &[RoleCatalogFixture],
    pinned: RoleCatalogFixture,
) -> Result<()> {
    let all = [shared, std::slice::from_ref(&pinned)].concat();
    for (name, role, catalogs) in [
        ("role-catalog-fe", RoleTarget::Fe, all.as_slice()),
        ("role-catalog-be-0", RoleTarget::Be(0), all.as_slice()),
        ("role-catalog-be-1", RoleTarget::Be(1), shared),
        ("role-catalog-be-2", RoleTarget::Be(2), shared),
    ] {
        PreparedRoleCatalogDirectory::prepare(&root.join(name), catalogs)?
            .apply_to_overlay(&mut launch.config_overlay, role);
    }
    Ok(())
}

fn configure_connector_vended_callers(config: &mut ScenarioLaunchConfig) {
    configure_vended_callers(
        config,
        VENDED_BEARER_ENV,
        VENDED_COORDINATOR_BEARER,
        (0..3).map(vended_execution_bearer),
    );
}

fn vended_execution_bearer(backend_index: usize) -> String {
    format!("novarocks-execution-node-be-{backend_index}")
}

fn static_credential_role_config(
    root: &Path,
    definitions: [(&str, &LocalWarehouseRestFixture, &str); 2],
    colliding: bool,
    case: Option<cache_affinity::Case>,
) -> Result<ScenarioLaunchConfig> {
    let mut launch = ScenarioLaunchConfig::default();
    let credentials = [
        (
            "NOVAROCKS_STATIC_BLUE_KEY",
            "NOVAROCKS_STATIC_BLUE_SECRET",
            STATIC_BLUE_KEY_ID,
            STATIC_BLUE_KEY_SECRET,
        ),
        (
            "NOVAROCKS_STATIC_GREEN_KEY",
            "NOVAROCKS_STATIC_GREEN_SECRET",
            STATIC_GREEN_KEY_ID,
            STATIC_GREEN_KEY_SECRET,
        ),
    ];
    let mut catalogs = Vec::with_capacity(definitions.len());
    for ((name, rest, endpoint), (key_environment, secret_environment, key, secret)) in
        definitions.into_iter().zip(credentials)
    {
        for role in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            role.insert(key_environment.into(), key.into());
            role.insert(secret_environment.into(), secret.into());
        }
        catalogs.push(RoleCatalogFixture {
            name: name.into(),
            properties: BTreeMap::from([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.rest-catalog.uri".into(), rest.uri().into()),
                (
                    "iceberg.rest-catalog.warehouse".into(),
                    rest.warehouse_uri().into(),
                ),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), endpoint.into()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.path-style-access".into(), "true".into()),
                (
                    "s3.aws-access-key".into(),
                    format!("${{ENV:{key_environment}}}"),
                ),
                (
                    "s3.aws-secret-key".into(),
                    format!("${{ENV:{secret_environment}}}"),
                ),
            ]),
            extension: None,
            trino_compatible: true,
        });
    }
    if colliding {
        // The staging catalogs cannot populate the reader caches while the
        // same-width canonical paths are still being prepared.
        let mut staging = catalogs.clone();
        for (catalog, name) in staging
            .iter_mut()
            .zip([STATIC_BLUE_CATALOG, STATIC_GREEN_CATALOG])
        {
            catalog.name = name.into();
            catalog
                .properties
                .insert("fs.cache.enabled".into(), "false".into());
            catalog
                .properties
                .insert("iceberg.metadata-cache.enabled".into(), "false".into());
        }
        for catalog in &mut catalogs {
            catalog
                .properties
                .insert("fs.cache.enabled".into(), "true".into());
        }
        if let Some(case) = case {
            cache_affinity::install(case, root, &mut launch, &catalogs[0], &staging[0])?;
            return Ok(launch);
        }
        catalogs.extend(staging.iter().cloned());
        for (name, target, definitions) in [
            ("fe", RoleTarget::Fe, &catalogs),
            ("be-0", RoleTarget::Be(0), &catalogs),
            ("be-1", RoleTarget::Be(1), &catalogs),
            ("be-2", RoleTarget::Be(2), &catalogs),
        ] {
            PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("role-catalog-{name}")),
                definitions,
            )?
            .apply_to_overlay(&mut launch.config_overlay, target);
        }
    } else {
        install_role_local_catalogs(root, &mut launch, &catalogs)?;
    }
    Ok(launch)
}

pub(super) const ACCEPTANCE_WORKERS: usize = 3;

pub(super) fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let count = context.handle().be_count();
    if count != ACCEPTANCE_WORKERS {
        bail!(
            "{} requires the acceptance topology 1FE+3BE, received 1FE+{count}BE",
            context.name()
        );
    }
    Ok(())
}

pub(super) fn sql_endpoint(context: &ScenarioContext) -> (String, u16) {
    (context.sql_user().to_string(), context.trino_port())
}

pub(super) fn resource_baseline(
    context: &mut ScenarioContext,
) -> Result<QueryExecutionResourceSnapshot> {
    context
        .handle()
        .query_execution_resource_snapshot()?
        .context("cross-process system scenario requires the query resource oracle")
}

pub(super) fn await_resource_convergence(
    context: &mut ScenarioContext,
    baseline: &QueryExecutionResourceSnapshot,
    operation: &str,
) -> Result<()> {
    let deadline = context.deadline();
    context.action(format!(
        "await query-execution resource convergence after {operation}"
    ));
    context
        .handle()
        .await_query_execution_resource_convergence(baseline, deadline)
        .with_context(|| format!("resource convergence after {operation}"))
}

pub(super) fn create_warehouse(
    context: &ScenarioContext,
    name: &str,
) -> Result<LocalWarehouseRestFixture> {
    LocalWarehouseRestFixture::start(context.scenario_root(), name, context.deadline())
}

/// Append nine disjoint ranges to the three-file control. Each INSERT uses
/// one writer so that a change to automatic compute width cannot resize the input.
pub(super) fn extend_scan_input(
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    table: &str,
) -> Result<()> {
    control.execute("SET SESSION task_concurrency = 1")?;
    for n in 3..12 {
        control.execute(format!(
            "INSERT INTO {catalog}.{database}.{table} SELECT sequential_number FROM TABLE(sequence({}, {}))",
            n * 100_000 + 1, (n + 1) * 100_000,
        ))?;
    }
    control.execute("RESET SESSION task_concurrency")?;
    Ok(())
}

/// The windows are exclusive to one selected single-table statement. Require
/// two different delivered splits on the same node before either closes.
fn all_readers_overlapped(logs: &[impl AsRef<str>], catalog: &str) -> bool {
    let catalog = format!("catalog_name={catalog}");
    logs.len() == ACCEPTANCE_WORKERS
        && logs.iter().all(|log| {
            let mut active = BTreeMap::new();
            let mut delivered = BTreeSet::new();
            for line in log.as_ref().lines() {
                let field = |prefix: &str| {
                    line.split_ascii_whitespace()
                        .find_map(|w| w.strip_prefix(prefix))
                };
                let Some(seq) = field("scheduled_split_sequence_id=") else {
                    continue;
                };
                if line.contains(CONNECTOR_READER_OPEN)
                    && line.split_ascii_whitespace().any(|s| s == catalog)
                {
                    active.insert(seq, None);
                } else if line.contains(CONNECTOR_READER_CLOSE) {
                    active.remove(seq);
                } else if line.contains(novarocks_observation_markers::CONNECTOR_SCAN_FIRST_CHUNK)
                    && let Some(node) = field("plan_node=")
                    && active.contains_key(seq)
                {
                    active.insert(seq, Some(node));
                    if active.values().filter(|n| **n == Some(node)).count() >= 2 {
                        delivered.insert(node);
                    }
                }
            }
            !delivered.is_empty()
        })
}

pub(super) fn create_catalog_table_and_data(
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    table: &str,
    warehouse: &LocalWarehouseRestFixture,
) -> Result<()> {
    create_catalog(control, catalog, warehouse)?;
    create_table_and_data(control, catalog, database, table)
}

fn create_table_and_data(
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    table: &str,
) -> Result<()> {
    control
        .execute(format!("CREATE SCHEMA {catalog}.{database}"))
        .map(|_| ())
        .with_context(|| format!("create {catalog}.{database}"))?;
    control
        .execute(format!(
            "CREATE TABLE {catalog}.{database}.{table} (v BIGINT)"
        ))
        .map(|_| ())
        .with_context(|| format!("create {catalog}.{database}.{table}"))?;
    control.execute("SET SESSION task_concurrency = 1")?;
    for range in ["1, 100000", "100001, 200000", "200001, 300000"] {
        control
            .execute(format!(
                "INSERT INTO {catalog}.{database}.{table} SELECT sequential_number FROM TABLE(sequence({range}))"
            )).map(|_| ())
            .with_context(|| format!("write data range {range} to {catalog}.{database}.{table}"))?;
    }
    control.execute("RESET SESSION task_concurrency")?;
    Ok(())
}

pub(super) fn create_static_catalog_table_and_data(
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    table: &str,
    ranges: [&str; 3],
) -> Result<()> {
    control
        .execute(format!("CREATE SCHEMA {catalog}.{database}"))
        .map(|_| ())
        .with_context(|| format!("create {catalog}.{database} from StaticFile source"))?;
    control
        .execute(format!(
            "CREATE TABLE {catalog}.{database}.{table} (v BIGINT)"
        ))
        .map(|_| ())
        .with_context(|| format!("create {catalog}.{database}.{table} from StaticFile source"))?;
    // One committed data file per range gives the distributed 1FE+3BE query
    // enough independent S3 work to prove every BE read the declared catalog.
    for range in ranges {
        control
            .execute(format!(
                "INSERT INTO {catalog}.{database}.{table} SELECT sequential_number FROM TABLE(sequence({range}))"
            )).map(|_| ())
            .with_context(|| {
                format!("write static credential range {range} to {catalog}.{database}.{table}")
            })?;
    }
    Ok(())
}

fn static_catalog_profile(control: &mut SqlSession, query: &str) -> Result<String> {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rows: Vec<String> = control
            .execute(format!("EXPLAIN ANALYZE {query}"))
            .and_then(connector_text_rows)
            .with_context(|| format!("profile {query} through connector"))?;
        let profile = rows.join("\n");
        if profile.contains("ConnectorMetrics:") {
            return Ok(profile);
        }
        if std::time::Instant::now() >= deadline {
            bail!(
                "static credential query {query} EXPLAIN ANALYZE has no connector metrics after bounded metadata visibility wait; profile={profile}"
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn assert_static_reader_opened_on_every_backend(logs: &[String], catalog: &str) -> Result<()> {
    for (index, log) in logs.iter().enumerate() {
        if reader_open_lines(log, catalog).next().is_none() {
            bail!("BE[{index}] did not open a connector reader for static catalog {catalog}");
        }
    }
    Ok(())
}

fn assert_fixture_used_only_expected_key(
    fixture: &str,
    requests: &[LoopbackS3Request],
    expected_key_id: &str,
) -> Result<()> {
    let reads = requests
        .iter()
        .filter(|request| request.delivered().is_some() && request.path.ends_with(".parquet"))
        .collect::<Vec<_>>();
    if reads.is_empty() {
        bail!("{fixture} loopback S3 fixture recorded no successful Parquet GET request");
    }
    for request in reads {
        if request.credential_key_id.as_deref() != Some(expected_key_id) {
            bail!(
                "{fixture} loopback S3 GET {} used credential key {:?}, expected {expected_key_id}",
                request.path,
                request.credential_key_id
            );
        }
    }
    Ok(())
}

fn create_catalog_table_and_dense_data(
    control: &mut SqlSession,
    catalog: &str,
    database: &str,
    table: &str,
    warehouse: &LocalWarehouseRestFixture,
) -> Result<()> {
    create_catalog(control, catalog, warehouse)?;
    control
        .execute(format!("CREATE SCHEMA {catalog}.{database}"))
        .map(|_| ())
        .with_context(|| format!("create {catalog}.{database}"))?;
    control
        .execute(format!(
            "CREATE TABLE {catalog}.{database}.{table} (v BIGINT)"
        ))
        .map(|_| ())
        .with_context(|| format!("create {catalog}.{database}.{table}"))?;
    // Each transaction writes one file. The duplicated ordered range prevents
    // Iceberg file-metric pruning from eliminating an entire file, while its
    // size forces multiple Parquet data pages per file for the FS page-index
    // path under test.
    for _ in 0..3 {
        control
            .execute(format!(
                "INSERT INTO {catalog}.{database}.{table} SELECT sequential_number FROM TABLE(sequence(1, 200000))"
            )).map(|_| ())
            .with_context(|| format!("write dense page-index data to {catalog}.{database}.{table}"))?;
    }
    Ok(())
}

fn catalog_sql_text(value: &str) -> String {
    value.replace('\'', "''")
}

pub(super) fn local_rest_catalog_sql(catalog: &str, rest: &LocalWarehouseRestFixture) -> String {
    rest_catalog_sql(catalog, rest.uri(), rest.warehouse_uri())
}

pub(super) fn rest_catalog_sql(catalog: &str, uri: &str, warehouse: &str) -> String {
    let uri = catalog_sql_text(uri);
    let warehouse = catalog_sql_text(warehouse);
    format!(
        "CREATE CATALOG {catalog} USING iceberg WITH (\"iceberg.catalog.type\" = 'rest', \"iceberg.rest-catalog.uri\" = '{uri}', \"iceberg.rest-catalog.warehouse\" = '{warehouse}')"
    )
}

pub(super) fn create_catalog(
    control: &mut SqlSession,
    catalog: &str,
    rest: &LocalWarehouseRestFixture,
) -> Result<()> {
    control
        .execute(local_rest_catalog_sql(catalog, rest))
        .map(|_| ())
        .with_context(|| format!("create private REST Iceberg catalog {catalog}"))
}

fn assert_positive_profile_counter(profile: &str, name: &str) -> Result<()> {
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
        .context(format!(
            "EXPLAIN ANALYZE profile is missing {marker}; profile={profile}"
        ))?;
    if value == 0 {
        bail!("EXPLAIN ANALYZE counter {name} must be positive; profile={profile}");
    }
    Ok(())
}

fn assert_completed_query_cancellation(
    cancel: &novarocks_test_trino_client::CancelHandle,
    deadline: Instant,
) -> Result<()> {
    cancel
        .delete(deadline)
        .context("cancelling the same completed query remains idempotent")
}

fn assert_target_connection_remains_usable(
    target: &ConnectorRead,
    timeout: Duration,
) -> Result<()> {
    target
        .probe
        .send(())
        .context("request KILL QUERY target connection probe")?;
    match target
        .probe_result
        .recv_timeout(timeout)
        .context("KILL QUERY target did not answer the connection probe")?
    {
        Ok(Some(1)) => Ok(()),
        Ok(result) => bail!("KILL QUERY target probe returned {result:?}, expected Some(1)"),
        Err(error) => bail!("KILL QUERY unexpectedly closed target connection: {error}"),
    }
}

fn release_connector_read(target: &ConnectorRead) -> Result<()> {
    target
        .release
        .send(())
        .context("release connector reader session after cancellation")
}

/// How long a `KILL QUERY` may take to reach the client that issued the
/// statement, once every Backend has already applied the abort.
///
/// The coordinator withholds the interrupt until the coordinator's worker has
/// unwound, which is a bounded amount of local work: the drain loop notices
/// cancellation within its five-millisecond idle wait, releases the aborts to
/// the transport without waiting for their acknowledgements, and returns. Five
/// seconds is therefore three orders of magnitude of slack on the expected
/// path, while still landing below the coordinator's own fifteen-second transport
/// queue-residence bound and the thirty-second initial query execution lease.
/// That gap is the point: an interrupt that only arrives after one of those
/// elapses is a cancellation that waited out a timeout rather than one that
/// was delivered, and this budget is what tells the two apart.
const HELD_QUERY_INTERRUPT_BUDGET: Duration = Duration::from_secs(5);

/// The interrupt owed to a client whose parked statement was killed.
///
/// Separate from [`assert_cancelled_query`] because it measures rather than
/// only classifies. A statement that produced nothing before the kill has its
/// whole wait inside one socket read, so "which error arrived" and "how long
/// it took" are the same question here, and a run that cannot report the
/// second cannot diagnose the first.
///
/// `killed_at` is the instant the `KILL QUERY` statement returned, so the
/// elapsed time this reports is the latency the client actually experienced.
fn assert_held_query_interrupted(
    done: &mpsc::Receiver<std::result::Result<Vec<i64>, StatementFailure>>,
    killed_at: std::time::Instant,
    budget: Duration,
) -> Result<()> {
    let result = match done.recv_timeout(budget) {
        Ok(result) => result,
        Err(_) => bail!(
            "the killed statement produced no answer within {} ms of its KILL QUERY, although \
             every installing Backend had already applied the abort; the coordinator withholds a \
             KILL QUERY interrupt until its coordinator worker unwinds, so this is that worker \
             failing to unwind rather than a client-side wait",
            budget.as_millis()
        ),
    };
    let elapsed = killed_at.elapsed();
    let error = match result {
        Ok(rows) => bail!(
            "the killed statement succeeded after {} ms with {rows:?}",
            elapsed.as_millis()
        ),
        Err(error) => error,
    };
    match error {
        StatementFailure::Trino(error)
            if error.error_code == 3
                && error.error_name == "USER_CANCELED"
                && error.error_type == "USER_ERROR" =>
        {
            println!(
                "held-install KILL QUERY interrupt delivered after {} ms",
                elapsed.as_millis()
            );
            Ok(())
        }
        other => bail!(
            "expected Trino cancellation 3 USER_CANCELED USER_ERROR after {} ms, received {other}",
            elapsed.as_millis()
        ),
    }
}

fn assert_cancelled_query(
    done: &mpsc::Receiver<std::result::Result<Vec<i64>, StatementFailure>>,
    timeout: Duration,
) -> Result<()> {
    let result = done
        .recv_timeout(timeout)
        .context("connector reader did not terminate before the scenario deadline")?;
    let error = match result {
        Ok(rows) => bail!("connector reader unexpectedly succeeded after KILL QUERY: {rows:?}"),
        Err(error) => error,
    };
    match error {
        StatementFailure::Trino(error)
            if error.error_code == 3
                && error.error_name == "USER_CANCELED"
                && error.error_type == "USER_ERROR" =>
        {
            Ok(())
        }
        other => bail!("expected Trino cancellation 3 USER_CANCELED USER_ERROR, received {other}"),
    }
}

fn assert_connection_killed_query(
    done: &mpsc::Receiver<std::result::Result<Vec<i64>, StatementFailure>>,
    timeout: Duration,
) -> Result<()> {
    match done
        .recv_timeout(timeout)
        .context("KILL CONNECTION target query did not terminate before the scenario deadline")?
    {
        Ok(rows) => bail!("KILL CONNECTION target query unexpectedly succeeded: {rows:?}"),
        Err(_) => Ok(()),
    }
}

fn wait_for_open_reader_on_every_backend(
    context: &mut ScenarioContext,
    catalog: &str,
    operation: &str,
) -> Result<Vec<String>> {
    let marker = format!("{CONNECTOR_READER_OPEN} connector_name=iceberg catalog_name={catalog}");
    wait_for_backend_logs(context, operation, |logs| {
        logs.iter().all(|log| log.contains(&marker))
    })
}

/// Waits until every Backend has opened a reader for `catalog` since
/// `baselines` were captured, with `awaited` bounding the wait.
///
/// `baselines` is what makes this repeatable within one scenario: each phase
/// judges only what its own read appended, so a phase cannot be satisfied by
/// a reader that a previous phase opened.
fn wait_for_new_reader_on_every_backend(
    context: &mut ScenarioContext,
    catalog: &str,
    operation: &str,
    baselines: &[String],
    awaited: AwaitedRead<'_>,
) -> Result<Vec<String>> {
    let baselines = baselines.to_vec();
    let catalog = catalog.to_owned();
    wait_for_backend_logs_while(context, operation, Some(awaited), move |logs| {
        every_backend_opened_reader_since(logs, &baselines, &catalog)
    })
}

/// Match the exact three-BE read and its live connections. A new split is
/// unnecessary for progress while a slow reader is still inside the old one.
fn wait_for_subscription_progress_on_every_backend(
    context: &mut ScenarioContext,
    operation: &str,
    before_read: &[String],
    opened: &[String],
    subscription_baseline: &[String],
    awaited: AwaitedRead<'_>,
) -> Result<Vec<String>> {
    use novarocks_observation_markers::{
        NODE_EXECUTION_HEADER_APPLIED, NODE_EXECUTION_SUBSCRIPTION,
    };
    fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
        line.split_ascii_whitespace()
            .find_map(|item| item.strip_prefix(key))
    }
    let headers = appended_since(opened, before_read, "for the selected vended read")?;
    let mut identities = std::collections::BTreeSet::new();
    for log in headers {
        let mut applied = log
            .lines()
            .filter(|line| line.contains(NODE_EXECUTION_HEADER_APPLIED));
        identities.insert(
            field(
                applied
                    .next()
                    .context("missing selected vended read creation header")?,
                "execution_id=",
            )
            .context("missing vended read identity")?
            .to_owned(),
        );
        ensure!(
            applied.next().is_none(),
            "multiple applied creation headers for one vended read"
        );
    }
    ensure!(
        identities.len() == 1,
        "vended reader observations belong to different executions: {identities:?}"
    );
    let execution = identities
        .pop_first()
        .context("missing vended read identity")?;
    // The header and reader observations are on stdout. Subscription frames
    // are on stderr, so take a separate cursor after all readers have opened.
    let after_open = subscription_logs(context)?;
    wait_for_backend_stream_while(
        context,
        operation,
        Some(awaited),
        subscription_logs,
        |logs| {
            let current =
                appended_since(logs, subscription_baseline, "for the original subscription")?;
            let after = appended_since(
                logs,
                &after_open,
                "for a bookmark after opening the readers",
            )?;
            Ok(current.iter().zip(after).all(|(log, recent)| {
                let belongs = |line: &str| {
                    line.contains(NODE_EXECUTION_SUBSCRIPTION)
                        && field(line, "execution_id=") == Some(execution.as_str())
                };
                recent.lines().any(|line| {
                    if !belongs(line) || field(line, "event=") != Some("bookmark") {
                        return false;
                    }
                    let (Some(generation), Some(connection)) =
                        (field(line, "generation="), field(line, "connection_id="))
                    else {
                        return false;
                    };
                    let mut caught_up = false;
                    let mut progressed = false;
                    for frame in log.lines().filter(|frame| {
                        belongs(frame)
                            && field(frame, "generation=") == Some(generation)
                            && field(frame, "connection_id=") == Some(connection)
                    }) {
                        match field(frame, "event=") {
                            Some("caught_up") => caught_up = true,
                            Some("bookmark") if caught_up => progressed = true,
                            Some("exited") => return false,
                            _ => {}
                        }
                    }
                    progressed
                })
            }))
        },
    )
}

fn wait_for_replacement_reader_on_every_backend(
    context: &mut ScenarioContext,
    catalog: &str,
    old_versions: &[String],
) -> Result<Vec<String>> {
    wait_for_backend_logs(
        context,
        "wait for every BE to resolve the replacement catalog version",
        |logs| {
            logs.iter().zip(old_versions).all(|(log, old)| {
                reader_open_lines(log, catalog)
                    .any(|line| reader_catalog_version(line).is_some_and(|current| current != old))
            })
        },
    )
}

/// Waits until no reader is left open on any Backend.
///
/// Unlike an in-flight judgement this one is stable rather than a per-split
/// window: once the read is over its readers stay closed, so a poll cannot
/// miss it. Two properties it does lean on, both of which hold today and
/// neither of which is enforced here:
///
/// - the counts are not scoped to a catalog, so a second catalog reading on
///   the same Backend would be counted; every scenario that calls this uses
///   exactly one;
/// - a cumulative `opens == closes` could be satisfied by a previous phase
///   whose readers all closed, before this phase opens any. Every call site
///   is preceded, in the same phase, by `wait_for_new_reader_on_every_backend`,
///   which has already proved this phase's readers opened.
///
/// A scenario that breaks either assumption needs a baseline-relative
/// judgement here too, the way the in-flight barrier got one.
fn wait_for_balanced_reader_lifecycle(
    context: &mut ScenarioContext,
    operation: &str,
) -> Result<Vec<String>> {
    wait_for_backend_logs(context, operation, |logs| {
        logs.iter().all(|log| {
            let (opens, closes) = reader_counts(log);
            opens > 0 && opens == closes
        })
    })
}

fn wait_for_retired_catalog_version_close(
    context: &mut ScenarioContext,
    catalog: &str,
    old_versions: &[String],
) -> Result<Vec<String>> {
    wait_for_backend_logs(
        context,
        "wait for every retired catalog-version reader to close",
        |logs| {
            logs.iter().zip(old_versions).all(|(log, version)| {
                let (opens, closes) = reader_counts_for_catalog_version(log, catalog, version);
                opens > 0 && opens == closes
            })
        },
    )
}

pub(super) fn wait_for_backend_logs(
    context: &mut ScenarioContext,
    operation: &str,
    predicate: impl Fn(&[String]) -> bool,
) -> Result<Vec<String>> {
    wait_for_backend_logs_while(context, operation, None, |logs| Ok(predicate(logs)))
}

/// The read a barrier is waiting on, so the wait cannot outlive it.
///
/// A barrier reads Backend logs; it cannot see that the query producing those
/// entries has already died. Without this, a wait whose read failed keeps
/// polling until the scenario budget is gone and then reports its own
/// timeout, naming the observation that never arrived instead of the failure
/// that prevented it -- and the real error, which only the client connection
/// saw, is lost.
struct AwaitedRead<'a> {
    read: &'a ConnectorRead,
    subject: &'a str,
}

impl AwaitedRead<'_> {
    fn new<'a>(read: &'a ConnectorRead, subject: &'a str) -> AwaitedRead<'a> {
        AwaitedRead { read, subject }
    }

    /// `Ok(())` while the read is still running.
    ///
    /// Taking the result is safe precisely because it ends the wait: nothing
    /// downstream of a failed barrier gets to consume it again.
    fn still_running(&self) -> Result<()> {
        match self.read.done.try_recv() {
            Err(mpsc::TryRecvError::Empty) => Ok(()),
            Err(mpsc::TryRecvError::Disconnected) => {
                bail!("{} ended without reporting a result", self.subject)
            }
            Ok(Err(primary)) => {
                Err(anyhow::Error::new(primary).context(format!("{} ended first", self.subject)))
            }
            Ok(Ok(rows)) => bail!("{} ended first: {rows:?}", self.subject),
        }
    }
}

/// Waits for an authorized Backend stdout observation, bounded by the scenario
/// deadline and by the liveness of the read that is supposed to produce it.
/// Catalog, reader and normal task markers use GrantedObservation on stdout;
/// the ACK-drop fault is counted independently across raw streams. Combined
/// diagnostic rendering is not an append-only observation stream.
fn wait_for_backend_logs_while(
    context: &mut ScenarioContext,
    operation: &str,
    awaited: Option<AwaitedRead<'_>>,
    predicate: impl Fn(&[String]) -> Result<bool>,
) -> Result<Vec<String>> {
    wait_for_backend_stream_while(
        context,
        operation,
        awaited,
        backend_log_snapshots,
        predicate,
    )
}

fn wait_for_backend_stream_while(
    context: &mut ScenarioContext,
    operation: &str,
    awaited: Option<AwaitedRead<'_>>,
    snapshot: impl Fn(&mut ScenarioContext) -> Result<Vec<String>>,
    predicate: impl Fn(&[String]) -> Result<bool>,
) -> Result<Vec<String>> {
    loop {
        // Before the logs: a read that is already over will never add the
        // entry this is waiting for, so its own failure is the answer.
        if let Some(awaited) = awaited.as_ref() {
            awaited
                .still_running()
                .with_context(|| format!("waiting to {operation}"))?;
        }
        let logs = snapshot(context)
            .with_context(|| format!("read BE observations while waiting to {operation}"))?;
        if predicate(&logs)? {
            return Ok(logs);
        }
        let remaining = context.remaining(operation)?;
        thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

/// Snapshot the same raw stdout stream the observation barriers read.
/// Its byte cursor remains valid when stderr independently receives diagnostics.
pub(super) fn backend_log_snapshots(context: &mut ScenarioContext) -> Result<Vec<String>> {
    (0..context.handle().be_count())
        .map(|index| context.handle().be_stdout_contents(index, usize::MAX))
        .collect::<Result<Vec<_>>>()
        .context("read Backend stdout observation snapshots")
}

fn subscription_logs(context: &mut ScenarioContext) -> Result<Vec<String>> {
    (0..context.handle().be_count())
        .map(|index| context.handle().be_stderr_contents(index, usize::MAX))
        .collect::<Result<Vec<_>>>()
        .context("read Backend stderr subscription snapshots")
}

/// The per-backend observations appended to the same raw stream since `before`.
///
/// A truncated or replaced stream is an error rather than an empty appendix:
/// silently resetting a cursor would make absence assertions pass vacuously.
pub(super) fn appended_since<'a>(
    logs: &'a [String],
    before: &[String],
    moment: &str,
) -> Result<Vec<&'a str>> {
    ensure!(
        logs.len() == before.len(),
        "stream snapshot covers {} Backends but {} are running while checking {moment}",
        before.len(),
        logs.len(),
    );
    logs.iter()
        .zip(before)
        .enumerate()
        .map(|(index, (log, previous))| {
            ensure!(
                log.len() >= previous.len(),
                "BE[{index}] log was truncated while checking {moment}",
            );
            ensure!(
                log.starts_with(previous),
                "BE[{index}] log prefix was replaced while checking {moment}",
            );
            Ok(&log[previous.len()..])
        })
        .collect()
}

/// The byte offset of the first appended line satisfying `matches`.
fn first_line_offset(text: &str, matches: impl Fn(&str) -> bool) -> Option<usize> {
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        if matches(line) {
            return Some(offset);
        }
        offset += line.len();
    }
    None
}

/// The exact shape one catalog's name takes inside a materialization marker.
///
/// `CatalogHandle` is printed with its derived `Debug`, so the name arrives
/// quoted inside its newtype. Matching that shape rather than the bare name
/// keeps a marker for `catalog_ready_lifecycle_v2` from satisfying an
/// assertion about `catalog_ready_lifecycle`.
fn catalog_instance_needle(catalog: &str) -> String {
    format!("CatalogName(\"{catalog}\")")
}

/// Waits until at least one Backend has begun a cold catalog install, and
/// returns every Backend that has.
///
/// Not every Backend in the cluster, and not a count: a query context exists
/// only where the scheduler placed a task, and a catalog is installed on a
/// Backend because it has one, so the number of installing Backends is a
/// property of the plan rather than of the cluster. Requiring the marker
/// cluster-wide waits forever on a plan that touched two of three Backends.
///
/// The producing read must still be alive: an earlier SQL failure must end
/// this pre-cancellation barrier with its actual error, not a marker timeout.
/// This check does not belong on the post-KILL abort barrier.
///
/// The returned set is what every later assertion of the phase is keyed on,
/// and it is required to be non-empty: a phase whose subject never began an
/// install must fail here rather than pass every assertion vacuously.
fn wait_for_cold_catalog_install(
    context: &mut ScenarioContext,
    before: &[String],
    read: &ConnectorRead,
    operation: &str,
) -> Result<BTreeSet<usize>> {
    let logs = wait_for_backend_logs_while(
        context,
        operation,
        Some(AwaitedRead::new(read, "cold catalog install query")),
        |logs| {
            let added = appended_since(logs, before, operation)?;
            Ok(added
                .iter()
                .any(|text| text.contains(CATALOG_INSTALL_STARTED)))
        },
    )?;
    let installing = appended_since(&logs, before, operation)?
        .into_iter()
        .enumerate()
        .filter(|(_, added)| added.contains(CATALOG_INSTALL_STARTED))
        .map(|(index, _)| index)
        .collect::<BTreeSet<_>>();
    ensure!(
        !installing.is_empty(),
        "no Backend began a cold catalog install while waiting to {operation}"
    );
    Ok(installing)
}

/// Waits until every Backend in `backends` has applied this query's abort.
fn wait_for_node_execution_abort_on(
    context: &mut ScenarioContext,
    before: &[String],
    backends: &BTreeSet<usize>,
    operation: &str,
) -> Result<()> {
    ensure!(
        !backends.is_empty(),
        "no Backend was named while waiting to {operation}"
    );
    wait_for_backend_logs(context, operation, |logs| {
        backends.iter().all(|&index| {
            logs.get(index)
                .zip(before.get(index))
                .and_then(|(log, previous)| log.get(previous.len()..))
                .is_some_and(|added| added.contains(NODE_EXECUTION_ABORT_APPLIED))
        })
    })
    .map(|_| ())
}

/// Waits until every Backend in `backends` has opened a reader for `catalog`.
///
/// Keyed on the named Backends rather than on the whole cluster, for the same
/// reason `wait_for_cold_catalog_install` is: a Backend the scheduler gave no
/// task will never open a reader, so requiring one cluster-wide waits forever
/// on a plan that touched fewer Backends than the cluster has.
fn wait_for_open_reader_on(
    context: &mut ScenarioContext,
    before: &[String],
    catalog: &str,
    backends: &BTreeSet<usize>,
    operation: &str,
) -> Result<Vec<String>> {
    ensure!(
        !backends.is_empty(),
        "no Backend was named while waiting to {operation}"
    );
    wait_for_backend_logs(context, operation, |logs| {
        backends.iter().all(|&index| {
            logs.get(index)
                .zip(before.get(index))
                .and_then(|(log, previous)| log.get(previous.len()..))
                .is_some_and(|added| reader_open_lines(added, catalog).next().is_some())
        })
    })
}

fn wait_for_catalog_lifecycle_marker_on_backend(
    context: &mut ScenarioContext,
    before: &[String],
    backend: usize,
    marker: &str,
    operation: &str,
) -> Result<()> {
    let previous = before
        .get(backend)
        .with_context(|| format!("missing BE[{backend}] log snapshot"))?;
    wait_for_backend_logs(context, operation, |logs| {
        logs.get(backend)
            .and_then(|log| log.get(previous.len()..))
            .is_some_and(|appended| appended.contains(marker))
    })
    .map(|_| ())
}

/// Waits until one named Backend has built a runtime for exactly `catalog`.
fn wait_for_catalog_runtime_on_backend(
    context: &mut ScenarioContext,
    before: &[String],
    backend: usize,
    catalog: &str,
    operation: &str,
) -> Result<()> {
    let previous = before
        .get(backend)
        .with_context(|| format!("missing BE[{backend}] log snapshot"))?;
    let needle = catalog_instance_needle(catalog);
    wait_for_backend_logs(context, operation, |logs| {
        logs.get(backend)
            .and_then(|log| log.get(previous.len()..))
            .and_then(|added| {
                first_line_offset(added, |line| {
                    line.contains(CATALOG_RUNTIME_MATERIALIZED) && line.contains(&needle)
                })
            })
            .is_some()
    })
    .map(|_| ())
}

fn assert_no_appended_marker(
    before: &[String],
    after: &[String],
    marker: &str,
    moment: &str,
) -> Result<()> {
    for (index, added) in appended_since(after, before, moment)?
        .into_iter()
        .enumerate()
    {
        if added.contains(marker) {
            bail!("BE[{index}] emitted {marker} {moment}");
        }
    }
    Ok(())
}

/// No Backend built a runtime for `catalog` in this window.
///
/// Scope the process-wide marker to this catalog. The Worker execution host
/// emits it in `install_catalogs` after a successful binding. Later phases
/// observe the same marker to confirm the probe was live.
fn assert_no_appended_catalog_runtime(
    context: &mut ScenarioContext,
    before: &[String],
    catalog: &str,
    moment: &str,
) -> Result<()> {
    let logs = backend_log_snapshots(context)?;
    let needle = catalog_instance_needle(catalog);
    for (index, added) in appended_since(&logs, before, moment)?
        .into_iter()
        .enumerate()
    {
        if first_line_offset(added, |line| {
            line.contains(CATALOG_RUNTIME_MATERIALIZED) && line.contains(&needle)
        })
        .is_some()
        {
            bail!("BE[{index}] built a runtime for catalog {catalog} {moment}");
        }
    }
    Ok(())
}

/// No Backend read `catalog` in this window.
///
/// The observable successor of the retired "no Stage was admitted while the
/// catalog was not ready": a task cannot exist before its context's establish
/// returns, and the establish is where the install runs, so what a case can
/// see is that no execution reached this catalog's data.
///
/// Only usable where every Backend is prevented from finishing its install,
/// because the task protocol has no cross-Backend establish barrier: one
/// Backend whose own install completed will create its task and open its
/// reader while another is still installing. Use the per-Backend form for
/// anything narrower.
fn assert_no_appended_reader_open(
    context: &mut ScenarioContext,
    before: &[String],
    catalog: &str,
    moment: &str,
) -> Result<()> {
    let logs = backend_log_snapshots(context)?;
    for (index, added) in appended_since(&logs, before, moment)?
        .into_iter()
        .enumerate()
    {
        if reader_open_lines(added, catalog).next().is_some() {
            bail!("BE[{index}] opened a connector reader for catalog {catalog} {moment}");
        }
    }
    Ok(())
}

/// One named Backend read nothing from `catalog` in this window.
fn assert_no_appended_reader_open_on_backend(
    context: &mut ScenarioContext,
    before: &[String],
    backend: usize,
    catalog: &str,
    moment: &str,
) -> Result<()> {
    let logs = backend_log_snapshots(context)?;
    let appended = appended_since(&logs, before, moment)?;
    let added = appended
        .get(backend)
        .with_context(|| format!("missing BE[{backend}] log snapshot"))?;
    if reader_open_lines(added, catalog).next().is_some() {
        bail!("BE[{backend}] opened a connector reader for catalog {catalog} {moment}");
    }
    Ok(())
}

/// Every installing Backend built the runtime before it admitted any task.
///
/// This is what the retired "Stage only after CatalogReady" proved, expressed
/// in the two live markers that bracket it. Both offsets are required: a
/// Backend that began a cold install and never built the runtime, and one that
/// built it and then admitted nothing, are each a broken phase rather than a
/// satisfied ordering.
fn assert_catalog_runtime_precedes_task_create(
    before: &[String],
    after: &[String],
    installing: &BTreeSet<usize>,
    catalog: &str,
) -> Result<()> {
    let moment = "the cold catalog install ordering";
    ensure!(
        !installing.is_empty(),
        "no Backend began a cold install, so {moment} has no subject"
    );
    let appended = appended_since(after, before, moment)?;
    let needle = catalog_instance_needle(catalog);
    for &index in installing {
        let added = appended
            .get(index)
            .with_context(|| format!("missing BE[{index}] log snapshot"))?;
        let runtime = first_line_offset(added, |line| {
            line.contains(CATALOG_RUNTIME_MATERIALIZED) && line.contains(&needle)
        })
        .with_context(|| {
            format!(
                "BE[{index}] began a cold install of catalog {catalog} but never built its runtime"
            )
        })?;
        let created = first_line_offset(added, |line| line.contains(TASK_CREATE_APPLIED))
            .with_context(|| {
                format!(
                    "BE[{index}] built a runtime for catalog {catalog} but admitted no task, so \
                     nothing ever used it"
                )
            })?;
        if created < runtime {
            bail!(
                "BE[{index}] admitted a task before catalog {catalog} had a runtime on it \
                 (task at {created}, runtime at {runtime})"
            );
        }
    }
    Ok(())
}

/// A replayed establish reused the cell the first one installed.
///
/// Per Backend, because building a runtime twice is the defect; and at least
/// once across the cluster, because a window in which nothing was built at all
/// would satisfy the per-Backend bound without the replay having had a cold
/// install to be idempotent about.
fn assert_catalog_runtime_built_at_most_once(
    before: &[String],
    after: &[String],
    catalog: &str,
) -> Result<()> {
    let moment = "the establish replay";
    let needle = catalog_instance_needle(catalog);
    let mut built = 0;
    for (index, added) in appended_since(after, before, moment)?
        .into_iter()
        .enumerate()
    {
        let count = added
            .lines()
            .filter(|line| line.contains(CATALOG_RUNTIME_MATERIALIZED) && line.contains(&needle))
            .count();
        if count > 1 {
            bail!(
                "BE[{index}] built catalog {catalog}'s runtime {count} times across {moment}; a \
                 replayed establish must reuse the cell the first one installed"
            );
        }
        built += count;
    }
    ensure!(
        built > 0,
        "no Backend built catalog {catalog}'s runtime across {moment}, so the replay had no cold \
         install to be idempotent about"
    );
    Ok(())
}

/// No connector reader may open after this query's abort reached a backend.
///
/// Asserted per backend that had a context to abort, not per backend in the
/// cluster: a query context exists only where a task was placed, so one the
/// scheduler gave no task has nothing to abort and nothing to prove. At least
/// one must have recorded the abort, or this would pass on a query that was
/// never aborted anywhere -- which is the vacuous form the marker rename
/// could easily have left behind.
fn assert_no_reader_open_after_abort(logs: &[String]) -> Result<()> {
    let mut aborted_backends = 0_usize;
    for (index, log) in logs.iter().enumerate() {
        let Some(abort_offset) = log.find(NODE_EXECUTION_ABORT_APPLIED) else {
            continue;
        };
        aborted_backends += 1;
        if log[abort_offset..].contains(CONNECTOR_READER_OPEN) {
            bail!("BE[{index}] opened a connector reader after its query context was aborted");
        }
    }
    if aborted_backends == 0 {
        bail!(
            "no backend recorded {NODE_EXECUTION_ABORT_APPLIED} after KILL QUERY, so the abort \
             never reached one"
        );
    }
    Ok(())
}

fn reader_catalog_versions(logs: &[String], catalog: &str) -> Result<Vec<String>> {
    logs.iter()
        .enumerate()
        .map(|(index, log)| {
            reader_open_lines(log, catalog)
                .find_map(reader_catalog_version)
                .map(ToOwned::to_owned)
                .with_context(|| {
                    format!("BE[{index}] reader marker did not include catalog version")
                })
        })
        .collect()
}

fn reader_catalog_versions_after(
    logs: &[String],
    previous_logs: &[String],
    catalog: &str,
) -> Result<Vec<String>> {
    logs.iter()
        .zip(previous_logs)
        .enumerate()
        .map(|(index, (log, previous))| {
            let appended = log.get(previous.len()..).with_context(|| {
                format!("BE[{index}] log was truncated while checking FE restart catalog version")
            })?;
            reader_open_lines(appended, catalog)
                .find_map(reader_catalog_version)
                .map(ToOwned::to_owned)
                .with_context(|| {
                    format!(
                        "BE[{index}] post-restart reader marker did not include catalog version"
                    )
                })
        })
        .collect()
}

fn reader_open_lines<'a>(log: &'a str, catalog: &str) -> impl Iterator<Item = &'a str> {
    log.lines().filter(move |line| {
        line.contains(CONNECTOR_READER_OPEN)
            && line.contains("connector_name=iceberg")
            && line.contains(&format!("catalog_name={catalog}"))
    })
}

fn reader_catalog_version(line: &str) -> Option<&str> {
    line.split_whitespace()
        .find_map(|field| field.strip_prefix("catalog_version="))
}

pub(super) fn observed_reader_catalog_versions(
    logs: &[String],
    catalog: &str,
) -> std::collections::BTreeSet<String> {
    logs.iter()
        .flat_map(|log| reader_open_lines(log, catalog))
        .filter_map(reader_catalog_version)
        .map(ToOwned::to_owned)
        .collect()
}

/// Whether every Backend opened a reader for `catalog` after its baseline.
///
/// This is deliberately a monotonic fact rather than the instantaneous
/// `opens > closes`. One unit reader belongs to one scheduled split and is
/// closed before the next split's is opened (`novarocks/coordination/worker/src/
/// connector_scan_source.rs`), so "a reader is open right now" is a
/// per-split window that a poll can miss entirely, on any one of the
/// Backends. "Opened one since this phase began" is true forever once it
/// happens, so no poll can miss it -- and unlike a bare "has ever opened"
/// latch it still tells two phases of the same scenario apart, which is what
/// the repeated barriers in the vended scenarios depend on.
fn every_backend_opened_reader_since(
    logs: &[String],
    baselines: &[String],
    catalog: &str,
) -> Result<bool> {
    ensure!(
        logs.len() == baselines.len(),
        "phase baseline covers {} Backends but {} are running",
        baselines.len(),
        logs.len()
    );
    let appended = appended_since(
        logs,
        baselines,
        "for a reader opened since this phase began",
    )?;
    Ok(appended
        .iter()
        .all(|log| reader_open_lines(log, catalog).next().is_some()))
}

fn reader_counts(log: &str) -> (usize, usize) {
    (
        log.match_indices(CONNECTOR_READER_OPEN).count(),
        log.match_indices(CONNECTOR_READER_CLOSE).count(),
    )
}

fn catalog_materialization_counts(logs: &[String]) -> Vec<usize> {
    logs.iter()
        .map(|log| {
            log.matches(novarocks_observation_markers::CATALOG_RUNTIME_MATERIALIZED)
                .count()
        })
        .collect()
}

fn reader_counts_for_catalog_version(log: &str, catalog: &str, version: &str) -> (usize, usize) {
    let count = |event| {
        log.lines()
            .filter(|line| {
                line.contains(event)
                    && line.contains("connector_name=iceberg")
                    && line.contains(&format!("catalog_name={catalog}"))
                    && reader_catalog_version(line) == Some(version)
            })
            .count()
    };
    (count(CONNECTOR_READER_OPEN), count(CONNECTOR_READER_CLOSE))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_line(catalog: &str, version: &str, sequence: u32) -> String {
        format!(
            "{CONNECTOR_READER_OPEN} connector_name=iceberg catalog_name={catalog} \
             catalog_version={version} scheduled_split_sequence_id={sequence}\n"
        )
    }

    fn close_line(catalog: &str, version: &str, sequence: u32) -> String {
        format!(
            "{CONNECTOR_READER_CLOSE} connector_name=iceberg catalog_name={catalog} \
             catalog_version={version} scheduled_split_sequence_id={sequence}\n"
        )
    }

    /// Every channel a `ConnectorRead` owns, so a test can hold the sending
    /// ends and decide when the read is over.
    struct ReadHarness {
        read: ConnectorRead,
        done_tx: mpsc::SyncSender<std::result::Result<Vec<i64>, StatementFailure>>,
        _ready_tx: mpsc::SyncSender<String>,
        _probe_rx: mpsc::Receiver<()>,
        _probe_result_tx: mpsc::SyncSender<std::result::Result<Option<i64>, StatementFailure>>,
        _release_rx: mpsc::Receiver<()>,
    }

    fn read_harness() -> ReadHarness {
        let (ready_tx, ready) = mpsc::sync_channel(1);
        let (done_tx, done) = mpsc::sync_channel(1);
        let (probe, probe_rx) = mpsc::sync_channel(1);
        let (probe_result_tx, probe_result) = mpsc::sync_channel(1);
        let (release, release_rx) = mpsc::channel();
        ReadHarness {
            read: ConnectorRead {
                ready,
                done,
                probe,
                probe_result,
                release,
                thread: thread::spawn(|| Ok(())),
            },
            done_tx,
            _ready_tx: ready_tx,
            _probe_rx: probe_rx,
            _probe_result_tx: probe_result_tx,
            _release_rx: release_rx,
        }
    }

    #[test]
    fn post_publish_answer_scenarios_are_distinct_explicit_cases() {
        let registered = scenarios();
        let mut replacements = Vec::new();
        for case in PostPublishAnswerCase::ALL {
            let matching = registered
                .iter()
                .filter(|scenario| scenario.name() == case.name())
                .collect::<Vec<_>>();
            assert_eq!(matching.len(), 1, "{}", case.name());
            assert!(matching[0].is_explicit_stage(), "{}", case.name());
            assert!(!replacements.contains(&case.replacement()), "{case:?}");
            replacements.push(case.replacement());
        }
        assert_eq!(
            PostPublishAnswerCase::InsertNotFound.replacement(),
            VendedResponseReplacement {
                request: VendedMutationRequest::TableCommit,
                answer: VendedReplacementAnswer::NotFound,
            }
        );
        assert_eq!(
            PostPublishAnswerCase::InsertBadRequest.replacement(),
            VendedResponseReplacement {
                request: VendedMutationRequest::TableCommit,
                answer: VendedReplacementAnswer::BadRequest,
            }
        );
        assert_eq!(
            PostPublishAnswerCase::CreateDatabaseNotFound.replacement(),
            VendedResponseReplacement {
                request: VendedMutationRequest::NamespaceCreate,
                answer: VendedReplacementAnswer::NotFound,
            }
        );
    }

    #[test]
    fn a_running_read_lets_the_barrier_keep_waiting() {
        let harness = read_harness();
        AwaitedRead::new(&harness.read, "the probe read")
            .still_running()
            .expect("a read that has not finished does not end the wait");
    }

    #[test]
    fn a_read_that_already_ended_stops_the_wait_and_names_its_result() {
        let harness = read_harness();
        harness.done_tx.send(Ok(vec![7])).expect("publish result");
        let error = AwaitedRead::new(&harness.read, "the probe read")
            .still_running()
            .expect_err("a finished read must end the wait");
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains("the probe read ended first"),
            "{rendered}"
        );
        assert!(rendered.contains('7'), "{rendered}");
    }

    #[test]
    fn an_early_failed_cold_read_preserves_the_actual_sql_error() {
        let harness = read_harness();
        harness
            .done_tx
            .send(Err(StatementFailure::Trino(serde_json::from_value(serde_json::json!({
                "errorCode": 65536, "errorName": "GENERIC_INTERNAL_ERROR", "errorType": "INTERNAL_ERROR",
                "message": "original cold preparation failure",
            })).unwrap())))
            .expect("publish original SQL failure");
        let error = AwaitedRead::new(&harness.read, "cold catalog install query")
            .still_running()
            .expect_err("the producer failure must end a cold-install wait");
        let rendered = format!("{error:#}");
        assert!(rendered.contains("cold catalog install query ended first"));
        assert!(rendered.contains("65536"));
        assert!(rendered.contains("GENERIC_INTERNAL_ERROR"));
        assert!(rendered.contains("INTERNAL_ERROR"));
        assert!(rendered.contains("original cold preparation failure"));
    }

    #[test]
    fn a_read_whose_thread_vanished_stops_the_wait_too() {
        let mut harness = read_harness();
        // Dropping the last sender is how a reader thread that died without
        // publishing anything becomes observable.
        let (dead_tx, dead_rx) = mpsc::sync_channel(1);
        drop(dead_tx);
        harness.read.done = dead_rx;
        let error = AwaitedRead::new(&harness.read, "the probe read")
            .still_running()
            .expect_err("a vanished read must end the wait");
        assert!(
            format!("{error:#}").contains("ended without reporting a result"),
            "{error:#}"
        );
    }

    #[test]
    fn a_reader_opened_after_the_baseline_counts_on_every_backend() {
        let baselines = vec!["prologue\n".to_string(); 3];
        let logs = baselines
            .iter()
            .map(|baseline| format!("{baseline}{}", open_line("cat", "v1", 1)))
            .collect::<Vec<_>>();
        assert!(every_backend_opened_reader_since(&logs, &baselines, "cat").expect("judged"));
    }

    #[test]
    fn a_backend_that_has_not_opened_since_the_baseline_holds_the_barrier() {
        let baselines = vec!["prologue\n".to_string(); 3];
        let mut logs = baselines
            .iter()
            .map(|baseline| format!("{baseline}{}", open_line("cat", "v1", 1)))
            .collect::<Vec<_>>();
        logs[1].clone_from(&baselines[1]);
        assert!(!every_backend_opened_reader_since(&logs, &baselines, "cat").expect("judged"));
    }

    #[test]
    fn a_reader_opened_before_the_baseline_does_not_satisfy_a_later_phase() {
        // The defect a bare "has ever opened" latch would reintroduce: the
        // vended scenarios run this barrier once per phase, and every phase
        // after the first would pass without observing anything.
        let baselines = vec![open_line("cat", "v1", 1); 3];
        let logs = baselines.clone();
        assert!(!every_backend_opened_reader_since(&logs, &baselines, "cat").expect("judged"));
    }

    #[test]
    fn the_judgement_is_scoped_to_one_catalog() {
        let baselines = vec![String::new(); 3];
        let logs = vec![open_line("other_catalog", "v1", 1); 3];
        assert!(!every_backend_opened_reader_since(&logs, &baselines, "cat").expect("judged"));
    }

    #[test]
    fn closing_a_reader_does_not_retract_the_fact_that_it_opened() {
        // The whole point of the monotonic judgement: one unit reader belongs
        // to one split and is closed before the next opens, so an
        // `opens > closes` judgement would flip back to false here.
        let baselines = vec![String::new(); 3];
        let logs = vec![
            format!(
                "{}{}",
                open_line("cat", "v1", 1),
                close_line("cat", "v1", 1)
            );
            3
        ];
        assert!(every_backend_opened_reader_since(&logs, &baselines, "cat").expect("judged"));
        // Guards the contrast rather than the old helper: the instantaneous
        // form really does go false at exactly this point.
        let (opens, closes) = reader_counts(&logs[0]);
        assert_eq!(opens, closes);
    }

    #[test]
    fn a_first_stdout_catalog_marker_remains_complete_and_in_stream_order() {
        let ready = &*format!("{} role=worker\n", novarocks_observation_markers::READY);
        let started = format!("{CATALOG_INSTALL_STARTED} execution_id=1:2:1 catalog_count=1\n");
        let runtime = format!("{CATALOG_RUNTIME_MATERIALIZED} catalog=fixture\n");
        let created = format!("{TASK_CREATE_APPLIED} execution_id=1:2:1\n");
        let expected = format!("{started}{runtime}{created}");
        let before = vec![ready.to_string()];
        let after = vec![format!("{ready}{expected}")];
        let added = appended_since(&after, &before, "the first cold install").unwrap();
        assert_eq!(added, vec![expected.as_str()]);
        assert_eq!(
            first_line_offset(added[0], |line| line.contains(CATALOG_INSTALL_STARTED)),
            Some(0)
        );
        assert_eq!(
            first_line_offset(added[0], |line| line.contains(CATALOG_RUNTIME_MATERIALIZED)),
            Some(started.len())
        );
        assert_eq!(
            first_line_offset(added[0], |line| line.contains(TASK_CREATE_APPLIED)),
            Some(started.len() + runtime.len())
        );
    }

    #[test]
    fn a_replaced_stdout_prefix_is_rejected_even_when_its_length_did_not_shrink() {
        let before = vec!["original\n".to_string()];
        for replacement in [
            "replaced\n".to_string(),
            format!("replaced\n{CATALOG_INSTALL_STARTED}\n"),
        ] {
            let after = vec![replacement];
            assert!(after[0].len() >= before[0].len());
            let error = appended_since(&after, &before, "a replaced stream")
                .expect_err("replacement must not invent a fresh observation window");
            assert!(format!("{error:#}").contains("log prefix was replaced"));
        }
    }

    #[test]
    fn a_log_that_shrank_below_its_baseline_is_an_error_not_a_panic() {
        let baselines = vec!["a much longer prologue\n".to_string(); 3];
        let logs = vec!["short\n".to_string(); 3];
        let error = every_backend_opened_reader_since(&logs, &baselines, "cat")
            .expect_err("a truncated log cannot be judged");
        assert!(
            format!("{error:#}").contains("log was truncated while checking"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn a_baseline_that_does_not_cover_every_backend_is_an_error() {
        let baselines = vec![String::new(); 2];
        let logs = vec![open_line("cat", "v1", 1); 3];
        let error = every_backend_opened_reader_since(&logs, &baselines, "cat")
            .expect_err("a baseline must cover every running Backend");
        assert!(
            format!("{error:#}").contains("covers 2 Backends but 3 are running"),
            "unexpected error: {error:#}"
        );
    }
}
