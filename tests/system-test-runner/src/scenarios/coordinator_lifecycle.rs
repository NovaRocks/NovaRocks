use super::declarations::{CONNECTOR_FIXTURE, DOCKER_ENVIRONMENT};
use super::static_catalog_placement::StaticRestCatalogs;
use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioEnv, ScenarioFixture};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_cluster_harness::{CrossProcessConfigOverlay, TestClusterOwner};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use std::fs;
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread;
use std::time::{Duration, Instant};

mod management_response_drain;

const REQUIRED_BACKENDS: usize = 3;
const REST_URI: ScenarioEnv =
    ScenarioEnv::required_value("NOVAROCKS_ICEBERG_REST_URI", "blue/green REST catalog URI");
const REST_WAREHOUSE: ScenarioEnv = ScenarioEnv::required_value(
    "NOVAROCKS_ICEBERG_REST_WAREHOUSE",
    "blue/green REST warehouse",
);
const S3_ENDPOINT: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_ENDPOINT", "blue/green REST warehouse S3 endpoint");
const S3_ACCESS_KEY: ScenarioEnv = ScenarioEnv::required_value(
    "AWS_S3_ACCESS_KEY_ID",
    "blue/green shared warehouse access key",
);
const S3_SECRET_KEY: ScenarioEnv = ScenarioEnv::required_value(
    "AWS_S3_SECRET_ACCESS_KEY",
    "blue/green shared warehouse secret key",
);
const BLUE_GREEN_INPUTS: [ScenarioEnv; 5] = [
    REST_URI,
    REST_WAREHOUSE,
    S3_ENDPOINT,
    S3_ACCESS_KEY,
    S3_SECRET_KEY,
];
const POLL_INTERVAL: Duration = Duration::from_millis(25);

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(StaticFileDisposableCarrier::default()),
        Box::new(CatalogPartialReadiness::default()),
        Box::new(GracefulDrain),
        Box::new(ForcedDrain::default()),
        Box::new(management_response_drain::ManagementResponseDrain::default()),
        Box::new(BlueGreenSessionCutover),
    ]
}

#[derive(Default)]
struct StaticFileDisposableCarrier {
    rest_catalogs: StaticRestCatalogs,
}

#[derive(Default)]
struct CatalogPartialReadiness {
    rest_catalogs: StaticRestCatalogs,
}

impl Scenario for CatalogPartialReadiness {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.placement")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
    }

    fn name(&self) -> &'static str {
        "coordinator-lifecycle/catalog-partial-readiness"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let healthy = self.rest_catalogs.catalog(
            scenario_root,
            deadline,
            "lnp8_healthy",
            "partial-ready-warehouse",
        )?;
        let paused = RoleCatalogFixture {
            name: "lnp8_unavailable".to_owned(),
            properties: [
                ("connector.name".into(), "paimon".into()),
                ("paimon.catalog.type".into(), "filesystem".into()),
                (
                    "warehouse".into(),
                    format!("file://{}", scenario_root.join("paused-paimon").display()),
                ),
            ]
            .into(),
            extension: None,
            trino_compatible: false,
        };
        role_catalog_launch(scenario_root, &[healthy.clone(), paused], &[healthy])
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let ready = context
            .handle()
            .coordinator_management_get("/readyz", Duration::from_secs(2))?;
        let state = context
            .handle()
            .coordinator_management_get("/novarocks/v1/cluster", Duration::from_secs(2))?;
        ensure!(
            ready.status == 200,
            "partial catalog failure must not block readiness"
        );
        ensure!(
            state.status == 200 && state.body.contains("\"desired\":2"),
            "partial catalog bootstrap omitted its complete desired snapshot: {}",
            state.body
        );
        let mut connection = {
            context.remaining("connect healthy partial catalog")?;
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?
        };
        let namespace = format!("lnp8ns_{}", context.trino_port());
        connection
            .execute(format!("CREATE SCHEMA lnp8_healthy.{namespace}"))
            .context("create healthy partial catalog namespace")?;
        let phase = (|| -> Result<()> {
            connection
                .execute(format!("USE lnp8_healthy.{namespace}"))
                .context("select healthy catalog after partial bootstrap")?;
            let rows: Vec<(i64,)> = sql::integer_column(
                &connection
                    .execute("SELECT 1")
                    .context("query through healthy partial catalog session")?,
            )?
            .into_iter()
            .map(|value| (value,))
            .collect();
            ensure!(rows == vec![(1,)]);
            let mut unavailable = {
                context.remaining("connect unavailable partial catalog")?;
                SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?
            };
            let failure = match unavailable.execute("SHOW SCHEMAS FROM lnp8_unavailable") {
                Err(failure) => failure,
                Ok(_) => anyhow::bail!("the paused catalog must remain unavailable"),
            };
            let StatementFailure::Trino(server) = &failure else {
                return Err(failure.into());
            };
            ensure!(
                server.error_name == "NOT_SUPPORTED",
                "paused catalog returned an unexpected error: {server:?}"
            );
            context.action("verified FE readiness and a healthy static catalog with a paused connector also declared");
            Ok(())
        })();
        let cleanup = connection
            .execute(format!("DROP SCHEMA lnp8_healthy.{namespace}"))
            .map(|_| ())
            .context("drop healthy partial catalog namespace");
        finish_namespace_cleanup(phase, cleanup)
    }
}

impl Scenario for StaticFileDisposableCarrier {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "state.lifecycle",
            secondary: &["catalog.lifecycle"],
        }
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
    }

    fn name(&self) -> &'static str {
        "coordinator-lifecycle/static-file-disposable-carrier"
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let catalogs = [self.rest_catalogs.catalog(
            scenario_root,
            deadline,
            "lnp8_static",
            "static-file-warehouse",
        )?];
        role_catalog_launch(scenario_root, &catalogs, &catalogs)
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let coordinator_before = context.process_launch_identities().0.clone();
        let role_before = coordinator_before
            .ready
            .as_ref()
            .context("launched FE has no role-directory receipt")?;
        let snapshot = PreparedRoleCatalogDirectory::digest(&role_before.etc_dir)
            .context("read launched FE catalog snapshot")?;
        let mut connection = {
            context.remaining("connect StaticFile client")?;
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?
        };
        let new_catalog = self
            .rest_catalogs
            .catalog_sql("cfg3c_static_admission", "static-file-warehouse")?;
        let reserved_catalog = self
            .rest_catalogs
            .catalog_sql("system", "static-file-warehouse")?;
        let catalog_admission = [
            (new_catalog.as_str(), 13, "NOT_SUPPORTED"),
            ("DROP CATALOG lnp8_static", 13, "NOT_SUPPORTED"),
            (reserved_catalog.as_str(), 13, "NOT_SUPPORTED"),
            (
                "CREATE CATALOG cfg3c_static_admission USING iceberg WITH (warehouse = DEFAULT)",
                124,
                "INVALID_CATALOG_PROPERTY",
            ),
        ];
        for (statement, code, name) in catalog_admission {
            let failure = connection
                .execute(statement)
                .err()
                .with_context(|| format!("static catalog admission accepted {statement}"))?;
            let StatementFailure::Trino(error) = failure else {
                return Err(failure.into());
            };
            ensure!(
                error.error_code == code
                    && error.error_name == name
                    && error.error_type == "USER_ERROR",
                "unexpected static catalog admission result for {statement}: {error:?}"
            );
        }
        context.action(
            "verified static catalog DDL, reserved names, and connector property admission",
        );
        let namespace = format!("lnp8ns_{}", context.trino_port());
        connection
            .execute(format!("CREATE SCHEMA lnp8_static.{namespace}"))
            .context("create StaticFile catalog namespace")?;
        connection
            .execute(format!("USE lnp8_static.{namespace}"))
            .context("select StaticFile catalog namespace")?;
        connection
            .execute(format!(
                "CREATE TABLE {namespace}.orders (id INT, amount INT)"
            ))
            .context("create StaticFile catalog table")?;
        connection
            .execute(format!(
                "INSERT INTO {namespace}.orders VALUES (1, 10), (2, 20)"
            ))
            .context("write StaticFile catalog rows")?;
        let rows = static_file_rows(
            &connection
                .execute(format!(
                    "SELECT id, amount FROM {namespace}.orders ORDER BY id"
                ))
                .context("query StaticFile catalog before FE disposal")?,
        )?;
        ensure!(rows == vec![(1, 10), (2, 20)]);
        let state_before = context
            .handle()
            .coordinator_management_get("/novarocks/v1/cluster", Duration::from_secs(2))?;
        let digest_before = static_snapshot_digest(&state_before.body)?;
        ensure!(
            state_before
                .body
                .contains("\"source_mode\":\"static-file\"")
                && state_before.body.contains("\"desired\":1"),
            "StaticFile bootstrap state is incomplete: {}",
            state_before.body
        );
        context.action(format!(
            "FE {} bootstrapped StaticFile catalog snapshot {digest_before}",
            coordinator_before.pid
        ));

        drop(connection);
        let deadline = context.deadline();
        context
            .handle()
            .restart_fe_until(deadline)
            .context("restart FE from StaticFile")?;
        let coordinator_after = context.process_launch_identities().0;
        ensure!(
            coordinator_after != &coordinator_before,
            "StaticFile restart did not replace the coordinator process"
        );
        let restarted_pid = coordinator_after.pid;
        let role_after = coordinator_after
            .ready
            .as_ref()
            .context("restarted FE has no role-directory receipt")?;
        ensure!(
            role_after.etc_dir == role_before.etc_dir,
            "StaticFile restart used a different role directory"
        );
        ensure!(
            PreparedRoleCatalogDirectory::digest(&role_after.etc_dir)
                .context("read restarted FE catalog snapshot")?
                == snapshot,
            "StaticFile launch snapshot contents changed after FE restart"
        );
        let state_after = context
            .handle()
            .coordinator_management_get("/novarocks/v1/cluster", Duration::from_secs(2))?;
        ensure!(
            state_after.body.contains("\"source_mode\":\"static-file\"")
                && static_snapshot_digest(&state_after.body)? == digest_before,
            "StaticFile snapshot digest changed after FE disposal"
        );
        let mut connection = {
            context.remaining("reconnect after StaticFile disposal")?;
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?
        };
        connection
            .execute(format!("USE lnp8_static.{namespace}"))
            .context("reselect StaticFile catalog namespace")?;
        let rebuilt = static_file_rows(
            &connection
                .execute(format!(
                    "SELECT id, amount FROM {namespace}.orders ORDER BY id"
                ))
                .context("query StaticFile catalog after FE disposal")?,
        )?;
        ensure!(
            rebuilt == rows,
            "StaticFile rows changed after FE disposal: {rebuilt:?}"
        );
        context.action(format!(
            "FE {restarted_pid} rebuilt StaticFile snapshot {digest_before} after restart and read the original rows"
        ));
        Ok(())
    }
}

struct GracefulDrain;

#[derive(Default)]
struct ForcedDrain(super::work_termination::Gate);

struct BlueGreenSessionCutover;

impl Scenario for BlueGreenSessionCutover {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("coordinator.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PublishedRest)
            .with_heavy(CONNECTOR_FIXTURE)
            .with_environment(&BLUE_GREEN_INPUTS)
    }

    fn name(&self) -> &'static str {
        "coordinator-lifecycle/blue-green-session-cutover"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        let root = scenario_root.join("blue-catalogs");
        fs::create_dir(&root)?;
        rest_catalog_launch(&root, "lnp8_blue")
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let root = context.scenario_root().join("green-catalogs");
        fs::create_dir(&root)?;
        let mut green = context
            .launch_peer_cluster("green", rest_catalog_launch(&root, "lnp8_green")?)
            .context("launch green 1FE+3BE cluster")?;
        let result = run_blue_green_cutover(context, &mut green);
        let cleanup = TestClusterOwner::shutdown(&mut green).context("stop green cluster");
        match (result, cleanup) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) => Err(error),
            (Ok(()), Err(cleanup)) => Err(cleanup),
            (Err(error), Err(cleanup)) => {
                Err(error.context(format!("green cleanup also failed: {cleanup:#}")))
            }
        }
    }
}

impl Scenario for ForcedDrain {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("coordinator.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenarios::work_termination::listener_join(
            crate::scenario::ScenarioDeclaration::container(file!())
                .with_workers(REQUIRED_BACKENDS)
                .with_fixture(ScenarioFixture::None),
        )
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        self.0.plan(
            cluster_size,
            deadline,
            novarocks_cluster_harness::test_sessions::RoleSlot::Coordinator,
            novarocks_dev_controls::ROLE_LISTENER_JOIN,
        )
    }

    fn name(&self) -> &'static str {
        "coordinator-lifecycle/forced-drain"
    }

    fn launch_config(&self, _scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            config_overlay: {
                let mut overlay = CrossProcessConfigOverlay::default();
                for key in ["query.max-concurrent-queries", "query.max-queued-queries"] {
                    overlay.set(RoleTarget::Fe, RoleFile::Config, key, "1");
                }
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Sidecar,
                    "novarocks.server.coordinator-drain-timeout-ms",
                    "500",
                );
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Sidecar,
                    "novarocks.server.coordinator-cleanup-timeout-ms",
                    "2000",
                );
                overlay
            },
            ..Default::default()
        })
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let query = CoordinatorStatementActor::start(
            session,
            "SELECT sleep(10)",
            context.deadline(),
            "forced-drain",
        )?;
        let mut waiting = None;
        let phase = (|| -> Result<()> {
            wait_for_active_statement(context)?;
            waiting = Some(CoordinatorStatementActor::start(
                SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?,
                "SELECT 1",
                context.deadline(),
                "queued-at-drain",
            )?);
            loop {
                let timeout = context
                    .remaining("observe waiter before forced drain")?
                    .min(Duration::from_secs(1));
                let response = context
                    .handle()
                    .coordinator_management_get("/novarocks/v1/cluster", timeout)?;
                ensure!(
                    response.status == 200,
                    "queue observation returned HTTP {}",
                    response.status
                );
                let state: serde_json::Value = serde_json::from_str(&response.body)?;
                ensure!(state["schema_version"] == 8, "unknown cluster schema");
                let group = &state["workload"]["governance"];
                if group["admitted_queries"] == 1 && group["queued_queries"] == 1 {
                    break;
                }
                ensure!(
                    !query.terminal.load(Ordering::Acquire),
                    "holder exited before queueing"
                );
                thread::sleep(POLL_INTERVAL);
            }
            context.action("observed one granted and one queued statement before forced drain");
            context.detached_work("forced drain before signal")?;
            let signal = Instant::now();
            context
                .handle()
                .begin_fe_drain()
                .context("begin forced FE drain through SIGTERM")?;
            let outcome = query
                .result
                .recv_timeout(context.remaining("wait for forced-drain cancellation")?)
                .map_err(|error| anyhow::anyhow!("forced-drain query did not finish: {error}"))?;
            let failure = outcome.expect_err("forced drain must cancel the statement");
            require_drain_failure(
                failure,
                "COORDINATOR_DRAIN_DEADLINE_EXCEEDED",
                "forced drain",
            )?;
            let queued = waiting
                .as_ref()
                .expect("registered waiter")
                .result
                .recv_timeout(context.remaining("wait for queued statement cancellation")?)?
                .expect_err("queued statement cannot start during forced drain");
            require_drain_refusal(anyhow::Error::new(queued))?;
            context.action(
                "closing admission rejected the waiter and the drain deadline canceled the running statement",
            );
            self.0
                .wait_for_bounded_stop(
                    context,
                    None,
                    signal,
                    Duration::from_millis(500),
                    Duration::from_secs(2),
                )
                .context("wait for FE exit after forced drain")?;
            context.action("FE exited successfully within the configured forced-drain budget");
            Ok(())
        })();
        let phase = match waiting {
            Some(actor) => actor.finish_after(context, phase),
            None => phase,
        };
        query.finish_after(context, phase)
    }
}

impl Scenario for GracefulDrain {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("coordinator.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::None)
    }

    fn name(&self) -> &'static str {
        "coordinator-lifecycle/graceful-drain"
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "graceful drain requires 1FE+3BE"
        );
        context.action("verified 1FE+3BE topology");
        // This pre-drain client retains only its explicit HTTP session value.
        let mut idle_connection =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())
                .context("open pre-drain SQL session value")?;
        let session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let query = CoordinatorStatementActor::start(
            session,
            "SELECT sleep(10)",
            context.deadline(),
            "graceful-drain",
        )?;
        let phase = (|| -> Result<()> {
            wait_for_active_statement(context)?;
            context.action("observed the public SQL statement occupying a running slot");
            context
                .handle()
                .begin_fe_drain()
                .context("begin graceful FE drain through SIGTERM")?;
            wait_for_drain_observation(context)?;
            context.action(
                "observed ready=503, live=200, and Draining from the real FE management listener",
            );
            assert_new_statement_is_rejected_during_drain(&mut idle_connection)?;
            context.action(
                "proved a new statement on the draining FE receives the typed draining rejection",
            );
            let result = query
                .result
                .recv_timeout(context.remaining("wait for pre-drain statement")?)
                .map_err(|error| {
                    anyhow::anyhow!("pre-drain statement did not finish: {error}")
                })??;
            require_completed_sleep(&result, "graceful-drain query")?;
            context.action("pre-drain statement completed normally after drain began");
            let deadline = context.deadline();
            context
                .handle()
                .wait_fe_exit_until(deadline)
                .context("wait for FE exit after graceful drain")?;
            context.action("FE exited successfully only after its admitted work completed");
            Ok(())
        })();
        query.finish_after(context, phase)
    }
}

fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    let count = context.handle().be_count();
    ensure!(
        count == REQUIRED_BACKENDS,
        "{} requires 1FE+3BE, received 1FE+{count}BE",
        context.name()
    );
    context.action("verified 1FE+3BE topology");
    Ok(())
}

fn static_snapshot_digest(state: &str) -> Result<String> {
    let marker = "\"digest\":\"";
    let start = state
        .find(marker)
        .map(|offset| offset + marker.len())
        .context("StaticFile management state omitted catalog snapshot digest")?;
    let end = state[start..]
        .find('"')
        .map(|offset| start + offset)
        .context("StaticFile management state has an unterminated catalog digest")?;
    Ok(state[start..end].to_string())
}

/// Catalog materialization begins asynchronously after the topology barrier.
/// The scenario proves its settled partial state, not the transient state in
/// which every desired catalog has been admitted but none has finished loading.
fn wait_for_active_statement(context: &mut ScenarioContext) -> Result<()> {
    loop {
        let timeout = context
            .remaining("observe admitted statement")?
            .min(Duration::from_secs(1));
        let response = context
            .handle()
            .coordinator_management_get("/novarocks/v1/cluster", timeout)?;
        ensure!(
            response.status == 200,
            "admission observation returned HTTP {}",
            response.status
        );
        let state: serde_json::Value = serde_json::from_str(&response.body)?;
        ensure!(state["schema_version"] == 8, "unknown cluster schema");
        // POST registers an active statement before it requests a place.
        // Start draining only after this client's admission has succeeded.
        let workload = &state["workload"];
        if workload["active"]["statement"] == 1 && workload["governance"]["admitted_queries"] == 1 {
            return Ok(());
        }
        if context.remaining("observe admitted statement")?.is_zero() {
            bail!("timed out observing active statement: {response:?}");
        }
        thread::sleep(POLL_INTERVAL);
    }
}

pub(super) fn wait_for_drain_observation(context: &mut ScenarioContext) -> Result<()> {
    loop {
        let timeout = context
            .remaining("observe FE drain")?
            .min(Duration::from_secs(1));
        let ready = context.handle().coordinator_local_get("/readyz", timeout)?;
        let live = context.handle().coordinator_local_get("/livez", timeout)?;
        let state = context
            .handle()
            .coordinator_local_get("/novarocks/v1/cluster", timeout)?;
        ensure!(
            state.status == 200,
            "cluster observation failed during drain"
        );
        let cluster: serde_json::Value = serde_json::from_str(&state.body)?;
        ensure!(cluster["schema_version"] == 8, "unsupported cluster schema");
        if ready.status == 503 && live.status == 200 && cluster["serving_state"] == "draining" {
            return Ok(());
        }
        thread::sleep(POLL_INTERVAL);
    }
}

pub(super) fn assert_new_statement_is_rejected_during_drain(
    connection: &mut SqlSession,
) -> Result<()> {
    let failure = connection
        .execute("SELECT 1")
        .context("execute statement from pre-drain SQL session")
        .expect_err("post-drain SQL must be rejected");
    require_drain_refusal(failure)
}

fn require_drain_refusal(failure: anyhow::Error) -> Result<()> {
    let actual = failure
        .chain()
        .find_map(|cause| cause.downcast_ref::<StatementFailure>())
        .context("drain refusal lost its original SQL failure")?;
    let StatementFailure::Trino(server) = actual else {
        return Err(failure);
    };
    if server.error_code != 65545
        || server.error_name != "SERVER_SHUTTING_DOWN"
        || server.error_type != "INTERNAL_ERROR"
        || !(server.message.contains("COORDINATOR_DRAINING")
            || server.message.contains("coordinator is draining"))
    {
        return Err(failure.context("post-drain SQL returned an unexpected error"));
    }
    Ok(())
}

fn role_catalog_launch(
    root: &Path,
    fe_catalogs: &[RoleCatalogFixture],
    be_catalogs: &[RoleCatalogFixture],
) -> Result<ScenarioLaunchConfig> {
    let fe = PreparedRoleCatalogDirectory::prepare(&root.join("role-catalog-fe"), fe_catalogs)?;
    let be = PreparedRoleCatalogDirectory::prepare(&root.join("role-catalog-be"), be_catalogs)?;
    let mut launch = ScenarioLaunchConfig::default();
    fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
    be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::AllBe);
    Ok(launch)
}

fn rest_fixture_input(input: ScenarioEnv) -> Result<String> {
    input
        .read()?
        .into_string()
        .map_err(|_| anyhow::anyhow!("blue/green REST fixture {} must be UTF-8", input.input.name))
}

fn rest_catalog_launch(root: &Path, name: &str) -> Result<ScenarioLaunchConfig> {
    let catalogs = [RoleCatalogFixture {
        name: name.into(),
        properties: [
            ("connector.name".into(), "iceberg".into()),
            ("iceberg.catalog.type".into(), "rest".into()),
            (
                "iceberg.rest-catalog.uri".into(),
                rest_fixture_input(REST_URI)?,
            ),
            (
                "iceberg.rest-catalog.warehouse".into(),
                rest_fixture_input(REST_WAREHOUSE)?,
            ),
            ("fs.s3.enabled".into(), "true".into()),
            ("s3.endpoint".into(), rest_fixture_input(S3_ENDPOINT)?),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.path-style-access".into(), "true".into()),
            (
                "s3.aws-access-key".into(),
                format!("${{ENV:{}}}", S3_ACCESS_KEY.input.name),
            ),
            (
                "s3.aws-secret-key".into(),
                format!("${{ENV:{}}}", S3_SECRET_KEY.input.name),
            ),
        ]
        .into(),
        extension: None,
        trino_compatible: true,
    }];
    let mut launch = role_catalog_launch(root, &catalogs, &catalogs)?;
    for input in [S3_ACCESS_KEY, S3_SECRET_KEY] {
        let value = rest_fixture_input(input)?;
        let key = input.input.name;
        launch
            .child_environment
            .fe
            .insert(key.into(), value.clone());
        launch.child_environment.be.insert(key.into(), value);
    }
    Ok(launch)
}

fn run_blue_green_cutover(
    context: &mut ScenarioContext,
    green: &mut novarocks_cluster_harness::CrossProcessCluster,
) -> Result<()> {
    ensure!(
        green.be_count() == REQUIRED_BACKENDS,
        "green cutover requires 1FE+3BE, received 1FE+{}BE",
        green.be_count()
    );
    let green_ready = green.coordinator_management_get("/readyz", Duration::from_secs(5))?;
    ensure!(
        green_ready.status == 200,
        "green coordinator did not become ready: {green_ready:?}"
    );
    context.action("launched an independent green 1FE+3BE cluster against the shared REST catalog");
    context.remaining("connect blue pre-cutover session")?;
    let mut blue_idle =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let namespace = format!("lnp8ns_{}", context.trino_port());
    blue_idle
        .execute(format!("CREATE SCHEMA lnp8_blue.{namespace}"))
        .context("create shared blue-green namespace")?;
    let result = (|| -> Result<()> {
        blue_idle
            .execute(format!("USE lnp8_blue.{namespace}"))
            .context("select blue StaticFile catalog")?;
        let session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let blue_query = CoordinatorStatementActor::start(
            session,
            "SELECT sleep(2)",
            context.deadline(),
            "blue-cutover",
        )?;
        let phase = (|| -> Result<()> {
            wait_for_active_statement(context)?;
            context.action("admitted one blue query before removing the blue route");
            context
                .handle()
                .begin_fe_drain()
                .context("SIGTERM blue coordinator after green readiness")?;
            wait_for_drain_observation(context)?;
            assert_new_statement_is_rejected_during_drain(&mut blue_idle)?;
            context.action("blue accepted no new statement after route cutover and returned typed SERVER_SHUTTING_DOWN");
            context.remaining("connect green post-cutover session")?;
            let mut green_connection = SqlSession::new(
                green.sql_user(),
                green.runtime().fe_trino_port,
                context.deadline(),
            )?;
            green_connection
                .execute(format!("USE lnp8_green.{namespace}"))
                .context("select green StaticFile catalog")?;
            let green_rows: Vec<(i64,)> = sql::integer_column(
                &green_connection
                    .execute("SELECT 1")
                    .context("run a new query through green")?,
            )?
            .into_iter()
            .map(|value| (value,))
            .collect();
            ensure!(green_rows == vec![(1,)]);
            context.action("green accepted a new query after blue route withdrawal");
            let result = blue_query
                .result
                .recv_timeout(context.remaining("wait for pre-cutover blue query")?)
                .map_err(|error| {
                    anyhow::anyhow!("blue pre-cutover query did not finish: {error}")
                })??;
            require_completed_sleep(&result, "blue pre-cutover query")?;
            let deadline = context.deadline();
            context
                .handle()
                .wait_fe_exit_until(deadline)
                .context("wait for drained blue coordinator exit")?;
            context.action(
                "blue pre-cutover attempt terminated on blue; no query attempt was migrated to green",
            );
            Ok(())
        })();
        blue_query.finish_after(context, phase)
    })();
    // The original statement actor has finished before namespace cleanup.
    // Green remains owned and running until the outer scenario's shutdown.
    let cleanup = (|| -> Result<()> {
        let mut connection = SqlSession::new(
            green.sql_user(),
            green.runtime().fe_trino_port,
            context.deadline(),
        )?;
        connection
            .execute(format!("DROP SCHEMA lnp8_green.{namespace}"))
            .context("drop shared blue-green namespace")?;
        Ok(())
    })();
    finish_namespace_cleanup(result, cleanup)
}

fn finish_namespace_cleanup(primary: Result<()>, cleanup: Result<()>) -> Result<()> {
    coordinator_cleanup(primary, cleanup)
}

fn static_file_rows(result: &StatementResult) -> Result<Vec<(i32, i32)>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 2,
        "StaticFile requires two declared INT columns"
    );
    ensure!(
        result
            .columns
            .iter()
            .all(|column| column.type_signature.raw_type == "integer"
                && column.type_signature.arguments.is_empty()),
        "StaticFile result lost its declared INT types"
    );
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(id), TrinoValue::Integer(amount)] => {
                Ok((i32::try_from(*id)?, i32::try_from(*amount)?))
            }
            row => bail!("StaticFile requires two non-null INT cells: {row:?}"),
        })
        .collect()
}
fn require_completed_sleep(result: &StatementResult, subject: &str) -> Result<()> {
    ensure!(
        result.is_result_set()
            && result.columns.len() == 1
            && result.columns[0].type_name == "boolean"
            && result.columns[0].type_signature.raw_type == "boolean"
            && result.columns[0].type_signature.arguments.is_empty()
            && result.rows == vec![vec![TrinoValue::Boolean(true)]],
        "{subject} did not return one completed BOOLEAN SLEEP row: {result:?}"
    );
    Ok(())
}

fn require_drain_failure(failure: StatementFailure, detail: &str, subject: &str) -> Result<()> {
    let accepted = matches!(&failure, StatementFailure::Trino(server)
        if server.error_code == 131075 && server.error_name == "EXCEEDED_TIME_LIMIT"
        && server.error_type == "INSUFFICIENT_RESOURCES" && server.message.contains(detail));
    if !accepted {
        return Err(anyhow::Error::new(failure)
            .context(format!("{subject} did not preserve its typed drain reason")));
    }
    Ok(())
}
fn coordinator_cleanup<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => Err(CoordinatorActorCleanup { primary, cleanup }.into()),
    }
}
/// Owns one actual submitted statement and its original physical reader.
struct CoordinatorStatementActor {
    result: mpsc::Receiver<std::result::Result<StatementResult, StatementFailure>>,
    worker: Option<thread::JoinHandle<Result<()>>>,
    cancel: novarocks_test_trino_client::CancelHandle,
    deadline: Instant,
    terminal: Arc<AtomicBool>,
}
impl CoordinatorStatementActor {
    fn start(mut session: SqlSession, sql: &str, deadline: Instant, name: &str) -> Result<Self> {
        let pending = session.submit(sql)?;
        let cancel = pending.cancel_handle();
        let terminal = Arc::new(AtomicBool::new(false));
        let saved = terminal.clone();
        let (sender, result) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name(format!("coordinator-{name}-sql"))
            .spawn(move || {
                let response = session.run_pending(pending);
                saved.store(
                    matches!(&response, Ok(_) | Err(StatementFailure::Trino(_))),
                    Ordering::Release,
                );
                match sender.send(response) {
                    Ok(()) => Ok(()),
                    Err(mpsc::SendError(Err(primary))) => Err(anyhow::Error::new(primary)
                        .context("original coordinator SQL result receiver closed")),
                    Err(mpsc::SendError(Ok(_))) => {
                        bail!("original coordinator SQL result receiver closed")
                    }
                }
            });
        match worker {
            Ok(worker) => Ok(Self {
                result,
                worker: Some(worker),
                cancel,
                deadline,
                terminal,
            }),
            Err(primary) => coordinator_cleanup(
                Err(primary.into()),
                cancel.delete(deadline).map_err(Into::into),
            ),
        }
    }
    fn finish_after<T>(mut self, context: &mut ScenarioContext, primary: Result<T>) -> Result<T> {
        let attempted = primary.is_err() && !self.terminal.load(Ordering::Acquire);
        let mut cleanup = if attempted {
            self.cancel
                .delete(self.deadline)
                .map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        if cleanup.is_err() {
            cleanup = coordinator_cleanup(cleanup, context.shutdown());
        }
        if let Some(worker) = self.worker.take() {
            cleanup = coordinator_cleanup(
                cleanup,
                worker
                    .join()
                    .map_err(|payload| {
                        anyhow::Error::new(CoordinatorActorPanic(Mutex::new(payload)))
                    })
                    .and_then(|result| result),
            );
        }
        if !attempted && !self.terminal.load(Ordering::Acquire) {
            let cancelled = self
                .cancel
                .delete(self.deadline)
                .map_err(anyhow::Error::from);
            let shutdown = if cancelled.is_err() {
                context.shutdown()
            } else {
                Ok(())
            };
            cleanup = coordinator_cleanup(cleanup, coordinator_cleanup(cancelled, shutdown));
        }
        if let Ok(Err(error)) = self.result.try_recv() {
            cleanup = coordinator_cleanup(cleanup, Err(error.into()));
        }
        coordinator_cleanup(primary, cleanup)
    }
}
impl Drop for CoordinatorStatementActor {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let cancelled = if !self.terminal.load(Ordering::Acquire) {
                self.cancel
                    .delete(self.deadline)
                    .map_err(anyhow::Error::from)
            } else {
                Ok(())
            };
            let joined = worker
                .join()
                .map_err(|payload| anyhow::Error::new(CoordinatorActorPanic(Mutex::new(payload))))
                .and_then(|result| result);
            let pending = match self.result.try_recv() {
                Ok(Err(primary)) => Err(anyhow::Error::new(primary)
                    .context("original SQL result failed during actor Drop")),
                _ => Ok(()),
            };
            if let Err(error) = coordinator_cleanup(coordinator_cleanup(cancelled, joined), pending)
            {
                eprintln!("Original coordinator SQL actor cleanup failed: {error:#}");
            }
        }
    }
}

struct CoordinatorActorCleanup {
    primary: anyhow::Error,
    cleanup: anyhow::Error,
}
impl std::fmt::Debug for CoordinatorActorCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Display for CoordinatorActorCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "original SQL operation failed: {:#}; actual actor cleanup failed: {:#}",
            self.primary, self.cleanup
        )
    }
}
impl std::error::Error for CoordinatorActorCleanup {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}
struct CoordinatorActorPanic(Mutex<Box<dyn std::any::Any + Send>>);
impl std::fmt::Debug for CoordinatorActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Display for CoordinatorActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("original SQL actor panicked; payload retained")
    }
}
impl std::error::Error for CoordinatorActorPanic {}
