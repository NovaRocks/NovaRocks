use super::connector::connector_control_plan::{self, Owner, READER, Spec};
use super::connector::{
    appended_since, backend_log_snapshots, local_rest_catalog_sql,
    observed_reader_catalog_versions, wait_for_backend_logs,
};
use super::declarations::DOCKER_ENVIRONMENT;
use super::mv_recovery::control_plan::with_cleanup;
use super::mv_uea7::{assert_rows, install_role_local_catalogs, mv_public_error};
use super::mv_uea7_documents::{current_mv_storage_name, load_metadata};
use crate::actors::sql::{self, StatementResult, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioFeatures, ScenarioHeavyReason, ScenarioLaunchConfig,
};
use crate::scenario::{ScenarioFixture, ScenarioObservation};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture;
use novarocks_cluster_harness::preconfigured_catalog::RoleCatalogFixture;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

const REQUIRED_BACKENDS: usize = 3;
const RESTART_CATALOG: &str = "tst3_attachment";
const ATTACHMENT_READ: &str = "SELECT id, amount FROM tst3_attachment.ns.orders ORDER BY id";
const W6_CATALOG: &str = "system_w6_mv_catalog";

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::<CatalogAttachmentRestart>::default(),
        Box::<CatalogDropWithMvReference>::default(),
    ]
}

#[derive(Default)]
struct CatalogAttachmentRestart {
    controls: Owner,
}

impl Scenario for CatalogAttachmentRestart {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.lifecycle")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader replay after coordinator restart",
            ))
    }

    fn name(&self) -> &'static str {
        "catalog-state/dev-memory-restart"
    }

    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(development_catalog_launch())
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let reads = vec![
            Spec::observed(ATTACHMENT_READ.into(), &[READER]),
            Spec::observed(ATTACHMENT_READ.into(), &[READER]),
            Spec::observed(ATTACHMENT_READ.into(), &[READER]).after_fe_restart(),
        ];
        self.controls
            .freeze(reads, true, &[], cluster_size, deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        context.remaining("connect catalog attachment client")?;
        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = super::connector::create_warehouse(context, "catalog-attachment")?;
        require_failed_attachment_absent(context, &mut connection, &warehouse)?;
        super::connector::create_catalog(&mut connection, RESTART_CATALOG, &warehouse)
            .context("create development catalog")?;
        connection
            .execute("CREATE SCHEMA tst3_attachment.ns")
            .context("create catalog attachment namespace")?;
        connection
            .execute("CREATE TABLE tst3_attachment.ns.orders (id INT, amount INT)")
            .context("create catalog attachment table")?;
        connection
            .execute("INSERT INTO tst3_attachment.ns.orders VALUES (1, 10), (2, 20), (3, 30)")
            .context("write catalog attachment rows")?;
        let before = attachment_rows(
            &connector_control_plan::query(
                context,
                &self.controls.take(0)?,
                &mut connection,
                ATTACHMENT_READ,
            )
            .context("query catalog attachment before FE restart")?,
        )?;
        ensure!(
            before == vec![(1, 10), (2, 20), (3, 30)],
            "unexpected attachment rows: {before:?}"
        );
        let logs =
            wait_for_backend_logs(context, "observe the first attachment on a BE", |logs| {
                !observed_reader_catalog_versions(logs, RESTART_CATALOG).is_empty()
            })?;
        let before_versions = observed_reader_catalog_versions(&logs, RESTART_CATALOG);
        ensure!(
            before_versions.len() == 1,
            "one created catalog exposed multiple versions"
        );
        context.action("created attachment and verified a distributed public-SQL read");

        check_existing_and_builtin_catalogs(&mut connection)?;
        let baseline = backend_log_snapshots(context)?;
        let unchanged = attachment_rows(
            &connector_control_plan::query(
                context,
                &self.controls.take(1)?,
                &mut connection,
                ATTACHMENT_READ,
            )
            .context("read the original attachment after conditional and rejected catalog DDL")?,
        )?;
        ensure!(
            unchanged == before,
            "catalog DDL changed the attachment rows: {unchanged:?}"
        );
        let versions_since_baseline = |logs: &[String]| -> Result<_> {
            let appended = appended_since(logs, &baseline, "the second attachment read")?
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            Ok(observed_reader_catalog_versions(&appended, RESTART_CATALOG))
        };
        let logs = wait_for_backend_logs(
            context,
            "observe the second attachment read on a BE",
            |logs| {
                match versions_since_baseline(logs) {
                    Ok(versions) => !versions.is_empty(),
                    Err(_) => true, // Report a replaced or truncated stream immediately below.
                }
            },
        )?;
        let unchanged_versions = versions_since_baseline(&logs)?;
        ensure!(
            unchanged_versions == before_versions,
            "catalog DDL changed the reader version from {before_versions:?} to {unchanged_versions:?}"
        );
        context.action("verified conditional DDL, property and connector name errors, and built-in catalog rules preserved the original rows and reader version");

        // No catalog references in the body can mask loss of the process-local view.
        connection
            .execute("CREATE VIEW local_probe AS SELECT 1 AS x")
            .context("create a local view")?;
        let local = sql::integer_column(
            &connection
                .execute("SELECT * FROM local_probe")
                .context("read through the local view before restart")?,
        )?;
        ensure!(
            local == vec![1],
            "unexpected local view rows before restart: {local:?}"
        );

        drop(connection);
        let deadline = context.deadline();
        context
            .handle()
            .restart_fe_until(deadline)
            .context("restart FE after defining a local view")?;
        require_catalog_absent(context, "tst3_attachment")?;
        context.action("verified the process-local catalog disappeared after ordinary FE restart");
        context.remaining("reconnect after catalog attachment restart")?;
        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        super::connector::create_catalog(&mut connection, "tst3_attachment", &warehouse)
            .context("recreate development catalog with the same definition")?;
        let local_after = connection.execute("SELECT * FROM local_probe");
        let local_error = match local_after {
            Ok(rows) => anyhow::bail!(
                "a local view outlived the coordinator incarnation that defined it: {rows:?}"
            ),
            Err(sql::StatementFailure::Trino(error)) => error,
            Err(error) => return Err(error.into()),
        };
        ensure!(
            local_error.error_name == "TABLE_NOT_FOUND"
                && local_error.error_code == 46
                && local_error.message.contains("local_probe"),
            "expected a missing local view after restart, got: {local_error:?}"
        );
        context.action("verified the local view did not outlive its coordinator");

        let restored = attachment_rows(
            &connector_control_plan::query(
                context,
                &self.controls.take(2)?,
                &mut connection,
                ATTACHMENT_READ,
            )
            .context("query the same lake through the recreated catalog")?,
        )?;
        ensure!(
            restored == before,
            "attachment rows changed after FE restart: {restored:?}"
        );
        let logs = wait_for_backend_logs(
            context,
            "observe the recreated attachment on a BE",
            |logs| {
                let observed = observed_reader_catalog_versions(logs, RESTART_CATALOG);
                observed.difference(&before_versions).next().is_some()
            },
        )?;
        let observed = observed_reader_catalog_versions(&logs, RESTART_CATALOG);
        let new_versions = observed.difference(&before_versions).collect::<Vec<_>>();
        ensure!(
            new_versions.len() == 1,
            "one recreated catalog exposed multiple new versions"
        );
        std::fs::write(
            context
                .scenario_root()
                .join("recreated-development-catalog.json"),
            serde_json::to_vec_pretty(&json!({
                "catalog": RESTART_CATALOG,
                "before_versions": before_versions,
                "after_ddl_versions": unchanged_versions,
                "new_versions": new_versions,
                "rows": restored,
            }))?,
        )?;
        context.action("verified the recreated catalog uses a new reader version and reads the original lake rows");
        connection
            .execute("DROP CATALOG tst3_attachment")
            .context("drop the recreated development catalog")?;
        require_empty_catalog_ddl(&mut connection, "DROP CATALOG IF EXISTS tst3_attachment")?;
        let long_name = "a".repeat(600);
        for name in [RESTART_CATALOG, long_name.as_str()] {
            let statement = format!("DROP CATALOG {name}");
            let message = catalog_user_error(&mut connection, &statement, 44, "CATALOG_NOT_FOUND")?;
            ensure!(
                message == format!("Catalog '{name}' not found"),
                "unexpected missing catalog diagnostic for {statement}: {message:?}"
            );
        }
        context.action("verified conditional DROP and complete missing catalog diagnostics including a 600-character name");
        drop(connection);
        require_catalog_absent(context, "tst3_attachment")?;
        Ok(())
    }
}

fn catalog_user_error(
    connection: &mut sql::SqlSession,
    statement: &str,
    code: i64,
    name: &str,
) -> Result<String> {
    let failure = connection
        .execute(statement)
        .err()
        .with_context(|| format!("unexpected catalog DDL success for {statement}"))?;
    let error = sql::expect_error(&failure, code, name)
        .with_context(|| format!("check catalog DDL failure for {statement}"))?;
    ensure!(
        error.error_type == "USER_ERROR",
        "expected USER_ERROR for {statement}, got {error:?}"
    );
    Ok(error.message.clone())
}

fn require_empty_catalog_ddl(connection: &mut sql::SqlSession, statement: &str) -> Result<()> {
    let result = connection
        .execute(statement)
        .with_context(|| format!("execute conditional catalog DDL {statement}"))?;
    ensure!(
        result.is_completion() && result.rows.is_empty(),
        "expected an empty command completion for {statement}, got {result:?}"
    );
    Ok(())
}

fn require_failed_attachment_absent(
    context: &mut ScenarioContext,
    connection: &mut sql::SqlSession,
    warehouse: &LocalWarehouseRestFixture,
) -> Result<()> {
    // A positive integer passes definition validation. Iceberg rejects it
    // when it constructs the catalog's Parquet read configuration.
    let create = local_rest_catalog_sql(RESTART_CATALOG, warehouse);
    let properties = create
        .strip_suffix(')')
        .context("expected a catalog property list")?;
    let invalid = format!(r#"{properties}, "parquet.max-read-block-row-count" = '1')"#);
    let message = catalog_user_error(connection, &invalid, 0, "GENERIC_USER_ERROR")?;
    ensure!(
        message.contains("must be between 128 and 65536"),
        "unexpected Iceberg reader configuration error: {message:?}"
    );
    let catalogs = connection.execute("SHOW CATALOGS")?;
    ensure!(
        catalogs.is_result_set() && catalogs.columns.len() == 1 && !catalogs.rows.is_empty(),
        "expected a nonempty catalog listing, got {catalogs:?}"
    );
    for row in &catalogs.rows {
        let [TrinoValue::Text(name)] = row.as_slice() else {
            anyhow::bail!("unexpected SHOW CATALOGS row: {row:?}");
        };
        ensure!(
            name != RESTART_CATALOG,
            "failed CREATE left {RESTART_CATALOG} in SHOW CATALOGS"
        );
    }
    require_catalog_absent(context, RESTART_CATALOG)?;
    context.action("verified a rejected Iceberg configuration left no published catalog before same-name recreation");
    Ok(())
}

fn check_existing_and_builtin_catalogs(connection: &mut sql::SqlSession) -> Result<()> {
    for statement in [
        "CREATE CATALOG IF NOT EXISTS tst3_attachment USING iceberg",
        "CREATE CATALOG IF NOT EXISTS tst3_attachment USING missing_plugin",
        "CREATE CATALOG IF NOT EXISTS system USING missing_plugin",
        "CREATE CATALOG IF NOT EXISTS system USING iceberg",
    ] {
        require_empty_catalog_ddl(connection, statement)?;
    }
    for (statement, code, name, expected) in [
        (
            "CREATE CATALOG tst3_attachment USING iceberg",
            12,
            "ALREADY_EXISTS",
            Some("Catalog 'tst3_attachment' already exists"),
        ),
        (
            "CREATE CATALOG IF NOT EXISTS tst3_attachment USING iceberg WITH (warehouse = DEFAULT)",
            124,
            "INVALID_CATALOG_PROPERTY",
            None,
        ),
        (
            "CREATE CATALOG IF NOT EXISTS system USING _bad",
            0,
            "GENERIC_USER_ERROR",
            None,
        ),
        (
            "CREATE CATALOG IF NOT EXISTS system USING _bad WITH (warehouse = DEFAULT)",
            124,
            "INVALID_CATALOG_PROPERTY",
            None,
        ),
        (
            "CREATE CATALOG system USING iceberg",
            12,
            "ALREADY_EXISTS",
            Some("Catalog 'system' already exists"),
        ),
        (
            "DROP CATALOG system",
            13,
            "NOT_SUPPORTED",
            Some("Dropping system catalog is not allowed"),
        ),
        (
            "DROP CATALOG IF EXISTS system",
            13,
            "NOT_SUPPORTED",
            Some("Dropping system catalog is not allowed"),
        ),
        (
            "CREATE CATALOG default_catalog USING iceberg",
            12,
            "ALREADY_EXISTS",
            Some("Catalog 'default_catalog' already exists"),
        ),
        (
            "DROP CATALOG IF EXISTS default_catalog",
            13,
            "NOT_SUPPORTED",
            Some("Dropping default_catalog catalog is not allowed"),
        ),
    ] {
        let message = catalog_user_error(connection, statement, code, name)?;
        if let Some(expected) = expected {
            ensure!(
                message == expected,
                "expected {expected:?} for {statement}, got {message:?}"
            );
        }
    }
    Ok(())
}

fn development_catalog_launch() -> ScenarioLaunchConfig {
    ScenarioLaunchConfig {
        config_overlay: {
            let mut overlay = novarocks_cluster_harness::CrossProcessConfigOverlay::default();
            overlay.set(
                RoleTarget::Fe,
                RoleFile::Config,
                "catalog.management",
                "dynamic",
            );
            overlay.set(RoleTarget::Fe, RoleFile::Config, "catalog.store", "memory");
            overlay.set(
                RoleTarget::AllBe,
                RoleFile::Config,
                "catalog.management",
                "dynamic",
            );
            overlay
        },
        ..Default::default()
    }
}

#[derive(Default)]
struct CatalogDropWithMvReference {
    fixture: Mutex<Option<LocalWarehouseRestFixture>>,
}

impl Scenario for CatalogDropWithMvReference {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.lifecycle")
    }

    fn name(&self) -> &'static str {
        "catalog-state/drop-with-mv-reference"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalMvRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(ScenarioHeavyReason {
                reason: "fixture",
                detail: "requires private local-warehouse rest-mv and two 1FE+3BE deployments",
            })
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let fixture = LocalWarehouseRestFixture::start_mv(root, deadline)?;
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("W6 fixture lock poisoned"))?;
        ensure!(slot.is_none(), "W6 fixture was initialized twice");
        *slot = Some(fixture);
        Ok(development_catalog_launch())
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (create_catalog, rest_uri, warehouse) = {
            let slot = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("W6 fixture lock poisoned"))?;
            let fixture = slot
                .as_ref()
                .context("W6 fixture is missing after launch")?;
            let rest_uri = fixture.uri().to_owned();
            let warehouse = fixture.warehouse_uri().to_owned();
            let quoted_warehouse = warehouse.replace('\'', "''");
            (
                format!(
                    "CREATE CATALOG {W6_CATALOG} USING iceberg WITH (\"iceberg.catalog.type\"='rest', \"iceberg.rest-catalog.uri\"='{rest_uri}', \"iceberg.rest-catalog.warehouse\"='{quoted_warehouse}')"
                ),
                rest_uri,
                warehouse,
            )
        };
        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        connection
            .execute(&create_catalog)
            .context("attach the private W6 catalog")?;
        connection.execute(format!("CREATE SCHEMA {W6_CATALOG}.ns"))?;
        connection.execute(format!("USE {W6_CATALOG}.ns"))?;
        connection.execute(
            "CREATE TABLE base_orders (order_id INT, amount BIGINT) WITH (format_version = 3)",
        )?;
        sql::expect_update_count(
            &connection.execute("INSERT INTO base_orders VALUES ROW(1, 10), ROW(2, 20)")?,
            2,
        )?;
        let (storage, before) = seed_w6_materialized_view(context, &rest_uri, &warehouse)?;
        connection.execute("REFRESH MATERIALIZED VIEW target_mv")?;
        let published = load_metadata(context, &rest_uri, "ns", &storage)?;
        ensure!(
            published["table-uuid"] == before["table-uuid"]
                && published["current-snapshot-id"]
                    .as_i64()
                    .is_some_and(|id| id > 0),
            "dynamic refresh did not publish the original private storage table"
        );

        let retained_rows = [(1, 10), (2, 20)];
        const READ_MV: &str = "SELECT order_id, amount FROM target_mv ORDER BY order_id";
        assert_rows(
            context,
            &mut connection,
            READ_MV,
            &retained_rows,
            "read the two published MV rows before dropping the catalog",
        )?;
        let lake_before_drop = w6_lake_state(context, &rest_uri, &storage)?;
        let drop_catalog = format!("DROP CATALOG {W6_CATALOG}");
        connection
            .execute(&drop_catalog)
            .context("drop the development catalog while its MV is still published")?;
        drop(connection);
        require_catalog_absent(context, W6_CATALOG)?;
        let lake_after_drop = w6_lake_state(context, &rest_uri, &storage)?;
        ensure!(
            lake_after_drop == lake_before_drop,
            "DROP CATALOG changed the published MV or its source: before={lake_before_drop}; after={lake_after_drop}"
        );

        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        connection
            .execute(&create_catalog)
            .context("reattach the same private REST catalog for readback and cleanup")?;
        connection.execute(format!("USE {W6_CATALOG}.ns"))?;
        assert_rows(
            context,
            &mut connection,
            READ_MV,
            &retained_rows,
            "read the original published MV rows through the reattached catalog",
        )?;
        assert_rows(
            context,
            &mut connection,
            "SELECT order_id, amount FROM base_orders ORDER BY order_id",
            &retained_rows,
            "read the original base rows through the reattached catalog",
        )?;

        connection.execute("DROP MATERIALIZED VIEW target_mv")?;
        let missing_view = current_mv_storage_name(context, &rest_uri, "ns", "target_mv")
            .err()
            .context("dropped W6 View is still present")?;
        let missing_table = load_metadata(context, &rest_uri, "ns", &storage)
            .err()
            .context("dropped W6 storage table is still present")?;
        for error in [missing_view, missing_table] {
            ensure!(
                error
                    .downcast_ref::<reqwest::Error>()
                    .and_then(reqwest::Error::status)
                    == Some(reqwest::StatusCode::NOT_FOUND),
                "W6 could not prove exact REST absence: {error:#}"
            );
        }
        connection.execute("DROP TABLE base_orders")?;
        connection.execute(format!("DROP SCHEMA {W6_CATALOG}.ns"))?;
        connection
            .execute(&drop_catalog)
            .context("drop the reattached catalog after cleaning its test objects")?;
        drop(connection);
        require_catalog_absent(context, W6_CATALOG)?;

        let namespaces: Value = w6_rest_client(context)?
            .get(format!("{}/v1/namespaces", rest_uri.trim_end_matches('/')))
            .send()?
            .error_for_status()?
            .json()?;
        let namespaces = namespaces["namespaces"]
            .as_array()
            .context("private REST reply lacked namespaces")?;
        ensure!(
            !namespaces
                .iter()
                .any(|namespace| *namespace == json!(["ns"])),
            "private REST connector still serves the removed W6 namespace: {namespaces:?}"
        );
        context
            .action("confirmed the cleaned private REST connector still serves namespace listing");
        std::fs::write(
            context.scenario_root().join("w6-drop-reference.json"),
            serde_json::to_vec_pretty(&json!({
                "catalog": W6_CATALOG,
                "lake_before_drop": lake_before_drop,
                "lake_after_drop": lake_after_drop,
                "first_drop": "succeeded with the original MV reference",
                "fresh_session": "CATALOG_NOT_FOUND",
                "retained_rows": retained_rows,
                "cleanup": {"view_and_storage_absence_status": 404, "reattached_catalog_drop": "succeeded"},
                "connector_namespaces": namespaces,
            }))?,
        )?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("W6 fixture lock poisoned"))?
            .take();
        if let Some(mut fixture) = fixture {
            fixture.shutdown()?;
        }
        Ok(())
    }
}

fn w6_rest_client(context: &ScenarioContext) -> Result<reqwest::blocking::Client> {
    Ok(reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(
            context
                .remaining("observe the private catalog connector")?
                .min(Duration::from_secs(30)),
        )
        .build()?)
}

fn w6_lake_state(context: &ScenarioContext, rest: &str, storage: &str) -> Result<Value> {
    let view_reply: Value = w6_rest_client(context)?
        .get(format!(
            "{}/v1/namespaces/ns/views/target_mv",
            rest.trim_end_matches('/')
        ))
        .send()?
        .error_for_status()?
        .json()?;
    let view = view_reply
        .get("metadata")
        .context("REST V has no metadata")?;
    ensure!(
        view["view-uuid"].is_string()
            && view["current-version-id"].is_i64()
            && current_mv_storage_name(context, rest, "ns", "target_mv")? == storage,
        "the registered V no longer identifies the original private S: {view}"
    );
    let result = load_metadata(context, rest, "ns", storage)?;
    let source = load_metadata(context, rest, "ns", "base_orders")?;
    for table in [&result, &source] {
        let snapshot_id = table["current-snapshot-id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("table has no current Iceberg snapshot")?;
        ensure!(
            table["table-uuid"].is_string()
                && table["snapshots"].as_array().is_some_and(|snapshots| {
                    snapshots.iter().any(|snapshot| {
                        snapshot["snapshot-id"].as_i64() == Some(snapshot_id)
                            && snapshot["manifest-list"].is_string()
                    })
                }),
            "the table has no registered identity and live snapshot: {table}"
        );
    }
    Ok(json!({
        "view": {"uuid": view["view-uuid"], "version": view["current-version-id"]},
        "storage": {"name": storage, "uuid": result["table-uuid"], "snapshot": result["current-snapshot-id"]},
        "base_orders": {"uuid": source["table-uuid"], "snapshot": source["current-snapshot-id"]},
    }))
}

fn seed_w6_materialized_view(
    context: &ScenarioContext,
    rest: &str,
    warehouse: &str,
) -> Result<(String, Value)> {
    let catalog_root = context.scenario_root().join("w6-static-peer-catalog");
    std::fs::create_dir(&catalog_root)?;
    let mut launch = ScenarioLaunchConfig::default();
    install_role_local_catalogs(
        &catalog_root,
        &mut launch,
        &[RoleCatalogFixture {
            name: W6_CATALOG.into(),
            properties: BTreeMap::from([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "REST".into()),
                ("iceberg.rest-catalog.uri".into(), rest.into()),
                ("iceberg.rest-catalog.warehouse".into(), warehouse.into()),
            ]),
            extension: Some(BTreeMap::from([(
                "iceberg.rest.view-storage-table.enabled".into(),
                "true".into(),
            )])),
            trino_compatible: true,
        }],
    )?;
    let mut peer = context.launch_peer_cluster("w6-static-peer", launch)?;
    peer.retain_runtime_artifacts();
    let seeded = (|| {
        let mut sql = sql::SqlSession::new(
            peer.sql_user(),
            peer.runtime().fe_trino_port,
            context.deadline(),
        )?;
        sql.execute(format!("USE {W6_CATALOG}.ns"))?;
        sql.execute(
            "CREATE MATERIALIZED VIEW target_mv AS SELECT order_id, amount FROM base_orders",
        )?;
        let storage = current_mv_storage_name(context, rest, "ns", "target_mv")?;
        let metadata = load_metadata(context, rest, "ns", &storage)?;
        ensure!(
            metadata["table-uuid"].as_str().is_some()
                && metadata["current-snapshot-id"]
                    .as_i64()
                    .is_none_or(|id| id == -1)
                && metadata["snapshots"].as_array().is_none_or(Vec::is_empty),
            "the static peer did not leave a snapshotless current-model S"
        );
        Ok((storage, metadata))
    })();
    let exit = peer.shutdown().and_then(|()| {
        ensure!(
            peer.writer_exit_observed(),
            "W6 static peer has no writer exit proof"
        );
        Ok(())
    });
    with_cleanup(seeded, exit)
}

fn require_catalog_absent(context: &mut ScenarioContext, catalog: &str) -> Result<()> {
    let mut fresh =
        sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let missing = fresh
        .execute(format!("SHOW SCHEMAS FROM {catalog}"))
        .err()
        .with_context(|| format!("catalog {catalog} still exists in a fresh session after DROP"))?;
    let error = mv_public_error(&missing)?;
    ensure!(
        (
            error.error_code,
            error.error_name.as_str(),
            error.error_type.as_str()
        ) == (44, "CATALOG_NOT_FOUND", "USER_ERROR")
            && error
                .message
                .contains(&format!("Catalog '{catalog}' not found")),
        "fresh session did not observe the absent catalog {catalog}: {error:?}"
    );
    context.action(format!(
        "confirmed {catalog} is absent from a fresh SQL session"
    ));
    Ok(())
}

fn attachment_rows(result: &StatementResult) -> Result<Vec<(i32, i32)>> {
    ensure!(
        result.is_result_set() && result.columns.len() == 2,
        "catalog attachment requires two declared INT columns: {result:?}"
    );
    for column in &result.columns {
        ensure!(
            column.type_name == "integer"
                && column.type_signature.raw_type == "integer"
                && column.type_signature.arguments.is_empty(),
            "catalog attachment column does not match its declared INT type: {column:?}"
        );
    }
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(id), TrinoValue::Integer(amount)] => {
                Ok((i32::try_from(*id)?, i32::try_from(*amount)?))
            }
            row => anyhow::bail!("catalog attachment requires two non-null INT cells: {row:?}"),
        })
        .collect()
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
