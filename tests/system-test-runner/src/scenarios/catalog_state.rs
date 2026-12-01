use super::connector::connector_control_plan::{self, Owner, READER, Spec};
use super::connector::{observed_reader_catalog_versions, wait_for_backend_logs};
use super::mv_uea7::{assert_rows, mv_public_error};
use crate::actors::sql::{self, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioHeavyReason, ScenarioLaunchConfig};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture;
use serde_json::{Value, json};
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

const REQUIRED_BACKENDS: usize = 3;
const RESTART_CATALOG: &str = "tst3_attachment";
const ATTACHMENT_READ: &str = "SELECT id, amount FROM tst3_attachment.ns.orders ORDER BY id";
const W6_CATALOG: &str = "system_w6_guard";

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::<CatalogAttachmentRestart>::default(),
        Box::<CatalogDropBlockedByMv>::default(),
    ]
}

#[derive(Default)]
struct CatalogAttachmentRestart {
    controls: Owner,
}

impl Scenario for CatalogAttachmentRestart {
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenarios::declarations::for_module(
            "catalog_state",
            self.name(),
            self.is_explicit_stage(),
            self.is_compatibility_stage(),
        )
    }

    fn name(&self) -> &'static str {
        "catalog-state/catalog-attachment-restart"
    }

    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(development_catalog_launch())
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        binary: &Path,
        deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let reads = vec![
            Spec::observed(ATTACHMENT_READ.into(), &[READER]),
            Spec::observed(ATTACHMENT_READ.into(), &[READER]).after_fe_restart(),
        ];
        self.controls
            .freeze(reads, true, &[], cluster_size, binary, deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        context.remaining("connect catalog attachment client")?;
        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = context
            .runtime_dir()
            .join("warehouses")
            .join("catalog-attachment");
        std::fs::create_dir_all(&warehouse).with_context(|| {
            format!(
                "create catalog attachment warehouse {}",
                warehouse.display()
            )
        })?;
        let warehouse = warehouse.to_string_lossy().replace('\'', "''");
        let create_catalog = format!(
            "CREATE CATALOG tst3_attachment USING iceberg WITH (\"iceberg.catalog.type\" = 'hadoop', \"iceberg.catalog.warehouse\" = '{warehouse}')"
        );
        connection
            .execute(&create_catalog)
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

        drop(connection);
        let deadline = context.deadline();
        context
            .handle()
            .restart_fe_until(deadline)
            .context("restart FE with its StateStore retained")?;
        require_catalog_absent(context, "tst3_attachment")?;
        context.action("verified the process-local catalog disappeared after ordinary FE restart");
        context.remaining("reconnect after catalog attachment restart")?;
        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        connection
            .execute(&create_catalog)
            .context("recreate development catalog with the same definition")?;
        let restored = attachment_rows(
            &connector_control_plan::query(
                context,
                &self.controls.take(1)?,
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
                "new_versions": new_versions,
                "rows": restored,
            }))?,
        )?;
        context.action("verified the recreated catalog uses a new reader version and reads the original lake rows");
        connection
            .execute("DROP CATALOG tst3_attachment")
            .context("drop the recreated development catalog")?;
        drop(connection);
        require_catalog_absent(context, "tst3_attachment")?;
        Ok(())
    }
}

fn development_catalog_launch() -> ScenarioLaunchConfig {
    ScenarioLaunchConfig {
        config_overlay: novarocks_cluster_harness::CrossProcessConfigOverlay {
            fe: Some("[catalog]\nmanagement = 'dynamic'\nstore = 'memory'\n".to_owned()),
            be: Some("[catalog]\nmanagement = 'dynamic'\n".to_owned()),
            ..Default::default()
        },
        ..Default::default()
    }
}

#[derive(Default)]
struct CatalogDropBlockedByMv {
    fixture: Mutex<Option<LocalWarehouseRestFixture>>,
}

impl Scenario for CatalogDropBlockedByMv {
    fn name(&self) -> &'static str {
        "catalog-state/drop-blocked-by-mv"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        let mut declaration =
            super::declarations::for_module("catalog_state", self.name(), true, false);
        declaration.basis = Some(
            "Fresh native 1FE+3BE with a private stock REST catalog and one shared absolute local warehouse. The development catalog survives its original MV reference rejection, then drops after SQL cleanup. The isolated fixture owns provider shutdown.",
        );
        declaration.heavy = Some(ScenarioHeavyReason {
            reason: "fixture",
            detail: "requires an isolated local-warehouse Iceberg REST fixture and native 1FE+3BE",
        });
        declaration
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let fixture = LocalWarehouseRestFixture::start(root, budget)?;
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
        let (create_catalog, rest_uri) = {
            let slot = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("W6 fixture lock poisoned"))?;
            let fixture = slot
                .as_ref()
                .context("W6 fixture is missing after launch")?;
            let rest_uri = fixture.uri().to_owned();
            let warehouse = fixture.warehouse_uri().replace('\'', "''");
            (
                format!(
                    "CREATE CATALOG {W6_CATALOG} USING iceberg WITH (\"iceberg.catalog.type\"='rest', \"iceberg.rest-catalog.uri\"='{rest_uri}', \"iceberg.rest-catalog.warehouse\"='{warehouse}')"
                ),
                rest_uri,
            )
        };
        let mut connection =
            sql::SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        connection
            .execute(create_catalog)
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
        connection.execute(
            "CREATE MATERIALIZED VIEW target_mv AS SELECT order_id, amount FROM base_orders",
        )?;
        connection.execute("REFRESH MATERIALIZED VIEW target_mv")?;

        let drop_catalog = format!("DROP CATALOG {W6_CATALOG}");
        let rejected = connection
            .execute(&drop_catalog)
            .err()
            .context("catalog DROP succeeded while its MV still referenced it")?;
        let error = mv_public_error(&rejected)?;
        ensure!(
            (
                error.error_code,
                error.error_name.as_str(),
                error.error_type.as_str()
            ) == (65542, "REMOTE_TASK_ERROR", "INTERNAL_ERROR")
                && error.message.contains(&format!(
                    "catalog {W6_CATALOG} still has a materialized view target"
                ))
                && error.message.contains(
                    "drop the referencing materialized views before dropping the catalog"
                ),
            "catalog DROP lost its original MV reference rejection: {error:?}"
        );
        let retained_rows = [(1, 10), (2, 20)];
        assert_rows(
            context,
            &mut connection,
            "SELECT order_id, amount FROM target_mv ORDER BY order_id",
            &retained_rows,
            "read the two original MV rows after the guarded DROP",
        )?;

        connection.execute("DROP MATERIALIZED VIEW target_mv")?;
        connection.execute("DROP TABLE base_orders")?;
        connection.execute(format!("DROP SCHEMA {W6_CATALOG}.ns"))?;
        connection
            .execute(&drop_catalog)
            .context("drop the same catalog after removing its MV reference")?;
        drop(connection);
        require_catalog_absent(context, W6_CATALOG)?;

        let namespaces: Value = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(
                context
                    .remaining("confirm the private provider still serves")?
                    .min(Duration::from_secs(30)),
            )
            .build()?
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
            "private REST provider still serves the removed W6 namespace: {namespaces:?}"
        );
        context
            .action("confirmed the cleaned private REST provider still serves namespace listing");
        std::fs::write(
            context.scenario_root().join("w6-drop-reference.json"),
            serde_json::to_vec_pretty(&json!({
                "catalog": W6_CATALOG,
                "rejection": {"code": error.error_code, "name": error.error_name, "type": error.error_type, "message": error.message},
                "retained_rows": retained_rows,
                "second_drop": "succeeded",
                "fresh_session": "CATALOG_NOT_FOUND",
                "provider_namespaces": namespaces,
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
        "{} requires native 1FE+3BE, received 1FE+{count}BE",
        context.name()
    );
    context.action("verified native 1FE+3BE topology");
    Ok(())
}
