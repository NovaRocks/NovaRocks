// SPDX-License-Identifier: Apache-2.0

//! Check the actual catalog pointer as well as SQL rows across REST transfers.
use super::{
    ACCEPTANCE_WORKERS, DOCKER_ENVIRONMENT, Scenario, ScenarioContext, ScenarioFeatures,
    ScenarioFixture, ScenarioLaunchConfig, SqlSession, downstream_catalog_get,
    require_preconfigured_catalog, require_three_backends, sql_endpoint,
};
use crate::actors::sql::{expect_error, integer_column};
use crate::scenario::ScenarioDeclaration;
use crate::scenarios::mv_uea7::ManagedMvRestFixture;
use anyhow::{Context, Result, ensure};
use std::{collections::BTreeMap, path::Path, sync::Mutex, time::Instant};

#[derive(Default)]
pub(super) struct RestHandoff(Mutex<Option<ManagedMvRestFixture>>);
impl Scenario for RestHandoff {
    fn name(&self) -> &'static str {
        "connector/rest-table-handoff"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.rest",
            secondary: &["iceberg.ddl", "catalog.listing"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_fixture(ScenarioFixture::PrivateStockRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_workers(ACCEPTANCE_WORKERS)
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let (rest, _) = ManagedMvRestFixture::start_stock(root, "lake", deadline)?;
        let launch = rest.launch_catalog(
            &root.join("transfer"),
            &["lake"],
            rest.rest_uri(),
            None,
            BTreeMap::from([
                (
                    "iceberg.register-table-procedure.enabled".into(),
                    "true".into(),
                ),
                (
                    "iceberg.rest-catalog.nested-namespace-enabled".into(),
                    "true".into(),
                ),
                (
                    "iceberg.rest-catalog.case-insensitive-name-matching".into(),
                    "true".into(),
                ),
                ("iceberg.rest-catalog.max-retries".into(), "1".into()),
                (
                    "iceberg.rest-catalog.server-assigned-table-location-enabled".into(),
                    "true".into(),
                ),
            ]),
        )?;
        *self.0.lock().unwrap() = Some(rest);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        if let Some(mut rest) = self.0.lock().unwrap().take() {
            rest.shutdown()?;
        }
        Ok(())
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        require_preconfigured_catalog(&mut sql, "lake", context.deadline())?;
        let uri = self
            .0
            .lock()
            .unwrap()
            .as_ref()
            .context("missing REST fixture")?
            .rest_uri()
            .to_string();
        let pointer = |ns: &str, table: &str| -> Result<Option<String>> {
            let (status, body) =
                downstream_catalog_get(&uri, &format!("/v1/namespaces/{ns}/tables/{table}"))?;
            if status == reqwest::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            ensure!(
                status == reqwest::StatusCode::OK,
                "unexpected REST load status {status}"
            );
            Ok(Some(
                body.context("missing load response")?["metadata-location"]
                    .as_str()
                    .context("no current metadata")?
                    .to_owned(),
            ))
        };
        context.action("rename across schemas and verify the same metadata pointer");
        sql.execute("CREATE SCHEMA lake.orders")?;
        sql.execute("CREATE SCHEMA lake.archive")?;
        expect_error(
            &sql.execute("CALL lake.system.unregister_table('absent','missing')")
                .expect_err("missing namespace"),
            45,
            "SCHEMA_NOT_FOUND",
        )?;
        sql.execute("CREATE TABLE lake.orders.items AS SELECT 7 AS id")?;
        let original = pointer("orders", "items")?.context("no source")?;
        sql.execute("ALTER TABLE lake.orders.items RENAME TO archive.moved")?;
        ensure!(pointer("orders", "items")?.is_none());
        ensure!(pointer("archive", "moved")?.as_ref() == Some(&original));
        sql.execute("ALTER TABLE IF EXISTS lake.orders.items RENAME TO skipped")?;
        sql.execute("INSERT INTO lake.archive.moved VALUES (8)")?;
        let path = pointer("archive", "moved")?.context("missing renamed table")?;
        ensure!(path != original);
        let (root, file) = path
            .rsplit_once("/metadata/")
            .context("unexpected metadata pointer")?;
        context.action("unregister, reload the exact file, then discover the newest metadata");
        sql.execute("CALL lake.system.unregister_table('archive','moved')")?;
        ensure!(pointer("archive", "moved")?.is_none());
        expect_error(
            &sql.execute("CALL lake.system.unregister_table('archive','moved')")
                .expect_err("unregistered twice"),
            46,
            "TABLE_NOT_FOUND",
        )?;
        sql.execute(format!("CALL lake.system.register_table(schema_name => 'orders', table_name => 'restored', table_location => '{root}', metadata_file_name => '{file}')"))?;
        ensure!(pointer("orders", "restored")?.as_ref() == Some(&path));
        ensure!(
            integer_column(&sql.execute("SELECT id FROM lake.orders.restored ORDER BY id")?)?
                == [7, 8]
        );
        sql.execute("CALL lake.system.unregister_table('orders','restored')")?;
        sql.execute(format!(
            "CALL lake.system.register_table('orders','active','{root}')"
        ))?;
        ensure!(pointer("orders", "active")?.as_ref() == Some(&path));
        sql.execute("INSERT INTO lake.orders.active VALUES (9)")?;
        ensure!(
            integer_column(&sql.execute("SELECT id FROM lake.orders.active ORDER BY id")?)?
                == [7, 8, 9]
        );
        sql.execute("DROP TABLE lake.orders.active")?;
        ensure!(pointer("orders", "active")?.is_none());

        context.action("resolve a mixed-case remote table in a two-level namespace");
        sql.execute(r#"CREATE SCHEMA lake."orders.eu""#)?;
        context.action("create a table in the nested namespace");
        sql.execute(r#"CREATE TABLE lake."orders.eu".items AS SELECT 11 AS id"#)?;
        context.action("rename through REST and resolve the new spelling from SQL");
        let response = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(30))
            .build()?
            .post(format!("{}/v1/tables/rename", uri.trim_end_matches('/')))
            .header("Content-Type", "application/json")
            .body(
                serde_json::json!({
                    "source":{"namespace":["orders","eu"],"name":"items"},
                    "destination":{"namespace":["orders","eu"],"name":"DailySales"}
                })
                .to_string(),
            )
            .send()?;
        ensure!(
            response.status().is_success(),
            "external rename failed with {}",
            response.status()
        );
        ensure!(
            integer_column(&sql.execute(r#"SELECT id FROM lake."orders.eu".dailysales"#)?)? == [11]
        );
        context.action("rename the table through the SQL name and read the same data");
        sql.execute(r#"ALTER TABLE lake."orders.eu".dailysales RENAME TO final_sales"#)?;
        ensure!(
            integer_column(&sql.execute(r#"SELECT id FROM lake."orders.eu".final_sales"#)?)?
                == [11]
        );
        sql.execute(r#"DROP TABLE lake."orders.eu".final_sales"#)?;
        Ok(())
    }
}
