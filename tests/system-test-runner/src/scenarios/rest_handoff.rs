// SPDX-License-Identifier: Apache-2.0

//! Check the actual catalog pointer as well as SQL rows across REST transfers.
use super::{
    ACCEPTANCE_WORKERS, DOCKER_ENVIRONMENT, Scenario, ScenarioContext, ScenarioFeatures,
    ScenarioFixture, ScenarioLaunchConfig, SqlSession, downstream_catalog_get,
    require_preconfigured_catalog, require_three_backends, sql_endpoint,
};
use crate::actors::sql::{TrinoValue, expect_error, integer_column};
use crate::scenario::ScenarioDeclaration;
use crate::scenarios::mv_uea7::ManagedMvRestFixture;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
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
            secondary: &["iceberg.ddl", "catalog.listing", "iceberg.dml"],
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
        let mut launch = rest.launch_catalog(
            &root.join("transfer"),
            &["lake"],
            rest.rest_uri(),
            None,
            BTreeMap::from([
                ("iceberg.add-files-procedure.enabled".into(), "true".into()),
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
        let rules = root.join("handoff.json");
        std::fs::write(
            &rules,
            serde_json::to_vec(&serde_json::json!({
                "system_information":[{"user":"novarocks-test","allow":["read"]}],
                "procedures":[{"catalog":"lake","schema":"system","privileges":["EXECUTE"]}],
                "tables":[
                    {"user":"registration_reader","catalog":"lake","privileges":["SELECT"]},
                    {"user":"registration_writer","catalog":"lake","privileges":["SELECT","INSERT"]},
                    {"privileges":["SELECT","GRANT_SELECT","INSERT","DELETE","UPDATE","OWNERSHIP"]}
                ]
            }))?,
        )?;
        let properties = root.join("handoff.properties");
        std::fs::write(
            &properties,
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                rules.display()
            ),
        )?;
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "access-control.config-files",
            properties.display().to_string(),
        );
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

        context.action("check INSERT independently of the enabled file registration procedure");
        let store = self
            .0
            .lock()
            .unwrap()
            .as_ref()
            .context("missing REST fixture")?
            .mv_object_store();
        sql.execute("CREATE TABLE lake.orders.imports (a BIGINT) WITH (format_version = 2)")?;
        let load = || -> Result<serde_json::Value> {
            let (status, body) =
                downstream_catalog_get(&uri, "/v1/namespaces/orders/tables/imports")?;
            ensure!(status == reqwest::StatusCode::OK);
            body.context("missing registration table")
        };
        let before = load()?;
        let location = before["metadata"]["location"]
            .as_str()
            .context("missing table root")?;
        let source = format!("{location}/data/external.parquet");
        let batch = arrow_array::RecordBatch::try_from_iter([(
            "A",
            std::sync::Arc::new(arrow_array::Int64Array::from(vec![7])) as arrow_array::ArrayRef,
        )])?;
        let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        store.write(&source, bytes.clone())?;
        let statement = format!(
            "ALTER TABLE lake.orders.imports EXECUTE add_files(location => '{source}', format => 'PARQUET')"
        );
        let mut reader = SqlSession::new("registration_reader", port, context.deadline())?;
        let mut writer = SqlSession::new("registration_writer", port, context.deadline())?;
        ensure!(integer_column(&reader.execute("SELECT a FROM lake.orders.imports")?)?.is_empty());
        expect_error(
            &reader.execute(&statement).expect_err("missing INSERT"),
            4,
            "PERMISSION_DENIED",
        )?;
        let rejected = load()?;
        ensure!(
            before["metadata-location"] == rejected["metadata-location"]
                && before["metadata"] == rejected["metadata"],
            "denied registration changed table metadata"
        );
        ensure!(store.read(&source)?.as_ref() == Some(&bytes));
        let added = writer.execute(&statement)?;
        ensure!(
            added.rows
                == [vec![
                    TrinoValue::Text("added_data_files".into()),
                    TrinoValue::Integer(1)
                ]],
            "unexpected file count: {added:?}"
        );
        let published = load()?;
        ensure!(published["metadata-location"] != before["metadata-location"]);
        let snapshot_count = |response: &serde_json::Value| {
            response["metadata"]["snapshots"]
                .as_array()
                .map_or(0, Vec::len)
        };
        ensure!(snapshot_count(&published) == snapshot_count(&before) + 1);
        let raw = published["metadata"]["properties"]["schema.name-mapping.default"]
            .as_str()
            .context("missing name mapping")?;
        let mapping: serde_json::Value = serde_json::from_str(raw)?;
        ensure!(mapping[0]["names"] == serde_json::json!(["a"]) && mapping[0]["field-id"] == 1);
        ensure!(
            integer_column(&reader.execute("SELECT a FROM lake.orders.imports WHERE a=7")?)? == [7]
        );
        ensure!(store.read(&source)?.as_ref() == Some(&bytes));
        sql.execute("DROP TABLE lake.orders.imports")?;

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
