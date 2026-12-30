// SPDX-License-Identifier: Apache-2.0
//! Emulator probes and controlled reply-loss observations have separate evidence.
use super::{
    connector::{ACCEPTANCE_WORKERS, require_three_backends, sql_endpoint},
    mv_uea7::{install_role_local_catalogs, require_preconfigured_catalog},
};
use crate::actors::sql::{SqlSession, integer_column};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioEnvRequirement,
    ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    aws_emulator::{AwsEmulator, RESULT_ENV},
    aws_protocol::{AwsProtocol, Identity},
    loopback_s3::{LoopbackS3Config, LoopbackS3Fixture, LoopbackS3Object},
    preconfigured_catalog::RoleCatalogFixture,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Instant,
};

const ACCOUNT: &str = "123456789012";
type InterleavedWrite = Box<dyn FnMut(&str, &mut BTreeMap<String, Value>) -> bool + Send>;
type AfterUpdate = Box<dyn FnOnce(&mut Value) -> Result<()> + Send>;
pub(super) enum DeleteFault {
    Deny,
    LoseReply,
    Recreate,
}

#[derive(Default)]
pub(super) struct Catalog {
    pub(super) interleave: Option<InterleavedWrite>,
    pub(super) after_update: Option<AfterUpdate>,
    pub(super) updates: Vec<Value>,
    pub(super) lose_update: bool,
    pub(super) reject_update: bool,
    pub(super) lose_create: bool,
    db: Option<Value>,
    pub(super) tables: BTreeMap<String, Value>,
    pub(super) deletes: usize,
    pub(super) delete_faults: std::collections::VecDeque<DeleteFault>,
    pub(super) transfer_schema: Option<Value>,
    pub(super) creates: usize,
    pub(super) invalid: bool,
}
impl Catalog {
    fn handle(&mut self, op: &str, v: Value) -> Option<(u16, Value)> {
        let missing = (
            400,
            json!({"__type":"EntityNotFoundException","Message":"missing"}),
        );
        let ok = (200, json!({}));
        let name = v["Name"].as_str().unwrap_or_default();
        if v["CatalogId"] != ACCOUNT {
            self.invalid = true;
            return Some(missing);
        }
        if let Some(interleave) = &mut self.interleave
            && interleave(op, &mut self.tables)
        {
            self.interleave = None;
        }
        Some(match op {
            "CreateDatabase" => {
                self.db = Some(v["DatabaseInput"].clone());
                ok
            }
            "GetDatabase"
                if self
                    .transfer_schema
                    .as_ref()
                    .is_some_and(|db| db["Name"] == name) =>
            {
                (200, json!({"Database":self.transfer_schema}))
            }
            "GetDatabase" => match &self.db {
                Some(db) if db["Name"] == name => (200, json!({"Database":db})),
                _ => missing,
            },
            "GetDatabases" => (
                200,
                json!({"DatabaseList":self.db.iter().chain(self.transfer_schema.iter()).collect::<Vec<_>>()}),
            ),
            "DeleteDatabase" if self.tables.is_empty() => {
                self.db = None;
                ok
            }
            "GetTables" => (
                200,
                json!({"TableList":self.tables.values().filter(|t| t["DatabaseName"] == v["DatabaseName"]).collect::<Vec<_>>()}),
            ),
            "GetTable" if name == "blocked" => (400, json!({"__type":"AccessDeniedException"})),
            "GetTable" => match self.tables.get(name) {
                Some(table) if table["DatabaseName"] == v["DatabaseName"] => {
                    (200, json!({"Table":table}))
                }
                _ => missing,
            },
            "CreateTable" => {
                let mut table = v["TableInput"].clone();
                let key = table["Name"].as_str()?.to_string();
                if self.tables.contains_key(&key) {
                    return Some((400, json!({"__type":"AlreadyExistsException"})));
                }
                table["DatabaseName"] = v["DatabaseName"].clone();
                table["VersionId"] = json!("1");
                self.tables.insert(key, table);
                self.creates += 1;
                if std::mem::take(&mut self.lose_create) {
                    return None;
                }
                ok
            }
            "UpdateTable" => {
                self.updates.push(v.clone());
                let mut table = v["TableInput"].clone();
                let key = table["Name"].as_str()?.to_owned();
                let Some(old) = self.tables.get_mut(&key) else {
                    return Some(missing);
                };
                if old["VersionId"] != v["VersionId"] || std::mem::take(&mut self.reject_update) {
                    return Some((400, json!({"__type":"ConcurrentModificationException"})));
                }
                if old["Parameters"]["metadata_location"]
                    != table["Parameters"]["previous_metadata_location"]
                    || old["StorageDescriptor"]["Location"]
                        != table["StorageDescriptor"]["Location"]
                    || old["Owner"] != table["Owner"]
                    || v["SkipArchive"] != true
                    || old["DatabaseName"] != v["DatabaseName"]
                {
                    self.invalid = true;
                    return Some((400, json!({"__type":"InvalidInputException"})));
                }
                let version = old["VersionId"].as_str()?.parse::<usize>().ok()?;
                table["VersionId"] = json!((version + 1).to_string());
                table["DatabaseName"] = v["DatabaseName"].clone();
                *old = table;
                if let Some(advance) = self.after_update.take()
                    && let Err(error) = advance(old)
                {
                    self.invalid = true;
                    return Some((
                        500,
                        json!({"__type":"InternalServiceException","Message":error.to_string()}),
                    ));
                }
                if std::mem::take(&mut self.lose_update) {
                    return None;
                }
                ok
            }
            "DeleteTable" => {
                self.deletes += 1;
                let fault = self.delete_faults.pop_front();
                if matches!(fault, Some(DeleteFault::Deny)) {
                    return Some((400, json!({"__type":"AccessDeniedException"})));
                }
                let Some(mut original) = self.tables.remove(name) else {
                    return Some(missing);
                };
                if matches!(fault, Some(DeleteFault::Recreate)) {
                    self.tables.insert(name.to_owned(), original);
                    return None;
                }
                if matches!(fault, Some(DeleteFault::LoseReply)) {
                    return None;
                }
                if name == "lost" {
                    original["VersionId"] = json!("2");
                    original["Parameters"]["metadata_location"] =
                        json!("s3://native/replacement/metadata/v2.json");
                    self.tables.insert(name.into(), original);
                    return None;
                }
                ok
            }
            _ => {
                self.invalid = true;
                (400, json!({"__type":"InvalidInputException"}))
            }
        })
    }
}

pub(super) struct Fixtures {
    pub(super) glue: AwsProtocol,
    pub(super) storage: Arc<LoopbackS3Fixture>,
    pub(super) state: Arc<Mutex<Catalog>>,
}
#[derive(Default)]
pub(super) struct GlueNativeLifecycle {
    pub(super) fixtures: Mutex<Option<Fixtures>>,
}
impl GlueNativeLifecycle {
    pub(super) fn launch(
        &self,
        root: &Path,
        deadline: Instant,
        include_second_catalog: bool,
    ) -> Result<ScenarioLaunchConfig> {
        if let Some(receipt) = std::env::var_os(RESULT_ENV) {
            AwsEmulator::start(
                root,
                Path::new(&receipt),
                deadline.saturating_duration_since(Instant::now()),
            )?
            .finish()?;
        }
        let mut config = LoopbackS3Config::for_access_key("data-id");
        // The maintenance case keeps multiple tables and their snapshot histories.
        config.max_objects *= 4;
        let storage = Arc::new(LoopbackS3Fixture::start(config)?);
        let state = Arc::new(Mutex::new(Catalog::default()));
        let observer = state.clone();
        let glue = AwsProtocol::glue(
            Identity::new(1, "catalog-id", "catalog-secret", None),
            move |op, v| observer.lock().unwrap().handle(op, v),
        )?;
        let props = [
            ("connector.name", "iceberg"),
            ("iceberg.catalog.type", "glue"),
            ("hive.metastore.glue.catalogid", ACCOUNT),
            ("hive.metastore.glue.region", "eu-west-1"),
            ("hive.metastore.glue.endpoint-url", glue.endpoint()),
            (
                "hive.metastore.glue.default-warehouse-dir",
                "s3://native/warehouse",
            ),
            (
                "hive.metastore.glue.aws-access-key",
                "${ENV:FIXTURE_CATALOG_ID}",
            ),
            (
                "hive.metastore.glue.aws-secret-key",
                "${ENV:FIXTURE_CATALOG_SECRET}",
            ),
            ("fs.s3.enabled", "true"),
            ("s3.region", "us-east-1"),
            ("s3.endpoint", storage.endpoint()),
            ("s3.path-style-access", "true"),
            ("s3.aws-access-key", "${ENV:FIXTURE_DATA_ID}"),
            ("s3.aws-secret-key", "${ENV:FIXTURE_DATA_SECRET}"),
        ];
        let catalog = RoleCatalogFixture {
            name: "lake".into(),
            properties: props
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
            extension: None,
            trino_compatible: true,
        };
        let mut launch = ScenarioLaunchConfig::default();
        for role in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            for (k, v) in [
                ("FIXTURE_CATALOG_ID", "catalog-id"),
                ("FIXTURE_CATALOG_SECRET", "catalog-secret"),
                ("FIXTURE_DATA_ID", "data-id"),
                ("FIXTURE_DATA_SECRET", "data-secret"),
                ("AWS_EC2_METADATA_DISABLED", "true"),
            ] {
                role.insert(k.into(), v.into());
            }
        }
        let mut catalogs = vec![catalog];
        if include_second_catalog {
            let mut orders = catalogs[0].clone();
            orders.name = "orders_native".into();
            orders.properties.insert(
                "iceberg.extended-statistics.collect-on-write".into(),
                "false".into(),
            );
            orders.properties.insert(
                "iceberg.register-table-procedure.enabled".into(),
                "true".into(),
            );
            catalogs.push(orders);
        }
        install_role_local_catalogs(root, &mut launch, &catalogs)?;
        *self.fixtures.lock().unwrap() = Some(Fixtures {
            glue,
            storage,
            state,
        });
        Ok(launch)
    }
}

impl Scenario for GlueNativeLifecycle {
    fn name(&self) -> &'static str {
        "connector/glue-native-lifecycle"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.ddl")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_environment(&[ScenarioEnv::new(
                RESULT_ENV,
                "file-content",
                ScenarioEnvRequirement::Optional,
                "AWS Emulator receipt for independent protocol probes",
            )])
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        self.launch(root, deadline, false)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        require_preconfigured_catalog(&mut sql, "lake", context.deadline())?;
        let fixtures = self.fixtures.lock().unwrap();
        let Fixtures {
            glue,
            storage,
            state,
        } = fixtures.as_ref().context("missing Glue fixture")?;
        context.action("create an Iceberg table and inspect its first committed snapshot");
        sql.execute("CREATE SCHEMA lake.orders")
            .context("create Glue database")?;
        sql.execute("CREATE TABLE lake.orders.items (id bigint)")
            .context("create Glue table")?;
        let error = sql
            .execute("DROP SCHEMA lake.orders")
            .err()
            .context("dropped non-empty Glue database")?;
        ensure!(
            error
                .to_string()
                .contains("Cannot drop non-empty schema 'orders'"),
            "unexpected DROP SCHEMA error: {error}"
        );
        for table in ["items", r#""items$snapshots""#, r#""items$history""#] {
            let expected = if table == "items" { 0 } else { 1 };
            ensure!(
                integer_column(
                    &sql.execute(format!("SELECT count(*) FROM lake.orders.{table}"))
                        .with_context(|| format!("read {table}"))?
                )? == [expected]
            );
        }
        let pointer = |name: &str| -> Result<String> {
            let catalog = state.lock().unwrap();
            Ok(catalog.tables[name]["Parameters"]["metadata_location"]
                .as_str()
                .context("missing Glue pointer")?
                .to_owned())
        };
        let marker = |key: &str| {
            storage.replace_object_for_test(LoopbackS3Object {
                bucket: "native".into(),
                key: key.into(),
                bytes: b"retained".to_vec(),
            })
        };
        let location = pointer("items")?;
        ensure!(location.starts_with("s3://native/warehouse/orders.db/items"));
        let root = location
            .strip_prefix("s3://native/")
            .unwrap()
            .split_once("/metadata/")
            .context("metadata root")?
            .0;
        marker(&format!("{root}/unreferenced"))?;
        ensure!(state.lock().unwrap().creates == 1);
        for (source, schema) in [
            ("lake.information_schema.columns", "table_schema='orders'"),
            (
                "system.jdbc.columns",
                "table_cat='lake' AND table_schem='orders'",
            ),
        ] {
            let query =
                format!("SELECT count(*) FROM {source} WHERE {schema} AND table_name='items'");
            ensure!(
                integer_column(
                    &sql.execute(query)
                        .with_context(|| format!("read {source}"))?
                )? == [1]
            );
        }
        context.action("check recursive deletion and the gc.enabled exception");
        sql.execute("DROP TABLE lake.orders.items")?;
        ensure!(
            storage.object_snapshot_for_test().is_empty(),
            "GC left objects in the table directory"
        );
        sql.execute("DROP TABLE IF EXISTS lake.orders.items")?;
        ensure!(sql.execute("DROP TABLE lake.orders.items").is_err());
        sql.execute("CREATE TABLE lake.orders.keep_data (id bigint) WITH (gc_enabled=false,location='s3://native/kept')")?;
        marker("kept/unreferenced")?;
        sql.execute("DROP TABLE IF EXISTS lake.orders.keep_data")?;
        let objects = storage.object_snapshot_for_test();
        ensure!(objects.len() == 1 && objects[0].key == "kept/unreferenced");
        context.action("distinguish missing metadata from denial and lost deletion replies");
        {
            let mut c = state.lock().unwrap();
            for name in ["broken", "dangling", "blocked", "foreign_table", "a_view"] {
                let mut table = json!({"Name":name,"DatabaseName":"orders","TableType":"EXTERNAL_TABLE","Parameters":{"table_type":"ICEBERG"}});
                match name {
                    "broken" => {
                        table["Parameters"]["metadata_location"] =
                            json!("s3://native/broken/metadata/absent.json")
                    }
                    "foreign_table" => table["Parameters"] = json!({}),
                    "a_view" => table["TableType"] = json!("VIRTUAL_VIEW"),
                    _ => {}
                }
                c.tables.insert(name.into(), table);
            }
        }
        marker("broken/orphan")?;
        sql.execute("DROP TABLE IF EXISTS lake.orders.broken")?;
        ensure!(
            !storage
                .object_snapshot_for_test()
                .iter()
                .any(|o| o.key == "broken/orphan")
        );
        ensure!(sql.execute("DROP TABLE lake.orders.dangling").is_err());
        ensure!(!state.lock().unwrap().tables.contains_key("dangling"));
        for name in ["blocked", "foreign_table", "a_view"] {
            ensure!(
                sql.execute(format!("DROP TABLE IF EXISTS lake.orders.{name}"))
                    .is_err()
            );
            ensure!(state.lock().unwrap().tables.contains_key(name));
        }
        state.lock().unwrap().tables.clear();
        sql.execute("CREATE TABLE lake.orders.lost (id bigint)")?;
        let original = pointer("lost")?;
        marker("replacement/metadata/v2.json")?;
        let objects = storage.object_snapshot_for_test().len();
        let deletes = state.lock().unwrap().deletes;
        ensure!(
            sql.execute("DROP TABLE IF EXISTS lake.orders.lost")
                .is_err()
        );
        ensure!(state.lock().unwrap().deletes == deletes + 1);
        ensure!(pointer("lost")? != original);
        ensure!(storage.object_snapshot_for_test().len() == objects);
        state.lock().unwrap().tables.clear();
        sql.execute("DROP SCHEMA lake.orders")?;
        ensure!(!state.lock().unwrap().invalid);
        ensure!(
            glue.events()
                .iter()
                .all(|e| e.matched && e.region.as_deref() == Some("eu-west-1"))
        );
        ensure!(
            storage
                .request_log()
                .iter()
                .all(|r| r.credential_key_id.as_deref() == Some("data-id"))
        );
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        if let Some(f) = self.fixtures.lock().unwrap().take() {
            f.glue.finish()?;
        }
        Ok(())
    }
}
