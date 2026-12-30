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

//! Role manifests, local TLS and caller filtering against a single G0 batch.
use super::{
    catalog_manifest_pages::read_static_catalogs,
    declarations::{CONNECTOR_FIXTURE, DOCKER_ENVIRONMENT},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig, workspace_root,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    RoleFile, RoleTarget, TestClusterOwner,
    mysql::{MySqlBatch, MySqlSide, MySqlTestTls, private_database},
    preconfigured_catalog::{PreparedRoleCatalogDirectory, RoleCatalogFixture},
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::json;
use std::{collections::BTreeMap, fs, path::Path, sync::Mutex, time::Instant};

#[derive(Default)]
pub(super) struct Metadata<const LINE: u8>(Mutex<Option<MySqlBatch>>);

impl<const LINE: u8> Scenario for Metadata<LINE> {
    fn name(&self) -> &'static str {
        match LINE {
            8 => "mysql/metadata-8",
            9 => "mysql/metadata-9",
            _ => unreachable!(),
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mysql")
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_heavy(CONNECTOR_FIXTURE)
            .with_fixture(ScenarioFixture::Docker)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_programs(&["docker"]);
        for path in [
            "tests/sql/correctness/mysql/shop.sql",
            "tests/cluster-harness/src/mysql/tls.rs",
            "tests/cluster-harness/src/mysql.rs",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            });
        }
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let tls = MySqlTestTls::generate()?;
        let batch = MySqlBatch::start_with_tls(
            workspace_root()?,
            root,
            LINE,
            &tls,
            deadline
                .checked_duration_since(Instant::now())
                .context("MySQL startup deadline")?,
        )?;
        *self.0.lock().unwrap() = Some(batch);
        let guard = self.0.lock().unwrap();
        let batch = guard.as_ref().unwrap();
        batch.grant_order_id_only()?;
        fs::write(root.join("trusted.pem"), tls.ca)?;
        fs::write(root.join("other.pem"), MySqlTestTls::generate()?.ca)?;
        let catalog = |name: &str, ca: &str, (user, password): (&str, &str)| {
            let address = batch.host_address();
            let trust = root.join(ca);
            RoleCatalogFixture {
                name: name.into(),
                trino_compatible: true,
                extension: None,
                properties: BTreeMap::from([
                    ("connector.name".into(), "mysql".into()),
                    ("connection-user".into(), user.into()),
                    ("connection-password".into(), password.into()),
                    (
                        "connection-url".into(),
                        format!(
                            "jdbc:mysql://{address}/?sslMode=VERIFY_IDENTITY&trustCertificateKeyStoreType=PEM&trustCertificateKeyStoreUrl=file://{}&connectionTimeZone=UTC",
                            trust.display()
                        ),
                    ),
                    ("metadata.cache-ttl".into(), "1m".into()),
                ]),
            }
        };
        let side = MySqlSide::NovaRocks;
        let reader = side.credentials(true);
        let full = catalog("full_shop", "trusted.pem", reader);
        let limited = catalog("limited_shop", "trusted.pem", side.limited_credentials());
        let mut launch = ScenarioLaunchConfig::default();
        let mut install = |target, folder: &str, entries: &[RoleCatalogFixture]| -> Result<()> {
            PreparedRoleCatalogDirectory::prepare(&root.join(folder), entries)?
                .apply_to_overlay(&mut launch.config_overlay, target);
            Ok(())
        };
        install(
            RoleTarget::Fe,
            "fe-input",
            &[
                full.clone(),
                limited.clone(),
                catalog("wrong_trust", "other.pem", reader),
                catalog(
                    "wrong_login",
                    "trusted.pem",
                    (reader.0, "invalid-fixture-password"),
                ),
            ],
        )?;
        install(
            RoleTarget::Be(0),
            "first-input",
            &[full.clone(), limited.clone()],
        )?;
        let mut changed = limited;
        changed
            .properties
            .insert("metadata.cache-ttl".into(), "2m".into());
        install(RoleTarget::Be(1), "second-input", &[full.clone(), changed])?;
        install(RoleTarget::Be(2), "third-input", &[full])?;
        let rules = root.join("visibility.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({
                "functions":[{"user":"masked_reader","function":"query","privileges":[]},{"privileges":["EXECUTE"]}],
                "procedures":[{"user":"masked_reader","privileges":[]},{"privileges":["EXECUTE"]}],
                "tables":[
              {"user":"all_seven","catalog":"full_shop","schema":"shop","table":"orders","privileges":["SELECT"],"columns":[{"name":"customer_id","mask":"CAST(7 AS INTEGER)"}]},
              {"user":"paid_seven","catalog":"full_shop","schema":"shop","table":"orders","privileges":["SELECT"],"filter":"status_id = 1","columns":[{"name":"customer_id","mask":"CAST(7 AS INTEGER)"}]},
              {"user":"masked_reader","catalog":"full_shop","schema":"shop","table":"orders","privileges":["SELECT"],"columns":[{"name":"status","allow":false}]},
              {"privileges":["SELECT"]}
            ]}))?,
        )?;
        let policy = root.join("visibility.properties");
        fs::write(
            &policy,
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                rules.display()
            ),
        )?;
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "access-control.config-files",
            policy.display().to_string(),
        );
        Ok(launch)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let server = self
            .0
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .server_version()
            .to_owned();
        ensure!(
            server.starts_with(&format!("{LINE}.")),
            "Wrong MySQL version {server}"
        );
        cx.action(format!("MySQL {server} with a role-local trust root"));
        ensure!(cx.handle().be_count() == 3);
        let workers = cx.handle().launched_worker_topology()?;
        let names = ["full_shop".to_owned(), "limited_shop".to_owned()];
        let mut manifests = Vec::new();
        for (index, worker) in workers.iter().enumerate() {
            let expected = if index == 2 { &names[..1] } else { &names[..] };
            let manifest =
                read_static_catalogs(cx, index, worker.verified_process_id()?, expected)?;
            cx.action(format!(
                "Worker {index} advertised {:?}",
                manifest.handles()
            ));
            manifests.push(manifest);
        }
        let first = manifests[0].handles();
        ensure!(first[0] == manifests[1].handles()[0] && first[0] == manifests[2].handles()[0]);
        ensure!(first[1] != manifests[1].handles()[1]);
        let client = |user| {
            TrinoClient::new(
                cx.trino_port(),
                user,
                cx.deadline(),
                &cx.scenario_root().join(user),
            )
        };
        let reader = client("shop_reader")?;
        let masked = client("masked_reader")?;
        let db = private_database();
        let guard = self.0.lock().unwrap();
        let batch = guard.as_ref().unwrap();
        batch.bind(MySqlSide::NovaRocks,Some(&db))?.prepare("CREATE TABLE one_customer (customer_id INT PRIMARY KEY); INSERT INTO one_customer VALUES (7);")?;
        batch.observe_statements()?;
        for (user, n) in [("all_seven", 5), ("paid_seven", 4)] {
            let actor = client(user)?;
            for prefix in [
                "WITH SESSION full_shop.join_pushdown_strategy='EAGER' ",
                "WITH SESSION allow_pushdown_into_connectors=false ",
            ] {
                for join in [
                    String::new(),
                    format!(" JOIN full_shop.{db}.one_customer c ON o.customer_id=c.customer_id"),
                ] {
                    let sql = format!(
                        "{prefix}SELECT o.customer_id,count(*) FROM full_shop.shop.orders o{join} GROUP BY o.customer_id"
                    );
                    let (_, plan) = query(&actor, &format!("EXPLAIN {sql}"))?;
                    ensure!(!plan.is_empty());
                    let (_, rows) = query(&actor, &sql)?;
                    ensure!(rows == [json!([7, n])], "{user} {rows:?}");
                }
            }
        }
        let reads = batch.executed_reads()?.rows;
        let orders = reads
            .iter()
            .filter(|r| r[1].contains("FROM `shop`.`orders`"))
            .collect::<Vec<_>>();
        ensure!(
            orders.len() == 8
                && orders
                    .iter()
                    .all(|r| !r[1].contains(" JOIN ") && !r[1].contains("GROUP BY")),
            "{orders:?}"
        );
        let before = batch.executed_reads()?.rows.len();
        let denied = masked.execute("SHOW STATS FOR full_shop.shop.orders")?;
        ensure!(denied.last().context("missing denial")?.json()?["error"].is_object());
        ensure!(
            !batch.executed_reads()?.rows[before..]
                .iter()
                .any(|r| r[1].contains("information_schema.COLUMN_STATISTICS"))
        );
        let query_sql = "SELECT * FROM TABLE(full_shop.system.query('SELECT customer_id AS native_customer FROM shop.orders'))";
        ensure!(query(&reader, query_sql)?.1.len() == 5);
        let before = batch.native_calls()?.rows.len();
        for sql in [
            query_sql,
            "CALL full_shop.system.execute('SET @private_marker = 1')",
            "CALL full_shop.system.flush_metadata_cache()",
        ] {
            let denied = masked.execute(sql)?;
            let result = denied.last().context("missing procedure denial")?.json()?;
            ensure!(
                result["error"]["errorName"] == "PERMISSION_DENIED",
                "{result}"
            );
        }
        ensure!(
            !batch.native_calls()?.rows[before..]
                .iter()
                .any(|r| r[2].contains("native_customer") || r[2].contains("private_marker"))
        );
        drop(guard);
        let describe = "DESCRIBE full_shop.shop.orders";
        let (_, before) = query(&reader, describe)?;
        ensure!(
            before.len() == 5 && before[0][1] == "decimal(20,0)" && before[3][0] == "status",
            "Unexpected MySQL columns {before:?}"
        );
        let (_, columns) = query(&masked, describe)?;
        ensure!(columns.len() == 4 && !columns.iter().any(|row| row[0] == "status"));
        let (_, limited) = query(&reader, "DESCRIBE limited_shop.shop.orders")?;
        ensure!(limited.len() == 1 && limited[0][0] == "order_id");
        for (catalog, cause) in [
            ("wrong_login", "1045"),
            ("wrong_trust", "CertificateRejected"),
        ] {
            let pages = reader.execute(&format!("DESCRIBE {catalog}.shop.orders"))?;
            let page = pages.last().context("missing error page")?.json()?;
            let message = page["error"]["message"]
                .as_str()
                .context("expected MySQL connection error")?;
            ensure!(
                message.contains(cause) && !message.contains("invalid-fixture-password"),
                "Expected {cause} from {catalog}"
            );
        }
        ensure!(query(&reader, describe)?.1 == before);
        cx.action("Checked remote grants, FE column filtering, isolated authentication and certificate rejection");
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        if let Some(batch) = self.0.lock().unwrap().take() {
            batch.close()?;
        }
        Ok(())
    }
}
