// SPDX-License-Identifier: Apache-2.0

//! Compare source inventories and direct requests against one mixed namespace.
use super::{
    connector::require_three_backends,
    hive_iceberg_fixture::{Entry, NAMED, database, declaration, inventory, lookup, reject},
    hive_scan_fixture::{Fixture, Reply, field, header, strings, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path, sync::Mutex};

const SHOP: &str = "warehouse_reader";
const NAMES: &[&str] = &["bad", "items", "cycle_item"];
#[derive(Default)]
pub(super) struct ShowCreate(Mutex<Option<Fixture>>);

fn schemas(user: &'static str) -> Reply {
    Reply {
        user,
        tag: "schemas".into(),
        request: [header("get_databases", 1, 2), field(1, "@east#"), vec![0]].concat(),
        answer: [
            header("get_databases", 2, 2),
            strings(0, &["sales"]),
            vec![0],
        ]
        .concat(),
    }
}

fn mixed() -> Vec<Reply> {
    let mut replies = vec![
        table(
            &[("item_id", "bigint"), ("amount", "double")],
            &[("ds", "date")],
            false,
        ),
        // A real Hive table without storage columns, and a two-catalog loop.
        lookup(SHOP, "bad", Entry::Foreign),
        lookup(SHOP, "cycle_item", Entry::Iceberg(None)),
    ];
    for user in [SHOP, NAMED] {
        replies.extend([
            schemas(user),
            database(user, "@east#sales"),
            inventory(user, "@east#sales", NAMES),
        ]);
    }
    replies.extend(NAMES.iter().map(|name| lookup(NAMED, name, Entry::Foreign)));
    replies
}

#[derive(Default)]
struct Checks(Vec<Value>);

impl Checks {
    fn expect(&mut self, actor: &TrinoClient, sql: &str, expected: &[Value]) -> Result<()> {
        let (columns, rows) = query(actor, sql).with_context(|| sql.to_owned())?;
        self.0
            .push(json!({"sql":sql,"columns":columns,"actual":rows,"expected":expected}));
        ensure!(
            rows == expected,
            "{sql}: expected {expected:?}, got {rows:?}"
        );
        Ok(())
    }

    fn denied(&mut self, actor: &TrinoClient, sql: &str, name: &str) -> Result<()> {
        let error = reject(actor, sql, name)?;
        self.0
            .push(json!({"sql":sql,"error":error["errorName"],"code":error["errorCode"]}));
        Ok(())
    }

    fn listings(&mut self, f: &Fixture, user: &impl Fn(&str) -> Result<TrinoClient>) -> Result<()> {
        let dates = user("dates")?;
        let full = user("reader")?;
        let target = user("target_only")?;
        f.install(mixed());
        self.expect(
            &dates,
            "SHOW CATALOGS LIKE 'acc%'",
            &[json!(["accounting"])],
        )?;
        self.expect(
            &dates,
            "SHOW SCHEMAS FROM accounting LIKE 'sa_es'",
            &[json!(["sales"])],
        )?;
        self.expect(
            &dates,
            "SHOW TABLES FROM accounting.sales LIKE 'cycle!_%' ESCAPE '!'",
            &[json!(["cycle_item"])],
        )?;
        self.expect(&target, "SHOW TABLES FROM accounting.sales", &[])?;
        self.expect(
            &full,
            "SHOW COLUMNS FROM accounting.sales.items LIKE 'item!_%' ESCAPE '!'",
            &[json!(["item_id", "bigint", "", ""])],
        )?;
        self.expect(
            &dates,
            "DESCRIBE accounting.sales.items",
            &[json!(["ds", "date", "partition key", ""])],
        )?;
        self.expect(
            &full,
            r#"DESCRIBE accounting.sales."items$partitions""#,
            &[json!(["ds", "date", "", ""])],
        )?;
        for catalog in ["warehouse", "accounting"] {
            self.expect(
                &dates,
                &format!("SHOW TABLES FROM {catalog}.sales"),
                &[json!(["bad"]), json!(["cycle_item"]), json!(["items"])],
            )?;
            for query in [
                format!(
                    "SELECT table_catalog,table_name,column_name,ordinal_position FROM {catalog}.information_schema.columns WHERE table_schema='sales'"
                ),
                format!(
                    "SELECT table_cat,table_name,column_name,ordinal_position FROM system.jdbc.columns WHERE table_cat='{catalog}' AND table_schem='sales'"
                ),
            ] {
                self.expect(&dates, &query, &[json!([catalog, "items", "ds", 1])])?;
                self.expect(
                    &full,
                    &format!("{query} AND column_name='ds'"),
                    &[json!([catalog, "items", "ds", 3])],
                )?;
                for name in ["bad", "cycle_item"] {
                    self.expect(&full, &format!("{query} AND table_name='{name}'"), &[])?;
                }
            }
            self.denied(
                &full,
                &format!("SHOW COLUMNS FROM {catalog}.sales.bad"),
                "HIVE_INVALID_METADATA",
            )?;
            self.denied(
                &full,
                &format!("DESCRIBE {catalog}.sales.cycle_item"),
                "TABLE_REDIRECTION_ERROR",
            )?;
        }
        ensure!(
            f.storage.request_count() == 0,
            "metadata inventory accessed object storage"
        );
        Ok(())
    }
}

impl Scenario for ShowCreate {
    fn name(&self) -> &'static str {
        "connector/hive-show-create"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.listing",
            secondary: &["trino.protocol", "trino.client", "iceberg.metadata"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let rules = root.join("warehouse.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({
                "schemas":[{"user":"schema_owner","schema":"sales","owner":true}],
                "tables":[
                    {"user":"dates","table":"items","privileges":["SELECT"],"columns":[{"name":"item_id","allow":false},{"name":"amount","allow":false}]},
                    {"user":"table_owner|system_blocked","table":"items","privileges":["OWNERSHIP"]},
                    {"privileges":["SELECT"]}
                ],
                "procedures":[]
            }))?,
        )?;
        let (fixture, mut launch) = Fixture::start_with(root, |shop| {
            let mut hive = shop.clone();
            hive.name = "warehouse".into();
            hive.properties.extend([
                ("hive.iceberg-catalog-name".into(), "accounting".into()),
                ("hive.security".into(), "file".into()),
                ("security.config-file".into(), rules.display().to_string()),
            ]);
            let mut ice = shop.clone();
            ice.name = "accounting".into();
            ice.properties.extend([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "hive_metastore".into()),
                ("hive.metastore.username".into(), NAMED.into()),
                ("iceberg.hive-catalog-name".into(), "warehouse".into()),
            ]);
            ice.extension = Some(BTreeMap::from([(
                "hms.warehouse".into(),
                "s3://warehouse".into(),
            )]));
            vec![hive, ice]
        })?;
        let system = root.join("system.json");
        fs::write(
            &system,
            serde_json::to_vec(&json!({
                "system_information":[{"allow":["read"]}],
                "schemas":[{"user":"schema_owner|reader","schema":"sales","owner":true}],
                "tables":[
                    {"user":"target_only|table_owner","catalog":"accounting","privileges":[]},
                    {"user":"table_owner|reader","catalog":"warehouse","privileges":["OWNERSHIP","SELECT"]},
                    {"user":"ice_owner","catalog":"accounting","privileges":["OWNERSHIP"]},
                    {"privileges":["SELECT"]}
                ]
            }))?,
        )?;
        let policy = root.join("policy.properties");
        fs::write(
            &policy,
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                system.display()
            ),
        )?;
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "access-control.config-files",
            policy.display().to_string(),
        );
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let dir = cx.scenario_root().canonicalize()?;
        let port = cx.trino_port();
        let deadline = cx.deadline();
        let user = |name: &str| TrinoClient::new(port, name, deadline, &dir.join(name));
        let lock = self.0.lock().unwrap();
        let f = lock.as_ref().context("missing discovery fixture")?;
        let mut checks = Checks::default();
        cx.action("compare mixed inventories and directed requests across catalog boundaries");
        let result = checks.listings(f, &user);
        fs::write(
            dir.join("discovery.json"),
            serde_json::to_vec_pretty(&checks.0)?,
        )?;
        result
    }
}
