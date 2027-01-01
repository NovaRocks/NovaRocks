// SPDX-License-Identifier: Apache-2.0

//! Compare source inventories and direct requests against one mixed namespace.
use super::{
    connector::require_three_backends,
    hive_iceberg_fixture::{
        Entry, NAMED, ROOT, UUID, database, declaration, inventory, lookup, reject, snapshots,
    },
    hive_scan_fixture::{Fixture, Reply, field, header, list, strings, table, text},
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

fn defined_schema(user: &'static str) -> Reply {
    Reply {
        answer: [
            header("get_database", 2, 2),
            vec![12, 0, 0],
            field(1, "sales"),
            field(3, "s3://warehouse/d'1"),
            field(6, "team\"east"),
            vec![8, 0, 7, 0, 0, 0, 2],
            field(8, "east"),
            vec![0, 0],
        ]
        .concat(),
        ..database(user, "@east#sales")
    }
}

fn absent_schema() -> Reply {
    Reply {
        answer: [
            header("get_database", 2, 2),
            vec![12, 0, 1],
            field(1, "missing"),
            vec![0, 0],
        ]
        .concat(),
        ..database(SHOP, "@east#absent")
    }
}

// A projected external table with comments, an output format, and a private
// HMS parameter. Readers only need the input format for ordinary scans.
fn hive_definition() -> Reply {
    let parameters = [
        ("comment", "owner's table"),
        ("projection.enabled", "true"),
        ("projection.p.type", "integer"),
        ("projection.p.range", "1,5"),
        ("projection.p.interval", "2"),
        ("arbitrary", "must not appear"),
    ];
    let mut map = vec![13, 0, 9, 11, 11];
    map.extend((parameters.len() as i32).to_be_bytes());
    for (k, v) in parameters {
        map.extend(text(k));
        map.extend(text(v));
    }
    Reply {
        answer: [
            header("get_table_req", 2, 2),
            vec![12, 0, 0, 12, 0, 1],
            field(1, "items"),
            field(2, "sales"),
            vec![12, 0, 7],
            list(
                1,
                12,
                &[[
                    field(1, "odd\"name"),
                    field(2, "struct<value_id:int,label:string>"),
                    field(3, "column's label"),
                    vec![0],
                ]
                .concat()],
            ),
            field(2, "s3://warehouse/d'1"),
            field(
                3,
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            ),
            field(
                4,
                "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            ),
            vec![12, 0, 7],
            field(
                2,
                "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
            ),
            vec![0, 0],
            list(8, 12, &[[field(1, "p"), field(2, "int"), vec![0]].concat()]),
            map,
            field(12, "EXTERNAL_TABLE"),
            field(17, "east"),
            vec![0, 0, 0],
        ]
        .concat(),
        ..lookup(SHOP, "items", Entry::Foreign)
    }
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

    fn ddl(&mut self, actor: &TrinoClient, sql: &str, label: &str) -> Result<String> {
        let (columns, rows) = query(actor, sql).with_context(|| sql.to_owned())?;
        ensure!(
            columns.len() == 1
                && columns[0]["name"] == label
                && columns[0]["type"] == "varchar"
                && rows.len() == 1
                && rows[0].as_array().is_some_and(|r| r.len() == 1),
            "{sql}: expected one {label} varchar cell, got {columns:?} {rows:?}"
        );
        let ddl = rows[0][0].as_str().context("missing CREATE text")?;
        self.0.push(json!({"sql":sql,"columns":columns,"ddl":ddl}));
        Ok(ddl.to_owned())
    }

    fn definitions(
        &mut self,
        f: &Fixture,
        user: &impl Fn(&str) -> Result<TrinoClient>,
        dir: &Path,
    ) -> Result<()> {
        let owner = user("table_owner")?;
        self.denied(
            &owner,
            "SHOW CREATE TABLE warehouse.sales.cycle_item",
            "TABLE_REDIRECTION_ERROR",
        )?;
        self.denied(
            &owner,
            "SHOW CREATE TABLE warehouse.sales.bad",
            "HIVE_INVALID_METADATA",
        )?;
        self.denied(
            &owner,
            "SHOW CREATE TABLE system.runtime.nodes",
            "NOT_SUPPORTED",
        )?;
        f.install(vec![
            hive_definition(),
            lookup(NAMED, "items", Entry::Foreign),
            defined_schema(SHOP),
            defined_schema(NAMED),
            absent_schema(),
        ]);
        let reader = user("ddl_reader")?;
        let table = "SHOW CREATE TABLE warehouse.sales.items";
        let schema = "SHOW CREATE SCHEMA warehouse.sales";
        // These denials come from different layers of access control.
        self.denied(&user("system_blocked")?, table, "PERMISSION_DENIED")?;
        self.denied(&reader, table, "PERMISSION_DENIED")?;
        self.denied(&reader, schema, "PERMISSION_DENIED")?;
        self.denied(&owner, schema, "PERMISSION_DENIED")?;
        self.denied(
            &owner,
            "SHOW CREATE SCHEMA warehouse.absent",
            "SCHEMA_NOT_FOUND",
        )?;
        let hive = self.ddl(&owner, table, "Create Table")?;
        let via = self.ddl(
            &owner,
            "SHOW CREATE TABLE accounting.sales.items",
            "Create Table",
        )?;
        ensure!(
            via == hive,
            "redirect changed Hive definition: {via} vs {hive}"
        );
        for part in [
            "CREATE TABLE warehouse.sales.items",
            r#""odd""name" ROW(value_id integer, label varchar)"#,
            "COMMENT 'column''s label'",
            "COMMENT 'owner''s table'",
            "p integer",
            "partition_projection_type = 'INTEGER'",
            "partition_projection_interval = 2",
            "partitioned_by = ARRAY['p']",
            "format = 'PARQUET'",
            "external_location = 's3://warehouse/d''1'",
        ] {
            ensure!(hive.contains(part), "missing {part} in {hive}");
        }
        ensure!(
            !hive.contains("arbitrary")
                && !hive.contains("must not appear")
                && !hive.contains("$path"),
            "non-public fields in {hive}"
        );
        let db = self.ddl(&user("schema_owner")?, schema, "Create Schema")?;
        ensure!(
            db.starts_with("CREATE SCHEMA warehouse.sales")
                && db.contains("location = 's3://warehouse/d''1'")
                && !db.contains("AUTHORIZATION"),
            "{db}"
        );
        let ice = self.ddl(
            &reader,
            "SHOW CREATE SCHEMA accounting.sales",
            "Create Schema",
        )?;
        ensure!(
            ice.starts_with(r#"CREATE SCHEMA accounting.sales AUTHORIZATION ROLE "team""east""#)
                && ice.contains("location = 's3://warehouse/d''1'"),
            "{ice}"
        );
        ensure!(
            f.storage.request_count() == 0,
            "HMS definitions accessed object storage"
        );
        f.runtime
            .block_on(snapshots(&f.storage, dir, "refunds", UUID, &[2, 5]))?;
        let pointer = format!("{ROOT}/v2.metadata.json");
        f.install(vec![
            lookup(SHOP, "refunds", Entry::Iceberg(Some(&pointer))),
            lookup(NAMED, "refunds", Entry::Iceberg(Some(&pointer))),
            database(SHOP, "@east#sales"),
            database(NAMED, "@east#sales"),
        ]);
        let ice_owner = user("ice_owner")?;
        let direct = self.ddl(
            &ice_owner,
            "SHOW CREATE TABLE accounting.sales.refunds",
            "Create Table",
        )?;
        let via = self.ddl(
            &ice_owner,
            "SHOW CREATE TABLE warehouse.sales.refunds",
            "Create Table",
        )?;
        ensure!(
            direct == via
                && direct.starts_with("CREATE TABLE accounting.sales.refunds")
                && direct.contains("amount bigint")
                && direct.contains("format = 'PARQUET'"),
            "{direct} vs {via}"
        );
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
                "schemas":[{"user":"schema_owner|reader|ddl_reader","schema":"sales","owner":true}],
                "tables":[
                    {"user":"target_only|table_owner","catalog":"accounting","privileges":[]},
                    {"user":"table_owner|reader|ddl_reader","catalog":"warehouse","privileges":["OWNERSHIP","SELECT"]},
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
        let result = checks
            .listings(f, &user)
            .and_then(|()| checks.definitions(f, &user, &dir));
        fs::write(
            dir.join("discovery.json"),
            serde_json::to_vec_pretty(&checks.0)?,
        )?;
        result
    }
}
