// SPDX-License-Identifier: Apache-2.0

//! Separate source listing, target column visibility and protected data access.
use super::{
    connector::require_three_backends,
    hive_iceberg_fixture::{Entry, NAMED, database, declaration, inventory, lookup, reject},
    hive_scan_fixture::{Fixture, details, names, partition, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use arrow_array::{Int32Array, Int64Array, RecordBatch};
use novarocks_cluster_harness::{RoleFile, RoleTarget, loopback_s3::LoopbackS3Object};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

const SHOP: &str = "warehouse_reader";
const DAY: &str = "ds = DATE '2026-01-01'";
const FIELDS: &[(&str, &str)] = &[("user_id", "bigint"), ("amount", "bigint")];
#[derive(Default)]
pub(super) struct Authorization(Mutex<Option<Fixture>>);

fn expect(actor: &TrinoClient, sql: &str, expected: &[Value]) -> Result<()> {
    let actual = query(actor, sql)?.1;
    ensure!(
        actual == expected,
        "{sql}: expected {expected:?}, got {actual:?}"
    );
    Ok(())
}

fn install(f: &Fixture) -> Result<()> {
    let rows = RecordBatch::try_from_iter([
        (
            "user_id",
            Arc::new(Int32Array::from(vec![1, 2])) as arrow_array::ArrayRef,
        ),
        (
            "amount",
            Arc::new(Int64Array::from(vec![10, 25])) as arrow_array::ArrayRef,
        ),
    ])?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), rows.schema(), None)?;
    writer.write(&rows)?;
    f.storage.replace_object_for_test(LoopbackS3Object {
        bucket: "current".into(),
        key: "day/part.parquet".into(),
        bytes: writer.into_inner()?,
    })?;
    f.install(vec![
        table(FIELDS, &[("ds", "date")], false),
        lookup(NAMED, "items", Entry::Foreign),
        database(SHOP, "@east#sales"),
        database(NAMED, "@east#sales"),
        inventory(NAMED, "@east#sales", &["items"]),
        inventory(SHOP, "@east#sales", &["items"]),
        names(&["ds=2026-01-01"]),
        super::hive_scan_fixture::filtered_names(&[""], &["ds=2026-01-01"]),
        details(
            &["ds=2026-01-01"],
            // The policy needs user_id even when the SQL only names amount.
            &[partition(
                "2026-01-01",
                "s3a://current/day",
                &[("user_id", "int"), ("amount", "bigint")],
                true,
            )],
        ),
    ]);
    Ok(())
}

impl Scenario for Authorization {
    fn name(&self) -> &'static str {
        "connector/hive-read-authorization"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.listing")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let rules = root.join("warehouse.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({"warehouse":{
                "schemas":[],
                "tables":[
                    {"user":"dates","schema":"sales","table":"items","privileges":["SELECT"],
                     "columns":[{"name":"user_id","allow":false},{"name":"amount","allow":false}]},
                    {"user":"filtered|empty|duplicate","schema":"sales","table":"items","privileges":["SELECT"],
                     "filter":"user_id = 2","columns":[{"name":"amount","mask":"CAST(0 AS BIGINT)"}]},
                    {"user":"blocked","privileges":[]},
                    {"privileges":["SELECT"]}
                ],
                "procedures":[]
            }}))?,
        )?;
        let (fixture, mut launch) = Fixture::start_with(root, |shop| {
            let hive = |name: &str, mode: &str| {
                let mut copy = shop.clone();
                copy.name = name.into();
                copy.properties.insert("hive.security".into(), mode.into());
                copy
            };
            let mut file = hive("warehouse", "file");
            file.properties
                .insert("security.config-file".into(), rules.display().to_string());
            file.properties
                .insert("security.json-pointer".into(), "/warehouse".into());
            let mut ice = shop.clone();
            ice.name = "accounting".into();
            for (key, value) in [
                ("connector.name", "iceberg"),
                ("iceberg.catalog.type", "hive_metastore"),
                ("hive.metastore.username", NAMED),
                ("iceberg.hive-catalog-name", "warehouse"),
            ] {
                ice.properties.insert(key.into(), value.into());
            }
            ice.extension = Some(BTreeMap::from([(
                "hms.warehouse".into(),
                "s3://warehouse".into(),
            )]));
            // Exercise the registered procedure dispatcher with no live
            // database. Authorization must precede argument and remote work.
            let mut routines = shop.clone();
            routines.name = "routines".into();
            routines.properties = BTreeMap::from([
                ("connector.name".into(), "mysql".into()),
                ("connection-url".into(), "jdbc:mysql://127.0.0.1:1/".into()),
                ("connection-user".into(), "fixture".into()),
                ("connection-password".into(), "fixture".into()),
            ]);
            vec![
                routines,
                file,
                ice,
                hive("restricted", "read-only"),
                hive("delegated", "system"),
            ]
        })?;
        let system = root.join("system.json");
        fs::write(
            &system,
            serde_json::to_vec(&json!({
                "system_information":[{"allow":["read"]}],
                "procedures":[],
                "schemas":[],
                "tables":[
                    {"user":"empty","catalog":"warehouse","table":"items","privileges":["SELECT"],"filter":"user_id = 1"},
                    {"user":"filtered","catalog":"warehouse","table":"items","privileges":["SELECT"],"filter":"amount > 0"},
                    {"user":"duplicate","catalog":"warehouse","table":"items","privileges":["SELECT"],"columns":[{"name":"amount","mask":"CAST(3 AS BIGINT)"}]},
                    {"user":"system_denied","table":"items","privileges":[]},
                    {"user":"target_only","catalog":"accounting","table":"items","privileges":[]},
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
        let f = lock
            .as_ref()
            .context("missing Hive authorization fixture")?;
        install(f)?;
        let dates = user("dates")?;
        let empty = user("empty")?;
        let duplicate = user("duplicate")?;
        let filtered = user("filtered")?;
        let hidden = user("blocked")?;
        let target = user("target_only")?;
        let mut errors = Vec::new();
        cx.action("filter table names at the source and column names at the destination");
        expect(
            &hidden,
            "SHOW TABLES FROM accounting.sales",
            &[json!(["items"])],
        )?;
        expect(&target, "SHOW TABLES FROM accounting.sales", &[])?;
        for catalog in ["warehouse", "accounting"] {
            let name = format!("{catalog}.sales.items");
            let columns = query(&dates, &format!("SHOW COLUMNS FROM {name}"))?.1;
            ensure!(
                columns.len() == 1 && columns[0][0] == "ds" && columns[0][1] == "date",
                "{name}: {columns:?}"
            );
            let info = format!(
                "SELECT table_catalog,column_name,ordinal_position FROM {catalog}.information_schema.columns WHERE table_schema='sales' AND table_name='items'"
            );
            expect(&dates, &info, &[json!([catalog, "ds", 1])])?;
            expect(&hidden, &info, &[])?;
            if catalog == "accounting" {
                expect(&target, &info, &[])?;
                expect(
                    &dates,
                    "SELECT table_cat,column_name,ordinal_position FROM system.jdbc.columns WHERE table_cat='accounting' AND table_schem='sales' AND table_name='items'",
                    &[json!(["accounting", "ds", 1])],
                )?;
            }
            expect(
                &dates,
                &format!("SELECT ds FROM {name} WHERE {DAY}"),
                &[json!(["2026-01-01"]), json!(["2026-01-01"])],
            )?;
            expect(
                &filtered,
                &format!("SELECT count(*),sum(amount) FROM {name} WHERE {DAY}"),
                &[json!([1, 0])],
            )?;
            expect(
                &empty,
                &format!("SELECT count(*) FROM {name} WHERE {DAY}"),
                &[json!([0])],
            )?;
            expect(
                &target,
                &format!("SELECT sum(amount) FROM {name} WHERE {DAY}"),
                &[json!([35])],
            )?;
            let before = f.storage.request_log().len();
            for sql in [
                format!("SELECT amount FROM {name}"),
                format!("EXPLAIN SELECT amount FROM {name}"),
                format!("SHOW STATS FOR {name}"),
            ] {
                errors.push(reject(&dates, &sql, "PERMISSION_DENIED")?);
            }
            let select = format!("SELECT amount FROM {name}");
            errors.push(reject(&hidden, &select, "PERMISSION_DENIED")?);
            errors.push(reject(&duplicate, &select, "INVALID_COLUMN_MASK")?);
            ensure!(
                f.storage.request_log()[before..]
                    .iter()
                    .all(|r| !r.path.ends_with(".parquet")),
                "denied access opened data"
            );
        }
        cx.action("retain system checks in every security mode and reject procedures before argument evaluation");
        let denied = user("system_denied")?;
        for catalog in ["shop", "restricted", "delegated", "warehouse"] {
            let sql = format!("SELECT sum(amount) FROM {catalog}.sales.items WHERE {DAY}");
            expect(&target, &sql, &[json!([35])])?;
            let before = f.storage.request_log().len();
            errors.push(reject(&denied, &sql, "PERMISSION_DENIED")?);
            ensure!(
                f.storage.request_log()[before..]
                    .iter()
                    .all(|r| !r.path.ends_with(".parquet"))
            );
        }
        let before = (f.observed(), f.storage.request_log().len());
        for call in [
            "CALL routines.system.flush_metadata_cache()",
            "CALL routines.system.execute(query => CAST(1 / 0 AS VARCHAR))",
        ] {
            errors.push(reject(&dates, call, "PERMISSION_DENIED")?);
        }
        ensure!(
            before == (f.observed(), f.storage.request_log().len()),
            "procedure denial reached external storage"
        );
        fs::write(
            dir.join("authorization.json"),
            serde_json::to_vec_pretty(&json!({"failures":errors,"calls":f.observed()}))?,
        )?;
        Ok(())
    }
}
