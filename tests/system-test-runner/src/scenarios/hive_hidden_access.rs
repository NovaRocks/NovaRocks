// SPDX-License-Identifier: Apache-2.0

//! Compare SQL file constants against the uploader's immutable inventory.
//! The two catalogs share object names but have different metadata providers.
use super::{
    connector::require_three_backends,
    hive_iceberg_fixture::{
        Entry, NAMED, ROOT, UUID, database, declaration, inventory, lookup, put, reject, snapshots,
    },
    hive_scan_fixture::{
        Fixture, Format, Reply, details, filtered_names, names, part, table, table_at, table_with,
    },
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

const DATA: &[(&str, &str)] = &[("amount", "bigint")];
const KEYS: &[(&str, &str)] = &[("p", "int")];
const SHOP: &str = "warehouse_reader";
const FIRST: &str = "s3://warehouse/files/first";
const SECOND: &str = "s3://warehouse/files/second";
const RELATION: &str = r#"warehouse.sales."items$partitions""#;

#[derive(Default)]
pub(super) struct HiddenAccess(Mutex<Option<Fixture>>);

fn metadata_replies(definition: Reply) -> Vec<Reply> {
    vec![
        definition,
        lookup(NAMED, "items", Entry::Foreign),
        database(SHOP, "@east#sales"),
        database(NAMED, "@east#sales"),
        inventory(SHOP, "@east#sales", &["items"]),
        inventory(NAMED, "@east#sales", &["items"]),
    ]
}

struct Checks<'a> {
    fixture: &'a Fixture,
    results: Vec<Value>,
}

impl Checks<'_> {
    fn expect(&mut self, actor: &TrinoClient, sql: &str, expected: &[Value]) -> Result<Vec<Value>> {
        let before = self.fixture.storage.request_log().len();
        let (columns, rows) = query(actor, sql).with_context(|| sql.to_string())?;
        let log = self.fixture.storage.request_log();
        let requests = log[before..]
            .iter()
            .map(|r| json!([r.method, r.path, r.bytes_written]))
            .collect::<Vec<_>>();
        self.results.push(json!({"sql":sql,"columns":columns,"actual":rows,"expected":expected,"requests":requests,"hms":self.fixture.observed()}));
        ensure!(
            rows == expected,
            "{sql}: expected {expected:?}, got {rows:?}"
        );
        Ok(columns)
    }

    fn files(&mut self, actor: &TrinoClient) -> Result<()> {
        let f = self.fixture;
        f.put_amounts_in("warehouse", "files/first", &[5, 10])?;
        f.put_amounts_in("warehouse", "files/second", &[20])?;
        f.storage.set_last_modified_for_test(
            "warehouse",
            "files/first",
            "2024-02-29T01:02:03.456Z",
        )?;
        f.storage.set_last_modified_for_test(
            "warehouse",
            "files/second",
            "2025-03-18T22:11:00.789Z",
        )?;
        let inventory = f.storage.object_snapshot_for_test();
        let size = |key: &str| {
            inventory
                .iter()
                .find(|o| o.key == key)
                .map(|o| o.bytes.len())
                .context("missing uploaded Parquet object")
        };
        let a = size("files/first")?;
        let b = size("files/second")?;
        ensure!(a != b && a > 256 && b > 256);
        let ordinary = || {
            table_at(
                DATA,
                &[],
                false,
                None,
                "s3://warehouse/files",
                Format::Parquet,
            )
        };
        f.install(vec![ordinary()]);
        let cols = self.expect(
            actor,
            r#"WITH SESSION shop.parquet_max_split_size = '128B'
            SELECT "$path", "$file_size", "$file_modified_time" FROM shop.sales.items ORDER BY 1"#,
            &[
                json!([FIRST, a, "2024-02-29 01:02:03.456 UTC"]),
                json!([FIRST, a, "2024-02-29 01:02:03.456 UTC"]),
                json!([SECOND, b, "2025-03-18 22:11:00.789 UTC"]),
            ],
        )?;
        let types = cols.iter().map(|c| c["type"].as_str()).collect::<Vec<_>>();
        ensure!(
            types
                == [
                    Some("varchar"),
                    Some("bigint"),
                    Some("timestamp(3) with time zone")
                ],
            "{cols:?}"
        );
        let cols = self.expect(
            actor,
            "SELECT * FROM shop.sales.items ORDER BY 1",
            &[json!([5]), json!([10]), json!([20])],
        )?;
        ensure!(cols.len() == 1 && cols[0]["name"] == "amount");
        reject(
            actor,
            r#"SELECT "$partition" FROM shop.sales.items"#,
            "COLUMN_NOT_FOUND",
        )?;
        for condition in [
            format!(r#""$path" = '{FIRST}'"#),
            r#"ends_with("$path", '/first')"#.to_owned(),
        ] {
            let mark = f.storage.request_log().len();
            self.expect(
                actor,
                &format!("SELECT count(*),sum(amount) FROM shop.sales.items WHERE {condition}"),
                &[json!([2, 15])],
            )?;
            let log = f.storage.request_log();
            let data = &log[mark..];
            ensure!(
                data.iter().any(|r| r.method == "GET"
                    && r.path == "/warehouse/files/first"
                    && r.bytes_written > 0)
                    && !data
                        .iter()
                        .any(|r| r.method == "GET" && r.path == "/warehouse/files/second"),
                "{condition}: {data:?}"
            );
        }
        self.expect(
            actor,
            &format!(
                r#"SELECT sum(amount) FROM shop.sales.items WHERE "$path" = '{FIRST}' OR amount=20"#
            ),
            &[json!([35])],
        )?;

        put(
            &f.storage,
            "links/manifest",
            format!("{FIRST}\n{SECOND}\n{FIRST}\n").into_bytes(),
        )?;
        f.install(vec![table_at(
            DATA,
            &[],
            false,
            None,
            "s3://warehouse/links",
            Format::SymlinkParquet,
        )]);
        self.expect(actor,r#"SELECT "$path","$file_size",count(*),sum(amount) FROM shop.sales.items GROUP BY 1,2 ORDER BY 1"#,
            &[json!([FIRST,a,4,30]),json!([SECOND,b,1,20])])?;

        f.put_amounts_in("warehouse", "padded/file", &[7])?;
        f.put_amounts_in("warehouse", "plain/file", &[70])?;
        f.install(vec![
            table(DATA, KEYS, false),
            names(&["p=007", "p=7"]),
            details(
                &["p=007", "p=7"],
                &[
                    part("7", "s3://warehouse/plain", true),
                    part("007", "s3://warehouse/padded", true),
                ],
            ),
        ]);
        self.expect(
            actor,
            r#"SELECT "$partition",p,amount FROM shop.sales.items ORDER BY 1"#,
            &[json!(["p=007", 7, 7]), json!(["p=7", 7, 70])],
        )?;
        Ok(())
    }

    fn metadata(&mut self, client: &impl Fn(&str) -> Result<TrinoClient>) -> Result<()> {
        let f = self.fixture;
        let start = f.storage.request_count();
        let reader = client("reader")?;
        let allowed = client("base_only")?;
        let blocked = client("suffix_only")?;
        let system = client("system_denied")?;
        let mut replies = metadata_replies(table(DATA, KEYS, false));
        replies.extend([
            names(&["p=007", "p=7", "p=8"]),
            filtered_names(&[""], &["p=007", "p=7", "p=8"]),
        ]);
        f.install(replies);
        for name in [RELATION, r#"accounting.sales."items$partitions""#] {
            let sql = format!("SELECT * FROM {name} ORDER BY p");
            let cols = self.expect(&allowed, &sql, &[json!([7]), json!([7]), json!([8])])?;
            ensure!(
                cols.len() == 1 && cols[0]["type"] == "integer" && cols[0]["name"] == "p",
                "{cols:?}"
            );
            self.expect(
                &reader,
                &format!("SELECT count(*) FROM {name} WHERE p=7"),
                &[json!([2])],
            )?;
            let show = format!("SHOW COLUMNS FROM {name}");
            let rows = query(&allowed, &show)?.1;
            ensure!(
                rows.len() == 1 && rows[0][0] == "p" && rows[0][1] == "integer",
                "{show}: {rows:?}"
            );
            for user in [&blocked, &system] {
                let mark = f.observed().len();
                for statement in [&format!("SELECT p FROM {name}"), &show] {
                    let failure = reject(user, statement, "PERMISSION_DENIED")?;
                    self.results
                        .push(json!({"sql":statement,"refusal":failure["errorName"]}));
                }
                ensure!(
                    !f.observed()[mark..].iter().any(|tag| tag == "names"
                        || tag.starts_with("parts ")
                        || tag.starts_with("details ")),
                    "looked up partitions before authorization"
                );
            }
        }
        let properties = [("a", "001"), ("Z", " A ")];
        f.install(metadata_replies(table_with(
            DATA,
            &[],
            false,
            Some(&properties),
        )));
        let sql = r#"SELECT * FROM warehouse.sales."items$properties""#;
        let cols = self.expect(&allowed, sql, &[json!([" A ", "001"])])?;
        ensure!(
            cols.len() == 2
                && cols[0]["name"] == "z"
                && cols[1]["name"] == "a"
                && cols.iter().all(|c| c["type"] == "varchar"),
            "{cols:?}"
        );
        self.expect(
            &reader,
            r#"SELECT a,z,a FROM accounting.sales."items$properties""#,
            &[json!(["001", " A ", "001"])],
        )?;
        reject(
            &blocked,
            r#"SELECT a FROM warehouse.sales."items$properties""#,
            "PERMISSION_DENIED",
        )?;
        f.install(metadata_replies(table(DATA, &[], false)));
        self.expect(
            &reader,
            r#"SELECT count(*) FROM shop.sales."items$properties""#,
            &[json!([1])],
        )?;
        let projected = [
            ("projection.enabled", "true"),
            ("projection.p.type", "integer"),
            ("projection.p.range", "1,5"),
            ("projection.p.interval", "2"),
            ("projection.p.digits", "2"),
        ];
        f.install(metadata_replies(table_with(
            DATA,
            KEYS,
            false,
            Some(&projected),
        )));
        self.expect(
            &reader,
            &format!("SELECT p FROM {RELATION} WHERE p>=2 ORDER BY p"),
            &[json!([3]), json!([5])],
        )?;

        for collision in [false, true] {
            let mut replies = metadata_replies(table(DATA, &[], false));
            replies.push(lookup(
                SHOP,
                "items$partitions",
                if collision {
                    Entry::Foreign
                } else {
                    Entry::Absent
                },
            ));
            f.install(replies);
            for (name, missing) in [
                (RELATION, "TABLE_NOT_FOUND"),
                (
                    r#"accounting.sales."items$partitions""#,
                    "TABLE_REDIRECTION_ERROR",
                ),
            ] {
                let sql = format!("SELECT * FROM {name}");
                let error = reject(
                    &reader,
                    &sql,
                    if collision {
                        "HIVE_INVALID_METADATA"
                    } else {
                        missing
                    },
                )?;
                if collision {
                    ensure!(
                        error["errorCode"] == 0x0100_000c && error["errorType"] == "EXTERNAL",
                        "{error}"
                    );
                }
                self.results.push(json!({"sql":sql,"physical_collision":collision,"name":error["errorName"],"code":error["errorCode"]}));
            }
        }
        ensure!(
            f.storage.request_count() == start,
            "Hive metadata touched storage"
        );
        Ok(())
    }

    fn iceberg(&mut self, actor: &TrinoClient, dir: &Path) -> Result<()> {
        let f = self.fixture;
        f.runtime
            .block_on(snapshots(&f.storage, dir, "refunds", UUID, &[2, 5]))?;
        let pointer = format!("{ROOT}/v2.metadata.json");
        f.install(vec![
            lookup(SHOP, "refunds", Entry::Iceberg(Some(&pointer))),
            lookup(NAMED, "refunds", Entry::Iceberg(Some(&pointer))),
            database(SHOP, "@east#sales"),
            database(NAMED, "@east#sales"),
        ]);
        for catalog in ["accounting", "warehouse"] {
            self.expect(
                actor,
                &format!(
                    r#"SELECT record_count,file_count FROM {catalog}.sales."refunds$partitions""#
                ),
                &[json!([2, 2])],
            )?;
        }
        Ok(())
    }
}

impl Scenario for HiddenAccess {
    fn name(&self) -> &'static str {
        "connector/hive-hidden-access"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.listing",
            secondary: &[
                "catalog.planning",
                "query.result",
                "object-storage",
                "trino.protocol",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        // The connector lists the actual relation. Give it a non-read
        // privilege there, and SELECT only on the base table (ADR-0489).
        let rules = root.join("warehouse.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({
                "schemas":[],
                "tables":[
                    {"user":"base_only","schema":"sales","table":"items","privileges":["SELECT"]},
                    {"user":"base_only","schema":"sales","table":"items[$].*","privileges":["INSERT"]},
                    {"user":"base_only","privileges":[]},
                    {"user":"suffix_only","schema":"sales","table":r"items\$(partitions|properties)","privileges":["SELECT"]},
                    {"user":"suffix_only","privileges":[]},
                    {"privileges":["SELECT"]}
                ],
                "procedures":[]
            }))?,
        )?;
        let (fixture, mut launch) = Fixture::start_with(root, |shop| {
            let mut warehouse = shop.clone();
            warehouse.name = "warehouse".into();
            warehouse.properties.extend([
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
            vec![warehouse, ice]
        })?;
        let system = root.join("system.json");
        fs::write(
            &system,
            serde_json::to_vec(&json!({
                "system_information":[{"allow":["read"]}],
                "tables":[
                    {"user":"system_denied","catalog":"warehouse","table":r"items\$partitions","privileges":[]},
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
        let client = |user: &str| TrinoClient::new(port, user, deadline, &dir.join(user));
        let actor = client("data_reader")?;
        let guard = self.0.lock().unwrap();
        let fixture = guard.as_ref().context("missing Hive file fixture")?;
        let mut checks = Checks {
            fixture,
            results: Vec::new(),
        };
        let outcome = (|| {
            cx.action("compare file values and reads with the uploaded inventory");
            checks.files(&actor)?;
            cx.action("resolve Hive metadata under base-column and actual-object rules");
            checks.metadata(&client)?;
            cx.action("preserve Iceberg partition aggregates after redirection");
            checks.iceberg(&actor, &dir)
        })();
        fs::write(
            dir.join("hidden.json"),
            serde_json::to_vec_pretty(&checks.results)?,
        )?;
        outcome
    }
}
