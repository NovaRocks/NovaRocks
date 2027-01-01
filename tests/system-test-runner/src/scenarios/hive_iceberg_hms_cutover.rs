// SPDX-License-Identifier: Apache-2.0

//! Read an independently authored Iceberg v2 table through the metastore.
//! The two snapshots have fixed identities. Only the HMS pointer advances.
use super::hive_iceberg_fixture::{
    DEFAULT, Entry, NAMED, ROOT, UUID, database, lookup, put, snapshots,
};
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{Fixture, READERS, Reply, field, header, list, strings, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::preconfigured_catalog::RoleCatalogFixture;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path, sync::Mutex};
const CURRENT: &str = "SELECT sum(amount) FROM accounting.sales.refunds";

fn filtered(user: &'static str, db: &str) -> Reply {
    let method = "get_table_names_by_filter";
    let predicate = r#"hive_filter_field_params__table_type = "iceberg" or hive_filter_field_params__table_type = "ICEBERG""#;
    Reply {
        user,
        tag: format!("native {db}"),
        request: [
            header(method, 1, 2),
            field(1, db),
            field(2, predicate),
            vec![6, 0, 3, 255, 255, 0],
        ]
        .concat(),
        answer: [header(method, 2, 2), strings(0, &["refunds"]), vec![0]].concat(),
    }
}

fn inventory() -> Reply {
    let method = "get_table_meta";
    let summary = |name: &str| {
        [
            field(1, "sales"),
            field(2, name),
            field(3, "EXTERNAL_TABLE"),
            vec![0],
        ]
        .concat()
    };
    Reply {
        user: DEFAULT,
        tag: "inventory".into(),
        request: [
            header(method, 1, 2),
            field(1, "sales"),
            field(2, "*"),
            strings(3, &[]),
            vec![0],
        ]
        .concat(),
        answer: [
            header(method, 2, 2),
            list(0, 12, &[summary("items"), summary("refunds")]),
            vec![0],
        ]
        .concat(),
    }
}
#[derive(Default)]
pub(super) struct IcebergHms(Mutex<Option<Fixture>>);
impl Scenario for IcebergHms {
    fn name(&self) -> &'static str {
        "connector/hive-iceberg-hms-cutover"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.interop")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        super::hive_iceberg_fixture::declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |hive| {
            let installed = |name: &str, user: &str, named: bool| {
                let mut catalog: RoleCatalogFixture = hive.clone();
                catalog.name = name.into();
                let p = &mut catalog.properties;
                p.insert("connector.name".into(), "iceberg".into());
                p.insert("iceberg.catalog.type".into(), "hive_metastore".into());
                p.insert("hive.metastore.username".into(), user.into());
                if !named {
                    p.remove("hive.metastore.thrift.catalog-name");
                }
                catalog.extension = Some(BTreeMap::from([(
                    "hms.warehouse".into(),
                    "s3://warehouse".into(),
                )]));
                catalog
            };
            vec![
                installed("accounting", DEFAULT, false),
                installed("regional", NAMED, true),
            ]
        })?;
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let lock = self.0.lock().unwrap();
        let f = lock.as_ref().context("missing Iceberg fixture")?;
        let dir = cx.scenario_root().canonicalize()?;
        f.runtime
            .block_on(snapshots(&f.storage, &dir, "refunds", UUID, &[2, 5]))?;
        f.runtime.block_on(snapshots(
            &f.storage,
            &dir,
            "regional",
            "fa34427a-4168-42bf-8048-7b4c8da0e971",
            &[20],
        ))?;
        let publish = |state: Entry<'_>| {
            f.install(vec![
                lookup(DEFAULT, "refunds", state),
                database(DEFAULT, "sales"),
                database(NAMED, "@east#sales"),
                filtered(DEFAULT, "sales"),
                filtered(NAMED, "@east#sales"),
                Reply {
                    user: DEFAULT,
                    tag: "databases".into(),
                    request: [header("get_all_databases", 1, 2), vec![0]].concat(),
                    answer: [
                        header("get_all_databases", 2, 2),
                        strings(0, &["sales"]),
                        vec![0],
                    ]
                    .concat(),
                },
                lookup(
                    NAMED,
                    "refunds",
                    Entry::Iceberg(Some("s3://warehouse/regional/v1.metadata.json")),
                ),
                table(&[("amount", "bigint")], &[], false),
                inventory(),
            ])
        };
        let set = |seq: i64| {
            publish(Entry::Iceberg(Some(&format!(
                "{ROOT}/v{seq}.metadata.json"
            ))))
        };
        let sum = |sql: &str, expected: i64| -> Result<()> {
            let rows = query(&actor, sql)?.1;
            ensure!(
                rows == [json!([expected])],
                "expected {expected}, got {rows:?}"
            );
            Ok(())
        };
        cx.action(
            "read the fixed snapshot, advance the HMS pointer and reopen the historical version",
        );
        set(1);
        sum(CURRENT, 2)?;
        set(2);
        sum(CURRENT, 7)?;
        sum(
            "SELECT sum(amount) FROM accounting.sales.refunds FOR VERSION AS OF 101",
            2,
        )?;
        sum(
            "SELECT sum(amount) FROM accounting.sales.refunds FOR VERSION AS OF 'first'",
            2,
        )?;
        let files = f.storage.request_log();
        fs::write(
            dir.join("direct.json"),
            serde_json::to_vec_pretty(&json!({"uuid":UUID,"snapshots":[101,102],"sums":[2,7,2,2],
    "requests":files.iter().map(|r|json!([r.method,r.path,r.status])).collect::<Vec<_>>()}))?,
        )?;
        cx.action("check distinct catalog identities, the mixed inventory and the original metadata pointer");
        sum("SELECT sum(amount) FROM regional.sales.refunds", 20)?;
        put(
            &f.storage,
            "sales/items.parquet",
            f.storage
                .object_snapshot_for_test()
                .into_iter()
                .find(|o| o.key == "refunds/part1.parquet")
                .context("source data")?
                .bytes,
        )?;
        sum("SELECT sum(amount) FROM shop.sales.items", 2)?;
        sum(CURRENT, 7)?;
        sum(
            "SELECT count(*) FROM accounting.sales.\"refunds$snapshots\"",
            2,
        )?;
        sum(
            "SELECT count(*) FROM accounting.information_schema.tables WHERE table_schema='sales' AND table_name IN ('items','refunds')",
            2,
        )?;
        let previous = f.observed().len();
        for catalog in ["accounting", "regional"] {
            let members = query(
                &actor,
                &format!("SELECT table_name FROM {catalog}.system.iceberg_tables WHERE table_schema='sales'"),
            )?.1;
            ensure!(
                members == [json!(["refunds"])],
                "incorrect native table listing {members:?}"
            );
        }
        let calls = f.observed();
        ensure!(
            calls[previous..].iter().all(|s| s != DEFAULT && s != NAMED),
            "materialized table details during native listing: {calls:?}"
        );
        for method in [
            DEFAULT,
            NAMED,
            "table",
            "inventory",
            "native sales",
            "native @east#sales",
        ] {
            ensure!(
                calls.iter().any(|s| s == method),
                "missing {method} in {calls:?}"
            );
        }
        let reject = |sql: &str| -> Result<Value> {
            let pages = actor.execute(sql)?;
            let terminal = pages.last().context("missing response")?;
            let error = terminal.json()?["error"].clone();
            ensure!(
                terminal.next_uri()?.is_none() && error.is_object(),
                "expected failure for {sql}"
            );
            Ok(error)
        };
        cx.action(
            "separate missing entries, foreign types and broken pointers before reading storage",
        );
        let mut failures = vec![];
        for (name, entry, expected) in [
            ("missing", Entry::Absent, "TABLE_NOT_FOUND"),
            ("foreign", Entry::Foreign, "NOT_SUPPORTED"),
            (
                "missing pointer",
                Entry::Iceberg(None),
                "GENERIC_USER_ERROR",
            ),
        ] {
            let absent = matches!(entry, Entry::Absent);
            publish(entry);
            let before = f.storage.request_count();
            let error = reject(CURRENT)?;
            let observed = f.observed();
            ensure!(
                error["errorName"] == expected,
                "wrong {name} failure {error}"
            );
            ensure!(
                before == f.storage.request_count()
                    && (observed == [DEFAULT] || (absent && observed == [DEFAULT, "database"])),
                "unexpected reads for {name}: {observed:?}"
            );
            failures.push(json!([name, error]));
        }
        put(&f.storage, "refunds/broken.metadata.json", b"{".to_vec())?;
        for (file, status) in [("broken", 200), ("absent", 404), ("denied", 403)] {
            if status == 403 {
                f.storage.allow_test_principals(&READERS[1..]);
            }
            publish(Entry::Iceberg(Some(&format!(
                "{ROOT}/{file}.metadata.json"
            ))));
            let before = f.storage.request_log().len();
            let error = reject(CURRENT)?;
            let expected = if status == 403 {
                "REMOTE_TASK_ERROR"
            } else {
                "GENERIC_USER_ERROR"
            };
            ensure!(
                error["errorName"] == expected,
                "wrong {file} failure {error}"
            );
            let requests = f.storage.request_log();
            ensure!(
                f.observed() == [DEFAULT] && requests[before..].iter().any(|r| r.status == status),
                "missing {status} during {file}"
            );
            failures.push(json!([file, error]));
        }
        f.storage.allow_test_principals(&READERS);
        set(2);
        let before = f.storage.object_snapshot_for_test();
        let error = reject("INSERT INTO accounting.sales.refunds VALUES 99")?;
        ensure!(
            error["message"].as_str().is_some_and(|message| message
                .contains("Hive Metastore catalog is a read-only compatibility entry")),
            "unexpected write failure {error}"
        );
        ensure!(before == f.storage.object_snapshot_for_test());
        failures.push(json!(["write", error]));
        sum(CURRENT, 7)?;
        fs::write(
            dir.join("observations.json"),
            serde_json::to_vec_pretty(&json!({"calls":calls,"failures":failures}))?,
        )?;
        Ok(())
    }
}
