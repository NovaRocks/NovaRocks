// SPDX-License-Identifier: Apache-2.0

//! Verify HMS requests, physical LIST operations and SQL results independently.
//! Both integer partitions compare equal, but use different raw names and keys.
use super::{
    connector::require_three_backends,
    hive_iceberg_fixture::{Entry, database, declaration, inventory, lookup, reject},
    hive_scan_fixture::{
        Fixture, Format, Reply, details, field, filtered_names, header, names, part, strings,
        table, table_at,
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
use novarocks_cluster_harness::loopback_s3::LoopbackS3Object;
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct HiveCacheFlush(Mutex<Option<Fixture>>);
const DATA: &[(&str, &str)] = &[("amount", "bigint")];
const ROOT: &str = "s3://current/run//17";
const TABLE: &str = "schema_name=>'sales',table_name=>'items'";
const PART: &str = "partition_values=>ARRAY['007'],table_name=>'items',schema_name=>'sales',partition_columns=>ARRAY['P']";
const BOTH: &[&str] = &["p=007", "p=7"];
const FIRST: &[&str] = &["table", "names", "details p=007,p=7"];

fn partitions() -> Vec<Reply> {
    let definition = table(DATA, &[("p", "int")], false);
    let user = definition.user;
    let a = part("007", ROOT, true);
    let b = part("7", "s3://current/run/17", true);
    vec![
        definition,
        database(user, "@east#sales"),
        inventory(user, "@east#sales", &["items"]),
        names(BOTH),
        filtered_names(&[""], BOTH),
        details(&["p=007"], std::slice::from_ref(&a)),
        details(&["p=7"], std::slice::from_ref(&b)),
        details(BOTH, &[a, b]),
    ]
}

enum Lookup {
    Present,
    Absent,
    Failed,
}
fn by_value(result: Lookup) -> Reply {
    let method = "get_partition";
    let answer = match result {
        Lookup::Present => [
            header(method, 2, 2),
            vec![12, 0, 0],
            part("007", ROOT, true),
            vec![0],
        ]
        .concat(),
        Lookup::Absent => [
            header(method, 2, 2),
            vec![12, 0, 2],
            field(1, "absent"),
            vec![0, 0],
        ]
        .concat(),
        Lookup::Failed => vec![],
    };
    Reply {
        user: "warehouse_reader",
        tag: "by value 007".into(),
        request: [
            header(method, 1, 2),
            field(1, "@east#sales"),
            field(2, "items"),
            strings(3, &["007"]),
            vec![0],
        ]
        .concat(),
        answer,
    }
}

fn lists(f: &Fixture) -> usize {
    f.storage
        .request_log()
        .iter()
        .filter(|r| r.path.trim_end_matches('/') == "/current")
        .count()
}

struct Check<'a> {
    f: &'a Fixture,
    actor: &'a TrinoClient,
    log: Vec<Value>,
}
impl Check<'_> {
    fn call(
        &mut self,
        catalog: &str,
        args: &str,
        error: Option<&str>,
        calls: &[&str],
    ) -> Result<()> {
        let sql = format!("CALL {catalog}.system.flush_metadata_cache({args})");
        let start = self.f.storage.request_count();
        if let Some(expected) = error {
            reject(self.actor, &sql, expected)?;
        } else {
            let pages = self.actor.execute(&sql)?;
            let terminal = pages.last().context("missing procedure result")?;
            ensure!(terminal.next_uri()?.is_none());
            terminal
                .assert_success()
                .with_context(|| format!("{sql} {:?}", self.f.observed()))?;
        }
        let seen = self.f.observed();
        self.log.push(json!({"sql":sql,"error":error,"hms":seen}));
        ensure!(
            seen == calls && self.f.storage.request_count() == start,
            "{sql} got {seen:?}, expected {calls:?} and no object access"
        );
        Ok(())
    }

    fn read(
        &mut self,
        catalog: &str,
        condition: &str,
        sum: i64,
        calls: &[&str],
        expected_lists: usize,
    ) -> Result<()> {
        let sql = format!("SELECT sum(amount) FROM {catalog}.sales.items {condition}");
        let start = lists(self.f);
        let rows = query(self.actor, &sql)
            .with_context(|| format!("{sql} {:?}", self.f.observed()))?
            .1;
        let seen = self.f.observed();
        let count = lists(self.f) - start;
        self.log
            .push(json!({"sql":sql,"hms":seen,"rows":rows,"lists":count}));
        ensure!(
            rows == [json!([sum])] && seen == calls && count == expected_lists,
            "{sql} got {rows:?} {seen:?} and {count} LIST, expected {sum} {calls:?} and {expected_lists} LIST"
        );
        Ok(())
    }

    fn inventory(&mut self, expected: usize) -> Result<()> {
        self.f.install(partitions());
        let sql = "SHOW TABLES FROM cached.sales";
        let rows = query(self.actor, sql)?.1;
        let seen = self.f.observed();
        self.log.push(json!({"sql":sql,"hms":seen,"rows":rows}));
        ensure!(
            rows == [json!(["items"])]
                && seen.iter().filter(|x| x.as_str() == "inventory").count() == expected,
            "{sql} {rows:?} {seen:?}, expected {expected} inventory calls"
        );
        Ok(())
    }

    fn scope(&mut self, cx: &mut ScenarioContext) -> Result<()> {
        let f = self.f;
        cx.action("warm the same external partitions in independent catalog installations");
        f.put_amounts("run//17/a.parquet", &[10])?;
        f.put_amounts("run/17/b.parquet", &[2])?;
        for catalog in ["cached", "other", "locked", "missing", "failed"] {
            f.install(partitions());
            self.read(catalog, "", 12, FIRST, 2)?;
        }
        self.inventory(1)?;
        let filtered = "WHERE p=7";
        f.install(partitions());
        self.read("cached", filtered, 12, &["parts [\"\"]"], 0)?;
        f.put_amounts("run//17/new.parquet", &[100])?;
        f.put_amounts("run/17/new.parquet", &[20])?;
        cx.action(
            "check procedure access before evaluating arguments and retain both cached prefixes",
        );
        for args in ["partition_values=>42", TABLE, ""] {
            f.install(partitions());
            self.call("locked", args, Some("PERMISSION_DENIED"), &[])?;
        }
        self.read("locked", "", 12, &[], 0)?;
        for (args, error) in [
            ("'sales','items'", "INVALID_ARGUMENTS"),
            ("schema_name=>'sales'", "INVALID_PROCEDURE_ARGUMENT"),
            ("partition_values=>ARRAY['7']", "PROCEDURE_CALL_FAILED"),
            (
                "schema_name=>'sales',table_name=>'items',partition_columns=>ARRAY['p'],partition_values=>ARRAY[NULL]",
                "PROCEDURE_CALL_FAILED",
            ),
        ] {
            f.install(partitions());
            self.call("cached", args, Some(error), &[])?;
        }
        self.read("cached", "", 12, &[], 0)?;
        cx.action("invalidate by raw name, then locate by ordered values in a different bucket");
        f.install(vec![by_value(Lookup::Present)]);
        self.call("cached", PART, None, &["by value 007"])?;
        self.inventory(0)?;
        f.install(partitions());
        self.read("cached", "", 112, &["names"], 1)?;
        f.install(partitions());
        self.read("cached", filtered, 112, &["parts [\"\"]"], 0)?;
        f.install(partitions());
        self.read("cached", "", 112, &[], 0)?;
        cx.action("invalidate the database inventory and every partition directory of one table");
        f.install(partitions());
        self.call(
            "cached",
            &format!("{TABLE},partition_columns=>NULL,partition_values=>ARRAY[]"),
            None,
            &[],
        )?;
        self.inventory(1)?;
        f.install(partitions());
        self.read("cached", "", 132, FIRST, 2)?;
        f.install(partitions());
        self.read("other", "", 12, &[], 0)?;
        self.call("other", "", None, &[])?;
        f.install(partitions());
        self.read("other", "", 132, FIRST, 2)?;
        f.install(partitions());
        self.read("cached", "", 132, &[], 0)?;
        Ok(())
    }

    fn failures(&mut self, cx: &mut ScenarioContext) -> Result<()> {
        let f = self.f;
        cx.action(
            "retain the HMS invalidation without guessing a directory on absent or failed lookup",
        );
        for (catalog, reply, error) in [
            ("missing", Lookup::Absent, None),
            ("failed", Lookup::Failed, Some("REMOTE_TASK_ERROR")),
        ] {
            f.install(vec![by_value(reply)]);
            self.call(catalog, PART, error, &["by value 007"])?;
            f.install(partitions());
            self.read(catalog, "", 12, &["names", "details p=007"], 0)?;
        }
        f.install(vec![Reply {
            tag: "absent".into(),
            ..lookup("warehouse_reader", "items", Entry::Absent)
        }]);
        self.call("shop", TABLE, Some("TABLE_NOT_FOUND"), &["absent"])?;
        f.install(vec![]);
        self.call("shop", "", None, &[])?;
        f.install(vec![table_at(DATA, &[], false, None, "", Format::Parquet)]);
        self.call("shop", TABLE, None, &["table"])?;
        Ok(())
    }

    fn delayed(&mut self, cx: &mut ScenarioContext, old: &TrinoClient) -> Result<()> {
        let f = self.f;
        cx.action("return the old listing only after a table flush and a new complete listing");
        f.put_amounts("race/one.parquet", &[3])?;
        f.install(vec![table_at(
            DATA,
            &[],
            false,
            None,
            "s3://current/race",
            Format::Parquet,
        )]);
        let (entered, resume) = f.storage.pause_list_response_for_test("current", "race/");
        let mut page = old.submit("SELECT sum(amount) FROM plain.sales.items")?;
        while entered.try_recv().is_err() {
            page.assert_success()?;
            let next = page
                .next_uri()?
                .context("query finished before the LIST response was held")?;
            page = old.get(&next)?;
        }
        ensure!(f.observed() == ["table"]);
        f.put_amounts("race/two.parquet", &[5])?;
        f.install(vec![]);
        self.call("plain", TABLE, None, &[])?;
        f.install(vec![table_at(
            DATA,
            &[],
            false,
            None,
            "s3://current/race",
            Format::Parquet,
        )]);
        self.read("plain", "", 8, &["table"], 1)?;
        resume.send(())?;
        let mut rows = vec![];
        loop {
            let value = page.assert_success()?;
            if let Some(data) = value["data"].as_array() {
                rows.extend_from_slice(data);
            }
            let Some(next) = page.next_uri()? else { break };
            page = old.get(&next)?;
        }
        ensure!(rows == [json!([3])], "held query read {rows:?}");
        self.log.push(json!({"held":rows}));
        f.install(vec![]);
        self.read("plain", "", 8, &[], 0)
    }

    fn manifest(&mut self, cx: &mut ScenarioContext) -> Result<()> {
        let f = self.f;
        cx.action("read the current Symlink manifest and replace a stale target listing once");
        let write = |name: &str| {
            f.storage.replace_object_for_test(LoopbackS3Object {
                bucket: "links".into(),
                key: "data/list".into(),
                bytes: format!("s3://current/target/{name}\n").into_bytes(),
            })
        };
        f.put_amounts("target/first.parquet", &[9])?;
        write("first.parquet")?;
        f.install(vec![table_at(
            DATA,
            &[],
            false,
            None,
            "s3a://links/data",
            Format::SymlinkParquet,
        )]);
        self.read("linked", "", 9, &["table"], 1)?;
        f.put_amounts("target/later.parquet", &[12])?;
        write("later.parquet")?;
        f.install(vec![]);
        self.read("linked", "", 12, &[], 1)?;
        self.read("linked", "", 12, &[], 0)
    }
}

impl Scenario for HiveCacheFlush {
    fn name(&self) -> &'static str {
        "connector/hive-cache-flush"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.lifecycle",
            secondary: &[
                "role.configuration",
                "object-storage",
                "query.result",
                "trino.protocol",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |base| {
            [
                "cached", "other", "locked", "missing", "failed", "plain", "linked",
            ]
            .into_iter()
            .map(|name| {
                let mut catalog = base.clone();
                catalog.name = name.into();
                let properties = &mut catalog.properties;
                properties.insert("hive.metastore-cache-ttl".into(), "1h".into());
                properties.insert("hive.file-status-cache-tables".into(), "*".into());
                properties.insert("hive.file-status-cache-expire-time".into(), "1h".into());
                if name == "locked" {
                    properties.insert("hive.security".into(), "read-only".into());
                }
                if name == "missing" {
                    properties.insert(
                        "hive.metastore-cache.cache-missing-partitions".into(),
                        "false".into(),
                    );
                }
                catalog
            })
            .collect()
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
        let fixtures = self.0.lock().unwrap();
        let f = fixtures.as_ref().context("missing Hive fixture")?;
        let actor = |name: &str| {
            TrinoClient::new(
                cx.trino_port(),
                name,
                cx.deadline(),
                &cx.scenario_root().join(name),
            )
        };
        let reader = actor("reader")?;
        let old = actor("original")?;
        let mut checks = Check {
            f,
            actor: &reader,
            log: vec![],
        };
        let result = (|| -> Result<()> {
            checks.scope(cx)?;
            checks.failures(cx)?;
            checks.delayed(cx, &old)?;
            checks.manifest(cx)
        })();
        fs::write(
            cx.scenario_root().join("flush.json"),
            serde_json::to_vec_pretty(&checks.log)?,
        )?;
        result
    }
}
