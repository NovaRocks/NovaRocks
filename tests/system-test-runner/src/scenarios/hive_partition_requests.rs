// SPDX-License-Identifier: Apache-2.0

//! The binary peer accepts only the expected original names and filter strings.
//! Independent file requests distinguish a prefetched batch from loader pulls.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{Fixture, Reply, declaration, details, filtered_names, names, part, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct HivePartitionRequests(Mutex<Option<Fixture>>);

const AMOUNT: &[(&str, &str)] = &[("amount", "bigint")];
const DAYS: [&str; 3] = ["ds=2025-12-31", "ds=2026-01-01", "ds=2026-01-02"];
const NUMBERS: [&str; 3] = ["p=1", "p=2", "p=3"];

fn day_replies() -> Vec<Reply> {
    vec![
        table(AMOUNT, &[("ds", "date")], false),
        filtered_names(&[""], &DAYS),
        names(&DAYS),
        details(
            &DAYS[1..2],
            &[part("2026-01-01", "s3://current/day1", true)],
        ),
        details(&DAYS[2..], &[part("2026-01-02", "s3://current/day2", true)]),
    ]
}

fn number_replies(filter: Reply, selected: &[usize]) -> Vec<Reply> {
    let expected = selected.iter().map(|&i| NUMBERS[i - 1]).collect::<Vec<_>>();
    let partitions = selected
        .iter()
        .map(|&i| part(&i.to_string(), &format!("s3://bucket{i}/data"), true))
        .collect::<Vec<_>>();
    vec![
        table(AMOUNT, &[("p", "int")], true),
        filter,
        details(&expected, &partitions),
    ]
}

fn reject(actor: &TrinoClient, sql: &str, expected: &str) -> Result<Value> {
    let pages = actor.execute(sql)?;
    let last = pages.last().context("missing terminal page")?;
    let error = last.json()?["error"].clone();
    ensure!(
        last.next_uri()?.is_none() && error["errorName"] == expected,
        "{sql}: expected {expected}, got {error}"
    );
    Ok(error)
}

fn row(actor: &TrinoClient, sql: &str, expected: Value) -> Result<()> {
    let rows = query(actor, sql).with_context(|| sql.to_owned())?.1;
    ensure!(rows == [expected], "{sql}: got {rows:?}");
    Ok(())
}

impl Scenario for HivePartitionRequests {
    fn name(&self) -> &'static str {
        "connector/hive-partition-requests"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "optimizer.predicate",
            secondary: &["catalog.planning", "object-storage", "query.result"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |base| {
            [
                ("eager", 2, 2),
                ("deferred", 1, 2),
                ("single_batch", 1, 2),
                ("wide", 1, 3),
                ("canonical", 2, 1),
                ("required", 2, 1),
            ]
            .into_iter()
            .map(|(name, eager, scan)| {
                let mut catalog = base.clone();
                catalog.name = name.into();
                // With one loader both earlier directories are consumed before
                // the limit fails. This makes the exact request trace observable.
                if matches!(name, "deferred" | "single_batch") {
                    catalog
                        .properties
                        .insert("hive.split-loader-concurrency".into(), "1".into());
                }
                if name == "single_batch" {
                    for key in ["min", "max"] {
                        catalog.properties.insert(
                            format!("hive.metastore.partition-batch-size.{key}"),
                            "1".into(),
                        );
                    }
                }
                catalog.properties.extend([
                    (
                        "hive.max-partitions-for-eager-load".into(),
                        eager.to_string(),
                    ),
                    ("hive.max-partitions-per-scan".into(), scan.to_string()),
                    ("hive.domain-compaction-threshold".into(), "1".into()),
                    (
                        "hive.metastore.thrift.assume-canonical-partition-keys".into(),
                        (name == "canonical").to_string(),
                    ),
                    (
                        "hive.query-partition-filter-required".into(),
                        (name == "required").to_string(),
                    ),
                    (
                        "hive.query-partition-filter-required-schemas".into(),
                        " Sales,SALES ".into(),
                    ),
                ]);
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
        let f = fixtures.as_ref().context("missing partition fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let mut checks = Vec::new();
        let mut mark = 0;
        let mut record = |sql: &str, error: Option<Value>| {
            let log = f.storage.request_log();
            checks.push(json!({"sql":sql,"hms":f.observed(),"error":error,
                "storage": log[mark..].iter().map(|r| &r.path).collect::<Vec<_>>()}));
            mark = log.len();
        };
        let result = (|| -> Result<()> {
            cx.action(
                "isolate two references and reject unfiltered surviving scans before file access",
            );
            f.put_amounts("day1/part", &[35])?;
            f.put_amounts("day2/part", &[70])?;
            f.install(day_replies());
            let join = "SELECT a.amount, b.amount FROM required.sales.items a CROSS JOIN required.sales.items b WHERE a.ds=DATE '2026-01-01' AND b.ds=DATE '2026-01-02'";
            row(&actor, join, json!([35, 70]))?;
            let mut lookups = f
                .observed()
                .into_iter()
                .filter(|s| s.starts_with("details "))
                .collect::<Vec<_>>();
            lookups.sort();
            ensure!(lookups == ["details ds=2026-01-01", "details ds=2026-01-02"]);
            record(join, None);
            for sql in [
                "SELECT * FROM required.sales.items WHERE amount > 0",
                "SELECT a.amount FROM required.sales.items a CROSS JOIN required.sales.items b WHERE a.ds=DATE '2026-01-01'",
                "WITH SESSION shop.query_partition_filter_required=true, shop.query_partition_filter_required_schemas=ARRAY['SALES'] SELECT amount FROM shop.sales.items",
            ] {
                f.install(day_replies());
                let count = f.storage.request_count();
                let error = reject(&actor, sql, "QUERY_REJECTED")?;
                ensure!(
                    error["errorCode"] == 31
                        && f.storage.request_count() == count
                        && !f.observed().iter().any(|s| s.starts_with("details "))
                );
                record(sql, Some(error));
            }
            f.install(day_replies());
            let empty = "SELECT count(*) FROM required.sales.items WHERE false";
            row(&actor, empty, json!([0]))?;
            ensure!(
                f.observed().iter().all(|s| s == "table"),
                "unexpected partition work for FALSE"
            );
            record(empty, None);

            cx.action("compare eager selection with replay from the start and count loader pulls");
            for i in 1..=3 {
                f.put_amounts_in(&format!("bucket{i}"), "data/part", &[i * 10])?;
            }
            for catalog in ["eager", "deferred", "single_batch", "wide"] {
                let sql = format!(
                    "WITH SESSION enable_dynamic_filtering=false SELECT sum(p) FROM {catalog}.sales.items WHERE p IN (1,3)"
                );
                let eager = catalog == "eager";
                let mut replies = number_replies(
                    filtered_names(&[""], &NUMBERS),
                    if eager { &[1, 3] } else { &[1, 2, 3] },
                );
                if catalog == "single_batch" {
                    replies.pop();
                    for (index, name) in NUMBERS.iter().enumerate() {
                        let i = index + 1;
                        replies.push(details(
                            &[name],
                            &[part(&i.to_string(), &format!("s3://bucket{i}/data"), true)],
                        ));
                    }
                }
                f.install(replies);
                let start = f.storage.request_log().len();
                let failure = if matches!(catalog, "deferred" | "single_batch") {
                    let e = reject(&actor, &sql, "HIVE_EXCEEDED_PARTITION_LIMIT")?;
                    ensure!(e["errorCode"] == 16777245 && e["errorType"] == "USER_ERROR");
                    Some(e)
                } else {
                    row(&actor, &sql, json!([4]))?;
                    None
                };
                let log = f.storage.request_log();
                if catalog == "single_batch" {
                    let pulls = f
                        .observed()
                        .into_iter()
                        .filter(|tag| tag.starts_with("details"))
                        .collect::<Vec<_>>();
                    ensure!(
                        pulls == ["details p=1", "details p=2", "details p=3"],
                        "{pulls:?}"
                    );
                }
                // LIST precedes yielding a split. A later failure can cancel
                // earlier workers before they get to read any bytes.
                let listed = |i| {
                    log[start..]
                        .iter()
                        .any(|r| r.path.trim_end_matches('/') == format!("/bucket{i}"))
                };
                ensure!(
                    listed(1) && listed(2) != eager && listed(3) == failure.is_none(),
                    "unexpected file set for {sql}"
                );
                record(&sql, failure);
            }
            cx.action("distinguish typed equality from canonical HMS spelling");
            for catalog in ["shop", "canonical"] {
                let sql = format!("SELECT sum(amount) FROM {catalog}.sales.items WHERE p=7");
                let strict = catalog == "canonical";
                let seven = part("7", "s3://bucket1/data", true);
                f.install(vec![
                    table(AMOUNT, &[("p", "int")], false),
                    if strict {
                        filtered_names(&["7"], &["p=7"])
                    } else {
                        filtered_names(&[""], &["p=007", "p=7"])
                    },
                    if strict {
                        details(&["p=7"], &[seven])
                    } else {
                        details(
                            &["p=007", "p=7"],
                            &[seven, part("007", "s3://bucket2/data", true)],
                        )
                    },
                ]);
                row(&actor, &sql, if strict { json!([10]) } else { json!([30]) })?;
                record(&sql, None);
            }
            cx.action("retain mixed disjunctions and evaluate only bound safe expressions");
            for (sql, filter, selected, total) in [
                (
                    "SELECT sum(amount) FROM shop.sales.items WHERE p > 1 AND p <= 3",
                    filtered_names(&[""], &NUMBERS),
                    vec![2, 3],
                    50,
                ),
                (
                    "SELECT sum(amount) FROM shop.sales.items WHERE abs(p) = 2",
                    names(&NUMBERS),
                    vec![2],
                    20,
                ),
                (
                    "SELECT sum(amount) FROM shop.sales.items WHERE p = 1 OR amount = 20",
                    names(&NUMBERS),
                    vec![1, 2, 3],
                    30,
                ),
                (
                    "WITH SESSION allow_pushdown_into_connectors=false SELECT sum(amount) FROM shop.sales.items WHERE p=2",
                    names(&NUMBERS),
                    vec![1, 2, 3],
                    20,
                ),
                (
                    "WITH SESSION required.query_partition_filter_required_schemas=ARRAY['other'] SELECT sum(amount) FROM required.sales.items WHERE amount > 0",
                    names(&["p=1"]),
                    vec![1],
                    10,
                ),
            ] {
                f.install(number_replies(filter, &selected));
                row(&actor, sql, json!([total]))?;
                record(sql, None);
            }
            f.install(vec![
                table(AMOUNT, &[("p", "int")], true),
                filtered_names(&[""], &["p=1", "p=__HIVE_DEFAULT_PARTITION__"]),
                details(
                    &["p=__HIVE_DEFAULT_PARTITION__"],
                    &[part(
                        "__HIVE_DEFAULT_PARTITION__",
                        "s3://bucket2/data",
                        true,
                    )],
                ),
            ]);
            let sql = "SELECT sum(amount) FROM shop.sales.items WHERE p IS NULL";
            row(&actor, sql, json!([20]))?;
            record(sql, None);
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("partition-selection.json"),
            serde_json::to_vec_pretty(&json!({"checks":checks,"last_calls":f.observed()}))?,
        )?;
        result
    }
}
