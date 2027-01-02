// SPDX-License-Identifier: Apache-2.0

//! Exercise real FE statistics RPCs and the selected distributed plan. The
//! scripted service accepts only the original names and requested columns.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{
        Fixture, Reply, declaration, details, field, filtered_names, header, list, names, part,
        strings, table_with, text,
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
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct ScanStatistics(Mutex<Option<Fixture>>);

const DAYS: [&str; 3] = ["ds=2026-01-02", "ds=2026-01-03", "ds=2026-01-04"];
const JOIN: &str = "SELECT a.amount FROM stats.sales.items a JOIN stats.sales.items b ON a.amount=b.amount WHERE a.ds=DATE '2026-01-02' AND b.ds=DATE '2026-01-03'";
const ALL: &str = "SELECT sum(amount) FROM stats.sales.items";

fn partition(id: &str, rows: &str) -> Vec<u8> {
    let mut value = part(&id[3..], &format!("s3://warehouse/{id}"), true);
    value.pop();
    value.extend([13, 0, 7, 11, 11, 0, 0, 0, 1]);
    value.extend(text("numRows"));
    value.extend(text(rows));
    value.push(0);
    value
}
fn int(id: u8, n: i64) -> Vec<u8> {
    [vec![10, 0, id], n.to_be_bytes().to_vec()].concat()
}

fn statistics(ids: &[&str], corrupt: bool) -> Reply {
    let method = "get_partitions_statistics_req";
    let request = [
        header(method, 1, 2),
        vec![12, 0, 1],
        field(1, "sales"),
        field(2, "items"),
        strings(3, &["amount"]),
        strings(4, ids),
        field(5, "east"),
        field(7, "hive"),
        vec![0, 0],
    ]
    .concat();
    let mut answer = header(method, 2, 2);
    answer.extend([12, 0, 0, 13, 0, 1, 11, 15]);
    answer.extend((ids.len() as i32).to_be_bytes());
    for id in ids {
        answer.extend(text(id));
        let column = [
            field(1, "amount"),
            field(2, "bigint"),
            vec![12, 0, 3, 12, 0, 2],
            int(1, 1),
            int(2, 20),
            int(3, if corrupt { -2 } else { 0 }),
            int(4, 10),
            vec![0, 0, 0],
        ]
        .concat();
        answer.extend_from_slice(&list(1, 12, &[column])[3..]);
    }
    answer.extend([0, 0]);
    Reply {
        user: "warehouse_reader",
        tag: format!("statistics {}", ids.join(",")),
        request,
        answer,
    }
}

fn replies(corrupt: bool) -> Vec<Reply> {
    let table = table_with(&[("amount", "bigint")], &[("ds", "date")], false, None);
    let mut script = vec![table, names(&DAYS), filtered_names(&[""], &DAYS)];
    for (day, count) in [(DAYS[0], "10"), (DAYS[1], "100000000")] {
        script.push(filtered_names(&[&day[3..]], &[day]));
        script.push(details(&[day], &[partition(day, count)]));
        script.push(statistics(&[day], corrupt));
    }
    let sample = [DAYS[0], DAYS[2]];
    script.push(details(
        &sample,
        &[partition(sample[0], "1"), partition(sample[1], "2")],
    ));
    script.push(statistics(&sample, corrupt));
    script
}

fn scans(node: &Value, rows: &mut Vec<Option<f64>>) {
    match node {
        Value::Object(fields) => {
            if node["name"] == "TableScan" {
                rows.push(node["estimates"][0]["outputRowCount"].as_f64());
            }
            for child in fields.values() {
                scans(child, rows)
            }
        }
        Value::Array(nodes) => {
            for child in nodes {
                scans(child, rows)
            }
        }
        _ => {}
    }
}

fn explain(sql: &str) -> String {
    format!("EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON) {sql}")
}

fn observe(
    f: &Fixture,
    actor: &TrinoClient,
    sql: &str,
    replies: Vec<Reply>,
    evidence: &mut Vec<Value>,
) -> Result<Vec<Option<f64>>> {
    f.install(replies);
    let plan = query(actor, &explain(sql))
        .with_context(|| format!("{sql}, calls {:?}", f.observed()))?
        .1;
    let mut rows = Vec::new();
    for row in &plan {
        let value: Value = serde_json::from_str(row[0].as_str().context("missing JSON plan")?)?;
        scans(&value, &mut rows);
    }
    rows.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let calls = f.observed();
    evidence.push(json!({"sql":sql,"scans":rows,"hms":calls}));
    ensure!(
        !calls.iter().any(|v| v == "unexpected call") && !rows.is_empty(),
        "{sql}: {calls:?}, {plan:?}"
    );
    Ok(rows)
}

fn check(f: &Fixture, actor: &TrinoClient, evidence: &mut Vec<Value>) -> Result<()> {
    let rows = observe(f, actor, JOIN, replies(false), evidence)?;
    ensure!(
        rows == [Some(10.), Some(100_000_000.)],
        "self-join input: {rows:?}"
    );
    for day in &DAYS[..2] {
        ensure!(
            f.observed()
                .iter()
                .filter(|v| **v == format!("statistics {day}"))
                .count()
                == 1,
            "{:?}",
            f.observed()
        );
    }
    let same = JOIN.replace("2026-01-03", "2026-01-02");
    let rows = observe(f, actor, &same, replies(false), evidence)?;
    ensure!(
        rows == [Some(10.); 2]
            && f.observed()
                .iter()
                .filter(|v| v.starts_with("statistics "))
                .count()
                == 1,
        "equivalent inputs: {rows:?} {:?}",
        f.observed()
    );

    let session = |value: &str| actor.with_session(&[("x-trino-session", value)]);
    let rows = observe(
        f,
        &session("stats.partition_statistics_sample_size=2"),
        ALL,
        replies(false),
        evidence,
    )?;
    ensure!(
        rows == [Some(4.5)],
        "expected fractional scan estimate: {rows:?}"
    );
    for (client, sql) in [
        (session("stats.statistics_enabled=false"), JOIN.to_owned()),
        (actor.clone(), ALL.replace("stats.sales", "deferred.sales")),
    ] {
        let rows = observe(f, &client, &sql, replies(false), evidence)?;
        ensure!(
            rows.iter().all(Option::is_none)
                && !f
                    .observed()
                    .iter()
                    .any(|v| v.starts_with("statistics ") || v.starts_with("details ")),
            "{rows:?} {:?}",
            f.observed()
        );
    }

    f.install(replies(true));
    let pages = actor.execute(&explain(JOIN))?;
    let error = pages.last().context("missing final page")?.json()?["error"].clone();
    ensure!(
        error["errorName"] == "HIVE_CORRUPTED_COLUMN_STATISTICS"
            && error["errorType"] == "EXTERNAL"
            && error["errorCode"] == 0x0100_0025,
        "{error}"
    );
    evidence.push(json!({"error":error["errorName"],"hms":f.observed()}));
    let ignore = session("stats.ignore_corrupted_statistics=true");
    let rows = observe(f, &ignore, JOIN, replies(true), evidence)?;
    ensure!(
        rows == [None, None],
        "ignored corruption leaked estimates: {rows:?}"
    );

    let projected = table_with(
        &[("amount", "bigint")],
        &[("ds", "varchar(10)")],
        false,
        Some(&[
            ("projection.enabled", "true"),
            ("projection.ds.type", "injected"),
            ("storage.location.template", "s3://warehouse/day/${ds}/"),
        ]),
    );
    let rows = observe(
        f,
        actor,
        "SELECT sum(amount) FROM stats.sales.items WHERE ds='2026-01-02'",
        vec![projected],
        evidence,
    )?;
    ensure!(
        rows == [None] && f.observed().iter().all(|v| v == "table"),
        "projected: {rows:?} {:?}",
        f.observed()
    );
    ensure!(
        f.storage.request_log().is_empty(),
        "statistics opened storage"
    );
    Ok(())
}

impl Scenario for ScanStatistics {
    fn name(&self) -> &'static str {
        "connector/hive-scan-statistics"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "optimizer.plan",
            secondary: &["optimizer.predicate", "sql.session", "query.result"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |shop| {
            let mut stats = shop.clone();
            stats.name = "stats".into();
            stats
                .properties
                .insert("hive.table-statistics-enabled".into(), "true".into());
            // Each statement installs independent statistics, including
            // corrupt replies. Keep only the query-local cache for this test.
            stats
                .properties
                .insert("hive.metastore-stats-cache-ttl".into(), "0s".into());
            let mut deferred = stats.clone();
            deferred.name = "deferred".into();
            deferred
                .properties
                .insert("hive.max-partitions-for-eager-load".into(), "1".into());
            vec![stats, deferred]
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
        cx.action("check independent estimates for two selections of one table");
        let dir = cx.scenario_root().canonicalize()?;
        let lock = self.0.lock().unwrap();
        let f = lock.as_ref().context("missing Hive fixture")?;
        let client = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &dir.join("reader"),
        )?;
        let mut evidence = Vec::new();
        let result = check(f, &client, &mut evidence);
        fs::write(
            dir.join("statistics.json"),
            serde_json::to_vec_pretty(&json!({"cases":evidence,"last":f.observed()}))?,
        )?;
        result
    }
}
