// SPDX-License-Identifier: Apache-2.0

//! Compare the same query against metadata with and without real file rows.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{
        Fixture, Reply, declaration, details, filtered_names, names, part, table_with,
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
pub(super) struct MetadataQueries(Mutex<Option<Fixture>>);

const DAYS: [&str; 2] = ["ds=2026-01-01", "ds=2026-01-02"];
const MAX: &str = "SELECT max(ds) FROM shop.sales.items";
const ENABLED: &str = "optimize_metadata_queries=true";

fn replies(projected: bool, empty: bool) -> Vec<Reply> {
    let properties = [
        ("projection.enabled", "true"),
        ("projection.ds.type", "date"),
        ("projection.ds.range", "2026-01-01,2026-01-02"),
        ("projection.ds.format", "yyyy-MM-dd"),
        ("storage.location.template", "s3://current/day/${ds}/"),
    ];
    let mut inputs = vec![table_with(
        &[("amount", "bigint")],
        &[("ds", "date")],
        false,
        projected.then_some(&properties),
    )];
    if !projected {
        let names_list = if empty { &[][..] } else { &DAYS[..] };
        inputs.extend([names(names_list), filtered_names(&[""], names_list)]);
        if !empty {
            inputs.push(details(
                &DAYS,
                &[
                    part("2026-01-01", "s3://current/day/2026-01-01", true),
                    part("2026-01-02", "s3://current/day/2026-01-02", true),
                ],
            ));
        }
    }
    inputs
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Input {
    Files,
    Values(usize),
}

struct Checks<'a> {
    f: &'a Fixture,
    evidence: Vec<Value>,
}

impl Checks<'_> {
    fn check(
        &mut self,
        actor: &TrinoClient,
        sql: &str,
        expected: &[Value],
        input: Input,
    ) -> Result<()> {
        let mark = self.f.storage.request_log().len();
        let plan = query(actor, &format!("EXPLAIN (TYPE DISTRIBUTED) {sql}"))
            .with_context(|| format!("plan for {sql}"))?
            .1;
        let display = plan
            .iter()
            .filter_map(|r| r[0].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let before = self.f.storage.request_log().len();
        let (_, actual) = query(actor, sql).with_context(|| sql.to_owned())?;
        let log = self.f.storage.request_log();
        let requests = log[mark..]
            .iter()
            .map(|r| json!([r.method, r.path]))
            .collect::<Vec<_>>();
        let hms = self.f.observed();
        self.evidence.push(
            json!({"sql":sql,"expected":expected,"actual":actual,"input":format!("{input:?}"),
            "plan":display,"hms":hms,"storage":requests}),
        );
        ensure!(actual == expected, "{sql}: {actual:?} vs {expected:?}");
        ensure!(mark == before, "EXPLAIN read external files: {requests:?}");
        let scan = display.contains("SCAN ");
        match input {
            Input::Files => ensure!(
                scan && log[before..]
                    .iter()
                    .any(|r| r.method == "GET" && r.path.ends_with("/part")),
                "{sql}: expected file reads: {display} {requests:?}"
            ),
            Input::Values(count) => {
                ensure!(
                    !scan && display.contains(&format!("VALUES ({count} rows)")),
                    "{sql}: expected {input:?}, got {display}"
                );
                ensure!(
                    requests.is_empty() && !hms.iter().any(|tag| tag.starts_with("details")),
                    "{sql}: metadata read files or descriptors: {requests:?} {hms:?}"
                );
            }
        }
        Ok(())
    }

    fn compare(&mut self, user: &impl Fn(&str) -> Result<TrinoClient>) -> Result<()> {
        use Input::*;
        let f = self.f;
        let jan1 = json!(["2026-01-01"]);
        let jan2 = json!(["2026-01-02"]);
        let one = std::slice::from_ref(&jan1);
        let two = std::slice::from_ref(&jan2);
        let reader = user("reader")?;
        let enabled = reader.with_session(&[("x-trino-session", ENABLED)]);
        f.put_amounts("day/2026-01-01/part", &[2, 3])?;
        // The partition exists. A hidden marker makes its directory visible
        // to the object service without supplying a data row.
        f.put_amounts("day/2026-01-02/_SUCCESS", &[999])?;
        for projected in [false, true] {
            f.install(replies(projected, false));
            self.check(&reader, MAX, one, Files)?;
            f.install(replies(projected, false));
            self.check(&enabled, MAX, two, Values(2))?;
            f.install(replies(projected, false));
            self.check(
                &enabled,
                "SELECT DISTINCT ds FROM shop.sales.items ORDER BY ds",
                &[jan1.clone(), jan2.clone()],
                Values(2),
            )?;
            f.install(replies(projected, false));
            self.check(
                &enabled,
                "SELECT count(*) FROM shop.sales.items",
                &[json!([2])],
                Files,
            )?;
        }
        for (sql, row) in [
            (
                "SELECT max(ds), count(*) FROM shop.sales.items",
                json!(["2026-01-01", 2]),
            ),
            ("SELECT max(amount) FROM shop.sales.items", json!([3])),
            (
                "SELECT max(ds) FROM shop.sales.items WHERE amount=3",
                jan1.clone(),
            ),
            ("SELECT max(ds) FROM deferred.sales.items", jan1.clone()),
        ] {
            f.install(replies(false, false));
            self.check(&enabled, sql, &[row], Files)?;
        }
        for (name, row) in [
            ("filtered", json!([null])),
            ("masked", json!(["2000-01-01"])),
        ] {
            f.install(replies(false, false));
            self.check(
                &user(name)?.with_session(&[("x-trino-session", ENABLED)]),
                "SELECT max(ds) FROM secured.sales.items",
                &[row],
                Files,
            )?;
        }
        f.install(replies(false, true));
        self.check(&enabled, MAX, &[json!([null])], Values(0))?;
        f.put_amounts("day/2026-01-02/part", &[5])?;
        f.install(replies(false, false));
        self.check(
            &enabled,
            "SELECT count(*) FROM shop.sales.items",
            &[json!([3])],
            Files,
        )?;
        f.install(replies(false, false));
        let local=reader.with_session(&[("x-trino-session","optimize_metadata_queries=true,novarocks_enable_connector_static_predicate_pushdown=false")]);
        self.check(
            &local,
            "SELECT max(ds) FROM shop.sales.items WHERE ds < DATE '2026-01-02'",
            one,
            Values(2),
        )?;
        Ok(())
    }
}

impl Scenario for MetadataQueries {
    fn name(&self) -> &'static str {
        "connector/hive-metadata-queries"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "optimizer.aggregate",
            secondary: &[
                "optimizer.plan",
                "optimizer.predicate",
                "sql.session",
                "object-storage",
                "query.result",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let rules = root.join("rules.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({
                "tables":[
                    {"user":"filtered","privileges":["SELECT"],"filter":"amount > 100"},
                    {"user":"masked","privileges":["SELECT"],"columns":[{"name":"ds","mask":"CASE WHEN amount > 0 THEN DATE '2000-01-01' ELSE ds END"}]},
                    {"privileges":["SELECT"]}
                ],
                "procedures":[]
            }))?,
        )?;
        let (fixture, launch) = Fixture::start_with(root, |shop| {
            let mut secured = shop.clone();
            secured.name = "secured".into();
            secured.properties.extend([
                ("hive.security".into(), "file".into()),
                ("security.config-file".into(), rules.display().to_string()),
            ]);
            let mut deferred = shop.clone();
            deferred.name = "deferred".into();
            deferred
                .properties
                .insert("hive.max-partitions-for-eager-load".into(), "1".into());
            vec![secured, deferred]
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
        cx.action(
            "compare distributed plans, result rows and file requests for the metadata switch",
        );
        let dir = cx.scenario_root().canonicalize()?;
        let lock = self.0.lock().unwrap();
        let f = lock.as_ref().context("missing metadata fixture")?;
        let mut checks = Checks {
            f,
            evidence: Vec::new(),
        };
        let result = checks.compare(&|user| {
            TrinoClient::new(cx.trino_port(), user, cx.deadline(), &dir.join(user))
        });
        fs::write(
            dir.join("plans.json"),
            serde_json::to_vec_pretty(&checks.evidence)?,
        )?;
        result
    }
}
