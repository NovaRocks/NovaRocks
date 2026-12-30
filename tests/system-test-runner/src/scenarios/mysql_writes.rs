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

//! Real MySQL writes from three Workers. Independent native sessions own
//! fixture preparation and observations, never the connector's cleanup.
mod credentials;
mod dml;
mod relay;

use super::declarations::{CONNECTOR_FIXTURE, DOCKER_ENVIRONMENT};
use crate::{
    actors::trino_protocol::{RawResponse, TrinoClient},
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig, workspace_root,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    RoleFile, RoleTarget, TestClusterOwner,
    mysql::{CaseBinding, GtidMode, MySqlBatch, MySqlSide, private_database},
    preconfigured_catalog::{PreparedRoleCatalogDirectory, RoleCatalogFixture},
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use relay::{At, Event, Relay, Step};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct Writes<
    const LINE: u8,
    const GTID: bool,
    const DML: bool = false,
    const LOGINS: bool = false,
>(Mutex<Option<Fixture>>);

impl<const LINE: u8, const GTID: bool, const DML: bool, const LOGINS: bool> Scenario
    for Writes<LINE, GTID, DML, LOGINS>
{
    fn name(&self) -> &'static str {
        if LOGINS {
            return match (LINE, GTID) {
                (8, false) => "mysql/credentials-8-off",
                (8, true) => "mysql/credentials-8-on",
                (9, false) => "mysql/credentials-9-off",
                (9, true) => "mysql/credentials-9-on",
                _ => unreachable!(),
            };
        }
        match (LINE, GTID, DML) {
            (8, false, false) => "mysql/writes-8-off",
            (8, false, true) => "mysql/dml-8-off",
            (8, true, false) => "mysql/writes-8-on",
            (8, true, true) => "mysql/dml-8-on",
            (9, false, false) => "mysql/writes-9-off",
            (9, false, true) => "mysql/dml-9-off",
            (9, true, false) => "mysql/writes-9-on",
            (9, true, true) => "mysql/dml-9-on",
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
            .with_programs(&["docker", "python3"]);
        for path in [
            "tests/sql/correctness/mysql/shop.sql",
            "tests/cluster-harness/src/mysql/tls.rs",
            "tests/cluster-harness/src/mysql.rs",
            "tests/system-test-runner/src/scenarios/mysql_writes/relay.rs",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            });
        }
        if LOGINS {
            declaration.owned_inputs.push(OwnedInput {
                path: "tests/system-test-runner/src/scenarios/mysql_writes/credentials.rs".into(),
                kind: InputKind::Container,
            });
        }
        if DML {
            declaration.owned_inputs.push(OwnedInput {
                path: "tests/system-test-runner/src/scenarios/mysql_writes/dml.rs".into(),
                kind: InputKind::Container,
            });
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mode = if GTID { GtidMode::On } else { GtidMode::Off };
        let batch = MySqlBatch::start_with_gtid(
            workspace_root()?,
            root,
            LINE,
            mode,
            deadline
                .checked_duration_since(Instant::now())
                .context("MySQL startup deadline")?,
        )?;
        batch.observe_statements()?;
        let relay = Relay::start(batch.host_address())?;
        let side = MySqlSide::NovaRocks;
        let catalog = |name: &str, (user, password): (&str, &str)| RoleCatalogFixture {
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
                        "jdbc:mysql://127.0.0.1:{}/?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectionTimeZone=UTC",
                        relay.port
                    ),
                ),
                ("write.batch-size".into(), "2".into()),
            ]),
        };
        let mut forced = catalog("forced_text", side.credentials(false));
        forced
            .properties
            .insert("jdbc-types-mapped-to-varchar".into(), "smallint".into());
        let mut catalogs = vec![
            catalog("writer", side.credentials(false)),
            catalog("keep_tables", side.no_drop_credentials()),
            forced,
        ];
        if DML {
            let mut direct = catalog("direct", side.credentials(false));
            for name in [
                "insert.non-transactional-insert.enabled",
                "merge.non-transactional-merge.enabled",
            ] {
                direct.properties.insert(name.into(), "true".into());
            }
            catalogs.push(direct);
        }
        let mut launch = ScenarioLaunchConfig::default();
        if LOGINS {
            batch.grant_order_id_only()?;
            credentials::configure(&mut launch, &mut catalogs);
        }
        *self.0.lock().unwrap() = Some(Fixture { batch, relay, mode });
        PreparedRoleCatalogDirectory::prepare(&root.join("write-fe"), &catalogs)?
            .apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for be in 0..3 {
            PreparedRoleCatalogDirectory::prepare(&root.join(format!("write-be-{be}")), &catalogs)?
                .apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(be));
        }
        if DML {
            launch.config_overlay.set(
                RoleTarget::Fe,
                RoleFile::Config,
                "query.remote-task.max-error-duration",
                "10s",
            );
        }
        let policy = root.join("writer.json");
        let mut rules = json!({"tables":[
            {"user":"filtered","catalog":"writer","table":"shops","privileges":["SELECT","INSERT","UPDATE","DELETE"],"filter":"shop_id = 1"},
            {"user":"masked","catalog":"writer","table":"shops","privileges":["SELECT","INSERT","UPDATE","DELETE"],"columns":[{"name":"note","mask":"CAST(9 AS INTEGER)"}]},
            {"user":"reader","catalog":"writer","privileges":["SELECT"]},
            {"user":"writer","privileges":["SELECT","INSERT","UPDATE","DELETE","OWNERSHIP"]}
        ]});
        if LOGINS {
            rules["functions"] = json!([
                {"catalog":"system","schema":"builtin","privileges":["EXECUTE"]},
                {"user":"writer","catalog":"writer","schema":"system","function":"query","privileges":["EXECUTE"]}
            ]);
        }
        fs::write(&policy, serde_json::to_vec(&rules)?)?;
        let properties = root.join("writer.properties");
        fs::write(
            &properties,
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                policy.display()
            ),
        )?;
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "access-control.config-files",
            properties.display().to_string(),
        );
        Ok(launch)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let guard = self.0.lock().unwrap();
        let f = guard.as_ref().context("missing MySQL batch")?;
        ensure!(
            cx.handle().be_count() == 3
                && f.batch.server_version().starts_with(&format!("{LINE}."))
        );
        if LOGINS {
            return f.query_logins(cx);
        }
        let actor = |user: &str| {
            TrinoClient::new(
                cx.trino_port(),
                user,
                cx.deadline(),
                &cx.scenario_root().join(user),
            )
        };
        let writer = actor("writer")?;
        let filtered = actor("filtered")?;
        let masked = actor("masked")?;
        if DML {
            let reader = actor("reader")?;
            return f.row_changes(cx, &writer, &reader, &filtered, &masked);
        }
        let deadline = cx.deadline();
        f.missing_columns(&writer, cx)?;
        f.policy(&filtered, &masked, deadline)?;
        f.text_mapping(&writer)?;
        cx.action("Verified target filters, masks, forced text and native NULL bindings");
        f.parallel(&writer, deadline)?;
        cx.action("Observed multiple staging sessions and one ID-filtered import");
        for (catalog, lose_drop) in [("writer", false), ("keep_tables", false), ("writer", true)] {
            f.compensate(
                &writer,
                catalog,
                catalog == "keep_tables",
                lose_drop,
                deadline,
            )?;
            cx.action(format!("Observed independent committed row before CTAS cancellation on {catalog}, lost DROP acknowledgement={lose_drop}"));
        }
        f.cleanup_denied(&writer)?;
        f.competition(&writer, deadline)?;
        f.late_creation(&writer, deadline)?;
        f.rejected_import(&writer, deadline)?;
        for step in [
            Step::Create,
            Step::Stage,
            Step::Write,
            Step::CreateIds,
            Step::Import,
            Step::DropStage,
        ] {
            f.unknown(&writer, step, deadline)?;
            cx.action(format!(
                "Observed confirmed MySQL {step:?} and lost its OK without a retry"
            ));
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        if let Some(f) = self.0.lock().unwrap().take() {
            drop(f.relay);
            f.batch.close()?;
        }
        Ok(())
    }
}

struct Fixture {
    batch: MySqlBatch,
    relay: Relay,
    mode: GtidMode,
}

struct Case {
    db: String,
    native: CaseBinding,
}

impl Case {
    fn rows(&self, sql: &str) -> Result<Vec<Vec<String>>> {
        Ok(self.native.read(false, sql)?.rows)
    }

    fn tables(&self) -> Result<Vec<String>> {
        Ok(self.rows("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME;")?.into_iter().map(|mut r|r.remove(0)).collect())
    }

    fn ctas(&self, catalog: &str) -> String {
        format!(
            "CREATE TABLE {catalog}.{}.report AS SELECT 17 AS customer_id, 3 AS paid_count",
            self.db
        )
    }

    fn insert_other(&self) -> Result<()> {
        ensure!(self.rows("SELECT count(*) FROM report;")? == [["0"]]);
        self.native
            .prepare("INSERT INTO report (customer_id, paid_count) VALUES (99,1);")?;
        ensure!(self.rows("SELECT customer_id, paid_count FROM report;")? == [["99", "1"]]);
        Ok(())
    }
}

fn success(pages: &[RawResponse], count: u64) -> Result<()> {
    let doc = pages
        .last()
        .context("missing terminal page")?
        .assert_success()?;
    ensure!(
        doc["stats"]["state"] == "FINISHED" && doc["updateCount"] == count,
        "expected update count {count}, got {doc}"
    );
    Ok(())
}

fn failure(pages: &[RawResponse]) -> Result<Value> {
    let doc = pages.last().context("missing failure page")?.json()?;
    ensure!(
        doc["error"].is_object() && doc["updateCount"].is_null(),
        "expected a failed write: {doc}"
    );
    Ok(doc["error"].clone())
}

fn admitted(actor: &TrinoClient, sql: &str) -> Result<RawResponse> {
    let mut page = actor.submit(sql)?;
    while page.assert_success()?["stats"]["state"] == "QUEUED" {
        page = actor.get(&page.next_uri()?.context("write ended before admission")?)?;
    }
    Ok(page)
}

fn cancel(actor: &TrinoClient, page: &RawResponse) -> Result<()> {
    let response = actor.delete(&page.next_uri()?.context("no active write to cancel")?)?;
    ensure!(
        response.status == 204,
        "cancellation returned HTTP {}",
        response.status
    );
    Ok(())
}

fn count(events: &[Event], step: Step) -> usize {
    events.iter().filter(|e| e.step == step).count()
}

impl Fixture {
    fn case(&self) -> Result<Case> {
        let db = private_database();
        let native = self.batch.bind(MySqlSide::NovaRocks, Some(&db))?;
        Ok(Case { native, db })
    }

    fn log(&self, c: &Case, deadline: Instant) -> Result<Vec<Vec<String>>> {
        Ok(self
            .batch
            .writer_commands(deadline)?
            .rows
            .into_iter()
            .filter(|r| r[3].contains(&c.db))
            .collect())
    }

    // Hold a real prepare or OK while a separate MySQL session inspects or
    // changes the database. Release the writer even if the observation fails.
    fn during(
        &self,
        actor: &TrinoClient,
        sql: &str,
        step: Step,
        at: At,
        deadline: Instant,
        inspect: impl FnOnce(&str) -> Result<()>,
    ) -> Result<Vec<RawResponse>> {
        let paused = self.relay.pause(step, at);
        std::thread::scope(move |scope| {
            let writing = scope.spawn(move || actor.execute(sql));
            let observation = paused.wait(deadline).and_then(|object| inspect(&object));
            drop(paused);
            observation?;
            writing
                .join()
                .map_err(|_| anyhow::anyhow!("writer panicked"))?
        })
    }

    fn missing_columns(&self, actor: &TrinoClient, cx: &mut ScenarioContext) -> Result<()> {
        let c = self.case()?;
        let settings = c.rows(
            "SELECT @@GLOBAL.gtid_mode, @@GLOBAL.enforce_gtid_consistency, @@SESSION.sql_mode;",
        )?;
        let row = settings.first().context("missing GTID settings")?;
        ensure!(
            row[0] == self.mode.name() && row[2].contains("STRICT_TRANS_TABLES"),
            "{settings:?}"
        );
        if self.mode == GtidMode::On {
            ensure!(row[1] == "ON");
        }
        cx.action(format!(
            "MySQL {} GTID, consistency and mode {row:?}",
            self.batch.server_version()
        ));
        for (table, column) in [
            ("generated_key", "INT NOT NULL AUTO_INCREMENT PRIMARY KEY"),
            ("with_default", "INT NULL DEFAULT 7"),
            ("required_value", "INT NOT NULL"),
        ] {
            for bind_null in [false, true] {
                let c = self.case()?;
                let db = &c.db;
                let clone = match self.mode {
                    GtidMode::Off => format!("AS SELECT * FROM {table} WHERE 0=1"),
                    GtidMode::On => format!("LIKE {table}"),
                };
                // An independent native copy determines what the server actually
                // accepts for an omitted AUTO_INCREMENT or explicit NULL.
                c.native.prepare(&format!(
                    "CREATE TABLE {table} (note {column}, payload INT); CREATE TABLE control_copy {clone}; ALTER TABLE control_copy ADD COLUMN nr_sink_id BIGINT;"
                ))?;
                let (cols, values) = if bind_null {
                    ("payload, note", "42, NULL")
                } else {
                    ("payload", "42")
                };
                let control = c.rows("SHOW CREATE TABLE control_copy;")?[0][1].clone();
                let trial = c.native.prepare(&format!(
                    "INSERT INTO control_copy ({cols},nr_sink_id) VALUES ({values},1);"
                ));
                let expected_error = match trial {
                    Ok(()) => None,
                    Err(e) => {
                        let text = format!("{e:#}");
                        Some(
                            [1048_u16, 1364]
                                .into_iter()
                                .find(|code| text.contains(&format!("ERROR {code}")))
                                .context("unexpected native copy error")?,
                        )
                    }
                };
                match table {
                    "required_value" => {
                        ensure!(expected_error == Some(if bind_null { 1048 } else { 1364 }))
                    }
                    "generated_key" if self.mode == GtidMode::Off => {}
                    _ => ensure!(expected_error.is_none()),
                }
                let sql = format!("INSERT INTO writer.{db}.{table} ({cols}) VALUES ({values})");
                let mark = self.relay.mark();
                let deadline = cx.deadline();
                let pages = self.during(
                    actor,
                    &sql,
                    Step::Write,
                    At::BeforePrepare,
                    deadline,
                    |stage| {
                        let definition = c.rows(&format!("SHOW CREATE TABLE `{stage}`;"))?;
                        let actual = &definition[0][1];
                        ensure!(
                            actual.replace(stage, "control_copy") == control,
                            "stage definition differs from native copy: {actual} {control}"
                        );
                        cx.action(format!(
                            "{table} explicit NULL={bind_null}, actual staging definition {actual}"
                        ));
                        Ok(())
                    },
                )?;
                let events = self.relay.events(mark);
                let log = self.log(&c, deadline)?;
                let copy = log
                    .iter()
                    .find(|r| r[2] == "Execute" && r[3].starts_with("CREATE TABLE "))
                    .context("missing stage copy")?;
                ensure!(
                    copy[3].contains(if self.mode == GtidMode::Off {
                        " AS SELECT * FROM "
                    } else {
                        " LIKE "
                    }),
                    "{copy:?}"
                );
                let helper = format!("INSERT INTO `{db}`.`nr_sinks_");
                let inserts = log
                    .iter()
                    .filter(|r| {
                        r[2] == "Prepare"
                            && r[3].starts_with("INSERT INTO ")
                            && !r[3].starts_with(&helper)
                    })
                    .collect::<Vec<_>>();
                ensure!(
                    inserts
                        .iter()
                        .any(|r| r[3].starts_with(&format!("INSERT INTO `{db}`.`nr_stage_")))
                        && inserts
                            .iter()
                            .filter(|r| r[3].starts_with(&format!("INSERT INTO `{db}`.`{table}`")))
                            .count()
                            == usize::from(expected_error.is_none()),
                    "missing business statements: {log:?}"
                );
                for r in inserts {
                    let list = r[3]
                        .split_once('(')
                        .context("omitted business column list")?
                        .1
                        .split_once(')')
                        .context("unclosed column list")?
                        .0;
                    ensure!(
                        list.contains("`payload`") && list.contains("`note`") == bind_null,
                        "{list}"
                    );
                }
                if let Some(code) = expected_error {
                    let error = failure(&pages)?;
                    ensure!(
                        events
                            .iter()
                            .any(|e| e.step == Step::Write && e.error == Some(code))
                            && count(&events, Step::Import) == 0,
                        "{events:?} {error}"
                    );
                    ensure!(c.rows(&format!("SELECT count(*) FROM {table};"))? == [["0"]]);
                    cx.action(format!(
                        "{table} explicit NULL={bind_null} rejected while staging ({code})"
                    ));
                } else {
                    success(&pages, 1)?;
                    let expected = match (table, bind_null) {
                        ("with_default", false) => "7",
                        ("with_default", true) => "NULL",
                        ("generated_key", _) => "1",
                        _ => anyhow::bail!("native copy accepted an omitted required column"),
                    };
                    ensure!(
                        c.rows(&format!("SELECT note,payload FROM {table};"))?
                            == [[expected, "42"]]
                    );
                    ensure!(count(&events, Step::Import) == 1);
                    cx.action(format!(
                        "{table} explicit NULL={bind_null} imported with note={expected}"
                    ));
                }
                let tables = c.tables()?;
                ensure!(
                    tables.len() == 2
                        && tables
                            .iter()
                            .all(|name| name == "control_copy" || name == table)
                        && count(&events, Step::Drop) == 0,
                    "{events:?}"
                );
            }
        }
        Ok(())
    }

    fn policy(
        &self,
        filtered: &TrinoClient,
        masked: &TrinoClient,
        deadline: Instant,
    ) -> Result<()> {
        let c = self.case()?;
        let table = format!("writer.{}.shops", c.db);
        c.native.prepare("CREATE TABLE shops (id INT PRIMARY KEY, shop_id INT NULL DEFAULT 2, note INT NULL DEFAULT 7);")?;
        for (actor, values) in [
            (filtered, "(id) VALUES (1)"),
            (masked, "(id,shop_id) VALUES (2,1)"),
        ] {
            let pages = actor.execute(&format!("INSERT INTO {table} {values}"))?;
            failure(&pages)?;
            ensure!(
                self.log(&c, deadline)?.is_empty(),
                "unauthorized write prepared staging SQL"
            );
        }
        success(
            &filtered.execute(&format!("INSERT INTO {table} (shop_id,id) VALUES (1,3)"))?,
            1,
        )?;
        for v in ["2", "NULL"] {
            let pages = filtered.execute(&format!(
                "INSERT INTO {table} (id,shop_id) VALUES (4,1), (5,{v})"
            ))?;
            failure(&pages)?;
            ensure!(c.rows("SELECT id,shop_id,note FROM shops;")? == [["3", "1", "7"]]);
            ensure!(c.tables()? == ["shops"]);
        }
        Ok(())
    }

    fn text_mapping(&self, actor: &TrinoClient) -> Result<()> {
        let c = self.case()?;
        c.native.prepare(
            "CREATE TABLE original (id INT, v SMALLINT); INSERT INTO original VALUES (1,42);",
        )?;
        let table = format!("forced_text.{}.original", c.db);
        let error = failure(&actor.execute(&format!("INSERT INTO {table} VALUES (2,'123')"))?)?;
        ensure!(
            error["message"]
                .as_str()
                .is_some_and(|m| m.contains("mapped to VARCHAR")),
            "{error}"
        );
        success(
            &actor.execute(&format!("INSERT INTO {table} VALUES (3,NULL)"))?,
            1,
        )?;
        success(
            &actor.execute(&format!(
                "CREATE TABLE writer.{}.rebound AS SELECT v FROM {table} WHERE id=1",
                c.db
            ))?,
            1,
        )?;
        ensure!(c.rows("SELECT id,v FROM original ORDER BY id;")? == [["1", "42"], ["3", "NULL"]]);
        ensure!(c.rows("SELECT v FROM rebound;")? == [["42"]]);
        ensure!(c.rows("SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='rebound';")?==[["longtext"]]);
        Ok(())
    }

    fn parallel(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let c = self.case()?;
        let db = &c.db;
        c.native.prepare("CREATE TABLE seq (i INT); INSERT INTO seq WITH RECURSIVE n AS (SELECT 1 i UNION ALL SELECT i+1 FROM n WHERE i<96) SELECT i FROM n;")?;
        // The grouping exchange distributes distinct keys after one MySQL scan.
        let sql = format!(
            "CREATE TABLE writer.{db}.report AS SELECT i AS customer_id, count(*) AS paid_count FROM writer.{db}.seq GROUP BY i"
        );
        let actor=actor.with_session(&[("x-trino-session","allow_pushdown_into_connectors=false,writer.write_parallelism=3,writer.write_batch_size=7")]);
        // One writer holds an unacknowledged statement. Other connections
        // must demonstrably commit rows before we cancel this incomplete set.
        let interrupted = self.relay.mark();
        let pause = self.relay.pause(Step::Write, At::BeforeOk);
        let page = admitted(&actor, &sql)?;
        let stage = pause.wait(deadline)?;
        while c.rows(&format!("SELECT count(*) FROM `{stage}`;"))? == [["0"]] {
            ensure!(
                Instant::now() < deadline,
                "no independent writer committed rows"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        cancel(&actor, &page)?;
        drop(pause);
        let events = self.await_drop(interrupted, deadline)?;
        ensure!(
            count(&events, Step::Import) == 0 && c.tables()? == ["seq"],
            "{events:?}"
        );
        let mark = self.relay.mark();
        let pages=self.during(&actor,&sql,Step::Import,At::BeforePrepare,deadline,|_|{
            ensure!(c.rows("SELECT count(*) FROM report;")?==[["0"]]);
            let events=self.relay.events(mark);
            let name=|step|events.iter().find(|e|e.step==step).map(|e|e.table.clone()).context("missing confirmed helper");
            let stage=name(Step::Stage)?;
            let ids=name(Step::CreateIds)?;
            let staged=c.rows(&format!("SELECT count(*),count(DISTINCT nr_sink_id) FROM `{stage}`;"))?;
            ensure!(staged[0][0]=="96" && staged[0][1].parse::<usize>()?>=2,"{staged:?}");
            ensure!(c.rows(&format!("SELECT count(*) FROM `{stage}` s WHERE NOT EXISTS (SELECT 1 FROM `{ids}` i WHERE i.nr_sink_id=s.nr_sink_id);"))?==[["0"]]);
            Ok(())
        })?;
        success(&pages, 96)?;
        ensure!(c.rows("SELECT count(*), count(DISTINCT customer_id), sum(customer_id), sum(paid_count) FROM report;")?==[["96","96","4656","96"]]);
        ensure!(c.tables()? == ["report", "seq"]);
        let log = self.log(&c, deadline)?;
        let calls = log
            .iter()
            .filter(|r| r[2] == "Execute" && r[3].starts_with("INSERT INTO "))
            .collect::<Vec<_>>();
        let events = self.relay.events(mark);
        let temp = &events
            .iter()
            .find(|e| e.step == Step::Stage)
            .context("missing stage")?
            .table;
        let writers = calls
            .iter()
            .filter(|r| r[3].starts_with(&format!("INSERT INTO `{db}`.`{temp}`")))
            .map(|r| &r[0])
            .collect::<BTreeSet<_>>();
        ensure!(writers.len() >= 2, "missing distributed writers");
        let imports = calls
            .iter()
            .filter(|r| r[3].starts_with(&format!("INSERT INTO `{db}`.`report`")))
            .collect::<Vec<_>>();
        ensure!(
            imports.len() == 1
                && imports[0][3].contains("WHERE EXISTS")
                && !writers.contains(&imports[0][0])
        );
        Ok(())
    }

    fn await_drop(&self, mark: usize, deadline: Instant) -> Result<Vec<Event>> {
        loop {
            let events = self.relay.events(mark);
            if count(&events, Step::Drop) > 0 {
                return Ok(events);
            }
            ensure!(
                Instant::now() < deadline,
                "formal DROP not observed: {events:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn compensate(
        &self,
        actor: &TrinoClient,
        catalog: &str,
        denied: bool,
        lose_drop: bool,
        deadline: Instant,
    ) -> Result<()> {
        let c = self.case()?;
        let mark = self.relay.mark();
        // The target and stage have already been acknowledged. No business
        // row can be written before its first prepared statement is sent.
        let gate = self.relay.pause(Step::Write, At::BeforePrepare);
        let loss = lose_drop.then(|| self.relay.pause(Step::Drop, At::LoseOk));
        let page = admitted(actor, &c.ctas(catalog))?;
        let stage = gate.wait(deadline)?;
        ensure!(c.tables()?.contains(&stage));
        c.insert_other()?;
        cancel(actor, &page)?;
        drop(gate);
        let events = self.await_drop(mark, deadline)?;
        if let Some(loss) = loss {
            ensure!(loss.wait(deadline)? == "report");
        }
        ensure!(
            count(&events, Step::Import) == 0
                && count(&events, Step::Drop) == 1
                && count(&events, Step::DropStage) == 1,
            "{events:?}"
        );
        for event in events
            .iter()
            .filter(|e| matches!(e.step, Step::Drop | Step::DropStage))
        {
            ensure!(event.error == denied.then_some(1142), "{event:?}");
        }
        let tables = c.tables()?;
        if denied {
            ensure!(tables == [stage, "report".to_string()], "{tables:?}");
            ensure!(c.rows("SELECT customer_id,paid_count FROM report;")? == [["99", "1"]]);
        } else {
            ensure!(tables.is_empty(), "{tables:?}");
        }
        let account = if denied {
            MySqlSide::NovaRocks.no_drop_credentials().0
        } else {
            MySqlSide::NovaRocks.credentials(false).0
        };
        let commands = self.log(&c, deadline)?;
        ensure!(!commands.is_empty() && commands.iter().all(|r| r[1] == account));
        // A rejected PREPARE may not enter general_log. Its actual error
        // packet above must still be recorded independently for both objects.
        if !denied {
            ensure!(
                commands
                    .iter()
                    .filter(|r| r[2] == "Execute"
                        && r[3].starts_with("DROP TABLE ")
                        && r[3].contains("`report`"))
                    .count()
                    == 1
            );
        }
        ensure!(
            !commands
                .iter()
                .any(|r| r[3].starts_with(&format!("INSERT INTO `{}`.`report`", c.db)))
        );
        Ok(())
    }

    fn cleanup_denied(&self, actor: &TrinoClient) -> Result<()> {
        let c = self.case()?;
        let mark = self.relay.mark();
        failure(&actor.execute(&c.ctas("keep_tables"))?)?;
        let events = self.relay.events(mark);
        ensure!(
            count(&events, Step::Import) == 1 && count(&events, Step::Drop) == 0,
            "{events:?}"
        );
        for step in [Step::DropStage, Step::DropIds] {
            ensure!(
                count(&events, step) == 1
                    && events
                        .iter()
                        .any(|e| e.step == step && e.error == Some(1142)),
                "{events:?}"
            );
        }
        ensure!(
            c.tables()?.len() == 3
                && c.rows("SELECT customer_id,paid_count FROM report;")? == [["17", "3"]]
        );
        Ok(())
    }

    fn competition(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        for step in [Step::Create, Step::Stage] {
            for ignore in [false, true] {
                let c = self.case()?;
                let mark = self.relay.mark();
                let mut sql = c.ctas("writer");
                if ignore {
                    sql = sql.replacen("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1);
                }
                let pages=self.during(actor,&sql,step,At::BeforePrepare,deadline,|name|{
                    c.native.prepare(&format!("CREATE TABLE `{name}` (external_id INT); INSERT INTO `{name}` VALUES (99);"))
                })?;
                if ignore && step == Step::Create {
                    success(&pages, 0)?;
                } else {
                    failure(&pages)?;
                }
                let events = self.relay.events(mark);
                let competitor = events
                    .iter()
                    .find(|e| e.step == step && e.error == Some(1050))
                    .context("missing server-side create conflict")?;
                ensure!(
                    count(&events, Step::Import) == 0
                        && count(&events, Step::Drop) == usize::from(step == Step::Stage)
                        && count(&events, Step::DropStage) == 0,
                    "{events:?}"
                );
                ensure!(c.tables()? == [&competitor.table[..]]);
                ensure!(
                    c.rows(&format!("SELECT external_id FROM `{}`;", competitor.table))?
                        == [["99"]]
                );
            }
        }
        Ok(())
    }

    fn late_creation(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let c = self.case()?;
        let mark = self.relay.mark();
        let created = self.relay.pause(Step::Create, At::BeforeOk);
        let page = admitted(actor, &c.ctas("writer"))?;
        ensure!(created.wait(deadline)? == "report");
        c.insert_other()?;
        cancel(actor, &page)?;
        drop(created);
        let events = self.await_drop(mark, deadline)?;
        ensure!(
            count(&events, Step::Drop) == 1
                && count(&events, Step::Import) == 0
                && c.tables()?.is_empty(),
            "{events:?}"
        );
        Ok(())
    }

    fn rejected_import(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let c = self.case()?;
        let mark = self.relay.mark();
        let pages=self.during(actor,&c.ctas("writer"),Step::Import,At::BeforePrepare,deadline,|_|{
            c.native.prepare("ALTER TABLE report ADD UNIQUE (customer_id); INSERT INTO report VALUES (17,1);")?;
            ensure!(c.rows("SELECT customer_id, paid_count FROM report;")?==[["17","1"]]);
            Ok(())
        })?;
        failure(&pages)?;
        let events = self.relay.events(mark);
        ensure!(
            events
                .iter()
                .any(|e| e.step == Step::Import && e.error == Some(1062))
                && count(&events, Step::Drop) == 1
                && c.tables()?.is_empty(),
            "{events:?}"
        );
        Ok(())
    }

    fn unknown(&self, actor: &TrinoClient, step: Step, deadline: Instant) -> Result<()> {
        let c = self.case()?;
        let mark = self.relay.mark();
        let loss = self.relay.pause(step, At::LoseOk);
        let pages = actor.execute(&c.ctas("writer"))?;
        let error = failure(&pages)?;
        let name = loss.wait(deadline)?;
        let events = if step == Step::Write {
            self.await_drop(mark, deadline)?
        } else {
            self.relay.events(mark)
        };
        ensure!(
            count(&events, step) == 1,
            "repeated unknown {step:?}: {events:?} {error}"
        );
        let tables = c.tables()?;
        match step {
            Step::Create => {
                ensure!(
                    count(&events, Step::Stage) == 0
                        && count(&events, Step::Drop) == 0
                        && tables == ["report"]
                );
                ensure!(c.rows("SELECT count(*) FROM report;")? == [["0"]]);
            }
            Step::Write => {
                ensure!(
                    count(&events, Step::Drop) == 1
                        && count(&events, Step::Import) == 0
                        && tables.is_empty(),
                    "{events:?} {tables:?}"
                );
            }
            Step::Stage | Step::CreateIds => {
                // The connector owns only objects whose CREATE was confirmed.
                ensure!(
                    count(&events, Step::Drop) == 1
                        && count(&events, Step::Import) == 0
                        && tables == [name],
                    "{events:?} {tables:?}"
                );
            }
            Step::Import | Step::DropStage => {
                ensure!(
                    count(&events, Step::Import) == 1
                        && count(&events, Step::Drop) == 0
                        && tables == ["report"],
                    "{events:?} {tables:?}"
                );
                ensure!(c.rows("SELECT customer_id,paid_count FROM report;")? == [["17", "3"]]);
            }
            _ => unreachable!(),
        }
        Ok(())
    }
}
