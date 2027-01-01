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

//! One observed read per scan and demand-driven connection shutdown.
use super::{
    declarations::{CONNECTOR_FIXTURE, DOCKER_ENVIRONMENT},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig, workspace_root,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    RoleTarget, TestClusterOwner,
    mysql::{CaseBinding, MySqlBatch, MySqlSide, MySqlTestTls, private_database},
    preconfigured_catalog::{PreparedRoleCatalogDirectory, RoleCatalogFixture},
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct Reads<const LINE: u8>(Mutex<Option<Fixture>>);

impl<const LINE: u8> Scenario for Reads<LINE> {
    fn name(&self) -> &'static str {
        match LINE {
            8 => "mysql/reads-8",
            9 => "mysql/reads-9",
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
            .with_programs(&["docker"]);
        for path in [
            "tests/sql/correctness/mysql/shop.sql",
            "tests/cluster-harness/src/mysql/tls.rs",
            "tests/cluster-harness/src/mysql.rs",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            });
        }
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let batch = MySqlBatch::start_with_tls(
            workspace_root()?,
            root,
            LINE,
            &MySqlTestTls::generate()?,
            deadline
                .checked_duration_since(Instant::now())
                .context("startup deadline")?,
        )?;
        let fixture = Fixture::new(batch)?;
        let mut launch = ScenarioLaunchConfig::default();
        let (user, pass) = MySqlSide::NovaRocks.credentials(true);
        let catalog = |name: &str, zone: &str, comment: bool| {
            let mut properties = BTreeMap::from([
                ("connector.name".into(), "mysql".into()),
                ("connection-user".into(), user.into()),
                ("connection-password".into(), pass.into()),
                (
                    "connection-url".into(),
                    format!(
                        "jdbc:mysql://127.0.0.1:{}/?sslMode=DISABLED&allowPublicKeyRetrieval=true&connectionTimeZone={zone}",
                        fixture.port
                    ),
                ),
            ]);
            if comment {
                properties.insert(
                    "query.comment-format".into(),
                    "$QUERY_ID $SOURCE $USER $TRACE_TOKEN".into(),
                );
            }
            RoleCatalogFixture {
                name: name.into(),
                trino_compatible: true,
                extension: None,
                properties,
            }
        };
        let mut no_stats = catalog("no_stats", "UTC", false);
        no_stats
            .properties
            .insert("statistics.enabled".into(), "false".into());
        let cached = |name| {
            let mut c = catalog(name, "UTC", false);
            let (user, _) = MySqlSide::NovaRocks.credentials(false);
            c.properties.insert("connection-user".into(), user.into());
            c.properties
                .insert("metadata.cache-ttl".into(), "10m".into());
            c
        };
        let shared = vec![
            cached("write_one"),
            cached("write_two"),
            no_stats,
            catalog("live", "UTC", true),
            catalog("east", "%2B08:00", false),
        ];
        let mut all = shared.clone();
        all.push(catalog("unplaced", "UTC", true));
        *self.0.lock().unwrap() = Some(fixture);
        PreparedRoleCatalogDirectory::prepare(&root.join("read-fe"), &all)?
            .apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for be in 0..3 {
            PreparedRoleCatalogDirectory::prepare(&root.join(format!("read-be-{be}")), &shared)?
                .apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(be));
        }
        Ok(launch)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let guard = self.0.lock().unwrap();
        let f = guard.as_ref().unwrap();
        ensure!(
            cx.handle().be_count() == 3
                && f.batch.server_version().starts_with(&format!("{LINE}."))
        );
        let client = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("read-http"),
        )?
        .with_session(&[
            ("x-trino-source", "shop"),
            ("x-trino-trace-token", "mysql-test"),
        ]);
        f.signatures(&client)?;
        f.observe(&client)?;
        f.pushdown(&client)?;
        f.dynamic_filters(&client, cx.deadline())?;
        cx.action("Checked actual MySQL aggregate transfers and join placement");
        cx.action("Verified MySQL read identities, types, time zones and data execution counts");
        f.stream(&client, cx.deadline())?;
        f.native_sql(&client, cx.deadline())?;
        cx.action("Checked prepared native reads, command replay, session isolation, lost acknowledgements and independent catalog refresh");
        for mode in [
            Stop::Native,
            Stop::Before,
            Stop::During,
            Stop::Limit,
            Stop::Disconnect,
            Stop::Timeout,
        ] {
            f.stop(&client, cx.deadline(), mode)?;
            cx.action(format!("Verified {mode:?} and isolated the next scan"));
        }
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        if let Some(f) = self.0.lock().unwrap().take() {
            drop(f.runtime);
            f.batch.close()?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Stop {
    Native,
    Before,
    During,
    Limit,
    Disconnect,
    Timeout,
}

struct Fixture {
    input: CaseBinding,
    lose_reply: Arc<AtomicBool>,
    batch: MySqlBatch,
    db: String,
    runtime: tokio::runtime::Runtime,
    port: u16,
    active: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
    cut: tokio::sync::watch::Sender<u64>,
}

impl Fixture {
    fn new(batch: MySqlBatch) -> Result<Self> {
        let db = private_database();
        let input = batch.bind(MySqlSide::NovaRocks, Some(&db))?;
        input.prepare(&format!("CREATE TABLE native_rows (id INT PRIMARY KEY,marker INT); CREATE TABLE amounts (amount DECIMAL(40,8)); INSERT INTO amounts VALUES(12),(12.01);
            CREATE TABLE durations (elapsed TIME NOT NULL); INSERT INTO durations VALUES ('26:00:00');
            CREATE VIEW clock_read AS SELECT CAST(UNIX_TIMESTAMP('2024-03-01 00:00:00') AS SIGNED) AS epoch, CAST(CONNECTION_ID() AS SIGNED) AS cid;
            CREATE TABLE seq (id INT PRIMARY KEY);
            INSERT INTO seq WITH RECURSIVE n AS (SELECT 1 AS i UNION ALL SELECT i+1 FROM n WHERE i<512) SELECT i FROM n;
            CREATE VIEW gate_keys AS SELECT id FROM seq WHERE id = 7 AND GET_LOCK('{db}',120) = 1;
            CREATE VIEW seven AS SELECT id FROM seq WHERE id = 7;
            CREATE TABLE many (id INT PRIMARY KEY);
            INSERT INTO many SELECT (a.id-1)*512+b.id FROM seq a CROSS JOIN seq b;
            CREATE VIEW unfinished_keys AS SELECT IF(id<262144,id,IF(GET_LOCK('{db}',120),id,NULL)) AS id FROM many;
            CREATE TABLE shifts (id INT PRIMARY KEY, started DATETIME(6) NOT NULL);
            INSERT INTO shifts SELECT id, TIMESTAMP'2024-01-01 00:00:00' + INTERVAL id SECOND FROM seq;
            CREATE VIEW gate_shift AS SELECT started FROM shifts WHERE id = 7 AND GET_LOCK('{db}',120) = 1;
            CREATE VIEW chunks AS SELECT id, REPEAT('a',131072) AS body FROM seq;
            CREATE VIEW blocked AS SELECT id, IF(id=1,IF(GET_LOCK('{db}',120), 'end','timeout'),'next') AS body FROM seq;
            CREATE VIEW partial_rows AS SELECT id, IF(id<=16,REPEAT('a',131072),IF(GET_LOCK('{db}',120),REPEAT('b',131072),'timeout')) AS body FROM seq;"))?;
        batch.observe_statements()?;
        let runtime = tokio::runtime::Runtime::new()?;
        let listener = runtime.block_on(tokio::net::TcpListener::bind(("127.0.0.1", 0)))?;
        let port = listener.local_addr()?.port();
        let active = Arc::new(AtomicU64::default());
        let bytes = Arc::new(AtomicU64::default());
        let (cut, watch) = tokio::sync::watch::channel(0);
        let address = batch.host_address();
        let open = active.clone();
        let total = bytes.clone();
        let lose_reply = Arc::<AtomicBool>::default();
        let fault = lose_reply.clone();
        runtime.spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let open = open.clone();
                let total = total.clone();
                let fault = fault.clone();
                let mut watch = watch.clone();
                watch.borrow_and_update();
                open.fetch_add(1, Relaxed);
                tokio::spawn(async move {
                    tokio::select! {
                        _=watch.changed()=>{},
                        _=relay(client,address,total,fault)=>{},
                    }
                    open.fetch_sub(1, Relaxed);
                });
            }
        });
        Ok(Self {
            input,
            lose_reply,
            batch,
            db,
            runtime,
            port,
            active,
            bytes,
            cut,
        })
    }
    fn signatures(&self, client: &TrinoClient) -> Result<()> {
        let capable = client.with_session(&[("x-trino-client-capabilities", "NUMBER")]);
        for (actor, name) in [(client, "varchar"), (&capable, "number")] {
            let (cols, rows) = query(
                actor,
                &format!(
                    "SELECT amount, CAST(amount AS VARCHAR) AS txt FROM live.{}.amounts ORDER BY amount",
                    self.db
                ),
            )?;
            ensure!(cols[0]["typeSignature"] == json!({"rawType":name,"arguments":[]}));
            ensure!(
                cols[1]["typeSignature"]
                    == json!({"rawType":"varchar","arguments":[{"kind":"LONG","value":2147483647}]})
            );
            ensure!(rows == [json!(["12", "12"]), json!(["12.01", "12.01"])]);
        }
        Ok(())
    }
    fn native_sql(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let db = &self.db;
        let raw = format!(
            "SELECT id AS native_id, CAST(@@transaction_read_only AS SIGNED) AS ro FROM {db}.seq WHERE id = 7"
        );
        let sql = format!("SELECT native_id, ro FROM TABLE(live.system.query(query => '{raw}'))");
        let calls = || -> Result<Vec<Vec<String>>> {
            Ok(self
                .batch
                .native_calls()?
                .rows
                .into_iter()
                .filter(|r| r[2].contains("native_id"))
                .collect())
        };
        query(actor, &format!("EXPLAIN {sql}"))?;
        let explain = calls()?;
        ensure!(!explain.is_empty() && explain.iter().all(|r| r[1] == "Prepare"));
        ensure!(query(actor, &sql)?.1 == [json!([7, 1])]);
        let executed = calls()?
            .into_iter()
            .filter(|r| r[1] == "Execute")
            .collect::<Vec<_>>();
        ensure!(executed.len() == 1 && executed[0][2].contains(&format!("FROM ({raw}")));
        for bad in [
            format!("SELECT * FROM TABLE(live.system.query('SHOW COLUMNS FROM {db}.seq'))"),
            format!(
                "SELECT * FROM TABLE(write_one.system.query('INSERT INTO {db}.native_rows VALUES (8,0)'))"
            ),
            format!(
                "CALL write_one.system.execute('INSERT INTO {db}.native_rows VALUES (4,0); INSERT INTO {db}.native_rows VALUES (5,0)')"
            ),
            "CALL write_one.system.execute('SELECT 1')".into(),
            "CALL write_one.system.execute('DELETE FROM shop.orders WHERE order_id = 1')".into(),
            "SELECT * FROM TABLE(live.system.query('SELECT NULL AS unsupported_col'))".into(),
            "SELECT * FROM TABLE(live.system.query('SELECT FROM'))".into(),
        ] {
            let pages = actor.execute(&bad)?;
            ensure!(
                pages.last().context("missing native failure")?.json()?["error"].is_object(),
                "{bad}"
            );
        }
        ensure!(
            !self
                .batch
                .native_calls()?
                .rows
                .iter()
                .any(|r| r[1] == "Execute" && r[2].starts_with("SHOW COLUMNS FROM "))
        );
        let describe = |name: &str| -> Result<usize> {
            Ok(query(actor, &format!("DESCRIBE {name}.{db}.native_rows"))?
                .1
                .len())
        };
        ensure!(describe("write_one")? == 2 && describe("write_two")? == 2);
        query(actor, "CALL write_one.system.execute('SET @marker = 1')")?;
        let insert = format!(
            "CALL write_one.system.execute('INSERT INTO {db}.native_rows VALUES (1,@marker)')"
        );
        let pages = actor.execute(&insert)?;
        let last = pages
            .last()
            .context("missing command response")?
            .assert_success()?;
        ensure!(last["updateCount"].is_null());
        let uri = pages
            .iter()
            .rev()
            .nth(1)
            .context("no GET to replay")?
            .next_uri()?
            .context("missing final URI")?;
        let replay = actor.get(&uri)?.assert_success()?;
        ensure!(replay["id"] == last["id"]);
        let rows = || {
            self.input
                .read(false, "SELECT id,marker FROM native_rows ORDER BY id;")
        };
        ensure!(rows()?.rows == [["1", "NULL"]]);
        let observed = self.batch.native_calls()?.rows;
        let commands = observed
            .iter()
            .filter(|r| {
                r[1] == "Execute"
                    && (r[2] == "SET @marker = 1" || r[2].contains("VALUES (1,@marker)"))
            })
            .collect::<Vec<_>>();
        ensure!(commands.len() == 2 && commands[0][0] != commands[1][0]);
        wait(deadline, || Ok(self.active.load(Relaxed) == 0))?;
        let mut page=self.with_lock(||{
            let mut page=actor.submit(&format!("CALL write_one.system.execute('INSERT INTO {db}.native_rows SELECT 2,GET_LOCK(''{db}'',120)')"))?;
            while page.assert_success()?["stats"]["state"]=="QUEUED" {
                page=actor.get(&page.next_uri()?.context("lost command admission")?)?;
            }
            wait(deadline,||self.batch.writer_waiting())?;
            ensure!(self.active.load(Relaxed)==1);
            self.lose_reply.store(true,Relaxed);
            Ok(page)
        })?;
        while let Some(next) = page.next_uri()? {
            page = actor.get(&next)?
        }
        let lost = page.json()?;
        ensure!(
            lost["error"]["message"].as_str().is_some_and(
                |m| m.contains("OutcomeUnknown") || m.to_ascii_lowercase().contains("unknown")
            ),
            "{lost}"
        );
        ensure!(rows()?.rows == [["1", "NULL"], ["2", "1"]]);
        ensure!(
            self.batch
                .native_calls()?
                .rows
                .iter()
                .filter(|r| r[1] == "Execute" && r[2].contains("native_rows SELECT 2"))
                .count()
                == 1
        );
        query(
            actor,
            &format!(
                "CALL write_one.system.execute('ALTER TABLE {db}.native_rows ADD COLUMN source_tag VARCHAR(20)')"
            ),
        )?;
        ensure!(describe("write_one")? == 2 && describe("write_two")? == 2);
        query(actor, "CALL write_one.system.flush_metadata_cache()")?;
        ensure!(describe("write_one")? == 3 && describe("write_two")? == 2);
        Ok(())
    }
    fn data(&self, table: &str) -> Result<Vec<Vec<String>>> {
        let name = format!("FROM `{}`.`{table}`", self.db);
        Ok(self
            .batch
            .executed_reads()?
            .rows
            .into_iter()
            .filter(|r| r[1].contains(&name))
            .collect())
    }
    fn observe(&self, actor: &TrinoClient) -> Result<()> {
        let db = &self.db;
        let sql = format!("SELECT count(*) FROM live.{db}.durations");
        query(actor, &format!("EXPLAIN {sql}"))?;
        ensure!(self.data("durations")?.is_empty());
        let pages = actor.execute(&sql)?;
        let id = pages[0].json()?["id"]
            .as_str()
            .context("query id")?
            .to_owned();
        let mut rows = vec![];
        for page in pages {
            let doc = page.assert_success()?;
            if let Some(data) = doc["data"].as_array() {
                rows.extend(data.iter().cloned())
            }
        }
        ensure!(rows == [json!([1])]);
        let log = self.data("durations")?;
        ensure!(
            log.len() == 1
                && log[0][1].contains("COUNT(*)")
                && !log[0][1].contains("elapsed")
                && log[0][1].ends_with(&format!("/*{id} shop reader mysql-test*/")),
            "{log:?}"
        );
        let mut connections = std::collections::BTreeSet::new();
        for (catalog, epoch) in [
            ("east", 1709222400),
            ("live", 1709251200),
            ("east", 1709222400),
        ] {
            let (_, rows) = query(
                actor,
                &format!("SELECT epoch,cid FROM {catalog}.{db}.clock_read"),
            )?;
            ensure!(rows.len() == 1 && rows[0][0] == epoch);
            let log = self.data("clock_read")?;
            let last = log.last().context("missing clock statement")?;
            ensure!(rows[0][1].to_string().trim_matches('"') == last[0]);
            ensure!(connections.insert(last[0].clone()));
            ensure!(last[1].contains("/*") == (catalog == "live"));
        }
        query(actor, &format!("DESCRIBE unplaced.{db}.durations"))?;
        let failed = actor.execute(&format!("SELECT count(*) FROM unplaced.{db}.durations"))?;
        let terminal = failed.last().context("missing terminal page")?.json()?;
        ensure!(terminal["error"].is_object() && self.data("durations")?.len() == 1);
        Ok(())
    }
    fn pushdown(&self, actor: &TrinoClient) -> Result<()> {
        let db = &self.db;
        let table = format!("live.{db}.seq");
        let estimates = || -> Result<usize> {
            Ok(self
                .batch
                .executed_reads()?
                .rows
                .iter()
                .filter(|r| r[1].contains("information_schema.COLUMN_STATISTICS"))
                .count())
        };
        let initial = estimates()?;
        for source in [
            format!("no_stats.{db}.seq"),
            format!("live.{db}.clock_read"),
        ] {
            let (_, rows) = query(actor, &format!("SHOW STATS FOR {source}"))?;
            ensure!(!rows.is_empty() && rows.iter().all(|r| r[4].is_null()));
        }
        ensure!(estimates()? == initial);
        let (_, rows) = query(actor, &format!("SHOW STATS FOR {table}"))?;
        ensure!(rows.iter().any(|r| r[0].is_null() && r[4].is_number()));
        ensure!(estimates()? == initial + 1);
        let off = "WITH SESSION allow_pushdown_into_connectors = false ";
        for (prefix, pushed, sent) in [("", true, "1"), (off, false, "512"), ("", true, "1")] {
            let before = self.data("seq")?.len();
            let sql = format!("{prefix}SELECT count(*) FROM {table}");
            let (_, plan) = query(actor, &format!("EXPLAIN {sql}"))?;
            let plan = format!("{plan:?}").to_ascii_lowercase();
            ensure!(plan.contains("connector-operations") == pushed, "{plan}");
            let (_, rows) = query(actor, &sql)?;
            ensure!(rows == [json!([512])]);
            let log = self.data("seq")?;
            ensure!(
                log.len() == before + 1 && log[before][1].contains("COUNT(*)") == pushed,
                "{log:?}"
            );
            let observed = self.batch.completed_reads()?.rows;
            ensure!(
                observed.iter().any(|r| r[0] == log[before][0]
                    && r[1] == sent
                    && r[2].contains(&format!("FROM `{db}`.`seq`"))),
                "Missing {sent} transferred rows on the data connection"
            );
        }
        let eager = "WITH SESSION join_reordering_strategy='NONE',join_distribution_type='PARTITIONED',enable_dynamic_filtering=false,live.join_pushdown_strategy='EAGER' ";
        for (prefix, right, join) in [
            (eager, "live", true),
            (
                "WITH SESSION live.join_pushdown_enabled=false ",
                "live",
                false,
            ),
            (eager, "east", false),
            (off, "east", false),
        ] {
            let before = self.data("seq")?.len();
            let sql = format!(
                "{prefix}SELECT count(*) FROM {table} l JOIN {right}.{db}.seq r ON l.id=r.id"
            );
            ensure!(query(actor, &sql)?.1 == [json!([512])]);
            let log = self.data("seq")?;
            let reads = &log[before..];
            ensure!(reads.len() == if join { 1 } else { 2 });
            ensure!(
                reads.iter().any(|r| r[1].contains(" JOIN ")) == join,
                "{reads:?}"
            );
            if prefix == off {
                ensure!(reads.iter().all(|r| !r[1].contains(" WHERE ")));
            }
        }
        let before = self.data("seq")?.len();
        let previous = estimates()?;
        let sql = format!(
            "WITH SESSION join_reordering_strategy='NONE',join_distribution_type='PARTITIONED',enable_dynamic_filtering=false,live.join_pushdown_strategy='AUTOMATIC' SELECT count(*) FROM {table} l JOIN {table} r ON l.id=r.id"
        );
        ensure!(query(actor, &sql)?.1 == [json!([512])]);
        ensure!(estimates()? > previous);
        let reads = self.data("seq")?;
        ensure!(
            reads.len() == before + 1 && reads[before][1].contains(" JOIN "),
            "{reads:?}"
        );
        Ok(())
    }
    fn dynamic_filters(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let db = &self.db;
        let sql = |options: &str| {
            format!(
                "WITH SESSION join_distribution_type='BROADCAST', join_reordering_strategy='NONE', enable_dynamic_filtering=true, {options} SELECT l.id FROM live.{db}.seq l JOIN east.{db}.gate_keys r ON l.id=r.id"
            )
        };
        for (options, filtered) in [
            ("allow_pushdown_into_connectors=false", false),
            ("live.dynamic_filtering_wait_timeout='20s'", true),
        ] {
            let before = self.data("seq")?.len();
            ensure!(query(actor, &sql(options))?.1 == [json!([7])]);
            self.verify_probe(before, filtered)?;
        }
        let before = self.data("seq")?.len();
        let delayed = sql("live.dynamic_filtering_wait_timeout='0s'");
        self.probe_before_build_ends(actor, deadline, "seq", &delayed)?;
        self.verify_probe(before, false)?;
        self.unfinished_builds(actor, deadline)
    }
    /// The probe has to reach MySQL while the lock still keeps a build open.
    /// Returns the remote statement of the probe.
    fn probe_before_build_ends(
        &self,
        actor: &TrinoClient,
        deadline: Instant,
        table: &str,
        sql: &str,
    ) -> Result<String> {
        let before = self.data(table)?.len();
        std::thread::scope(|scope| -> Result<()> {
            let read = self.with_lock(|| {
                let handle = scope.spawn(|| query(actor, sql));
                wait(deadline, || Ok(self.data(table)?.len() > before))?;
                Ok(handle)
            })?;
            let (_, rows) = read
                .join()
                .map_err(|_| anyhow::anyhow!("Delayed join panicked"))??;
            ensure!(rows == [json!([7])], "{rows:?}");
            Ok(())
        })?;
        let log = self.data(table)?;
        ensure!(log.len() == before + 1, "{log:?}");
        Ok(log[before][1].clone())
    }
    /// The wait limit exceeds the scenario, so only the filters can end a wait.
    fn unfinished_builds(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let db = &self.db;
        let small = format!("JOIN east.{db}.seven a ON l.id=a.id");
        let gate = format!("JOIN east.{db}.gate_shift b ON l.started=b.started");
        for (table, joins, bindings, filtered) in [
            // One driver sees more keys than a range filter accepts and gives
            // up. The rest of its input stays behind the lock.
            (
                "seq",
                format!("{small} JOIN east.{db}.unfinished_keys b ON l.id=b.id"),
                2,
                true,
            ),
            // MySQL cannot take a DATETIME filter, so the scan ignores it.
            ("shifts", format!("{small} {gate}"), 2, true),
            ("shifts", gate.clone(), 1, false),
        ] {
            let options = "join_distribution_type='BROADCAST', join_reordering_strategy='NONE', enable_dynamic_filtering=true, task_concurrency=1, live.dynamic_filtering_wait_timeout='1h'";
            let select = format!("SELECT l.id FROM live.{db}.{table} l {joins}");
            let (_, plan) = query(
                actor,
                &format!(
                    "EXPLAIN WITH SESSION novarocks_explain_detail='VERBOSE', {options} {select}"
                ),
            )?;
            let plan = serde_json::to_string(&plan)?;
            ensure!(
                plan.matches("consumer binding").count() == bindings,
                "{plan}"
            );
            let sent = self.probe_before_build_ends(
                actor,
                deadline,
                table,
                &format!("WITH SESSION {options} {select}"),
            )?;
            ensure!(sent.contains(" WHERE ") == filtered, "{sent}");
        }
        Ok(())
    }
    fn verify_probe(&self, before: usize, filtered: bool) -> Result<()> {
        let log = self.data("seq")?;
        ensure!(
            log.len() == before + 1 && log[before][1].contains(" WHERE ") == filtered,
            "{log:?}"
        );
        let sent = if filtered { "1" } else { "512" };
        let observed = self.batch.completed_reads()?.rows;
        ensure!(
            observed.iter().any(|r| r[0] == log[before][0]
                && r[1] == sent
                && r[2].contains(&format!("FROM `{}`.`seq`", self.db))),
            "Wrong transfer for dynamic filter {filtered}"
        );
        Ok(())
    }
    fn stream(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        wait(deadline, || Ok(self.active.load(Relaxed) == 0))?;
        let baseline = self.bytes.load(Relaxed);
        let mut page = actor.submit(&format!("SELECT id,body FROM live.{}.chunks", self.db))?;
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let doc = page.assert_success()?;
            if let Some(rows) = doc["data"].as_array() {
                for row in rows {
                    let id = row[0].as_u64().context("missing id")?;
                    ensure!((1..=512).contains(&id) && seen.insert(id));
                    ensure!(row[1].as_str().is_some_and(|s| s.len() == 131072));
                }
            }
            let Some(next) = page.next_uri()? else { break };
            if !seen.is_empty() && seen.len() == doc["data"].as_array().map_or(0, Vec::len) {
                // Hold the continuation until the relay stops advancing with
                // an unfinished result. Resume below and verify every row.
                let mut previous = None;
                wait(deadline, || {
                    let current = self.bytes.load(Relaxed);
                    ensure!(current - baseline < 512 * 131072, "read the entire result");
                    ensure!(self.active.load(Relaxed) > 0);
                    Ok(previous.replace(current) == Some(current))
                })?;
            }
            page = actor.get(&next)?;
        }
        ensure!(seen.len() == 512 && self.data("chunks")?.len() == 1);
        Ok(())
    }
    fn with_lock<T>(&self, body: impl FnOnce() -> Result<T>) -> Result<T> {
        use mysql_async::{Conn, OptsBuilder, prelude::Queryable};
        let (user, password) = MySqlSide::NovaRocks.credentials(false);
        let opts = OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(self.batch.host_address().port())
            .user(Some(user))
            .pass(Some(password))
            .prefer_socket(false);
        let mut holder = self.runtime.block_on(async {
            let mut holder = Conn::new(opts).await?;
            let got: Option<i32> = holder
                .exec_first("SELECT GET_LOCK(?,0)", (&self.db,))
                .await?;
            ensure!(got == Some(1));
            Ok::<_, anyhow::Error>(holder)
        })?;
        let result = body();
        self.runtime.block_on(async {
            let released: Option<i32> = holder
                .exec_first("SELECT RELEASE_LOCK(?)", (&self.db,))
                .await?;
            ensure!(released == Some(1));
            holder.disconnect().await?;
            Ok::<_, anyhow::Error>(())
        })?;
        result
    }
    fn stop(&self, actor: &TrinoClient, deadline: Instant, mode: Stop) -> Result<()> {
        self.with_lock(|| self.while_locked(actor, deadline, mode))?;
        wait(deadline, || Ok(self.batch.reader_states()?.rows.is_empty()))?;
        ensure!(
            query(
                actor,
                &format!("SELECT count(*) FROM live.{}.durations", self.db)
            )?
            .1 == [json!([1])]
        );
        Ok(())
    }
    fn while_locked(&self, actor: &TrinoClient, deadline: Instant, mode: Stop) -> Result<()> {
        let timed = actor.with_session(&[("x-trino-session", "query_max_run_time=5s")]);
        let actor = if mode == Stop::Timeout { &timed } else { actor };
        let table = if matches!(mode, Stop::During | Stop::Limit) {
            "partial_rows"
        } else {
            "blocked"
        };
        let tail = if mode == Stop::Limit { " LIMIT 1" } else { "" };
        wait(deadline, || Ok(self.active.load(Relaxed) == 0))?;
        let start = self.bytes.load(Relaxed);
        let executions = self.data(table)?.len();
        let prefix = if mode == Stop::Limit {
            "WITH SESSION allow_pushdown_into_connectors = false "
        } else {
            ""
        };
        let sql = if mode == Stop::Native {
            format!(
                "SELECT body FROM TABLE(live.system.query('SELECT body FROM `{}`.`{table}`'))",
                self.db
            )
        } else {
            format!("{prefix}SELECT body FROM live.{}.{table}{tail}", self.db)
        };
        let mut page = actor.submit(&sql)?;
        // Starting GET is required for some client result producers to advance.
        while page.assert_success()?["stats"]["state"] == "QUEUED" {
            page = actor.get(&page.next_uri()?.context("query ended before admission")?)?;
        }
        wait(deadline, || {
            Ok(self
                .batch
                .reader_states()?
                .rows
                .iter()
                .any(|r| r[1].eq_ignore_ascii_case("User lock")))
        })?;
        if mode == Stop::Disconnect {
            self.cut.send_modify(|v| *v += 1);
        }
        match mode {
            Stop::Native | Stop::Before | Stop::During => {
                if mode == Stop::During {
                    while page.assert_success()?["data"]
                        .as_array()
                        .is_none_or(Vec::is_empty)
                    {
                        page = actor.get(&page.next_uri()?.context("missing first batch")?)?;
                    }
                }
                let cancel = actor.delete(
                    &page
                        .next_uri()?
                        .context("no continuation for cancellation")?,
                )?;
                ensure!(cancel.status == 204, "cancel returned {}", cancel.status);
            }
            Stop::Limit | Stop::Timeout | Stop::Disconnect => {
                let mut count = 0;
                loop {
                    let doc = page.json()?;
                    count += doc["data"].as_array().map_or(0, Vec::len);
                    let Some(next) = page.next_uri()? else {
                        if mode == Stop::Limit {
                            page.assert_success()?;
                            ensure!(count == 1);
                        } else {
                            ensure!(doc["error"].is_object() && count == 0);
                            if mode == Stop::Timeout {
                                ensure!(
                                    doc["error"]["errorName"] == "EXCEEDED_TIME_LIMIT",
                                    "{}",
                                    doc["error"]
                                );
                            }
                        }
                        break;
                    };
                    page = actor.get(&next)?;
                }
            }
        }
        wait(deadline, || Ok(self.active.load(Relaxed) == 0))?;
        ensure!(self.data(table)?.len() == executions + 1);
        ensure!(
            self.bytes.load(Relaxed) - start < 512 * 131072,
            "drained blocked stream"
        );
        Ok(())
    }
}

fn wait(deadline: Instant, mut ready: impl FnMut() -> Result<bool>) -> Result<()> {
    while !ready()? {
        ensure!(Instant::now() < deadline, "MySQL observation deadline");
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

// Observe the client's FIN independently of a server still waiting on a lock.
async fn relay(
    mut client: tokio::net::TcpStream,
    address: std::net::SocketAddr,
    total: Arc<AtomicU64>,
    lose_reply: Arc<AtomicBool>,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut remote = tokio::net::TcpStream::connect(address).await?;
    let (mut down_read, mut down_write) = client.split();
    let (mut up_read, mut up_write) = remote.split();
    let upload = tokio::io::copy(&mut down_read, &mut up_write);
    tokio::pin!(upload);
    let mut buf = [0; 16384];
    loop {
        tokio::select! {
            _=&mut upload=>return Ok(()),
            read=up_read.read(&mut buf)=>{
                let n=read?;
                if n==0 {return Ok(())}
                if lose_reply.swap(false,Relaxed){return Ok(())}
                total.fetch_add(n as u64,Relaxed);
                down_write.write_all(&buf[..n]).await?;
            }
        }
    }
}
