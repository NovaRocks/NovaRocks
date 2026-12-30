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

//! The client outcome, observed commands and fresh native reads are separate
//! evidence. A failed request may have changed the destination.
use super::*;
use crate::scenarios::{
    query_lifecycle::{await_backend_exit, resource_snapshot},
    show_metadata_type_signatures::query,
};

fn configured(actor: &TrinoClient, settings: &str) -> TrinoClient {
    actor.with_session(&[("x-trino-session", settings)])
}

fn partial(pages: &[RawResponse]) -> Result<Value> {
    let error = failure(pages)?;
    ensure!(
        error["message"]
            .as_str()
            .is_some_and(|m| m.to_ascii_lowercase().contains("do not retry")),
        "missing warning after a possible external change: {error}"
    );
    Ok(error)
}

fn reported(error: &Value, field: &str) -> Result<u64> {
    let text = error["message"].as_str().context("missing error message")?;
    let (_, rest) = text
        .split_once(field)
        .with_context(|| format!("missing {field} in {text}"))?;
    Ok(rest
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .context("missing write count")?
        .parse()?)
}

fn writer_opens(cx: &mut ScenarioContext) -> Result<Vec<f64>> {
    let handle = cx.handle();
    (0..handle.be_count())
        .map(|index| {
            handle.backend_connector_write_metric(
                index,
                "novarocks_connector_write_writer_opens_total",
                "outcome",
                "opened",
            )
        })
        .collect()
}

impl Case {
    fn shops(&self) -> Result<String> {
        self.native.prepare(
            "CREATE TABLE shops (shop_id INT DEFAULT 2, customer_id INT, paid_count INT, note INT NULL DEFAULT 7, PRIMARY KEY (customer_id,shop_id)) ENGINE=InnoDB;
             INSERT INTO shops (shop_id,customer_id,paid_count) VALUES (1,17,3),(2,17,5);",
        )?;
        Ok(format!("writer.{}.shops", self.db))
    }

    fn customers(&self) -> Result<Vec<Vec<String>>> {
        self.rows(
            "SELECT shop_id,customer_id,paid_count,note FROM shops ORDER BY shop_id,customer_id;",
        )
    }

    fn unchanged(&self) -> Result<()> {
        ensure!(self.customers()? == [["1", "17", "3", "7"], ["2", "17", "5", "7"]]);
        ensure!(self.tables()? == ["shops"]);
        Ok(())
    }
}

fn mixed(table: &str) -> String {
    format!(
        "MERGE INTO {table} t USING (VALUES (1,17,4),(1,23,2)) AS s(shop,customer,n)
         ON t.shop_id=s.shop AND t.customer_id=s.customer
         WHEN MATCHED THEN UPDATE SET paid_count=s.n
         WHEN NOT MATCHED THEN INSERT (shop_id,customer_id,paid_count) VALUES (s.shop,s.customer,s.n)"
    )
}

impl Fixture {
    pub(super) fn row_changes(
        &self,
        cx: &mut ScenarioContext,
        writer: &TrinoClient,
        reader: &TrinoClient,
        filtered: &TrinoClient,
        masked: &TrinoClient,
    ) -> Result<()> {
        let settings = self
            .case()?
            .rows("SELECT @@GLOBAL.gtid_mode,@@SESSION.sql_mode;")?;
        ensure!(
            settings[0][0] == self.mode.name() && settings[0][1].contains("STRICT_TRANS_TABLES")
        );
        cx.action(format!(
            "MySQL {} observed GTID and SQL mode {settings:?}",
            self.batch.server_version()
        ));
        self.remote_changes(writer, reader, cx.deadline())?;
        self.protected_changes(writer, filtered, masked)?;
        self.key_mapping(writer)?;
        cx.action(
            "Verified one-command changes, policy checks, raw primary keys and update counts",
        );
        self.switches(writer, cx)?;
        self.insert_matrix(writer, cx)?;
        self.rename_window(writer, cx.deadline())?;
        self.mixed_failure(writer, cx.deadline())?;
        cx.action("Observed private creation, rename competition and failed import after a committed update");
        self.batch_failure(writer, cx)?;
        self.lost_commit(writer, cx.deadline())?;
        self.interrupted_batch(writer, cx, false)?;
        self.interrupted_batch(writer, cx, true)?;
        Ok(())
    }

    // Even an executed command whose OK was lost must appear in this list.
    fn rejected(&self, actor: &TrinoClient, sql: &str) -> Result<Value> {
        let mark = self.relay.dispatch_mark();
        let error = failure(&actor.execute(sql)?)?;
        let sent = self.relay.dispatched(mark);
        ensure!(
            sent.is_empty(),
            "rejected operation dispatched {sent:?}: {error}"
        );
        Ok(error)
    }

    fn remote_changes(
        &self,
        actor: &TrinoClient,
        reader: &TrinoClient,
        deadline: Instant,
    ) -> Result<()> {
        let c = self.case()?;
        c.native.prepare(
            "CREATE TABLE corrections (shop_id INT, customer_id INT, paid_count INT) ENGINE=InnoDB;
             INSERT INTO corrections VALUES (1,17,3),(2,17,5);",
        )?;
        let t = format!("writer.{}.corrections", c.db);
        for (shop, value, expected) in [(1, 3, 1), (1, 4, 1), (7, 99, 0)] {
            let mark = self.relay.dispatch_mark();
            success(
                &actor.execute(&format!(
                    "UPDATE {t} SET paid_count={value} WHERE shop_id={shop} AND customer_id=17"
                ))?,
                expected,
            )?;
            ensure!(self.relay.dispatched(mark) == [Step::Update]);
        }
        ensure!(
            c.rows("SELECT shop_id,paid_count FROM corrections ORDER BY shop_id;")?
                == [["1", "4"], ["2", "5"]]
        );
        let mark = self.relay.dispatch_mark();
        success(
            &actor.execute(&format!("DELETE FROM {t} WHERE shop_id=1"))?,
            1,
        )?;
        ensure!(self.relay.dispatched(mark) == [Step::Delete]);
        let truncate = format!("TRUNCATE TABLE {t}");
        self.rejected(reader, &truncate)?;
        ensure!(c.rows("SELECT shop_id,paid_count FROM corrections;")? == [["2", "5"]]);
        let mark = self.relay.dispatch_mark();
        let doc = actor
            .execute(&truncate)?
            .last()
            .context("missing TRUNCATE response")?
            .assert_success()?;
        ensure!(
            doc["updateType"].is_string() && doc["updateCount"].is_null(),
            "{doc}"
        );
        ensure!(self.relay.dispatched(mark) == [Step::Truncate]);
        ensure!(c.rows("SELECT count(*) FROM corrections;")? == [["0"]]);

        for engine in ["InnoDB", "MyISAM"] {
            let c = self.case()?;
            c.native.prepare(&format!("CREATE TABLE ids (id INT PRIMARY KEY) ENGINE={engine}; INSERT INTO ids VALUES (1),(2);"))?;
            let mark = self.relay.dispatch_mark();
            let pages = actor.execute(&format!("UPDATE writer.{}.ids SET id=17", c.db))?;
            let retained = if engine == "MyISAM" {
                partial(&pages)?;
                "1"
            } else {
                failure(&pages)?;
                "0"
            };
            ensure!(self.relay.dispatched(mark) == [Step::Update]);
            ensure!(c.rows("SELECT COUNT(*),SUM(id=17) FROM ids;")? == [["2", retained]]);
        }

        let c = self.case()?;
        let t = c.shops()?;
        let mark = self.relay.dispatch_mark();
        let loss = self.relay.pause(Step::Update, At::LoseOk);
        partial(&actor.execute(&format!("UPDATE {t} SET paid_count=4 WHERE shop_id=1"))?)?;
        ensure!(loss.wait(deadline)? == "shops");
        ensure!(self.relay.dispatched(mark) == [Step::Update]);
        ensure!(c.customers()? == [["1", "17", "4", "7"], ["2", "17", "5", "7"]]);
        Ok(())
    }

    fn protected_changes(
        &self,
        writer: &TrinoClient,
        filtered: &TrinoClient,
        masked: &TrinoClient,
    ) -> Result<()> {
        let c = self.case()?;
        let table = c.shops()?;
        self.rejected(writer, &mixed(&table))?;
        let delete = format!("DELETE FROM {table}");
        self.rejected(filtered, &delete)?;
        let settings = "writer.non_transactional_merge=true,writer.non_transactional_insert=true";
        let filtered = configured(filtered, settings);
        let masked = configured(masked, settings);
        for actor in [&filtered, &masked] {
            self.rejected(actor, &format!("UPDATE {table} SET paid_count=0"))?;
            self.rejected(actor, &mixed(&table))?;
        }
        self.rejected(&masked, &delete)?;
        self.rejected(
            &masked,
            &format!("INSERT INTO {table} (shop_id,customer_id) VALUES (1,23)"),
        )?;
        self.rejected(
            &filtered,
            &format!("INSERT INTO {table} (customer_id) VALUES (23)"),
        )?;
        c.unchanged()?;
        success(&filtered.execute(&delete)?, 1)?;
        ensure!(c.customers()? == [["2", "17", "5", "7"]]);
        Ok(())
    }

    fn key_mapping(&self, actor: &TrinoClient) -> Result<()> {
        let c = self.case()?;
        c.native.prepare(
            "CREATE TABLE amounts (amount DECIMAL(40,8) PRIMARY KEY, code INT NOT NULL, paid_count INT);
             INSERT INTO amounts VALUES (12.00,7,3),(12.01,9,5);"
        )?;
        let rounded = configured(
            actor,
            "writer.non_transactional_merge=true,writer.decimal_mapping=ALLOW_OVERFLOW,writer.decimal_default_scale=0,writer.decimal_rounding_mode=HALF_UP",
        );
        let table = format!("writer.{}.amounts", c.db);
        let (_, data) = query(
            &rounded,
            &format!("SELECT count(*) FROM {table} WHERE amount=12"),
        )?;
        ensure!(
            data == [json!([2])],
            "visible keys did not collapse: {data:?}"
        );
        success(&rounded.execute(&format!(
            "MERGE INTO {table} t USING (VALUES (9,8)) AS s(code,n) ON t.code=s.code WHEN MATCHED THEN UPDATE SET paid_count=s.n"
        ))?, 1)?;
        ensure!(
            c.rows("SELECT amount,code,paid_count FROM amounts ORDER BY amount;")?
                == [["12.00000000", "7", "3"], ["12.01000000", "9", "8"]]
        );

        let c = self.case()?;
        c.native.prepare("CREATE TABLE lossy (k DOUBLE PRIMARY KEY, payload INT); INSERT INTO lossy VALUES (12,3),(12.01,5);")?;
        let error = self.rejected(&rounded, &format!(
            "MERGE INTO writer.{}.lossy t USING (VALUES (5,8)) AS s(n,v) ON t.payload=s.n WHEN MATCHED THEN UPDATE SET payload=s.v", c.db
        ))?;
        ensure!(
            error["message"]
                .as_str()
                .is_some_and(|m| m.contains("lossless primary key")),
            "{error}"
        );
        ensure!(
            c.rows("SELECT k,payload FROM lossy ORDER BY k;")? == [["12", "3"], ["12.01", "5"]]
        );

        let c = self.case()?;
        c.native.prepare("CREATE TABLE original (id INT PRIMARY KEY, v SMALLINT); INSERT INTO original VALUES (17,42);")?;
        let t = format!("forced_text.{}.original", c.db);
        let text = configured(
            actor,
            "forced_text.non_transactional_merge=true,forced_text.non_transactional_insert=true",
        );
        for sql in [
            format!("UPDATE {t} SET v='999' WHERE id=17"),
            format!(
                "MERGE INTO {t} t USING (VALUES (17,'999')) AS s(id,v) ON t.id=s.id WHEN MATCHED THEN UPDATE SET v=s.v"
            ),
        ] {
            let error = failure(&text.execute(&sql)?)?;
            ensure!(
                error["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("mapped to VARCHAR")),
                "{error}"
            );
            ensure!(c.rows("SELECT id,v FROM original;")? == [["17", "42"]]);
        }
        Ok(())
    }

    fn switches(&self, actor: &TrinoClient, cx: &mut ScenarioContext) -> Result<()> {
        for (insert, merge) in [(false, false), (true, false), (false, true), (true, true)] {
            let c = self.case()?;
            let t = c.shops()?;
            let settings = format!(
                "writer.non_transactional_insert={insert},writer.non_transactional_merge={merge}"
            );
            let client = configured(actor, &settings);
            let sql = mixed(&t);
            if !merge {
                self.rejected(&client, &sql)?;
                c.unchanged()?;
                continue;
            }
            let mark = self.relay.mark();
            let pages = if insert {
                client.execute(&sql)?
            } else {
                self.during(
                    &client,
                    &sql,
                    Step::Write,
                    At::BeforePrepare,
                    cx.deadline(),
                    |stage| {
                        let ddl = c.rows(&format!("SHOW CREATE TABLE `{stage}`;"))?;
                        cx.action(format!("Observed MERGE staging definition {}", ddl[0][1]));
                        Ok(())
                    },
                )?
            };
            success(&pages, 2)?;
            let events = self.relay.events(mark);
            ensure!(
                count(&events, Step::Update) == 1
                    && count(&events, Step::Insert) == usize::from(insert)
                    && count(&events, Step::Import) == usize::from(!insert)
                    && count(&events, Step::Write) == usize::from(!insert),
                "{settings}: {events:?}"
            );
            ensure!(
                c.customers()?
                    == [
                        ["1", "17", "4", "7"],
                        ["1", "23", "2", "NULL"],
                        ["2", "17", "5", "7"]
                    ]
            );
            ensure!(c.tables()? == ["shops"]);
        }

        let c = self.case()?;
        let t = c.shops()?.replace("writer.", "direct.");
        let staged = configured(actor, "direct.non_transactional_insert=false");
        let mark = self.relay.mark();
        success(&staged.execute(&mixed(&t))?, 2)?;
        ensure!(count(&self.relay.events(mark), Step::Import) == 1);
        let disable = configured(actor, "direct.non_transactional_merge=false");
        self.rejected(&disable, &mixed(&t))?;
        ensure!(
            c.customers()?
                == [
                    ["1", "17", "4", "7"],
                    ["1", "23", "2", "NULL"],
                    ["2", "17", "5", "7"]
                ]
        );
        Ok(())
    }

    // The fixture measures the actual server's behavior for the chosen GTID
    // mode. Ordinary INSERT omits the defaulted column. MERGE binds the entire
    // planned row and sends a NULL if no local default expression is known.
    fn insert_matrix(&self, actor: &TrinoClient, cx: &mut ScenarioContext) -> Result<()> {
        for (column, auto) in [
            ("INT NULL DEFAULT 7", false),
            ("INT NOT NULL", false),
            ("INT NOT NULL AUTO_INCREMENT", true),
        ] {
            for (merge, direct) in [(false, true), (true, false), (true, true)] {
                for explicit in [false, true] {
                    let c = self.case()?;
                    let primary = if auto { "note" } else { "payload" };
                    let copy = if direct || self.mode == GtidMode::On {
                        "LIKE dest"
                    } else {
                        "AS SELECT * FROM dest WHERE 0=1"
                    };
                    c.native.prepare(&format!(
                        "CREATE TABLE dest (payload INT, note {column}, PRIMARY KEY ({primary})) ENGINE=InnoDB;
                         CREATE TABLE trial {copy};"
                    ))?;
                    let ddl = c.rows("SHOW CREATE TABLE trial;")?;
                    let (columns, values) = if explicit {
                        ("payload,note", "42,NULL")
                    } else {
                        ("payload", "42")
                    };
                    let control = if merge {
                        "INSERT INTO trial (payload,note) VALUES (42,NULL);".to_owned()
                    } else {
                        format!("INSERT INTO trial ({columns}) VALUES ({values});")
                    };
                    let expected_failure = match c.native.prepare(&control) {
                        Ok(()) => None,
                        Err(error) => {
                            let text = format!("{error:#}");
                            Some(
                                [1048_u16, 1364]
                                    .into_iter()
                                    .find(|code| text.contains(&format!("ERROR {code}")))
                                    .context("unexpected native control failure")?,
                            )
                        }
                    };
                    let client = configured(
                        actor,
                        &format!(
                            "writer.non_transactional_merge=true,writer.non_transactional_insert={direct}"
                        ),
                    );
                    let t = format!("writer.{}.dest", c.db);
                    let sql = if merge {
                        format!(
                            "MERGE INTO {t} t USING (VALUES 42) AS s(n) ON t.payload=s.n WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})"
                        )
                    } else {
                        format!("INSERT INTO {t} ({columns}) VALUES ({values})")
                    };
                    let mark = self.relay.mark();
                    let pages = client.execute(&sql)?;
                    let events = self.relay.events(mark);
                    cx.action(format!(
                        "MERGE={merge}, direct={direct}, explicit NULL={explicit}, control {}, server error={expected_failure:?}, actions={events:?}",
                        ddl[0][1]
                    ));
                    let observed = c.rows("SELECT payload,note FROM dest;")?;
                    if let Some(code) = expected_failure {
                        let error = failure(&pages)?;
                        let rejected = events.iter().any(|e| e.error == Some(code));
                        // MERGE may enforce a non-nullable field before opening
                        // its writer. Do not credit a metadata or transport error.
                        let null_check = merge
                            && error["message"]
                                .as_str()
                                .is_some_and(|m| m.to_ascii_lowercase().contains("null"))
                            && count(&events, Step::Write) == 0
                            && count(&events, Step::Insert) == 0;
                        ensure!(rejected || null_check, "{error} {events:?}");
                        ensure!(observed.is_empty() && count(&events, Step::Import) == 0);
                    } else {
                        success(&pages, 1)?;
                        let expected = if auto {
                            "1"
                        } else if explicit || merge {
                            "NULL"
                        } else {
                            "7"
                        };
                        ensure!(observed == [["42", expected]], "{observed:?}");
                        ensure!(count(&events, Step::Import) == usize::from(!direct));
                        ensure!(count(&events, Step::Insert) == usize::from(direct));
                    }
                    ensure!(c.tables()? == ["dest", "trial"]);
                }
            }
        }
        Ok(())
    }

    fn rename_window(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        for compete in [false, true] {
            let c = self.case()?;
            let mark = self.relay.mark();
            let pages = self.during(actor, &c.ctas("direct"), Step::Rename, At::BeforePrepare, deadline, |stage| {
                ensure!(stage != "report" && c.tables()? == [stage]);
                ensure!(c.rows(&format!("SELECT customer_id,paid_count FROM `{stage}`;"))? == [["17","3"]]);
                if compete {
                    c.native.prepare("CREATE TABLE report (external_id INT); INSERT INTO report VALUES (99);")?;
                }
                Ok(())
            })?;
            let events = self.relay.events(mark);
            ensure!(
                count(&events, Step::Rename) == 1 && count(&events, Step::Drop) == 0,
                "{events:?}"
            );
            if compete {
                failure(&pages)?;
                ensure!(
                    events
                        .iter()
                        .any(|e| e.step == Step::Rename && e.error == Some(1050)),
                    "{events:?}"
                );
                ensure!(c.rows("SELECT external_id FROM report;")? == [["99"]]);
            } else {
                success(&pages, 1)?;
                ensure!(c.rows("SELECT customer_id,paid_count FROM report;")? == [["17", "3"]]);
            }
            ensure!(c.tables()? == ["report"]);
        }

        let c = self.case()?;
        let gate = self.relay.pause(Step::Write, At::BeforePrepare);
        let mark = self.relay.mark();
        let page = admitted(actor, &c.ctas("direct"))?;
        let stage = gate.wait(deadline)?;
        ensure!(c.tables()? == [stage]);
        cancel(actor, &page)?;
        drop(gate);
        loop {
            let events = self.relay.events(mark);
            ensure!(
                count(&events, Step::Rename) == 0 && count(&events, Step::Drop) == 0,
                "{events:?}"
            );
            if count(&events, Step::DropStage) == 1 {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "private table was not retired: {events:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        ensure!(c.tables()?.is_empty());

        let c = self.case()?;
        let mark = self.relay.dispatch_mark();
        let loss = self.relay.pause(Step::Rename, At::LoseOk);
        partial(&actor.execute(&c.ctas("direct"))?)?;
        loss.wait(deadline)?;
        let sent = self.relay.dispatched(mark);
        ensure!(
            sent.iter().filter(|&&s| s == Step::Rename).count() == 1 && !sent.contains(&Step::Drop),
            "{sent:?}"
        );
        ensure!(c.tables()? == ["report"]);
        ensure!(c.rows("SELECT customer_id,paid_count FROM report;")? == [["17", "3"]]);
        Ok(())
    }

    fn mixed_failure(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let c = self.case()?;
        let t = c.shops()?;
        let client = configured(actor, "writer.non_transactional_merge=true");
        let mark = self.relay.mark();
        let pages = self.during(
            &client,
            &mixed(&t),
            Step::Import,
            At::BeforePrepare,
            deadline,
            |_| {
                ensure!(c.customers()? == [["1", "17", "4", "7"], ["2", "17", "5", "7"]]);
                c.native
                    .prepare("INSERT INTO shops (shop_id,customer_id,paid_count) VALUES (1,23,99);")
            },
        )?;
        partial(&pages)?;
        let events = self.relay.events(mark);
        ensure!(
            count(&events, Step::Update) == 1
                && count(&events, Step::Import) == 1
                && events
                    .iter()
                    .any(|e| e.step == Step::Import && e.error == Some(1062)),
            "{events:?}"
        );
        ensure!(
            c.customers()?
                == [
                    ["1", "17", "4", "7"],
                    ["1", "23", "99", "7"],
                    ["2", "17", "5", "7"]
                ]
        );
        ensure!(c.tables()? == ["shops"]);
        Ok(())
    }

    fn batch_failure(&self, actor: &TrinoClient, cx: &mut ScenarioContext) -> Result<()> {
        // Repeating a single key makes the order of source delivery immaterial.
        // One writer, either two rows in a batch or one row in each of two.
        for (engine, batch_size) in [("InnoDB", 2), ("MyISAM", 2), ("InnoDB", 1)] {
            let c = self.case()?;
            c.native.prepare(&format!(
                "CREATE TABLE receipts (id INT PRIMARY KEY) ENGINE={engine};"
            ))?;
            let actual = c.rows("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='receipts';")?;
            ensure!(actual == [[engine]], "unexpected storage engine {actual:?}");
            let client = configured(
                actor,
                &format!(
                    "task_concurrency=1,direct.write_parallelism=1,direct.write_batch_size={batch_size}"
                ),
            );
            let mark = self.relay.mark();
            let sent = self.relay.dispatch_mark();
            let pages = client.execute(&format!(
                "INSERT INTO direct.{}.receipts VALUES (17),(17)",
                c.db
            ))?;
            let events = self.relay.events(mark);
            let calls = self.relay.dispatched(sent);
            let inserts = events
                .iter()
                .filter(|e| e.step == Step::Insert)
                .collect::<Vec<_>>();
            ensure!(
                inserts.len() == 2 && inserts[0].error.is_none() && inserts[1].error == Some(1062),
                "{events:?}"
            );
            ensure!(
                calls.iter().filter(|&&s| s == Step::Commit).count()
                    == usize::from(batch_size == 1),
                "{calls:?}"
            );
            ensure!(!calls.contains(&Step::Stage));
            let observed = c.rows("SELECT id FROM receipts;")?;
            let error = if engine == "InnoDB" && batch_size == 2 {
                ensure!(observed.is_empty());
                ensure!(
                    count(&events, Step::Rollback) == 1
                        && events
                            .iter()
                            .any(|e| e.step == Step::Rollback && e.error.is_none()),
                    "{events:?}"
                );
                failure(&pages)?
            } else {
                ensure!(observed == [["17"]], "{observed:?}");
                partial(&pages)?
            };
            ensure!(
                error["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("1062")),
                "lost the duplicate key error: {error}"
            );
            if batch_size == 1 {
                ensure!(
                    reported(&error, "committed_rows=")? == 1
                        && reported(&error, "unknown_rows=")? == 0,
                    "{error}"
                );
            }
            cx.action(format!("Observed {engine} batch size {batch_size}, commands {events:?}, retained rows {observed:?}"));
        }
        Ok(())
    }

    fn lost_commit(&self, actor: &TrinoClient, deadline: Instant) -> Result<()> {
        let c = self.case()?;
        c.native
            .prepare("CREATE TABLE receipts (id INT PRIMARY KEY) ENGINE=InnoDB;")?;
        let client = configured(
            actor,
            "task_concurrency=1,direct.write_parallelism=1,direct.write_batch_size=1",
        );
        let mark = self.relay.dispatch_mark();
        let loss = self.relay.pause_after(Step::Commit, At::LoseOk, 2);
        let pages = client.execute(&format!(
            "INSERT INTO direct.{}.receipts VALUES (1),(2),(3)",
            c.db
        ))?;
        loss.wait(deadline)?;
        let error = partial(&pages)?;
        ensure!(
            reported(&error, "committed_rows=")? == 2
                && reported(&error, "unknown_rows=")? == 1
                && reported(&error, "lost_tasks=")? == 0,
            "{error}"
        );
        let sent = self.relay.dispatched(mark);
        ensure!(
            sent == [
                Step::Insert,
                Step::Commit,
                Step::Insert,
                Step::Commit,
                Step::Insert,
                Step::Commit
            ],
            "{sent:?}"
        );
        ensure!(c.rows("SELECT id FROM receipts ORDER BY id;")? == [["1"], ["2"], ["3"]]);
        Ok(())
    }

    fn interrupted_batch(
        &self,
        actor: &TrinoClient,
        cx: &mut ScenarioContext,
        exit: bool,
    ) -> Result<()> {
        let c = self.case()?;
        c.native
            .prepare("CREATE TABLE receipts (id INT PRIMARY KEY) ENGINE=InnoDB;")?;
        let deadline = cx.deadline();
        let baseline = resource_snapshot(cx)?;
        let before = writer_opens(cx)?;
        let client = configured(
            actor,
            "task_concurrency=1,direct.write_parallelism=1,direct.write_batch_size=1",
        );
        let mark = self.relay.dispatch_mark();
        // One batch has committed. Hold the second EXECUTE's OK before the BE
        // can issue COMMIT. An independent connection must see just the prefix.
        let gate = self.relay.pause_after(Step::Insert, At::BeforeOk, 1);
        let mut page = admitted(
            &client,
            &format!("INSERT INTO direct.{}.receipts VALUES (1),(2),(3)", c.db),
        )?;
        ensure!(gate.wait(deadline)? == "receipts");
        let prefix = c.rows("SELECT id FROM receipts;")?;
        ensure!(
            prefix.len() == 1 && matches!(prefix[0][0].as_str(), "1" | "2" | "3"),
            "{prefix:?}"
        );
        if exit {
            // This fixture owns the whole deployment and runs no other SQL
            // during the measurement. Never pick an arbitrary participant.
            let after = writer_opens(cx)?;
            let writers = before
                .iter()
                .zip(after)
                .enumerate()
                .filter_map(|(index, (old, new))| (new > *old).then_some(index))
                .collect::<Vec<_>>();
            let [target] = writers.as_slice() else {
                anyhow::bail!("expected one active writer backend: {writers:?}");
            };
            let target = *target;
            cx.handle().kill_be(target)?;
            let result = (|| -> Result<()> {
                await_backend_exit(cx, target)?;
                drop(gate);
                while let Some(uri) = page.next_uri()? {
                    page = client.get(&uri)?;
                }
                let error = partial(&[page])?;
                // The first commit can precede its next status push. The FE may
                // only count facts received before the worker was lost.
                ensure!(
                    reported(&error, "lost_tasks=")? > 0
                        && reported(&error, "committed_rows=")? <= 1,
                    "{error}"
                );
                Ok(())
            })();
            let restored = cx.handle().restart_be_until(target, deadline);
            result?;
            restored?;
            cx.action(format!(
                "Observed writer BE[{target}] exit during the second batch and restored the worker"
            ));
        } else {
            cancel(&client, &page)?;
            drop(gate);
            cx.action("Cancelled the original request after an independently visible batch");
        }
        cx.handle()
            .await_query_execution_resource_convergence(&baseline, deadline)?;
        let sent = self.relay.dispatched(mark);
        ensure!(
            sent == [Step::Insert, Step::Commit, Step::Insert]
                || sent == [Step::Insert, Step::Commit, Step::Insert, Step::Rollback],
            "unexpected execution after interruption: {sent:?}"
        );
        ensure!(c.rows("SELECT id FROM receipts;")? == prefix);
        Ok(())
    }
}
