// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! Compare public names, bound input positions and physical results across FE restart.
use super::super::mv_uea7_documents::commit_updates;
use super::*;
use novarocks_cluster_harness::mv_snapshot_oracle::{
    RefreshSample, RefreshState, SourceState, verify_sample,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Default)]
pub(super) struct Roundtrip {
    fixture: Mutex<Option<(ManagedMvRestFixture, PublicationCatalogFixture)>>,
}

impl Scenario for Roundtrip {
    fn name(&self) -> &'static str {
        "mv/refresh-source-roundtrip"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.refresh")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_fixture(ScenarioFixture::PrivateAggregateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Reopen the same two catalogs and inspect stored snapshots after restart",
            ))
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let rest = ManagedMvRestFixture::start_with_selected_storage(root, deadline)?;
        let proxy = PublicationCatalogFixture::start(rest.rest_uri().to_owned())?;
        proxy
            .control()?
            .begin_request_recording(&root.join("roundtrip-requests.jsonl"))?;
        let launch = rest.launch_catalog(
            &root.join("catalogs"),
            &["lake_a", "lake_b"],
            proxy.uri(),
            None,
            std::collections::BTreeMap::from([(
                "iceberg.incremental-refresh-enabled".into(),
                "true".into(),
            )])
            .into_iter()
            .chain(source_read_properties())
            .collect(),
        )?;
        *self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))? = Some((rest, proxy));
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        control_plan::plan(
            size,
            deadline,
            vec![FeLaunchIntent::Ordinary, FeLaunchIntent::Ordinary],
        )
        .map(Some)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let guard = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?;
        let (rest, proxy) = guard.as_ref().context("missing lake")?;
        let mut conn = connect(cx)?;
        for name in ["lake_a", "lake_b"] {
            require_preconfigured_catalog(&mut conn, name, cx.deadline())?;
        }
        execute(
            cx,
            &mut conn,
            "create roundtrip namespace",
            "CREATE SCHEMA lake_a.ns",
        )?;
        select_catalog_and_database(cx, &mut conn, "lake_a")?;
        let mut lake = Lake {
            uri: rest.rest_uri(),
            proxy: proxy.control()?,
            reader: StorageRowOracle::new(rest),
            files: physical_table::TableReader::new(rest),
            samples: Vec::new(),
            client: Client::builder()
                .no_proxy()
                .timeout(cx.remaining("read publication samples")?)
                .build()?,
        };
        lake.five_choices(cx, &mut conn)?;
        lake.nested(cx, &mut conn)?;
        lake.empty_main(cx, &mut conn)?;
        cx.handle().kill_fe()?;
        restart_coordinator(cx, "reopen MV source selections and public dependencies")?;
        let mut conn = connect(cx)?;
        select_catalog_and_database(cx, &mut conn, "lake_a")?;
        conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
        assert_rows(
            cx,
            &mut conn,
            "SELECT k1,v2 FROM choices ORDER BY k1",
            &[(1, 36), (2, 30), (3, 36), (4, 36), (5, 30)],
            "read reopened selections",
        )?;
        for (name, freshness) in [
            ("choices", "FRESH"),
            ("local_child", "FRESH"),
            ("remote_child", "UNKNOWN"),
        ] {
            let sql = format!(
                "SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name='lake_a' AND schema_name='ns' AND name='{name}'"
            );
            ensure!(
                mv_text_lines(&conn.execute(&sql)?)? == [(freshness.to_owned(),)],
                "unexpected freshness for {name}"
            );
        }
        lake.resume_empty_main(cx, &mut conn)?;
        let before = load_mv_storage_metadata(cx, lake.uri, "ns", "choices")?;
        refresh(cx, &mut conn, "choices")?;
        ensure!(
            before == load_mv_storage_metadata(cx, lake.uri, "ns", "choices")?,
            "unchanged choices committed after reopen"
        );
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        if let Some((mut lake, mut proxy)) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("MV fixture lock poisoned"))?
            .take()
        {
            control_plan::with_cleanup(proxy.shutdown(), lake.shutdown())?;
        }
        Ok(())
    }
}

enum Refresh<'a> {
    Session(&'a mut SqlSession),
    MoveBranchBeforePublication(i64),
}

struct Lake<'a> {
    proxy: FixtureControl,
    uri: &'a str,
    client: Client,
    reader: StorageRowOracle,
    files: physical_table::TableReader,
    samples: Vec<RefreshSample>,
}

fn now() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

fn table_state(
    doc: &Value,
    catalog: &str,
    name: &str,
    snapshot_id: Option<i64>,
    reference: Option<&str>,
) -> Result<SourceState> {
    Ok(SourceState::Table {
        catalog: catalog.into(),
        namespace: vec!["ns".into()],
        name: name.into(),
        uuid: doc["table-uuid"].as_str().context("no table UUID")?.into(),
        snapshot_id,
        reference: reference.map(str::to_owned),
    })
}

impl Lake<'_> {
    fn view(&self, name: &str) -> Result<Value> {
        let response: Value = self
            .client
            .get(format!(
                "{}/v1/namespaces/ns/views/{name}",
                self.uri.trim_end_matches('/')
            ))
            .send()?
            .error_for_status()?
            .json()?;
        Ok(response["metadata"].clone())
    }

    fn publish(
        &mut self,
        cx: &mut ScenarioContext,
        driver: Refresh<'_>,
        name: &str,
        sources: Vec<SourceState>,
        inputs: Vec<Option<i64>>,
        rows: &[(i32, i64)],
    ) -> Result<()> {
        let view = self.view(name)?;
        let storage = CapturedStorage::capture(cx, self.uri, name)?;
        let before = storage.load(cx, self.uri)?;
        let start = now()?;
        match driver {
            Refresh::Session(conn) => refresh(cx, conn, name)?,
            Refresh::MoveBranchBeforePublication(to) => {
                let hold = self.proxy.retain_mv_commit(
                    "ns",
                    &storage.name,
                    RetainedMvCommit::Publication,
                )?;
                let actor = spawn_refresh(
                    cx.sql_user().to_owned(),
                    cx.trino_port(),
                    "lake_a",
                    name,
                    cx.deadline(),
                );
                let movement = (|| -> Result<()> {
                    wait_for_retained_mv_commit(
                        cx,
                        &actor,
                        &hold,
                        "hold publication after reading the original dev rows",
                    )?;
                    ensure!(before == storage.load(cx, self.uri)?);
                    self.move_ref(cx, "dev", "branch", to, "advance-dev")?;
                    let receipt = hold.finish()?;
                    fs::write(
                        cx.scenario_root().join("advance-dev-publication.json"),
                        serde_json::to_vec_pretty(receipt.trace())?,
                    )?;
                    Ok(())
                })();
                let joined = actor.recv_timeout(cx.remaining("join refresh after advancing dev")?);
                movement?;
                joined??;
            }
        }
        let end = now()?;
        let doc = storage.load(cx, self.uri)?;
        let head = window_snapshot(&doc)?;
        let history = doc["snapshots"].as_array().context("no S snapshots")?;
        let snapshot = history
            .iter()
            .find(|s| s["snapshot-id"] == head)
            .context("missing S head")?;
        ensure!(
            snapshot["parent-snapshot-id"].as_i64()
                == before["current-snapshot-id"]
                    .as_i64()
                    .filter(|&id| id != -1),
            "the publication must directly follow the previous head"
        );
        let raw = snapshot["summary"]["refresh-state"]
            .as_str()
            .context("missing refresh state")?;
        let time = RefreshState::from_summary_text(raw)?.refresh_start_timestamp_ms;
        ensure!(
            (start..=end).contains(&time),
            "refresh time outside original request"
        );
        let label = format!("{name}-{}", self.samples.len());
        let sample = RefreshSample {
            scenario: format!("mv/refresh-source-roundtrip/{label}"),
            metadata: format!("{label}.metadata.json"),
            raw: format!("{label}.refresh-state.json"),
            storage_uuid: doc["table-uuid"].as_str().context("no S UUID")?.into(),
            scan_snapshot: head,
            publication_snapshot: head,
            sha256: format!("{:x}", Sha256::digest(raw)),
            expected: RefreshState {
                view_uuid: view["view-uuid"].as_str().context("no V UUID")?.into(),
                view_version_id: view["current-version-id"]
                    .as_i64()
                    .context("no version")?
                    .try_into()?,
                refresh_start_timestamp_ms: time,
                source_states: sources
                    .into_iter()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            },
            inputs,
        };
        verify_sample(&doc, &sample, raw)?;
        fs::write(cx.scenario_root().join(&sample.raw), raw)?;
        fs::write(
            cx.scenario_root().join(&sample.metadata),
            serde_json::to_vec(&doc)?,
        )?;
        self.samples.push(sample);
        fs::write(
            cx.scenario_root().join("refresh-source-index.json"),
            serde_json::to_vec_pretty(&json!({"samples": self.samples}))?,
        )?;
        storage.assert_rows(cx, &self.reader, &doc, rows, ["k1", "v2"], &label)
    }

    fn five_choices(&mut self, cx: &mut ScenarioContext, conn: &mut SqlSession) -> Result<()> {
        for sql in [
            "CREATE TABLE orders (k1 INTEGER NOT NULL, v2 BIGINT) WITH (format_version=3)",
            "INSERT INTO orders VALUES (1,10),(2,20)",
            "CREATE BRANCH dev IN TABLE orders",
            "ALTER TABLE orders EXECUTE create_tag(name => 'saved', replace => false, if_not_exists => false)",
        ] {
            execute(cx, conn, "prepare source references", sql)?;
        }
        let base = load_metadata(cx, self.uri, "ns", "orders")?;
        let first = window_snapshot(&base)?;
        for name in ["dev", "saved"] {
            ensure!(base["refs"][name]["snapshot-id"] == first);
        }
        // A definition may only name a fixed past time, so this input keeps the
        // snapshot that was current when the table was filled.
        let filled = base["snapshots"]
            .as_array()
            .context("no snapshots")?
            .iter()
            .find(|snapshot| snapshot["snapshot-id"] == first)
            .and_then(|snapshot| snapshot["timestamp-ms"].as_i64())
            .context("the first snapshot has no commit time")?;
        let filled = mv_text_lines(&conn.execute(format!(
            "SELECT CAST(from_unixtime({filled} / 1e3, 'UTC') AS varchar)"
        ))?)?;
        let [(filled,)] = filled.as_slice() else {
            anyhow::bail!("one commit time: {filled:?}");
        };
        let body = [
            "".into(),
            format!("FOR VERSION AS OF {first}"),
            "FOR VERSION AS OF 'dev'".into(),
            "FOR VERSION AS OF 'saved'".into(),
            format!("FOR TIMESTAMP AS OF TIMESTAMP '{filled}'"),
        ]
        .iter()
        .enumerate()
        .map(|(i, selector)| {
            format!(
                "SELECT {} AS k1,sum(v2) AS v2 FROM orders {selector}",
                i + 1
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
        conn.execute(format!(
            "CREATE MATERIALIZED VIEW choices GRACE PERIOD INTERVAL '0' SECOND AS {body}"
        ))?;
        let mut main = first;
        let mut branch = first;
        let mut tag = first;
        for step in 0..4 {
            if step == 1 {
                conn.execute("INSERT INTO orders VALUES (3,6)")?;
                main = window_snapshot(&load_metadata(cx, self.uri, "ns", "orders")?)?;
                ensure!(main != first);
                let table = self.files.open(cx, "ns", "orders")?;
                table.require_window(main, first)?;
                ensure!(
                    table.rows(first, &["k1", "v2"])?.len() == 2
                        && table.rows(main, &["k1", "v2"])?.len() == 3
                );
            } else if step == 2 {
                let sql = "SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name='lake_a' AND schema_name='ns' AND name='choices'";
                ensure!(
                    mv_text_lines(&conn.execute(sql)?)? == [("STALE".to_owned(),)],
                    "the next statement missed the branch movement"
                );
                branch = main;
            } else if step == 3 {
                self.move_ref(cx, "saved", "tag", main, "move-saved")?;
                tag = main;
            }
            let doc = load_metadata(cx, self.uri, "ns", "orders")?;
            ensure!(
                doc["refs"]["dev"]["snapshot-id"] == branch
                    && doc["refs"]["saved"]["snapshot-id"] == tag
            );
            let inputs = [main, first, branch, tag, first];
            let sources = inputs
                .into_iter()
                .zip([Some("main"), None, Some("dev"), None, None])
                .map(|(id, r)| table_state(&base, "lake_a", "orders", Some(id), r))
                .collect::<Result<Vec<_>>>()?;
            let expected = inputs
                .into_iter()
                .enumerate()
                .map(|(i, id)| ((i + 1) as i32, if id == first { 30 } else { 36 }))
                .collect::<Vec<_>>();
            self.publish(
                cx,
                if step == 1 {
                    Refresh::MoveBranchBeforePublication(main)
                } else {
                    Refresh::Session(conn)
                },
                "choices",
                sources,
                inputs.map(Some).to_vec(),
                &expected,
            )?;
        }
        self.rollback(cx, conn, first, main)
    }

    fn move_ref(
        &self,
        cx: &ScenarioContext,
        name: &str,
        kind: &str,
        to: i64,
        label: &str,
    ) -> Result<()> {
        let doc = load_metadata(cx, self.uri, "ns", "orders")?;
        ensure!(doc["refs"][name]["type"] == kind && doc["refs"][name]["snapshot-id"] != to);
        let moved = commit_updates(
            cx,
            self.uri,
            "ns",
            "orders",
            &doc,
            vec![json!({
                "action":"set-snapshot-ref","ref-name":name,"type":kind,"snapshot-id":to
            })],
            label,
        )?;
        ensure!(moved["refs"][name]["snapshot-id"] == to);
        Ok(())
    }

    fn rollback(
        &self,
        cx: &mut ScenarioContext,
        conn: &mut SqlSession,
        first: i64,
        main: i64,
    ) -> Result<()> {
        for (name, grace) in [
            ("daily", "'1' DAY"),
            ("strict_dev", "'0' SECOND WHEN STALE FAIL"),
        ] {
            conn.execute(format!("CREATE MATERIALIZED VIEW {name} GRACE PERIOD INTERVAL {grace} AS SELECT 3 AS k1,sum(v2) AS v2 FROM orders FOR VERSION AS OF 'dev'"))?;
            refresh(cx, conn, name)?;
        }
        let before = load_mv_storage_metadata(cx, self.uri, "ns", "choices")?;
        self.move_ref(cx, "dev", "branch", first, "roll-dev-back")?;
        for name in ["daily", "strict_dev", "choices"] {
            let sql = format!(
                "SELECT freshness FROM system.metadata.materialized_views WHERE catalog_name='lake_a' AND schema_name='ns' AND name='{name}'"
            );
            ensure!(
                mv_text_lines(&conn.execute(sql)?)? == [("STALE".to_owned(),)],
                "rollback did not stale {name}"
            );
        }
        assert_rows(
            cx,
            conn,
            "SELECT k1,v2 FROM daily",
            &[(3, 36)],
            "retain daily result",
        )?;
        assert_rows(
            cx,
            conn,
            "SELECT k1,v2 FROM choices WHERE k1=3",
            &[(3, 30)],
            "inline rolled-back branch",
        )?;
        let error = conn
            .execute("SELECT k1,v2 FROM strict_dev")
            .expect_err("rollback is stale");
        ensure!(
            mv_public_error(&error)?.error_name == "VIEW_IS_STALE",
            "unexpected error {error:?}"
        );
        ensure!(before == load_mv_storage_metadata(cx, self.uri, "ns", "choices")?);
        self.move_ref(cx, "dev", "branch", main, "restore-dev")
    }

    fn empty_main(&mut self, cx: &mut ScenarioContext, conn: &mut SqlSession) -> Result<()> {
        conn.execute("CREATE TABLE mixed (k1 INTEGER, v2 BIGINT) WITH (format_version=3)")?;
        conn.execute("INSERT INTO mixed VALUES (1,1),(2,2),(3,3)")?;
        conn.execute("CREATE BRANCH dev IN TABLE mixed")?;
        let doc = load_metadata(cx, self.uri, "ns", "mixed")?;
        let dev = window_snapshot(&doc)?;
        let doc = commit_updates(
            cx,
            self.uri,
            "ns",
            "mixed",
            &doc,
            vec![json!({"action":"remove-snapshot-ref","ref-name":"main"})],
            "empty-main",
        )?;
        ensure!(doc["refs"]["dev"]["snapshot-id"] == dev && doc["refs"].get("main").is_none());
        conn.execute("CREATE MATERIALIZED VIEW mixed_counts GRACE PERIOD INTERVAL '0' SECOND AS SELECT 1 AS k1,count(*) AS v2 FROM mixed UNION ALL SELECT 2 AS k1,count(*) AS v2 FROM mixed FOR VERSION AS OF 'dev'")?;
        self.publish(
            cx,
            Refresh::Session(conn),
            "mixed_counts",
            vec![
                table_state(&doc, "lake_a", "mixed", None, Some("main"))?,
                table_state(&doc, "lake_a", "mixed", Some(dev), Some("dev"))?,
            ],
            vec![None, Some(dev)],
            &[(1, 0), (2, 3)],
        )
    }

    fn resume_empty_main(&mut self, cx: &mut ScenarioContext, conn: &mut SqlSession) -> Result<()> {
        assert_rows(
            cx,
            conn,
            "SELECT k1,v2 FROM mixed_counts ORDER BY k1",
            &[(1, 0), (2, 3)],
            "read empty current and nonempty branch",
        )?;
        let before = load_metadata(cx, self.uri, "ns", "mixed")?;
        let dev = before["refs"]["dev"]["snapshot-id"]
            .as_i64()
            .context("no dev")?;
        ensure!(before["refs"].get("main").is_none());
        conn.execute("INSERT INTO mixed VALUES (4,4)")?;
        let doc = load_metadata(cx, self.uri, "ns", "mixed")?;
        let main = window_snapshot(&doc)?;
        ensure!(main != dev && doc["refs"]["dev"]["snapshot-id"] == dev);
        self.publish(
            cx,
            Refresh::Session(conn),
            "mixed_counts",
            vec![
                table_state(&doc, "lake_a", "mixed", Some(main), Some("main"))?,
                table_state(&doc, "lake_a", "mixed", Some(dev), Some("dev"))?,
            ],
            vec![Some(main), Some(dev)],
            &[(1, 1), (2, 3)],
        )
    }

    fn nested(&mut self, cx: &mut ScenarioContext, conn: &mut SqlSession) -> Result<()> {
        let doc = load_metadata(cx, self.uri, "ns", "orders")?;
        let main = window_snapshot(&doc)?;
        for (catalog, upstream, child) in [
            ("lake_a", "via_a", "local_child"),
            ("lake_b", "via_b", "remote_child"),
        ] {
            select_catalog_and_database(cx, conn, "lake_b")?;
            conn.execute(format!(
                "CREATE MATERIALIZED VIEW {upstream} AS SELECT k1,v2 FROM {catalog}.ns.orders"
            ))?;
            if catalog == "lake_b" {
                refresh(cx, conn, upstream)?;
            }
            let view = self.view(upstream)?;
            let before = load_mv_storage_metadata(cx, self.uri, "ns", upstream)?;
            select_catalog_and_database(cx, conn, "lake_a")?;
            conn.execute(format!(
                "CREATE MATERIALIZED VIEW {child} AS SELECT k1,v2 FROM lake_b.ns.{upstream}"
            ))?;
            let sources = vec![
                table_state(&doc, catalog, "orders", Some(main), Some("main"))?,
                SourceState::View {
                    catalog: "lake_b".into(),
                    namespace: vec!["ns".into()],
                    name: upstream.into(),
                    uuid: view["view-uuid"].as_str().context("missing U UUID")?.into(),
                    version_id: view["current-version-id"]
                        .as_i64()
                        .context("missing U version")?
                        .try_into()?,
                },
            ];
            self.publish(
                cx,
                Refresh::Session(conn),
                child,
                sources,
                vec![Some(main)],
                &[(1, 10), (2, 20), (3, 6)],
            )?;
            ensure!(
                before == load_mv_storage_metadata(cx, self.uri, "ns", upstream)?
                    && view == self.view(upstream)?,
                "downstream refresh wrote the upstream"
            );
        }
        Ok(())
    }
}
