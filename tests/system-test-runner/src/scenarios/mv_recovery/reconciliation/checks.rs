// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

//! Compare launch-specific FE events with independently obtained object identities.

use super::*;

pub(super) const FILE: &str = file!();

pub(super) struct Scan {
    root: PathBuf,
    token: &'static str,
    deadline: Instant,
}

impl Scan {
    pub(super) fn new(context: &ScenarioContext, token: &'static str) -> Self {
        Self {
            root: context.scenario_root().to_owned(),
            token,
            deadline: context.deadline(),
        }
    }
    pub(super) fn evidence(&self, name: &str, value: &Value) -> Result<()> {
        fs::write(
            self.root.join(format!("{}-{name}.json", self.token)),
            serde_json::to_vec_pretty(value)?,
        )?;
        Ok(())
    }
    pub(super) fn events(&self, cluster: &CrossProcessCluster) -> Result<Vec<Value>> {
        control_plan::index_events(&cluster.fe_log_contents()?, self.token)
    }
    pub(super) fn wait(
        &self,
        cluster: &CrossProcessCluster,
        stage: &str,
        done: impl Fn(&[Value]) -> bool,
    ) -> Result<Vec<Value>> {
        loop {
            let events = self.events(cluster)?;
            let ready = done(&events);
            let remaining = self.deadline.saturating_duration_since(Instant::now());
            if ready || remaining.is_zero() {
                self.evidence(stage, &json!(events))?;
                ensure!(ready, "{} did not observe {stage}: {events:?}", self.token);
                return Ok(events);
            }
            thread::sleep(POLL_INTERVAL.min(remaining));
        }
    }
    pub(super) fn held(
        &self,
        cluster: &CrossProcessCluster,
        stage: &str,
        round: u64,
    ) -> Result<()> {
        let id = format!("{}-{stage}", self.token);
        let path = self.root.join("barriers").join(format!("{id}.hit"));
        loop {
            let remaining = self.deadline.saturating_duration_since(Instant::now());
            ensure!(!remaining.is_zero(), "waiting for {id}");
            if path.try_exists()? {
                let events = control_plan::index_events(&cluster.fe_log_contents()?, &id)?;
                ensure!(
                    matches!(events.as_slice(),[e] if e["round"]==round && e["event"]=="hold"),
                    "wrong {id} barrier: {events:?}"
                );
                return Ok(());
            }
            thread::sleep(POLL_INTERVAL.min(remaining));
        }
    }
    pub(super) fn ready(&self, cluster: &CrossProcessCluster, catalogs: &[&str]) -> Result<()> {
        self.held(cluster, "first", 0)?;
        let events = self.wait(cluster, "ready", |events| {
            catalogs.iter().all(|&name| {
                events
                    .iter()
                    .any(|e| e["event"] == "admitted" && e["detail"]["catalog"] == name)
            })
        })?;
        ensure!(
            events.iter().all(|e| e["round"] == 0),
            "discovery ran before admission was observed"
        );
        Ok(())
    }
    pub(super) fn merge(&self, cluster: &CrossProcessCluster, round: u64) -> Result<Vec<Value>> {
        let name = format!("merge-{round}");
        self.held(cluster, &name, round)?;
        let events = self.events(cluster)?;
        self.evidence(&name, &json!(events))?;
        ensure!(
            !events
                .iter()
                .any(|e| e["round"] == round && e["event"] == "published"),
            "published before merge release"
        );
        Ok(events)
    }
    pub(super) fn release(&self, stage: &str) -> Result<()> {
        control_plan::index_release(
            &self.root.join("barriers"),
            &format!("{}-{stage}", self.token),
        )
    }
    pub(super) fn published(
        &self,
        cluster: &CrossProcessCluster,
        round: u64,
    ) -> Result<Vec<Value>> {
        self.wait(cluster, &format!("round-{round}"), |events| {
            events
                .iter()
                .any(|e| e["event"] == "published" && e["round"] == round)
        })
    }
    pub(super) fn finish(&self, guard: FixtureFaultGuard, name: &str, event: &str) -> Result<()> {
        let evidence = guard.finish()?;
        self.evidence(name, evidence.trace())?;
        let events = evidence
            .trace()
            .as_array()
            .context("expected fault trace")?;
        let id = events
            .first()
            .and_then(|v| v["arm_id"].as_str())
            .context("missing arm identity")?;
        ensure!(
            !id.is_empty()
                && events.iter().all(|e| e["arm_id"] == id)
                && events.iter().filter(|e| e["event"] == event).count() == 1,
            "expected one {event} in {name}: {events:?}"
        );
        Ok(())
    }
}

pub(super) fn release_waiters(root: &Path) -> Result<()> {
    let dir = root.join("barriers");
    for entry in fs::read_dir(&dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "hit")
            && !path.with_extension("release").try_exists()?
        {
            let id = path
                .file_stem()
                .and_then(|v| v.to_str())
                .context("invalid barrier id")?;
            control_plan::index_release(&dir, id)?;
        }
    }
    Ok(())
}

pub(super) fn detail<'a>(events: &'a [Value], round: u64, kind: &str) -> Result<&'a Value> {
    one_detail(events, round, kind, None)
}
pub(super) fn catalog<'a>(
    events: &'a [Value],
    round: u64,
    kind: &str,
    name: &str,
) -> Result<&'a Value> {
    one_detail(events, round, kind, Some(name))
}
fn one_detail<'a>(
    events: &'a [Value],
    round: u64,
    kind: &str,
    name: Option<&str>,
) -> Result<&'a Value> {
    let mut matching = events.iter().filter(|e| {
        e["round"] == round
            && e["event"] == kind
            && name.is_none_or(|n| e["detail"]["catalog"] == n)
    });
    let found = matching
        .next()
        .with_context(|| format!("missing {kind} round {round} for {name:?}: {events:?}"))?;
    ensure!(
        matching.next().is_none(),
        "duplicate {kind} round {round} for {name:?}"
    );
    Ok(&found["detail"])
}

pub(super) fn entries(event: &Value, expected: &[&Target]) -> Result<()> {
    let actual = event["entries"]
        .as_array()
        .context("missing index entries")?;
    ensure!(
        actual.len() == expected.len()
            && expected.iter().all(|v| actual
                .iter()
                .filter(|e| e["catalog"] == v.catalog
                    && e["namespace"] == v.ns
                    && e["view"] == v.name
                    && e["uuid"] == v.uuid
                    && e["runtime"].is_string())
                .count()
                == 1),
        "wrong index contents: {actual:?}, expected {expected:?}"
    );
    Ok(())
}

pub(super) fn publication(
    events: &[Value],
    round: u64,
    trigger: &str,
    outcome: &str,
    expected: &[&Target],
) -> Result<()> {
    let begin = detail(events, round, "begin")?;
    let published = detail(events, round, "published")?;
    ensure!(
        begin["trigger"] == trigger && published["outcome"] == outcome,
        "unexpected round {round}: {begin} -> {published}"
    );
    entries(published, expected)
}

pub(super) fn namespace_list() -> CatalogWireTarget {
    CatalogWireTarget {
        action: CatalogWireAction::NamespaceList,
        namespace: vec![],
        name: None,
        destination: None,
    }
}

pub(super) fn background(
    proxy: &FixtureControl,
    offset: usize,
) -> Result<Vec<CatalogRequestObservation>> {
    require_read_only_catalog_requests(proxy, offset)?;
    let requests = proxy.request_observations()?.split_off(offset);
    ensure!(
        !requests
            .iter()
            .any(|r| r.wire.as_ref().is_some_and(|w| w.target.action
                == CatalogWireAction::LoadTable
                && w.target
                    .name
                    .as_deref()
                    .is_some_and(|n| n.ends_with("_base")))),
        "background scan loaded base table metadata: {requests:?}"
    );
    Ok(requests)
}

pub(super) fn received(log: &[CatalogRequestObservation], target: &CatalogWireTarget) -> Vec<u64> {
    log.iter()
        .filter(|r| {
            matches!(r.event, CatalogRequestEvent::Received { .. })
                && r.wire.as_ref().is_some_and(|w| w.target == *target)
        })
        .map(|r| r.request_id)
        .collect()
}

pub(super) fn responses(
    log: &[CatalogRequestObservation],
    target: &CatalogWireTarget,
    expected: &[(Option<u16>, u16)],
) -> Result<()> {
    let mut actual = Vec::new();
    for id in received(log, target) {
        let mut downstream = None;
        let mut client = None;
        for record in log.iter().filter(|r| r.request_id == id) {
            match record.event {
                CatalogRequestEvent::DownstreamResponse { status } => ensure!(
                    downstream.replace(status).is_none(),
                    "duplicate downstream response {id}"
                ),
                CatalogRequestEvent::ClientResponse { status } => ensure!(
                    client.replace(status).is_none(),
                    "duplicate client response {id}"
                ),
                _ => (),
            }
        }
        actual.push((downstream, client.context("missing client response")?));
    }
    ensure!(
        actual == expected,
        "expected {expected:?} for {target:?}, got {actual:?}"
    );
    Ok(())
}

#[derive(Debug)]
pub(super) struct Target {
    pub(super) catalog: &'static str,
    pub(super) ns: &'static str,
    pub(super) name: &'static str,
    pub(super) uuid: String,
    table_uuid: Value,
    snapshot: Value,
}

impl Target {
    pub(super) fn create(
        context: &ScenarioContext,
        sql: &mut SqlSession,
        lake: &Lake,
        ns: &'static str,
        name: &'static str,
    ) -> Result<Self> {
        let catalog = lake.catalog;
        require_preconfigured_catalog(sql, catalog, context.deadline())?;
        sql.execute(format!("CREATE SCHEMA IF NOT EXISTS {catalog}.{ns}"))?;
        sql.execute(format!("USE {catalog}.{ns}"))?;
        sql.execute(format!("CREATE TABLE {name}_base (k1 INTEGER, day_id INTEGER, v2 DECIMAL(20,0)) WITH (format_version = 3)"))?;
        sql.execute(format!("INSERT INTO {name}_base SELECT CAST(number % 3 AS INTEGER), CAST(number % 2 AS INTEGER), CAST(number % 10 AS BIGINT) FROM TABLE(sequence(1, 1200)) t(number)"))?;
        Self::publish(context, sql, lake, ns, name)
    }
    pub(super) fn publish(
        context: &ScenarioContext,
        sql: &mut SqlSession,
        lake: &Lake,
        ns: &'static str,
        name: &'static str,
    ) -> Result<Self> {
        let catalog = lake.catalog;
        sql.execute(format!("USE {catalog}.{ns}"))?;
        sql.execute(format!("CREATE MATERIALIZED VIEW {name} AS SELECT k1, day_id, COUNT(*) AS c, SUM(v2) AS s FROM {name}_base GROUP BY k1, day_id"))?;
        sql.execute(format!("REFRESH MATERIALIZED VIEW {name}"))?;
        let rest = lake.rest.rest_uri();
        let loaded: Value = Client::builder()
            .no_proxy()
            .timeout(context.remaining("load the original MV UUID")?)
            .build()?
            .get(format!(
                "{}/v1/namespaces/{ns}/views/{name}",
                rest.trim_end_matches('/')
            ))
            .send()?
            .error_for_status()?
            .json()?;
        let uuid = loaded["metadata"]["view-uuid"]
            .as_str()
            .context("missing MV UUID")?
            .to_owned();
        let base = load_metadata(context, rest, ns, &format!("{name}_base"))?;
        let snapshot = base["current-snapshot-id"].clone();
        let table_uuid = base["table-uuid"].clone();
        ensure!(
            snapshot.is_number() && table_uuid.is_string(),
            "missing base snapshot"
        );
        fs::write(
            context.scenario_root().join(format!("{name}-{uuid}.json")),
            serde_json::to_vec_pretty(
                &json!({"catalog":catalog,"namespace":ns,"view":name,"uuid":uuid,"base":format!("{name}_base"),"table_uuid":table_uuid,"snapshot":snapshot}),
            )?,
        )?;
        Ok(Self {
            catalog,
            ns,
            name,
            uuid,
            table_uuid,
            snapshot,
        })
    }

    pub(super) fn verify(
        &self,
        context: &mut ScenarioContext,
        lake: &Lake,
        stage: &str,
        hit: bool,
    ) -> Result<()> {
        let name = self.name;
        let query = format!("SELECT k1, CAST(SUM(v2) AS BIGINT) FROM {name}_base GROUP BY k1");
        let session = |context: &mut ScenarioContext, enabled: bool| -> Result<SqlSession> {
            let mut sql = connect(context)?;
            sql.execute(format!("USE {}.{}", self.catalog, self.ns))?;
            sql.execute(format!(
                "SET SESSION novarocks_enable_materialized_view_rewrite = {enabled}"
            ))?;
            Ok(sql)
        };
        let mut enabled = session(context, true)?;
        let plan = mv_text_lines(&enabled.execute(format!("EXPLAIN {query}"))?)?;
        let mut actual = mv_rows(&enabled.execute(&query)?)?;
        let mut disabled = session(context, false)?;
        let mut expected = mv_rows(&disabled.execute(&query)?)?;
        actual.sort_unstable();
        expected.sort_unstable();
        let base = load_metadata(
            context,
            lake.rest.rest_uri(),
            self.ns,
            &format!("{name}_base"),
        )?;
        fs::write(
            context.scenario_root().join(format!("{stage}-{name}.json")),
            serde_json::to_vec_pretty(
                &json!({"plan":plan,"enabled":actual,"disabled":expected,"snapshot":base["current-snapshot-id"],"expected_hit":hit}),
            )?,
        )?;
        ensure!(
            base["table-uuid"] == self.table_uuid && base["current-snapshot-id"] == self.snapshot,
            "{name} base table changed"
        );
        ensure!(
            actual == expected && expected == [(0, 1800), (1, 1800), (2, 1800)],
            "wrong {name} result bag: {actual:?} vs {expected:?}"
        );
        let markers: Vec<_> = plan
            .iter()
            .filter_map(|(line,)| line.split_once("rewritten with mv: ").map(|(_, s)| s))
            .collect();
        ensure!(
            if hit {
                !markers.is_empty()
                    && markers.iter().all(|s| {
                        s.split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                            .next()
                            == Some(name)
                    })
            } else {
                markers.is_empty()
            },
            "unexpected rewrite in {stage} for {name}: {plan:?}"
        );
        Ok(())
    }
}
