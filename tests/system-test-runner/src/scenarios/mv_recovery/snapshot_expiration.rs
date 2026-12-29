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

//! A private lake and per-coordinator relays. Verification reads only the original endpoints.
//! Each case owns its controls and closes the peer before the relays and the private store.
mod concurrent;
mod disabled;
mod enabled;

use super::private_aggregate::{publication_points, state_binding, summary};
use super::*;
use crate::actors::sql::expect_update_count;
use crate::scenarios::mv_uea7_documents::{commit_updates, wire};
use control_plan::with_cleanup;
use novarocks_cluster_harness::{
    CrossProcessCluster,
    publication_catalog::{CatalogRequestEvent as Event, CatalogRequestObservation as Request},
    recording_rest_catalog::{RecordedRestRequest, RecordingRestCatalog},
    s3_write_fault::S3Operation,
};
use novarocks_observation_markers::{
    MV_REFRESH_SNAPSHOT_EXPIRY as FINAL, MV_REFRESH_SNAPSHOT_EXPIRY_PREPARED as PREPARED,
    MV_REFRESH_SNAPSHOT_EXPIRY_RECLAMATION as RECLAIMED,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const CATALOG: &str = "system_mv_concurrent";
const PRIMARY: &str = "expiry-primary";
const PEER: &str = "expiry-peer";
const ENABLE: &str = "novarocks.maintenance.enabled";
const DELETE: &str = "write.metadata.delete-after-commit.enabled";
const MAX: &str = "write.metadata.previous-versions-max";
const MARKER: &str = "novarocks.connector.maintenance.v2";

#[derive(Clone, Copy)]
enum Case {
    Enabled,
    Disabled,
    Concurrent,
}
struct Expiration {
    case: Case,
    fixture: Mutex<Option<(ManagedMvRestFixture, Relays)>>,
}
pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [Case::Enabled, Case::Disabled, Case::Concurrent]
        .into_iter()
        .map(|case| {
            Box::new(Expiration {
                case,
                fixture: Mutex::new(None),
            }) as Box<dyn Scenario>
        })
        .collect()
}

impl Scenario for Expiration {
    fn name(&self) -> &'static str {
        match self.case {
            Case::Enabled => "mv/refresh-snapshot-expiration",
            Case::Disabled => "mv/refresh-snapshot-expiration-disabled",
            Case::Concurrent => "mv/concurrent-refresh-auto-expiry",
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "mv.refresh",
            secondary: &["mv.storage", "mv.recovery", "iceberg.rest"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateAggregateRest)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Isolate foreground REST, expiry and file reclamation before the first index scan",
            ));
        let leaf = match self.case {
            Case::Enabled => "enabled",
            Case::Disabled => "disabled",
            Case::Concurrent => {
                declaration.owned_inputs.push(OwnedInput{path:"tests/system-test-runner/src/scenarios/mv_recovery/private_aggregate_concurrent.rs".into(),kind:InputKind::Container});
                "concurrent"
            }
        };
        declaration.owned_inputs.push(OwnedInput {
            path: format!(
                "tests/system-test-runner/src/scenarios/mv_recovery/snapshot_expiration/{leaf}.rs"
            ),
            kind: InputKind::Member,
        });
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut fixture = ManagedMvRestFixture::start_with_selected_storage(root, deadline)?;
        let batch = if matches!(self.case, Case::Disabled) {
            0
        } else {
            3
        };
        let (relays, launch) = match Relays::start(&fixture, root, PRIMARY, batch) {
            Ok(pair) => pair,
            Err(err) => return with_cleanup(Err(err), fixture.shutdown()),
        };
        *self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("expiry fixture lock poisoned"))? =
            Some((fixture, relays));
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        root: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut grants = vec![control_plan::index_first(root, PRIMARY)?];
        if matches!(self.case, Case::Enabled) {
            let dir = root.join("expiry-get");
            fs::create_dir_all(&dir)?;
            grants.push(control_plan::recovery(
                "expiry-get",
                CATALOG,
                "ns",
                "get_failure_mv",
                "publication-committed",
                "expiry-get",
                &dir,
            )?);
        }
        if matches!(self.case, Case::Disabled) {
            let dir = root.join("expiry-disabled");
            fs::create_dir_all(&dir)?;
            grants.push(control_plan::recovery(
                "expiry-disabled",
                CATALOG,
                "ns",
                "disabled_mv",
                "aggregate-state-observed",
                "expiry-disabled",
                &dir,
            )?);
        }
        control_plan::plan(size, deadline, vec![FeLaunchIntent::MvActions(grants)]).map(Some)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("expiry fixture lock poisoned"))?;
        let (fixture, relays) = slot.as_ref().context("missing expiry fixture")?;
        control_plan::before_first_scan(context, PRIMARY, |context| {
            require_three_backends(context)?;
            let mut conn = connect(context)?;
            require_preconfigured_catalog(&mut conn, CATALOG, context.deadline())?;
            conn.execute(format!("CREATE SCHEMA {CATALOG}.ns"))?;
            conn.execute(format!("USE {CATALOG}.ns"))?;
            let lake = Lake { fixture, relays };
            match self.case {
                Case::Disabled => disabled::run(context, &mut conn, &lake),
                Case::Enabled => enabled::run(context, &mut conn, &lake),
                Case::Concurrent => concurrent::run(context, &mut conn, &lake),
            }
        })
    }
    fn teardown(&self) -> Result<()> {
        if let Some((mut fixture, mut relays)) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("expiry fixture lock poisoned"))?
            .take()
        {
            with_cleanup(relays.shutdown(), fixture.shutdown())
        } else {
            Ok(())
        }
    }
}

struct Relays {
    proxy: TwoStagePublicationProxy,
    recorder: RecordingRestCatalog,
    objects: S3WriteFault,
    evidence: PathBuf,
}
impl Relays {
    fn start(
        fixture: &ManagedMvRestFixture,
        root: &Path,
        name: &str,
        batch: u32,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let mut proxy = TwoStagePublicationProxy::start(fixture.rest_uri(), root, name)?;
        let mut recorder = match RecordingRestCatalog::start(proxy.entry.uri()) {
            Ok(r) => r,
            Err(err) => return with_cleanup(Err(err), proxy.shutdown()),
        };
        let objects = match fixture.object_proxy() {
            Ok(r) => r,
            Err(err) => {
                return with_cleanup(
                    Err(err),
                    with_cleanup(recorder.shutdown(), proxy.shutdown()),
                );
            }
        };
        let mut relays = Self {
            proxy,
            recorder,
            objects,
            evidence: root.join(format!("{name}-requests.json")),
        };
        let launch = (|| {
            let mut launch = fixture.static_launch_with_properties(
                &root.join(format!("{name}-catalog")),
                CATALOG,
                relays.recorder.uri(),
                relays.objects.endpoint(),
                BTreeMap::from([
                    ("iceberg.incremental-refresh-enabled".into(), "true".into()),
                    (
                        "iceberg.materialized-views.refresh-snapshot-retention-period".into(),
                        "0s".into(),
                    ),
                    (
                        "iceberg.materialized-views.refresh-max-snapshots-to-expire".into(),
                        batch.to_string(),
                    ),
                ])
                .into_iter()
                .chain(source_read_properties())
                .collect(),
            )?;
            launch.rpc_trust_fixture = launch.rpc_trust_fixture.with_deployment_id("production")?;
            Ok(launch)
        })();
        match launch {
            Ok(l) => Ok((relays, l)),
            Err(err) => with_cleanup(Err(err), relays.shutdown()),
        }
    }
    fn shutdown(&mut self) -> Result<()> {
        let stopped = self.recorder.shutdown();
        let evidence = (|| {
            let objects = self.objects.shutdown()?;
            fs::write(
                &self.evidence,
                serde_json::to_vec(
                    &json!({"requests":self.recorder.requests()?,"forwarding":self.recorder.forwarding_observations()?,"objects":objects}),
                )?,
            )?;
            Ok(())
        })();
        with_cleanup(with_cleanup(stopped, evidence), self.proxy.shutdown())
    }
    fn offset(&self) -> Result<Offset> {
        Ok(Offset {
            http: self.recorder.requests()?.len(),
            entry: self.proxy.entry.control()?.request_observations()?.len(),
            forwarding: self
                .proxy
                .forwarding
                .control()?
                .request_observations()?
                .len(),
            objects: self.objects.events().len(),
        })
    }
    fn trace(&self, start: Offset) -> Result<Trace> {
        Ok(Trace {
            http: self.recorder.requests()?.split_off(start.http),
            entry: self
                .proxy
                .entry
                .control()?
                .request_observations()?
                .split_off(start.entry),
            forwarding: self
                .proxy
                .forwarding
                .control()?
                .request_observations()?
                .split_off(start.forwarding),
            objects: self.objects.events().split_off(start.objects),
        })
    }
}

struct Lake<'a> {
    fixture: &'a ManagedMvRestFixture,
    relays: &'a Relays,
}
impl Lake<'_> {
    fn rest(&self) -> &str {
        self.fixture.rest_uri()
    }
    fn load(&self, c: &ScenarioContext, table: &str) -> Result<Value> {
        load_metadata(c, self.rest(), "ns", table)
    }
    fn storage(&self, c: &ScenarioContext, view: &str) -> Result<String> {
        current_mv_storage_name(c, self.rest(), "ns", view)
    }
    fn pair(&self, c: &ScenarioContext, view: &str) -> Result<[String; 2]> {
        let s = self.storage(c, view)?;
        let (t, uuid) = state_binding(&self.load(c, &s)?)?;
        ensure!(self.load(c, &t)?["table-uuid"] == uuid);
        Ok([s, t])
    }
    fn with_peer(
        &self,
        c: &mut ScenarioContext,
        token: &str,
        batch: u32,
        configure: impl FnOnce(&Path, &mut ScenarioLaunchConfig) -> Result<()>,
        check: impl FnOnce(
            &mut ScenarioContext,
            &mut SqlSession,
            &CrossProcessCluster,
            &Relays,
        ) -> Result<()>,
    ) -> Result<()> {
        let root = c.scenario_root().to_owned();
        let (mut other, mut launch) = Relays::start(self.fixture, &root, token, batch)?;
        let run = (|| {
            configure(&root, &mut launch)?;
            let plan = control_plan::plan(
                WORKERS,
                c.deadline(),
                vec![FeLaunchIntent::MvActions(vec![control_plan::index_first(
                    &root, token,
                )?])],
            )?;
            let mut peer = c.launch_peer_cluster_with_test_session(token, launch, plan)?;
            let deadline = c.deadline();
            let wait = |released: bool| -> Result<()> {
                loop {
                    let events = control_plan::index_events(&peer.fe_log_contents()?, token)?;
                    if let Some(first) = events.first() {
                        ensure!(
                            first["event"] == "hold"
                                && first["round"] == 0
                                && first["detail"]["stage"] == "First",
                            "unexpected peer scan: {events:?}"
                        );
                        if !released {
                            ensure!(events.len() == 1);
                            return Ok(());
                        }
                        if events.get(1).is_some_and(|e| e["event"] == "released") {
                            return Ok(());
                        }
                    }
                    ensure!(
                        Instant::now() < deadline,
                        "timed out waiting for peer index barrier: {events:?}"
                    );
                    thread::sleep(POLL_INTERVAL);
                }
            };
            let observed = wait(false);
            let result = observed.and_then(|()| {
                let mut session =
                    SqlSession::new(peer.sql_user(), peer.runtime().fe_trino_port, c.deadline())?;
                require_preconfigured_catalog(&mut session, CATALOG, c.deadline())?;
                session.execute(format!("USE {CATALOG}.ns"))?;
                check(c, &mut session, &peer, &other)
            });
            let release = control_plan::index_release(&root, token).and_then(|()| wait(true));
            with_cleanup(with_cleanup(result, release), peer.shutdown())
        })();
        with_cleanup(run, other.shutdown())
    }
}

fn save(c: &ScenarioContext, name: &str, value: &Value) -> Result<()> {
    fs::write(
        c.scenario_root().join(format!("expiry-{name}.json")),
        serde_json::to_vec_pretty(value)?,
    )?;
    Ok(())
}

#[derive(Clone, Copy)]
struct Offset {
    http: usize,
    entry: usize,
    forwarding: usize,
    objects: usize,
}

#[derive(serde::Serialize)]
struct Trace {
    http: Vec<RecordedRestRequest>,
    entry: Vec<Request>,
    forwarding: Vec<Request>,
    objects: Vec<novarocks_cluster_harness::s3_write_fault::S3WriteEvent>,
}

fn target(r: &Request, table: &str, action: CatalogWireAction) -> bool {
    r.wire
        .as_ref()
        .is_some_and(|w| w.target == named_view_target(action, "ns", table))
}
fn expiry<'a>(requests: &'a [Request], table: &str) -> Vec<&'a Request> {
    requests
        .iter()
        .filter(|r| target(r, table, CatalogWireAction::CommitTable) && r.expiry.is_some())
        .collect()
}
fn exchange(requests: &[Request], id: u64) -> Vec<&Event> {
    requests
        .iter()
        .filter(|r| r.request_id == id)
        .map(|r| &r.event)
        .collect()
}
fn complete(requests: &[Request], id: u64) -> Result<()> {
    let events = exchange(requests, id);
    ensure!(
        matches!(
            events.as_slice(),
            [
                Event::Received { .. },
                Event::Forwarded,
                Event::DownstreamResponse { status: 200..=299 },
                Event::DownstreamObject { .. },
                Event::ClientResponse { status: 200..=299 }
            ] | [
                Event::Received { .. },
                Event::Forwarded,
                Event::DownstreamResponse { status: 200..=299 },
                Event::ClientResponse { status: 200..=299 }
            ]
        ),
        "unconfirmed request {id}: {events:?}"
    );
    Ok(())
}

impl Trace {
    fn commits(&self, table: &str, kind: RetainedMvCommit) -> Vec<&Request> {
        self.entry.iter().filter(|r| {
            target(r, table, CatalogWireAction::CommitTable)
                && matches!(&r.event,Event::Received{mv_commit:Some(commit),..} if commit.kinds.contains(&kind))
        }).collect()
    }
    fn reads(&self, table: &str) -> Result<Vec<(u64, bool)>> {
        let path = format!("/v1/namespaces/ns/tables/{table}");
        let mut reads = Vec::new();
        let mut seen = self
            .entry
            .iter()
            .filter(|r| target(r, table, CatalogWireAction::LoadTable));
        for req in self.http.iter().filter(|r| {
            r.method == "GET" && r.path_and_query.split('?').next() == Some(path.as_str())
        }) {
            let r = seen.next().context("missing exact entry load")?;
            let full = match req.path_and_query.split_once('?').map(|(_, q)| q) {
                None | Some("snapshots=all") => true,
                Some("snapshots=refs") => false,
                _ => bail!("unclassified table load {req:?}"),
            };
            reads.push((r.request_id, full));
        }
        ensure!(
            seen.next().is_none(),
            "entry reads missing from recorder for {table}"
        );
        Ok(reads)
    }
}

fn ids(metadata: &Value) -> Result<BTreeSet<i64>> {
    metadata["snapshots"]
        .as_array()
        .context("missing snapshots")?
        .iter()
        .map(|v| v["snapshot-id"].as_i64().context("missing snapshot ID"))
        .collect()
}
fn events(log: &str, marker: &str) -> Result<Vec<Value>> {
    let prefix = format!("{marker} ");
    log.lines()
        .filter_map(|line| line.split_once(&prefix))
        .map(|(_, s)| Ok(serde_json::from_str(s.trim())?))
        .collect()
}
fn outcomes(log: &str, query: &str) -> Result<Vec<Value>> {
    Ok(events(log, FINAL)?
        .into_iter()
        .filter(|e| e["client_query_id"] == query)
        .collect())
}
pub(super) fn committed(
    log: &str,
    query: &str,
    table: &str,
    metadata: &Value,
    requests: &[Request],
) -> Result<BTreeSet<i64>> {
    let posts = expiry(requests, table);
    let [post] = posts.as_slice() else {
        bail!("expected one expiry for {table}: {posts:?}")
    };
    complete(requests, post.request_id)?;
    let changes = post.expiry.as_ref().context("missing expiry")?;
    let marker = metadata["properties"][MARKER]
        .as_str()
        .context("absent maintenance marker")?;
    let operation: Value = serde_json::from_str(marker)?;
    ensure!(
        metadata["table-uuid"] == changes.table_uuid
            && window_snapshot(metadata)? == changes.main
            && format!("{:x}", Sha256::digest(marker)) == changes.marker_sha256
    );
    let results = outcomes(log, query)?;
    let result = results
        .iter()
        .find(|r| r["table"] == table)
        .context("missing expiry conclusion")?;
    ensure!(
        result["conclusion"] == "committed"
            && result["operation_id"] == operation["operation_id_hex"]
            && result["planned_removed_snapshots"] == changes.removed_snapshots.len(),
        "unexpected expiry conclusion for {table}: {result}"
    );
    Ok(changes.removed_snapshots.clone())
}
fn terminal(result: &StatementResult, count: u64) -> Result<()> {
    expect_update_count(result, count)?;
    ensure!(
        result.pages >= 2
            && result.update_type.as_deref() == Some("REFRESH MATERIALIZED VIEW")
            && result.rows == [vec![TrinoValue::Integer(i64::try_from(count)?)]],
        "bad original REFRESH result {result:?}"
    );
    Ok(())
}

fn seed(conn: &mut SqlSession, label: &str, properties: &str) -> Result<()> {
    conn.execute(format!(
        "CREATE TABLE {label}_source(region VARCHAR,amount DECIMAL(20,0)) WITH (format_version=3)"
    ))?;
    conn.execute(format!(
        "INSERT INTO {label}_source VALUES ('east',10), ('west',20)"
    ))?;
    conn.execute(format!("CREATE MATERIALIZED VIEW {label}_mv GRACE PERIOD INTERVAL '0' SECOND WHEN STALE FAIL {properties} AS SELECT region, COUNT(*) AS n,SUM(amount) AS total FROM {label}_source GROUP BY region"))?;
    Ok(())
}
fn refresh_sql(label: &str) -> String {
    format!("REFRESH MATERIALIZED VIEW {label}_mv")
}
fn full(conn: &mut SqlSession, on: bool) -> Result<()> {
    conn.execute(format!(
        "SET SESSION {CATALOG}.incremental_refresh_enabled = {}",
        !on
    ))?;
    Ok(())
}
fn verify_rows(conn: &mut SqlSession, label: &str, s: &Value, t: &Value) -> Result<()> {
    let (target, source) = publication_points(summary(s, window_snapshot(s)?)?)?;
    ensure!(window_snapshot(t)? == target && ids(t)?.contains(&target));
    let expected=conn.execute(format!("SELECT region,COUNT(*),SUM(amount) FROM {label}_source FOR VERSION AS OF {source} GROUP BY region ORDER BY region"))?;
    let actual = conn.execute(format!(
        "SELECT region,n,total FROM {label}_mv ORDER BY region"
    ))?;
    ensure!(
        actual.rows == expected.rows,
        "MV differs from the source at {source}: {actual:?} vs {expected:?}"
    );
    Ok(())
}

#[derive(serde::Serialize)]
struct History {
    metadata: Value,
    data: BTreeSet<String>,
    manifests: BTreeSet<String>,
    lists: BTreeSet<String>,
    table_files: BTreeSet<String>,
}
impl History {
    fn capture(c: &ScenarioContext, lake: &Lake<'_>, table: &str) -> Result<Self> {
        let metadata = lake.load(c, table)?;
        let reader = physical_table::TableReader::new(lake.fixture).open(c, "ns", table)?;
        let mut data = BTreeSet::new();
        let mut manifests = BTreeSet::new();
        let mut lists = BTreeSet::new();
        for snapshot in metadata["snapshots"]
            .as_array()
            .context("missing history")?
        {
            let id = snapshot["snapshot-id"]
                .as_i64()
                .context("missing snapshot identity")?;
            lists.insert(
                snapshot["manifest-list"]
                    .as_str()
                    .context("missing manifest list")?
                    .to_owned(),
            );
            manifests.extend(reader.manifests(id)?.into_iter().map(|m| m.manifest_path));
            for (path, file) in reader.files(id)? {
                data.insert(path);
                data.extend(
                    file.deletes
                        .into_iter()
                        .map(|delete| delete.file.file_path().to_owned()),
                );
            }
        }
        let store = lake.fixture.mv_object_store();
        let table_files = store.table_files(
            metadata["location"]
                .as_str()
                .context("missing table location")?,
        )?;
        for path in data.iter().chain(&manifests).chain(&lists) {
            ensure!(table_files.contains(path), "reachable file missing: {path}");
        }

        let current = window_metadata_location(c, lake.rest(), table)?;
        ensure!(
            table_files.contains(&current),
            "missing current metadata {current}: {table_files:?}"
        );
        Ok(Self {
            metadata,
            data,
            manifests,
            lists,
            table_files,
        })
    }
    fn check_files(&self, after: &Self, retain_all: bool, failed: &BTreeSet<String>) -> Result<()> {
        for (old, current) in [
            (&self.data, &after.data),
            (&self.manifests, &after.manifests),
            (&self.lists, &after.lists),
        ] {
            for file in old.difference(current) {
                ensure!(
                    after.table_files.contains(file) == (retain_all || failed.contains(file)),
                    "unexpected physical reclamation for {file}"
                );
            }
        }
        Ok(())
    }
}
fn append(conn: &mut SqlSession, label: &str) -> Result<()> {
    conn.execute(format!("INSERT INTO {label}_source VALUES ('east',7)"))?;
    Ok(())
}
fn properties(delete: bool, max: usize) -> String {
    format!("extra_properties = MAP(ARRAY['{DELETE}','{MAX}'],ARRAY['{delete}','{max}'])")
}
fn rotation(
    c: &ScenarioContext,
    conn: &mut SqlSession,
    lake: &Lake<'_>,
    label: &str,
    delete: bool,
) -> Result<()> {
    seed(conn, label, &format!("WITH ({})", properties(delete, 1)))?;
    conn.execute(refresh_sql(label))?;
    let [s, t] = lake.pair(c, &format!("{label}_mv"))?;
    let initial = lake.load(c, &s)?;
    let state = lake.load(c, &t)?;
    let expected_delete = if delete { "true" } else { "false" };
    ensure!(
        initial["properties"][DELETE] == expected_delete
            && initial["properties"][MAX] == "1"
            && state["properties"][DELETE] == "true"
            && state["properties"][MAX].is_null()
    );
    let location = initial["location"].as_str().context("missing S location")?;
    let store = lake.fixture.mv_object_store();
    let mut versions = vec![window_metadata_location(c, lake.rest(), &s)?];
    let mut records = vec![json!({"metadata":initial,"objects":store.metadata_files(location)?})];
    let mut rotated = true;
    for change in [false, true, false, true] {
        conn.execute(format!(
            "ALTER MATERIALIZED VIEW {label}_mv SET PROPERTIES maintenance_enabled={change}"
        ))?;
        let current = lake.load(c, &s)?;
        let version = window_metadata_location(c, lake.rest(), &s)?;
        let files = store.metadata_files(location)?;
        let log = current["metadata-log"]
            .as_array()
            .context("missing metadata log")?;
        records.push(json!({"metadata":current,"objects":files,"current":version}));
        save(c, label, &json!({"versions":versions,"commits":records}))?;
        ensure!(
            !versions.contains(&version)
                && files.contains(&version)
                && log.len() == 1
                && log[0]["metadata-file"] == versions[versions.len() - 1]
        );
        ensure!(
            current["refs"] == initial["refs"]
                && ids(&initial)? == ids(&current)?
                && current["properties"][MAX] == "1"
                && current["properties"][DELETE] == expected_delete
        );
        for old in &versions[..versions.len() - 1] {
            rotated &= files.contains(old) != delete && store.exists(old)? != delete;
        }
        versions.push(version);
    }
    ensure!(
        rotated,
        "catalog did not honor metadata rotation for {label}, inspect the per-commit listing"
    );
    Ok(())
}

struct Original {
    actor: JoinedSqlResult,
    result: Receiver<StatementResult>,
}
impl Original {
    fn submit(c: &ScenarioContext, conn: &SqlSession, sql: String) -> Self {
        let mut session = conn.clone();
        let deadline = c.deadline();
        let (sender, result) = mpsc::sync_channel(1);
        let actor = spawn_cancellable_sql_actor(move |cancel| {
            let result = run_original_result(&mut session, &sql, deadline, &cancel)?;
            sender
                .send(result)
                .map_err(|_| anyhow::anyhow!("original result receiver exited"))
        });
        Self { actor, result }
    }
    fn finish(self, c: &ScenarioContext) -> Result<StatementResult> {
        self.actor
            .recv_timeout(c.remaining("join original REFRESH")?)??;
        let result = self.result.try_recv()?;
        save(
            c,
            &result.query_id,
            &json!({"query":result.query_id,"pages":result.pages,"count":result.update_count,"terminal":format!("{result:?}")}),
        )?;
        terminal(&result, 2)?;
        Ok(result)
    }
}

fn preparation(log: &str, result: &Value, reason: &str, number: Option<usize>) -> Result<()> {
    let matches = events(log, PREPARED)?
        .into_iter()
        .filter(|r| r["operation_id"] == result["operation_id"])
        .collect::<Vec<_>>();
    let [attempt] = matches.as_slice() else {
        bail!("expected exactly one preparation for {result}: {matches:?}")
    };
    ensure!(
        attempt["attempt"] == 1
            && attempt["reason"] == reason
            && attempt["planned_removed_snapshots"] == number.map_or(json!(""), |n| json!(n)),
        "unexpected preparation for {result}: {attempt}"
    );
    Ok(())
}
fn closed(
    log: &str,
    result: &Value,
    table: &str,
    trace: &Trace,
    old: &History,
    new: &History,
) -> Result<()> {
    ensure!(
        result["table"] == table
            && result["conclusion"] == "no_op"
            && result["planned_removed_snapshots"] == ""
    );
    preparation(log, result, "table_disabled", None)?;
    ensure!(
        expiry(&trace.entry, table).is_empty()
            && new.metadata["properties"][MARKER] == old.metadata["properties"][MARKER]
            && ids(&old.metadata)?.is_subset(&ids(&new.metadata)?)
    );
    let publication=trace.entry.iter().find(|r|matches!(&r.event,Event::Received{mv_commit:Some(m),..} if m.kinds.contains(&RetainedMvCommit::Publication))).context("missing S publication")?;
    let late = trace
        .reads(table)?
        .into_iter()
        .filter(|(id, all)| *id > publication.request_id && *all)
        .collect::<Vec<_>>();
    ensure!(
        late.len() == 1,
        "expected one maintenance load of {table}: {late:?}"
    );
    complete(&trace.entry, late[0].0)?;
    old.check_files(new, true, &BTreeSet::new())
}
