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
//! Cold reads through the real Trino continuation protocol. The writer never
//! contacts the measured FE, workers or proxy.

mod evidence;
#[cfg(test)]
mod tests;

use super::*;
use crate::actors::trino_protocol::TrinoClient;
use crate::scenarios::{connector::ACCEPTANCE_WORKERS, declarations};
use novarocks_cluster_harness::QueryLifecycleStatementObservation;
use novarocks_observation_markers::ObservationAction;
use serde_json::Value;

pub(in crate::scenarios) struct IcebergColdProjection {
    intent: SqlIntentOwner,
    fixture: Mutex<Option<ColdFixture>>,
}

struct ColdFixture {
    rest: ManagedMvRestFixture,
    proxy: Option<DelayedS3Proxy>,
}

impl Default for IcebergColdProjection {
    fn default() -> Self {
        Self {
            intent: SqlIntentOwner::for_large_reads(),
            fixture: Mutex::new(None),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Round {
    Projection,
    RemoteGather,
    Missing,
    Cancel,
    Filter,
    Join,
}

const ROUNDS: [Round; 6] = [
    Round::Projection,
    Round::RemoteGather,
    Round::Missing,
    Round::Cancel,
    Round::Filter,
    Round::Join,
];

impl Round {
    fn table(self) -> &'static str {
        match self {
            Self::Projection => "deleted_rows",
            Self::RemoteGather => "cross_rows",
            Self::Missing => "missing_rows",
            Self::Cancel => "cancel_rows",
            Self::Filter => "filtered_rows",
            Self::Join => "join_left",
        }
    }

    fn held(self) -> bool {
        !matches!(self, Self::Filter | Self::Join)
    }

    fn statement(self, workers: usize) -> StatementSpec {
        let table = format!("{CATALOG}.{NAMESPACE}.{}", self.table());
        let sql = match self {
            Self::Filter => format!("SELECT id FROM {table} WHERE id >= 3"),
            Self::Join => format!(
                "SELECT a.id FROM {table} a JOIN {CATALOG}.{NAMESPACE}.join_right b ON a.id = b.id"
            ),
            _ => format!("SELECT id FROM {table}"),
        };
        let mut observations = Vec::new();
        if self.held() {
            for i in 0..workers {
                for action in [
                    ObservationAction::ReaderMarker,
                    ObservationAction::ExchangeSnapshot,
                ] {
                    observations.push((i, action.as_str(), None));
                }
            }
        }
        StatementSpec {
            sql,
            faults: Vec::new(),
            observations,
        }
    }
}

impl Scenario for IcebergColdProjection {
    fn name(&self) -> &'static str {
        "connector/iceberg-cold-projection"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.read",
            secondary: &["exchange.gather"],
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateMvRest)
            .with_environment(declarations::DOCKER_ENVIRONMENT)
            .with_heavy(declarations::PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "bind cold SQL submissions, split windows and exchange handoffs",
            ))
            .with_observation(ScenarioObservation::DuringExecution(
                "hold all second-manifest GETs from POST through a nonempty page and match both ends of Gather",
            ));
        for path in [
            "tests/system-test-runner/src/scenarios/iceberg_progressive_discovery.rs",
            "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            });
        }
        declaration.owned_inputs.push(OwnedInput {
            path: "tests/system-test-runner/src/scenarios/iceberg_progressive_discovery/cold_projection/evidence.rs".into(),
            kind: InputKind::Member,
        });
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.lock()?;
        ensure!(slot.is_none(), "cold projection fixture launched twice");
        let fixture = slot.insert(ColdFixture {
            rest: ManagedMvRestFixture::start_with_selected_storage(root, deadline)?,
            proxy: None,
        });
        let proxy = fixture.proxy.insert(fixture.rest.delayed_object_proxy()?);
        fixture.rest.static_launch_with_properties(
            &root.join("reader-catalog"),
            CATALOG,
            fixture.rest.rest_uri(),
            proxy.endpoint(),
            source_read_properties(),
        )
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let specs = ROUNDS
            .into_iter()
            .map(|round| round.statement(cluster_size))
            .collect();
        Ok(Some(self.intent.freeze(
            specs,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        context.retain_artifacts();
        let slot = self.lock()?;
        let fixture = slot.as_ref().context("cold projection fixture missing")?;
        let proxy = fixture
            .proxy
            .as_ref()
            .context("cold projection proxy missing")?;
        let objects = prepare(context, &fixture.rest)?;
        ensure!(
            proxy.snapshot().gets == 0,
            "writer preparation reached the cold reader's S3 proxy"
        );
        for (label, location) in &objects {
            for path in object_label_paths(location)? {
                proxy.label_object(&path, label)?;
            }
        }
        save(
            &context.scenario_root().join("objects.json"),
            json!(objects),
        )?;
        for (index, round) in ROUNDS.into_iter().enumerate() {
            let root = context.scenario_root().join(round.table());
            fs::create_dir(&root)?;
            let baseline = resource_baseline(context)?;
            let run = Read {
                round,
                root: &root,
                proxy,
                objects: &objects,
                selected: self.intent.take(index)?,
            };
            let outcome = run.execute(context);
            with_cleanup(
                outcome,
                await_resource_convergence(context, &baseline, round.table()),
            )
            .with_context(|| format!("cold read of {}", round.table()))?;
            context.action(format!("verified cold read of {}", round.table()));
        }
        Ok(())
    }

    // The isolated warehouse owns all objects, including partially created tables.
    fn teardown(&self) -> Result<()> {
        let Some(ColdFixture { mut rest, proxy }) = self.lock()?.take() else {
            return Ok(());
        };
        drop(proxy);
        rest.shutdown()
    }
}

impl IcebergColdProjection {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Option<ColdFixture>>> {
        self.fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("cold projection fixture lock poisoned"))
    }
}

fn save(path: &Path, value: Value) -> Result<()> {
    Ok(fs::write(path, serde_json::to_vec_pretty(&value)?)?)
}

// The Gather fixture writes data directly under an integer p partition.
// Register the wire spellings of '=' without rewriting signed requests.
fn object_label_paths(location: &str) -> Result<Vec<String>> {
    let path = object_path(location)?;
    let mut paths = vec![path.clone()];
    if let Some((directory, file)) = path.rsplit_once('/')
        && let Some((parent, value)) = directory.rsplit_once("/p=")
        && value.parse::<i32>().is_ok()
    {
        for separator in ["%3D", "%3d"] {
            paths.push(format!("{parent}/p{separator}{value}/{file}"));
        }
    }
    Ok(paths)
}

fn prepare(
    context: &ScenarioContext,
    rest: &ManagedMvRestFixture,
) -> Result<BTreeMap<String, String>> {
    let root = context.scenario_root().join("writer-catalog");
    let config = rest.static_launch_at(&root, CATALOG, rest.rest_uri())?;
    let mut peer = context.launch_peer_cluster("writer", config)?;
    let result = (|| {
        let mut session = SqlSession::new(
            peer.sql_user(),
            peer.runtime().fe_trino_port,
            context.deadline(),
        )?;
        session.execute(format!("CREATE SCHEMA {CATALOG}.{NAMESPACE}"))?;
        let mut objects = BTreeMap::new();
        for table in ROUNDS.into_iter().map(Round::table).chain(["join_right"]) {
            let cross = table == Round::RemoteGather.table();
            let paths = if cross {
                // Two partitions in M1. Removing id=2 leaves one row in each.
                populate_table(
                    &mut session,
                    table,
                    "(id BIGINT, p INTEGER) WITH (partitioning = ARRAY['p'])",
                    &["(1, 1), (2, 1), (3, 2)", "(4, 3), (5, 3), (6, 3)"],
                    2,
                    true,
                )?
            } else {
                populate_table(&mut session, table, "(id BIGINT)", PAIRS, 1, true)?
            };
            let manifests = added_paths(
                &mut session,
                table,
                "manifests",
                "path",
                &mut BTreeSet::new(),
            )?;
            let mut expected = ["manifest-0", "manifest-1", "delete-manifest"]
                .map(|key| paths[&format!("{table}-{key}")].clone());
            expected.sort();
            ensure!(
                manifests == expected,
                "DELETE changed data manifests on {table}: {manifests:?}"
            );
            if cross {
                verify_files(&mut session, &paths, &root)?;
            }
            objects.extend(paths);
        }
        Ok(objects)
    })();
    with_cleanup(result, peer.shutdown())
}

fn verify_files(
    session: &mut SqlSession,
    paths: &BTreeMap<String, String>,
    root: &Path,
) -> Result<()> {
    let table = Round::RemoteGather.table();
    let rows = session.execute(format!(
        "SELECT file_path,file_format,record_count,file_size_in_bytes FROM {CATALOG}.{NAMESPACE}.\"{table}$files\" WHERE content = 0"
    ))?.rows;
    let mut files = BTreeMap::new();
    for row in rows {
        let [
            TrinoValue::Text(path),
            TrinoValue::Text(format),
            TrinoValue::Integer(records),
            TrinoValue::Integer(bytes),
        ] = row.as_slice()
        else {
            anyhow::bail!("missing data file geometry: {row:?}")
        };
        // The default Iceberg split target is 128 MiB with minimum weight 0.05.
        ensure!(
            format == "PARQUET" && *bytes > 0 && *bytes <= 128 * 1024 * 1024 / 20,
            "expected one minimum-weight split: {row:?}"
        );
        ensure!(
            files.insert(path.clone(), (*records, *bytes)).is_none(),
            "duplicate data path"
        );
    }
    save(&root.join("gather-files.json"), json!(files))?;
    let records = |key: &str| -> Result<i64> {
        let path = &paths[&format!("{table}-data-{key}")];
        Ok(files
            .get(path)
            .context("original data file was rewritten")?
            .0)
    };
    let mut first = [records("0-0")?, records("0-1")?];
    first.sort();
    ensure!(
        files.len() == 3 && first == [1, 2] && records("1")? == 3,
        "unexpected first/second manifest geometry: {files:?}"
    );
    Ok(())
}

struct Read<'a> {
    round: Round,
    root: &'a Path,
    proxy: &'a DelayedS3Proxy,
    objects: &'a BTreeMap<String, String>,
    selected: SelectedStatement,
}

impl Read<'_> {
    fn execute(&self, context: &mut ScenarioContext) -> Result<()> {
        let deadline = context.deadline();
        let client = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            deadline,
            &self.root.join("http"),
        )?;
        let label = format!("{}-manifest-1", self.round.table());
        let location = &self.objects[&label];
        ensure!(
            self.proxy
                .take_event_log()?
                .iter()
                .all(|event| event.object_id.is_none()),
            "labelled fixture read outside its submission"
        );
        let gate = self
            .round
            .held()
            .then(|| self.proxy.gate_object_gets(&object_path(location)?, &label))
            .transpose()?;
        let mut pages = Pages::default();
        pages.log(self.proxy, json!({"event":"submit","sql":self.selected.sql,"held":gate.is_some(),"second_manifest":label}));
        let mut bound = None;
        let result = (|| {
            let post = client.submit(&self.selected.sql)?;
            pages.next = post.next_uri()?;
            let body = post.assert_success()?;
            pages.id = body["id"]
                .as_str()
                .context("POST omitted query id")?
                .to_owned();
            ensure!(
                pages.next.is_some() && body.get("data").is_none(),
                "expected pending submission"
            );
            let observation = bound.insert(self.selected.arm_client_query(
                context,
                &pages.id,
                &self.selected.sql,
            )?);
            pages.log(self.proxy, json!({"event":"bound","id":pages.id}));
            let mut delivery = None;
            let mut boundary = 0;
            if let Some(gate) = &gate {
                while pages.rows.is_empty() {
                    pages.fetch(&client, self.proxy)?;
                    ensure!(pages.next.is_some(), "statement ended before release");
                }
                check_prefix(&pages.rows)?;
                self.verify_count(context, observation, &mut pages)?;
                self.await_first_files(context)?;
                let before = evidence::observe(
                    context,
                    &self.selected,
                    observation,
                    self.round == Round::RemoteGather,
                    self.root,
                )?;
                if self.round == Round::Cancel {
                    while gate.in_flight() == 0 {
                        poll(context, "an outstanding M2 GET for cancellation")?;
                    }
                }
                pages.log(
                    self.proxy,
                    json!({"event":"prefix","rows":pages.rows,"delivery":before}),
                );
                delivery = Some(before);
                let events = self.proxy.event_log();
                ensure!(
                    events
                        .iter()
                        .all(|event| !is_get(event, &label)
                            || event.kind == DelayedS3EventKind::Arrived),
                    "M2 body GET passed its hold before the page"
                );
                boundary = events.len();
                let decision = match self.round {
                    Round::Missing => "fail",
                    Round::Cancel => "cancel",
                    _ => "release",
                };
                pages.log(self.proxy, json!({"event":decision,"event_boundary":boundary,"in_flight":gate.in_flight()}));
                match self.round {
                    Round::Missing => gate.fail(),
                    Round::Cancel => {
                        ensure!(gate.in_flight() > 0, "M2 request left before DELETE");
                        let deleted = client.delete(pages.active()?)?;
                        ensure!(
                            deleted.status == 204,
                            "DELETE did not cancel the current continuation: {}",
                            deleted.status
                        );
                    }
                    _ => gate.release(),
                }
            }
            let terminal = loop {
                let body = pages.fetch(&client, self.proxy)?;
                if pages.next.is_none() {
                    break body;
                }
            };
            if gate.is_none() {
                self.verify_count(context, observation, &mut pages)?;
            }
            let success = !matches!(self.round, Round::Missing | Round::Cancel);
            self.verify_terminal(context, &pages, &terminal, location)?;
            if let Some(gate) = &gate {
                if self.round == Round::Cancel {
                    pages.log(self.proxy, json!({"event":"release_after_cancellation"}));
                    gate.release();
                }
                let events = self.proxy.event_log();
                let after = &events[boundary..];
                if success {
                    ensure!(
                        complete(after, &label),
                        "missing positive M2 body after release"
                    );
                } else if self.round == Round::Missing {
                    ensure!(
                        after.iter().any(|e| is_get(e, &label)
                            && e.kind == DelayedS3EventKind::ObjectRejected
                            && e.status == Some(404))
                            && !events.iter().any(|e| is_get(e, &label)
                                && e.kind == DelayedS3EventKind::UpstreamStarted),
                        "missing M2 GET escaped the persistent failure"
                    );
                }
            }
            let exit = context
                .handle()
                .await_query_lifecycle_statement_observation(observation, success, deadline)?;
            pages.log(self.proxy, json!({"event":"converged","execution_id":exit.execution_id,"failure":format!("{:?}",exit.failure_fact),"workers":exit.worker_node_executions_converged}));
            ensure!(
                exit.worker_node_executions_converged && (!success || exit.failure_fact.is_none()),
                "original execution did not converge: {exit:?}"
            );
            if let Some(before) = delivery {
                ensure!(
                    exit.execution_id.as_deref() == Some(before.execution.as_str()),
                    "terminal changed execution"
                );
                if self.round == Round::RemoteGather {
                    before.verify_seal(context, self.root)?;
                }
            }
            Ok(())
        })();
        if let Some(gate) = &gate {
            gate.release();
        }
        let cancelled = pages
            .next
            .as_deref()
            .map_or(Ok(()), |uri| client.delete(uri).map(|_| ()));
        let result = with_cleanup(result, cancelled);
        let result = if let Some(observation) = bound {
            with_cleanup(
                result,
                context
                    .handle()
                    .drain_query_lifecycle_statement_binding(&observation, deadline),
            )
        } else {
            result
        };
        let settled = (|| {
            if let Some(gate) = &gate {
                while gate.in_flight() != 0 {
                    poll(context, "settle M2 GETs")?;
                }
                pages.log(self.proxy, json!({"event":"gate_drained"}));
            }
            Ok(())
        })();
        let result = with_cleanup(result, settled);
        let recorded = (|| {
            save(&self.root.join("timeline.json"), json!(pages.timeline))?;
            let events = self.proxy.take_event_log()?;
            let mut rows = event_rows(&events);
            for (row, event) in rows.iter_mut().zip(&events) {
                row["status"] = json!(event.status);
                row["elapsed_millis"] = json!(event.elapsed_millis);
            }
            save(&self.root.join("requests.json"), json!(rows))?;
            let prefix = format!("{}-", self.round.table());
            ensure!(
                events
                    .iter()
                    .filter_map(|event| event.object_id.as_deref())
                    .all(|label| label.starts_with(&prefix)
                        || (self.round == Round::Join && label.starts_with("join_right-"))),
                "observed another round's labelled object during the cold query"
            );
            ensure!(
                self.proxy.snapshot().event_overflow == 0,
                "incomplete proxy evidence"
            );
            Ok(())
        })();
        with_cleanup(result, recorded)?;
        if self.round == Round::Cancel {
            let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
            let rows = crate::actors::sql::integer_column(&session.execute("SELECT 1")?)?;
            ensure!(rows == [1], "post-cancel probe returned {rows:?}");
        }
        Ok(())
    }

    fn await_first_files(&self, context: &ScenarioContext) -> Result<()> {
        let table = self.round.table();
        let manifest = format!("{table}-manifest-0");
        let first = format!("{table}-data-0");
        let labels = self
            .objects
            .keys()
            .filter(|label| label.starts_with(&first))
            .collect::<Vec<_>>();
        ensure!(
            labels.len()
                == if self.round == Round::RemoteGather {
                    2
                } else {
                    1
                },
            "missing original M1 file labels"
        );
        // Either worker can produce the first page. Leave the gate held while
        // the other completes its own read, independent of delivery order.
        loop {
            let events = self.proxy.event_log();
            if complete(&events, &manifest) && labels.iter().all(|label| complete(&events, label)) {
                return Ok(());
            }
            poll(context, "complete M1 and its data reads")?;
        }
    }

    fn verify_count(
        &self,
        context: &mut ScenarioContext,
        observation: &QueryLifecycleStatementObservation,
        pages: &mut Pages,
    ) -> Result<()> {
        let count = context
            .handle()
            .statement_planned_statistics_requests(observation, self.selected.deadline)?;
        pages.log(
            self.proxy,
            json!({"event":"planned","statistics_requests":count}),
        );
        ensure!(
            (count > 0) == (self.round == Round::Join),
            "unexpected count of statistics requests for {}: {count}",
            self.selected.sql
        );
        Ok(())
    }

    fn verify_terminal(
        &self,
        context: &mut ScenarioContext,
        pages: &Pages,
        body: &Value,
        m2: &str,
    ) -> Result<()> {
        let error = &body["error"];
        let state = &body["stats"]["state"];
        match self.round {
            Round::Missing => {
                check_prefix(&pages.rows)?;
                ensure!(
                    state == "FAILED"
                        && error["message"]
                            .as_str()
                            .is_some_and(|s| s.contains("[query.execution.dependency]")),
                    "lost manifest did not fail with the dependency error: {error}"
                );
                let public = body.to_string();
                for location in self.objects.values() {
                    let name = location
                        .rsplit('/')
                        .next()
                        .context("missing object filename")?;
                    ensure!(
                        !public.contains(name),
                        "the terminal leaked a storage object name"
                    );
                }
                let name = m2.rsplit('/').next().context("missing M2 filename")?;
                ensure!(
                    context.handle().fe_log_contents()?.lines().any(|line| line
                        .contains("The connector could not enumerate splits")
                        && line.contains(name)),
                    "FE did not preserve the original M2 failure"
                );
            }
            Round::Cancel => {
                check_prefix(&pages.rows)?;
                ensure!(
                    state == "FAILED"
                        && error["errorCode"] == 3
                        && error["errorName"] == "USER_CANCELED"
                        && error["errorType"] == "USER_ERROR",
                    "expected the original client cancellation: {error}"
                );
            }
            _ => {
                ensure!(
                    state == "FINISHED" && error.is_null(),
                    "expected success: state={state}, error={error}"
                );
                let mut rows = pages.rows.clone();
                rows.sort_unstable();
                let expected: &[i64] = if self.round == Round::Filter {
                    &[3, 4, 5, 6]
                } else {
                    &[1, 3, 4, 5, 6]
                };
                ensure!(
                    rows == expected,
                    "unexpected final bag for {}: {rows:?}",
                    self.selected.sql
                );
            }
        }
        Ok(())
    }
}

fn poll(context: &ScenarioContext, reason: &str) -> Result<()> {
    thread::sleep(context.remaining(reason)?.min(Duration::from_millis(10)));
    Ok(())
}

fn is_get(event: &DelayedS3Event, label: &str) -> bool {
    event.method == Method::GET && event.object_id.as_deref() == Some(label)
}

fn complete(events: &[DelayedS3Event], label: &str) -> bool {
    events.iter().any(|event| {
        is_get(event, label)
            && event.kind == DelayedS3EventKind::BodyComplete
            && matches!(event.status, Some(200 | 206))
            && event.bytes > 0
    })
}

fn check_prefix(values: &[i64]) -> Result<()> {
    let mut rows = values.to_vec();
    rows.sort_unstable();
    ensure!(
        matches!(rows.as_slice(), [1] | [3] | [1, 3]),
        "invalid rows while M2 is held: {rows:?}"
    );
    Ok(())
}

#[derive(Default)]
struct Pages {
    id: String,
    next: Option<String>,
    by_token: BTreeMap<u64, Vec<i64>>,
    rows: Vec<i64>,
    timeline: Vec<Value>,
}

impl Pages {
    fn log(&mut self, proxy: &DelayedS3Proxy, mut value: Value) {
        value["elapsed_millis"] = json!(proxy.elapsed_millis());
        self.timeline.push(value);
    }

    fn active(&self) -> Result<&str> {
        self.next
            .as_deref()
            .context("expected an active continuation")
    }

    fn fetch(&mut self, client: &TrinoClient, proxy: &DelayedS3Proxy) -> Result<Value> {
        let uri = self.active()?;
        let url = reqwest::Url::parse(uri)?;
        let parts = url
            .path_segments()
            .context("expected continuation path")?
            .collect::<Vec<_>>();
        let ["v1", "statement", "executing", id, _, token] = parts.as_slice() else {
            anyhow::bail!("unexpected continuation path")
        };
        ensure!(*id == self.id, "continuation changed query id");
        let token = token.parse::<u64>()?;
        let response = client.get(uri)?;
        ensure!(
            response.status == 200,
            "continuation HTTP status {}",
            response.status
        );
        let body = response.json()?;
        self.next = response.next_uri()?;
        ensure!(
            body["id"] == self.id && (self.next.is_none() || body.get("error").is_none()),
            "unexpected query identity or nonterminal error"
        );
        let fresh = self.consume(token, &body)?;
        self.log(proxy, json!({"event":"page","token":token,"fresh":fresh,"rows":self.by_token[&token],"terminal":self.next.is_none(),"state":body["stats"]["state"]}));
        Ok(body)
    }

    fn consume(&mut self, token: u64, body: &Value) -> Result<bool> {
        let mut data = Vec::new();
        if let Some(values) = body.get("data") {
            for row in values.as_array().context("expected a Trino row array")? {
                let [cell] = row.as_array().context("expected a row")?.as_slice() else {
                    anyhow::bail!("expected one column")
                };
                data.push(cell.as_i64().context("expected a BIGINT result")?);
            }
        }
        if let Some(previous) = self.by_token.get(&token) {
            ensure!(previous == &data, "replay changed result rows");
            return Ok(false);
        }
        self.rows.extend_from_slice(&data);
        self.by_token.insert(token, data);
        Ok(true)
    }
}
