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

//! Real stock REST functional metadata acceptance retains its private preparation owner.
use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::declarations::{CONNECTOR_FIXTURE, DOCKER_ENVIRONMENT};
use super::listing::{
    join_listing_client, listing_count, listing_plan, listing_sql, listing_views,
    listing_with_cleanup, record_listing_phase,
};
use super::mv_recovery::control_plan::{await_first_scan_hold, verify_first_scan_hold};
use super::mv_uea7::ManagedMvRestFixture;
use crate::actors::sql::SqlSession;
use crate::scenario::ScenarioFixture;
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, sync_channel};
use std::sync::{Arc, Barrier, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const WINDOW: Duration = Duration::from_secs(1800);

fn repo() -> Result<PathBuf> {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .context("resolve real REST CL repository")
}

fn hash(path: &Path) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(std::fs::read(path)?)))
}

fn write_json(path: &Path, value: &Value) -> Result<()> {
    std::fs::write(path, serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

struct ChildOwner(Option<Child>);
impl Drop for ChildOwner {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn timed<T>(
    root: &Path,
    phase: &str,
    deadline: Instant,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let start = Instant::now();
    let result = operation();
    let end = Instant::now();
    let saved = write_json(
        &root.join(format!("real-rest-{phase}-timing.json")),
        &json!({
            "phase": phase, "success": result.is_ok(),
            "elapsed_ms": end.duration_since(start).as_millis(),
            "remaining_ms": deadline.saturating_duration_since(end).as_millis(),
            "deadline_elapsed": end >= deadline,
        }),
    );
    listing_with_cleanup(result, saved)
}

/// Keep the original observed private owner even across helper restarts.
struct ProducerFreeze {
    path: PathBuf,
    sha256: String,
    document: Value,
}

impl ProducerFreeze {
    fn check_receipt(&self, receipt: &Value, binding: &str) -> Result<()> {
        ensure!(
            receipt["source"] == self.document["source"]
                && receipt[binding] == self.document["binding"],
            "real REST receipt differs from the original private image or owner"
        );
        Ok(())
    }
}

fn producer(
    root: &Path,
    freeze: &ProducerFreeze,
    phase: &str,
    previous: Option<&Path>,
    scenario_deadline: Instant,
) -> Result<()> {
    timed(root, phase, scenario_deadline, || {
        run_producer(root, &freeze.path, phase, previous, scenario_deadline)?;
        let state = match phase {
            "preflight" => "PREFLIGHT_PASS",
            "bulk" => "READY",
            "verify-after-drop" => "VERIFICATION_PASS",
            _ => anyhow::bail!("unknown real REST producer phase"),
        };
        let receipt: Value =
            serde_json::from_reader(File::open(root.join(phase).join(format!("{state}.json")))?)?;
        ensure!(
            receipt["state"] == state && receipt["freeze_sha256"] == freeze.sha256,
            "real REST {phase} did not publish a receipt for this preparation"
        );
        freeze.check_receipt(&receipt, "binding")
    })
}

/// A helper process has no service lifecycle authority. The existing private
/// fixture remains the only owner of its Docker project and data locations.
fn run_producer(
    root: &Path,
    freeze: &Path,
    phase: &str,
    previous: Option<&Path>,
    scenario_deadline: Instant,
) -> Result<()> {
    crate::scenario::check_scenario_deadline(scenario_deadline)?;
    let repository = repo()?;
    let output = root.join(phase);
    let log = File::create(root.join(format!("producer-{phase}.log")))?;
    let mut command = Command::new("python3");
    command
        .current_dir(&repository)
        .arg(repository.join("tests/system-test-runner/tools/prepare_real_rest_cl.py"))
        .args(["--freeze"])
        .arg(freeze)
        .args(["--phase", phase, "--output"])
        .arg(&output)
        .arg("--owner-work-deadline-unix-ms")
        .arg(
            SystemTime::now()
                .checked_add(scenario_deadline.saturating_duration_since(Instant::now()))
                .context("original real REST owner deadline overflow")?
                .duration_since(UNIX_EPOCH)?
                .as_millis()
                .to_string(),
        )
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
    if let Some(previous) = previous {
        command
            .arg(if phase == "bulk" {
                "--preflight-receipt"
            } else {
                "--ready-receipt"
            })
            .arg(previous);
    }
    let mut owner = ChildOwner(Some(
        command
            .spawn()
            .context("start real REST metadata producer")?,
    ));
    let child = owner
        .0
        .as_mut()
        .context("metadata producer owner missing")?;
    // The helper enforces 300s/7200s absolute operation deadlines. This
    // independent exit watchdog permits only five seconds for process exit.
    let deadline = (Instant::now()
        + Duration::from_secs(if phase == "preflight" { 305 } else { 7205 }))
    .min(scenario_deadline + Duration::from_secs(5));
    loop {
        if let Some(status) = child.try_wait()? {
            ensure!(
                status.success(),
                "real REST external {phase} failed; inspect its safe producer audit"
            );
            return Ok(());
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            anyhow::bail!("real REST external {phase} process exceeded its exit deadline");
        }
        thread::sleep(Duration::from_millis(100));
    }
}

struct Observer {
    child: Child,
    input: ChildStdin,
    replies: Option<Receiver<Result<Value>>>,
    reader: Option<JoinHandle<()>>,
    uri: String,
    stopped_receipt: PathBuf,
}

impl Observer {
    fn start(root: &Path, producer_freeze: &ProducerFreeze) -> Result<Self> {
        let repository = repo()?;
        let script = repository
            .join("tests/system-test-runner/fixtures/mem-1-m07/scripts/observe_real_rest_cl.py");
        let producer_script =
            repository.join("tests/system-test-runner/tools/prepare_real_rest_cl.py");
        let freeze = root.join("observer-freeze-bound.json");
        write_json(
            &freeze,
            &json!({
                "schema_version":1,"frozen_before_execution":true,"observer_sha256":hash(&script)?,
                "producer_path":producer_script,"producer_sha256":hash(&producer_script)?,
                "producer_freeze_path":producer_freeze.path,"producer_freeze_sha256":producer_freeze.sha256,
                "bounds":{"max_observers":256,"max_request_bytes":65536,"max_response_bytes":16777216,
                    "max_decoded_json_bytes":16777216,"max_header_bytes":65536,"max_header_fields":100,
                    "request_absolute_deadline_seconds":30}
            }),
        )?;
        let log = File::create(root.join("observer-process.log"))?;
        let child = Command::new("python3")
            .current_dir(repository)
            .arg(script)
            .arg("--freeze")
            .arg(&freeze)
            .arg("--output")
            .arg(root.join("observer"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log)
            .spawn()?;
        let mut spawn_owner = ChildOwner(Some(child));
        let child = spawn_owner
            .0
            .as_mut()
            .context("observer process owner missing")?;
        let input = child.stdin.take().context("observer stdin missing")?;
        let output = child.stdout.take().context("observer stdout missing")?;
        let (sent, replies) = sync_channel(1);
        let reader = thread::spawn(move || {
            let mut output = BufReader::new(output);
            loop {
                let mut line = Vec::new();
                let result = (&mut output).take(65537).read_until(b'\n', &mut line);
                let parsed = match result {
                    Ok(0) => break,
                    Ok(_) if line.len() <= 65536 && line.last() == Some(&b'\n') => {
                        serde_json::from_slice(&line).context("invalid observer control JSON")
                    }
                    _ => Err(anyhow::anyhow!(
                        "observer control output exceeds the fixed bound"
                    )),
                };
                if sent.send(parsed).is_err() {
                    break;
                }
            }
        });
        let child = spawn_owner
            .0
            .take()
            .context("observer process owner missing")?;
        let mut owner = Self {
            child,
            input,
            replies: Some(replies),
            reader: Some(reader),
            uri: String::new(),
            stopped_receipt: root.join("observer-stopped.json"),
        };
        let bound = owner.receive(Duration::from_secs(5))?;
        ensure!(
            bound["state"] == "OBSERVER_BOUND",
            "actual REST observer did not bind"
        );
        producer_freeze.check_receipt(&bound, "downstream_binding")?;
        owner.uri = bound["observer_uri"]
            .as_str()
            .context("observer endpoint missing")?
            .to_owned();
        Ok(owner)
    }

    fn receive(&mut self, timeout: Duration) -> Result<Value> {
        self.replies
            .as_ref()
            .context("observer control was closed")?
            .recv_timeout(timeout)
            .context("observer control response deadline")?
    }

    fn command(&mut self, value: &Value) -> Result<Value> {
        self.input.write_all(&serde_json::to_vec(value)?)?;
        self.input.write_all(b"\n")?;
        self.input.flush()?;
        self.receive(Duration::from_secs(1))
    }

    fn snapshot(&mut self) -> Result<Value> {
        let value = self.command(&json!({"command":"snapshot"}))?;
        ensure!(
            value["command"] == "snapshot" && value["audit"].is_object(),
            "observer snapshot refused"
        );
        Ok(value["audit"].clone())
    }

    fn reset(&mut self, phase: &str) -> Result<()> {
        let value = self.command(&json!({"command":"reset","phase":phase}))?;
        ensure!(
            value["command"] == "reset"
                && value["state"] == "OPEN"
                && value["previous"]["valid_observation"] == true
                && value["previous"]["lifetime_failures"].as_u64() == Some(0)
                && value["current"]["phase"] == phase,
            "observer phase reset lacks valid prior traffic or confirmed transport quiescence"
        );
        Ok(())
    }

    fn quiesce_until(&mut self, deadline: Instant) -> Result<Value> {
        ensure!(
            Instant::now() < deadline,
            "observer quiescence original deadline expired"
        );
        self.input.write_all(b"{\"command\":\"quiesce\"}\n")?;
        self.input.flush()?;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .context("observer quiescence original deadline expired")?;
        let value = self.receive(remaining.min(Duration::from_secs(35)))?;
        ensure!(
            Instant::now() < deadline,
            "observer quiescence completed after its original deadline"
        );
        ensure!(
            value["command"] == "quiesce"
                && value["state"] == "QUIESCENT"
                && value["audit"].is_object(),
            "observer did not confirm actual transport and handler quiescence"
        );
        Ok(value["audit"].clone())
    }

    fn stop(&mut self) -> Result<()> {
        self.input.write_all(b"{\"command\":\"stop\"}\n")?;
        self.input.flush()?;
        let value = self.receive(Duration::from_secs(35))?;
        // Preserve the original observation independently of physical exit.
        // Even an invalid audit must not bypass the original wait/join path.
        let saved_audit = write_json(&self.stopped_receipt, &value);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = self.child.try_wait()? {
                drop(self.replies.take());
                let reader_joined = self
                    .reader
                    .take()
                    .is_none_or(|reader| reader.join().is_ok());
                write_json(
                    &self.stopped_receipt.with_file_name("observer-exit.json"),
                    &json!({"child_pid":self.child.id(), "status":status.to_string(),
                        "exit_code":status.code(), "success":status.success(), "reader_joined":reader_joined}),
                )?;
                saved_audit?;
                ensure!(reader_joined, "observer output owner panicked");
                ensure!(
                    value["state"] == "OBSERVER_STOPPED"
                        && value["audit"]["valid_observation"] == true,
                    "observer shutdown did not retain a valid actual traffic audit"
                );
                ensure!(status.success(), "observer process exited with a failure");
                ensure!(
                    idle(&value["audit"])
                        && value["audit"]["active_connections"].as_u64() == Some(0)
                        && value["audit"]["active_upstream_connections"].as_u64() == Some(0),
                    "observer stopped before actual socket/request exit"
                );
                return Ok(());
            }
            ensure!(
                Instant::now() < deadline,
                "observer process did not exit after its final receipt"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        drop(self.replies.take());
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

struct PreparedListing {
    fixture: ManagedMvRestFixture,
    observer: Observer,
    producer_freeze: ProducerFreeze,
    preparation_root: PathBuf,
    catalog_sql: String,
    deadline: Option<Instant>,
    scenario_deadline: Instant,
}

impl PreparedListing {
    fn start(root: &Path, scenario_deadline: Instant) -> Result<(Self, ScenarioLaunchConfig)> {
        let mut fixture = ManagedMvRestFixture::start_stock_unbound(root, scenario_deadline)?;
        let prepared = (|| -> Result<_> {
            let preparation_root = root.join("real-rest-preparation");
            std::fs::create_dir(&preparation_root)?;
            let preparation_root = preparation_root.canonicalize()?;
            let rest = fixture.rest_fixture()?;
            let endpoints = rest.endpoints();
            let runtime = rest.runtime_identity()?;
            let image = runtime
                .images
                .get("rest")
                .context("private REST image was not observed")?;
            let mut binding = json!({
                "owner_mode":"task-private",
                "fixture_id":rest.fixture_id()?,
                "compose_project":endpoints.compose_project,
                "rest_uri":endpoints.rest_uri,
                "warehouse":endpoints.rest_warehouse,
                "server_default_warehouse":endpoints.rest_warehouse,
                "rest_image_id":image.image_id,
                "rest_image_reference":image.image_reference,
                "rest_image_platform":image.platform,
            });
            let owner_receipt = preparation_root.join("private-rest-receipt.json");
            write_json(&owner_receipt, &binding)?;
            binding["owner_receipt_path"] = json!(owner_receipt);
            binding["owner_receipt_sha256"] = json!(hash(&owner_receipt)?);
            let mut freeze: Value = serde_json::from_str(include_str!(
                "../../fixtures/mem-1-m07/real-rest-cl-producer-template-v1.json"
            ))?;
            freeze["frozen_before_execution"] = json!(true);
            freeze["binding"] = binding;
            freeze["source"] = serde_json::to_value(image)?;
            let path = preparation_root.join("producer-freeze-bound.json");
            write_json(&path, &freeze)?;
            let producer_freeze = ProducerFreeze {
                sha256: hash(&path)?,
                path,
                document: freeze,
            };
            producer(
                &preparation_root,
                &producer_freeze,
                "preflight",
                None,
                scenario_deadline,
            )?;
            let preflight = preparation_root.join("preflight/PREFLIGHT_PASS.json");
            producer(
                &preparation_root,
                &producer_freeze,
                "bulk",
                Some(&preflight),
                scenario_deadline,
            )?;
            let mut observer = Observer::start(&preparation_root, &producer_freeze)?;
            let mut launch = fixture.static_launch(root, "cl_normal", &observer.uri)?;
            let catalog_sql = "USE cl_normal.information_schema".to_owned();
            std::fs::write(preparation_root.join("actual-catalog.sql"), &catalog_sql)?;
            let deadline = scenario_deadline.min(Instant::now() + WINDOW);
            observer.reset("catalog_startup_and_admission")?;
            launch.startup_deadline = Some(deadline);
            Ok((
                observer,
                producer_freeze,
                preparation_root,
                catalog_sql,
                deadline,
                launch,
            ))
        })();
        match prepared {
            Ok((observer, producer_freeze, preparation_root, catalog_sql, deadline, launch)) => {
                Ok((
                    Self {
                        fixture,
                        observer,
                        producer_freeze,
                        preparation_root,
                        catalog_sql,
                        deadline: Some(deadline),
                        scenario_deadline,
                    },
                    launch,
                ))
            }
            Err(error) => {
                // Surface cleanup failures even before the runner owns this
                // fixture. Drop remains the final fallback for exact owners.
                if let Err(cleanup) = fixture.shutdown() {
                    return Err(anyhow::anyhow!(
                        "real REST preparation failed: {error:#}; private fixture cleanup failed: {cleanup:#}"
                    ));
                }
                Err(error)
            }
        }
    }
}

fn idle(audit: &Value) -> bool {
    [
        "active_http_requests",
        "active_requests",
        "active_upstream_requests",
        "active_upstream_listings",
    ]
    .iter()
    .all(|field| audit[*field].as_u64() == Some(0))
}

fn work_drained(audit: &Value) -> bool {
    [
        "active_requests",
        "active_upstream_requests",
        "active_upstream_listings",
    ]
    .iter()
    .all(|field| audit[*field].as_u64() == Some(0))
}

fn actual_count(audit: &Value, field: &str) -> Result<u64> {
    audit["counters"][field]
        .as_u64()
        .context("actual REST counter missing")
}

fn route_attempts(audit: &Value, route: &str) -> Result<u64> {
    let routes = audit["routes"]
        .as_object()
        .context("actual REST route counters missing")?;
    match routes.get(route) {
        Some(value) => value.as_u64().context("invalid actual REST route counter"),
        None => Ok(0),
    }
}

// The observer writes in completion order. Compare the request sequences
// assigned on admission, even when the two transports complete out of order.
fn drop_inventory_evidence(audit: &Value, ledger: impl BufRead) -> Result<Value> {
    let generation = audit["generation"]
        .as_u64()
        .context("DROP generation missing")?;
    ensure!(audit["phase"] == "drop_success", "unexpected DROP phase");
    let routes = ["list_views", "list_tables"];
    for route in routes {
        ensure!(
            route_attempts(audit, route)? == 1,
            "DROP requires one actual {route} request"
        );
    }
    let empty_query = format!("{:x}", Sha256::digest(b""));
    let mut inventory = serde_json::Map::new();
    let mut mutations = 0;
    let mut first_mutation: Option<u64> = None;
    for line in ledger.lines() {
        let record: Value = serde_json::from_str(&line?)?;
        if record["event"] != "request"
            || record["phase"] != audit["phase"]
            || record["generation"].as_u64() != Some(generation)
        {
            continue;
        }
        let sequence = record["sequence"]
            .as_u64()
            .context("DROP request sequence missing")?;
        let method = record["method"]
            .as_str()
            .context("DROP request method missing")?;
        if matches!(method, "POST" | "PUT" | "PATCH" | "DELETE") {
            mutations += 1;
            first_mutation = Some(first_mutation.map_or(sequence, |prior| prior.min(sequence)));
        }
        let route = record["route"]
            .as_str()
            .context("DROP request route missing")?;
        if routes.contains(&route) {
            let listing = &record["listing"];
            ensure!(
                method == "GET"
                    && record["status"] == 200
                    && listing["names"] == 512
                    && listing["next_token_present"] == false
                    && listing["query_sha256"] == empty_query,
                "DROP requires a complete unpaged {route} response: {record}"
            );
            ensure!(
                inventory.insert(route.to_owned(), record).is_none(),
                "duplicate DROP inventory"
            );
        }
    }
    let first = first_mutation.context("DROP mutation request missing")?;
    ensure!(
        mutations == actual_count(audit, "mutations")?,
        "incomplete DROP mutation ledger"
    );
    for route in routes {
        ensure!(
            inventory
                .get(route)
                .and_then(|r| r["sequence"].as_u64())
                .is_some_and(|seq| seq < first),
            "DROP lacks a complete {route} request before the first mutation"
        );
    }
    Ok(json!({"requests":inventory, "first_mutation_sequence":first}))
}

fn phase_work_matches(audit: &Value, expected_loads: Option<u64>) -> Result<bool> {
    ensure!(
        audit["valid_observation"] == true,
        "actual REST observation was tainted"
    );
    ensure!(
        actual_count(audit, "listing_active_peak")? <= 8,
        "actual catalog listing exceeded eight concurrent requests"
    );
    let loads = actual_count(audit, "metadata_loads")?;
    if expected_loads == Some(0) {
        ensure!(
            route_attempts(audit, "load_tables")? == 0
                && route_attempts(audit, "load_views")? == 0
                && actual_count(audit, "metadata_load_attempts")? == 0,
            "actual REST received an unexpected metadata load attempt"
        );
    }
    if let Some(expected) = expected_loads {
        ensure!(
            loads <= expected,
            "actual REST received more metadata loads than expected"
        );
    }
    Ok(expected_loads.is_none_or(|expected| loads == expected))
}

fn finish_phase_result(
    outcome: Result<Value>,
    audit: Result<Value>,
    failures: Vec<String>,
) -> Result<Value> {
    let result = match (outcome, audit) {
        (Ok(sql), Ok(connector)) => Ok(json!({"sql":sql,"connector":connector})),
        (Err(primary), Ok(_)) => Err(primary.context("SQL phase failed")),
        (Ok(_), Err(observer)) => Err(observer.context("observer quiescence failed")),
        (Err(primary), Err(observer)) => listing_with_cleanup(
            Err(primary.context("SQL phase failed")),
            Err(observer.context("observer quiescence failed")),
        ),
    };
    let receipts = if failures.is_empty() {
        Ok(())
    } else {
        Err(anyhow::anyhow!(failures.join("; ")))
    };
    listing_with_cleanup(result, receipts)
}

impl PreparedListing {
    fn phase_deadline(&self, timeout: Duration) -> Result<Instant> {
        Ok(self
            .deadline
            .context("acceptance deadline missing")?
            .min(Instant::now() + timeout))
    }

    fn await_idle(&mut self, deadline: Instant, expected_loads: Option<u64>) -> Result<Value> {
        self.await_observation(deadline, expected_loads, idle)
    }

    fn await_observation(
        &mut self,
        deadline: Instant,
        expected_loads: Option<u64>,
        drained: fn(&Value) -> bool,
    ) -> Result<Value> {
        let mut previous_match = false;
        loop {
            ensure!(
                Instant::now() < deadline,
                "actual REST acceptance deadline expired"
            );
            let audit = self.observer.snapshot()?;
            let matches = phase_work_matches(&audit, expected_loads)? && drained(&audit);
            if matches && previous_match {
                ensure!(
                    Instant::now() < deadline,
                    "actual REST acceptance deadline expired"
                );
                return Ok(audit);
            }
            ensure!(
                Instant::now() < deadline,
                "actual REST phase did not reach its frozen idle condition"
            );
            previous_match = matches;
            thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(100)),
            );
        }
    }

    fn phase(
        &mut self,
        phase: &str,
        timeout: Duration,
        expected_loads: Option<u64>,
        operation: impl FnOnce() -> Result<Value>,
    ) -> Result<Value> {
        let pre_deadline = self.phase_deadline(timeout)?;
        let pre_audit = self.observer.quiesce_until(pre_deadline)?;
        ensure!(
            idle(&pre_audit),
            "observer pre-phase quiescence was not idle"
        );
        write_json(
            &self
                .preparation_root
                .join(format!("native-{phase}-prequiescent.json")),
            &pre_audit,
        )?;
        self.await_idle(pre_deadline, None)?;
        self.observer.reset(phase)?;
        let outcome = operation();
        // SQL retains its existing timeout. All post-SQL drain and physical
        // quiescence consume one original backend post-phase deadline.
        let post_deadline = self.phase_deadline(timeout)?;
        let immediate = self.observer.snapshot();
        let sql_error = outcome.as_ref().err().map(|error| format!("{error:#}"));
        let observer_error = immediate.as_ref().err().map(|error| format!("{error:#}"));
        let saved = write_json(
            &self
                .preparation_root
                .join(format!("native-{phase}-immediate.json")),
            &json!({"sql_outcome":if outcome.is_ok() {"passed"} else {"failed"},
                "sql":outcome.as_ref().ok(),"sql_error":sql_error,
                "connector":immediate.as_ref().ok(),"observer_error":observer_error}),
        );
        let mut failures = Vec::new();
        if let Err(error) = saved {
            failures.push(format!("immediate receipt failed: {error:#}"));
        }
        if let Err(error) = immediate {
            failures.push(format!("immediate observer snapshot failed: {error:#}"));
        }
        if outcome.is_ok() {
            // Observe drained work and the expected metadata loads twice
            // before closing and joining the original transports.
            if let Err(error) = self.await_observation(post_deadline, expected_loads, work_drained)
            {
                failures.push(format!("observer work drain failed: {error:#}"));
            }
        }
        // Attempt actual transport close/handler join even after SQL, snapshot,
        // receipt or drain failure; none of those errors can skip retirement.
        let quiesced = self.observer.quiesce_until(post_deadline);
        let saved_quiescence = write_json(
            &self
                .preparation_root
                .join(format!("native-{phase}-quiescent.json")),
            &json!({"state":if quiesced.is_ok() {"QUIESCENT"} else {"NOT_CONFIRMED"},
                "audit":quiesced.as_ref().ok(),
                "error":quiesced.as_ref().err().map(|error|format!("{error:#}"))}),
        );
        if let Err(error) = saved_quiescence {
            failures.push(format!("quiescence receipt failed: {error:#}"));
        }
        let final_expected = if outcome.is_ok() {
            expected_loads
        } else {
            None
        };
        let audit = quiesced.and_then(|audit| {
            ensure!(idle(&audit), "observer quiescence retained live owners");
            ensure!(
                phase_work_matches(&audit, final_expected)?,
                "actual REST quiescent phase omitted expected metadata loads"
            );
            ensure!(
                Instant::now() < post_deadline,
                "actual REST acceptance deadline expired after quiescence"
            );
            // Keep the original two matching four-counter observations after
            // the stronger physical close/join receipt, on the same deadline.
            self.await_idle(post_deadline, final_expected)
        });
        if outcome.is_ok()
            && let Ok(value) = &audit
            && let Err(error) = write_json(
                &self
                    .preparation_root
                    .join(format!("native-{phase}-idle.json")),
                value,
            )
        {
            failures.push(format!("idle receipt failed: {error:#}"));
        }
        finish_phase_result(outcome, audit, failures)
    }
}

#[derive(Default)]
pub struct RealRestListing {
    fixture: Mutex<Option<PreparedListing>>,
}

impl Scenario for RealRestListing {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.listing")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        let mut declaration = crate::scenario::ScenarioDeclaration::member(file!())
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_programs(&["python3"])
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(CONNECTOR_FIXTURE)
            .with_observation(crate::scenario::ScenarioObservation::Prelaunch(
                "Hold the first MV index scan through the original FE exit",
            ))
            .with_observation(crate::scenario::ScenarioObservation::DuringExecution("observed private REST image ID and platform, live listing windows and independent remainder verification"));
        declaration.owned_inputs.extend([
            "tests/system-test-runner/tools/prepare_real_rest_cl.py",
            "tests/system-test-runner/fixtures/mem-1-m07/scripts/observe_real_rest_cl.py",
            "tests/system-test-runner/fixtures/mem-1-m07/inputs/cl-listing-freeze-v3.json",
            "tests/system-test-runner/fixtures/mem-1-m07/real-rest-cl-producer-template-v1.json",
            "tests/system-test-runner/fixtures/mem-1-m07/inputs/real-rest-cl-native-freeze-v1.json",
        ].map(|path| novarocks_test_functional_catalog::OwnedInput {
            path: path.into(),
            kind: novarocks_test_functional_catalog::InputKind::Member,
        }));
        declaration
    }

    fn name(&self) -> &'static str {
        "catalog/real-rest-listing"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config_until(
        &self,
        root: &Path,
        scenario_deadline: Instant,
    ) -> Result<ScenarioLaunchConfig> {
        crate::scenario::check_scenario_deadline(scenario_deadline)?;
        let (prepared, launch) = timed(root, "preparation", scenario_deadline, || {
            PreparedListing::start(root, scenario_deadline)
        })?;
        let mut owner = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("real REST fixture lock poisoned"))?;
        ensure!(
            owner.is_none(),
            "real REST fixture already owns a private instance"
        );
        *owner = Some(prepared);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        listing_plan(scenario_root, Self::FIRST_SCAN, cluster_size, deadline)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let deadline = context.deadline();
        let root = context.scenario_root().to_path_buf();
        let foreground = timed(&root, "foreground", deadline, || {
            await_first_scan_hold(context, Self::FIRST_SCAN)?;
            self.foreground(context)
        });

        // Closing the controls first could let a new connection taint the
        // quiescent observer. SIGTERM cancels the wait on the original FE.
        let drained = timed(&root, "fe-exit", deadline, || {
            let signal = context.handle().begin_fe_drain();
            let exit = context.handle().wait_fe_exit_until(deadline);
            listing_with_cleanup(signal, exit)
        });
        let barrier = verify_first_scan_hold(context, Self::FIRST_SCAN);
        let observer = self.verify_final_observer(foreground.as_ref().ok());
        let cleanup = listing_with_cleanup(drained, listing_with_cleanup(barrier, observer));
        listing_with_cleanup(foreground, cleanup)?;
        context.remaining("confirm real REST FE exit")?;
        context.action(
            "original FE exited with the first MV index scan held and unchanged REST audit",
        );
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let owner = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("real REST fixture lock poisoned"))?
            .take();
        let Some(mut owner) = owner else {
            return Ok(());
        };
        timed(
            &owner.preparation_root,
            "cleanup",
            owner.scenario_deadline,
            || {
                let observer = owner.observer.stop();
                // On control refusal, Drop still kills/reaps/joins the exact observer
                // before its downstream fixture can be stopped.
                drop(owner.observer);
                let fixture = owner.fixture.shutdown();
                match (observer, fixture) {
                    (Ok(()), Ok(())) => Ok(()),
                    (Err(observer), Err(fixture)) => Err(anyhow::anyhow!(
                        "real REST observer cleanup failed: {observer:#}; private fixture cleanup failed: {fixture:#}"
                    )),
                    (Err(error), Ok(())) => Err(error).context("stop and join real REST observer"),
                    (Ok(()), Err(error)) => Err(error),
                }
            },
        )
    }
}

impl RealRestListing {
    const FIRST_SCAN: &'static str = "real-rest-listing-first";

    fn verify_final_observer(&self, last_idle: Option<&Value>) -> Result<()> {
        let mut owner = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("real REST fixture lock poisoned"))?;
        let fixture = owner
            .as_mut()
            .context("real REST fixture was not prepared")?;
        let audit = fixture.observer.snapshot()?;
        write_json(
            &fixture.preparation_root.join("native-after-fe-drain.json"),
            &audit,
        )?;
        ensure!(
            idle(&audit)
                && audit["valid_observation"] == true
                && audit["lifetime_failures"] == 0
                && audit["active_connections"] == 0
                && audit["active_upstream_connections"] == 0,
            "real REST observation was not valid and idle after FE drain: {audit}"
        );
        if let Some(last) = last_idle {
            ensure!(
                &audit == last,
                "REST traffic changed after the final quiet window"
            );
        }
        Ok(())
    }

    fn foreground(&self, context: &mut ScenarioContext) -> Result<Value> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let freeze: Value = serde_json::from_str(include_str!(
            "../../fixtures/mem-1-m07/inputs/real-rest-cl-native-freeze-v1.json"
        ))?;
        ensure!(
            freeze["frozen_before_execution"] == true,
            "real REST input is not frozen"
        );
        let timeout = context
            .remaining("real REST CL SQL")?
            .min(Duration::from_secs(120));
        let user = context.sql_user().to_owned();
        let port = context.trino_port();
        let mut owner = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("real REST fixture lock poisoned"))?;
        let fixture = owner
            .as_mut()
            .context("real REST fixture was not prepared")?;
        let seconds = freeze["deadlines"]["native_scenario_seconds"]
            .as_u64()
            .context("frozen deadline missing")?;
        ensure!(
            seconds == WINDOW.as_secs(),
            "frozen acceptance deadline changed"
        );
        // Reuse the already frozen deadline, never a renewed SQL clock.
        let deadline = fixture.deadline.context("acceptance deadline missing")?;
        let mut control = SqlSession::new_with_request_timeout_cap(&user, port, deadline, timeout)?;
        let mut phases = Vec::new();
        let admission = fixture.catalog_sql.clone();
        phases.push(record_listing_phase(
            context,
            "real-rest-catalog-admission",
            || {
                listing_sql(&mut control, &admission, deadline)?;
                let audit = fixture.observer.quiesce_until(deadline)?;
                ensure!(
                    idle(&audit) && phase_work_matches(&audit, Some(0))?,
                    "catalog startup did not quiesce"
                );
                write_json(
                    &fixture
                        .preparation_root
                        .join("catalog-startup-and-admission.json"),
                    &audit,
                )?;
                ensure!(
                    route_attempts(&audit, "list_namespaces")? == 0
                        && route_attempts(&audit, "list_tables")? == 0
                        && route_attempts(&audit, "list_views")? == 0
                        && actual_count(&audit, "listing_active_peak")? == 0
                        && actual_count(&audit, "mutations")? == 0,
                    "catalog admission listed or mutated connector state"
                );
                Ok(json!({"sql":{"catalog":"cl_normal"},"connector":audit}))
            },
        )?);
        phases.push(record_listing_phase(context, "real-rest-iceberg-tables", || {
            let result = fixture.phase("iceberg_tables", timeout, Some(0), || {
                let rows = listing_sql(
                    &mut control,
                    "SELECT count(*) FROM cl_normal.system.iceberg_tables WHERE table_schema='cl_ns_0000'",
                    deadline,
                )?;
                let count = listing_count(&rows)?;
                ensure!(count == 512, "native listing included views or lost tables");
                Ok(json!({"tables":count}))
            })?;
            let audit = &result["connector"];
            ensure!(route_attempts(audit, "list_tables")? == 2
                && route_attempts(audit, "list_views")? == 0
                && actual_count(audit, "mutations")? == 0,
                "native listing did not stay within the requested namespace");
            Ok(result)
        })?);
        // The frozen fixture gives tables and views disjoint name prefixes.
        // Requesting TABLE_TYPE would also load the view metadata for classification.
        for clients in [1usize, 8, 16] {
            phases.push(record_listing_phase(context, "real-rest-information-schema", || {
                let result = fixture.phase(&format!("information_schema_{clients}"), timeout, Some(0), || {
                    let barrier = Arc::new(Barrier::new(clients));
                    thread::scope(|scope| -> Result<()> {
                        let handles = (0..clients).map(|_| {
                            let barrier = barrier.clone();
                            let user = &user;
                            scope.spawn(move || -> Result<()> {
                                barrier.wait();
                                let mut connection = SqlSession::new_with_request_timeout_cap(user, port, deadline, timeout)?;
                                let count = listing_sql(&mut connection, "SELECT COUNT(*) FROM cl_normal.information_schema.tables WHERE TABLE_CATALOG='cl_normal' AND TABLE_SCHEMA LIKE 'cl_ns_%' AND substr(table_name, 1, 9) = 'cl_table_'", deadline).and_then(|result| listing_count(&result).map(Some))?;
                                ensure!(count == Some(16384), "real REST information_schema omitted or duplicated tables");
                                Ok(())
                            })
                        }).collect::<Vec<_>>();
                        let mut joined = Ok(());
                        // Always join every original owner and retain every refusal.
                        for handle in handles {
                            joined = listing_with_cleanup(joined, join_listing_client(handle.join()));
                        }
                        joined
                    })?;
                    Ok(json!({"clients":clients,"rows_per_client":16384}))
                })?;
                let audit = &result["connector"];
                ensure!(route_attempts(audit, "list_namespaces")? == clients as u64,
                    "real REST information_schema skipped or duplicated actual namespace pages");
                for route in ["list_tables", "list_views"] {
                    ensure!(route_attempts(audit, route)? == (clients * 64) as u64,
                        "real REST information_schema skipped or duplicated actual {route} pages");
                }
                ensure!(actual_count(&result["connector"], "mutations")? == 0, "information_schema mutated connector state");
                Ok(result)
            })?);
        }
        for namespace in 0..32 {
            phases.push(record_listing_phase(
                context,
                "real-rest-show-views",
                || {
                    let result = fixture.phase(
                        &format!("show_views_{namespace:04}"),
                        timeout,
                        Some(0),
                        || {
                            listing_sql(
                                &mut control,
                                format!("USE cl_normal.cl_ns_{namespace:04}"),
                                deadline,
                            )?;
                            let mut views = listing_sql(&mut control, format!("SELECT table_name FROM information_schema.tables WHERE table_schema='cl_ns_{namespace:04}' AND substr(table_name, 1, 8) = 'cl_view_' ORDER BY table_name"), deadline)
                                .and_then(listing_views)?;
                            views.sort();
                            let expected = (0..512)
                                .map(|name| format!("cl_view_{name:06}"))
                                .collect::<Vec<_>>();
                            ensure!(
                                views == expected,
                                "real REST view-row query omitted or duplicated names"
                            );
                            Ok(json!({"namespace":namespace,"rows":views.len()}))
                        },
                    )?;
                    for route in ["list_tables", "list_views"] {
                        ensure!(
                            route_attempts(&result["connector"], route)? == 2,
                            "view-row query skipped or duplicated actual {route} pages"
                        );
                    }
                    ensure!(
                        actual_count(&result["connector"], "mutations")? == 0,
                        "view-row query mutated connector state"
                    );
                    Ok(result)
                },
            )?);
        }
        let drop_phase = record_listing_phase(context, "real-rest-drop-success", || {
            let mut result = fixture.phase("drop_success", timeout, None, || {
                listing_sql(
                    &mut control,
                    "DROP SCHEMA cl_normal.cl_ns_0000 CASCADE",
                    deadline,
                )?;
                Ok(json!({"dropped_namespace":"cl_ns_0000"}))
            })?;
            ensure!(
                actual_count(&result["connector"], "mutations")? == 1025
                    && actual_count(&result["connector"], "successful_mutations")? == 1025,
                "real REST DROP omitted an actual table, view or namespace mutation"
            );
            let ledger = File::open(
                fixture
                    .preparation_root
                    .join("observer/observer-audit.jsonl"),
            )?;
            let inventory = drop_inventory_evidence(&result["connector"], BufReader::new(ledger))?;
            result["inventory"] = inventory;
            Ok(result)
        })?;
        let last_idle = drop_phase["result"]["connector"].clone();
        phases.push(drop_phase);
        await_resource_convergence(context, &baseline, "real REST CL")?;
        ensure!(
            Instant::now() < fixture.deadline.context("acceptance deadline missing")?,
            "actual REST acceptance deadline expired after convergence"
        );
        // This independent connector oracle never uses the observer and runs
        // after all functional phases. It performs no mutation or retry.
        let readback = record_listing_phase(context, "real-rest-verify-after-drop", || {
            producer(
                &fixture.preparation_root,
                &fixture.producer_freeze,
                "verify-after-drop",
                Some(&fixture.preparation_root.join("bulk/READY.json")),
                fixture.scenario_deadline,
            )?;
            Ok(json!({"receipt":"real-rest-preparation/verify-after-drop/VERIFICATION_PASS.json"}))
        })?;
        write_json(
            &context
                .scenario_root()
                .join("real-rest-listing-functional-evidence.json"),
            &json!({
                "native_freeze":freeze,"fixture":"stock private Iceberg REST; actual external metadata, no row data",
                "scope":"functional real REST pagination, complete mutation and independent survivor verification; no allocator measurement or capacity proof",
                "native_freeze_qualification":"historical workload and deadline retained with first MV index scan held through FE exit for independent foreground request counts",
                "source":fixture.producer_freeze.document["source"],
                "binding":fixture.producer_freeze.document["binding"],
                "normal":fixture.producer_freeze.document["normal"],
                "phases":phases,"verification":readback["result"]["receipt"],"readback":readback
            }),
        )?;
        Ok(last_idle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_native_images_bind_observer_and_producer_to_one_workload() -> Result<()> {
        let mut document: Value = serde_json::from_str(include_str!(
            "../../fixtures/mem-1-m07/real-rest-cl-producer-template-v1.json"
        ))?;
        assert_eq!(
            document["producer_sha256"],
            hash(&repo()?.join("tests/system-test-runner/tools/prepare_real_rest_cl.py"))?
        );
        assert_eq!(document["normal"]["namespaces"], 32);
        assert_eq!(document["normal"]["tables_per_namespace"], 512);
        assert_eq!(document["normal"]["views_per_namespace"], 512);
        assert_eq!(document["normal"]["page_size"], 256);
        assert_eq!(document["normal"]["concurrency"], json!([1, 8, 16]));
        for arch in ["amd64", "arm64"] {
            document["source"] = json!({
                "image_reference":"fixture/rest:local", "image_id":format!("sha256:{}", "a".repeat(64)),
                "platform":format!("linux/{arch}")
            });
            document["binding"]["fixture_id"] = json!("original");
            let freeze = ProducerFreeze {
                path: PathBuf::new(),
                sha256: String::new(),
                document: document.clone(),
            };
            for field in ["binding", "downstream_binding"] {
                let mut receipt = json!({"source":document["source"], (field):document["binding"]});
                freeze.check_receipt(&receipt, field)?;
                receipt[field]["fixture_id"] = json!("other");
                assert!(freeze.check_receipt(&receipt, field).is_err());
                receipt[field] = document["binding"].clone();
                receipt["source"]["image_id"] = json!(format!("sha256:{}", "b".repeat(64)));
                assert!(freeze.check_receipt(&receipt, field).is_err());
            }
        }
        Ok(())
    }

    #[test]
    fn drop_requires_unpaged_inventories_in_the_original_generation_before_mutation() -> Result<()>
    {
        let audit = json!({
            "phase":"drop_success", "generation":3,
            "routes":{"list_views":1,"list_tables":1}, "counters":{"mutations":1}
        });
        let view = json!({
            "event":"request", "sequence":10, "generation":3, "phase":"drop_success",
            "method":"GET", "status":200, "route":"list_views",
            "listing":{"names":512, "next_token_present":false,
                "query_sha256":format!("{:x}", Sha256::digest(b""))}
        });
        let mut table = view.clone();
        table["route"] = json!("list_tables");
        table["sequence"] = json!(11);
        let mutation = json!({
            "event":"request", "sequence":12, "generation":3, "phase":"drop_success",
            "method":"DELETE", "route":"drop_views"
        });
        let check = |table: &Value| {
            let records = format!("{mutation}\n{view}\n{table}\n");
            drop_inventory_evidence(&audit, records.as_bytes())
        };
        assert_eq!(check(&table)?["first_mutation_sequence"], 12);
        for (pointer, value) in [
            ("/generation", json!(2)),
            ("/phase", json!("other")),
            ("/sequence", json!(13)),
            ("/method", json!("HEAD")),
            ("/status", json!(404)),
            ("/listing/names", json!(256)),
            ("/listing/next_token_present", json!(true)),
            (
                "/listing/query_sha256",
                json!(format!("{:x}", Sha256::digest(b"pageToken="))),
            ),
        ] {
            let mut invalid = table.clone();
            *invalid.pointer_mut(pointer).unwrap() = value;
            assert!(check(&invalid).is_err(), "accepted invalid {pointer}");
        }
        Ok(())
    }

    #[test]
    fn invalid_observer_audit_keeps_child_exit_and_reader_join_receipts() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut spawn_owner = ChildOwner(Some(
            Command::new("python3")
                .args([
                    "-c",
                    r#"import json, sys
command = json.loads(sys.stdin.readline())
if command != {"command": "stop"}:
    sys.exit(2)
print(json.dumps({"state": "OBSERVER_STOPPED", "audit": {
    "valid_observation": False, "lifetime_failures": 1,
    "active_connections": 0, "active_upstream_connections": 0,
    "active_http_requests": 0, "active_requests": 0,
    "active_upstream_requests": 0, "active_upstream_listings": 0
}}), flush=True)
sys.exit(1)
"#,
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()?,
        ));
        let child = spawn_owner
            .0
            .as_mut()
            .context("test observer child missing")?;
        let pid = child.id();
        let input = child.stdin.take().context("test observer stdin missing")?;
        let output = child
            .stdout
            .take()
            .context("test observer stdout missing")?;
        let (sent, replies) = sync_channel(1);
        let reader = thread::spawn(move || {
            let mut line = String::new();
            let parsed = BufReader::new(output)
                .read_line(&mut line)
                .context("read test observer STOPPED")
                .and_then(|_| serde_json::from_str(&line).context("parse test observer STOPPED"));
            let _ = sent.send(parsed);
        });
        let stopped_receipt = root.path().join("observer-stopped.json");
        let mut observer = Observer {
            child: spawn_owner
                .0
                .take()
                .context("test observer child missing")?,
            input,
            replies: Some(replies),
            reader: Some(reader),
            uri: String::new(),
            stopped_receipt: stopped_receipt.clone(),
        };

        let error = observer
            .stop()
            .expect_err("invalid observation must remain a failure");
        assert_eq!(
            error.to_string(),
            "observer shutdown did not retain a valid actual traffic audit"
        );
        let stopped: Value = serde_json::from_reader(File::open(stopped_receipt)?)?;
        assert_eq!(stopped["state"], "OBSERVER_STOPPED");
        assert_eq!(stopped["audit"]["valid_observation"], false);
        assert_eq!(stopped["audit"]["lifetime_failures"], 1);
        let exit: Value =
            serde_json::from_reader(File::open(root.path().join("observer-exit.json"))?)?;
        assert_eq!(exit["child_pid"], pid);
        assert_eq!(exit["exit_code"], 1);
        assert_eq!(exit["success"], false);
        assert_eq!(exit["reader_joined"], true);
        let status = observer
            .child
            .try_wait()?
            .context("test observer was not actually reaped")?;
        assert_eq!(status.code(), Some(1));
        assert!(observer.reader.is_none());
        assert!(observer.replies.is_none());
        Ok(())
    }

    #[test]
    fn completed_work_keeps_idle_connections_distinct_from_quiescence() {
        let mut audit = json!({
            "active_connections":2,"active_upstream_connections":2,
            "active_http_requests":1,"active_requests":0,
            "active_upstream_requests":0,"active_upstream_listings":0,
            "valid_observation":true,
            "counters":{"metadata_loads":0,"listing_active_peak":8}
        });
        assert!(work_drained(&audit));
        assert!(!idle(&audit));
        assert!(!phase_work_matches(&audit, Some(16384)).unwrap());
        audit["counters"]["metadata_loads"] = json!(16384);
        assert!(phase_work_matches(&audit, Some(16384)).unwrap());
        assert!(!idle(&audit));
        audit["active_http_requests"] = json!(0);
        assert!(idle(&audit));
        // Request idle is not QUIESCENT while socket owners remain live.
        assert_eq!(audit["active_connections"], 2);
        assert_eq!(audit["active_upstream_connections"], 2);
        audit["active_connections"] = json!(0);
        audit["active_upstream_connections"] = json!(0);
        assert!(idle(&audit));
        audit["counters"]["metadata_loads"] = json!(16385);
        assert!(phase_work_matches(&audit, Some(16384)).is_err());
    }

    #[test]
    fn a_zero_load_window_rejects_a_forwarded_missing_table() {
        let mut audit = json!({
            "valid_observation":true,
            "counters":{"metadata_loads":0,"metadata_load_attempts":0,"listing_active_peak":0},
            "routes":{},"statuses":{}
        });
        assert!(phase_work_matches(&audit, Some(0)).unwrap());
        audit["routes"]["load_tables"] = json!(1);
        audit["statuses"]["404"] = json!(1);
        audit["counters"]["metadata_load_attempts"] = json!(1);
        assert!(phase_work_matches(&audit, Some(0)).is_err());
    }

    #[test]
    fn sql_quiescence_and_receipt_failures_are_all_retained() {
        let result = finish_phase_result(
            Err(anyhow::anyhow!("original SQL refusal")),
            Err(anyhow::anyhow!("original quiescence deadline")),
            vec!["immediate receipt write refused".into()],
        );
        let error = format!("{:#}", result.unwrap_err());
        for required in [
            "original SQL refusal",
            "original quiescence deadline",
            "immediate receipt write refused",
        ] {
            assert!(error.contains(required), "missing failure: {required}");
        }
    }
}
