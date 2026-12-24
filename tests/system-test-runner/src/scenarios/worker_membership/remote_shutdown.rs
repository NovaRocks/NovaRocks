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
//! Remote graceful shutdown, driven by the request the Trino chart sends.

use super::super::exchange_flow::metric;
use super::{REQUIRED_BACKENDS, management_backends, membership_http_actor};
use crate::actors::auth_sources::TlsFixture;
use crate::actors::sql::{self, SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture, TestClusterOwner,
};
use reqwest::blocking::{Client, RequestBuilder};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use std::{fs, thread};
use tempfile::TempDir;

const TASKS_CREATED: &str = "novarocks_task_execution_tasks_created_total";
const EXECUTION_RESOURCES: &str = "novarocks_query_execution_resources";
const GRACE: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(50);
const ROWS: u64 = 2048;
const BASE_CELL_BYTES: usize = 1024;
const PASSWORD: &str = "password";
const PBKDF: &str = "1000:5b4240333032306164:f38d165fce8ce42f59d366139ef5d9e1ca1247f0e06e503ee1a611dd9ec40876bb5edb8409f5abe5504aab6628e70cfb3d3a18e99d70357d295002c3d0a308a0";

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(RemoteShutdown),
        Box::new(RemoteShutdownIdentity::default()),
        Box::new(RemoteShutdownSignal),
    ]
}

fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::container(file!())
        .with_workers(REQUIRED_BACKENDS)
        .with_observation(ScenarioObservation::DuringExecution(
            "announced shutdown, placement, running work and process exit",
        ))
}

fn write_rules(dir: &Path, name: &str, system_information: Value) -> Result<()> {
    let pending = dir.join(format!("{name}.pending"));
    fs::write(
        &pending,
        json!({"system_information": system_information}).to_string(),
    )?;
    fs::rename(pending, dir.join(format!("{name}.json")))?;
    Ok(())
}

/// Writes one file policy and returns the properties file that selects it.
fn file_policy(dir: &Path, name: &str, system_information: Value) -> Result<PathBuf> {
    fs::create_dir_all(dir)?;
    write_rules(dir, name, system_information)?;
    let properties = dir.join(format!("{name}.properties"));
    fs::write(
        &properties,
        format!(
            "access-control.name=file\nsecurity.config-file={}\nsecurity.refresh-period=100ms\n",
            dir.join(format!("{name}.json")).display()
        ),
    )?;
    Ok(properties)
}

fn use_policy(launch: &mut ScenarioLaunchConfig, target: RoleTarget, properties: &Path) {
    launch.config_overlay.set(
        target,
        RoleFile::Config,
        "access-control.config-files",
        properties.display().to_string(),
    );
}

fn use_grace_period(launch: &mut ScenarioLaunchConfig, target: RoleTarget, value: &str) {
    launch
        .config_overlay
        .set(target, RoleFile::Config, "shutdown.grace-period", value);
}

/// The public HTTP address of one launched role and its retained responses.
struct Role {
    name: String,
    http_port: u16,
    https_port: Option<u16>,
    client: Client,
}

#[derive(Debug)]
struct Reply {
    status: u16,
    body: String,
}

fn client(timeout: Duration) -> reqwest::blocking::ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
}

/// The coordinator comes first, then every worker in launch order.
fn roles(context: &mut ScenarioContext) -> Result<Vec<Role>> {
    context
        .handle()
        .recheck_live_process_launch_identities()?
        .into_iter()
        .map(|launch| {
            let ready = launch.ready.context("role omitted its READY facts")?;
            Ok(Role {
                name: launch.role,
                http_port: ready.http_port.context("role HTTP is not enabled")?,
                https_port: ready.https_port,
                client: client(Duration::from_secs(5)).build()?,
            })
        })
        .collect()
}

impl Role {
    fn get(&self, path: &str) -> RequestBuilder {
        self.client
            .get(format!("http://127.0.0.1:{}{path}", self.http_port))
    }

    fn put_state(&self) -> RequestBuilder {
        self.client
            .put(format!("http://127.0.0.1:{}/v1/info/state", self.http_port))
    }

    fn state(&self) -> Result<String> {
        let info: Value = self.get("/v1/info").send()?.error_for_status()?.json()?;
        ensure!(info["starting"] == false, "{} restarted: {info}", self.name);
        let direct = self.get("/v1/info/state").send()?.error_for_status()?;
        let direct: Value = direct.json()?;
        ensure!(
            info["state"] == direct,
            "{} published two states: {info} and {direct}",
            self.name
        );
        Ok(direct.as_str().context("state is not a string")?.to_owned())
    }

    fn require_state(&self, expected: &str) -> Result<()> {
        let actual = self.state()?;
        ensure!(actual == expected, "{} is {actual}", self.name);
        Ok(())
    }
}

/// Sends the body and content type of the Trino chart's shutdown command.
fn change_state(request: RequestBuilder, target: &str) -> Result<Reply> {
    let response = request
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(format!("\"{target}\""))
        .send()?;
    Ok(Reply {
        status: response.status().as_u16(),
        body: response.text()?,
    })
}

struct Transcript {
    path: PathBuf,
    entries: Vec<Value>,
}

impl Transcript {
    fn new(context: &ScenarioContext) -> Self {
        Self {
            path: context.scenario_root().join("remote-shutdown.json"),
            entries: Vec::new(),
        }
    }

    fn record(&mut self, entry: Value) -> Result<()> {
        self.entries.push(entry);
        fs::write(&self.path, serde_json::to_vec_pretty(&self.entries)?)?;
        Ok(())
    }

    fn expect(
        &mut self,
        role: &Role,
        case: &str,
        request: RequestBuilder,
        target: &str,
        expected: u16,
    ) -> Result<()> {
        let reply = change_state(request, target)?;
        self.record(json!({
            "role": role.name,
            "case": case,
            "requested": target,
            "status": reply.status,
            "body": reply.body,
        }))?;
        ensure!(
            reply.status == expected && (reply.status != 200 || reply.body.is_empty()),
            "{} {case}: {target} returned {reply:?} instead of {expected}",
            role.name
        );
        Ok(())
    }
}

fn active_executions(context: &mut ScenarioContext, worker: usize) -> Result<u64> {
    metric(
        &context.handle().worker_metrics_text(worker)?,
        EXECUTION_RESOURCES,
        Some(("resource", "native_query_contexts_active")),
    )
}

fn tasks_created(context: &mut ScenarioContext, worker: usize) -> Result<u64> {
    metric(
        &context.handle().worker_metrics_text(worker)?,
        TASKS_CREATED,
        None,
    )
}

fn require_query(context: &ScenarioContext) -> Result<()> {
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let result =
        session.execute("SELECT SUM(sequential_number) AS v FROM TABLE(sequence(1, 100))")?;
    let value = sql::single_integer(&result)?;
    ensure!(value == 5050, "independent query returned {value}");
    Ok(())
}

/// Checks each page against an independent formula: row `n` is `1024 + n` q's.
#[derive(Default)]
struct ExpectedRows {
    rows: u64,
    state: String,
}

impl ExpectedRows {
    fn observe(&mut self, page: &Value) -> Result<()> {
        ensure!(
            page.get("error").is_none(),
            "query failed: {}",
            page["error"]
        );
        for row in page["data"].as_array().into_iter().flatten() {
            self.rows += 1;
            let cell = row[0].as_str().context("payload is not a VARCHAR")?;
            ensure!(
                cell.len() == BASE_CELL_BYTES + usize::try_from(self.rows)?
                    && cell.bytes().all(|byte| byte == b'q'),
                "row {} differs from its formula",
                self.rows
            );
        }
        page["stats"]["state"]
            .as_str()
            .context("page omitted its state")?
            .clone_into(&mut self.state);
        Ok(())
    }
}

/// When the target's work ended and how long its process outlived that.
#[derive(Default)]
struct ExitObservation {
    idle_at: Option<Instant>,
    alive_at: Option<Instant>,
}

impl ExitObservation {
    /// Returns false once the target no longer serves requests.
    fn sample(&mut self, context: &mut ScenarioContext, worker: usize) -> bool {
        let started = Instant::now();
        let Ok(active) = active_executions(context, worker) else {
            return false;
        };
        self.alive_at = Some(started);
        if active == 0 {
            self.idle_at.get_or_insert_with(Instant::now);
        }
        true
    }
}

struct RemoteShutdown;

impl Scenario for RemoteShutdown {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("worker.membership")
    }

    fn name(&self) -> &'static str {
        "membership/remote-shutdown"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        declaration()
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        let policy = file_policy(
            &root.join("access"),
            "system",
            json!([
                {"user": "novarocks-test", "allow": ["read"]},
                {"user": "ops", "allow": ["write"]},
            ]),
        )?;
        // The Trino chart writes the same settings to both roles.
        for target in [RoleTarget::Fe, RoleTarget::AllBe] {
            use_policy(&mut launch, target, &policy);
            use_grace_period(&mut launch, target, "3s");
        }
        // A small worker queue lets a small result stay unread.
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "sink.max-buffer-size",
            "1MB",
        );
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let deadline = context.deadline();
        let mut transcript = Transcript::new(context);
        let roles = roles(context)?;
        let launches = context.handle().recheck_live_process_launch_identities()?;
        let processes = (0..REQUIRED_BACKENDS)
            .map(|index| context.handle().worker_process_id(index))
            .collect::<Result<Vec<_>>>()?;

        // Leave a result that no worker buffer can hold unread after its
        // first page, so its executions stay active.
        let actor = membership_http_actor(context, "remote-shutdown")?;
        let mut expected = ExpectedRows::default();
        let query = format!(
            "SELECT rpad('', {BASE_CELL_BYTES} + sequential_number, 'q') AS payload FROM TABLE(sequence(1, {ROWS})) ORDER BY sequential_number"
        );
        let mut page = actor.submit(&query)?;
        expected.observe(&page.json()?)?;
        while expected.rows == 0 {
            let uri = page.next_uri()?.context("query ended without rows")?;
            page = actor.get(&uri)?;
            expected.observe(&page.json()?)?;
        }
        ensure!(expected.rows < ROWS, "the first page held the whole result");

        let mut before = vec![0; REQUIRED_BACKENDS];
        let target = loop {
            context.remaining("find a worker that keeps an active execution")?;
            let now = (0..REQUIRED_BACKENDS)
                .map(|index| active_executions(context, index))
                .collect::<Result<Vec<_>>>()?;
            if let Some(index) = (0..now.len()).find(|&i| before[i] > 0 && now[i] > 0) {
                break index;
            }
            before = now;
            thread::sleep(Duration::from_secs(1));
        };
        let (coordinator, worker) = (&roles[0], &roles[target + 1]);
        let node_id = launches[target + 1]
            .ready
            .as_ref()
            .context("target omitted READY")?
            .installation_node_id
            .clone();
        context.action(format!("BE[{target}] holds the unread query"));

        let ops = |role: &Role| role.put_state().header("X-Trino-User", "ops");
        let announced = Instant::now();
        transcript.expect(worker, "announce", ops(worker), "SHUTTING_DOWN", 200)?;
        worker.require_state("SHUTTING_DOWN")?;
        transcript.expect(worker, "repeat", ops(worker), "SHUTTING_DOWN", 200)?;
        transcript.expect(worker, "resume", ops(worker), "ACTIVE", 400)?;
        transcript.expect(worker, "drain", ops(worker), "DRAINING", 400)?;
        transcript.expect(
            coordinator,
            "coordinator",
            ops(coordinator),
            "SHUTTING_DOWN",
            500,
        )?;
        coordinator.require_state("ACTIVE")?;
        worker.require_state("SHUTTING_DOWN")?;

        loop {
            context.remaining("wait for the coordinator to observe the shutdown")?;
            let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
            let nodes = session.execute(format!(
                "SELECT state FROM system.runtime.nodes WHERE node_id = '{node_id}'"
            ))?;
            let workers = management_backends(context, "remote-shutdown")?;
            let eligible = workers.values().filter(|row| row.eligible).count();
            if nodes.rows == [vec![TrinoValue::Text("shutting_down".to_owned())]]
                && eligible == REQUIRED_BACKENDS - 1
            {
                break;
            }
            thread::sleep(POLL);
        }
        // Polling itself may have used the target before the coordinator saw it.
        let tasks_before = tasks_created(context, target)?;
        require_query(context)?;
        let tasks_after = tasks_created(context, target)?;
        transcript.record(json!({
            "case": "placement",
            "target": target,
            "tasks_created_before": tasks_before,
            "tasks_created_after": tasks_after,
        }))?;
        ensure!(
            tasks_before == tasks_after,
            "a new query used the worker that is shutting down"
        );

        thread::sleep((GRACE * 3).saturating_sub(announced.elapsed()));
        let last_active = Instant::now();
        let active = active_executions(context, target)?;
        ensure!(
            active > 0 && context.handle().recheck_live_process_launch_identities()? == launches,
            "the target did not wait for its active execution"
        );
        transcript.record(json!({
            "case": "still running after three grace periods",
            "since_announcement_ms": announced.elapsed().as_millis(),
            "active_executions": active,
        }))?;

        let mut exit = ExitObservation::default();
        while let Some(uri) = page.next_uri()? {
            page = actor.get(&uri)?;
            expected.observe(&page.json()?)?;
            exit.sample(context, target);
        }
        ensure!(
            expected.rows == ROWS && expected.state == "FINISHED",
            "query ended {} after {} of {ROWS} rows",
            expected.state,
            expected.rows
        );
        while exit.sample(context, target) {
            context.remaining("wait for the target to stop serving")?;
            thread::sleep(POLL);
        }
        context.handle().wait_be_exit_until(target, deadline)?;
        let since_active = last_active.elapsed();
        let idle_at = exit.idle_at.context("the target never became idle")?;
        let outlived = exit
            .alive_at
            .context("the target was never observed")?
            .saturating_duration_since(idle_at);
        transcript.record(json!({
            "case": "exit",
            "since_active_before_reading_ms": since_active.as_millis(),
            "served_after_idle_ms": outlived.as_millis(),
        }))?;
        // The gauge may drop slightly after the work itself has exited.
        ensure!(
            since_active >= GRACE && outlived >= GRACE - Duration::from_secs(1),
            "the target exited {outlived:?} after its work, before the final grace period"
        );
        for index in (0..REQUIRED_BACKENDS).filter(|&index| index != target) {
            ensure!(
                context.handle().worker_process_id(index)? == processes[index],
                "BE[{index}] was replaced"
            );
            roles[index + 1].require_state("ACTIVE")?;
        }
        require_query(context)?;
        context.action("the unread query finished exactly before its worker exited with status 0");
        Ok(())
    }
}

#[derive(Default)]
struct RemoteShutdownIdentity {
    files: Mutex<Option<TempDir>>,
}

impl RemoteShutdownIdentity {
    fn path(&self) -> Result<PathBuf> {
        let files = self.files.lock().expect("identity fixture");
        Ok(files
            .as_ref()
            .context("missing identity fixture")?
            .path()
            .to_owned())
    }
}

const MONITOR: &str = "monitor-worker";

impl Scenario for RemoteShutdownIdentity {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("worker.membership")
    }

    fn name(&self) -> &'static str {
        "membership/remote-shutdown-identity"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        declaration()
    }

    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        let files = tempfile::tempdir()?;
        let dir = files.path();
        TlsFixture::new(dir)?;
        fs::write(
            dir.join("passwords"),
            format!("alice:{PBKDF}\nops:{PBKDF}\n"),
        )?;
        fs::write(
            dir.join("read-only.properties"),
            "access-control.name=read-only\n",
        )?;
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: RpcTrustFixture::plaintext_ip().with_primary(PrimaryFixture::Dual),
            ..Default::default()
        };
        // Every role denies management reads to the harness user.
        launch.config_overlay.read_only_topology = Some(crate::runner::read_only_topology);
        let certificate = dir.join("server.pem").display().to_string();
        for target in [RoleTarget::Fe, RoleTarget::AllBe] {
            for (key, value) in [
                ("http-server.https.enabled", "true"),
                ("http-server.https.port", "0"),
                ("http-server.https.keystore.path", certificate.as_str()),
            ] {
                launch
                    .config_overlay
                    .set(target, RoleFile::Config, key, value);
            }
        }
        use_policy(
            &mut launch,
            RoleTarget::Fe,
            &dir.join("read-only.properties"),
        );
        let write = json!([{"user": "ops", "allow": ["write"]}]);
        for (index, name, rules) in [
            (0, "insecure-worker", write.clone()),
            (
                1,
                "password-worker",
                json!([{"user": "ops", "allow": ["read", "write"]}]),
            ),
            (2, MONITOR, write),
        ] {
            let target = RoleTarget::Be(index);
            use_policy(&mut launch, target, &file_policy(dir, name, rules)?);
            use_grace_period(&mut launch, target, "1s");
        }
        let overlay = &mut launch.config_overlay;
        let password = RoleTarget::Be(1);
        for (key, value) in [
            ("http-server.authentication.type", "PASSWORD"),
            (
                "http-server.authentication.allow-insecure-over-http",
                "false",
            ),
        ] {
            overlay.set(password, RoleFile::Config, key, value);
        }
        for (key, value) in [
            ("password-authenticator.name", "file".to_owned()),
            (
                "file.password-file",
                dir.join("passwords").display().to_string(),
            ),
        ] {
            overlay.set(password, RoleFile::PasswordAuthenticator, key, value);
        }
        overlay.set(
            RoleTarget::Be(2),
            RoleFile::Config,
            "management.user",
            "monitor",
        );
        *self.files.lock().expect("identity fixture") = Some(files);
        Ok(launch)
    }

    fn teardown(&self) -> Result<()> {
        if let Some(files) = self.files.lock().expect("identity fixture").take() {
            files.close()?;
        }
        Ok(())
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        const SHUTDOWN: &str = "SHUTTING_DOWN";
        let deadline = context.deadline();
        let dir = self.path()?;
        let mut transcript = Transcript::new(context);
        let roles = roles(context)?;
        let [_, insecure, password, monitor] = roles.as_slice() else {
            anyhow::bail!("expected 1FE+3BE")
        };
        let user = |role: &Role, name: &str| role.put_state().header("X-Trino-User", name);

        // Write permission alone is enough, and it does not imply read.
        transcript.expect(insecure, "alice", user(insecure, "alice"), SHUTDOWN, 403)?;
        insecure.require_state("ACTIVE")?;
        let read = insecure
            .get("/metrics")
            .header("X-Trino-User", "ops")
            .send()?
            .status()
            .as_u16();
        transcript
            .record(json!({"role": insecure.name, "case": "ops reads metrics", "status": read}))?;
        ensure!(read == 403, "write permission allowed a management read");
        transcript.expect(insecure, "ops", user(insecure, "ops"), SHUTDOWN, 200)?;
        context.handle().wait_be_exit_until(0, deadline)?;

        let port = password.https_port.context("worker HTTPS is not enabled")?;
        let https = client(Duration::from_secs(5))
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&fs::read(
                dir.join("ca.pem"),
            )?)?)
            .resolve("auth.test", ([127, 0, 0, 1], port).into())
            .build()?;
        let secure = || https.put(format!("https://auth.test:{port}/v1/info/state"));
        for (case, request, status) in [
            ("HTTP ops", user(password, "ops"), 403),
            ("HTTPS without credentials", secure(), 401),
            (
                "HTTPS alice",
                secure().basic_auth("alice", Some(PASSWORD)),
                403,
            ),
        ] {
            transcript.expect(password, case, request, SHUTDOWN, status)?;
            password.require_state("ACTIVE")?;
        }
        transcript.expect(
            password,
            "HTTPS ops",
            secure().basic_auth("ops", Some(PASSWORD)),
            SHUTDOWN,
            200,
        )?;
        context.handle().wait_be_exit_until(1, deadline)?;

        // The fixed identity needs its own permission and cannot impersonate.
        for (case, request) in [
            ("fixed identity", monitor.put_state()),
            ("fixed identity as ops", user(monitor, "ops")),
        ] {
            transcript.expect(monitor, case, request, SHUTDOWN, 403)?;
            monitor.require_state("ACTIVE")?;
        }
        write_rules(
            &dir,
            MONITOR,
            json!([{"user": "monitor", "allow": ["write"]}]),
        )?;
        // A request after the refresh period loads the replaced rules.
        thread::sleep(Duration::from_millis(500));
        transcript.expect(
            monitor,
            "fixed identity with write permission",
            monitor.put_state(),
            SHUTDOWN,
            200,
        )?;
        context.handle().wait_be_exit_until(2, deadline)?;
        context
            .action("each worker accepted only its authorized identity and exited with status 0");
        Ok(())
    }
}

struct RemoteShutdownSignal;

impl Scenario for RemoteShutdownSignal {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("worker.membership")
    }

    fn name(&self) -> &'static str {
        "membership/remote-shutdown-signal"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        declaration()
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        let policy = file_policy(
            &root.join("access"),
            "system",
            json!([
                {"user": "novarocks-test", "allow": ["read"]},
                {"user": "ops", "allow": ["write"]},
            ]),
        )?;
        use_policy(&mut launch, RoleTarget::Be(0), &policy);
        use_grace_period(&mut launch, RoleTarget::Be(0), "5m");
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let mut transcript = Transcript::new(context);
        let roles = roles(context)?;
        let ops = |role: &Role| role.put_state().header("X-Trino-User", "ops");
        // The default policy denies management writes on both roles.
        for role in [&roles[0], &roles[2]] {
            transcript.expect(role, "default policy", ops(role), "SHUTTING_DOWN", 403)?;
            role.require_state("ACTIVE")?;
        }
        let target = &roles[1];
        transcript.expect(target, "announce", ops(target), "SHUTTING_DOWN", 200)?;
        thread::sleep(Duration::from_secs(1));
        target.require_state("SHUTTING_DOWN")?;

        let signalled = Instant::now();
        context.handle().begin_be_drain(0)?;
        // An idle worker stops within the default termination timeout and the
        // final stop window, long before its five-minute grace period ends.
        let bound = (signalled + Duration::from_secs(90)).min(context.deadline());
        context.handle().wait_be_exit_until(0, bound)?;
        transcript.record(json!({
            "case": "exit after SIGTERM",
            "elapsed_ms": signalled.elapsed().as_millis(),
        }))?;
        roles[2].require_state("ACTIVE")?;
        require_query(context)?;
        context.action("SIGTERM replaced the remaining grace period");
        Ok(())
    }
}
