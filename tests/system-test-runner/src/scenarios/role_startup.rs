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

//! Start and stop one exact role while its final installation step is held.

use crate::scenario::ScenarioObservation;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use novarocks_cluster_harness::{build_novarocks_command, test_sessions::ClusterTestSessionPlan};
use novarocks_dev_controls::{
    ROLE_BEFORE_READY, ROLE_LIFECYCLE_DOMAIN,
    liveness::RunnerSession,
    role_lifecycle_hold_socket_path,
    session::{DECLARATION_VERSION, DomainGrant, SessionDeclaration, SessionRole},
    target_binding::RoleProcessReceipt,
};
use novarocks_observation_markers::{
    READY, ROLE_LIFECYCLE_HELD, ROLE_TERMINATION_OBSERVED, WORKER_FIRST_RUNNING_ANNOUNCE,
};
use novarocks_test_support::{ManagedProcess, ReadyMarker, ReservedTcpPort, capture_command_until};
use serde_json::{Value, json};

use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures};

const STARTUP_SQL_USER: &str = "role-startup-test";

#[derive(Default)]
pub(super) struct RoleStartupSigterm;

impl Scenario for RoleStartupSigterm {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("role.configuration")
    }

    fn name(&self) -> &'static str {
        "deployment/role-startup-sigterm"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_heavy(crate::scenarios::declarations::EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::DuringExecution(
                "Freeze a role startup observation before each owned role process launches",
            ))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        for (role, label) in [
            (SessionRole::Coordinator, "fe"),
            (SessionRole::Worker, "be"),
        ] {
            exercise_role(context, role, label, false)?;
            exercise_role(context, role, label, true)?;
        }
        context.action(
            "observed startup-first and SIGTERM-first outcomes on exact FE and BE processes",
        );
        refuse_unrepresentable_root_pool(context)?;
        Ok(())
    }
}

fn refuse_unrepresentable_root_pool(context: &mut ScenarioContext) -> Result<()> {
    let root = context.scenario_root().join("root-pool-layout-refusal");
    let private = tempfile::Builder::new().prefix("nr-root-pool-").tempdir()?;
    let etc = private.path().join("etc");
    fs::create_dir(&root)?;
    fs::create_dir(&etc)?;
    let http = ReservedTcpPort::new()?;
    let rpc = ReservedTcpPort::new()?;
    let status = ReservedTcpPort::new()?;
    let discovery = ReservedTcpPort::new()?;
    let discovery_port = discovery.port();
    let deadline = context.deadline();
    let secret = ClusterTestSessionPlan::new(deadline)?.fresh_domain_secret()?;
    let coordinator_etc = private.path().join("coordinator-etc");
    fs::create_dir(&coordinator_etc)?;
    fs::write(
        coordinator_etc.join("node.properties"),
        format!(
            "node.environment=role_startup_test\nnode.id=root-pool-observer\nnode.internal-address=127.0.0.1\nnode.bind-ip=127.0.0.1\nnode.data-dir={}\n",
            root.join("coordinator-data").display(),
        ),
    )?;
    fs::write(
        coordinator_etc.join("config.properties"),
        format!(
            "coordinator=true\nhttp-server.http.port={discovery_port}\ninternal-communication.shared-secret={secret}\n",
        ),
    )?;
    fs::write(
        etc.join("node.properties"),
        format!(
            "node.environment=role_startup_test\nnode.id=root-pool-layout-refusal\nnode.internal-address=127.0.0.1\nnode.bind-ip=127.0.0.1\nnode.data-dir={}\n",
            root.join("data").display(),
        ),
    )?;
    fs::write(
        etc.join("config.properties"),
        format!(
            "coordinator=false\nhttp-server.http.port={}\ninternal-communication.shared-secret={secret}\ndiscovery.uri=http://127.0.0.1:{}\n",
            http.port(),
            discovery_port,
        ),
    )?;
    fs::write(
        etc.join("novarocks.properties"),
        format!(
            "novarocks.internal-communication.port={}\nnovarocks.internal-communication.control-port={}\nnovarocks.runtime.root-result-producer-positions={}\n",
            rpc.port(),
            status.port(),
            i64::MAX,
        ),
    )?;
    let mut command = build_novarocks_command(context.primary_binary(), &etc);
    command
        .current_dir(&root)
        .observe_group_exit_until(deadline);
    drop((http, rpc, status));
    let log = |kind: &str| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(root.join(kind))
    };
    let mut coordinator_command =
        build_novarocks_command(context.primary_binary(), &coordinator_etc);
    coordinator_command.current_dir(&root);
    discovery.release();
    let mut coordinator = ManagedProcess::spawn(
        "root-pool-observer".to_owned(),
        coordinator_command,
        ReadyMarker::StdoutContains(READY.to_owned()),
        deadline.saturating_duration_since(Instant::now()),
        root.join("coordinator.log"),
    )?;
    let observation = (|| -> Result<_> {
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;
        let roster = || -> Result<Value> {
            Ok(client
                .get(format!(
                    "http://127.0.0.1:{discovery_port}/novarocks/v1/workers"
                ))
                .header("X-Trino-User", STARTUP_SQL_USER)
                .send()?
                .error_for_status()?
                .json()?)
        };
        let before = roster()?;
        let run = capture_command_until(command, log("stdout")?, log("stderr")?, deadline)?;
        let after = roster()?;
        fs::write(
            root.join("worker-roster.json"),
            serde_json::to_vec_pretty(&json!({
                "before": before, "after": after,
            }))?,
        )?;
        ensure!(
            before["workers"].as_array().is_some_and(Vec::is_empty)
                && after["workers"].as_array().is_some_and(Vec::is_empty),
            "Coordinator roster changed after the rejected Worker start"
        );
        Ok(run)
    })();
    let stopped = coordinator.request_termination().and_then(|()| {
        coordinator
            .wait_for_successful_exit_until(deadline)
            .map(|_| ())
    });
    let run = observation?;
    stopped?;
    let stdout = String::from_utf8_lossy(&run.output.stdout);
    let stderr = String::from_utf8_lossy(&run.output.stderr);
    ensure!(
        run.group_exit_observed()
            && !run.timed_out
            && run.failures.is_empty()
            && !run.output.status.success(),
        "unrepresentable Root pool did not return an observed startup failure"
    );
    ensure!(
        stderr.contains("root producer pool") && stderr.contains("layout overflow"),
        "unexpected Root pool startup refusal: {stderr}"
    );
    ensure!(
        !stdout.contains(READY) && !stdout.contains(WORKER_FIRST_RUNNING_ANNOUNCE),
        "failed Root pool allowed startup publication or a running announcement"
    );
    run.release_diagnostics()?;
    context.action(
        "observed worker exit on Root pool layout overflow before readiness, with the live Coordinator roster unchanged",
    );
    Ok(())
}

pub(super) struct RoleRendezvous {
    listener: UnixListener,
    path: PathBuf,
    token: String,
}

impl RoleRendezvous {
    pub(super) fn bind(token: &str) -> Result<Self> {
        let path = role_lifecycle_hold_socket_path(token).map_err(anyhow::Error::msg)?;
        let listener = UnixListener::bind(&path)?;
        let owner = Self {
            listener,
            path,
            token: token.to_owned(),
        };
        owner.listener.set_nonblocking(true)?;
        Ok(owner)
    }

    pub(super) fn accept(&self, deadline: Instant) -> Result<UnixStream> {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "role never entered its authorized observation"
            );
            match self.listener.accept() {
                Ok((mut socket, _)) => {
                    // The accepted socket can inherit nonblocking mode. Wait
                    // for the token and EOF under the existing read timeout.
                    socket.set_nonblocking(false)?;
                    socket.set_read_timeout(Some(remaining))?;
                    let mut received = vec![0; self.token.len()];
                    socket.read_exact(&mut received)?;
                    ensure!(
                        received == self.token.as_bytes(),
                        "unexpected role observation handshake"
                    );
                    let mut more = [0];
                    ensure!(
                        socket.read(&mut more)? == 0,
                        "role observation handshake did not finish"
                    );
                    return Ok(socket);
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10).min(remaining));
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl Drop for RoleRendezvous {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn info(client: &reqwest::blocking::Client, port: u16) -> Result<Value> {
    Ok(client
        .get(format!("http://127.0.0.1:{port}/v1/info"))
        .send()?
        .error_for_status()?
        .json()?)
}

fn coordinator_starting_refusal(
    port: u16,
    deadline: Instant,
    root: &std::path::Path,
) -> Result<Value> {
    let client = TrinoClient::new(port, STARTUP_SQL_USER, deadline, root)?;
    let post = client.submit("SELECT 1")?;
    ensure!(
        post.status == 200 && post.next_uri()?.is_none(),
        "starting FE must refuse the POST before issuing a cursor"
    );
    let error = post.json()?["error"].clone();
    ensure!(
        error["errorCode"] == 65548
            && error["errorName"] == "SERVER_STARTING_UP"
            && error["errorType"] == "INTERNAL_ERROR",
        "unexpected starting FE statement refusal: {error:?}"
    );
    let detail = client.bind_query_details(&post)?;
    ensure!(
        detail.read(None)?.status == 410,
        "starting FE published a query"
    );
    Ok(error)
}

fn exercise_role(
    context: &ScenarioContext,
    role: SessionRole,
    label: &str,
    startup_first: bool,
) -> Result<()> {
    let ordering = if startup_first {
        "startup-first"
    } else {
        "signal-first"
    };
    let root = context.scenario_root().join(format!("{label}-{ordering}"));
    fs::create_dir(&root)?;
    let root = root.canonicalize()?;
    let fe = role == SessionRole::Coordinator;
    let owner = if fe {
        "novarocks-coordinator"
    } else {
        "novarocks-worker-server"
    };
    novarocks_cluster_harness::test_sessions::check_binary(
        context.primary_binary(),
        true,
        &["novarocks-server", owner, "novarocks-node-management"]
            .map(|name| (name.into(), "test-controls".into())),
        context.deadline(),
        &root.join("role-build-info.json"),
    )?;
    let deadline = context
        .deadline()
        .min(Instant::now() + Duration::from_secs(30));
    let http = ReservedTcpPort::new()?;
    let worker_ports = (!fe)
        .then(|| {
            Ok::<_, anyhow::Error>((
                ReservedTcpPort::new()?,
                ReservedTcpPort::new()?,
                ReservedTcpPort::new()?,
            ))
        })
        .transpose()?;
    let port = http.port();
    let installation_id = format!("{label}-startup-test");
    let secrets = ClusterTestSessionPlan::new(deadline)?;
    let token = secrets.fresh_domain_secret()?;
    let rendezvous = RoleRendezvous::bind(&token)?;
    let private = tempfile::Builder::new()
        .prefix("nr-cfg3f-")
        .tempdir_in("/tmp")?;
    let declaration = SessionDeclaration {
        schema_version: DECLARATION_VERSION,
        session_id: format!("cfg3f-{token}"),
        launch_id: format!("{label}-{ordering}-{token}"),
        role,
        lifetime_millis: u64::try_from(
            deadline
                .saturating_duration_since(Instant::now())
                .as_millis(),
        )?,
        liveness_socket: private.path().join("session.sock"),
        handshake_secret: secrets.fresh_domain_secret()?,
        domain_grants: vec![DomainGrant {
            domain: ROLE_LIFECYCLE_DOMAIN.into(),
            grant_id: "hold-startup-publication".into(),
            parameters: json!({"point": ROLE_BEFORE_READY, "token": token}),
        }],
    };
    let declaration_path = private.path().join("session.json");
    declaration.write_private(&declaration_path)?;
    let mut session = RunnerSession::start(declaration)?;
    let (sidecar, discovery) = if let Some((rpc, absent_fe, secondary)) = &worker_ports {
        (
            format!(
                "novarocks.internal-communication.port={}\nnovarocks.internal-communication.control-port={}\n",
                rpc.port(),
                secondary.port()
            ),
            format!("discovery.uri=http://127.0.0.1:{}\n", absent_fe.port()),
        )
    } else {
        (String::new(), String::new())
    };
    // All roles use a fresh state root, dedicated ports and one run-only trust value.
    let etc = private.path().join("etc");
    fs::create_dir(&etc)?;
    fs::write(
        etc.join("node.properties"),
        format!(
            "node.environment=role_startup_test
node.id={installation_id}
node.internal-address=127.0.0.1
node.bind-ip=127.0.0.1
node.data-dir={}
",
            root.join("data").display(),
        ),
    )?;
    fs::write(
        etc.join("config.properties"),
        format!(
            "coordinator={fe}
http-server.http.port={port}
internal-communication.shared-secret={}
{discovery}",
            secrets.fresh_domain_secret()?,
        ),
    )?;
    fs::write(etc.join("novarocks.properties"), sidecar)?;
    let mut command = build_novarocks_command(context.primary_binary(), &etc);
    command
        .arg("--test-session")
        .arg(&declaration_path)
        .current_dir(&root);
    http.release();
    if let Some((rpc, _, secondary)) = worker_ports {
        secondary.release();
        rpc.release();
    }
    let mut process = ManagedProcess::spawn(
        format!("{label}-{ordering}"),
        command,
        ReadyMarker::StdoutContains(format!("{ROLE_LIFECYCLE_HELD} point={ROLE_BEFORE_READY}")),
        deadline.saturating_duration_since(Instant::now()),
        root.join("role.log"),
    )?;
    let outcome = (|| {
        let held = rendezvous.accept(deadline)?;
        let receipt: RoleProcessReceipt =
            RoleProcessReceipt::read_private(&session.process_receipt_path())?;
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;
        let before = info(&client, port)?;
        ensure!(before["nodeId"] == installation_id && before["coordinator"] == fe);
        ensure!(before["starting"] == true && before["state"] == "ACTIVE");
        let starting_refusal = fe
            .then(|| coordinator_starting_refusal(port, deadline, &root.join("starting")))
            .transpose()?;
        let mut stopping_refusal = None;
        let after_ready = if startup_first {
            drop(held);
            process
                .wait_for_log_contains(READY, deadline.saturating_duration_since(Instant::now()))?;
            if !fe {
                process.wait_for_log_contains(
                    WORKER_FIRST_RUNNING_ANNOUNCE,
                    deadline.saturating_duration_since(Instant::now()),
                )?;
            }
            let ready = info(&client, port)?;
            ensure!(ready["starting"] == false && ready["state"] == "ACTIVE");
            process.request_termination()?;
            Some(ready)
        } else {
            process.request_termination()?;
            process.wait_for_log_contains(
                ROLE_TERMINATION_OBSERVED,
                deadline.saturating_duration_since(Instant::now()),
            )?;
            if fe {
                stopping_refusal = Some(coordinator_starting_refusal(
                    port,
                    deadline,
                    &root.join("stopping"),
                )?);
            }
            drop(held);
            None
        };
        let exit = process.wait_for_successful_exit_until(deadline)?;
        let log = process.stdout_log_source();
        let (ready_count, running_announce_count) =
            log.with_bounded_snapshot_reader(4 * 1024 * 1024, |reader, _| {
                let mut text = String::new();
                reader.read_to_string(&mut text)?;
                Ok((
                    text.lines().filter(|line| line.starts_with(READY)).count(),
                    text.lines()
                        .filter(|line| line.starts_with(WORKER_FIRST_RUNNING_ANNOUNCE))
                        .count(),
                ))
            })?;
        fs::write(
            root.join("role-startup.json"),
            serde_json::to_vec_pretty(&json!({
                "role": label, "ordering": ordering, "pid": process.pid(), "native_process_id": receipt.process_id,
                "main_http_port": port, "binary": context.primary_binary(), "before": before,
                "ready": after_ready, "ready_publications": ready_count, "first_running_announcements": running_announce_count,
                "fe_starting_refusal": starting_refusal, "fe_pre_release_stop_refusal": stopping_refusal,
            "exit_code": exit.code(),
            }))?,
        )?;
        ensure!(
            ready_count == usize::from(startup_first),
            "unexpected final publication count"
        );
        ensure!(running_announce_count == usize::from(startup_first && !fe));
        Ok(())
    })();
    let cleanup = session.end_and_join();
    match (outcome, cleanup) {
        (result, Ok(())) => result,
        (Ok(()), Err(error)) => Err(error.into()),
        (Err(primary), Err(cleanup)) => {
            Err(primary.context(format!("startup test-session cleanup: {cleanup}")))
        }
    }
}
