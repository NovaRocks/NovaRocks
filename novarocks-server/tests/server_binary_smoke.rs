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

//! External-contract smoke coverage for the `novarocks` server binary.
//!
//! The fixtures deliberately build a normal FE/BE deployable pair. That exact
//! pair must work both as two processes and under the Server-owned all-in-one
//! supervisor; this target must never revive a third application role or a
//! single all-in-one configuration shape.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use novarocks_observation_markers::READY;
use novarocks_test_support::{ManagedCommand, ManagedProcess, ReadyMarker, ReservedTcpPort};
use tempfile::TempDir;

static SERVER_BINARY_SMOKE_LOCK: Mutex<()> = Mutex::new(());

const PROCESS_READY_TIMEOUT: Duration = Duration::from_secs(30);
const LIFECYCLE_DEBUG_PATH: &str = "/debug/query-lifecycle/latest";

fn lock_server_binary_smoke() -> MutexGuard<'static, ()> {
    SERVER_BINARY_SMOKE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn runtime_dir() -> PathBuf {
    let dir = PathBuf::from(".server-binary-smoke-runtime");
    std::fs::create_dir_all(&dir).expect("create server binary smoke runtime dir");
    dir
}

/// Freeze a port through the canonical reservation owner. The reservation is
/// released immediately before its owning role process starts.
fn reserve_port() -> ReservedTcpPort {
    ReservedTcpPort::new().expect("reserve TCP port")
}

fn write_config(
    dir: &Path,
    name: &str,
    coordinator: bool,
    http: u16,
    secondary: u16,
    worker_rpc_and_discovery: Option<(u16, u16)>,
    extra_public: &str,
    extra_sidecar: &str,
) -> TempDir {
    let root = tempfile::Builder::new()
        .prefix(name)
        .tempdir_in(dir)
        .expect("role etc");
    let data = dir.canonicalize().unwrap().join("data").join(name);
    std::fs::write(root.path().join("node.properties"), format!(
        "node.environment=server_binary_smoke\nnode.id={name}\nnode.internal-address=127.0.0.1\nnode.bind-ip=127.0.0.1\nnode.data-dir={}\n",
        data.display(),
    )).expect("write node properties");
    let (settings, discovery) = if let Some((rpc, fe_http)) = worker_rpc_and_discovery {
        (
            format!(
                "novarocks.internal-communication.port={rpc}\nnovarocks.internal-communication.control-port={secondary}"
            ),
            format!("discovery.uri=http://127.0.0.1:{fe_http}\n"),
        )
    } else {
        (
            "novarocks.cluster.heartbeat-interval-ms=100\nnovarocks.cluster.heartbeat-timeout-retries=10".into(),
            String::new(),
        )
    };
    std::fs::write(root.path().join("config.properties"), format!(
        "coordinator={coordinator}\nhttp-server.http.port={http}\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\n{discovery}{extra_public}"
    )).expect("write public config");
    std::fs::write(
        root.path().join("novarocks.properties"),
        format!("{settings}\n{extra_sidecar}"),
    )
    .expect("write sidecar");
    root
}

struct ConfigPair {
    runtime: TempDir,
    fe_config: TempDir,
    be_config: TempDir,
    fe_http_port: u16,
    be_http_port: u16,
    be_grpc_port: u16,
    be_control_grpc_port: u16,
    fe_http: Option<ReservedTcpPort>,
    be_http: Option<ReservedTcpPort>,
    be_grpc: Option<ReservedTcpPort>,
    be_control_grpc: Option<ReservedTcpPort>,
    lifecycle_fault_dir: PathBuf,
}

impl ConfigPair {
    fn new() -> Self {
        let runtime = tempfile::tempdir_in(runtime_dir()).expect("create smoke runtime");
        let fe_http = reserve_port();
        let be_http = reserve_port();
        let be_grpc = reserve_port();
        let be_control_grpc = reserve_port();
        let fe_http_port = fe_http.port();
        let be_http_port = be_http.port();
        let be_grpc_port = be_grpc.port();
        let be_control_grpc_port = be_control_grpc.port();
        let output = runtime.path().canonicalize().unwrap();
        let log = format!("log.path={}/logs/server.log\n", output.display());
        let lifecycle_fault_dir = output.join("query-lifecycle-faults");
        std::fs::create_dir_all(&lifecycle_fault_dir).expect("create lifecycle fault directory");

        let fe_config = write_config(runtime.path(), "fe", true, fe_http_port, 0, None, &log, "");
        let be_config = write_config(
            runtime.path(),
            "be",
            false,
            be_http_port,
            be_control_grpc_port,
            Some((be_grpc_port, fe_http_port)),
            &log,
            "",
        );
        Self {
            runtime,
            fe_config,
            be_config,
            fe_http_port,
            be_http_port,
            be_grpc_port,
            be_control_grpc_port,
            fe_http: Some(fe_http),
            be_http: Some(be_http),
            be_grpc: Some(be_grpc),
            be_control_grpc: Some(be_control_grpc),
            lifecycle_fault_dir,
        }
    }

    fn release_be(&mut self) {
        drop(self.be_http.take());
        drop(self.be_grpc.take());
        drop(self.be_control_grpc.take());
    }

    fn release_fe(&mut self) {
        drop(self.fe_http.take());
    }

    fn release_all(&mut self) {
        self.release_be();
        self.release_fe();
    }
}

fn spawn_novarocks(role: &str, config_path: &Path, debug_env: &[(&str, &Path)]) -> ManagedProcess {
    let mut command = ManagedCommand::new(env!("CARGO_BIN_EXE_novarocks"));
    command
        .arg("run")
        .arg("--etc-dir")
        .arg(config_path)
        .env("NO_PROXY", "127.0.0.1,localhost");
    for (name, value) in debug_env {
        command.env(name, value);
    }
    let role = match role {
        "fe" => "coordinator",
        "be" => "worker",
        _ => panic!("invalid fixture role: {role}"),
    };
    ManagedProcess::spawn(
        format!("novarocks role={role} config={}", config_path.display()),
        command,
        ReadyMarker::StdoutContains(format!("{READY} role={role} ")),
        PROCESS_READY_TIMEOUT,
        config_path.with_extension(format!("{role}.process.log")),
    )
    .unwrap_or_else(|error| panic!("spawn novarocks role={role}: {error:#}"))
}

fn spawn_all_in_one(pair: &ConfigPair, debug_env: &[(&str, &Path)]) -> ManagedProcess {
    let mut command = ManagedCommand::new(env!("CARGO_BIN_EXE_novarocks"));
    command
        .arg("all-in-one")
        .arg("--coordinator-etc-dir")
        .arg(pair.fe_config.path())
        .arg("--worker-etc-dir")
        .arg(pair.be_config.path())
        .env("NO_PROXY", "127.0.0.1,localhost");
    for (name, value) in debug_env {
        command.env(name, value);
    }
    ManagedProcess::spawn(
        format!(
            "novarocks role=all-in-one fe={} be={}",
            pair.fe_config.path().display(),
            pair.be_config.path().display()
        ),
        command,
        ReadyMarker::StdoutContains(format!("{READY} role=coordinator ")),
        PROCESS_READY_TIMEOUT,
        pair.fe_config
            .path()
            .with_extension("all-in-one.process.log"),
    )
    .unwrap_or_else(|error| panic!("spawn novarocks role=all-in-one: {error:#}"))
}

fn http_request(port: u16, method: &str, path: &str) -> String {
    http_request_with_user(port, method, path, None)
}

fn http_request_with_user(port: u16, method: &str, path: &str, user: Option<&str>) -> String {
    let identity = user.map_or(String::new(), |user| format!("X-Trino-User: {user}\r\n"));
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect HTTP listener");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set HTTP read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .expect("set HTTP write timeout");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{identity}Connection: close\r\n\r\n"
    )
    .expect("write HTTP request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read HTTP response");
    response
}

fn scrape_metrics(port: u16) -> String {
    let response = http_request_with_user(port, "GET", "/metrics", Some("observer"));
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .expect("split metrics HTTP response");
    assert!(
        headers.starts_with("HTTP/1.1 200") || headers.starts_with("HTTP/1.0 200"),
        "metrics endpoint returned {headers}"
    );
    body.to_string()
}

fn assert_rejects_management(port: u16, path: &str) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect RPC listener");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set RPC listener read timeout");
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
    )
    .expect("write unauthenticated request");
    let mut response = Vec::new();
    match stream.read_to_end(&mut response) {
        Ok(_) => {
            let is_http2_settings = response.len() >= 9
                && response[3] == 0x04
                && response[4] == 0x00
                && response[5..9] == [0x00; 4]
                && response.len()
                    >= 9 + ((response[0] as usize) << 16)
                        + ((response[1] as usize) << 8)
                        + response[2] as usize;
            let response_text = String::from_utf8_lossy(&response);
            assert!(
                response_text.contains("grpc-status: 16") || is_http2_settings,
                "response must be an unauthenticated gRPC rejection or an HTTP/2 SETTINGS preface: {response_text}"
            );
            assert!(
                !response
                    .windows(b"novarocks_".len())
                    .any(|window| window == b"novarocks_"),
                "RPC listener must not render management data: {response_text}"
            );
        }
        Err(error) => assert_eq!(
            error.kind(),
            std::io::ErrorKind::ConnectionReset,
            "RPC listener must reject unauthenticated HTTP/1 traffic: {error}"
        ),
    }
}

/// The BE-side probe is a family only the BE role registry holds, and one
/// that renders before any query runs: `..._tasks_created_total` is a counter,
/// so a BE that has just bound its management port already publishes it at
/// zero. That keeps "absent from the BE port" a real failure rather than an
/// idle process, and "present on the FE port" a real leak. Its FE counterpart
/// `novarocks_worker_registrations` is the FE's own view of BE membership,
/// which the FE publishes for the same reason.
fn assert_role_scoped_surfaces(pair: &ConfigPair) {
    const BE_OWNED_FAMILY: &str = "novarocks_task_execution_tasks_created_total";
    const FE_OWNED_FAMILY: &str = "novarocks_worker_registrations";

    let info = http_request(pair.fe_http_port, "GET", "/v1/info");
    assert!(
        info.starts_with("HTTP/1.1 200") || info.starts_with("HTTP/1.0 200"),
        "the configured client port must serve Trino info: {info}"
    );
    let main_info = http_request(pair.fe_http_port, "GET", "/v1/info");
    assert!(
        main_info.contains(r#""environment":"server_binary_smoke""#),
        "{main_info}"
    );
    assert!(http_request(pair.fe_http_port, "HEAD", "/v1/statement").starts_with("HTTP/1.1 401"));
    assert!(
        http_request_with_user(pair.fe_http_port, "HEAD", "/v1/statement", Some("alice"))
            .starts_with("HTTP/1.1 200")
    );
    let be_info = http_request(pair.be_http_port, "GET", "/v1/info");
    assert!(
        be_info.starts_with("HTTP/1.1 200")
            && be_info.contains(r#""nodeId":"be""#)
            && be_info.contains(r#""coordinator":false"#),
        "BE primary listener returned unexpected role info: {be_info}"
    );
    assert!(http_request(pair.be_http_port, "HEAD", "/v1/statement").starts_with("HTTP/1.1 404"));
    for port in [pair.fe_http_port, pair.be_http_port] {
        assert!(http_request(port, "HEAD", "/metrics").starts_with("HTTP/1.1 401"));
    }
    assert!(
        http_request(pair.fe_http_port, "POST", "/novarocks/v1/announce")
            .starts_with("HTTP/1.1 401")
    );
    assert!(
        http_request(pair.be_http_port, "POST", "/novarocks/v1/announce")
            .starts_with("HTTP/1.1 404")
    );
    assert_rejects_management(pair.be_grpc_port, "/metrics");
    assert_rejects_management(pair.be_control_grpc_port, "/metrics");

    let fe_metrics = scrape_metrics(pair.fe_http_port);
    assert!(
        fe_metrics.contains(FE_OWNED_FAMILY),
        "FE metrics: {fe_metrics}"
    );
    assert!(
        !fe_metrics.contains(BE_OWNED_FAMILY),
        "FE management leaked BE metrics: {fe_metrics}"
    );
    let be_metrics = scrape_metrics(pair.be_http_port);
    for (metrics, kind) in [(&fe_metrics, "statement"), (&be_metrics, "task")] {
        assert!(metrics.contains(&format!(
            "novarocks_detached_work_current{{kind=\"{kind}\"}} 0"
        )));
        assert!(metrics.contains(&format!(
            "novarocks_detached_work_total{{kind=\"{kind}\",reason=\"deadline\"}} 0"
        )));
    }
    assert!(
        be_metrics.contains(BE_OWNED_FAMILY),
        "BE metrics: {be_metrics}"
    );
    assert!(
        !be_metrics.contains(FE_OWNED_FAMILY),
        "BE management leaked FE metrics: {be_metrics}"
    );

    let debug_response = http_request(pair.fe_http_port, "POST", LIFECYCLE_DEBUG_PATH);
    let expected_status = "404";
    assert!(
        debug_response.starts_with(&format!("HTTP/1.1 {expected_status}"))
            || debug_response.starts_with(&format!("HTTP/1.0 {expected_status}")),
        "FE management debug gate expected {expected_status}: {debug_response}"
    );
    for action in ["arm", "peek", "drain"] {
        let response = http_request(
            pair.fe_http_port,
            "POST",
            &format!("/v1/diagnostics/preparation/statement/{action}"),
        );
        assert!(
            response.starts_with("HTTP/1.1 404") || response.starts_with("HTTP/1.0 404"),
            "unauthorized statement diagnostic route {action}: {response}"
        );
    }
    let hms_response = http_request(pair.fe_http_port, "POST", "/debug/hms-listing-observation");
    assert!(
        hms_response.starts_with("HTTP/1.1 404") || hms_response.starts_with("HTTP/1.0 404"),
        "unauthorized HMS observation route: {hms_response}"
    );
}

fn assert_grantless_role_output(process: &ManagedProcess, role: &str) {
    let output = process.log_contents().expect("read original role output");
    // Keep the actual role output in the test log before ConfigPair drops its temporary files.
    eprintln!("grantless {role} original process output:\n{output}");
    for marker in [
        "NOVAROCKS_MEM_1_M07_ROOT_OBSERVATION_COORDINATOR",
        "NOVAROCKS_MEM_1_M07_EXACT_MYSQL_COORDINATOR",
        "NOVAROCKS_MEM_1_M07_CLOSING_PRESSURE_COORDINATOR",
    ] {
        assert!(
            !output.contains(marker),
            "grantless {role} activated {marker}"
        );
    }
}

fn run_binary(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_novarocks"))
        .args(args)
        .output()
        .expect("run novarocks")
}

fn assert_rejected(args: &[&str], expected: &str) {
    let output = run_binary(args);
    assert!(
        !output.status.success(),
        "args unexpectedly succeeded: {args:?}"
    );
    let diagnostics = format!(
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        diagnostics.contains(expected),
        "expected {expected:?} for {args:?}, got {diagnostics}"
    );
}

/// The same normal FE/BE config pair must bind its role-local listeners first
/// as independent roles and then through the all-in-one supervisor. Dynamic
/// backend admission is intentionally outside this NWT-2 smoke: LNP-5 refuses
/// to restore static membership while the authenticated announce carrier is
/// still owned by NWT-3.
#[test]
fn same_config_pair_has_cross_process_and_all_in_one_listener_parity_without_static_membership() {
    let binary = Path::new(env!("CARGO_BIN_EXE_novarocks"));
    assert!(binary.is_file(), "Cargo-built Server binary must exist");
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let lifecycle_fault_dir = pair.lifecycle_fault_dir.clone();
    // Legacy environment input must not activate diagnostics without authorization.
    let coordinator_debug_env = [(
        novarocks_dev_controls::QUERY_LIFECYCLE_FAULT_DIR_ENV,
        lifecycle_fault_dir.as_path(),
    )];

    pair.release_be();
    let mut backend = spawn_novarocks("be", pair.be_config.path(), &[]);
    pair.release_fe();
    let mut coordinator = spawn_novarocks("fe", pair.fe_config.path(), &coordinator_debug_env);
    assert_role_scoped_surfaces(&pair);
    assert!(
        !pair
            .runtime
            .path()
            .join("data/fe/novarocks/coordinator-state.sqlite")
            .exists()
    );
    coordinator
        .interrupt_and_wait(Duration::from_secs(10))
        .expect("shut down FE cleanly");
    backend
        .interrupt_and_wait(Duration::from_secs(10))
        .expect("shut down BE cleanly");
    assert_grantless_role_output(&coordinator, "FE");
    assert_grantless_role_output(&backend, "BE");

    let mut all_in_one = spawn_all_in_one(&pair, &[]);
    assert_role_scoped_surfaces(&pair);
    assert!(
        !pair
            .runtime
            .path()
            .join("data/fe/novarocks/coordinator-state.sqlite")
            .exists()
    );
    all_in_one
        .request_termination()
        .expect("send SIGTERM to all-in-one roles");
    all_in_one
        .wait_for_successful_exit_until(Instant::now() + Duration::from_secs(10))
        .expect("drain and stop all-in-one roles cleanly after SIGTERM");
    assert_grantless_role_output(&all_in_one, "all-in-one");

    for port in [
        pair.fe_http_port,
        pair.be_http_port,
        pair.be_grpc_port,
        pair.be_control_grpc_port,
    ] {
        let rebound = TcpListener::bind(("127.0.0.1", port)).unwrap_or_else(|error| {
            panic!("port {port} must be reusable after parity smoke: {error}")
        });
        drop(rebound);
    }
    coordinator
        .release_diagnostics()
        .expect("release successful FE smoke output");
    backend
        .release_diagnostics()
        .expect("release successful BE smoke output");
    all_in_one
        .release_diagnostics()
        .expect("release successful supervisor smoke output");
}

/// CLI shape is a binary contract, not merely a parser unit. These cases reject
/// the removed aliases and every incomplete or mismatched launch group before a
/// role runtime is started.
#[test]
fn binary_rejects_removed_and_ambiguous_launch_shapes() {
    let binary = Path::new(env!("CARGO_BIN_EXE_novarocks"));
    assert!(binary.is_file(), "Cargo-built Server binary must exist");
    let _lock = lock_server_binary_smoke();
    let pair = ConfigPair::new();
    assert_rejected(&["standalone", "--role", "fe"], "was retired");
    if !cfg!(debug_assertions) {
        assert_rejected(
            &["run", "--test-session", "unread-declaration.json"],
            "Unknown launcher argument: --test-session",
        );
    }
    assert_rejected(
        &["run", "--port", "9030"],
        "Unknown launcher argument: --port",
    );
    for flag in [
        "--config",
        "--node-config",
        "--secrets-config",
        "--log-levels-file",
    ] {
        assert_rejected(&["run", flag, "old.properties"], "use --etc-dir");
    }
    assert_rejected(&["run", "-Dcoordinator=false"], "-D only supports node.id");
    assert_rejected(&["run", "--jvm-dir", "java"], "native launcher");
    assert_rejected(&["run", "-J-Xmx2G"], "JVM options");
    let fe = pair.fe_config.path().to_str().unwrap();
    assert_rejected(
        &["all-in-one", "--etc-dir", fe],
        "requires --coordinator-etc-dir",
    );
    assert_rejected(
        &["all-in-one", "--coordinator-etc-dir", fe],
        "requires --coordinator-etc-dir",
    );
    assert_rejected(
        &[
            "all-in-one",
            "--coordinator-etc-dir",
            fe,
            "--worker-etc-dir",
            fe,
        ],
        "Expected worker",
    );
    let missing = tempfile::tempdir_in(pair.runtime.path()).unwrap();
    assert_rejected(
        &["run", "--etc-dir", missing.path().to_str().unwrap()],
        "config.properties",
    );
    let file = tempfile::NamedTempFile::new_in(pair.runtime.path()).unwrap();
    assert_rejected(
        &["run", "--etc-dir", file.path().to_str().unwrap()],
        "UnreadableFile(NotADirectory)",
    );
    assert!(!pair.runtime.path().join("logs").exists());
    assert!(
        !pair
            .runtime
            .path()
            .join("data/fe/novarocks/coordinator-state.sqlite")
            .exists()
    );
}

/// Cross-role bind overlap must fail in launch preflight, before logging,
/// data directory creation, or a listener side effect. The reserved port is
/// released solely so a mistaken late bind would be observable here.
#[test]
fn all_in_one_preflight_conflict_has_no_startup_side_effects() {
    let binary = Path::new(env!("CARGO_BIN_EXE_novarocks"));
    assert!(binary.is_file(), "Cargo-built Server binary must exist");
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let conflict_port = pair.fe_http_port;
    let log_dir = pair.runtime.path().join("preflight-logs");
    let log = format!(
        "log.path={}/server.log\n",
        log_dir
            .canonicalize()
            .unwrap_or_else(|_| {
                pair.runtime
                    .path()
                    .canonicalize()
                    .unwrap()
                    .join("preflight-logs")
            })
            .display()
    );
    let conflicting_be = write_config(
        pair.runtime.path(),
        "conflicting-be",
        false,
        pair.be_http_port,
        pair.be_control_grpc_port,
        Some((conflict_port, pair.fe_http_port)),
        &log,
        "",
    );
    let conflicting_fe = write_config(
        pair.runtime.path(),
        "conflicting-fe",
        true,
        pair.fe_http_port,
        0,
        None,
        &log,
        "",
    );
    pair.release_all();
    let output = run_binary(&[
        "all-in-one",
        "--coordinator-etc-dir",
        conflicting_fe.path().to_str().expect("utf8 config path"),
        "--worker-etc-dir",
        conflicting_be.path().to_str().expect("utf8 config path"),
    ]);
    assert!(
        !output.status.success(),
        "conflicting all-in-one launch succeeded"
    );
    let diagnostics = format!(
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        diagnostics.contains("bind endpoint conflict"),
        "{diagnostics}"
    );
    assert!(
        !pair.runtime.path().join("data/conflicting-fe").exists(),
        "preflight created FE data"
    );
    assert!(!log_dir.exists(), "preflight created log directory");
    let rebound = TcpListener::bind(("127.0.0.1", conflict_port))
        .expect("preflight must not start conflicting RPC listener");
    drop(rebound);
}

#[test]
fn ephemeral_http_ports_are_observed_and_failed_second_bind_releases_primary() {
    let _lock = lock_server_binary_smoke();
    let pair = ConfigPair::new();
    let primary = reserve_port();
    let https_occupied = reserve_port();
    let primary_port = primary.port();
    let blocked_https = https_occupied.port();
    let configured = write_config(
        pair.runtime.path(),
        "https-failure",
        true,
        primary_port,
        0,
        None,
        &format!(
            "http-server.https.enabled=true\nhttp-server.https.port={blocked_https}\ninternal-communication.https.required=true\n"
        ),
        "",
    );
    drop(primary);
    let result = run_binary(&["run", "--etc-dir", configured.path().to_str().unwrap()]);
    assert!(!result.status.success(), "second bind was occupied");
    assert!(!String::from_utf8_lossy(&result.stdout).contains(READY));
    assert!(String::from_utf8_lossy(&result.stderr).contains("Address already in use"));
    drop(
        TcpListener::bind(("127.0.0.1", primary_port)).expect("primary must have actually exited"),
    );
    drop(https_occupied);

    let configured = write_config(
        pair.runtime.path(),
        "ephemeral-fe",
        true,
        0,
        0,
        None,
        "",
        "",
    );
    let mut coordinator = spawn_novarocks("fe", configured.path(), &[]);
    let ready = coordinator
        .live_log_line(&|line| line.starts_with(&format!("{READY} role=coordinator ")))
        .unwrap()
        .unwrap();
    let port = |name: &str| {
        ready
            .split_ascii_whitespace()
            .find_map(|field| {
                let (key, value) = field.split_once('=')?;
                (key == name).then(|| value.parse::<u16>().unwrap())
            })
            .unwrap()
    };
    assert!(!ready.contains("trino_port=") && !ready.contains("https_port="));
    let primary = port("http_port");
    assert!(primary > 0);
    assert!(http_request(primary, "HEAD", "/v1/info").starts_with("HTTP/1.1 200"));
    assert!(http_request(primary, "HEAD", "/v1/statement").starts_with("HTTP/1.1 401"));
    assert!(
        http_request_with_user(primary, "HEAD", "/v1/statement", Some("alice"))
            .starts_with("HTTP/1.1 200")
    );
    coordinator
        .interrupt_and_wait(Duration::from_secs(10))
        .unwrap();
    drop(TcpListener::bind(("127.0.0.1", primary)).expect("bound port must be released"));
    coordinator.release_diagnostics().unwrap();

    let configured = write_config(
        pair.runtime.path(),
        "dual-fe",
        true,
        0,
        0,
        None,
        "http-server.https.enabled=true\nhttp-server.https.port=0\ninternal-communication.https.required=true\n",
        "",
    );
    let mut coordinator = spawn_novarocks("fe", configured.path(), &[]);
    let ready = coordinator
        .live_log_line(&|line| line.starts_with(&format!("{READY} role=coordinator ")))
        .unwrap()
        .unwrap();
    let port = |name: &str| {
        ready
            .split_ascii_whitespace()
            .find_map(|v| v.strip_prefix(name))
            .unwrap()
            .parse::<u16>()
            .unwrap()
    };
    let primary = port("http_port=");
    let https = port("https_port=");
    assert!(primary > 0 && https > 0 && primary != https);
    assert!(
        http_request_with_user(primary, "HEAD", "/v1/statement", Some("alice"))
            .starts_with("HTTP/1.1 200")
    );
    coordinator
        .interrupt_and_wait(Duration::from_secs(10))
        .unwrap();
    for port in [primary, https] {
        drop(TcpListener::bind(("127.0.0.1", port)).unwrap());
    }
    coordinator.release_diagnostics().unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn both_roles_respect_deployment_fd_limits_below_the_old_thresholds() {
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    pair.release_all();
    let mut parent_limits = std::mem::MaybeUninit::<libc::rlimit>::uninit();
    // SAFETY: getrlimit writes one valid rlimit on success.
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, parent_limits.as_mut_ptr()) },
        0
    );
    // SAFETY: the successful call initialized both members.
    let parent_limits = unsafe { parent_limits.assume_init() };
    for (role, config, threshold) in [
        ("worker", pair.be_config.path(), 1024_u64),
        ("coordinator", pair.fe_config.path(), 2048_u64),
    ] {
        let soft = (threshold - 1)
            .min(parent_limits.rlim_cur)
            .min(parent_limits.rlim_max - 1);
        let mut command = ManagedCommand::new("/bin/sh");
        command
            .args([
                "-c",
                r#"ulimit -S -n "$1" || exit 1
shift
exec "$@""#,
                "fd-test",
            ])
            .arg(soft.to_string())
            .arg(env!("CARGO_BIN_EXE_novarocks"))
            .args(["run", "--etc-dir"])
            .arg(config)
            .env("NO_PROXY", "127.0.0.1,localhost");
        let mut child = ManagedProcess::spawn(
            format!("limited {role}"),
            command,
            ReadyMarker::StdoutContains(format!("{READY} role={role} ")),
            PROCESS_READY_TIMEOUT,
            config.with_extension(format!("{role}.process.log")),
        )
        .unwrap();
        child.interrupt_and_wait(Duration::from_secs(10)).unwrap();
        let log = std::fs::read_to_string(pair.runtime.path().join("logs/server.log")).unwrap();
        let observed = log
            .lines()
            .rev()
            .find(|line| line.contains("Process file descriptor limits"))
            .expect("process limits");
        let hard = if parent_limits.rlim_max == libc::RLIM_INFINITY {
            u64::MAX
        } else {
            parent_limits.rlim_max
        };
        assert!(
            observed.contains(&format!("soft={soft} "))
                && observed.contains(&format!("hard={hard} ")),
            "{observed}"
        );
        child.release_diagnostics().unwrap();
        for port in [
            pair.fe_http_port,
            pair.be_grpc_port,
            pair.be_control_grpc_port,
            pair.be_http_port,
        ] {
            let _listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
        }
    }
    let mut after = std::mem::MaybeUninit::<libc::rlimit>::uninit();
    // SAFETY: same successful initialization contract as the first query.
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, after.as_mut_ptr()) },
        0
    );
    // SAFETY: getrlimit succeeded.
    let after = unsafe { after.assume_init() };
    assert_eq!(
        (after.rlim_cur, after.rlim_max),
        (parent_limits.rlim_cur, parent_limits.rlim_max)
    );
}

#[test]
fn retired_task_count_keys_and_excessive_batches_fail_coordinator_startup() {
    let _lock = lock_server_binary_smoke();
    let pair = ConfigPair::new();
    let config = pair.fe_config.path();
    let sidecar = config.join("novarocks.properties");
    let original = std::fs::read_to_string(&sidecar).unwrap();
    let base = ["run", "--etc-dir", config.to_str().unwrap()];
    for key in [
        "novarocks.runtime.task-max-active-tasks-per-backend",
        "novarocks.runtime.task-max-active-tasks-per-worker",
        "novarocks.runtime.task-max-tasks-per-participation",
    ] {
        std::fs::write(&sidecar, format!("{original}\n{key}=1\n")).unwrap();
        let mut inspection = base.to_vec();
        inspection.extend(["--print-config", "--format", "json"]);
        let rejected = run_binary(&inspection);
        assert!(!rejected.status.success(), "{key}: {rejected:?}");
        let rejected: serde_json::Value = serde_json::from_slice(&rejected.stdout).unwrap();
        let changes = rejected["roles"][0]["required_changes"].as_array().unwrap();
        assert!(
            changes
                .iter()
                .any(|change| change["action"] == "delete-key" && change["key"] == key)
        );
        assert_rejected(&base, key);
    }
    std::fs::write(
        &sidecar,
        format!("{original}\nnovarocks.runtime.task-operation-max-batch-items=33\n"),
    )
    .unwrap();
    assert_rejected(
        &base,
        "task_operation_max_batch_items must be between 1 and 32",
    );
}

#[test]
fn print_config_uses_the_launch_preparation_and_never_initializes_the_role() {
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let fe = pair.fe_config.path().to_str().unwrap();
    let base = ["run", "--etc-dir", fe];
    let run = |tail: &[&str]| {
        let mut args = base.to_vec();
        args.extend_from_slice(tail);
        run_binary(&args)
    };
    let expect_ambiguous = |tail: &[&str], message: &str| {
        let mut args = base.to_vec();
        args.extend_from_slice(tail);
        assert_rejected(&args, message);
    };
    expect_ambiguous(&["--format", "json"], "--format");
    if cfg!(debug_assertions) {
        expect_ambiguous(
            &[
                "--print-config",
                "--test-session",
                "unread-declaration.json",
            ],
            "--print-config",
        );
    }

    #[cfg(unix)]
    let original_permissions = {
        use std::os::unix::fs::PermissionsExt;
        let original = std::fs::metadata(fe).unwrap().permissions();
        std::fs::set_permissions(fe, std::fs::Permissions::from_mode(0o555)).unwrap();
        original
    };
    // All five port reservations are still live during both output modes.
    let output = run(&["--print-config", "--format", "json"]);
    let table = run(&["--print-config"]);
    #[cfg(unix)]
    std::fs::set_permissions(fe, original_permissions).unwrap();
    assert!(output.status.success(), "{:?}", output);
    assert!(table.status.success(), "{:?}", table);
    let document: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(document["schema_version"], 2);
    assert_eq!(document["outcome"], "prepared");
    let role = &document["roles"][0];
    assert_eq!(role["role"], "coordinator");
    assert_eq!(role["node"], "fe");
    let properties = role["properties"].as_array().unwrap();
    let secret = properties
        .iter()
        .find(|row| row["key"] == "internal-communication.shared-secret")
        .unwrap();
    assert_eq!(secret["value"]["state"], "redacted");
    assert!(secret["value"]["text"].is_null() && secret["default"]["value"].is_null());
    assert!(
        role["missing_default_protections"]
            .as_array()
            .unwrap()
            .iter()
            .any(|gap| gap["key"] == "query.max-memory" && gap["owner"] == "novarocks-memory")
    );
    const SECRET: &str = "0123456789abcdef0123456789abcdef";
    let table = String::from_utf8(table.stdout).unwrap();
    assert!(!table.contains(SECRET));
    assert!(!String::from_utf8(output.stdout).unwrap().contains(SECRET));
    assert!(!pair.runtime.path().join("data").exists());
    assert!(!pair.runtime.path().join("logs").exists());
    assert!(
        !pair
            .runtime
            .path()
            .join("data/fe/novarocks/coordinator-state.sqlite")
            .exists()
    );

    let config = pair.fe_config.path().join("config.properties");
    let original = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!("{original}plugin.dir=/example/plugins\nquery.max-memory=1GB\n"),
    )
    .unwrap();
    let rejected = run(&["--print-config", "--format", "json"]);
    let startup = run(&[]);
    assert!(!rejected.status.success() && !startup.status.success());
    let rejected: serde_json::Value = serde_json::from_slice(&rejected.stdout).unwrap();
    assert_eq!(rejected["outcome"], "rejected");
    let message = rejected["diagnostics"][0]["message"].as_str().unwrap();
    assert!(String::from_utf8_lossy(&startup.stderr).contains(message));
    let required_changes = rejected["roles"][0]["required_changes"].as_array().unwrap();
    for key in ["plugin.dir", "query.max-memory"] {
        assert!(
            required_changes
                .iter()
                .any(|change| change["action"] == "delete-key" && change["key"] == key)
        );
    }
    std::fs::write(config, original).unwrap();

    pair.release_fe();
    let mut process = spawn_novarocks("fe", pair.fe_config.path(), &[]);
    let log = process.log_contents().unwrap();
    for expected in table.lines() {
        assert!(
            log.lines().any(|line| line.contains(expected)),
            "missing startup INFO line {expected:?}"
        );
    }
    assert!(!log.contains(SECRET));
    process.stop().unwrap();
}

#[test]
fn preview_reports_configured_role_and_path_sources_without_startup() {
    let _lock = lock_server_binary_smoke();
    let pair = ConfigPair::new();
    let root = pair.runtime.path().canonicalize().unwrap();
    let worker = pair.be_config.path().canonicalize().unwrap();
    let caller = root.join("caller");
    std::fs::create_dir(&caller).unwrap();
    let config = worker.join("config.properties");
    let properties = std::fs::read_to_string(&config).unwrap();
    let invoke = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_novarocks"))
            .current_dir(&caller)
            .args([
                "--etc-dir",
                worker.to_str().unwrap(),
                "run",
                "--print-config",
                "--format=json",
            ])
            .args(args)
            .output()
            .unwrap()
    };
    let preview = invoke(&[
        "--verbose",
        "--data-dir=override",
        "--pid-file=managed/pid",
        "-D",
        "node.id=from-cli",
    ]);
    assert!(preview.status.success(), "{preview:?}");
    let report: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert!(!report.to_string().contains("state-store"));
    assert!(!report.to_string().contains("coordinator-state.sqlite"));
    let role = &report["roles"][0];
    assert_eq!(role["role"], "worker");
    assert_eq!(role["node"], "from-cli");
    assert_eq!(
        role["pid_file"],
        caller.join("managed/pid").to_str().unwrap()
    );
    assert_eq!(role["pid_file_origin"], "command-line");
    assert!(!caller.join("managed").exists());
    let property = |key| {
        role["properties"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["key"] == key)
            .unwrap()
    };
    assert_eq!(property("node.id")["origin"], "command-line");
    assert_eq!(property("node.id")["value"]["text"], "from-cli");
    assert_eq!(property("node.data-dir")["origin"], "command-line");
    assert_eq!(
        property("node.data-dir")["value"]["text"],
        caller.join("override").to_str().unwrap()
    );
    assert!(!caller.join("override").exists());

    let partitioning_budget = "driver.max-page-partitioning-buffer-size";
    let default_budget = property(partitioning_budget);
    assert_eq!(default_budget["origin"], "default");
    assert_eq!(default_budget["value"]["text"], "33554432");
    std::fs::write(&config, format!("{properties}\n{partitioning_budget}=1B\n")).unwrap();
    let preview = invoke(&[]);
    assert!(preview.status.success(), "{preview:?}");
    let report: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    let explicit_budget = report["roles"][0]["properties"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["key"] == partitioning_budget)
        .unwrap();
    assert_eq!(explicit_budget["origin"], "explicit");
    assert_eq!(explicit_budget["file"], "config.properties");
    assert_eq!(explicit_budget["value"]["text"], "1");
    std::fs::write(&config, &properties).unwrap();

    let invalid = invoke(&["-Dnode.id=bad value"]);
    assert_eq!(invalid.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&invalid.stdout).unwrap();
    assert_eq!(report["roles"][0]["role"], "worker");
    assert_eq!(report["diagnostics"][0]["key"], "-Dnode.id");
    assert_eq!(report["diagnostics"][0]["file"], "command line");

    for raw in ["perhaps", "${ENV:NOVAROCKS_CFG_TEST_MISSING_ROLE}"] {
        std::fs::write(
            &config,
            properties.replace("coordinator=false", &format!("coordinator={raw}")),
        )
        .unwrap();
        let invalid = invoke(&[]);
        assert_eq!(invalid.status.code(), Some(1));
        let report: serde_json::Value = serde_json::from_slice(&invalid.stdout).unwrap();
        assert_eq!(report["schema_version"], 2);
        assert!(report["roles"][0]["role"].is_null());
        assert_eq!(report["diagnostics"][0]["key"], "coordinator");
        assert_eq!(report["diagnostics"][0]["line"], 1);
    }
    std::fs::remove_file(worker.join("novarocks.properties")).unwrap();
    std::fs::write(&config, properties.replace("coordinator=false\n", "")).unwrap();
    std::fs::write(
        worker.join("novarocks.properties"),
        "novarocks.local-client.port=0\n",
    )
    .unwrap();
    let retired = invoke(&[]);
    assert_eq!(retired.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&retired.stdout).unwrap();
    assert_eq!(
        report["diagnostics"][0]["key"],
        "novarocks.local-client.port"
    );
    std::fs::remove_file(worker.join("novarocks.properties")).unwrap();
    let warning = invoke(&[]);
    assert!(warning.status.success(), "{warning:?}");
    assert!(
        String::from_utf8_lossy(&warning.stderr)
            .contains("worker directories must set coordinator=false")
    );
    let report: serde_json::Value = serde_json::from_slice(&warning.stdout).unwrap();
    assert_eq!(report["roles"][0]["role"], "coordinator");
    assert_eq!(report["roles"][0]["pid_file_origin"], "launcher-default");
    assert!(!root.join("data").exists());
}

#[test]
fn launcher_refuses_aliases_between_logs_and_instance_records() {
    let _lock = lock_server_binary_smoke();
    let pair = ConfigPair::new();
    let etc = pair.fe_config.path().to_str().unwrap();
    let root = pair.runtime.path().canonicalize().unwrap();
    let configured = root.join("logs/server.log");
    assert_rejected(
        &[
            "run",
            "--etc-dir",
            etc,
            "--pid-file",
            configured.to_str().unwrap(),
        ],
        "conflicts with the PID file",
    );
    assert!(!configured.exists());
    assert!(!root.join("logs").exists());

    let launcher = root.join("launcher.log");
    let server = root.join("server.log");
    std::fs::write(&launcher, []).unwrap();
    std::fs::hard_link(&launcher, &server).unwrap();
    assert_rejected(
        &[
            "start",
            "--etc-dir",
            etc,
            "--launcher-log-file",
            launcher.to_str().unwrap(),
            "--server-log-file",
            server.to_str().unwrap(),
        ],
        "conflicts with the launcher log",
    );
    assert_eq!(std::fs::metadata(&launcher).unwrap().len(), 0);
    assert!(!root.join("data").exists());
}

#[test]
fn published_support_matrix_matches_the_binary_output() {
    let generated = run_binary(&["--config-support"]);
    assert!(generated.status.success(), "{:?}", generated);
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../docs/guides/deployment/config-support.md");
    let published = std::fs::read(&path).unwrap_or_else(|error| {
        panic!(
            "Read {}: {error}. Regenerate with novarocks --config-support.",
            path.display()
        )
    });
    assert!(
        generated.stdout == published,
        "Regenerate {} with novarocks --config-support",
        path.display()
    );
}
