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
//! supervisor; these tests must never revive a third application role or a
//! single all-in-one configuration shape.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use novarocks_observation_markers::READY;
use novarocks_test_support::{ManagedCommand, ManagedProcess, ReadyMarker};

use super::support::*;

const LIFECYCLE_DEBUG_PATH: &str = "/debug/query-lifecycle/latest";

fn spawn_all_in_one(pair: &ConfigPair) -> ManagedProcess {
    let mut command = ManagedCommand::new(env!("CARGO_BIN_EXE_novarocks"));
    command
        .arg("all-in-one")
        .arg("--coordinator-etc-dir")
        .arg(pair.fe_config.path())
        .arg("--worker-etc-dir")
        .arg(pair.be_config.path())
        .env("NO_PROXY", "127.0.0.1,localhost");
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
    // The HTTP/2 listener can reject the first bytes of an HTTP/1 request
    // before write_fmt sends the path. Submit the complete probe together.
    let request = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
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

    pair.release_be();
    let mut backend = spawn_novarocks("be", pair.be_config.path());
    pair.release_fe();
    let mut coordinator = spawn_novarocks("fe", pair.fe_config.path());
    assert_role_scoped_surfaces(&pair);
    coordinator
        .interrupt_and_wait(Duration::from_secs(10))
        .expect("shut down FE cleanly");
    backend
        .interrupt_and_wait(Duration::from_secs(10))
        .expect("shut down BE cleanly");
    assert_grantless_role_output(&coordinator, "FE");
    assert_grantless_role_output(&backend, "BE");

    let mut all_in_one = spawn_all_in_one(&pair);
    assert_role_scoped_surfaces(&pair);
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

fn submit_statement(port: u16, sql: &str) -> serde_json::Value {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let timeout = Some(Duration::from_secs(10));
    stream.set_read_timeout(timeout).unwrap();
    let length = sql.len();
    write!(
        stream,
        "POST /v1/statement HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nX-Trino-User: viewer\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{sql}"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let start = response.find('{').expect("a JSON page");
    let end = response.rfind('}').expect("a JSON page");
    serde_json::from_str(&response[start..=end]).unwrap()
}

/// The same port, configuration and binary with and without the UI files.
#[test]
fn installed_web_ui_files_open_the_ui_and_its_query_links() {
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let install = pair.runtime.path().canonicalize().unwrap().join("install");
    let binary = install_binary(&install);
    install_web_ui(&install);
    pair.release_fe();
    let port = pair.fe_http_port;
    for installed in [true, false] {
        if !installed {
            std::fs::remove_dir_all(install.join("web-ui")).unwrap();
        }
        let mut coordinator = spawn_installed(&binary, "fe", pair.fe_config.path());
        for (path, open) in [
            ("/", 303),
            ("/ui", 303),
            ("/ui/", 200),
            ("/ui/auth/info", 200),
            ("/ui/api/query", 401),
            ("/ui/assets/missing.js", 404),
        ] {
            let status = if installed { open } else { 404 };
            let response = http_request(port, "GET", path);
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{path}: {response}"
            );
        }
        let info = http_request(port, "GET", "/v1/info");
        assert!(info.starts_with("HTTP/1.1 200"), "{info}");
        let page = submit_statement(port, "SELECT 1");
        let link = if installed {
            "/ui#/queries/"
        } else {
            "/v1/query/"
        };
        let id = page["id"].as_str().unwrap();
        let origin = format!("http://127.0.0.1:{port}");
        assert_eq!(page["infoUri"], format!("{origin}{link}{id}"));
        let next = page["nextUri"].as_str().unwrap();
        let next = next.strip_prefix(&origin).unwrap();
        let canceled = http_request_with_user(port, "DELETE", next, Some("viewer"));
        assert!(canceled.starts_with("HTTP/1.1 204"), "{canceled}");
        coordinator
            .interrupt_and_wait(Duration::from_secs(10))
            .unwrap();
        coordinator.release_diagnostics().unwrap();
    }
}

/// Reject incomplete or mismatched launch groups before starting a role.
#[test]
fn binary_rejects_invalid_launch_shapes() {
    let binary = Path::new(env!("CARGO_BIN_EXE_novarocks"));
    assert!(binary.is_file(), "Cargo-built Server binary must exist");
    let _lock = lock_server_binary_smoke();
    let pair = ConfigPair::new();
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
    assert!(!pair.runtime.path().join("data").exists());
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
    let mut coordinator = spawn_novarocks("fe", configured.path());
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
    let mut coordinator = spawn_novarocks("fe", configured.path());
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
fn excessive_batches_fail_coordinator_startup() {
    let _lock = lock_server_binary_smoke();
    let pair = ConfigPair::new();
    let config = pair.fe_config.path();
    let sidecar = config.join("novarocks.properties");
    let original = std::fs::read_to_string(&sidecar).unwrap();
    let base = ["run", "--etc-dir", config.to_str().unwrap()];
    std::fs::write(
        &sidecar,
        format!("{original}\nnovarocks.runtime.task-operation-max-batch-items=33\n"),
    )
    .unwrap();
    assert_rejected(&base, "novarocks.runtime.task-operation-max-batch-items");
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

    assert_eq!(
        property("exchange.max-response-size")["value"]["text"],
        "16777216"
    );
    assert_eq!(
        property("exchange.http-client.max-response-content-length")["value"]["text"],
        "67108864"
    );
    assert_eq!(
        property("novarocks.effective.exchange.target-bytes")["value"]["text"],
        "16777216"
    );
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
    std::fs::write(&config, properties.replace("coordinator=false\n", "")).unwrap();
    let sidecar = worker.join("novarocks.properties");
    let key = "novarocks.runtime.unknown";
    std::fs::write(
        &sidecar,
        format!("{key}=${{ENV:UNRESOLVED_PRIVATE_VALUE}}\n"),
    )
    .unwrap();
    let invalid = invoke(&[]);
    assert_eq!(invalid.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&invalid.stdout).unwrap();
    assert_eq!(report["diagnostics"][0]["key"], key);
    assert_eq!(report["diagnostics"][0]["kind"], "unknown-key");
    assert!(!report.to_string().contains("UNRESOLVED_PRIVATE_VALUE"));
    let changes = report["roles"][0]["required_changes"].as_array().unwrap();
    assert!(changes.iter().any(|change| {
        change["action"] == "delete-key" && change["key"] == key && change["line"] == 1
    }));
    std::fs::remove_file(sidecar).unwrap();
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
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../docs/guides/zh/user-guide/configuration/config-support.md");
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

#[test]
fn authentication_preflight_rejects_fixed_candidates_before_role_side_effects() {
    use std::fs::{read_to_string, write};
    let _lock = lock_server_binary_smoke();
    let mut pair = ConfigPair::new();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    pair.release_all();
    for (role, dir, port) in [
        ("fe", pair.fe_config.path(), pair.fe_http_port),
        ("be", pair.be_config.path(), pair.be_http_port),
    ] {
        let dir = dir.canonicalize().unwrap();
        let file = dir.join("config.properties");
        let original = read_to_string(&file).unwrap();
        let common = format!("{original}http-server.process-forwarded=ACCEPT\n");
        let preview = [
            "run",
            "--etc-dir",
            dir.to_str().unwrap(),
            "--print-config",
            "--format=json",
        ];
        let start = &preview[..3];
        let source = dir.join("ldap");
        let plugin = format!(
            "password-authenticator.name=ldap\nldap.url=ldap://{}\nldap.allow-insecure=true\nldap.user-bind-pattern=uid=${{USER}}:uid=",
            listener.local_addr().unwrap()
        );
        write(&file,format!("{common}http-server.authentication.type=PASSWORD\npassword-authenticator.config-files={},{}\n",source.display(),dir.join("file").display())).unwrap();
        write(
            dir.join("file"),
            format!(
                "password-authenticator.name=file\nfile.password-file={}\n",
                dir.join("passwords").display()
            ),
        )
        .unwrap();
        write(
            dir.join("passwords"),
            "alice:$2y$10$BqTb8hScP5DfcpmHo5PeyugxHz5Ky/qf3wrpD7SNm8sWuA3VlGqsa\n",
        )
        .unwrap();
        write(&source, format!("{plugin}private-fixed\n")).unwrap();
        for args in [&preview[..], start] {
            let out = run_binary(args);
            assert!(!out.status.success());
            let diagnostics = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            assert!(
                diagnostics.contains("ldap.user-bind-pattern")
                    && diagnostics.contains("candidate 2"),
                "{diagnostics}"
            );
            assert!(!diagnostics.contains("private-fixed") && !diagnostics.contains(READY));
        }
        write(&source, format!("{plugin}${{USER}},dc=test\n")).unwrap();
        let out = run_binary(&preview);
        assert!(out.status.success(), "{out:?}");
        let jwt = format!(
            "{common}http-server.authentication.type=JWT\nhttp-server.authentication.jwt.key-file="
        );
        write(&file, format!("{jwt}{}\n", dir.join("invalid").display())).unwrap();
        write(dir.join("invalid"), "private-invalid").unwrap();
        for args in [&preview[..], start] {
            let out = run_binary(args);
            assert!(!out.status.success());
            assert!(!String::from_utf8_lossy(&out.stdout).contains(READY));
            assert!(!String::from_utf8_lossy(&out.stderr).contains("private-invalid"));
        }
        write(
            &file,
            format!("{jwt}http://{}/keys\n", listener.local_addr().unwrap()),
        )
        .unwrap();
        let out = run_binary(&preview);
        assert!(out.status.success(), "{out:?}");
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        TcpListener::bind(("127.0.0.1", port)).unwrap();
        assert!(!pair.runtime.path().join("data").join(role).exists());
    }
}

#[test]
fn both_roles_await_one_cancellable_jwks_fetch_before_listening() {
    check_startup_fetch("JWKS", |dir, address| {
        let file = dir.join("config.properties");
        let original = std::fs::read_to_string(&file).unwrap();
        std::fs::write(
            &file,
            format!(
                "{original}http-server.process-forwarded=ACCEPT\n\
             http-server.authentication.type=JWT\n\
             http-server.authentication.jwt.key-file=http://{address}/keys\n"
            ),
        )
        .unwrap();
    });
}

#[test]
fn both_roles_preview_rules_offline_and_await_one_cancellable_initial_fetch() {
    check_startup_fetch("access control", |dir, address| {
        let source = dir.join("access-control.properties");
        let rules =
            format!("access-control.name=file\nsecurity.config-file=http://{address}/keys\n");
        let preview = [
            "run",
            "--etc-dir",
            dir.to_str().unwrap(),
            "--print-config",
            "--format=json",
        ];
        std::fs::write(&source, format!("{rules}security.json-pointer=invalid\n")).unwrap();
        for args in [&preview[..], &preview[..3]] {
            let out = run_binary(args);
            assert!(!out.status.success());
            assert!(!String::from_utf8_lossy(&out.stdout).contains(READY));
        }
        std::fs::write(source, rules).unwrap();
        let out = run_binary(&preview);
        assert!(out.status.success(), "{out:?}");
    });
}

fn check_startup_fetch(service: &str, configure: impl Fn(&Path, std::net::SocketAddr)) {
    use std::fs::{read_to_string, write};
    let _lock = lock_server_binary_smoke();
    for hang in [false, true] {
        let mut pair = ConfigPair::new();
        pair.release_all();
        for (role, dir, port) in [
            ("fe", pair.fe_config.path(), pair.fe_http_port),
            ("be", pair.be_config.path(), pair.be_http_port),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            configure(dir, listener.local_addr().unwrap());
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            let marker = dir.join("fetch");
            let log = dir.join("process.log");
            std::thread::scope(|scope| {
                let server = scope.spawn(|| {
                    let deadline = Instant::now() + PROCESS_READY_TIMEOUT;
                    let mut stream = loop {
                        match listener.accept() {
                            Ok((socket, _)) => break socket,
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                                std::thread::sleep(Duration::from_millis(10));
                            }
                            Err(e) => panic!("missing startup fetch: {e}"),
                        }
                    };
                    // Accepted sockets can inherit O_NONBLOCK from the listener on BSD.
                    stream.set_nonblocking(false).unwrap();
                    stream.set_read_timeout(Some(PROCESS_READY_TIMEOUT)).unwrap();
                    let mut bytes = vec![];
                    while !bytes.ends_with(b"\r\n\r\n") {
                        let mut byte = [0];
                        stream.read_exact(&mut byte).unwrap();
                        bytes.push(byte[0]);
                    }
                    assert!(bytes.starts_with(b"GET /keys "));
                    TcpListener::bind(("127.0.0.1", port)).unwrap();
                    if hang {
                        write(&marker, "connected").unwrap();
                        assert_eq!(stream.read(&mut [0]).unwrap(), 0);
                    } else {
                        let error = b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        stream.write_all(error).unwrap();
                    }
                });
                if hang {
                    let mut command = ManagedCommand::new(env!("CARGO_BIN_EXE_novarocks"));
                    command.args(["run", "--etc-dir"]).arg(dir);
                    let mut child = ManagedProcess::spawn(
                        format!("cancel {role} initial {service}"),
                        command,
                        ReadyMarker::FileContains {
                            path: marker.clone(),
                            needle: "connected".into(),
                        },
                        PROCESS_READY_TIMEOUT,
                        log.clone(),
                    )
                    .unwrap();
                    child.interrupt_and_wait(Duration::from_secs(10)).unwrap();
                    assert!(!read_to_string(&log).unwrap().contains(READY));
                    child.release_diagnostics().unwrap();
                } else {
                    let out = run_binary(&["run", "--etc-dir", dir.to_str().unwrap()]);
                    assert!(!out.status.success());
                    assert!(!String::from_utf8_lossy(&out.stdout).contains(READY));
                }
                server.join().unwrap();
            });
            assert_eq!(
                listener.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            TcpListener::bind(("127.0.0.1", port)).unwrap();
        }
    }
}
