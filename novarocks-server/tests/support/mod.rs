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

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use novarocks_observation_markers::READY;
use novarocks_test_support::{ManagedCommand, ManagedProcess, ReadyMarker, ReservedTcpPort};
use tempfile::TempDir;

static SERVER_BINARY_SMOKE_LOCK: Mutex<()> = Mutex::new(());

pub(crate) const PROCESS_READY_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) fn lock_server_binary_smoke() -> MutexGuard<'static, ()> {
    SERVER_BINARY_SMOKE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) fn runtime_dir() -> PathBuf {
    let dir = PathBuf::from(".server-binary-smoke-runtime");
    std::fs::create_dir_all(&dir).expect("create server binary smoke runtime dir");
    dir
}

/// Freeze a port through the canonical reservation owner. The reservation is
/// released immediately before its owning role process starts.
pub(crate) fn reserve_port() -> ReservedTcpPort {
    ReservedTcpPort::new().expect("reserve TCP port")
}

pub(crate) fn write_config(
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

pub(crate) struct ConfigPair {
    pub(crate) runtime: TempDir,
    pub(crate) fe_config: TempDir,
    pub(crate) be_config: TempDir,
    pub(crate) fe_http_port: u16,
    pub(crate) be_http_port: u16,
    pub(crate) be_grpc_port: u16,
    pub(crate) be_control_grpc_port: u16,
    pub(crate) fe_http: Option<ReservedTcpPort>,
    pub(crate) be_http: Option<ReservedTcpPort>,
    pub(crate) be_grpc: Option<ReservedTcpPort>,
    pub(crate) be_control_grpc: Option<ReservedTcpPort>,
}

impl ConfigPair {
    pub(crate) fn new() -> Self {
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
        }
    }

    pub(crate) fn release_be(&mut self) {
        drop(self.be_http.take());
        drop(self.be_grpc.take());
        drop(self.be_control_grpc.take());
    }

    pub(crate) fn release_fe(&mut self) {
        drop(self.fe_http.take());
    }

    pub(crate) fn release_all(&mut self) {
        self.release_be();
        self.release_fe();
    }
}

pub(crate) fn spawn_novarocks(role: &str, config_path: &Path) -> ManagedProcess {
    spawn_installed(
        Path::new(env!("CARGO_BIN_EXE_novarocks")),
        role,
        config_path,
    )
}

/// Start the program at `binary`, whose location selects the installation.
pub(crate) fn spawn_installed(binary: &Path, role: &str, config_path: &Path) -> ManagedProcess {
    let mut command = ManagedCommand::new(binary);
    command
        .arg("run")
        .arg("--etc-dir")
        .arg(config_path)
        .env("NO_PROXY", "127.0.0.1,localhost");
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

/// Copy the binary into an installation of its own. The UI files belong next
/// to its `bin`, under `web-ui`.
pub(crate) fn install_binary(root: &Path) -> PathBuf {
    let binary = root.join("bin/novarocks");
    std::fs::create_dir_all(root.join("bin")).unwrap();
    std::fs::copy(env!("CARGO_BIN_EXE_novarocks"), &binary).unwrap();
    binary
}

pub(crate) fn install_web_ui(root: &Path) {
    let package = root.join("web-ui");
    for tree in ["assets", "static"] {
        std::fs::create_dir_all(package.join(tree)).unwrap();
    }
    std::fs::write(package.join("index.html"), "<html>entry</html>").unwrap();
}

pub(crate) fn run_binary(args: &[&str]) -> Output {
    run_installed(Path::new(env!("CARGO_BIN_EXE_novarocks")), args)
}

pub(crate) fn run_installed(binary: &Path, args: &[&str]) -> Output {
    Command::new(binary)
        .args(args)
        .output()
        .expect("run novarocks")
}

pub(crate) fn assert_rejected(args: &[&str], expected: &str) {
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
