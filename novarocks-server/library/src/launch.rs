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

//! Pure server launch resolution. This module performs no logging, runtime,
//! StateStore, directory, or listener side effect.

mod role_inputs;

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use novarocks_cluster_types::ClusterRole;

use crate::{
    app_config::{NovaRocksConfig, role_settings::apply_runtime_and_state},
    deployment_config::{EffectiveReport, RoleDirectory, RoleObservation},
    logging::LoggingSettings,
    rpc_trust::{
        RpcTrustSnapshot, build_directory_rpc_trust_snapshot, ensure_all_in_one_trust_homogeneous,
    },
};
pub(crate) use role_inputs::RoleHttpConfig;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LaunchAction {
    Run,
    Start,
    Stop,
    Restart,
    Kill,
    Status,
    AllInOne,
}

impl LaunchAction {
    fn parse(arg: &str) -> Option<Self> {
        Some(match arg {
            "run" => Self::Run,
            "start" => Self::Start,
            "stop" => Self::Stop,
            "restart" => Self::Restart,
            "kill" => Self::Kill,
            "status" => Self::Status,
            "all-in-one" => Self::AllInOne,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PrintConfigFormat {
    #[default]
    Table,
    Json,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LaunchArgs {
    pub action: LaunchAction,
    pub etc_dir: Option<PathBuf>,
    pub coordinator_etc_dir: Option<PathBuf>,
    pub worker_etc_dir: Option<PathBuf>,
    pub data_dir: Option<PathBuf>,
    pub pid_file: Option<PathBuf>,
    pub launcher_log_file: Option<PathBuf>,
    pub server_log_file: Option<PathBuf>,
    pub node_id: Option<String>,
    pub print_config: Option<PrintConfigFormat>,
    pub verbose: bool,
    #[cfg(novarocks_dev_controls)]
    pub test_session_paths: Vec<PathBuf>,
}

pub fn parse_launch_args(args: &[String]) -> Result<Option<LaunchArgs>, String> {
    use std::collections::BTreeMap;

    let mut action = None;
    let mut paths = BTreeMap::new();
    let mut print_config = false;
    let mut format = None;
    let mut verbose = false;
    let mut node_id = None;
    #[cfg(novarocks_dev_controls)]
    let mut test_session_paths = Vec::new();
    let mut args = args.iter().map(String::as_str);
    while let Some(arg) = args.next() {
        let (key, inline) = arg
            .split_once('=')
            .map_or((arg, None), |(key, value)| (key, Some(value)));
        let mut value = || {
            inline
                .or_else(|| args.next().filter(|arg| !arg.starts_with('-')))
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("missing value for {key}"))
        };
        match key {
            "--help" | "-h" if inline.is_none() => return Ok(None),
            "--verbose" | "-v" if inline.is_none() => verbose = true,
            "--print-config" if inline.is_none() => {
                if std::mem::replace(&mut print_config, true) {
                    return Err("--print-config may only be supplied once".into());
                }
            }
            "--format" => {
                let selected = match value()? {
                    "table" => PrintConfigFormat::Table,
                    "json" => PrintConfigFormat::Json,
                    _ => return Err("--format requires table or json".into()),
                };
                if format.replace(selected).is_some() {
                    return Err("--format may only be supplied once".into());
                }
            }
            "--etc-dir"
            | "--data-dir"
            | "--pid-file"
            | "--launcher-log-file"
            | "--server-log-file"
            | "--coordinator-etc-dir"
            | "--worker-etc-dir" => {
                if paths.insert(key, PathBuf::from(value()?)).is_some() {
                    return Err(format!("{key} may only be supplied once"));
                }
            }
            #[cfg(novarocks_dev_controls)]
            "--test-session" => {
                let path = PathBuf::from(value()?);
                if test_session_paths.contains(&path) || test_session_paths.len() == 2 {
                    return Err(
                        "test-session declarations must be distinct and bounded by the two roles"
                            .into(),
                    );
                }
                test_session_paths.push(path);
            }
            "-D" | "-Dnode.id" | "-Dcoordinator" => {
                let (property, value) = if key == "-D" {
                    let binding = value()?;
                    binding.split_once('=').ok_or("-D requires node.id=ID")?
                } else {
                    (&key[2..], inline.ok_or("-D requires node.id=ID")?)
                };
                if property != "node.id" {
                    return Err(
                        "-D only supports node.id=ID; set coordinator in config.properties".into(),
                    );
                }
                if node_id.replace(value.to_owned()).is_some() {
                    return Err("-Dnode.id may only be supplied once".into());
                }
            }
            "--config" | "--node-config" | "--secrets-config" | "--log-levels-file" => {
                return Err(format!(
                    "{key} is not supported; use --etc-dir and configuration properties"
                ));
            }
            "--jvm-dir" | "--jvm-config" | "--launcher-config" => {
                return Err(format!("{key} is not supported by the native launcher"));
            }
            "standalone" | "--role" | "--fe-etc-dir" | "--be-etc-dir" => {
                return Err(format!(
                    "{key} was retired; use run --etc-dir DIRECTORY or all-in-one --coordinator-etc-dir DIRECTORY --worker-etc-dir DIRECTORY"
                ));
            }
            key if key.starts_with("-D") => {
                return Err("-D only supports node.id=ID".into());
            }
            key if key.starts_with("-J") => {
                return Err("-J JVM options are not supported by the native launcher".into());
            }
            key if inline.is_none() && LaunchAction::parse(key).is_some() => {
                if action.replace(LaunchAction::parse(key).unwrap()).is_some() {
                    return Err("Specify one launcher command".into());
                }
            }
            _ => return Err(format!("Unknown launcher argument: {key}")),
        }
    }

    let action = action.ok_or("Specify a launcher command")?;
    let coordinator_etc_dir = paths.remove("--coordinator-etc-dir");
    let worker_etc_dir = paths.remove("--worker-etc-dir");
    if action == LaunchAction::AllInOne {
        if coordinator_etc_dir.is_none() || worker_etc_dir.is_none() {
            return Err("all-in-one requires --coordinator-etc-dir and --worker-etc-dir".into());
        }
        if !paths.is_empty() || node_id.is_some() {
            return Err(
                "all-in-one uses only its coordinator and worker configuration directories".into(),
            );
        }
    } else if coordinator_etc_dir.is_some() || worker_etc_dir.is_some() {
        return Err("The coordinator and worker directory options require all-in-one".into());
    }
    if matches!(
        action,
        LaunchAction::Stop | LaunchAction::Kill | LaunchAction::Status
    ) && (node_id.is_some()
        || paths.contains_key("--launcher-log-file")
        || paths.contains_key("--server-log-file"))
    {
        return Err("Node ID and log file options apply only to run, start, or restart".into());
    }
    if print_config && !matches!(action, LaunchAction::Run | LaunchAction::AllInOne) {
        return Err("--print-config requires run or all-in-one".into());
    }
    if format.is_some() && !print_config {
        return Err("--format requires --print-config".into());
    }
    #[cfg(novarocks_dev_controls)]
    if !test_session_paths.is_empty()
        && (print_config || !matches!(action, LaunchAction::Run | LaunchAction::AllInOne))
    {
        return Err("--test-session requires an actual foreground run".into());
    }
    Ok(Some(LaunchArgs {
        action,
        etc_dir: paths.remove("--etc-dir"),
        coordinator_etc_dir,
        worker_etc_dir,
        data_dir: paths.remove("--data-dir"),
        pid_file: paths.remove("--pid-file"),
        launcher_log_file: paths.remove("--launcher-log-file"),
        server_log_file: paths.remove("--server-log-file"),
        node_id,
        print_config: print_config.then(|| format.unwrap_or_default()),
        verbose,
        #[cfg(novarocks_dev_controls)]
        test_session_paths,
    }))
}

pub(crate) struct LaunchLocation {
    pub cwd: PathBuf,
    pub install_root: PathBuf,
}

impl LaunchLocation {
    pub(crate) fn observe() -> Result<Self> {
        let cwd = std::env::current_dir().context("observe the process startup directory")?;
        let executable = std::env::current_exe()
            .context("identify the NovaRocks installation")?
            .canonicalize()
            .context("resolve the NovaRocks executable")?;
        let binary_dir = executable
            .parent()
            .context("the NovaRocks executable has no directory")?;
        let install_root = match (binary_dir.file_name(), binary_dir.parent()) {
            (Some(name), Some(parent)) if name == "bin" => parent,
            _ => binary_dir,
        };
        Ok(Self {
            cwd,
            install_root: install_root.to_owned(),
        })
    }

    pub(crate) fn etc_dir(&self, explicit: Option<&Path>) -> PathBuf {
        explicit.map_or_else(|| self.install_root.join("etc"), |path| self.cwd.join(path))
    }

    pub(crate) fn pid_file(&self, explicit: Option<&Path>, data_dir: &Path) -> InstancePidFile {
        InstancePidFile {
            path: explicit.map_or_else(
                || data_dir.join("var/run/launcher.pid"),
                |path| self.cwd.join(path),
            ),
            explicit: explicit.is_some(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct InstancePidFile {
    pub(crate) path: PathBuf,
    pub(crate) explicit: bool,
}

#[derive(Clone)]
pub struct RoleConfig {
    pub role: ClusterRole,
    pub path: PathBuf,
    pub data_dir: PathBuf,
    pub(crate) pid_file: Option<InstancePidFile>,
    pub config: NovaRocksConfig,
    pub rpc_trust: RpcTrustSnapshot,
    pub worker_rpc_listeners: Option<WorkerRpcListeners>,
    pub discovery_announce_urls: Vec<url::Url>,
    pub(crate) http: RoleHttpConfig,
    pub(crate) logging: LoggingSettings,
    pub(crate) report: EffectiveReport,
    #[cfg(novarocks_dev_controls)]
    pub test_session: Option<novarocks_dev_controls::liveness::PreparedRoleSession>,
    endpoints: Vec<BindEndpoint>,
    process: ProcessCompatibilityProjection,
}

impl RoleConfig {
    /// Role-local protection facts, with sensitive limits already removed.
    pub fn memory_protections(
        &self,
    ) -> impl Iterator<Item = (&str, &crate::deployment_config::ProtectionReport)> {
        self.report
            .properties
            .iter()
            .filter_map(|row| Some((row.property.as_str(), row.protection.as_ref()?)))
    }
}

#[derive(Clone, Debug)]
pub struct WorkerRpcListeners {
    pub bind_ip: IpAddr,
    pub data_port: u16,
    pub control_port: u16,
}

#[expect(
    clippy::large_enum_variant,
    reason = "ResolvedServerLaunch is constructed once during startup and immediately moved into its role runner; boxing the 6 KiB AllInOne pair adds an allocation and changes this public launch type without reducing repeated or hot-path storage."
)]
#[derive(Clone)]
pub enum ResolvedServerLaunch {
    Fe(RoleConfig),
    Be(RoleConfig),
    AllInOne { fe: RoleConfig, be: RoleConfig },
}

pub fn resolve_server_launch(args: LaunchArgs) -> Result<ResolvedServerLaunch> {
    let location = LaunchLocation::observe()?;
    let mut observations = role_observations(&args, &location);
    let prepared = prepare_launch(args, &location, &mut observations);
    print_warnings(&observations);
    prepared
}

pub(crate) fn print_warnings(observations: &[RoleObservation]) {
    for warning in observations.iter().flat_map(|slot| &slot.warnings) {
        eprintln!("Warning: {warning}");
    }
}

pub(crate) fn role_observations(
    args: &LaunchArgs,
    location: &LaunchLocation,
) -> Vec<RoleObservation> {
    let capture = args.print_config.is_some();
    if args.action == LaunchAction::AllInOne {
        vec![
            RoleObservation::new(
                location.etc_dir(args.coordinator_etc_dir.as_deref()),
                Some(ClusterRole::Coordinator),
                capture,
            ),
            RoleObservation::new(
                location.etc_dir(args.worker_etc_dir.as_deref()),
                Some(ClusterRole::Worker),
                capture,
            ),
        ]
    } else {
        vec![RoleObservation::new(
            location.etc_dir(args.etc_dir.as_deref()),
            None,
            capture,
        )]
    }
}

pub(crate) fn prepare_launch(
    args: LaunchArgs,
    location: &LaunchLocation,
    observations: &mut [RoleObservation],
) -> Result<ResolvedServerLaunch> {
    let resolved = match observations {
        [slot] => {
            let mut role = prepare_role(
                location,
                slot,
                args.data_dir.as_deref(),
                args.node_id.as_deref(),
                matches!(args.action, LaunchAction::Start | LaunchAction::Restart).then(|| {
                    args.server_log_file
                        .as_ref()
                        .map(|path| location.cwd.join(path))
                }),
            )?;
            role.pid_file = Some(location.pid_file(args.pid_file.as_deref(), &role.data_dir));
            match role.role {
                ClusterRole::Coordinator => ResolvedServerLaunch::Fe(role),
                ClusterRole::Worker => ResolvedServerLaunch::Be(role),
            }
        }
        [coordinator, worker] => {
            let coordinator = prepare_role(location, coordinator, None, None, None);
            let worker = prepare_role(location, worker, None, None, None);
            let (fe, be) = (coordinator?, worker?);
            ensure_no_endpoint_overlap(&fe.endpoints, &be.endpoints)?;
            if fe.process != be.process || fe.logging != be.logging {
                bail!(
                    "all-in-one process configuration mismatch between {} and {}: logging, process memory and data runtime sizing must match",
                    fe.path.display(),
                    be.path.display()
                );
            }
            ensure_all_in_one_trust_homogeneous(&fe.config, &be.config)?;
            ResolvedServerLaunch::AllInOne { fe, be }
        }
        _ => unreachable!("validated launch shape"),
    };
    #[cfg(novarocks_dev_controls)]
    let mut resolved = resolved;
    #[cfg(novarocks_dev_controls)]
    assign_test_sessions(&mut resolved, args.test_session_paths)?;
    Ok(resolved)
}

#[cfg(novarocks_dev_controls)]
fn assign_test_sessions(resolved: &mut ResolvedServerLaunch, paths: Vec<PathBuf>) -> Result<()> {
    use novarocks_dev_controls::session::{SessionDeclaration, SessionRole};
    let mut declarations = Vec::new();
    for path in paths {
        let declaration = SessionDeclaration::read_bounded(&path)?;
        if declarations
            .iter()
            .any(|(_, role)| *role == declaration.role)
        {
            bail!("test-session role declaration is duplicated");
        }
        let valid = matches!(
            (&*resolved, declaration.role),
            (ResolvedServerLaunch::Fe(_), SessionRole::Coordinator)
                | (ResolvedServerLaunch::Be(_), SessionRole::Worker)
                | (ResolvedServerLaunch::AllInOne { .. }, _)
        );
        if !valid {
            bail!("test-session declaration does not match the selected role");
        }
        declarations.push((path, declaration.role));
    }
    // Validate the complete role set before consuming any declaration.
    for (path, role) in declarations {
        let prepared =
            novarocks_dev_controls::liveness::PreparedRoleSession::read_and_claim(&path, role)?;
        match (resolved as &mut ResolvedServerLaunch, role) {
            (ResolvedServerLaunch::Fe(config), SessionRole::Coordinator)
            | (ResolvedServerLaunch::AllInOne { fe: config, .. }, SessionRole::Coordinator)
            | (ResolvedServerLaunch::Be(config), SessionRole::Worker)
            | (ResolvedServerLaunch::AllInOne { be: config, .. }, SessionRole::Worker) => {
                config.test_session = Some(prepared)
            }
            _ => unreachable!("validated test-session role set"),
        }
    }
    Ok(())
}

fn prepare_role(
    location: &LaunchLocation,
    slot: &mut RoleObservation,
    data_dir: Option<&Path>,
    node_id: Option<&str>,
    background_log: Option<Option<PathBuf>>,
) -> Result<RoleConfig> {
    #[cfg(not(debug_assertions))]
    crate::app_config::reject_fault_injection_environment()?;
    let input = RoleDirectory::read(slot, location, data_dir, node_id)?;
    let defaulted = input.defaulted_coordinator();
    prepare_role_config(input, slot, background_log).map_err(|error| {
        if defaulted
            && error
                .downcast_ref::<crate::deployment_config::Diagnostic>()
                .is_none()
        {
            error.context(crate::deployment_config::DEFAULT_COORDINATOR_HINT)
        } else {
            error
        }
    })
}

fn prepare_role_config(
    mut input: RoleDirectory,
    slot: &mut RoleObservation,
    background_log: Option<Option<PathBuf>>,
) -> Result<RoleConfig> {
    let expected = input.role();
    let path = input.etc_dir().to_owned();
    let data_dir = input.data_dir().to_owned();
    let mut config = NovaRocksConfig::default();
    config.cluster.role = expected;
    let role_addresses = role_inputs::apply_endpoints(&mut input, &mut config);
    slot.warnings = input.take_warnings();
    let role_addresses = role_addresses?;
    let (worker_rpc_listeners, published_worker_rpc) = match role_addresses.worker_rpc {
        Some(rpc) => (Some(rpc.listeners), Some(rpc.published)),
        None => (None, None),
    };
    let endpoints = role_bind_endpoints(
        expected,
        &role_addresses.http,
        worker_rpc_listeners.as_ref(),
    )?;
    apply_runtime_and_state(&mut input, &mut config)?;
    config.cluster.validate().map_err(anyhow::Error::msg)?;
    let logging = LoggingSettings::prepare_for_launch(&mut input, background_log)?;
    ensure_no_endpoint_overlap(&endpoints, &[])?;
    let rpc_trust = build_directory_rpc_trust_snapshot(
        expected,
        config
            .native_trust
            .as_ref()
            .expect("prepared RPC trust inputs"),
        published_worker_rpc,
        &role_addresses.pem_sources,
    )
    .with_context(|| {
        format!(
            "prepare {} RPC trust for {}",
            role_name(expected),
            path.display()
        )
    })?;
    slot.catalog_preparation_started = true;
    config.prepared_catalogs = Some(crate::deployment_config::prepare_role_catalogs(&mut input)?);
    let report = input.finish()?;
    let process = ProcessCompatibilityProjection::from_config(&config)?;
    Ok(RoleConfig {
        role: expected,
        path,
        data_dir,
        pid_file: None,
        process,
        config,
        rpc_trust,
        worker_rpc_listeners,
        discovery_announce_urls: role_addresses.discovery_announce_urls,
        http: role_addresses.http,
        logging,
        report,
        #[cfg(novarocks_dev_controls)]
        test_session: None,
        endpoints,
    })
}

pub(crate) fn role_name(role: ClusterRole) -> &'static str {
    match role {
        ClusterRole::Coordinator => "coordinator",
        ClusterRole::Worker => "worker",
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ProcessCompatibilityProjection {
    process_bound_bytes: u64,
    data_runtime_worker_threads: usize,
    data_runtime_max_blocking_threads: usize,
}

impl ProcessCompatibilityProjection {
    fn from_config(config: &NovaRocksConfig) -> Result<Self> {
        Ok(Self {
            process_bound_bytes: config.runtime.effective_process_mem_limit_bytes()?,
            data_runtime_worker_threads: config.runtime.actual_data_runtime_threads().max(1),
            data_runtime_max_blocking_threads: config
                .runtime
                .data_runtime_max_blocking_threads
                .max(1),
        })
    }
}

#[derive(Clone, Debug)]
struct BindEndpoint {
    role: ClusterRole,
    kind: &'static str,
    address: SocketAddr,
    ipv6_only: bool,
}

impl BindEndpoint {
    fn observe(role: ClusterRole, kind: &'static str, address: SocketAddr) -> Result<Self> {
        let ipv6_only = if address.is_ipv6() {
            socket2::Socket::new(socket2::Domain::IPV6, socket2::Type::STREAM, None)
                .and_then(|socket| socket.only_v6())
                .with_context(|| format!("observe IPv6 socket coverage for {kind}"))?
        } else {
            false
        };
        Ok(Self {
            role,
            kind,
            address,
            ipv6_only,
        })
    }

    fn ipv4_coverage(&self) -> Option<Ipv4Addr> {
        match self.address.ip() {
            IpAddr::V4(ip) => Some(ip),
            IpAddr::V6(ip) if !self.ipv6_only => {
                if ip.is_unspecified() {
                    Some(Ipv4Addr::UNSPECIFIED)
                } else {
                    ip.to_ipv4_mapped()
                }
            }
            IpAddr::V6(_) => None,
        }
    }
}

fn role_bind_endpoints(
    role: ClusterRole,
    http: &RoleHttpConfig,
    worker_rpc: Option<&WorkerRpcListeners>,
) -> Result<Vec<BindEndpoint>> {
    let mut endpoints = vec![];
    for (kind, port) in [
        ("primary HTTP", http.http_port),
        ("primary HTTPS", http.https_port),
    ] {
        if let Some(port) = port {
            endpoints.push(BindEndpoint::observe(
                role,
                kind,
                SocketAddr::new(http.bind_ip, port),
            )?);
        }
    }
    if let Some(worker) = worker_rpc {
        for (kind, port) in [
            ("Data gRPC", worker.data_port),
            ("Control gRPC", worker.control_port),
        ] {
            endpoints.push(BindEndpoint::observe(
                role,
                kind,
                SocketAddr::new(worker.bind_ip, port),
            )?);
        }
    }
    Ok(endpoints)
}

fn ensure_no_endpoint_overlap(left: &[BindEndpoint], right: &[BindEndpoint]) -> Result<()> {
    let all: Vec<_> = left.iter().chain(right).collect();
    for (index, first) in all.iter().enumerate() {
        for second in all.iter().skip(index + 1) {
            if endpoints_overlap(first, second) {
                bail!(
                    "bind endpoint conflict: {} {} overlaps {} {}",
                    role_name(first.role),
                    first.kind,
                    role_name(second.role),
                    second.kind
                );
            }
        }
    }
    Ok(())
}

fn endpoints_overlap(first: &BindEndpoint, second: &BindEndpoint) -> bool {
    if first.address.port() == 0 || first.address.port() != second.address.port() {
        return false;
    }
    if let (IpAddr::V6(left), IpAddr::V6(right)) = (first.address.ip(), second.address.ip())
        && (left.is_unspecified() || right.is_unspecified() || left == right)
    {
        return true;
    }
    match (first.ipv4_coverage(), second.ipv4_coverage()) {
        (Some(left), Some(right)) => {
            left.is_unspecified() || right.is_unspecified() || left == right
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    const DEFAULT_DISCOVERY: &str = "discovery.uri=http://localhost:18040\n";

    fn write_config(
        path: &Path,
        coordinator: bool,
        bind: &str,
        ports: (u16, u16, u16),
        public: &str,
        sidecar: &str,
    ) {
        let (rpc_port, primary, secondary) = ports;
        fs::create_dir_all(path).unwrap();
        fs::write(
            path.join("node.properties"),
            format!(
                "node.environment=blue_\nnode.bind-ip={bind}\nnode.internal-address=localhost\n"
            ),
        )
        .unwrap();
        let discovery = if coordinator { "" } else { DEFAULT_DISCOVERY };
        fs::write(
            path.join("config.properties"),
            format!(
                "coordinator={coordinator}\nhttp-server.http.port={primary}\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\n{discovery}{public}"
            ),
        )
        .unwrap();
        let ports = if coordinator {
            String::new()
        } else {
            format!(
                "novarocks.internal-communication.port={rpc_port}\nnovarocks.internal-communication.control-port={secondary}\n"
            )
        };
        fs::write(
            path.join("novarocks.properties"),
            format!("{ports}{sidecar}"),
        )
        .unwrap();
    }

    fn parse(args: &[&str]) -> Result<Option<LaunchArgs>, String> {
        parse_launch_args(&args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>())
    }

    fn single(role: ClusterRole, path: &Path) -> Result<RoleConfig> {
        let location = LaunchLocation::observe()?;
        prepare_role(
            &location,
            &mut RoleObservation::new(path.to_owned(), Some(role), false),
            None,
            None,
            None,
        )
    }

    fn pair(fe: &Path, be: &Path) -> Result<ResolvedServerLaunch> {
        let args = parse(&[
            "all-in-one",
            "--coordinator-etc-dir",
            fe.to_str().unwrap(),
            "--worker-etc-dir",
            be.to_str().unwrap(),
        ])
        .unwrap()
        .unwrap();
        resolve_server_launch(args)
    }

    fn launch_error<T>(result: Result<T>) -> String {
        match result {
            Ok(_) => panic!("launch unexpectedly resolved"),
            Err(error) => format!("{error:#}"),
        }
    }

    #[test]
    fn coordinator_statement_limits_use_positive_trino_integers() {
        let fixture = tempfile::tempdir().unwrap();
        let prepare = |public: &str| {
            write_config(
                fixture.path(),
                true,
                "127.0.0.1",
                (19081, 18041, 19082),
                public,
                "",
            );
            single(ClusterRole::Coordinator, fixture.path())
        };
        for (public, running, waiting) in [
            ("", 1000, 5000),
            (
                "query.max-concurrent-queries=257\nquery.max-queued-queries=1\n",
                257,
                1,
            ),
            (
                "query.max-concurrent-queries=1\nquery.max-queued-queries=2147483647\n",
                1,
                2147483647,
            ),
        ] {
            let workload = prepare(public).unwrap().config.runtime.coordinator_workload;
            assert_eq!(
                (workload.concurrency_limit, workload.waiting_limit),
                (running, waiting)
            );
        }
        for key in ["query.max-concurrent-queries", "query.max-queued-queries"] {
            for value in ["0", "-1", "2147483648", "1.5"] {
                let error = launch_error(prepare(&format!("{key}={value}\n")));
                assert!(
                    error.contains(key) && error.contains("config.properties"),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn query_history_properties_use_trino_bounds_and_duration_rounding() {
        let fixture = tempfile::tempdir().unwrap();
        let prepare = |public: &str| {
            write_config(
                fixture.path(),
                true,
                "127.0.0.1",
                (19081, 18041, 19082),
                public,
                "",
            );
            single(ClusterRole::Coordinator, fixture.path())
        };
        let settings = |role: RoleConfig| role.config.runtime.coordinator_workload.query_history;
        let defaults = settings(prepare("").unwrap());
        assert_eq!(defaults.max_history, 100);
        assert_eq!(defaults.min_expire_age, std::time::Duration::from_secs(900));

        let maxima = settings(
            prepare("query.max-history=2147483647\nquery.min-expire-age=500us\n").unwrap(),
        );
        assert_eq!(maxima.max_history, 2_147_483_647);
        assert_eq!(maxima.min_expire_age, std::time::Duration::from_millis(1));
        let minima = settings(prepare("query.max-history=0\nquery.min-expire-age=0ms\n").unwrap());
        assert_eq!(minima.max_history, 0);
        assert!(minima.min_expire_age.is_zero());
        assert!(
            settings(prepare("query.min-expire-age=499us\n").unwrap())
                .min_expire_age
                .is_zero()
        );

        for (property, assigned) in [
            ("query.max-history", "-1"),
            ("query.max-history", "2147483648"),
            ("query.min-expire-age", "-1ms"),
            ("query.min-expire-age", "10000000000000000d"),
        ] {
            let error = launch_error(prepare(&format!("{property}={assigned}\n")));
            assert!(error.contains(property), "{error}");
        }
    }

    #[test]
    fn old_query_history_sidecar_properties_explicitly_require_migration() {
        let fixture = tempfile::tempdir().unwrap();
        for namespace in ["coordinator-workload", "frontend-workload"] {
            for setting in ["max-bytes", "max-age-ms"] {
                let key = format!("novarocks.runtime.{namespace}.query-history.{setting}");
                write_config(
                    fixture.path(),
                    true,
                    "127.0.0.1",
                    (19081, 18041, 19082),
                    "",
                    &format!("{key}=123\n"),
                );
                let error = launch_error(single(ClusterRole::Coordinator, fixture.path()));
                for field in [
                    key.as_str(),
                    "query.max-history",
                    "query.min-expire-age",
                    "config.properties",
                ] {
                    assert!(error.contains(field), "Missing {field} in {error}");
                }
            }
        }
    }

    #[test]
    fn exact_cli_shapes_are_enforced() {
        assert!(parse(&["run", "--etc-dir", "fe"]).is_ok());
        let parsed = parse(&["--etc-dir=dispatch", "-D", "node.id=local_1", "run"])
            .unwrap()
            .unwrap();
        assert_eq!(parsed.etc_dir, Some(PathBuf::from("dispatch")));
        assert_eq!(parsed.node_id.as_deref(), Some("local_1"));
        assert!(
            parse(&[
                "all-in-one",
                "--coordinator-etc-dir",
                "fe",
                "--worker-etc-dir",
                "be"
            ])
            .is_ok()
        );
        for invalid in [
            vec![],
            vec!["standalone", "--role", "fe"],
            vec!["all-in-one", "--etc-dir", "one"],
            vec!["all-in-one", "--coordinator-etc-dir", "fe"],
            vec!["run", "--port", "9030"],
            vec!["run", "--etc-dir", "fe", "--etc-dir", "again"],
            vec!["run", "--etc-dir", ""],
            vec!["run", "--config=fe.toml"],
            vec!["run", "-Dcoordinator=false"],
            vec!["run", "-Xmx2g"],
        ] {
            assert!(parse(&invalid).is_err(), "{invalid:?} must fail");
        }
    }

    #[test]
    fn role_mismatch_precedes_the_catalog_files() {
        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().join("role");
        write_config(
            &path,
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            "catalog.config-dir=missing\n",
            "",
        );
        let message = launch_error(single(ClusterRole::Coordinator, &path));
        assert!(
            message.contains("coordinator") && message.contains("WrongBinding"),
            "{message}"
        );
        assert!(!message.contains("catalog.config-dir"), "{message}");
    }

    #[test]
    fn same_role_and_cross_role_socket_coverage_is_checked_before_startup() {
        let fixture = tempfile::tempdir().unwrap();
        let fe = fixture.path().join("fe");
        let be = fixture.path().join("be");
        write_config(
            &fe,
            true,
            "127.0.0.1",
            (19080, 19030, 19030),
            "http-server.https.enabled=true\nhttp-server.https.port=19030\ninternal-communication.https.required=true\n",
            "",
        );
        assert!(
            launch_error(single(ClusterRole::Coordinator, &fe))
                .contains("cannot share a fixed port")
        );

        write_config(&fe, true, "0.0.0.0", (19080, 19080, 19030), "", "");
        write_config(&be, false, "127.0.0.1", (19081, 18041, 19080), "", "");
        let message = launch_error(pair(&fe, &be));
        assert!(
            message.contains("bind endpoint conflict") && message.contains("Control"),
            "{message}"
        );

        write_config(&fe, true, "127.0.0.1", (19080, 0, 19030), "", "");
        write_config(&be, false, "127.0.0.2", (19080, 0, 19082), "", "");
        assert!(matches!(
            pair(&fe, &be),
            Ok(ResolvedServerLaunch::AllInOne { .. })
        ));
    }

    #[test]
    fn ipv6_wildcard_overlaps_loopback_ipv4_only_with_dual_stack_coverage() {
        let fixed = BindEndpoint::observe(
            ClusterRole::Coordinator,
            "SQL",
            "127.0.0.1:18180".parse().unwrap(),
        )
        .unwrap();
        for ipv6_only in [false, true] {
            let wildcard = BindEndpoint {
                role: ClusterRole::Worker,
                kind: "primary",
                address: "[::]:18180".parse().unwrap(),
                ipv6_only,
            };
            assert_eq!(endpoints_overlap(&fixed, &wildcard), !ipv6_only);
        }
    }

    #[test]
    fn be_control_port_must_be_addressable_and_independent() {
        let fixture = tempfile::tempdir().unwrap();
        for port in [0, 19081, 18041] {
            write_config(
                fixture.path(),
                false,
                "127.0.0.1",
                (19081, 18041, port),
                "",
                "",
            );
            assert!(single(ClusterRole::Worker, fixture.path()).is_err());
        }
        fs::write(
            fixture.path().join("novarocks.properties"),
            "novarocks.internal-communication.port=9081\n",
        )
        .unwrap();
        let message = launch_error(single(ClusterRole::Worker, fixture.path()));
        assert!(
            message.contains("novarocks.internal-communication.control-port"),
            "{message}"
        );
    }

    #[test]
    fn worker_ports_default_independently_and_allow_distinct_nat_ports() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        write_config(root, false, "127.0.0.1", (19081, 18041, 19082), "", "");
        let sidecar = root.join("novarocks.properties");
        fs::remove_file(&sidecar).unwrap();
        let role = single(ClusterRole::Worker, root).unwrap();
        let listeners = role.worker_rpc_listeners.unwrap();
        let published = role.rpc_trust.worker().unwrap();
        assert_eq!(listeners.bind_ip, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!((listeners.data_port, listeners.control_port), (9080, 9081));
        assert_eq!(
            published.advertised_endpoint().as_host_port(),
            "localhost:9080"
        );
        assert_eq!(
            published.control_advertised_endpoint().as_host_port(),
            "localhost:9081"
        );

        fs::write(
            &sidecar,
            "novarocks.internal-communication.port=10080\nnovarocks.internal-communication.bind-ip=127.0.0.2\nnovarocks.internal-communication.advertise-port=29080\nnovarocks.internal-communication.advertise-control-port=29081\n",
        ).unwrap();
        let role = single(ClusterRole::Worker, root).unwrap();
        let listeners = role.worker_rpc_listeners.unwrap();
        let published = role.rpc_trust.worker().unwrap();
        assert_eq!(listeners.bind_ip, "127.0.0.2".parse::<IpAddr>().unwrap());
        assert_eq!((listeners.data_port, listeners.control_port), (10080, 9081));
        assert_eq!(
            published.advertised_endpoint().as_host_port(),
            "localhost:29080"
        );
        assert_eq!(
            published.control_advertised_endpoint().as_host_port(),
            "localhost:29081"
        );

        fs::write(
            &sidecar,
            "novarocks.internal-communication.advertise-control-port=9080\n",
        )
        .unwrap();
        assert!(
            launch_error(single(ClusterRole::Worker, root))
                .contains("advertised Control port must differ")
        );
        fs::write(
            &sidecar,
            "novarocks.internal-communication.advertise-port=0\n",
        )
        .unwrap();
        assert!(
            launch_error(single(ClusterRole::Worker, root)).contains("RPC port must be nonzero")
        );
    }

    #[test]
    fn retired_membership_settings_explain_migration_with_or_without_discovery() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        write_config(root, false, "127.0.0.1", (19081, 18041, 19082), "", "");
        let config_path = root.join("config.properties");
        let original = fs::read_to_string(&config_path).unwrap();
        for discovery in [DEFAULT_DISCOVERY, ""] {
            fs::write(&config_path, original.replace(DEFAULT_DISCOVERY, discovery)).unwrap();
            for key in [
                "novarocks.internal-communication.frontend-endpoint",
                "novarocks.cluster.backend-announce-lease-ttl-ms",
                "novarocks.cluster.backend-announce-interval-ms",
                "novarocks.cluster.backend-announce-initial-backoff-ms",
                "novarocks.cluster.backend-announce-max-backoff-ms",
            ] {
                fs::write(
                    root.join("novarocks.properties"),
                    format!("{key}=value-canary\n"),
                )
                .unwrap();
                let diagnostic = launch_error(single(ClusterRole::Worker, root));
                assert!(
                    diagnostic.contains(key) && diagnostic.contains("Remove this key"),
                    "{diagnostic}"
                );
                assert!(!diagnostic.contains("value-canary"), "{diagnostic}");
            }
        }
    }

    #[test]
    fn coordinator_validates_optional_discovery_and_refuses_worker_listener_settings() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        write_config(root, true, "127.0.0.1", (19080, 18040, 19030), "", "");
        let role = single(ClusterRole::Coordinator, root).unwrap();
        assert!(role.discovery_announce_urls.is_empty());
        assert!(role.worker_rpc_listeners.is_none());
        assert!(role.rpc_trust.worker().is_none());
        assert_eq!(role.endpoints.len(), 1);
        let config_path = root.join("config.properties");
        let original = fs::read_to_string(&config_path).unwrap();
        fs::write(&config_path, format!("{original}{DEFAULT_DISCOVERY}")).unwrap();
        let role = single(ClusterRole::Coordinator, root).unwrap();
        assert!(role.discovery_announce_urls.is_empty());
        fs::write(
            &config_path,
            format!("{original}discovery.uri=/not-absolute\n"),
        )
        .unwrap();
        assert!(launch_error(single(ClusterRole::Coordinator, root)).contains("discovery.uri"));
        fs::write(&config_path, original).unwrap();

        for key in [
            "novarocks.internal-communication.port",
            "novarocks.internal-communication.control-port",
            "novarocks.internal-communication.bind-ip",
            "novarocks.internal-communication.advertise-port",
            "novarocks.internal-communication.advertise-control-port",
            "novarocks.internal-communication.tls.certificate-chain-path",
            "novarocks.internal-communication.tls.private-key-path",
            "novarocks.public-source.novarocks.internal-communication.advertise-port",
        ] {
            fs::write(
                root.join("novarocks.properties"),
                format!("{key}=value-canary\n"),
            )
            .unwrap();
            let diagnostic = launch_error(single(ClusterRole::Coordinator, root));
            assert!(
                diagnostic.contains(key) && diagnostic.contains("coordinator has no RPC listener"),
                "{diagnostic}"
            );
            assert!(!diagnostic.contains("value-canary"), "{diagnostic}");
        }
    }

    #[test]
    fn worker_discovery_requires_a_complete_uri_list_and_https_with_rpc_tls() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path();
        write_config(
            root,
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            "",
            "novarocks.internal-communication.transport=automatic\n",
        );
        let config_path = root.join("config.properties");
        let original = fs::read_to_string(&config_path).unwrap();
        fs::write(&config_path, original.replace(DEFAULT_DISCOVERY, "")).unwrap();
        let diagnostic = launch_error(single(ClusterRole::Worker, root));
        assert!(diagnostic.contains("MissingValue") && diagnostic.contains("discovery.uri"));
        for invalid_uri in [
            "",
            "relative/path",
            "https://",
            "https:///missing-host",
            "https://entry.test,,https://other.test",
            "https://entry.test,",
            "https://user:secret-canary@entry.test",
            "https://user%3Asecret-canary@entry.test",
            "https://user%3Asecret-canary%40entry.test",
            "https://@entry.test",
            "https://entry.test?password=secret-canary",
            "https://entry.test\\#secret-canary",
            "https://entry.test/prefix%2G",
            "ftp://entry.test",
            "https://entry.test,http://other.test",
        ] {
            fs::write(
                &config_path,
                original.replace(DEFAULT_DISCOVERY, &format!("discovery.uri={invalid_uri}\n")),
            )
            .unwrap();
            let diagnostic = launch_error(single(ClusterRole::Worker, root));
            assert!(
                diagnostic.contains("discovery.uri"),
                "{invalid_uri}: {diagnostic}"
            );
            assert!(!diagnostic.contains("secret-canary"), "{diagnostic}");
        }
        let sidecar_path = root.join("novarocks.properties");
        let sidecar = fs::read_to_string(&sidecar_path).unwrap();
        fs::write(
            &sidecar_path,
            sidecar.replace("transport=automatic", "transport=pem"),
        )
        .unwrap();
        fs::write(&config_path, &original).unwrap();
        let diagnostic = launch_error(single(ClusterRole::Worker, root));
        assert!(diagnostic.contains("must use HTTPS"), "{diagnostic}");
        fs::write(&sidecar_path, sidecar).unwrap();
        fs::write(&config_path, original.replace(
            DEFAULT_DISCOVERY,
            "discovery.uri=https://ENTRY.test:443/analytics/, https://entry.test/analytics, https://[2001:db8::1]:8443/prefix%2Fpart/\n",
        )).unwrap();
        let role = single(ClusterRole::Worker, root).unwrap();
        assert_eq!(
            role.discovery_announce_urls
                .iter()
                .map(url::Url::as_str)
                .collect::<Vec<_>>(),
            [
                "https://entry.test/analytics/novarocks/v1/announce",
                "https://[2001:db8::1]:8443/prefix%2Fpart/novarocks/v1/announce",
            ]
        );
    }

    #[test]
    fn process_settings_mismatch_does_not_open_sqlite_or_logs() {
        let fixture = tempfile::tempdir().unwrap();
        let log_dir = fixture.path().join("must-not-exist");
        let sqlite = fixture.path().join("must-not-exist.sqlite");
        let fe = fixture.path().join("fe");
        let be = fixture.path().join("be");
        write_config(
            &fe,
            true,
            "127.0.0.1",
            (19080, 18040, 19030),
            &format!("log.path={}/server.log\n", log_dir.display()),
            &format!("novarocks.state-store.path={}\n", sqlite.display()),
        );
        write_config(&be, false, "127.0.0.1", (19081, 18041, 19082), "", "");
        assert!(launch_error(pair(&fe, &be)).contains("process configuration mismatch"));
        assert!(!log_dir.exists());
        assert!(!sqlite.exists());
    }

    #[test]
    fn backend_reports_pool_capacity_and_one_node_query_limit() {
        use crate::deployment_config::{ProtectionStatus, RuntimeState};
        let fixture = tempfile::tempdir().unwrap();
        for (settings, expected_limit) in [
            ("", 324_000_000),
            ("query.max-memory-per-node=100MB\n", 100 << 20),
        ] {
            write_config(
                fixture.path(),
                false,
                "127.0.0.1",
                (19081, 18041, 19082),
                settings,
                "novarocks.runtime.mem-limit=1200000000B\n",
            );
            let role = single(ClusterRole::Worker, fixture.path()).unwrap();
            let layout = role
                .config
                .runtime
                .effective_worker_memory_layout()
                .unwrap();
            assert_eq!(layout.node_query_limit_bytes().get(), expected_limit);
            assert_eq!(layout.headroom_bytes(), 324_000_000);
            assert_eq!(layout.pool_capacity_bytes(), 756_000_000);
            assert!(role.report.properties.iter().any(|row| {
                row.property == "query.max-memory-per-node"
                    && row.protection.as_ref().is_some_and(|value| {
                        value.status == ProtectionStatus::Satisfied
                            && value
                                .actual
                                .is_some_and(|constraint| constraint.bytes == expected_limit)
                    })
            }));
            assert!(role.report.properties.iter().any(|row| {
                row.property == "novarocks.effective.memory.pool-capacity-bytes"
                    && row.runtime == RuntimeState::Effective("756000000".into())
            }));
        }
    }

    #[test]
    fn both_memory_percentages_use_the_process_bound() {
        use crate::deployment_config::ProtectionStatus;
        let fixture = tempfile::tempdir().unwrap();
        write_config(
            fixture.path(),
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            "memory.heap-headroom-per-node=25%\nquery.max-memory-per-node=75%\n",
            "novarocks.runtime.mem-limit=1200000000B\n",
        );
        let role = single(ClusterRole::Worker, fixture.path()).unwrap();
        let layout = role
            .config
            .runtime
            .effective_worker_memory_layout()
            .unwrap();
        assert_eq!(
            layout.pool_capacity_bytes(),
            layout.node_query_limit_bytes().get()
        );
        for (name, bytes) in [
            ("memory.heap-headroom-per-node", 270_000_000),
            ("query.max-memory-per-node", 810_000_000),
        ] {
            let protection = role
                .report
                .properties
                .iter()
                .find(|row| row.property == name)
                .and_then(|row| row.protection.as_ref())
                .expect("the role must report the percentage protection");
            assert_eq!(protection.status, ProtectionStatus::Satisfied);
            assert_eq!(protection.percentage_basis.unwrap().bytes, 1_080_000_000);
            assert_eq!(protection.requested.unwrap().bytes, bytes);
            assert_eq!(protection.actual.unwrap().bytes, bytes);
        }
    }

    #[test]
    fn worker_rejects_overcommitted_or_empty_memory_layouts() {
        let fixture = tempfile::tempdir().unwrap();
        for value in ["75%", "100%"] {
            write_config(
                fixture.path(),
                false,
                "127.0.0.1",
                (19081, 18041, 19082),
                &format!("memory.heap-headroom-per-node={value}\n"),
                "novarocks.runtime.mem-limit=1200000000B\n",
            );
            let message = launch_error(single(ClusterRole::Worker, fixture.path()));
            assert!(
                message.contains("cannot be larger than the available memory"),
                "{message}"
            );
        }
    }

    #[test]
    fn worker_directory_rejects_retired_memory_keys() {
        let fixture = tempfile::tempdir().unwrap();
        for key in [
            "novarocks.runtime.memory.capacity-bytes",
            "novarocks.runtime.memory.control-bytes",
            "novarocks.runtime.memory.query-max-memory-per-node-bytes",
        ] {
            write_config(
                fixture.path(),
                false,
                "127.0.0.1",
                (19081, 18041, 19082),
                "",
                &format!("{key}=100\n"),
            );
            let message = launch_error(single(ClusterRole::Worker, fixture.path()));
            assert!(
                message.contains("Unknown") && message.contains(key),
                "{message}"
            );
        }
    }

    #[test]
    fn coordinator_rejects_an_explicit_node_query_limit_without_a_local_owner() {
        let fixture = tempfile::tempdir().unwrap();
        write_config(
            fixture.path(),
            true,
            "127.0.0.1",
            (19080, 18040, 19030),
            "query.max-memory-per-node=100MB\n",
            "",
        );
        let message = launch_error(single(ClusterRole::Coordinator, fixture.path()));
        assert!(
            message.contains("query.max-memory-per-node")
                && message.contains("UnfulfilledProtection"),
            "{message}"
        );
    }

    #[test]
    fn tcp_logging_is_rejected_for_the_formal_key_and_its_alias() {
        let fixture = tempfile::tempdir().unwrap();
        for key in ["log.path", "log.output-file"] {
            write_config(
                fixture.path(),
                true,
                "127.0.0.1",
                (19080, 18040, 19030),
                &format!("{key}=tcp://logbox:5514\n"),
                "",
            );
            let message = launch_error(single(ClusterRole::Coordinator, fixture.path()));
            assert!(
                message.contains(key) && message.contains("TCP log targets"),
                "{message}"
            );
            assert!(!fixture.path().join("tcp:").exists());
            assert!(!message.contains("logbox:5514"), "{message}");
        }
    }
}
