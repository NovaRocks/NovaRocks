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
    // The frozen RPC transport geometry is refused before any startup
    // side effect if its counts and sizes are inconsistent or overflow.
    crate::app_config::validate_rpc_transport_geometry(
        &novarocks_execution_types::result_support::ResultSupportGeometry::V1,
    )
    .with_context(|| {
        format!(
            "validate {} RPC transport geometry: {}",
            role_name(expected),
            path.display()
        )
    })?;
    // Observe the operational limit before any logging/runtime/listener startup.
    // This check neither reserves descriptors nor advertises result support.
    novarocks_native_adapter::rpc_fd_capacity::verify_rpc_file_descriptor_capacity_for_role(
        expected,
    )
    .with_context(|| {
        format!(
            "verify {} RPC file descriptor baseline: {}",
            role_name(expected),
            path.display()
        )
    })?;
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
mod tests;
