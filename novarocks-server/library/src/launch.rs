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
#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use novarocks_types::ClusterRole;

use crate::{
    app_config::{NovaRocksConfig, role_settings::apply_runtime_and_state},
    deployment_config::{EffectiveReport, RoleDirectory},
    logging::LoggingSettings,
    rpc_trust::{
        RpcTrustSnapshot, build_directory_rpc_trust_snapshot, ensure_all_in_one_trust_homogeneous,
    },
};
pub(crate) use role_inputs::RoleHttpConfig;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ServerLaunchMode {
    Fe,
    Be,
    AllInOne,
}

impl ServerLaunchMode {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "fe" => Ok(Self::Fe),
            "be" => Ok(Self::Be),
            "all-in-one" => Ok(Self::AllInOne),
            other => Err(format!(
                "invalid --role value `{other}`; expected one of: fe, be, all-in-one"
            )),
        }
    }

    fn expected_cluster_role(self) -> Option<ClusterRole> {
        match self {
            Self::Fe => Some(ClusterRole::Fe),
            Self::Be => Some(ClusterRole::Be),
            Self::AllInOne => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PrintConfigFormat {
    #[default]
    Table,
    Json,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StandaloneLaunchArgs {
    pub mode: ServerLaunchMode,
    pub etc_dir: Option<PathBuf>,
    pub fe_etc_dir: Option<PathBuf>,
    pub be_etc_dir: Option<PathBuf>,
    pub print_config: Option<PrintConfigFormat>,
    #[cfg(novarocks_dev_controls)]
    pub test_session_paths: Vec<PathBuf>,
}

pub fn parse_standalone_launch_args(
    args: &[String],
) -> Result<Option<StandaloneLaunchArgs>, String> {
    let mut index = 0;
    let mut mode = None;
    let mut etc_dir = None;
    let mut fe_etc_dir = None;
    let mut be_etc_dir = None;
    let mut print_config = false;
    let mut format = None;
    #[cfg(novarocks_dev_controls)]
    let mut test_session_paths = Vec::new();

    while let Some(arg) = args.get(index) {
        match arg.as_str() {
            "--role" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "missing value for --role".to_string())?;
                if mode.replace(ServerLaunchMode::parse(value)?).is_some() {
                    return Err("--role may only be supplied once".to_string());
                }
            }
            "--etc-dir" => {
                index += 1;
                let value = args
                    .get(index)
                    .filter(|value| !value.is_empty() && !value.starts_with("--"))
                    .ok_or_else(|| "missing value for --etc-dir".to_string())?;
                if etc_dir.replace(PathBuf::from(value)).is_some() {
                    return Err("--etc-dir may only be supplied once".to_string());
                }
            }
            "--fe-etc-dir" => {
                index += 1;
                let value = args
                    .get(index)
                    .filter(|value| !value.is_empty() && !value.starts_with("--"))
                    .ok_or_else(|| "missing value for --fe-etc-dir".to_string())?;
                if fe_etc_dir.replace(PathBuf::from(value)).is_some() {
                    return Err("--fe-etc-dir may only be supplied once".to_string());
                }
            }
            "--be-etc-dir" => {
                index += 1;
                let value = args
                    .get(index)
                    .filter(|value| !value.is_empty() && !value.starts_with("--"))
                    .ok_or_else(|| "missing value for --be-etc-dir".to_string())?;
                if be_etc_dir.replace(PathBuf::from(value)).is_some() {
                    return Err("--be-etc-dir may only be supplied once".to_string());
                }
            }
            "--print-config" => {
                if std::mem::replace(&mut print_config, true) {
                    return Err("--print-config may only be supplied once".into());
                }
            }
            "--format" => {
                index += 1;
                let selection = match args.get(index).map(String::as_str) {
                    Some("table") => PrintConfigFormat::Table,
                    Some("json") => PrintConfigFormat::Json,
                    _ => return Err("--format requires table or json".into()),
                };
                if format.replace(selection).is_some() {
                    return Err("--format may only be supplied once".into());
                }
            }
            #[cfg(novarocks_dev_controls)]
            "--test-session" => {
                index += 1;
                let value = args.get(index).ok_or("missing value for --test-session")?;
                let path = PathBuf::from(value);
                if test_session_paths.contains(&path) || test_session_paths.len() == 2 {
                    return Err(
                        "test-session declarations must be distinct and bounded by the two roles"
                            .into(),
                    );
                }
                test_session_paths.push(path);
            }
            "--help" | "-h" => return Ok(None),
            "--port" | "-c" => {
                return Err(format!(
                    "{arg} is not supported; use standalone --role and the role etc directory"
                ));
            }
            other => return Err(format!("unknown standalone arg: {other}")),
        }
        index += 1;
    }

    if format.is_some() && !print_config {
        return Err("--format requires --print-config".into());
    }
    #[cfg(novarocks_dev_controls)]
    if print_config && !test_session_paths.is_empty() {
        return Err("--print-config cannot be combined with --test-session".into());
    }
    let mode = mode.ok_or_else(|| "missing required --role <fe|be|all-in-one>".to_string())?;
    match mode {
        ServerLaunchMode::Fe | ServerLaunchMode::Be => {
            if etc_dir.is_none() {
                return Err("role=fe|be requires --etc-dir <path>".to_string());
            }
            if fe_etc_dir.is_some() || be_etc_dir.is_some() {
                return Err("role=fe|be accepts only --etc-dir <path>".to_string());
            }
        }
        ServerLaunchMode::AllInOne => {
            if etc_dir.is_some() {
                return Err(
                    "role=all-in-one does not accept --etc-dir; use --fe-etc-dir and --be-etc-dir"
                        .to_string(),
                );
            }
            if fe_etc_dir.is_none() || be_etc_dir.is_none() {
                return Err(
                    "role=all-in-one requires both --fe-etc-dir <path> and --be-etc-dir <path>"
                        .to_string(),
                );
            }
        }
    }

    Ok(Some(StandaloneLaunchArgs {
        mode,
        etc_dir,
        fe_etc_dir,
        be_etc_dir,
        print_config: print_config.then(|| format.unwrap_or_default()),
        #[cfg(novarocks_dev_controls)]
        test_session_paths,
    }))
}

#[derive(Clone)]
pub struct RoleConfig {
    pub role: ClusterRole,
    pub path: PathBuf,
    pub config: NovaRocksConfig,
    pub rpc_trust: RpcTrustSnapshot,
    pub worker_rpc_listeners: Option<WorkerRpcListeners>,
    pub discovery_announce_urls: Vec<url::Url>,
    pub(crate) http: RoleHttpConfig,
    pub(crate) logging: LoggingSettings,
    pub(crate) report: EffectiveReport,
    #[cfg(novarocks_dev_controls)]
    pub test_session: Option<novarocks_failpoint::liveness::PreparedRoleSession>,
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

pub fn resolve_server_launch(args: StandaloneLaunchArgs) -> Result<ResolvedServerLaunch> {
    // Design: ADR-0108 (docs/adr/ADR-0108-native-role-launch-and-management-surfaces.md)
    let resolved: Result<ResolvedServerLaunch> = match args.mode {
        ServerLaunchMode::Fe => Ok(ResolvedServerLaunch::Fe(load_role_config(
            ServerLaunchMode::Fe,
            args.etc_dir.expect("validated --etc-dir"),
        )?)),
        ServerLaunchMode::Be => Ok(ResolvedServerLaunch::Be(load_role_config(
            ServerLaunchMode::Be,
            args.etc_dir.expect("validated --etc-dir"),
        )?)),
        ServerLaunchMode::AllInOne => {
            let fe = load_role_config(
                ServerLaunchMode::Fe,
                args.fe_etc_dir.expect("validated --fe-etc-dir"),
            )?;
            let be = load_role_config(
                ServerLaunchMode::Be,
                args.be_etc_dir.expect("validated --be-etc-dir"),
            )?;
            ensure_no_endpoint_overlap(&fe.endpoints, &be.endpoints)?;
            if fe.process != be.process || fe.logging != be.logging {
                bail!(
                    "all-in-one process configuration mismatch between {} and {}: logging, process memory and data runtime sizing must match",
                    fe.path.display(),
                    be.path.display()
                );
            }
            ensure_all_in_one_trust_homogeneous(&fe.config, &be.config)?;
            Ok(ResolvedServerLaunch::AllInOne { fe, be })
        }
    };
    let resolved = resolved?;
    #[cfg(novarocks_dev_controls)]
    let mut resolved = resolved;
    #[cfg(novarocks_dev_controls)]
    assign_test_sessions(&mut resolved, args.test_session_paths)?;
    Ok(resolved)
}

#[cfg(novarocks_dev_controls)]
fn assign_test_sessions(resolved: &mut ResolvedServerLaunch, paths: Vec<PathBuf>) -> Result<()> {
    use novarocks_failpoint::session::{SessionDeclaration, SessionRole};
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
            (ResolvedServerLaunch::Fe(_), SessionRole::Fe)
                | (ResolvedServerLaunch::Be(_), SessionRole::Be)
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
            novarocks_failpoint::liveness::PreparedRoleSession::read_and_claim(&path, role)?;
        match (resolved as &mut ResolvedServerLaunch, role) {
            (ResolvedServerLaunch::Fe(config), SessionRole::Fe)
            | (ResolvedServerLaunch::AllInOne { fe: config, .. }, SessionRole::Fe)
            | (ResolvedServerLaunch::Be(config), SessionRole::Be)
            | (ResolvedServerLaunch::AllInOne { be: config, .. }, SessionRole::Be) => {
                config.test_session = Some(prepared)
            }
            _ => unreachable!("validated test-session role set"),
        }
    }
    Ok(())
}

fn load_role_config(mode: ServerLaunchMode, path: PathBuf) -> Result<RoleConfig> {
    #[cfg(not(debug_assertions))]
    crate::app_config::reject_fault_injection_environment()?;
    let expected = mode.expected_cluster_role().expect("role config mode");
    let cwd = std::env::current_dir().context("observe the process startup directory")?;
    let executable = std::env::current_exe().context("identify the NovaRocks installation")?;
    let binary_dir = executable
        .parent()
        .context("the NovaRocks executable has no directory")?;
    let install_root = match (binary_dir.file_name(), binary_dir.parent()) {
        (Some(name), Some(parent)) if name == "bin" => parent,
        _ => binary_dir,
    };
    let mut input = RoleDirectory::read(&path, &cwd, install_root, expected)?;
    let path = input.etc_dir().to_owned();
    let mut config = NovaRocksConfig::default();
    config.cluster.role = expected;
    let role_addresses = role_inputs::apply_endpoints(&mut input, &mut config)?;
    let (worker_rpc_listeners, published_worker_rpc) = match role_addresses.worker_rpc {
        Some(rpc) => (Some(rpc.listeners), Some(rpc.published)),
        None => (None, None),
    };
    let endpoints = role_bind_endpoints(
        expected,
        &config,
        role_addresses.http.bind_ip,
        worker_rpc_listeners.as_ref(),
    )?;
    apply_runtime_and_state(&mut input, &mut config)?;
    config.cluster.validate().map_err(anyhow::Error::msg)?;
    let logging = LoggingSettings::prepare(&mut input)?;
    ensure_no_endpoint_overlap(&endpoints, &[])?;
    // The frozen RPC transport geometry is refused before any startup
    // side effect if its counts and sizes are inconsistent or overflow.
    crate::app_config::validate_rpc_transport_geometry(
        &novarocks_execution_contract::result_support::ResultSupportGeometry::V1,
    )
    .with_context(|| {
        format!(
            "validate {mode:?} RPC transport geometry: {}",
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
            "verify {mode:?} RPC file descriptor baseline: {}",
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
    .with_context(|| format!("prepare {mode:?} RPC trust for {}", path.display()))?;
    config.prepared_catalogs = Some(crate::deployment_config::prepare_role_catalogs(&mut input)?);
    let report = input.finish()?;
    let process = ProcessCompatibilityProjection::from_config(&config)?;
    Ok(RoleConfig {
        role: expected,
        path,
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

fn role_name(role: ClusterRole) -> &'static str {
    match role {
        ClusterRole::Fe => "fe",
        ClusterRole::Be => "be",
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ProcessCompatibilityProjection {
    process_bound_bytes: u64,
    governed_capacity_bytes: u64,
    headroom_bytes: u64,
    control_bytes: u64,
    work_reservation_slots: usize,
    data_runtime_worker_threads: usize,
    data_runtime_max_blocking_threads: usize,
}

impl ProcessCompatibilityProjection {
    fn from_config(config: &NovaRocksConfig) -> Result<Self> {
        let authority = config.runtime.effective_authority_config()?;
        Ok(Self {
            process_bound_bytes: authority.process_bound_bytes,
            governed_capacity_bytes: authority.capacity_bytes,
            headroom_bytes: authority.headroom_budget_bytes,
            control_bytes: config.runtime.memory.control_bytes,
            work_reservation_slots: authority.work_reservation_slots.get(),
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
    config: &NovaRocksConfig,
    http_bind: IpAddr,
    worker_rpc: Option<&WorkerRpcListeners>,
) -> Result<Vec<BindEndpoint>> {
    let mut endpoints = vec![BindEndpoint::observe(
        role,
        "primary HTTP",
        SocketAddr::new(http_bind, config.server.http_port),
    )?];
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
    if let Some(local) = &config.standalone_server {
        endpoints.push(BindEndpoint::observe(
            role,
            "loopback SQL HTTP",
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), local.trino_port),
        )?);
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
            format!("novarocks.local-client.port={secondary}\n")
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

    fn parse(args: &[&str]) -> Result<Option<StandaloneLaunchArgs>, String> {
        parse_standalone_launch_args(&args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>())
    }

    fn single(mode: ServerLaunchMode, path: &Path) -> Result<RoleConfig> {
        load_role_config(mode, path.to_owned())
    }

    fn pair(fe: &Path, be: &Path) -> Result<ResolvedServerLaunch> {
        let args = parse(&[
            "--role",
            "all-in-one",
            "--fe-etc-dir",
            fe.to_str().unwrap(),
            "--be-etc-dir",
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
    fn exact_cli_shapes_are_enforced() {
        assert!(parse(&["--role", "fe", "--etc-dir", "fe"]).is_ok());
        assert!(
            parse(&[
                "--role",
                "all-in-one",
                "--fe-etc-dir",
                "fe",
                "--be-etc-dir",
                "be"
            ])
            .is_ok()
        );
        for invalid in [
            vec![],
            vec!["--role", "fe"],
            vec!["--role", "all-in-one", "--etc-dir", "one"],
            vec!["--role", "all-in-one", "--fe-etc-dir", "fe"],
            vec!["--role", "be", "--etc-dir", "be", "--port", "9030"],
            vec!["--role", "fe", "--etc-dir", "fe", "--etc-dir", "again"],
            vec!["--role", "fe", "--etc-dir", ""],
            vec!["--role", "fe", "--config", "fe.toml"],
            vec!["--role", "fe", "-c", "fe.toml"],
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
        let message = launch_error(single(ServerLaunchMode::Fe, &path));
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
        write_config(&fe, true, "127.0.0.1", (19080, 19030, 19030), "", "");
        assert!(launch_error(single(ServerLaunchMode::Fe, &fe)).contains("bind endpoint conflict"));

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
        let fixed =
            BindEndpoint::observe(ClusterRole::Fe, "SQL", "127.0.0.1:18180".parse().unwrap())
                .unwrap();
        for ipv6_only in [false, true] {
            let wildcard = BindEndpoint {
                role: ClusterRole::Be,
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
            assert!(single(ServerLaunchMode::Be, fixture.path()).is_err());
        }
        fs::write(
            fixture.path().join("novarocks.properties"),
            "novarocks.internal-communication.port=9081\n",
        )
        .unwrap();
        let message = launch_error(single(ServerLaunchMode::Be, fixture.path()));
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
        let role = single(ServerLaunchMode::Be, root).unwrap();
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
        let role = single(ServerLaunchMode::Be, root).unwrap();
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
            launch_error(single(ServerLaunchMode::Be, root))
                .contains("advertised Control port must differ")
        );
        fs::write(
            &sidecar,
            "novarocks.internal-communication.advertise-port=0\n",
        )
        .unwrap();
        assert!(
            launch_error(single(ServerLaunchMode::Be, root)).contains("RPC port must be nonzero")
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
                let diagnostic = launch_error(single(ServerLaunchMode::Be, root));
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
        let role = single(ServerLaunchMode::Fe, root).unwrap();
        assert!(role.discovery_announce_urls.is_empty());
        assert!(role.worker_rpc_listeners.is_none());
        assert!(role.rpc_trust.worker().is_none());
        assert_eq!(role.endpoints.len(), 2);
        let config_path = root.join("config.properties");
        let original = fs::read_to_string(&config_path).unwrap();
        fs::write(&config_path, format!("{original}{DEFAULT_DISCOVERY}")).unwrap();
        let role = single(ServerLaunchMode::Fe, root).unwrap();
        assert!(role.discovery_announce_urls.is_empty());
        fs::write(
            &config_path,
            format!("{original}discovery.uri=/not-absolute\n"),
        )
        .unwrap();
        assert!(launch_error(single(ServerLaunchMode::Fe, root)).contains("discovery.uri"));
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
                format!("novarocks.local-client.port=19030\n{key}=value-canary\n"),
            )
            .unwrap();
            let diagnostic = launch_error(single(ServerLaunchMode::Fe, root));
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
        let diagnostic = launch_error(single(ServerLaunchMode::Be, root));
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
            let diagnostic = launch_error(single(ServerLaunchMode::Be, root));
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
        let diagnostic = launch_error(single(ServerLaunchMode::Be, root));
        assert!(diagnostic.contains("must use HTTPS"), "{diagnostic}");
        fs::write(&sidecar_path, sidecar).unwrap();
        fs::write(&config_path, original.replace(
            DEFAULT_DISCOVERY,
            "discovery.uri=https://ENTRY.test:443/analytics/, https://entry.test/analytics, https://[2001:db8::1]:8443/prefix%2Fpart/\n",
        )).unwrap();
        let role = single(ServerLaunchMode::Be, root).unwrap();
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
    fn backend_reports_separate_work_and_logical_query_limits() {
        use crate::deployment_config::{ProtectionStatus, RuntimeState};
        let fixture = tempfile::tempdir().unwrap();
        write_config(
            fixture.path(),
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            "",
            "novarocks.runtime.memory.capacity-bytes=1073741824\n",
        );
        let role = single(ServerLaunchMode::Be, fixture.path()).unwrap();
        let authority = role.config.runtime.effective_authority_config().unwrap();
        let work = role
            .config
            .runtime
            .memory
            .query_work_limit(authority.capacity_bytes)
            .unwrap();
        assert_eq!(work.get(), 268_435_456);
        assert_eq!(
            role.config.runtime.memory.prepared_node_query_limit,
            Some(work)
        );
        assert_eq!(role.config.runtime.memory.control_bytes, 64 << 20);
        let report = &role.report.properties;
        assert!(report.iter().any(|row| {
            row.property == "query.max-memory-per-node"
                && row.protection.as_ref().is_some_and(|value| {
                    value.status == ProtectionStatus::Satisfied
                        && value
                            .actual
                            .is_some_and(|constraint| constraint.bytes == work.get())
                })
        }));
        assert!(report.iter().any(|row| row.property
            == "novarocks.effective.memory.query-work-bytes"
            && row.runtime == RuntimeState::Effective(work.to_string())));

        write_config(
            fixture.path(),
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            "query.max-memory-per-node=100MB\n",
            "novarocks.runtime.memory.capacity-bytes=1073741824\n",
        );
        let role = single(ServerLaunchMode::Be, fixture.path()).unwrap();
        assert_eq!(
            role.config
                .runtime
                .memory
                .prepared_node_query_limit
                .map(|bytes| bytes.get()),
            Some(100 << 20)
        );
        assert!(role.report.properties.iter().any(|row| row.property
            == "novarocks.effective.memory.query-work-bytes"
            && row.runtime == RuntimeState::Effective(work.to_string())));
    }

    #[test]
    fn separate_memory_percentages_use_their_explicit_basis() {
        use crate::deployment_config::ProtectionStatus;

        let fixture = tempfile::tempdir().unwrap();
        write_config(
            fixture.path(),
            false,
            "127.0.0.1",
            (19081, 18041, 19082),
            "memory.heap-headroom-per-node=25%\nquery.max-memory-per-node=25%\n",
            "novarocks.runtime.mem-limit=1G\nnovarocks.runtime.memory.capacity-bytes=536870912\n",
        );
        let role = single(ServerLaunchMode::Be, fixture.path()).unwrap();
        let authority = role.config.runtime.effective_authority_config().unwrap();
        for (name, basis) in [
            (
                "memory.heap-headroom-per-node",
                authority.process_bound_bytes,
            ),
            ("query.max-memory-per-node", authority.capacity_bytes),
        ] {
            let protection = role
                .report
                .properties
                .iter()
                .find(|row| row.property == name)
                .and_then(|row| row.protection.as_ref())
                .expect("the role must report the percentage protection");
            assert_eq!(protection.status, ProtectionStatus::Satisfied);
            assert_eq!(protection.percentage_basis.unwrap().bytes, basis);
            assert_eq!(protection.requested.unwrap().bytes, basis / 4);
            assert_eq!(protection.actual.unwrap().bytes, basis / 4);
        }
    }

    #[test]
    fn frontend_rejects_an_explicit_node_query_limit_without_a_local_owner() {
        let fixture = tempfile::tempdir().unwrap();
        write_config(
            fixture.path(),
            true,
            "127.0.0.1",
            (19080, 18040, 19030),
            "query.max-memory-per-node=100MB\n",
            "",
        );
        let message = launch_error(single(ServerLaunchMode::Fe, fixture.path()));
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
            let message = launch_error(single(ServerLaunchMode::Fe, fixture.path()));
            assert!(
                message.contains(key) && message.contains("TCP log targets"),
                "{message}"
            );
            assert!(!fixture.path().join("tcp:").exists());
            assert!(!message.contains("logbox:5514"), "{message}");
        }
    }
}
