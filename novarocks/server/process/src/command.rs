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

use std::env;
use std::process;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::app_config::NovaRocksConfig;
use crate::roles::authorization::{CoordinatorPolicies, RuleServices};
use crate::{
    composition, connector_manifest::ConnectorManifest, launch, logging, memory_limit,
    memory_observation, scan_io::ScanIoRuntime, static_plan::ServerStaticPlan,
};
use novarocks_cluster_types::NodeVersion;
use novarocks_coordination_runtime::{CoordinationExecutor, CoordinationRuntime};
use novarocks_memory::LocalMemoryManager;
use novarocks_node_management::role_stop::{RoleStop, RoleStopRequest, role_stop_channel};

fn usage() {
    eprintln!("Usage: launcher <run|start|stop|restart|kill|status> [options]");
    eprintln!("  Instance options: --etc-dir DIR --data-dir DIR --pid-file FILE");
    eprintln!("  Run, start and restart accept -Dnode.id=ID.");
    eprintln!("  Start and restart logs: --launcher-log-file FILE --server-log-file FILE");
    eprintln!("    Run accepts both log flags and uses the role directory's logging settings.");
    eprintln!("  Preview: launcher run --print-config [--format table|json]");
    eprintln!("  Test: novarocks all-in-one --coordinator-etc-dir DIR --worker-etc-dir DIR");
    eprintln!("  Static information: novarocks --config-support | --build-info");
    eprintln!("  General options: -v/--verbose -h/--help");
    eprintln!("  Default etc directory: <installation>/etc");
    eprintln!("  Default data directory: node.data-dir from node.properties, or <installation>");
    eprintln!(
        "  Default files under the data directory: var/run/launcher.pid, var/log/launcher.log, var/log/server.log"
    );
    eprintln!(
        "  Unsupported file options: --config --node-config --secrets-config --log-levels-file"
    );
    eprintln!("    Use --etc-dir to select configuration files.");
    eprintln!("  Unsupported Java options: -J... --jvm-dir --jvm-config --launcher-config");
    eprintln!("  Set coordinator in config.properties. -D only accepts node.id=ID.");
}

#[derive(Clone, Copy)]
struct MemoryThreadRoles {
    data: novarocks_memory::attribution::ThreadRole,
    coordination: novarocks_memory::attribution::ThreadRole,
    scan: novarocks_memory::attribution::ThreadRole,
}

fn memory_thread_roles() -> MemoryThreadRoles {
    use novarocks_memory::attribution::{freeze_thread_roles, register_thread_role};
    static ROLES: std::sync::OnceLock<MemoryThreadRoles> = std::sync::OnceLock::new();
    *ROLES.get_or_init(|| {
        let roles = MemoryThreadRoles {
            data: register_thread_role("data_runtime").expect("process data thread role"),
            coordination: register_thread_role("coordination_runtime")
                .expect("role coordination thread role"),
            scan: register_thread_role("scan_io").expect("process scan thread role"),
        };
        for name in [
            "driver",
            "worker_host",
            "rpc",
            "management_http",
            "scan_control",
        ] {
            register_thread_role(name).expect("fixed process memory role");
        }
        freeze_thread_roles();
        roles
    })
}

fn start_backend_scan_io(
    config: &NovaRocksConfig,
    memory: &LocalMemoryManager,
) -> anyhow::Result<ScanIoRuntime> {
    let owner = memory.create_service_observation();
    ScanIoRuntime::start_observed(
        &config.runtime,
        novarocks_connector_api::connector::read_stack::ConnectorWorkObservation::new(
            move |step| owner.run(step),
        ),
        Some(memory_thread_roles().scan),
    )
}

fn start_coordination(role: &launch::RoleConfig) -> anyhow::Result<CoordinationRuntime> {
    let thread_role = memory_thread_roles().coordination;
    let threads = role.config.runtime.coordination_runtime_worker_threads;
    // Tokio can panic on an OS worker-thread creation error. Translate it
    // here while the other runtimes still have their synchronous owner.
    let runtime = std::panic::catch_unwind(move || {
        CoordinationRuntime::new(threads, crate::WORKER_STACK_SIZE_BYTES, move || {
            novarocks_memory::attribution::set_current_thread_role(thread_role)
                .expect("coordination thread can install its process memory role");
        })
    })
    .map_err(|_| {
        anyhow::anyhow!(
            "build {} coordination runtime panicked",
            launch::role_name(role.role)
        )
    })?
    .map_err(|error| {
        anyhow::anyhow!(
            "start {} coordination runtime: {error}",
            launch::role_name(role.role)
        )
    })?;
    Ok(runtime)
}

fn init_process(role: &launch::RoleConfig) -> anyhow::Result<tokio::runtime::Runtime> {
    logging::init_role(&role.logging)?;
    novarocks_worker_rpc::rpc_fd_capacity::log_process_limits();
    let config = &role.config;
    memory_observation::log_installed();
    memory_observation::log_allocator_configuration();
    memory_limit::log_visible_memory();
    let role = memory_thread_roles().data;
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(config.runtime.actual_data_runtime_threads().max(1))
        .max_blocking_threads(config.runtime.data_runtime_max_blocking_threads.max(1))
        .thread_name("novarocks-data-runtime")
        .on_thread_start(move || {
            novarocks_memory::attribution::set_current_thread_role(role)
                .expect("data runtime thread can install its process memory role");
        })
        .thread_stack_size(crate::WORKER_STACK_SIZE_BYTES)
        .build()
        .map_err(|error| anyhow::anyhow!("build data Tokio runtime: {error}"))
}

/// SIGTERM is the production authority for the one-way FE drain. SIGINT uses
/// the same path for local operation; neither signal is interpreted as an
/// immediate process-wide connection cancellation.
fn termination_signal() -> std::io::Result<impl std::future::Future<Output = ()>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        Ok(async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
        })
    }
    #[cfg(not(unix))]
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
    })
}

async fn install_storage(role: &mut launch::RoleConfig) -> anyhow::Result<()> {
    if let Some(catalogs) = &mut role.config.prepared_catalogs {
        catalogs.install_storage().await?;
    }
    Ok(())
}

async fn run_coordinator(
    (mut role, policies): (launch::RoleConfig, CoordinatorPolicies),
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_catalog: std::sync::Arc<novarocks_functions::EngineFunctionCatalog>,
    connector_manifest: Arc<ConnectorManifest>,
    runtime: &tokio::runtime::Handle,
    coordination: CoordinationExecutor,
    shutdown: RoleStop,
    events: &crate::supervisor::RoleEvents,
) -> anyhow::Result<()> {
    let started_at = Instant::now();
    install_storage(&mut role).await?;
    let filesystem =
        composition::compose_connector_file_planning_resources(&role.config, runtime.clone())?;
    let coordinator = composition::compose_coordinator_role_config(
        &role.config,
        policies,
        &role.rpc_trust,
        &role.http,
        started_at,
        node_version,
        static_plan,
        function_catalog,
        connector_manifest,
        runtime.clone(),
        coordination,
        filesystem,
        #[cfg(novarocks_dev_controls)]
        role.test_session.clone(),
    )?;
    // Keep the original Host outside the role future that borrows it.
    let mut coordinator_owner =
        { crate::roles::coordinator::CoordinatorRoleOwner::prepare(coordinator, runtime.clone())? };
    crate::roles::coordinator::run_until_shutdown(&mut coordinator_owner, &shutdown, events)
        .await
        .map_err(|error| anyhow::anyhow!("role=coordinator: {error}"))
}

async fn run_backend(
    build: &crate::build_information::BuildInformation,
    mut role: launch::RoleConfig,
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_set: std::sync::Arc<
        novarocks_execution::runtime::function_set::SealedExecutionFunctionSet,
    >,
    connector_manifest: Arc<ConnectorManifest>,
    runtime: &tokio::runtime::Handle,
    coordination: CoordinationExecutor,
    termination: &crate::supervisor::ProcessTermination,
    events: &crate::supervisor::RoleEvents,
) -> anyhow::Result<()> {
    let started_at = Instant::now();
    install_storage(&mut role).await?;
    let worker = composition::compose_worker_resources(
        role.config.runtime.effective_worker_memory_layout()?,
        role.config.runtime.cache.private_cache_budget,
        runtime.clone(),
    )?;
    let scan_io = start_backend_scan_io(&role.config, &worker.memory)?;
    let backend = match composition::compose_worker_server_config(
        &role.config,
        build,
        &role.rpc_trust,
        &role.http,
        &role.discovery_announce_urls,
        role.worker_rpc_listeners
            .as_ref()
            .expect("prepared worker RPC listeners"),
        started_at,
        node_version,
        static_plan,
        function_set,
        connector_manifest,
        worker,
        runtime.clone(),
        coordination,
        &scan_io.services(),
        #[cfg(novarocks_dev_controls)]
        role.test_session.clone(),
    ) {
        Ok(backend) => backend,
        Err(error) => {
            return match scan_io.shutdown().await {
                Ok(()) => Err(error),
                Err(drain) => Err(error.context(format!("scan I/O shutdown failed: {drain}"))),
            };
        }
    };
    let data_runtime = novarocks_worker_rpc::WorkerDataRuntime::new(
        runtime.clone(),
        std::sync::Arc::clone(&backend.rpc_trust),
        backend.rpc_transport.clone(),
        backend.rpc_ingress.message_limits(),
    )
    .with_transport_memory_observation(backend.local_memory.create_service_observation());
    let mut shutdown = crate::roles::worker::WorkerShutdown {
        signal: termination.stop(),
        graceful: graceful_shutdown(&role.config, termination.request()),
        activity: None,
    };
    let primary = crate::roles::worker::run_until_shutdown(
        backend,
        data_runtime,
        scan_io.services(),
        &mut shutdown,
        events,
    )
    .await
    .map_err(|error| anyhow::anyhow!("role=worker: {error}"));

    finish_backend(primary, scan_io, &shutdown).await
}

fn graceful_shutdown(
    config: &NovaRocksConfig,
    request: RoleStopRequest,
) -> crate::roles::worker::GracefulShutdown {
    crate::roles::worker::GracefulShutdown {
        request,
        grace_period: Duration::from_millis(config.runtime.shutdown_grace_period_ms),
    }
}

async fn finish_backend(
    primary: anyhow::Result<()>,
    scan_io: ScanIoRuntime,
    shutdown: &crate::roles::worker::WorkerShutdown,
) -> anyhow::Result<()> {
    let drain = scan_io
        .shutdown_at(Some((&shutdown.signal, shutdown.activity.as_ref())))
        .await;
    match (primary, drain) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(drain)) => {
            Err(error.context(format!("scan I/O shutdown failed: {drain}")))
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Each normal role receives its own resolved configuration and coordination executor."
)]
async fn run_all_in_one(
    build: &crate::build_information::BuildInformation,
    (mut fe, policies): (launch::RoleConfig, CoordinatorPolicies),
    mut be: launch::RoleConfig,
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_set: std::sync::Arc<
        novarocks_execution::runtime::function_set::SealedExecutionFunctionSet,
    >,
    connector_manifest: Arc<ConnectorManifest>,
    runtime: tokio::runtime::Handle,
    fe_coordination: CoordinationExecutor,
    be_coordination: CoordinationExecutor,
    termination: &crate::supervisor::ProcessTermination,
    events: crate::supervisor::RoleEvents,
) -> anyhow::Result<()> {
    let fe_started_at = Instant::now();
    let be_started_at = Instant::now();
    install_storage(&mut fe).await?;
    install_storage(&mut be).await?;
    let worker = composition::compose_worker_resources(
        be.config.runtime.effective_worker_memory_layout()?,
        be.config.runtime.cache.private_cache_budget,
        runtime.clone(),
    )?;
    let fe_filesystem =
        composition::compose_connector_file_planning_resources(&fe.config, runtime.clone())?;
    let coordinator = composition::compose_coordinator_role_config(
        &fe.config,
        policies,
        &fe.rpc_trust,
        &fe.http,
        fe_started_at,
        node_version.clone(),
        static_plan,
        std::sync::Arc::clone(function_set.catalog()),
        Arc::clone(&connector_manifest),
        runtime.clone(),
        fe_coordination,
        fe_filesystem,
        #[cfg(novarocks_dev_controls)]
        fe.test_session.clone(),
    )?;
    let scan_io = start_backend_scan_io(&be.config, &worker.memory)?;
    let backend = match composition::compose_worker_server_config(
        &be.config,
        build,
        &be.rpc_trust,
        &be.http,
        &be.discovery_announce_urls,
        be.worker_rpc_listeners
            .as_ref()
            .expect("prepared worker RPC listeners"),
        be_started_at,
        node_version,
        static_plan,
        function_set,
        connector_manifest,
        worker,
        runtime.clone(),
        be_coordination,
        &scan_io.services(),
        #[cfg(novarocks_dev_controls)]
        be.test_session.clone(),
    ) {
        Ok(backend) => backend,
        Err(error) => {
            scan_io.shutdown().await?;
            return Err(error);
        }
    };
    let backend_runtime = novarocks_worker_rpc::WorkerDataRuntime::new(
        runtime.clone(),
        std::sync::Arc::clone(&backend.rpc_trust),
        backend.rpc_transport.clone(),
        backend.rpc_ingress.message_limits(),
    )
    .with_transport_memory_observation(backend.local_memory.create_service_observation());
    let backend_scan_io = scan_io.services();
    let (backend_stop_tx, signal) = role_stop_channel();
    let mut backend_stop = crate::roles::worker::WorkerShutdown {
        signal,
        graceful: graceful_shutdown(&be.config, backend_stop_tx.clone()),
        activity: None,
    };
    let mut coordinator_owner = match crate::roles::coordinator::CoordinatorRoleOwner::prepare(
        coordinator,
        runtime.clone(),
    ) {
        Ok(owner) => owner,
        Err(error) => {
            scan_io.shutdown().await?;
            return Err(error.into());
        }
    };
    // Owner stays in this existing process aggregate, outside the role F.
    let coordinator_stop = termination.stop();
    let coordinator_run = async {
        let result = crate::roles::coordinator::run_until_shutdown(
            &mut coordinator_owner,
            &coordinator_stop,
            &events,
        )
        .await;
        events.coordinator_finished(result.is_err());
        result.map_err(|error| anyhow::anyhow!("{error}"))
    };
    let backend_events = events.clone();
    let backend_run = async move {
        let result = crate::roles::worker::run_until_shutdown(
            backend,
            backend_runtime,
            backend_scan_io,
            &mut backend_stop,
            &backend_events,
        )
        .await
        .map_err(|error| anyhow::anyhow!("{error}"));
        let result = finish_backend(result, scan_io, &backend_stop).await;
        backend_events.worker_finished(result.is_err());
        result
    };
    crate::supervisor::supervise_all_in_one(
        coordinator_run,
        backend_run,
        termination.request(),
        backend_stop_tx,
        coordinator_stop.wait(),
    )
    .await
}

fn run(
    resolved: launch::ResolvedServerLaunch,
    build: &crate::build_information::BuildInformation,
    startup_ready: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let node_version = build.node_version()?;
    let (process_role, other_role) = match &resolved {
        launch::ResolvedServerLaunch::Fe(role) | launch::ResolvedServerLaunch::Be(role) => {
            (role, None)
        }
        launch::ResolvedServerLaunch::AllInOne { fe, be } => (fe, Some(be)),
    };
    let connector_manifest = ConnectorManifest::seal()?;
    let connector_manifest = Arc::new(connector_manifest);
    let runtime = init_process(process_role)?;
    let declarations = crate::deployment_config::DeclarationRegistry::trino_484()?;
    for role in std::iter::once(process_role).chain(other_role) {
        crate::deployment_config::effective::log_role(role, declarations);
    }
    let function_set = composition::compose_process_function_set()?;
    let functions = std::sync::Arc::clone(function_set.catalog());
    let static_plan = ServerStaticPlan::compose(&function_set, &connector_manifest)?;
    tracing::info!(
        node_version = node_version.as_str(),
        build_identity = build.build_identity,
        "Resolved node version"
    );
    let handle = runtime.handle().clone();
    let (mut process, events) = crate::supervisor::ProcessOwner::new(runtime);
    // No service starts until all role executors are installed. A failed
    // second construction releases the first here on the synchronous thread.
    let coordination = process.install_coordination(start_coordination(process_role)?);
    let other_coordination = other_role
        .map(start_coordination)
        .transpose()?
        .map(|runtime| process.install_coordination(runtime));
    let termination = {
        let _entered = handle.enter();
        crate::supervisor::ProcessTermination::start(&handle, termination_signal()?)
    };
    startup_ready()?;
    let build = *build;

    process.supervise(events.clone(), async move {
        let mut rules = RuleServices::default();
        let result = async {
            let stop = termination.stop();
            match resolved {
                launch::ResolvedServerLaunch::Fe(role) => {
                    let role = tokio::select! {
                        biased;
                        _ = stop.wait() => return Ok(()),
                        result = rules.coordinator(role) => result?,
                    };
                    run_coordinator(
                        role,
                        node_version,
                        &static_plan,
                        functions,
                        connector_manifest,
                        &handle,
                        coordination,
                        termination.stop(),
                        &events,
                    )
                    .await
                }
                launch::ResolvedServerLaunch::Be(role) => {
                    let role = tokio::select! {
                        biased;
                        _ = stop.wait() => return Ok(()),
                        result = rules.worker(role) => result?,
                    };
                    run_backend(
                        &build,
                        role,
                        node_version,
                        &static_plan,
                        function_set,
                        connector_manifest,
                        &handle,
                        coordination,
                        &termination,
                        &events,
                    )
                    .await
                }
                launch::ResolvedServerLaunch::AllInOne { fe, be } => {
                    let (fe, be) = tokio::select! {
                        biased;
                        _ = stop.wait() => return Ok(()),
                        result = async {
                            let fe = rules.coordinator(fe).await?;
                            let be = rules.worker(be).await?;
                            anyhow::Ok((fe,be))
                        } => result?,
                    };
                    run_all_in_one(
                        &build,
                        fe,
                        be,
                        node_version,
                        &static_plan,
                        function_set,
                        connector_manifest,
                        handle.clone(),
                        coordination,
                        other_coordination.expect("worker coordination runtime was installed"),
                        &termination,
                        events,
                    )
                    .await
                }
            }
        }
        .await;
        rules.shutdown().await;
        let observer = termination.join().await;
        match (result, observer) {
            (Ok(()), observer) => observer,
            (Err(error), Ok(())) => Err(error),
            (Err(error), Err(observer)) => Err(error.context(observer)),
        }
    })
}

/// Reports the same complete-definition pure seal used by production composition.
/// No configuration, listener, connector I/O or runtime resource is opened.
fn build_information_value(
    build: &crate::build_information::BuildInformation,
) -> anyhow::Result<serde_json::Value> {
    let functions = composition::compose_process_function_set()?;
    let seal = crate::compiled_composition::seal_pure_catalog(functions.catalog())?;
    let installed_overloads: Vec<_> = seal
        .catalog
        .metadata()
        .checked_pure_installations()
        .map(|entry| entry.identity().implementation.overload.as_str().to_owned())
        .collect();
    let declared_only_overloads: Vec<_> = seal
        .catalog
        .metadata()
        .definitions()
        .iter()
        .flat_map(|definition| {
            let declaration = definition
                .binding_declaration()
                .expect("sealed definition is bound");
            declaration
                .overloads()
                .iter()
                .filter(|overload| definition.is_declared_only_pure_overload(&overload.identity))
                .map(|overload| {
                    serde_json::json!({
                        "function": declaration.function_id().as_str(),
                        "kind": format!("{:?}", declaration.kind()),
                        "overload": overload.identity.as_str(),
                    })
                })
        })
        .collect();
    let mut value = crate::build_information::value(build)?;
    value["static_plan_interpreter"] = serde_json::json!({
        "name": "compiled_package",
        "pure_function_catalog_digest": hex::encode(seal.catalog.digest()),
        "sealed_definition_count": seal.installed_definitions,
        "installed_overloads": installed_overloads,
        "declared_only_overloads": declared_only_overloads,
        "excluded_definitions": seal.excluded,
    });
    Ok(value)
}

pub fn main(build: crate::build_information::BuildInformation) {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let background = args
        .first()
        .is_some_and(|arg| arg == crate::launcher::BACKGROUND_ENTRY);
    let args = if background { &args[1..] } else { &args[..] };
    if args == ["--config-support"] {
        match crate::deployment_config::effective::render_support_matrix() {
            Ok(markdown) => print!("{markdown}"),
            Err(error) => {
                eprintln!("{error:#}");
                process::exit(1);
            }
        }
        return;
    }
    if args == ["--build-info"] {
        match build_information_value(&build) {
            Ok(value) => println!("{value}"),
            Err(error) => {
                eprintln!("build information composition failed: {error:#}");
                std::process::exit(1);
            }
        }
        return;
    }

    if args
        .first()
        .is_none_or(|command| command == "--help" || command == "-h")
    {
        usage();
        return;
    }
    let parsed = match launch::parse_launch_args(args) {
        Ok(Some(parsed)) => parsed,
        Ok(None) => {
            usage();
            return;
        }
        Err(error) => {
            eprintln!("{error}");
            usage();
            process::exit(1);
        }
    };
    if parsed.print_config.is_some() {
        match crate::deployment_config::effective::print_config(parsed) {
            Ok(true) => return,
            Ok(false) => process::exit(1),
            Err(error) => {
                eprintln!("{error:#}");
                process::exit(1);
            }
        }
    }
    match crate::launcher::dispatch(parsed, args, background, |resolved, startup_ready| {
        run(resolved, &build, startup_ready)
    }) {
        Ok(0) => {}
        Ok(code) => process::exit(code),
        Err(error) => {
            eprintln!("{error:#}");
            process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::app_config::NovaRocksConfig;
    use crate::composition::compose_process_function_set;
    use novarocks_functions::{FunctionKind, FunctionVisibility};

    #[test]
    fn build_information_reports_the_production_pure_support_boundary() {
        let build = crate::build_information::BuildInformation::fixture();
        let value = super::build_information_value(&build).expect("build information");
        let again = super::build_information_value(&build).expect("repeated build information");
        assert_eq!(value, again, "support reporting is deterministic");
        assert!(
            !value
                .to_string()
                .contains("execution_implementation_manifest_digest"),
            "build information contains only current support facts"
        );
        let interpreter = &value["static_plan_interpreter"];
        assert_eq!(interpreter["name"], "compiled_package");
        let sealed = interpreter["sealed_definition_count"].as_u64().unwrap() as usize;
        let excluded = interpreter["excluded_definitions"].as_array().unwrap();
        let functions = compose_process_function_set().expect("function set");
        assert!(sealed > 0);
        assert_eq!(
            sealed + excluded.len(),
            functions.catalog().definitions().len()
        );
        assert!(
            !excluded.iter().any(|entry| entry["name"] == "rand"),
            "RAND has pure owners"
        );
        assert!(
            !excluded.iter().any(|entry| entry["name"] == "sleep"),
            "SLEEP has a complete controlled-wait pure owner"
        );
        assert!(excluded.iter().all(|entry| {
            entry["name"].as_str().is_some_and(|name| !name.is_empty())
                && entry["kind"].as_str().is_some_and(|kind| !kind.is_empty())
                && entry["reason"]
                    .as_str()
                    .is_some_and(|reason| !reason.is_empty())
        }));
        let seal = crate::compiled_composition::seal_pure_catalog(functions.catalog()).unwrap();
        assert_eq!(
            interpreter["pure_function_catalog_digest"],
            hex::encode(seal.catalog.digest())
        );
        let installed_overloads = interpreter["installed_overloads"].as_array().unwrap();
        let actual: Vec<_> = installed_overloads
            .iter()
            .map(|overload| overload.as_str().unwrap())
            .collect();
        let expected: Vec<_> = seal
            .catalog
            .metadata()
            .checked_pure_installations()
            .map(|entry| entry.identity().implementation.overload.as_str().to_owned())
            .collect();
        assert_eq!(actual, expected);
        assert!(actual.contains(&"iceberg/theta-stat/binary/v1"));
        assert!(
            value.to_string().len() < 64 * 1024,
            "harness role capture reads a bounded 64 KiB build report"
        );
    }

    #[test]
    fn only_the_worker_role_builds_a_query_pool() {
        let config = NovaRocksConfig::default();
        let layout = config.runtime.effective_worker_memory_layout().unwrap();
        let worker = crate::composition::compose_worker_local_memory(layout).unwrap();
        let coordinator =
            novarocks_memory::LocalMemoryManager::for_coordinator(layout.process_bound_bytes());

        assert!(coordinator.pool_snapshot().is_none());
        let pool = worker.pool_snapshot().unwrap();
        assert_eq!(
            pool.capacity_bytes + layout.headroom_bytes(),
            layout.process_bound_bytes()
        );
        assert_eq!(
            worker.effective_query_limit(None),
            Some(layout.query_memory_limit_per_node_bytes().get())
        );
        assert_eq!(pool.accounted_bytes, 0);
    }

    #[test]
    fn worker_observation_owners_use_headroom() {
        let config = NovaRocksConfig::default();
        let layout = config.runtime.effective_worker_memory_layout().unwrap();
        let worker = crate::composition::compose_worker_local_memory(layout).unwrap();
        let observation = worker.create_service_observation();
        assert!(observation.coverage().is_ok());
        assert!(worker.observation_metadata_bytes() > 0);
        assert_eq!(worker.pool().unwrap().accounted_bytes(), 0);
        assert_eq!(worker.live_queries(), 0);
        drop(observation);
        assert_eq!(worker.observation_metadata_bytes(), 0);
    }

    #[test]
    fn the_process_seal_retains_iceberg_theta_installations() {
        let function_set = compose_process_function_set().expect("sealed process function set");
        let catalog = function_set.catalog();
        let definition = catalog
            .definition(
                novarocks_iceberg_functions::ICEBERG_THETA_AGGREGATE_NAME,
                FunctionKind::Aggregate,
            )
            .expect("Iceberg hidden aggregate metadata");

        assert_eq!(definition.visibility(), FunctionVisibility::Hidden);
        let declaration = definition
            .binding_declaration()
            .expect("Theta binding owner");
        assert!(std::ptr::eq(
            catalog.definition_by_id(declaration.function_id()).unwrap(),
            definition,
        ));
        let arguments = [novarocks_functions::FunctionArgument::Value {
            value_type: novarocks_functions::FunctionValueType::new(
                arrow_schema::DataType::Int64,
                false,
            ),
            constant: None,
        }];
        let selected = catalog
            .select_exact_overload_observed(
                declaration.function_id(),
                FunctionKind::Aggregate,
                &novarocks_functions::FunctionOverloadId::try_new("iceberg/theta-stat/long/v1")
                    .unwrap(),
                novarocks_functions::FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 1,
                    expected_result_type: None,
                },
                &novarocks_sql::compiler::SqlCompileControl::unbounded(),
            )
            .expect("original installed fixed Theta author");
        assert_eq!(
            selected.aggregate.as_ref().unwrap().state_format.as_str(),
            novarocks_iceberg_functions::ICEBERG_THETA_STATE_FORMAT_IDENTITY
        );
        let seal = crate::compiled_composition::seal_pure_catalog(catalog)
            .expect("production seal includes actual connector installations");
        for overload in declaration.overloads() {
            let installed = seal
                .catalog
                .installed_overload_observed(
                    declaration.function_id(),
                    FunctionKind::Aggregate,
                    &overload.identity,
                    &novarocks_sql::compiler::SqlCompileControl::unbounded(),
                )
                .expect("actual process installs the original Theta pure attachment");
            let theta = installed
                .checked_installation()
                .expect("Theta has a registered checked preparation");
            let record = theta.identity();
            assert_eq!(record.function, *declaration.function_id());
            assert_eq!(
                record.aggregate_state_format.as_ref().unwrap().as_str(),
                novarocks_iceberg_functions::ICEBERG_THETA_STATE_FORMAT_IDENTITY
            );
            assert!(
                matches!(theta.support(), novarocks_functions::InstallationSupport::Versioned(version) if !version.is_empty())
            );
            assert_eq!(installed.implementation().overload, overload.identity);
            assert_eq!(
                installed.implementation().abi,
                novarocks_functions::PureKernelAbi::AggregateV1,
            );
            assert_eq!(
                installed.effects().own_row_error,
                novarocks_functions::FunctionIntrinsicRowError::NotRowEvaluated,
            );
            assert!(installed.effects().environment_dependencies.is_empty());
        }
        let control = novarocks_sql::compiler::SqlCompileControl::unbounded();
        for (name, count) in [
            ("atan2", 1),
            ("pow", 1),
            ("power", 1),
            ("reverse", 3),
            ("last_day_of_month", 3),
        ] {
            let scalar = catalog.definition(name, FunctionKind::Scalar).unwrap();
            let declaration = scalar.binding_declaration().unwrap();
            assert_eq!(declaration.overloads().len(), count);
            for overload in declaration.overloads() {
                let installed = seal
                    .catalog
                    .installed_overload_observed(
                        declaration.function_id(),
                        FunctionKind::Scalar,
                        &overload.identity,
                        &control,
                    )
                    .unwrap();
                let installation = installed.checked_installation().unwrap();
                assert_eq!(
                    installation.support(),
                    novarocks_functions::InstallationSupport::RegisteredScalar
                );
                let kernel = installation.identity();
                assert_eq!(kernel.implementation.overload, overload.identity);
                assert_eq!(
                    kernel.implementation.abi,
                    novarocks_functions::PureKernelAbi::ScalarV1
                );
            }
        }
        assert_ne!(catalog.digest(), [0; 32]);
    }
}
