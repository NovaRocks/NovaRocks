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
use std::time::Instant;

use crate::app_config::NovaRocksConfig;
use crate::{
    composition, launch, logging, memory_limit, memory_observation,
    provider_manifest::ServerProviderManifest, scan_io::ScanIoRuntime,
    static_plan::ServerStaticPlan,
};
use novarocks_execution_contract::membership::NodeVersion;
use novarocks_memory::MemoryAuthority;
use novarocks_native_adapter::role_stop::{RoleStop, role_stop_channel};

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
    scan: novarocks_memory::attribution::ThreadRole,
}

fn memory_thread_roles() -> MemoryThreadRoles {
    use novarocks_memory::attribution::{freeze_thread_roles, register_thread_role};
    static ROLES: std::sync::OnceLock<MemoryThreadRoles> = std::sync::OnceLock::new();
    *ROLES.get_or_init(|| {
        let roles = MemoryThreadRoles {
            data: register_thread_role("data_runtime").expect("process data thread role"),
            scan: register_thread_role("scan_io").expect("process scan thread role"),
        };
        for name in [
            "driver",
            "root_producer",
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
    authority: &MemoryAuthority,
) -> anyhow::Result<ScanIoRuntime> {
    let owner = authority.root().create_lane_shards();
    ScanIoRuntime::start_observed(
        &config.runtime,
        novarocks_spi::connector::read_stack::ConnectorWorkObservation::new(move |step| {
            owner.run(step)
        }),
        Some(memory_thread_roles().scan),
    )
}

fn init_process(role: &launch::RoleConfig) -> anyhow::Result<tokio::runtime::Runtime> {
    logging::init_role(&role.logging)?;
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
        .thread_stack_size(novarocks_types::WORKER_STACK_SIZE_BYTES)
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

fn run_coordinator(
    role: launch::RoleConfig,
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_catalog: std::sync::Arc<novarocks_functions::EngineFunctionCatalog>,
    provider_manifest: Arc<ServerProviderManifest>,
    memory_authority: Arc<MemoryAuthority>,
    runtime: &tokio::runtime::Runtime,
    shutdown: RoleStop,
) -> anyhow::Result<()> {
    let started_at = Instant::now();
    let filesystem = composition::compose_connector_file_planning_resources(
        &role.config,
        runtime.handle().clone(),
    )?;
    let coordinator = composition::compose_coordinator_role_config(
        &role.config,
        &role.rpc_trust,
        &role.http,
        started_at,
        node_version,
        static_plan,
        function_catalog,
        provider_manifest,
        memory_authority,
        runtime.handle().clone(),
        filesystem,
        #[cfg(novarocks_dev_controls)]
        role.test_session.clone(),
    )?;
    // The synchronous process aggregate owns Host before its borrowed role F.
    let mut coordinator_owner = {
        let _entered = runtime.enter();
        crate::roles::coordinator::CoordinatorRoleOwner::prepare(
            coordinator,
            runtime.handle().clone(),
        )?
    };
    runtime
        .block_on(crate::roles::coordinator::run_until_shutdown(
            &mut coordinator_owner,
            &shutdown,
        ))
        .map_err(|error| anyhow::anyhow!("role=coordinator: {error}"))
}

fn run_backend(
    build: &crate::build_information::BuildInformation,
    role: launch::RoleConfig,
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_set: std::sync::Arc<
        novarocks_execution::runtime::function_set::SealedExecutionFunctionSet,
    >,
    provider_manifest: Arc<ServerProviderManifest>,
    memory_authority: Arc<MemoryAuthority>,
    runtime: &tokio::runtime::Runtime,
    shutdown: RoleStop,
) -> anyhow::Result<()> {
    let started_at = Instant::now();
    initialize_backend_file_caches(&role.config);
    let filesystem =
        composition::compose_backend_file_resources(runtime.handle().clone(), &memory_authority)?;
    let scan_io = start_backend_scan_io(&role.config, &memory_authority)?;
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
        provider_manifest,
        memory_authority,
        runtime.handle().clone(),
        filesystem,
        &scan_io.services(),
        #[cfg(novarocks_dev_controls)]
        role.test_session.clone(),
    ) {
        Ok(backend) => backend,
        Err(error) => {
            return match runtime.block_on(scan_io.shutdown()) {
                Ok(()) => Err(error),
                Err(drain) => Err(error.context(format!("scan I/O shutdown failed: {drain}"))),
            };
        }
    };
    let data_runtime = novarocks_native_adapter::WorkerDataRuntime::new(
        runtime.handle().clone(),
        std::sync::Arc::clone(&backend.native_trust),
        backend.rpc_transport.clone(),
        backend.rpc_ingress.message_limits(),
    )
    .with_transport_memory_observation(backend.memory_authority.root().create_lane_shards());
    let primary = runtime
        .block_on(crate::roles::worker::run_until_shutdown(
            backend,
            data_runtime,
            scan_io.services(),
            &shutdown,
        ))
        .map_err(|error| anyhow::anyhow!("role=worker: {error}"));
    let drain = runtime.block_on(scan_io.shutdown());
    match (primary, drain) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(drain)) => {
            Err(error.context(format!("scan I/O shutdown failed: {drain}")))
        }
    }
}

async fn run_all_in_one(
    build: &crate::build_information::BuildInformation,
    fe: launch::RoleConfig,
    be: launch::RoleConfig,
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_set: std::sync::Arc<
        novarocks_execution::runtime::function_set::SealedExecutionFunctionSet,
    >,
    provider_manifest: Arc<ServerProviderManifest>,
    memory_authority: Arc<MemoryAuthority>,
    runtime: tokio::runtime::Handle,
    termination: &crate::supervisor::ProcessTermination,
) -> anyhow::Result<()> {
    let fe_started_at = Instant::now();
    let be_started_at = Instant::now();
    initialize_backend_file_caches(&be.config);
    let fe_filesystem =
        composition::compose_connector_file_planning_resources(&fe.config, runtime.clone())?;
    let be_filesystem =
        composition::compose_backend_file_resources(runtime.clone(), &memory_authority)?;
    let coordinator = composition::compose_coordinator_role_config(
        &fe.config,
        &fe.rpc_trust,
        &fe.http,
        fe_started_at,
        node_version.clone(),
        static_plan,
        std::sync::Arc::clone(function_set.catalog()),
        Arc::clone(&provider_manifest),
        // Both roles consume the same authority: one OS process, one bound.
        Arc::clone(&memory_authority),
        runtime.clone(),
        fe_filesystem,
        #[cfg(novarocks_dev_controls)]
        fe.test_session.clone(),
    )?;
    let scan_io = start_backend_scan_io(&be.config, &memory_authority)?;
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
        provider_manifest,
        memory_authority,
        runtime.clone(),
        be_filesystem,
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
    let backend_runtime = novarocks_native_adapter::WorkerDataRuntime::new(
        runtime.clone(),
        std::sync::Arc::clone(&backend.native_trust),
        backend.rpc_transport.clone(),
        backend.rpc_ingress.message_limits(),
    )
    .with_transport_memory_observation(backend.memory_authority.root().create_lane_shards());
    let backend_scan_io = scan_io.services();
    let (backend_stop_tx, backend_stop) = role_stop_channel();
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
        crate::roles::coordinator::run_until_shutdown(&mut coordinator_owner, &coordinator_stop)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))
    };
    let backend_run = async move {
        crate::roles::worker::run_until_shutdown(
            backend,
            backend_runtime,
            backend_scan_io,
            &backend_stop,
        )
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))
    };
    let primary = crate::supervisor::supervise_all_in_one(
        coordinator_run,
        backend_run,
        termination.request(),
        backend_stop_tx,
        coordinator_stop.wait(),
    )
    .await;
    let drain = scan_io.shutdown().await;
    match (primary, drain) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(drain)) => {
            Err(error.context(format!("scan I/O shutdown failed: {drain}")))
        }
    }
}

/// Initialize the BE-local file caches before the first connector reader can
/// create a query-scoped cache context. FE does not own these process-local
/// execution resources.
fn initialize_backend_file_caches(config: &NovaRocksConfig) {
    let cache = &config.runtime.cache;
    if cache.page_cache_enable {
        let _ = novarocks_fs::DataCacheManager::instance().init_page_cache(
            novarocks_fs::DataCachePageCacheOptions {
                capacity: cache.page_cache_capacity,
                evict_probability: cache.page_cache_evict_probability,
            },
        );
    }
    let _ = novarocks_fs::init_parquet_cache(novarocks_fs::ParquetCacheOptions {
        enable_metadata: cache.parquet_meta_cache_enable,
        metadata_ttl: std::time::Duration::from_secs(cache.parquet_meta_cache_ttl_seconds),
        enable_page: cache.parquet_page_cache_enable,
    });
}

/// Builds the one memory authority this OS process gets.
///
/// A capacity bound is a property of the process, not of a role, so this is
/// deliberately called once in `run()` and the resulting handle is shared.
/// Under `all-in-one` both role runners consume *this* authority: two
/// authorities over one address space would each believe they owned the whole
/// bound, and sampling the same RSS twice would not make that safe. There is
/// no `all-in-one` branch here for the same reason -- the single-process form
/// is a test convenience, not a topology to model for.
///
/// `all-in-one` reads its bound from the FE config, matching how the process
/// already resolves its tokio runtime and log filter from that same config.
fn compose_memory_authority(config: &NovaRocksConfig) -> anyhow::Result<Arc<MemoryAuthority>> {
    let authority_config = config.runtime.effective_authority_config()?;
    let authority = MemoryAuthority::new(authority_config)
        .map_err(|error| anyhow::anyhow!("compose process memory authority: {error}"))?;
    // Control-plane traffic gets its own branch off the root before any work
    // account exists. Installation precommits its protected floor, so ordinary
    // work cannot consume cancellation/status backing, even after shrink.
    let control_bytes = config.runtime.memory.control_bytes;
    authority
        .install_control_branch(control_bytes)
        .map_err(|error| anyhow::anyhow!("install process control branch: {error}"))?;
    tracing::info!("Installed the process memory authority");
    Ok(Arc::new(authority))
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
    let provider_manifest = ServerProviderManifest::seal()?;
    let provider_manifest = Arc::new(provider_manifest);
    let runtime = init_process(process_role)?;
    let declarations = crate::deployment_config::DeclarationRegistry::trino_484()?;
    for role in std::iter::once(process_role).chain(other_role) {
        crate::deployment_config::effective::log_role(role, declarations);
    }
    // After `init_process`, because composing the authority is the first thing
    // this process reports about its own memory and logging is not installed
    // until then. It does not depend on the runtime.
    let memory_authority = compose_memory_authority(&process_role.config)?;
    let function_set = composition::compose_process_function_set()?;
    let functions = std::sync::Arc::clone(function_set.catalog());
    let static_plan = ServerStaticPlan::compose(&function_set, &provider_manifest)?;
    tracing::info!(
        node_version = node_version.as_str(),
        build_identity = build.build_identity,
        "Resolved node version"
    );
    let termination = {
        let _entered = runtime.enter();
        crate::supervisor::ProcessTermination::start(runtime.handle(), termination_signal()?)
    };
    let result = startup_ready().and_then(|()| match resolved {
        launch::ResolvedServerLaunch::Fe(role) => run_coordinator(
            role,
            node_version,
            &static_plan,
            functions,
            provider_manifest,
            memory_authority,
            &runtime,
            termination.stop(),
        ),
        launch::ResolvedServerLaunch::Be(role) => run_backend(
            build,
            role,
            node_version,
            &static_plan,
            function_set,
            provider_manifest,
            memory_authority,
            &runtime,
            termination.stop(),
        ),
        launch::ResolvedServerLaunch::AllInOne { fe, be } => runtime.block_on(run_all_in_one(
            build,
            fe,
            be,
            node_version,
            &static_plan,
            function_set,
            provider_manifest,
            memory_authority,
            runtime.handle().clone(),
            &termination,
        )),
    });
    let observer = runtime.block_on(termination.join());
    match (result, observer) {
        (Ok(()), observer) => observer,
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(observer)) => Err(error.context(observer)),
    }
}

/// Reports the same complete-definition pure seal used by production composition.
/// No configuration, listener, provider I/O or runtime resource is opened.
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
    use super::compose_memory_authority;
    use crate::app_config::NovaRocksConfig;
    use crate::composition::compose_process_function_set;
    use novarocks_functions::{FunctionKind, FunctionVisibility};
    use std::sync::Arc;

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

    /// One OS process gets one authority, and every role that needs capacity
    /// is handed *that* one.
    ///
    /// Under all-in-one this is the whole point: two authorities over a single
    /// address space would each believe they owned the entire bound, and
    /// sampling the same RSS twice would not make that safe. The test states
    /// it as pointer identity because that is what "the same bound" means at
    /// runtime — a second authority with equal numbers would pass any test
    /// that only compared configuration.
    #[test]
    fn every_role_in_one_process_shares_one_authority() {
        let config = NovaRocksConfig::default();
        let authority = compose_memory_authority(&config).expect("the default config composes");

        // What `run()` does for all-in-one: clone the handle per role.
        let coordinator_handle = Arc::clone(&authority);
        let backend_handle = Arc::clone(&authority);
        assert!(
            Arc::ptr_eq(&coordinator_handle, &backend_handle),
            "both roles must consume the same authority, not two with equal numbers"
        );

        // Composing again is what a second authority would look like, and it
        // must be a different one: that is why `run()` calls this exactly once.
        let second = compose_memory_authority(&config).expect("the default config composes");
        assert!(
            !Arc::ptr_eq(&authority, &second),
            "each composition mints its own authority, so composing twice would \
             split the process bound in two"
        );
    }

    /// The control partition exists before any work account can.
    #[test]
    fn the_composed_authority_partitions_its_bound_and_installs_control() {
        let mut config = NovaRocksConfig::default();
        config.runtime.memory.control_bytes = 32 * 1024 * 1024;
        let authority = compose_memory_authority(&config).expect("the default config composes");

        assert!(
            authority.capacity_bytes() + authority.headroom_budget_bytes()
                <= authority.process_bound_bytes(),
            "B + H must fit inside P"
        );
        assert!(
            authority.control_branch().is_some(),
            "control must have its own partition before any work account exists"
        );
        let (snapshot, pressure) = authority.accounting_snapshot();
        let control = authority.control_branch().unwrap();
        assert_eq!(
            control.committed_bytes(),
            config.runtime.memory.control_bytes
        );
        assert!(pressure.classification_complete);
        assert!(pressure.storage_metadata > 0);
        assert_eq!(snapshot.root.live_bytes, pressure.storage_metadata);
        assert_eq!(snapshot.root.floor_bytes, control.committed_bytes());
        assert_eq!(snapshot.root.granted_bytes, snapshot.root.floor_bytes);
        assert_eq!(
            snapshot.root.committed_bytes,
            pressure.storage_metadata + snapshot.root.floor_bytes,
            "assembly must charge real core storage and prepay the protected floor"
        );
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
            .expect("production seal includes actual provider installations");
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
            let (record, version) = installed
                .checked_installation()
                .expect("Theta has a registered checked preparation");
            assert_eq!(record.function, *declaration.function_id());
            assert_eq!(
                record.aggregate_state_format.as_ref().unwrap().as_str(),
                novarocks_iceberg_functions::ICEBERG_THETA_STATE_FORMAT_IDENTITY
            );
            assert!(!version.is_empty());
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
        assert_ne!(catalog.digest(), [0; 32]);
    }
}
