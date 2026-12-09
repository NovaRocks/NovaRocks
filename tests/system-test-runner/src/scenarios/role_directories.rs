// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

//! Shared role-directory witness for NovaRocks and the pinned Trino image.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::net::UdpSocket;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use novarocks_cluster_harness::resource_registration::{Registration, register};
use novarocks_cluster_harness::{BePorts, CrossProcessRuntime, PublishedRoleDirectories};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use novarocks_test_trino_client::{ClientConfig, ClientSession, TrinoClient, TrinoValue};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::actors::sql::{SqlSession, integer_column};
use crate::actors::trino_protocol::TrinoClient as RawTrinoClient;
use crate::scenario::{
    SUPPLIED_REST_PUBLICATION, Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv,
    ScenarioEnvRequirement, ScenarioFeatures, ScenarioFixture, ScenarioHeavyReason,
    ScenarioLaunchConfig,
};

mod health;
mod migration;
mod object_errors;
pub(super) use health::RoleHealthTrino484;

const INSTANCES: [&str; 4] = ["coordinator", "worker0", "worker1", "worker2"];
const STOCK_RECEIPT: &str = "trino-cluster.json";
const WORKERS: usize = INSTANCES.len() - 1;
const ROLE_MOUNT: ScenarioEnv = ScenarioEnv::optional_value(
    "NOVA_CFG3D_NOVAROCKS_ROLE_MOUNT",
    "path to the existing read-only mount of the NovaRocks roles",
);
const ROLE_PUBLICATION_ENVIRONMENT: &[ScenarioEnv] = &[
    SUPPLIED_REST_PUBLICATION,
    ScenarioEnv::new(
        "NOVA_ENV_MANIFEST",
        "file-content",
        ScenarioEnvRequirement::Optional,
        "published fixture manifest evidence",
    ),
    ROLE_MOUNT,
];
const ROLE_DIRECTORIES_REFERENCES: &[ReferenceInput] = &[
    ReferenceInput::TrinoImage,
    ReferenceInput::TrinoHelmDirectories,
];

#[derive(Default)]
pub(super) struct RoleDirectories {
    prepared: Mutex<Option<Prepared>>,
}

struct Prepared {
    budget: RunBudget,
    env_file: PathBuf,
    nova_role_mount: PathBuf,
    root: PathBuf,
    storage: String,
    deployment: PublishedRoleDirectories,
    installation_ids: BTreeMap<&'static str, String>,
    original_files: BTreeMap<String, String>,
    registration: Option<Registration>,
}

impl Scenario for RoleDirectories {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("role.configuration")
    }

    fn name(&self) -> &'static str {
        "deployment/role-directories-trino-484"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = role_declaration(ScenarioDeclaration::container(file!()))
            .with_references(ROLE_DIRECTORIES_REFERENCES);
        declaration.owned_inputs.extend([
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/role_directories/migration.rs".into(),
                kind: InputKind::Member,
            },
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/role_directories/object_errors.rs"
                    .into(),
                kind: InputKind::Member,
            },
            OwnedInput {
                path: "docker/iceberg-rest/trino_run.py".into(),
                kind: InputKind::Container,
            },
        ]);
        declaration
    }

    fn check_static_run_inputs(&self, _: usize, budget: &RunBudget) -> Result<()> {
        read_role_publication(budget)?;
        Ok(())
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        budget.check_work()?;
        let RolePublication {
            env_file,
            storage,
            nova_role_mount,
            roles,
            installation_ids,
            role_files,
        } = read_role_publication(budget)?;
        let working_directory = root.join("nova-role-work");
        fs::create_dir(&working_directory)?;
        // Select the host address on its actual routed interface without sending a packet.
        let host = UdpSocket::bind("0.0.0.0:0")?;
        host.connect("192.0.2.1:9")?;
        let host = host.local_addr()?.ip();
        ensure!(
            host.is_ipv4() && !host.is_loopback() && !host.is_unspecified(),
            "the host has no routable IPv4 address for the cross-namespace probe"
        );
        let deployment = PublishedRoleDirectories {
            coordinator: roles.coordinator,
            backends: roles.backends,
            runtime: roles.runtime,
            environment: roles.environment,
            local_sql_user: roles.local_sql_user,
            working_directory: working_directory.canonicalize()?,
            advertise_host: host.to_string(),
        };
        fs::write(
            root.join("role-files.json"),
            serde_json::to_vec_pretty(&role_files)?,
        )?;
        let mut launch = ScenarioLaunchConfig::default();
        for child in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            child.insert(
                "NOVA_TRINO_NODE_ADDRESS".into(),
                deployment.advertise_host.clone(),
            );
        }
        launch.config_overlay.published_roles = Some(deployment.clone());
        *self
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("role-directory scenario lock poisoned"))? =
            Some(Prepared {
                budget: budget.clone(),
                env_file,
                nova_role_mount,
                root: root.canonicalize()?,
                storage,
                deployment,
                installation_ids,
                original_files: role_files,
                registration: None,
            });
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let mut slot = self
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("role-directory scenario lock poisoned"))?;
        let prepared = slot
            .as_mut()
            .context("missing prepared role-directory publication")?;
        let image = &context
            .reference()
            .trino_image
            .as_ref()
            .context("Trino reference image was not resolved")?
            .image_id;
        let (handwritten, stock_inputs, stock_manifest) =
            migration::prepare_handwritten(context, &prepared.root, &prepared.deployment)?;
        prepared.registration = Some(register(
            &prepared.root,
            "role-directories",
            "trino-and-rest",
            "Exact Trino containers in trino-cluster.json and the original fixture-run REST namespace",
        )?);
        let receipt = prepared.root.join(STOCK_RECEIPT);
        let name = format!(
            "cfg3d-{}",
            &prepared.budget.identity().run_id[prepared.budget.identity().run_id.len() - 12..]
        );
        invoke(
            prepared,
            "trino_run.py",
            "start-cluster",
            "stock-start",
            &[
                "--receipt",
                path_text(&receipt)?,
                "--name",
                &name,
                "--image",
                image,
                "--migrated-role-manifest",
                path_text(&stock_manifest)?,
            ],
            false,
        )?;
        let stock: Value = serde_json::from_slice(&fs::read(&receipt)?)?;
        ensure!(
            stock["started"] == true && stock["image_id"] == *image,
            "stock cluster receipt is incomplete"
        );
        stock_inputs.verify_receipt(&stock_manifest, &stock)?;
        let role_mounts = verify_instances(prepared, context, &stock, &stock_inputs)?;
        let versions = observed_versions(context)?;
        verify_primary_from_container(prepared, &stock, &versions)?;
        context.action("Verified role-local RPC readiness and primary HTTP policies from the stock container network");

        let deadline = context.deadline();
        let mut nova = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let nova_nodes = nova.execute(
            "SELECT node_id, coordinator, http_uri, node_version, state FROM system.runtime.nodes ORDER BY node_id",
        )?;
        ensure!(
            nova_nodes.rows.len() == 4,
            "NovaRocks SQL did not observe the complete 1FE+3BE topology"
        );
        let expected_uri = format!(
            "http://{}:{}",
            prepared.deployment.advertise_host, prepared.deployment.runtime.fe_http_port
        );
        let launches = context.recheck_live_process_launch_identities()?;
        let coordinator = launches[0]
            .ready
            .as_ref()
            .context("missing coordinator READY")?;
        let (observed_node, observed_process) = context
            .handle()
            .coordinator_identity(Duration::from_secs(1))?;
        ensure!(
            observed_node == coordinator.installation_node_id
                && observed_process.to_string() == coordinator.process_id,
            "cluster resource does not identify the launcher READY coordinator"
        );
        let workers = context.handle().launched_worker_topology()?;
        ensure!(
            workers.len() == 3,
            "candidate management omitted launched workers"
        );
        for ((launch, worker), instance) in launches[1..]
            .iter()
            .zip(&workers)
            .zip(INSTANCES[1..].iter())
        {
            let ready = launch.ready.as_ref().context("missing worker READY")?;
            ensure!(
                ready.control_endpoint.as_ref() == Some(&worker.control_endpoint)
                    && worker.node_id.as_deref()
                        == Some(prepared.installation_ids[instance].as_str())
                    && worker.node_id.as_deref() == Some(ready.installation_node_id.as_str())
                    && worker.process_id.as_deref() == Some(ready.process_id.as_str()),
                "workers resource differs from {instance} READY"
            );
        }
        let mut actual = BTreeSet::new();
        for row in &nova_nodes.rows {
            let [
                TrinoValue::Text(node_id),
                TrinoValue::Boolean(is_coordinator),
                uri,
                TrinoValue::Text(version),
                TrinoValue::Text(state),
            ] = row.as_slice()
            else {
                anyhow::bail!("unexpected NovaRocks node row {row:?}");
            };
            let instance = INSTANCES
                .iter()
                .find(|instance| prepared.installation_ids[*instance] == *node_id)
                .with_context(|| format!("SQL returned unknown installation {node_id}"))?;
            ensure!(
                actual.insert(*instance),
                "duplicate installation row in the four-role fixture"
            );
            ensure!(
                *is_coordinator == (*instance == "coordinator")
                    && version == &versions[instance]
                    && state == "active",
                "{instance} SQL row disagrees with the actual deployed role: {row:?}"
            );
            if *is_coordinator {
                ensure!(
                    uri == &TrinoValue::Text(expected_uri.clone()),
                    "coordinator SQL row did not publish its original HTTP authority"
                );
            } else {
                ensure!(
                    *uri == TrinoValue::Null,
                    "worker SQL row published an unknown HTTP address"
                );
            }
        }
        ensure!(
            actual == BTreeSet::from(INSTANCES),
            "candidate omitted a launched installation"
        );
        save(
            &prepared.root,
            "nova-nodes.json",
            &json_rows(&nova_nodes.rows)?,
        )?;

        context.shutdown()?;
        let helm = context
            .reference()
            .trino_helm_directories
            .as_ref()
            .context("official Helm-derived role directories were not provided")?;
        let helm =
            migration::prepare_helm(context, &prepared.root, [&helm.coordinator, &helm.worker])?;
        let mut helm_cluster = helm.launch(context, "helm-migration", None)?;
        helm_cluster.shutdown()?;
        let mut migrated = handwritten.launch(
            context,
            "handwritten-migration",
            Some(&prepared.deployment.advertise_host),
        )?;
        let mut writer = SqlSession::new(
            migrated.sql_user(),
            migrated.runtime().fe_trino_port,
            deadline,
        )?;
        let schema = prepared.budget.identity().resource_name("cfg3d")?;
        let table = format!("ice_rest.{schema}.physical_rows");
        writer.execute(format!("CREATE SCHEMA ice_rest.{schema}"))?;
        writer.execute(format!(
            "CREATE TABLE {table} (value INTEGER) WITH (format_version = 2)"
        ))?;
        writer.execute(format!("INSERT INTO {table} VALUES (13), (37), (484)"))?;
        let query = format!("SELECT value FROM {table} ORDER BY value");
        let actor = RawTrinoClient::new(
            migrated.runtime().fe_trino_port,
            migrated.sql_user(),
            deadline,
            &prepared.root.join("nova-physical-select-http"),
        )?;
        let nova_errors = object_errors::observe(
            &RawTrinoClient::new(
                migrated.runtime().fe_trino_port,
                migrated.sql_user(),
                deadline,
                &prepared.root.join("nova-object-errors-http"),
            )?,
            &schema,
        )?;
        save(&prepared.root, "nova-object-errors.json", &nova_errors)?;
        let pages = super::trino_protocol::success(&actor, &query)?;
        let terminal = super::trino_protocol::terminal(&pages)?.json()?;
        let query_id = required_text(&terminal, "id")?;
        let mut rows = Vec::new();
        for page in &pages {
            let body = page.json()?;
            ensure!(body["id"] == query_id, "physical SELECT changed query ID");
            if let Some(data) = body["data"].as_array() {
                rows.extend(data.iter().cloned());
            }
        }
        ensure!(
            rows == [json!([13]), json!([37]), json!([484])],
            "NovaRocks physical row oracle failed: {rows:?}"
        );
        ensure!(
            terminal["stats"]["nodes"]
                .as_u64()
                .is_some_and(|nodes| nodes > 0)
                && terminal["stats"]["physicalInputBytes"]
                    .as_u64()
                    .is_some_and(|bytes| bytes > 0),
            "physical SELECT had no remote input on its successful terminal page: {terminal}"
        );
        let files_query = format!(
            "SELECT file_path, record_count FROM ice_rest.{schema}.\"physical_rows$files\" ORDER BY file_path"
        );
        let files = writer.execute(&files_query)?;
        ensure!(
            !files.rows.is_empty(),
            "fixture table has no data file identity"
        );
        save(
            &prepared.root,
            "nova-scan.json",
            &json!({
                "query_id": query_id, "rows": rows, "terminal": terminal, "data_files": json_rows(&files.rows)?,
            }),
        )?;

        // Each engine owns its original lifecycle. The shared table remains until both reads have completed.
        migrated.shutdown()?;
        context.action("Observed migrated NovaRocks FE and three BE exits before the stock scan");
        let host_port = port(&stock, "coordinator_host_port")?;
        let client = TrinoClient::new(ClientConfig {
            host: "127.0.0.1".into(),
            port: host_port,
            user: "root".into(),
            source: "novarocks-cfg3d".into(),
        })?;
        let mut session = ClientSession::new("UTC");
        let nodes_sql = "SELECT node_id, coordinator FROM system.runtime.nodes WHERE state = 'active' ORDER BY node_id";
        let expected: BTreeSet<_> = prepared
            .installation_ids
            .iter()
            .map(|(role, id)| (id.clone(), *role == "coordinator"))
            .collect();
        loop {
            prepared.budget.check_work()?;
            let poll_deadline = deadline.min(Instant::now() + Duration::from_secs(3));
            if let Ok(nodes) = client.execute(&mut session, nodes_sql, poll_deadline) {
                let found: BTreeSet<_> = nodes
                    .rows
                    .iter()
                    .filter_map(|row| match row.as_slice() {
                        [TrinoValue::Text(id), TrinoValue::Boolean(coordinator)] => {
                            Some((id.clone(), *coordinator))
                        }
                        _ => None,
                    })
                    .collect();
                ensure!(
                    found.is_subset(&expected),
                    "stock Trino admitted an unexpected member: {found:?}"
                );
                save(&prepared.root, "stock-nodes.json", &json_rows(&nodes.rows)?)?;
                if found == expected && nodes.rows.len() == 4 {
                    break;
                }
            }
            ensure!(
                Instant::now() < deadline,
                "stock Trino did not converge to the four exact installation IDs"
            );
            std::thread::sleep(Duration::from_millis(200));
        }
        let stock_errors = object_errors::observe(
            &RawTrinoClient::new(
                host_port,
                "root",
                deadline,
                &prepared.root.join("stock-object-errors-http"),
            )?,
            &schema,
        )?;
        save(&prepared.root, "stock-object-errors.json", &stock_errors)?;
        ensure!(
            nova_errors == stock_errors,
            "candidate SQL object responses differ from stock Trino 484: candidate={nova_errors}, stock={stock_errors}"
        );
        let stock_result = client.execute(&mut session, &query, deadline)?;
        ensure!(
            integer_column(&stock_result)? == [13, 37, 484],
            "stock Trino physical row oracle failed"
        );
        ensure!(
            stock_result
                .query_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
            "invalid observed Trino query ID"
        );
        let physical_input = client.execute(&mut session, &format!(
            "SELECT node_id, physical_input_bytes FROM system.runtime.tasks WHERE query_id = '{}' AND physical_input_bytes > 0",
            stock_result.query_id,
        ), deadline)?;
        let stock_files = client.execute(&mut session, &files_query, deadline)?;
        ensure!(
            json_rows(&stock_files.rows)? == json_rows(&files.rows)?,
            "the same Iceberg table exposed different data file identities"
        );
        save(
            &prepared.root,
            "stock-scan.json",
            &json!({
                "query_id": stock_result.query_id, "rows": integer_column(&stock_result)?,
                "physical_input": json_rows(&physical_input.rows)?, "data_files": json_rows(&stock_files.rows)?,
            }),
        )?;
        ensure!(
            physical_input
                .rows
                .iter()
                .any(|row| matches!(row.as_slice(),
            [TrinoValue::Text(id), TrinoValue::Integer(bytes)] if *bytes > 0
            && expected.contains(&(id.clone(), false)))),
            "no expected Trino worker physically read the target query's data"
        );
        verify_files(
            prepared
                .env_file
                .parent()
                .context("fixed publication directory")?,
            &prepared.original_files,
        )?;
        verify_files(&prepared.nova_role_mount, &prepared.original_files)?;
        stock_inputs.verify_files()?;
        context.action("Verified byte-identical inputs and the stock Trino worker's physical scan for the exact statement");
        if prepared.env_file.parent() != Some(prepared.nova_role_mount.as_path()) {
            ensure!(
                role_mounts,
                "an explicit alternate role mount must be read-only"
            );
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let mut slot = self
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("role-directory scenario lock poisoned"))?;
        let Some(prepared) = slot.take() else {
            return Ok(());
        };
        let receipt = prepared.root.join(STOCK_RECEIPT);
        if prepared.registration.is_none() {
            return Ok(());
        }
        let stop = if receipt.exists() {
            invoke(
                &prepared,
                "trino_run.py",
                "stop-cluster",
                "stock-stop",
                &["--receipt", path_text(&receipt)?],
                true,
            )
            .map(|_| ())
        } else {
            Ok(())
        };
        let outcome = if stop.is_ok() {
            invoke(
                &prepared,
                "fixture_run.py",
                "cleanup-run",
                "rest-cleanup",
                &[],
                true,
            )
            .and_then(|body| {
                let cleanup: Value = serde_json::from_str(&body)?;
                ensure!(
                    cleanup["complete"] == true,
                    "fixture run cleanup did not settle"
                );
                Ok(())
            })
        } else {
            stop
        };
        let mut registration = prepared.registration.expect("tracked external fixture");
        let settlement = registration.settle(&outcome);
        outcome?;
        settlement
    }
}

fn role_declaration(declaration: ScenarioDeclaration) -> ScenarioDeclaration {
    declaration
        .with_environment(ROLE_PUBLICATION_ENVIRONMENT)
        .with_environment(super::declarations::DOCKER_ENVIRONMENT)
        .with_workers(WORKERS)
        .with_fixture(ScenarioFixture::PublishedRest)
        .with_heavy(ScenarioHeavyReason {
            reason: "external-programs",
            detail: "Requires a pinned Trino 484 image, the shared Docker REST and object-store publication, and network access between the host and fixture containers.",
        })
}

struct PublishedRoles {
    coordinator: PathBuf,
    backends: Vec<PathBuf>,
    runtime: CrossProcessRuntime,
    environment: String,
    local_sql_user: String,
}

struct RolePublication {
    env_file: PathBuf,
    storage: String,
    nova_role_mount: PathBuf,
    roles: PublishedRoles,
    installation_ids: BTreeMap<&'static str, String>,
    role_files: BTreeMap<String, String>,
}

fn read_role_publication(budget: &RunBudget) -> Result<RolePublication> {
    let (env_file, storage) = crate::scenario::supplied_rest_publication(budget)?;
    let publication = env_file
        .parent()
        .context("role-directory publication parent")?;
    let nova_role_mount = std::env::var_os(ROLE_MOUNT.input.name)
        .map(PathBuf::from)
        .map_or_else(|| Ok(publication.to_path_buf()), fs::canonicalize)
        .context("resolve the NovaRocks mount of the role publication")?;
    let storage = storage.to_json()?;
    let manifest: Value = serde_json::from_slice(&fs::read(publication.join("manifest.json"))?)?;
    let settings = &manifest["novarocks"];
    let roles = &settings["role_endpoints"];
    let mut installation_ids = BTreeMap::new();
    let mut directories = BTreeMap::new();
    for instance in INSTANCES {
        let etc = PathBuf::from(required_text(&settings["role_etc_dirs"], instance)?);
        ensure!(
            etc.canonicalize()? == etc && etc.starts_with(publication),
            "role {instance} escaped its fixed publication"
        );
        directories.insert(
            instance,
            nova_role_mount.join(etc.strip_prefix(publication)?),
        );
        installation_ids.insert(
            instance,
            required_text(&roles[instance], "installation_id")?.to_owned(),
        );
    }
    let roles = PublishedRoles {
        coordinator: directories
            .remove("coordinator")
            .context("FE role directory")?,
        backends: INSTANCES[1..]
            .iter()
            .map(|instance| directories.remove(instance).context("BE role directory"))
            .collect::<Result<_>>()?,
        runtime: CrossProcessRuntime {
            fe_http_port: port(&roles["coordinator"], "http_port")?,
            fe_trino_port: port(&roles["coordinator"], "local_sql_port")?,
            be: INSTANCES[1..]
                .iter()
                .map(|instance| {
                    Ok(BePorts {
                        http: port(&roles[instance], "http_port")?,
                        grpc: port(&roles[instance], "native_port")?,
                        control_grpc: port(&roles[instance], "control_port")?,
                    })
                })
                .collect::<Result<_>>()?,
        },
        environment: required_text(settings, "node_environment")?.to_owned(),
        local_sql_user: required_text(&roles["coordinator"], "local_sql_user")?.to_owned(),
    };
    let files: BTreeMap<String, String> =
        serde_json::from_slice(&fs::read(publication.join("files.json"))?)?;
    let role_files: BTreeMap<_, _> = files
        .into_iter()
        .filter(|(name, _)| name.starts_with("roles/"))
        .collect();
    ensure!(
        !role_files.is_empty(),
        "fixture omitted role-file content identities"
    );
    verify_files(publication, &role_files)?;
    if nova_role_mount != publication {
        verify_files(&nova_role_mount, &role_files)?;
        for instance in INSTANCES {
            ensure!(
                read_only_mount(&nova_role_mount.join("roles").join(instance))?,
                "NovaRocks role {instance} is not mounted read-only"
            );
        }
    }
    Ok(RolePublication {
        env_file,
        storage,
        nova_role_mount,
        roles,
        installation_ids,
        role_files,
    })
}

fn verify_instances(
    prepared: &Prepared,
    context: &ScenarioContext,
    stock: &Value,
    stock_inputs: &migration::StockRoleManifest,
) -> Result<bool> {
    let identities = context.recheck_live_process_launch_identities()?;
    ensure!(
        identities.len() == INSTANCES.len(),
        "scenario requires 1FE+3BE"
    );
    let mut read_only = BTreeMap::new();
    let mut observed_mounts = BTreeMap::new();
    for (instance, identity) in INSTANCES.into_iter().zip(identities) {
        let live = identity
            .ready
            .context("NovaRocks did not publish the actual role input identity")?;
        let mounted = &stock["instances"][instance];
        let relative = Path::new("roles").join(instance);
        let stock_source = Path::new(required_text(mounted, "etc_dir")?);
        stock_inputs.verify_mount(instance, stock_source)?;
        ensure!(
            live.etc_dir == prepared.nova_role_mount.join(&relative)
                && mounted["installation_id"] == prepared.installation_ids[instance]
                && live.environment == prepared.deployment.environment
                && live.installation_node_id == prepared.installation_ids[instance]
                && mounted["etc_read_only"] == true
                && mounted["data_private"] == true,
            "{instance} does not prove the required role input and mount facts",
        );
        let nova_read_only = read_only_mount(&live.etc_dir)?;
        read_only.insert(instance, nova_read_only);
        observed_mounts.insert(
            instance,
            json!({
                "nova_role_path": live.etc_dir,
                "nova_read_only": nova_read_only,
                "stock_bind_source": stock_source,
                "stock_read_only": mounted["etc_read_only"],
            }),
        );
        if instance == "coordinator" {
            ensure!(live.local_sql_port == Some(prepared.deployment.runtime.fe_trino_port));
        } else {
            ensure!(
                live.local_sql_port.is_none(),
                "stock worker counterpart published a NovaRocks SQL listener"
            );
        }
    }
    save(&prepared.root, "nova-mounts.json", &read_only)?;
    save(&prepared.root, "engine-mounts.json", &observed_mounts)?;
    Ok(read_only
        .values()
        .all(|mounted_read_only| *mounted_read_only))
}

fn read_only_mount(path: &Path) -> Result<bool> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path is a live C string and statvfs initializes info on success.
    if unsafe { libc::statvfs(path.as_ptr(), info.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error()).context("observe role mount policy");
    }
    // SAFETY: statvfs succeeded above.
    let info = unsafe { info.assume_init() };
    Ok(info.f_flag & libc::ST_RDONLY != 0)
}

fn observed_versions(context: &mut ScenarioContext) -> Result<BTreeMap<&'static str, String>> {
    let captures = context.handle().build_information_evidence()?;
    let captures = captures
        .as_array()
        .context("role build-information evidence was not an array")?;
    INSTANCES
        .into_iter()
        .enumerate()
        .map(|(index, instance)| {
            let launch = if index == 0 {
                "fe.build-info.json".to_owned()
            } else {
                format!("be-{}.build-info.json", index - 1)
            };
            let capture = captures
                .iter()
                .find(|capture| capture["launch_capture"] == launch)
                .with_context(|| format!("missing original {instance} build information"))?;
            let build = &capture["build_info"];
            let version = required_text(build, "node_version")?;
            ensure!(
                !version.is_empty(),
                "{instance} reported an empty node version"
            );
            Ok((instance, version.to_owned()))
        })
        .collect()
}

fn primary_ports(runtime: &CrossProcessRuntime) -> impl Iterator<Item = u16> + '_ {
    std::iter::once(runtime.fe_http_port).chain(runtime.be.iter().map(|be| be.http))
}

fn verify_info(
    prepared: &Prepared,
    versions: &BTreeMap<&str, String>,
    instance: &str,
    body: &str,
) -> Result<u128> {
    verify_info_fields(
        body,
        &prepared.installation_ids[instance],
        &versions[instance],
        &prepared.deployment.environment,
        instance == "coordinator",
    )
    .with_context(|| format!("verify node info for {instance}"))
}

fn verify_info_fields(
    body: &str,
    installation_id: &str,
    version: &str,
    environment: &str,
    coordinator: bool,
) -> Result<u128> {
    let info: Value = serde_json::from_str(body)?;
    ensure!(
        info.as_object().is_some_and(|fields| fields.len() == 7)
            && info["nodeVersion"]
                .as_object()
                .is_some_and(|version| version.len() == 1)
            && info["nodeVersion"]["version"] == version
            && info["environment"] == environment
            && info["nodeId"] == installation_id
            && info["coordinator"] == coordinator
            && info["starting"] == false
            && info["state"] == "ACTIVE",
        "node did not return the seven expected role-local info fields: {info}"
    );
    required_text(&info, "uptime")?
        .strip_suffix("ms")
        .context("node uptime does not use Airlift Duration milliseconds")?
        .parse()
        .context("node uptime is not a nonnegative duration")
}

fn split_http(response: &str, expected: u16) -> Result<(&str, &str)> {
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .context("HTTP response separator")?;
    ensure!(
        headers
            .lines()
            .next()
            .and_then(|line| line.split_ascii_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            == Some(expected),
        "unexpected HTTP status; expected {expected}, observed {:?}",
        headers.lines().next()
    );
    Ok((headers, body))
}

fn verify_primary_from_container(
    prepared: &Prepared,
    stock: &Value,
    versions: &BTreeMap<&str, String>,
) -> Result<()> {
    let id = required_text(&stock["instances"]["coordinator"], "container_id")?;
    for (instance, port) in INSTANCES
        .into_iter()
        .zip(primary_ports(&prepared.deployment.runtime))
    {
        let base = format!("http://{}:{port}", prepared.deployment.advertise_host);
        for (case, method, path, user, expected) in [
            ("metrics-anonymous", "HEAD", "/metrics", false, 401),
            ("metrics-user", "HEAD", "/metrics", true, 200),
            ("info-anonymous", "GET", "/v1/info", false, 200),
            ("info-head-anonymous", "HEAD", "/v1/info", false, 200),
            (
                "statement",
                "HEAD",
                "/v1/statement",
                false,
                if instance == "coordinator" { 403 } else { 404 },
            ),
        ] {
            let url = format!("{base}{path}");
            let mut arguments = vec!["--container", id, "--", "--max-time", "3"];
            if method == "HEAD" && path == "/v1/info" {
                // Read bytes to actual EOF rather than suppressing any HEAD
                // body with curl's --head response mode.
                arguments.extend([
                    "--request",
                    "HEAD",
                    "--ignore-content-length",
                    "--header",
                    "Connection: close",
                ]);
            } else if method == "HEAD" {
                arguments.push("--head");
            }
            if user {
                arguments.extend(["--header", "X-Trino-User: observer"]);
            }
            arguments.push(&url);
            let response = invoke(
                prepared,
                "trino_run.py",
                "protocol",
                &format!("nova-{instance}-{case}"),
                &arguments,
                false,
            )?;
            let (headers, body) =
                split_http(&response, expected).with_context(|| format!("{instance} {case}"))?;
            if path == "/v1/info" {
                ensure!(
                    headers
                        .lines()
                        .any(|line| line.eq_ignore_ascii_case("content-type: application/json")),
                    "{instance} {case} did not return JSON content metadata"
                );
                if method == "HEAD" {
                    ensure!(body.is_empty(), "{instance} sent a HEAD response body");
                } else {
                    verify_info(prepared, versions, instance, body)?;
                }
            }
        }
    }
    Ok(())
}

fn invoke(
    prepared: &Prepared,
    script: &str,
    operation: &str,
    label: &str,
    args: &[&str],
    cleanup: bool,
) -> Result<String> {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let directory = prepared.root.join(label);
    fs::create_dir(&directory)?;
    let program = repository.join("docker/iceberg-rest").join(script);
    save(
        &directory,
        "command.json",
        &json!({
            "program": program, "operation": operation, "args": args, "publication": prepared.env_file,
            "run": prepared.budget.identity().run_id,
        }),
    )?;
    let mut command = ManagedCommand::new("python3");
    command
        .arg(program)
        .arg(operation)
        .arg("--env-file")
        .arg(&prepared.env_file)
        .args(args)
        .env("NOVAROCKS_WORKSPACE_ROOT", &repository)
        .env("NOVA_FIXTURE_RUN_CONTEXT", prepared.budget.to_json()?)
        .env("NOVA_FIXTURE_RUN_STORAGE", &prepared.storage);
    let deadline = prepared.budget.deadline();
    if !cleanup {
        command.terminate_at(prepared.budget.work_deadline(), deadline);
    }
    command.observe_group_exit_until(deadline);
    let new_log = |name| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(directory.join(name))
    };
    let captured = capture_command_until(
        command,
        new_log("stdout.log")?,
        new_log("stderr.log")?,
        deadline,
    )?;
    save(
        &directory,
        "exit.json",
        &json!({
            "exit": captured.output.status.code(), "timed_out": captured.timed_out,
            "group_exit_observed": captured.group_exit_observed(), "failures": captured.failures,
        }),
    )?;
    ensure!(
        captured.group_exit_observed()
            && !captured.timed_out
            && captured.failures.is_empty()
            && captured.output.status.success(),
        "fixture command {label} failed; see {}",
        directory.display()
    );
    Ok(String::from_utf8(captured.output.stdout)?)
}

fn required_text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value[field]
        .as_str()
        .filter(|value| !value.is_empty())
        .with_context(|| format!("missing fixture field {field}"))
}

fn port(value: &Value, field: &str) -> Result<u16> {
    value[field]
        .as_u64()
        .and_then(|port| u16::try_from(port).ok())
        .filter(|value| *value > 0)
        .with_context(|| format!("invalid fixture port {field}"))
}

fn path_text(path: &Path) -> Result<&str> {
    path.to_str().context("fixture path is not UTF-8")
}

fn verify_files(root: &Path, expected: &BTreeMap<String, String>) -> Result<()> {
    let roles = root.join("roles");
    ensure!(
        roles.canonicalize()? == roles,
        "role directory tree must be canonical"
    );
    let mut pending = vec![roles];
    let mut count = 0;
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let path = entry.path();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(path);
            } else {
                let name = path_text(path.strip_prefix(root)?)?;
                ensure!(kind.is_file(), "invalid frozen role file {name}");
                let digest = format!("{:x}", Sha256::digest(fs::read(&path)?));
                ensure!(
                    expected.get(name) == Some(&digest),
                    "unexpected or changed frozen role file: {name}"
                );
                count += 1;
            }
        }
    }
    ensure!(count == expected.len(), "frozen role files are missing");
    Ok(())
}

fn json_rows(rows: &[Vec<TrinoValue>]) -> Result<Vec<Vec<Value>>> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|value| {
                    Ok(match value {
                        TrinoValue::Null => Value::Null,
                        TrinoValue::Boolean(value) => json!(value),
                        TrinoValue::Integer(value) => json!(value),
                        TrinoValue::Text(value) => json!(value),
                        _ => anyhow::bail!(
                            "unexpected value type in the role-directory witness: {value:?}"
                        ),
                    })
                })
                .collect()
        })
        .collect()
}

fn save(root: &Path, name: &str, value: &impl serde::Serialize) -> Result<()> {
    fs::write(root.join(name), serde_json::to_vec_pretty(value)?)?;
    Ok(())
}
