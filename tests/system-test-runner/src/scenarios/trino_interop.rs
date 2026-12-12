// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file for additional
// information. Licensed under the Apache License, Version 2.0.

//! Declared Trino reference oracle and official clients: explicit, fixture-heavy G1 assets.
//! Same-signature values have no divergence allowance. The independent producer
//! is Spark SQL plus Iceberg Java records inside the same original Spark JVM.
use crate::scenario::{
    PUBLISHED_ROLE_DIRECTORIES, SUPPLIED_REST_PUBLICATION, Scenario, ScenarioContext,
    ScenarioDeclaration, ScenarioEnv, ScenarioEnvRequirement, ScenarioFeatures, ScenarioFixture,
    ScenarioHeavyReason, ScenarioHost, ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, PublishedRoleCatalogs, RoleCatalogFixture,
};
use novarocks_cluster_harness::reference_inputs::{ReferenceInput, ResolvedReference};
use novarocks_cluster_harness::resource_registration::{Registration, register};
use novarocks_cluster_harness::{CrossProcessChildEnvironment, RoleFile, RoleTarget};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::collections::BTreeMap;

use super::declarations::DOCKER_ENVIRONMENT;
use novarocks_cluster_types::ClusterRole;
use novarocks_test_support::ManagedCommand;
use serde_json::{Value, json};
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[cfg(unix)]
mod cancellation;
#[cfg(target_os = "linux")]
mod mysql;

const S3_CREDENTIAL_ENV: [ScenarioEnv; 2] = [
    ScenarioEnv::new(
        "AWS_S3_ACCESS_KEY_ID",
        "value",
        ScenarioEnvRequirement::Conditional,
        "static S3 access key for the published warehouse",
    ),
    ScenarioEnv::new(
        "AWS_S3_SECRET_ACCESS_KEY",
        "value",
        ScenarioEnvRequirement::Conditional,
        "static S3 secret key for the published warehouse",
    ),
];
const PYTHON_ENVIRONMENT: &[ScenarioEnv] = &[
    ScenarioEnv::optional_value("NOVA_FIXTURE_STORE", "fixture store override"),
    ScenarioEnv::optional_value("XDG_CACHE_HOME", "fixture cache directory override"),
];
const CATALOG: &str = "ice_rest";

#[derive(Clone, Copy)]
enum Mode {
    Encoding,
    Cli,
    Jdbc,
    Python,
    View,
    Mysql,
}
impl Mode {
    const fn selector(self) -> &'static str {
        match self {
            Self::Encoding => "encoding-conformance",
            Self::Cli => "official-cli",
            Self::Jdbc => "jdbc-probe",
            Self::Python => "python-dbapi",
            Self::View => "iceberg-view-roundtrip",
            Self::Mysql => "mysql-client-refusal",
        }
    }
    const fn name(self) -> &'static str {
        match self {
            Self::Encoding => "trino-interop/encoding-conformance",
            Self::Cli => "trino-interop/official-cli",
            Self::Jdbc => "trino-interop/jdbc-probe",
            Self::Python => "trino-interop/python-dbapi",
            Self::View => "trino-interop/iceberg-view-roundtrip",
            Self::Mysql => "trino-interop/mysql-client-refusal",
        }
    }

    const fn uses_rest(self) -> bool {
        !matches!(self, Self::Python | Self::Mysql)
    }
}

struct Prepared {
    deadline: Instant,
    catalog: Option<PreparedCatalog>,
    probe: Option<ProbeOwner>,
}
struct PreparedCatalog {
    publication: PathBuf,
}
struct ProbeOwner {
    reference: ResolvedReference,
    registration: Registration,
    root: PathBuf,
    nova: String,
    coordinator_metrics: String,
    user: String,
}
struct TrinoInterop {
    mode: Mode,
    prepared: Mutex<Option<Prepared>>,
}
impl TrinoInterop {
    fn new(mode: Mode) -> Self {
        Self {
            mode,
            prepared: Mutex::new(None),
        }
    }
}
pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    [
        Mode::Encoding,
        Mode::Cli,
        Mode::Jdbc,
        Mode::Python,
        Mode::View,
        Mode::Mysql,
    ]
    .into_iter()
    .map(|mode| Box::new(TrinoInterop::new(mode)) as Box<dyn Scenario>)
    .collect()
}

struct PublishedInteropCatalog {
    catalog: RoleCatalogFixture,
    scopes: BTreeMap<String, Vec<String>>,
    child_environment: CrossProcessChildEnvironment,
}

fn published_interop_catalog(publication: &Path) -> Result<PublishedInteropCatalog> {
    let sql_config = fs::read_to_string(publication.with_file_name("sql-test.toml"))?
        .parse::<toml::Table>()
        .map_err(|_| anyhow::anyhow!("invalid published interop SQL fixture configuration"))?;
    let inputs = sql_config
        .get("env")
        .and_then(toml::Value::as_table)
        .context("published interop SQL fixture configuration has no environment inputs")?;
    let input = |key: &str| {
        inputs
            .get(key)
            .and_then(toml::Value::as_str)
            .filter(|value| !value.is_empty())
            .with_context(|| format!("documented interop SQL fixture omitted {key}"))
    };
    let mut child_environment = CrossProcessChildEnvironment::default();
    let mut s3_properties = BTreeMap::new();
    let mut extension = BTreeMap::new();
    let mut scopes = BTreeMap::new();
    if input("fixture_object_store_kind")? == "aliyun-oss" {
        let [coordinator, worker0, worker1, worker2] = PUBLISHED_ROLE_DIRECTORIES
            .iter()
            .map(|input| input.read().map(PathBuf::from))
            .collect::<Result<Vec<_>>>()?
            .try_into()
            .map_err(|_| anyhow::anyhow!("interop requires four documented role directories"))?;
        let role_name = input("oss_role_name")?;
        let native_endpoint = input("oss_native_endpoint")?;
        let published = PublishedRoleCatalogs::from_directories(
            &coordinator,
            [&worker0, &worker1, &worker2],
            role_name,
            native_endpoint,
        )?;
        extension.insert("s3.storage-protocol".into(), "oss".into());
        extension.insert("s3.credential-source".into(), "aliyun-ecs-ram-role".into());
        extension.insert("s3.role-name".into(), role_name.into());
        for (role, purpose, environment) in [
            (
                ClusterRole::Coordinator,
                "metadata",
                &mut child_environment.fe,
            ),
            (ClusterRole::Worker, "data", &mut child_environment.be),
        ] {
            let (role_name, prefixes) = published.node_local_scope(role)?;
            environment.insert("NOVA_OSS_ROLE_NAME".into(), role_name.into());
            let filename = format!("ecs-{purpose}.json");
            extension.insert(
                format!("s3.{purpose}.scope-prefixes-file"),
                filename.clone(),
            );
            scopes.insert(filename, prefixes);
        }
    } else {
        for (property, input) in ["s3.aws-access-key", "s3.aws-secret-key"]
            .into_iter()
            .zip(S3_CREDENTIAL_ENV)
        {
            let variable = input.input.name;
            let value = input
                .read()?
                .into_string()
                .map_err(|_| anyhow::anyhow!("published fixture {variable} must be UTF-8"))?;
            child_environment.fe.insert(variable.into(), value.clone());
            child_environment.be.insert(variable.into(), value);
            s3_properties.insert(property.into(), format!("${{ENV:{variable}}}"));
        }
    }
    let mut properties = BTreeMap::from([
        ("connector.name".into(), "iceberg".into()),
        ("iceberg.catalog.type".into(), "rest".into()),
        ("fs.s3.enabled".into(), "true".into()),
    ]);
    properties.extend(s3_properties);
    for (property, key) in [
        ("iceberg.rest-catalog.uri", "iceberg_rest_uri"),
        ("iceberg.rest-catalog.warehouse", "iceberg_rest_warehouse"),
        ("s3.endpoint", "oss_endpoint"),
        ("s3.region", "oss_region"),
        ("s3.path-style-access", "oss_path_style"),
    ] {
        let value = inputs
            .get(key)
            .and_then(toml::Value::as_str)
            .filter(|value| !value.is_empty())
            .with_context(|| format!("published interop SQL fixture omitted {key}"))?;
        let value =
            if property == "s3.endpoint" && input("fixture_object_store_kind")? == "aliyun-oss" {
                input("oss_native_endpoint")?
            } else {
                value
            };
        properties.insert(property.into(), value.into());
    }
    Ok(PublishedInteropCatalog {
        catalog: RoleCatalogFixture {
            name: CATALOG.to_owned(),
            properties,
            extension: (!extension.is_empty()).then_some(extension),
            trino_compatible: true,
        },
        scopes,
        child_environment,
    })
}

fn fixture_launch_config(publication: &Path, root: &Path) -> Result<ScenarioLaunchConfig> {
    let PublishedInteropCatalog {
        catalog,
        scopes,
        child_environment,
    } = published_interop_catalog(publication)?;
    let mut launch = ScenarioLaunchConfig {
        child_environment,
        ..Default::default()
    };
    let catalogs = [catalog];
    let fe = PreparedRoleCatalogDirectory::prepare_with_scope_files(
        &root.join("role-catalog-fe"),
        &catalogs,
        &scopes,
    )?;
    let be = PreparedRoleCatalogDirectory::prepare_with_scope_files(
        &root.join("role-catalog-be"),
        &catalogs,
        &scopes,
    )?;
    fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
    be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::AllBe);
    Ok(launch)
}

impl Scenario for TrinoInterop {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("trino.interop")
    }

    fn name(&self) -> &'static str {
        self.mode.name()
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        ensure!(cfg!(unix), "Trino probe process ownership requires Unix");
        if self.mode.uses_rest() {
            let publication = crate::scenario::shared_fixture_environment()?;
            published_interop_catalog(&publication)?;
        }
        Ok(())
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let detail = match self.mode {
            Mode::Encoding => {
                "Requires the declared Trino reference image on the original Spark/Iceberg REST fixture network and host HTTP access to 1FE+3BE."
            }
            Mode::Cli => {
                "Requires the declared Trino reference image, Linux Docker host networking, original Spark/Iceberg REST fixture and 1FE+3BE."
            }
            Mode::Jdbc => {
                "Requires the declared Trino reference image, its read-only JDBC driver, Linux Docker host networking, the original Spark/Iceberg REST fixture and 1FE+3BE."
            }
            Mode::Python => {
                "Requires the declared Trino DB-API interpreter on Linux amd64 and 1FE+3BE."
            }
            Mode::View => {
                "Requires the declared Trino reference image, an ordinary Iceberg REST catalog with views, and 1FE+3BE."
            }
            Mode::Mysql => {
                "Requires the declared MySQL client image, Linux Docker host networking, Linux listener observation, and 1FE+3BE."
            }
        };
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_observation(ScenarioObservation::DuringExecution(
                "released client and independent scenario results",
            ))
            .with_heavy(ScenarioHeavyReason {
                reason: "external-programs",
                detail,
            });

        if self.mode.uses_rest() {
            declaration = declaration
                .with_fixture(ScenarioFixture::PublishedRest)
                .with_references(&[ReferenceInput::TrinoImage])
                .with_environment(&[SUPPLIED_REST_PUBLICATION])
                .with_environment(PUBLISHED_ROLE_DIRECTORIES)
                .with_environment(&S3_CREDENTIAL_ENV)
                .with_environment(DOCKER_ENVIRONMENT);
            declaration.owned_inputs.extend(
                [
                    "docker/iceberg-rest/trino_client_protocol_probe.py",
                    "docker/iceberg-rest/trino_run.py",
                    "docker/iceberg-rest/trino_fixture.py",
                ]
                .map(|path| OwnedInput {
                    path: path.into(),
                    kind: InputKind::Container,
                }),
            );
        }

        let source = match self.mode {
            Mode::Encoding => {
                "tests/system-test-runner/src/scenarios/trino_interop/supplemental.scala"
            }
            Mode::Cli => {
                declaration = declaration.with_host(ScenarioHost::LINUX);
                "docker/iceberg-rest/trino_cli_terminal.py"
            }
            Mode::Jdbc => {
                declaration = declaration
                    .with_host(ScenarioHost::LINUX)
                    .with_references(&[ReferenceInput::TrinoJdbcDriver]);
                "tests/system-test-runner/src/scenarios/trino_interop/JdbcProbe.java"
            }
            Mode::Python => {
                declaration = declaration
                    .with_host(ScenarioHost {
                        os: "linux",
                        architecture: Some("x86_64"),
                    })
                    .with_references(&[ReferenceInput::TrinoPythonClient])
                    .with_environment(PYTHON_ENVIRONMENT);
                "tests/system-test-runner/src/scenarios/trino_interop/python_dbapi.py"
            }
            Mode::View => "docker/iceberg-rest/trino_view_roundtrip.py",
            Mode::Mysql => {
                declaration = declaration
                    .with_host(ScenarioHost::LINUX)
                    .with_fixture(ScenarioFixture::Docker)
                    .with_references(&[ReferenceInput::MysqlClientImage])
                    .with_environment(DOCKER_ENVIRONMENT);
                declaration.owned_inputs.push(OwnedInput {
                    path: "docker/iceberg-rest/trino_fixture.py".into(),
                    kind: InputKind::Container,
                });
                "tests/system-test-runner/src/scenarios/trino_interop/mysql_client_refusal.py"
            }
        };
        declaration.owned_inputs.push(OwnedInput {
            path: source.into(),
            kind: InputKind::Member,
        });
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        crate::scenario::check_scenario_deadline(deadline)?;
        let (catalog, mut launch) = if self.mode.uses_rest() {
            let publication = crate::scenario::shared_fixture_environment()?;
            let launch = fixture_launch_config(&publication, root)?;
            (Some(PreparedCatalog { publication }), launch)
        } else {
            (None, ScenarioLaunchConfig::default())
        };
        if matches!(self.mode, Mode::Cli) {
            launch
                .config_overlay
                .set(RoleTarget::Fe, RoleFile::Config, "max-recursion-depth", "3");
        }
        if matches!(self.mode, Mode::Jdbc) {
            launch.config_overlay.set(
                RoleTarget::Fe,
                RoleFile::Sidecar,
                "novarocks.runtime.coordinator-workload.concurrency-limit",
                "1",
            );
        }
        *self
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("Trino interop preparation lock poisoned"))? =
            Some(Prepared {
                deadline,
                catalog,
                probe: None,
            });
        Ok(launch)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        super::connector::require_three_backends(context)?;
        let epoch = Instant::now();
        super::result_delivery_support::await_idle(context, "trino", "interop-before", epoch)?;
        let root = context.scenario_root().join("released-client-probe");
        let nova = format!("http://127.0.0.1:{}", context.trino_port());
        let coordinator_metrics = format!(
            "http://127.0.0.1:{}/metrics?type=json",
            context.fe_http_port()
        );
        let mut slot = self
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("Trino interop owner lock poisoned"))?;
        let prepared = slot.as_mut().context("Trino interop was not prepared")?;
        crate::scenario::check_scenario_deadline(prepared.deadline)?;
        let registration = register(
            context.scenario_root(),
            "trino-interop",
            self.mode.selector(),
            "Original client process and exact scenario-owned external resources in released-client-probe",
        )?;
        prepared.probe = Some(ProbeOwner {
            reference: context.reference().clone(),
            registration,
            root: root.clone(),
            nova,
            coordinator_metrics,
            user: context.sql_user().to_owned(),
        });
        let owner = prepared.probe.as_ref().expect("original external owner");
        let outcome = run_client(self.mode, prepared, owner, context);
        let convergence =
            super::result_delivery_support::await_idle(context, "trino", "interop-after", epoch);
        let outcome = outcome?;
        let code = outcome.output.status.code();
        let clean = read_cleanup(&root).is_ok();
        let primary =
            if code == Some(75) && !outcome.timed_out && outcome.failures.is_empty() && clean {
                Err(anyhow::anyhow!(
                    "{} missing a declared fixture prerequisite; retained raw result at {}",
                    self.mode.name(),
                    root.display()
                ))
            } else {
                (|| -> Result<()> {
                    ensure!(
                        outcome.group_exit_observed(),
                        "official-client local payload group has not actually exited"
                    );
                    ensure!(
                        !outcome.timed_out && outcome.failures.is_empty(),
                        "released-client process lifecycle failed: {:?}",
                        outcome.failures
                    );
                    ensure!(
                        outcome.output.status.success(),
                        "released-client probe exited {code:?}; retained raw responses at {}",
                        root.display()
                    );
                    let result: Value =
                        serde_json::from_slice(&fs::read(root.join("result.json"))?)?;
                    ensure!(
                        result["status"] == "PASS",
                        "released-client probe did not record PASS: {result}"
                    );
                    if matches!(self.mode, Mode::Cli) {
                        let report: Value =
                            serde_json::from_slice(&fs::read(root.join("official-cli.json"))?)?;
                        let terminal: Value = serde_json::from_slice(&fs::read(
                            root.join("cli-execution-terminal.json"),
                        )?)?;
                        let id = report["execution"]["query_id"]
                            .as_str()
                            .context("official CLI execution statistics omitted the query id")?;
                        ensure!(
                            terminal["id"].as_str() == Some(id),
                            "the retained terminal page belongs to another query"
                        );
                        context.action(format!(
                            "retained official CLI scan summary and terminal page for query {id}"
                        ));
                    }
                    if matches!(self.mode, Mode::Encoding) {
                        let negotiation: Value = serde_json::from_slice(
                            &fs::read(root.join("variant-sql-negotiation.json"))
                                .context("read SQL Variant negotiation receipt")?,
                        )?;
                        ensure!(
                            negotiation["status"] == "PASS"
                                && negotiation["comparisons"]
                                    .as_object()
                                    .is_some_and(|modes| modes.len() == 4),
                            "incomplete SQL Variant negotiation: {negotiation}",
                        );
                        for (subcase, rows) in [("unshredded", 24), ("shredded", 3)] {
                            let path = root.join(format!("java-variant-{subcase}/result.json"));
                            let receipt: Value =
                                serde_json::from_slice(&fs::read(&path).with_context(|| {
                                    format!(
                                        "missing Java Variant subcase receipt at {}",
                                        path.display()
                                    )
                                })?)?;
                            ensure!(
                                receipt["status"] == "PASS"
                                    && receipt["rows"].as_u64() == Some(rows)
                                    && receipt["binary_pages"]
                                        .as_u64()
                                        .is_some_and(|pages| pages > 1),
                                "incomplete Java Variant subcase {subcase}: {receipt}",
                            );
                        }
                    }
                    Ok(())
                })()
            };
        drop(slot);
        primary?;
        convergence?;
        context.action(format!(
            "{} passed the declared client assertions and independent convergence observation",
            self.mode.name()
        ));
        outcome.release_diagnostics()?;
        Ok(())
    }
    fn teardown_with_cluster_exit(&self, cluster_exited: bool) -> Result<()> {
        let mut slot = self
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("Trino interop teardown lock poisoned"))?;
        let Some(prepared) = slot.as_mut() else {
            return Ok(());
        };
        let Some(mut owner) = prepared.probe.take() else {
            return Ok(());
        };
        let cleanup = if read_cleanup(&owner.root).is_ok() {
            Ok(())
        } else if self.mode.uses_rest() && !cluster_exited {
            Err(anyhow::anyhow!(
                "catalog cleanup awaits actual exit of the original cluster"
            ))
        } else if owner.root.join("resource-intents.json").is_file()
            || matches!(self.mode, Mode::Mysql)
        {
            // The original probe owner settles its recorded resources. A retry
            // keeps the earlier cleanup and result files as prior materials.
            let captured = invoke(
                self.mode,
                "cleanup",
                prepared,
                &owner,
                owner.root.parent().context("probe retained parent")?,
                Instant::now() + Duration::from_secs(30),
                None,
            );
            captured.and_then(|captured| {
                ensure!(
                    captured.output.status.success()
                        && !captured.timed_out
                        && captured.failures.is_empty()
                        && captured.group_exit_observed(),
                    "original interop cleanup process failed"
                );
                read_cleanup(&owner.root)?;
                captured.release_diagnostics()
            })
        } else {
            Err(anyhow::anyhow!(
                "missing original external resource ledger/cleanup receipt; external cleanup remains unknown"
            ))
        };
        let record = owner.registration.settle(&cleanup);
        cleanup?;
        record
    }
}

fn repository() -> Result<PathBuf> {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .context("resolve original workspace")
}
fn read_cleanup(root: &Path) -> Result<()> {
    let cleanup: Value = serde_json::from_slice(&fs::read(root.join("cleanup.json"))?)?;
    ensure!(
        cleanup["complete"] == true && cleanup["errors"].as_array().is_some_and(Vec::is_empty),
        "external cleanup did not complete: {cleanup}"
    );
    Ok(())
}

#[cfg(unix)]
fn run_client(
    mode: Mode,
    prepared: &Prepared,
    owner: &ProbeOwner,
    context: &mut ScenarioContext,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    let artifacts = context.scenario_root().to_owned();
    let deadline = context.deadline().min(prepared.deadline);
    let run = |handoff: Option<&Path>| {
        invoke(
            mode,
            mode.selector(),
            prepared,
            owner,
            &artifacts,
            deadline,
            handoff,
        )
    };
    match mode {
        Mode::Cli | Mode::Python => {
            let path = artifacts.join("original-client-cancellation");
            cancellation::run(
                context,
                &path,
                deadline,
                matches!(mode, Mode::Python),
                || run(Some(&path)),
            )
        }
        #[cfg(target_os = "linux")]
        Mode::Mysql => mysql::run(context, deadline, || run(None)),
        #[cfg(not(target_os = "linux"))]
        Mode::Mysql => Err(anyhow::anyhow!(
            "MySQL listener observation requires native Linux"
        )),
        _ => run(None),
    }
}

#[cfg(not(unix))]
fn run_client(
    _: Mode,
    _: &Prepared,
    _: &ProbeOwner,
    _: &mut ScenarioContext,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    Err(anyhow::anyhow!(
        "official client scenarios require native process observation"
    ))
}

#[cfg(unix)]
fn bind_probe_lifecycle(
    command: &mut ManagedCommand,
    mode: &str,
    work_deadline: Instant,
    complete_deadline: Instant,
) -> Instant {
    if mode != "cleanup" {
        command.terminate_at(work_deadline, complete_deadline);
    }
    command.observe_group_exit_until(complete_deadline);
    complete_deadline
}

#[cfg(unix)]
fn invoke(
    scenario: Mode,
    mode: &str,
    prepared: &Prepared,
    owner: &ProbeOwner,
    artifacts: &Path,
    deadline: Instant,
    handoff: Option<&Path>,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    use std::os::unix::fs::OpenOptionsExt;
    let directory = artifacts.join(if mode == "cleanup" {
        "interop-cleanup-command"
    } else {
        "interop-probe-command"
    });
    fs::create_dir(&directory)?;
    let repository = repository()?;
    let probe_dir = repository.join("docker/iceberg-rest");
    let generic = repository.join("tests/system-test-runner/src/scenarios/trino_interop");
    let interpreter = match scenario {
        Mode::Python => owner
            .reference
            .trino_python_client
            .as_ref()
            .context("run entry omitted the declared Python interpreter")?
            .path
            .clone(),
        _ => PathBuf::from("python3"),
    };
    let (program, mut arguments) = match scenario {
        Mode::Python => {
            let environment = owner
                .reference
                .trino_python_client
                .as_ref()
                .expect("checked interpreter");
            (
                generic.join("python_dbapi.py"),
                vec![
                    "--version".into(),
                    environment.version.clone(),
                    "--platform".into(),
                    environment.platform.clone(),
                    "--abi".into(),
                    environment.abi.clone(),
                    "--interpreter".into(),
                    environment.path.display().to_string(),
                ],
            )
        }
        Mode::Mysql => {
            let image = owner
                .reference
                .mysql_client_image
                .as_ref()
                .context("run entry omitted the declared MySQL client image")?;
            (
                generic.join("mysql_client_refusal.py"),
                vec![
                    mode.to_owned(),
                    "--image".into(),
                    image
                        .image_id
                        .clone()
                        .unwrap_or_else(|| image.alias.clone()),
                    "--image-alias".into(),
                    image.alias.clone(),
                ],
            )
        }
        _ => {
            let catalog = prepared
                .catalog
                .as_ref()
                .context("catalog probe has no published role catalogs")?;
            let mut arguments = vec![
                mode.to_owned(),
                "--env-file".into(),
                catalog.publication.display().to_string(),
                "--nova-catalog".into(),
                CATALOG.into(),
                "--metrics".into(),
                owner.coordinator_metrics.clone(),
            ];
            if mode != "cleanup" {
                let image = owner
                    .reference
                    .trino_image
                    .as_ref()
                    .context("run entry omitted the declared Trino image")?;
                arguments.extend(["--trino-image".into(), image.alias.clone()]);
                if matches!(scenario, Mode::Jdbc) {
                    let driver = owner
                        .reference
                        .trino_jdbc_driver
                        .as_ref()
                        .context("run entry omitted the declared Trino JDBC driver")?;
                    arguments
                        .extend(["--trino-jdbc-jar".into(), driver.path.display().to_string()]);
                }
            }
            (probe_dir.join("trino_client_protocol_probe.py"), arguments)
        }
    };
    arguments.extend([
        "--nova".into(),
        owner.nova.clone(),
        "--user".into(),
        owner.user.clone(),
        "--output".into(),
        owner.root.display().to_string(),
    ]);
    arguments.extend([
        "--remaining".into(),
        deadline
            .saturating_duration_since(Instant::now())
            .as_secs_f64()
            .to_string(),
    ]);
    if let Some(handoff) = handoff {
        arguments.extend(["--handoff".into(), handoff.display().to_string()]);
    }
    let mut recorded_arguments = Vec::new();
    if matches!(scenario, Mode::Python) {
        recorded_arguments.push("-I".into());
    }
    recorded_arguments.push(program.display().to_string());
    recorded_arguments.extend(arguments.clone());
    fs::write(
        directory.join("command.json"),
        serde_json::to_vec_pretty(&json!({"program":interpreter, "arguments":recorded_arguments}))?,
    )?;
    let mut command = ManagedCommand::new(interpreter);
    command
        .args(recorded_arguments)
        .env("NOVAROCKS_WORKSPACE_ROOT", &repository);
    let complete_deadline = bind_probe_lifecycle(
        &mut command,
        mode,
        deadline,
        if mode == "cleanup" {
            deadline
        } else {
            deadline + Duration::from_secs(20)
        },
    );
    let output = novarocks_test_support::capture_command_until(
        command,
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join("stdout.log"))?,
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join("stderr.log"))?,
        complete_deadline,
    )?;
    fs::write(
        directory.join("exit.json"),
        serde_json::to_vec_pretty(
            &json!({"exit":output.output.status.code(), "timed_out":output.timed_out, "failures":output.failures, "group_exit_observed":output.group_exit_observed()}),
        )?,
    )?;
    Ok(output)
}
#[cfg(not(unix))]
fn invoke(
    _: Mode,
    _: &str,
    _: &Prepared,
    _: &ProbeOwner,
    _: &Path,
    _: Instant,
    _: Option<&Path>,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    Err(anyhow::anyhow!(
        "official client scenarios require Linux host-network execution"
    ))
}

#[cfg(all(test, unix))]
mod tests;
