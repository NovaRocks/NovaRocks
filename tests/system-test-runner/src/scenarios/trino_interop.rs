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
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, PublishedRoleCatalogs, RoleCatalogFixture,
};
use novarocks_cluster_harness::reference_inputs::{ReferenceInput, ResolvedReference};
use novarocks_cluster_harness::resource_registration::{Registration, register};
use novarocks_cluster_harness::{CrossProcessChildEnvironment, RoleFile, RoleTarget};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::collections::BTreeMap;

use super::declarations::DOCKER_ENVIRONMENT;
use novarocks_test_support::ManagedCommand;
use novarocks_types::ClusterRole;
use serde_json::{Value, json};
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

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
const CATALOG: &str = "ice_rest";

#[derive(Clone, Copy)]
enum Mode {
    Encoding,
    Cli,
    Jdbc,
}
impl Mode {
    const fn selector(self) -> &'static str {
        match self {
            Self::Encoding => "encoding-conformance",
            Self::Cli => "official-cli",
            Self::Jdbc => "jdbc-probe",
        }
    }
    const fn name(self) -> &'static str {
        match self {
            Self::Encoding => "trino-interop/encoding-conformance",
            Self::Cli => "trino-interop/official-cli",
            Self::Jdbc => "trino-interop/jdbc-probe",
        }
    }
}

struct Prepared {
    budget: RunBudget,
    publication: PathBuf,
    storage: String,
    probe: Option<ProbeOwner>,
}
struct ProbeOwner {
    reference: ResolvedReference,
    registration: Registration,
    root: PathBuf,
    nova: String,
    metrics: String,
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
    [Mode::Encoding, Mode::Cli, Mode::Jdbc]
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
    let mut child_environment = CrossProcessChildEnvironment::default();
    let published = PublishedRoleCatalogs::from_environment(publication)?;
    let mut s3_properties = BTreeMap::new();
    let mut extension = BTreeMap::new();
    let mut scopes = BTreeMap::new();
    if published.is_node_local() {
        extension.insert("s3.credential-source".into(), "aliyun-ecs-ram-role".into());
        extension.insert("s3.role-name".into(), "${ENV:NOVA_OSS_ROLE_NAME}".into());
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
    let sql_config = fs::read_to_string(publication.with_file_name("sql-test.toml"))?
        .parse::<toml::Table>()
        .map_err(|_| anyhow::anyhow!("invalid published interop SQL fixture configuration"))?;
    let inputs = sql_config
        .get("env")
        .and_then(toml::Value::as_table)
        .context("published interop SQL fixture configuration has no environment inputs")?;
    let mut properties = BTreeMap::from([
        ("connector.name".into(), "iceberg".into()),
        ("iceberg.catalog.type".into(), "rest".into()),
        ("fs.s3.enabled".into(), "true".into()),
    ]);
    properties.extend(s3_properties);
    for (property, input) in [
        ("iceberg.rest-catalog.uri", "iceberg_rest_uri"),
        ("iceberg.rest-catalog.warehouse", "iceberg_rest_warehouse"),
        ("s3.endpoint", "oss_endpoint"),
        ("s3.region", "oss_region"),
        ("s3.path-style-access", "oss_path_style"),
    ] {
        let value = inputs
            .get(input)
            .and_then(toml::Value::as_str)
            .filter(|value| !value.is_empty())
            .with_context(|| format!("published interop SQL fixture omitted {input}"))?;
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
    fn check_static_run_inputs(&self, _: usize, budget: &RunBudget) -> Result<()> {
        ensure!(cfg!(unix), "Trino probe process ownership requires Unix");
        let (publication, _) = crate::scenario::supplied_rest_publication(budget)?;
        published_interop_catalog(&publication)?;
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
        };
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PublishedRest)
            .with_references(&[ReferenceInput::TrinoImage])
            .with_environment(&[SUPPLIED_REST_PUBLICATION])
            .with_environment(PUBLISHED_ROLE_DIRECTORIES)
            .with_environment(&S3_CREDENTIAL_ENV)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::DuringExecution(
                "released Trino client and independent fixture results",
            ))
            .with_heavy(ScenarioHeavyReason {
                reason: "external-programs",
                detail,
            });
        declaration.owned_inputs.extend(
            [
                "docker/iceberg-rest/trino_client_protocol_probe.py",
                "docker/iceberg-rest/trino_run.py",
            ]
            .map(|path| OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            }),
        );
        let (declaration, source) = match self.mode {
            Mode::Encoding => (
                declaration,
                "tests/system-test-runner/src/scenarios/trino_interop/supplemental.scala",
            ),
            Mode::Cli => return declaration.with_host(ScenarioHost::LINUX),
            Mode::Jdbc => (
                declaration
                    .with_host(ScenarioHost::LINUX)
                    .with_references(&[ReferenceInput::TrinoJdbcDriver]),
                "tests/system-test-runner/src/scenarios/trino_interop/JdbcProbe.java",
            ),
        };
        let mut declaration = declaration;
        declaration.owned_inputs.push(OwnedInput {
            path: source.into(),
            kind: InputKind::Member,
        });
        declaration
    }
    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        budget.check_work()?;
        let (publication, storage) = crate::scenario::supplied_rest_publication(budget)?;
        let storage = storage.to_json()?;
        let mut launch = fixture_launch_config(&publication, root)?;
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
                budget: budget.clone(),
                publication,
                storage,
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
        let metrics = format!(
            "http://127.0.0.1:{}/metrics?type=json",
            context.fe_http_port()
        );
        let mut slot = self
            .prepared
            .lock()
            .map_err(|_| anyhow::anyhow!("Trino interop owner lock poisoned"))?;
        let prepared = slot
            .as_mut()
            .context("Trino interop was not prepared with original fixture budget")?;
        prepared.budget.check_work()?;
        let registration = register(
            context.scenario_root(),
            "trino-interop",
            self.mode.selector(),
            "Released Trino image children and independent Spark REST tables; exact identities are in released-client-probe/resource-intents.json",
        )?;
        prepared.probe = Some(ProbeOwner {
            reference: context.reference().clone(),
            registration,
            root: root.clone(),
            nova,
            metrics,
        });
        let owner = prepared.probe.as_ref().expect("original external owner");
        let outcome = invoke(
            self.mode.selector(),
            prepared,
            owner,
            context.scenario_root(),
            context.deadline(),
        )?;
        let code = outcome.output.status.code();
        let clean = read_cleanup(&root).is_ok();
        let primary =
            if code == Some(75) && !outcome.timed_out && outcome.failures.is_empty() && clean {
                Err(novarocks_cluster_harness::fixture_run::rejected(
                    anyhow::anyhow!(
                        "{} missing a declared fixture prerequisite; retained raw result at {}",
                        self.mode.name(),
                        root.display()
                    ),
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
        let convergence =
            super::result_delivery_support::await_idle(context, "trino", "interop-after", epoch);
        primary?;
        convergence?;
        context.action(format!("{} completed with the declared Trino reference client/oracle; Variant applicability is retained in probe reports", self.mode.name()));
        outcome.release_diagnostics()?;
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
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
        } else if owner.root.join("resource-intents.json").is_file() {
            // The original deadline is reused, including its cleanup grace. A retry
            // preserves the earlier cleanup/result files as prior-* materials.
            let captured = invoke(
                "cleanup",
                prepared,
                &owner,
                owner.root.parent().context("probe retained parent")?,
                prepared.budget.deadline(),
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
    mode: &str,
    prepared: &Prepared,
    owner: &ProbeOwner,
    artifacts: &Path,
    deadline: Instant,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    use std::os::unix::fs::OpenOptionsExt;
    let directory = artifacts.join(if mode == "cleanup" {
        "interop-cleanup-command"
    } else {
        "interop-probe-command"
    });
    fs::create_dir(&directory)?;
    let repository = repository()?;
    let program = repository.join("docker/iceberg-rest/trino_client_protocol_probe.py");
    let mut arguments = vec![
        mode.to_owned(),
        "--env-file".into(),
        prepared.publication.display().to_string(),
        "--nova".into(),
        owner.nova.clone(),
        "--nova-catalog".into(),
        CATALOG.into(),
        "--metrics".into(),
        owner.metrics.clone(),
        "--output".into(),
        owner.root.display().to_string(),
    ];
    if mode != "cleanup" {
        let image = owner
            .reference
            .trino_image
            .as_ref()
            .context("run entry omitted the declared Trino image")?;
        arguments.extend(["--trino-image".into(), image.image_id.clone()]);
        if mode == "jdbc-probe" {
            let driver = owner
                .reference
                .trino_jdbc_driver
                .as_ref()
                .context("run entry omitted the declared Trino JDBC driver")?;
            arguments.extend(["--trino-jdbc-jar".into(), driver.path.display().to_string()]);
        }
    }
    let mut recorded_arguments = vec![program.display().to_string()];
    recorded_arguments.extend(arguments.clone());
    fs::write(
        directory.join("command.json"),
        serde_json::to_vec_pretty(
            &json!({"program":"python3", "arguments":recorded_arguments, "original_run":prepared.budget.context()}),
        )?,
    )?;
    let mut command = ManagedCommand::new("python3");
    command
        .arg(program)
        .args(arguments)
        .env("NOVA_ENV_REST_ENV_FILE", &prepared.publication)
        .env("NOVAROCKS_WORKSPACE_ROOT", &repository)
        .env("NOVA_FIXTURE_RUN_CONTEXT", prepared.budget.to_json()?)
        .env("NOVA_FIXTURE_RUN_STORAGE", &prepared.storage);
    if mode == "cleanup" {
        command.env("NOVA_FIXTURE_CLEANUP_MODE", "true");
    }
    let complete_deadline = bind_probe_lifecycle(
        &mut command,
        mode,
        deadline.min(prepared.budget.work_deadline()),
        if mode == "cleanup" {
            deadline.min(prepared.budget.deadline())
        } else {
            prepared.budget.deadline()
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
    _: &str,
    _: &Prepared,
    _: &ProbeOwner,
    _: &Path,
    _: Instant,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    Err(novarocks_cluster_harness::fixture_run::rejected(
        anyhow::anyhow!("official client scenarios require Linux host-network execution"),
    ))
}

#[cfg(all(test, unix))]
mod tests;
