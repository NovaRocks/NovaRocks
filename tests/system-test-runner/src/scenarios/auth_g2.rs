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

//! The ordinary runner owns the original roles. Additional policy modes get
//! fresh roles against the same private lake, within the same scenario clock.
use super::{
    declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
    mv_uea7::{ManagedMvRestFixture, install_role_local_catalogs, role_local_rest_catalog},
    trino_protocol::query_observation,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessCluster, CrossProcessClusterOptions, PrimaryFixture, RoleFile, RoleTarget,
    RpcTrustFixture,
    reference_inputs::ReferenceInput,
    resource_registration::{Registration, register},
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_support::{ManagedCommand, ManagedProcess, ReadyMarker, capture_command_until};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant},
};
use tempfile::TempDir;

const SRC: &str = "tests/system-test-runner/src/scenarios";
const CASES: [(&str, &str, &[&str]); 9] = [
    (
        "auth-g2/rule-lifecycle",
        "role.configuration",
        &["read-only", "sources", "local"],
    ),
    ("auth-g2/actions", "iceberg.dml", &["actions", "connector"]),
    (
        "auth-g2/metadata",
        "catalog.listing",
        &["seed", "metadata", "system-only", "catalog-only"],
    ),
    (
        "auth-g2/query-visibility",
        "query.cancel",
        &["default", "queries"],
    ),
    ("auth-g2/change-window", "table-function", &["changes"]),
    (
        "auth-g2/mv-transition",
        "mv.admission",
        &["mv-seed", "other-file", "other-read-only", "mv-system"],
    ),
    (
        "auth-g3/view-access",
        "catalog.view",
        &["view-system", "view-catalog"],
    ),
    (
        "auth-g3/view-functions",
        "table-function",
        &["view-changes"],
    ),
    (
        "auth-g3/view-commands",
        "catalog.view",
        &["view-ddl", "view-restart"],
    ),
];

struct AuthorizationScenario {
    name: &'static str,
    feature: &'static str,
    stages: &'static [&'static str],
    fixture: Mutex<Option<Fixture>>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    CASES
        .into_iter()
        .map(|(name, feature, stages)| {
            Box::new(AuthorizationScenario {
                name,
                feature,
                stages,
                fixture: Mutex::default(),
            }) as Box<dyn Scenario>
        })
        .collect()
}

struct Fixture {
    root: PathBuf,
    registration: Registration,
    files: Option<TempDir>,
    rest: Option<ManagedMvRestFixture>,
    server: Option<ManagedProcess>,
}

impl AuthorizationScenario {
    fn case(&self) -> &str {
        self.name.split_once('/').unwrap().1
    }
}

impl Scenario for AuthorizationScenario {
    fn name(&self) -> &'static str {
        self.name
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: self.feature,
            secondary: match self.case() {
                "rule-lifecycle" => &["role.health", "sql.prepared", "catalog.placement"],
                "actions" => &[
                    "sql.session",
                    "iceberg.ddl",
                    "iceberg.refs",
                    "table-maintenance",
                    "statistics",
                ],
                "metadata" => &["catalog.view", "iceberg.read", "iceberg.metadata"],
                "query-visibility" => &["query.admission", "trino.client", "trino.protocol"],
                "change-window" => &["iceberg.read", "trino.interop"],
                "mv-transition" => &["mv.rewrite", "mv.refresh"],
                "view-access" => &["trino.interop", "iceberg.dml", "catalog.listing"],
                "view-functions" => &["catalog.view", "trino.interop"],
                "view-commands" => &["iceberg.rest", "sql.syntax"],
                _ => unreachable!("unknown authorization scenario"),
            },
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut d = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_programs(&["python3", "openssl"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_fixture(
                if matches!(
                    self.case(),
                    "actions" | "metadata" | "change-window" | "view-functions"
                ) {
                    ScenarioFixture::PrivateRestWithSpark
                } else {
                    ScenarioFixture::PrivateRest
                },
            );
        // Every mv-transition phase uses only the candidate deployment.
        if self.case() != "mv-transition" {
            d = d.with_references(&[ReferenceInput::TrinoImage]);
        }
        let shared = |file: &str| OwnedInput {
            path: format!("{SRC}/{file}"),
            kind: InputKind::Container,
        };
        d.owned_inputs.extend(
            [
                "auth_g2/probe.py",
                "auth_g2/stock.py",
                "auth_g2/client.py",
                "auth_g1/clients.py",
                "mv_uea7.rs",
            ]
            .map(shared),
        );
        d.owned_inputs.push(OwnedInput {
            path: format!("{SRC}/auth_g2/{}.py", self.case().replace('-', "_")),
            kind: InputKind::Member,
        });
        if self.case() == "query-visibility" {
            d = d
                .with_programs(&["java"])
                .with_references(&[ReferenceInput::TrinoJdbcDriver]);
            d.owned_inputs.extend(
                [
                    "auth_g1/IdentityProbe.java",
                    "trino_protocol/query_observation.rs",
                ]
                .map(shared),
            );
        }
        if matches!(self.case(), "change-window" | "view-functions") {
            for path in [
                "iceberg-table-changes/prepare.sh",
                "iceberg-table-changes/generate.scala",
                "iru5-commit-interop/SparkCommitInterop.scala",
            ] {
                d.owned_inputs.push(OwnedInput {
                    path: format!("tests/sql/fixtures/{path}"),
                    kind: InputKind::Container,
                });
            }
        }
        d
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut lock = self.fixture.lock().unwrap();
        ensure!(lock.is_none(), "duplicate authorization fixture");
        let fixture = lock.insert(Fixture {
            root: root.canonicalize()?,
            registration: register(
                root,
                self.name.split_once('/').unwrap().0,
                self.case(),
                "Private rule sources, role inputs, JDBC, stock containers and lake objects",
            )?,
            files: None,
            rest: None,
            server: None,
        });
        fixture.files = Some(tempfile::tempdir()?);
        fixture.rest = Some(ManagedMvRestFixture::start_unbound(root, deadline)?);
        let rest = fixture.rest.as_ref().unwrap();
        let private = fixture.files.as_ref().unwrap().path().canonicalize()?;
        let lake = rest.rest_fixture();
        let endpoints = lake.endpoints();
        let identity = lake.static_s3_identity();
        fs::write(
            private.join("fixture.json"),
            serde_json::to_vec(&json!({
                "network":format!("{}_iceberg_net",endpoints.compose_project),
                "warehouse":endpoints.rest_mv_warehouse,"rest":rest.rest_uri(),
                "s3":rest.object_store_endpoint(),"access":identity.access_key_id,
                "secret":identity.secret_access_key,"spark":lake.runtime_env_file()?,
                "case":self.case(),
            }))?,
        )?;
        fs::write(
            root.join("lake.json"),
            serde_json::to_vec_pretty(&lake.runtime_identity()?)?,
        )?;
        fixture.invoke("prepare", deadline)?;
        if self.case() == "rule-lifecycle" {
            fixture.server = Some(ManagedProcess::spawn(
                "authorization rule services".into(),
                fixture.command("serve")?,
                ReadyMarker::FileContains {
                    path: private.join("servers.json"),
                    needle: "https".into(),
                },
                deadline.saturating_duration_since(Instant::now()),
                root.join("rules.log"),
            )?);
        }
        fixture.launch(self.stages[0])
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let mut lock = self.fixture.lock().unwrap();
        let fixture = lock.as_mut().context("missing authorization fixture")?;
        let image = cx
            .reference()
            .trino_image
            .as_ref()
            .map(|image| {
                ensure!(image.version == "484");
                image.bound_id()
            })
            .transpose()?;
        let dir = fixture.dir()?;
        fs::write(
            dir.join("reference.json"),
            serde_json::to_vec(&json!({
                "image":image,
                "driver":cx.reference().trino_jdbc_driver.as_ref().map(|jar|&jar.path),
                "binary":cx.primary_binary()
            }))?,
        )?;
        let deadline = cx.deadline();
        if self.case() == "query-visibility" {
            let actor = TrinoClient::new(cx.trino_port(), "alice", deadline, cx.scenario_root())?;
            let reader = TrinoClient::new(cx.trino_port(), "bob", deadline, cx.scenario_root())?;
            query_observation::with_original_query(&actor, "SELECT 1", |original| {
                ensure!(reader.get(original.details.uri())?.status == 200);
                original.heartbeat(&actor)?;
                while original.open {
                    original.get(&actor)?.assert_success()?;
                }
                ensure!(query_observation::observe(&reader, &original.id)?.is_some());
                Ok(())
            })?;
        }
        fixture.run(self.stages[0], cx.handle(), deadline)?;
        cx.action(format!("Verified {} on original roles", self.stages[0]));
        for &stage in &self.stages[1..] {
            let config = fixture.launch(stage)?;
            let runtime_root = cx.scenario_root().join(stage);
            fs::create_dir(&runtime_root)?;
            let options = CrossProcessClusterOptions {
                binary: cx.primary_binary().to_owned(),
                role_template_dir: cx.role_template_dir().to_owned(),
                runtime_root,
                cluster_size: 3,
                launch_profile: cx.launch_profile(),
                startup_timeout: cx.remaining("start policy variant")?,
                child_environment: config.child_environment,
                config_overlay: config.config_overlay,
                rpc_trust_fixture: config.rpc_trust_fixture,
            };
            let mut cluster = CrossProcessCluster::launch_with_scenario_deadline(
                options,
                None,
                Default::default(),
                None,
                None,
                None,
                deadline,
            )?;
            let result = fixture.run(stage, &mut cluster, deadline);
            let shutdown = cluster.shutdown();
            fs::write(
                cx.scenario_root().join(format!("{stage}-exit.json")),
                serde_json::to_vec(&json!({"phase":result.is_ok(),"shutdown":shutdown.is_ok()}))?,
            )?;
            shutdown.with_context(|| format!("shut down {stage}"))?;
            result?;
            cx.action(format!("Verified {stage} and closed all roles"));
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let Some(mut f) = self.fixture.lock().unwrap().take() else {
            return Ok(());
        };
        let mut failures = Vec::new();
        if let Some(mut server) = f.server.take()
            && let Err(e) = server
                .interrupt_and_wait(Duration::from_secs(10))
                .and_then(|_| server.release_diagnostics())
        {
            failures.push(e.to_string());
        }
        if f.files.is_some()
            && let Err(e) = f.invoke("cleanup", Instant::now() + Duration::from_secs(60))
        {
            failures.push(e.to_string());
        }
        if let Some(mut rest) = f.rest.take()
            && let Err(e) = rest.shutdown()
        {
            failures.push(e.to_string());
        }
        if let Some(files) = f.files.take()
            && let Err(e) = files.close()
        {
            failures.push(e.to_string());
        }
        let result = if failures.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!("{}", failures.join(", ")))
        };
        f.registration.settle(&result)?;
        result
    }
}

impl Fixture {
    fn dir(&self) -> Result<PathBuf> {
        Ok(self
            .files
            .as_ref()
            .context("missing private directory")?
            .path()
            .canonicalize()?)
    }
    fn command(&self, action: &str) -> Result<ManagedCommand> {
        let mut command = ManagedCommand::new("python3");
        command
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/auth_g2/probe.py"))
            .arg(action)
            .arg(self.dir()?)
            .arg(&self.root);
        Ok(command)
    }
    fn invoke(&self, action: &str, deadline: Instant) -> Result<()> {
        let mut command = self.command(action)?;
        command.observe_group_exit_until(deadline);
        let run = capture_command_until(
            command,
            tempfile::tempfile()?,
            tempfile::tempfile()?,
            deadline,
        )?;
        ensure!(
            run.group_exit_observed()
                && run.failures.is_empty()
                && !run.timed_out
                && run.output.status.success(),
            "authorization phase {action} failed, see {action}.json"
        );
        run.release_diagnostics()?;
        Ok(())
    }
    fn run(&self, stage: &str, cluster: &mut CrossProcessCluster, deadline: Instant) -> Result<()> {
        let roles = cluster.recheck_live_process_launch_identities()?;
        ensure!(roles.len() == 4);
        fs::write(
            self.root.join(format!("{stage}-roles.json")),
            serde_json::to_vec_pretty(&roles)?,
        )?;
        fs::write(
            self.root.join(format!("{stage}-config.json")),
            cluster.effective_launch_config_evidence().artifact_bytes(),
        )?;
        self.invoke(stage, deadline)?;
        ensure!(cluster.recheck_live_process_launch_identities()? == roles);
        Ok(())
    }
    fn launch(&self, stage: &str) -> Result<ScenarioLaunchConfig> {
        let rest = self.rest.as_ref().context("missing private lake")?;
        let dir = self.dir()?;
        let root = dir.join(stage);
        fs::create_dir(&root)?;
        let mut cfg = ScenarioLaunchConfig::default();
        let identity = rest.rest_fixture().static_s3_identity();
        let credentials = ("AUTH_S3_KEY", "AUTH_S3_SECRET");
        for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
            env.insert(credentials.0.into(), identity.access_key_id.clone());
            env.insert(credentials.1.into(), identity.secret_access_key.clone());
        }
        let mut catalogs = vec![];
        for name in ["lake", "other"] {
            let mut props = BTreeMap::new();
            let file = if name == "other" {
                stage == "other-file"
            } else {
                matches!(
                    stage,
                    "sources"
                        | "local"
                        | "connector"
                        | "actions"
                        | "metadata"
                        | "catalog-only"
                        | "changes"
                        | "view-catalog"
                        | "view-changes"
                )
            };
            if file {
                props.insert("iceberg.security".into(), "FILE".into());
                let source = if stage == "sources" {
                    let ports: BTreeMap<String, u16> =
                        serde_json::from_slice(&fs::read(dir.join("servers.json"))?)?;
                    format!("https://127.0.0.1:{}/catalog", ports["https"])
                } else {
                    dir.join("catalog.json").display().to_string()
                };
                props.insert("security.config-file".into(), source);
                props.insert("security.json-pointer".into(), "/rules".into());
                props.insert("security.refresh-period".into(), "100ms".into());
            } else if name == "other" && stage == "other-read-only" {
                props.insert("iceberg.security".into(), "READ_ONLY".into());
            }
            if matches!(stage, "actions" | "connector") && name == "lake" {
                props.insert("iceberg.add-files-procedure.enabled".into(), "true".into());
            }
            let mut catalog = role_local_rest_catalog(
                name,
                rest.rest_uri(),
                &rest.rest_fixture().endpoints().rest_mv_warehouse,
                rest.object_store_endpoint(),
                credentials,
                props,
            );
            catalog.extension = Some(BTreeMap::from([(
                "iceberg.rest.view-storage-table.enabled".into(),
                "true".into(),
            )]));
            catalogs.push(catalog);
        }
        install_role_local_catalogs(&root, &mut cfg, &catalogs)?;
        let overlay = &mut cfg.config_overlay;
        if stage == "read-only" {
            overlay.read_only_topology = Some(crate::runner::read_only_topology);
        }
        let auth = matches!(stage, "queries" | "default" | "actions" | "connector");
        if auth {
            cfg.rpc_trust_fixture =
                RpcTrustFixture::plaintext_ip().with_primary(PrimaryFixture::Dual);
        }
        for target in [RoleTarget::Fe, RoleTarget::AllBe] {
            let path = |file: &str| dir.join(file).display().to_string();
            overlay.set(
                target,
                RoleFile::GroupProvider,
                "group-provider.name",
                "file",
            );
            overlay.set(
                target,
                RoleFile::GroupProvider,
                "file.group-file",
                path("groups"),
            );
            if stage.starts_with("view-") {
                overlay.set(
                    target,
                    RoleFile::GroupProvider,
                    "file.refresh-period",
                    "100ms",
                );
            }
            if auth {
                for (key, value) in [
                    ("http-server.authentication.type", "PASSWORD,JWT".to_owned()),
                    ("http-server.authentication.jwt.key-file", path("jwt.key")),
                    (
                        "http-server.authentication.allow-insecure-over-http",
                        "true".into(),
                    ),
                    ("http-server.https.enabled", "true".into()),
                    ("http-server.https.port", "0".into()),
                    ("http-server.https.keystore.path", path("server.pem")),
                ] {
                    overlay.set(target, RoleFile::Config, key, value);
                }
                overlay.set(
                    target,
                    RoleFile::PasswordAuthenticator,
                    "password-authenticator.name",
                    "file",
                );
                overlay.set(
                    target,
                    RoleFile::PasswordAuthenticator,
                    "file.password-file",
                    path("passwords"),
                );
            }
            let source = match stage {
                "read-only" => Some(path("readonly.properties")),
                "connector" | "catalog-only" | "view-catalog" | "default" | "seed" | "mv-seed"
                | "other-file" | "other-read-only" => None,
                "sources" => Some(format!(
                    "{},{}",
                    path("http.properties"),
                    path("https.properties")
                )),
                _ => Some(path("system.properties")),
            };
            if let Some(files) = source {
                overlay.set(
                    target,
                    RoleFile::Config,
                    "access-control.config-files",
                    files,
                );
            }
        }
        if stage == "queries" {
            overlay.set(RoleTarget::Fe, RoleFile::Config, "query.max-history", "0");
            overlay.set(
                RoleTarget::Fe,
                RoleFile::Config,
                "query.min-expire-age",
                "15s",
            );
        }
        if stage == "sources" {
            for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
                env.insert(
                    "SSL_CERT_FILE".into(),
                    dir.join("ca.pem").display().to_string(),
                );
            }
        }
        Ok(cfg)
    }
}

#[test]
fn authorization_stages_use_distinct_roles_and_require_all_three_workers() {
    let cases = scenarios();
    assert_eq!(cases.len(), 9);
    for case in cases {
        let d = case.declaration();
        assert!(d.check_fixed_inputs(1).is_err());
        assert_eq!(d.conditions.workers, Some(3));
        assert!(
            d.owned_inputs
                .iter()
                .any(|i| matches!(i.kind, InputKind::Member))
        );
    }
    let stages = CASES
        .iter()
        .flat_map(|(_, _, stages)| stages.iter())
        .collect::<Vec<_>>();
    assert_eq!(
        stages
            .iter()
            .filter(|stage| ***stage == "read-only")
            .count(),
        1
    );
}
