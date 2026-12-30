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

//! Follow one client across SET and RESET, then verify the catalog and S3
//! decisions independently. Each server receives a different set of issuers.
use super::rest_fixture::{ObjectGrant, RestFixture, RestOptions};
use super::rest_user_sessions::credential;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use crate::scenarios::{
    connector::{ACCEPTANCE_WORKERS, configure_vended_callers, role_local_vended_catalog},
    declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
    mv_uea7::{install_role_local_catalogs, role_local_rest_catalog},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture, TestClusterOwner,
    isolated_iceberg_rest::IsolatedIcebergRestFixture,
    reference_inputs::ReferenceInput,
    resource_registration::{Registration, register},
    vended_rest_catalog::{
        StorageRoute, StorageScope, VendedRestCatalogConfig, VendedTableCommitResponseBehavior,
    },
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
use uuid::Uuid;

const BASE: &str = "tools/ci/fixtures/system-scenarios-base";
const FILES: [&str; 3] = [
    "config.properties",
    "node.properties",
    "novarocks.properties",
];

#[derive(Default)]
pub(super) struct MigrationSqlCatalog(Mutex<Option<Deployment>>);

struct Deployment {
    registration: Registration,
    root: PathBuf,
    private: tempfile::TempDir,
    provider: Option<ManagedProcess>,
    lake: IsolatedIcebergRestFixture,
    issuers: BTreeMap<String, RestFixture>,
}

impl Scenario for MigrationSqlCatalog {
    fn name(&self) -> &'static str {
        "oauth/migration-sql-catalog"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "trino.interop",
            secondary: &[
                "trino.client",
                "trino.protocol",
                "sql.session",
                "iceberg.rest",
            ],
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_programs(&["python3", "openssl"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_references(&[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver])
            .with_observation(ScenarioObservation::DuringExecution(
                "Compare session identities with accepted REST requests and signed data reads",
            ));
        for path in [
            "oauth/mod.rs",
            "oauth/rest_fixture.rs",
            "oauth/rest_fixture/storage.rs",
            "oauth/rest_user_sessions.rs",
            "oauth/clients.py",
            "oauth/idp.py",
            "auth_g1/clients.py",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/{path}"),
                kind: InputKind::Container,
            });
        }
        for path in ["migration_sql_catalog.py", "MigrationSqlCatalog.java"] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/oauth/{path}"),
                kind: InputKind::Member,
            });
        }
        for role in ["fe", "be"] {
            for file in FILES {
                declaration.owned_inputs.push(OwnedInput {
                    path: format!("{BASE}/{role}/{file}"),
                    kind: InputKind::Container,
                });
            }
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.0.lock().unwrap();
        ensure!(slot.is_none(), "duplicate migration fixture");
        let fixture = slot.insert(Deployment {
            registration: register(
                root,
                "oauth",
                "migration-sql-catalog",
                "Isolated migration issuer, SQL clients, catalog and S3 observations",
            )?,
            root: root.canonicalize()?,
            private: tempfile::tempdir()?,
            provider: None,
            issuers: BTreeMap::new(),
            lake: IsolatedIcebergRestFixture::start_until(root, deadline)?,
        });
        fixture.launch(deadline)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        ensure!(
            cx.handle().be_count() == ACCEPTANCE_WORKERS,
            "expected three workers"
        );
        let slot = self.0.lock().unwrap();
        let fixture = slot.as_ref().context("missing SQL migration fixture")?;
        fs::write(
            fixture.private.path().join("reference.json"),
            serde_json::to_vec(cx.reference())?,
        )?;
        let outcome = fixture.compare(cx);
        fixture.record()?;
        outcome?;
        cx.action("Verified OAuth2 SET, denial and RESET against catalog subjects, file readers and commit effects on both servers");
        Ok(())
    }

    fn teardown_with_cluster_exit(&self, cluster_exited: bool) -> Result<()> {
        if let Some(mut fixture) = self.0.lock().unwrap().take() {
            let mut result = fixture.probe("cleanup", 0, Instant::now() + Duration::from_secs(90));
            if let Some(mut process) = fixture.provider.take() {
                result = result.and(
                    process
                        .interrupt_and_wait(Duration::from_secs(10))
                        .and_then(|_| process.release_diagnostics()),
                );
            }
            for issuer in fixture.issuers.into_values() {
                result = result.and(issuer.shutdown());
            }
            result = result
                .and(fixture.lake.shutdown())
                .and(fixture.private.close().context("remove private SQL inputs"));
            if !cluster_exited && result.is_ok() {
                result = Err(anyhow::anyhow!("SQL cluster exit not confirmed"));
            }
            fixture.registration.settle(&result)?;
            result?;
        }
        Ok(())
    }
}

impl Deployment {
    fn command(&self, script: &str) -> ManagedCommand {
        let mut command = ManagedCommand::new("python3");
        command
            .arg("-B")
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("src/scenarios/oauth")
                    .join(script),
            )
            .arg(self.private.path())
            .arg(&self.root);
        command
    }

    fn probe(&self, phase: &str, port: u16, deadline: Instant) -> Result<()> {
        let mut cmd = self.command("migration_sql_catalog.py");
        cmd.arg(phase).arg(port.to_string());
        cmd.observe_group_exit_until(deadline);
        let run =
            capture_command_until(cmd, tempfile::tempfile()?, tempfile::tempfile()?, deadline)?;
        let ok = run.group_exit_observed()
            && run.failures.is_empty()
            && !run.timed_out
            && run.output.status.success();
        run.release_diagnostics()?;
        ensure!(ok, "migration probe failed during {phase}");
        Ok(())
    }

    fn launch(&mut self, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        self.provider = Some(ManagedProcess::spawn(
            "Migration OAuth provider".into(),
            self.command("idp.py"),
            ReadyMarker::StdoutContains("OAUTH_READY".into()),
            deadline.saturating_duration_since(Instant::now()),
            self.root.join("idp.log"),
        )?);
        self.probe("configure", 0, deadline)?;
        let dir = self.private.path();
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: RpcTrustFixture::automatic_encoded_ip().with_primary(
                PrimaryFixture::BearerHttps {
                    token_file: dir.join("monitor.jwt"),
                    dual: false,
                },
            ),
            ..Default::default()
        };
        configure_roles(&self.root, dir, &mut launch)?;
        let endpoints = self.lake.endpoints().clone();
        let identities = self.lake.provision_vended_s3_identities()?;
        let config = VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: credential(identities.initial)?,
            rotated: credential(identities.rotated)?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        };
        let store = self.lake.static_s3_identity();
        for env in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            env.insert("MIGRATION_KEY".into(), store.access_key_id.clone());
            env.insert("MIGRATION_SECRET".into(), store.secret_access_key.clone());
        }
        let explicit = [Uuid::now_v7().to_string(), Uuid::now_v7().to_string()];
        fs::write(dir.join("explicit.json"), serde_json::to_vec(&explicit)?)?;
        let mut deployed = vec![];
        let mut stock = BTreeMap::new();
        for side in ["candidate", "reference"] {
            for name in ["lake", "shared", "localuser"] {
                let user = name != "shared";
                let vended = name != "localuser";
                let options = RestOptions {
                    user,
                    vended,
                    overrides: json!({"auth.session-timeout-ms":"0","token-exchange-enabled":"true"}),
                    ..Default::default()
                };
                let input = format!("MIGRATION_{}_TOKEN", name.to_uppercase());
                let roles = ACCEPTANCE_WORKERS + 1;
                let (issuer, mut catalog) = if vended {
                    let mut deployment = config.clone();
                    if name == "shared" {
                        deployment.table_commit_response_behavior =
                            VendedTableCommitResponseBehavior::FailUnavailableAfterSideEffect;
                    }
                    let issuer = RestFixture::start_with_storage(
                        deployment, name, roles, options, &self.lake,
                    )?;
                    issuer.storage().set_scopes(
                        "orders",
                        vec![StorageScope::new(&config.scope_prefix, StorageRoute::Load)],
                    );
                    let mut catalog = role_local_vended_catalog(
                        name,
                        issuer.proxy.uri(),
                        &endpoints,
                        &input,
                        None,
                    )?;
                    let props = &mut catalog.properties;
                    props.insert("s3.endpoint".into(), issuer.storage().endpoint().to_owned());
                    props.insert(
                        "iceberg.rest-catalog.oauth2.token-exchange-enabled".into(),
                        "true".into(),
                    );
                    props.insert(
                        "iceberg.rest-catalog.oauth2.token-refresh-enabled".into(),
                        "true".into(),
                    );
                    (issuer, catalog)
                } else {
                    // Only this catalog creates the isolated three-column copies.
                    let issuer = RestFixture::start(config.clone(), name, roles, options)?;
                    let catalog = role_local_rest_catalog(
                        name,
                        issuer.proxy.uri(),
                        &endpoints.rest_warehouse,
                        &endpoints.minio_endpoint,
                        ("MIGRATION_KEY", "MIGRATION_SECRET"),
                        BTreeMap::new(),
                    );
                    issuer.register_explicit("token", &explicit[0], "east");
                    issuer.register_explicit("token", &explicit[1], "west");
                    issuer.deny_access("west", "east_notes", true);
                    (issuer, catalog)
                };
                issuer.deny_access("reporter", "east_notes", true);
                issuer.deny_access("bob", "orders", true);
                let props = &mut catalog.properties;
                props.insert(
                    "iceberg.rest-catalog.session".into(),
                    if user { "USER" } else { "NONE" }.into(),
                );
                props.insert("iceberg.rest-catalog.security".into(), "OAUTH2".into());
                let key = "iceberg.rest-catalog.oauth2.token";
                if side == "reference" {
                    props.insert(key.into(), issuer.token(0));
                    if !vended {
                        props.insert("s3.aws-access-key".into(), store.access_key_id.clone());
                        props.insert("s3.aws-secret-key".into(), store.secret_access_key.clone());
                    }
                    stock.insert(name, props.clone());
                } else {
                    props.insert(key.into(), format!("${{ENV:{input}}}"));
                    configure_vended_callers(
                        &mut launch,
                        &input,
                        &issuer.token(0),
                        (1..roles).map(|r| issuer.token(r)),
                    );
                    deployed.push(catalog);
                }
                self.issuers.insert(format!("{side}-{name}"), issuer);
            }
        }
        fs::write(dir.join("stock.json"), serde_json::to_vec(&stock)?)?;
        install_role_local_catalogs(&self.root, &mut launch, &deployed)?;
        Ok(launch)
    }

    fn compare(&self, cx: &ScenarioContext) -> Result<()> {
        let probe = |phase: &str| self.probe(phase, cx.trino_port(), cx.deadline());
        for side in ["candidate", "reference"] {
            probe(&format!("{side}-seed"))?;
            for catalog in ["lake", "shared", "localuser"] {
                let key = format!("{side}-{catalog}");
                let issuer = &self.issuers[&key];
                for mode in ["jdbc", "cli"] {
                    let checkpoint = issuer.events().len();
                    let phase = format!("{key}-{mode}");
                    probe(&phase)?;
                    verify_subjects(&issuer.events()[checkpoint..], catalog, &phase)?;
                }
                if catalog == "localuser" {
                    for label in ["east", "west", "omitted"] {
                        let checkpoint = issuer.events().len();
                        probe(&format!("{key}-{label}"))?;
                        let events = issuer.events();
                        let reads = &events[checkpoint..];
                        if label == "omitted" {
                            verify_subjects(reads, catalog, &key)?;
                        } else {
                            ensure!(
                                reads
                                    .iter()
                                    .filter(|e| matches!(e.operation, "list_tables" | "load_table"))
                                    .all(|e| e.user.as_deref() == Some(label))
                                    && reads
                                        .iter()
                                        .any(|e| e.operation == "load_table" && e.status == 200),
                                "explicit subject changed after SET on {key}"
                            );
                        }
                    }
                } else {
                    verify_files(issuer, side == "candidate", catalog == "lake")?;
                }
            }
            let lake = &self.issuers[&format!("{side}-lake")];
            let shared = &self.issuers[&format!("{side}-shared")];
            let initial = lake.events().len();
            let reads = lake.storage().files().len();
            probe(&format!("{side}-auth"))?;
            ensure!(
                lake.events().len() == initial && lake.storage().files().len() == reads,
                "unauthenticated write reached the catalog or object store"
            );
            let check = lake.events().len();
            let files = lake.storage().files().len();
            let initial = shared.events().len();
            probe(&format!("{side}-bob"))?;
            ensure!(
                lake.events()[check..]
                    .iter()
                    .any(|e| e.user.as_deref() == Some("bob")
                        && e.operation == "load_table"
                        && e.status == 403)
                    && !lake.storage().files()[files..].iter().any(|f| f.data)
                    && shared.events()[initial..]
                        .iter()
                        .any(|e| e.operation == "load_table"
                            && e.user.is_none()
                            && e.status == 200),
                "missing isolated catalog denial on {side}"
            );
            lake.object_grant("orders", ObjectGrant::Direct);
            for (phase, deny, status) in [("deny", true, 403), ("write", false, 200)] {
                let checkpoint = lake.events().len();
                let before = lake.storage().files().len();
                lake.deny_commit("orders", deny);
                let result = probe(&format!("{side}-{phase}"));
                lake.deny_commit("orders", false);
                result?;
                let events = lake.events();
                let commits: Vec<_> = events[checkpoint..]
                    .iter()
                    .filter(|e| e.operation == "commit_table")
                    .collect();
                ensure!(
                    commits.len() == 1
                        && commits[0].status == status
                        && commits[0].phase == "table"
                        && commits[0].user.as_deref() == Some("etl"),
                    "wrong ETL publication effect on {side}-{phase}"
                );
                ensure!(
                    lake.storage().files()[before..].iter().any(|f| f.data
                        && f.matched
                        && f.operation == "PUT"
                        && (200..300).contains(&f.status)),
                    "missing ETL data write on {side}-{phase}"
                );
            }
            // The proxy records the actual downstream result before substituting
            // a 503. The client's final state and an independent read are separate facts.
            let start = shared.events().len();
            probe(&format!("{side}-lost"))?;
            let requests = shared.events();
            let commits = requests[start..]
                .iter()
                .filter(|e| e.operation == "commit_table")
                .count();
            let applied = shared.proxy.audit().table_commits;
            fs::write(
                self.root.join(format!("{side}-commit.json")),
                serde_json::to_vec(&json!({"requests":commits,"applied":applied,"response":503}))?,
            )?;
            ensure!(
                applied == 1 && commits >= 1 && (side != "candidate" || commits == 1),
                "unexpected publication attempts or effects on {side}"
            );
            probe(&format!("{side}-drop"))?;
        }
        Ok(())
    }

    fn record(&self) -> Result<()> {
        for (key, issuer) in &self.issuers {
            fs::write(
                self.root.join(format!("{key}-events.json")),
                serde_json::to_vec_pretty(&issuer.events())?,
            )?;
            if !key.ends_with("-localuser") {
                let storage = issuer.storage();
                fs::write(
                    self.root.join(format!("{key}-files.json")),
                    serde_json::to_vec_pretty(&(storage.issuances(), storage.files()))?,
                )?;
            }
        }
        Ok(())
    }
}

fn verify_subjects(
    events: &[super::rest_fixture::Event],
    catalog: &str,
    phase: &str,
) -> Result<()> {
    for operation in ["list_tables", "load_table"] {
        let mut users: Vec<_> = events
            .iter()
            .filter(|e| {
                e.operation == operation
                    && e.role == Some(0)
                    && e.status == 200
                    && (operation == "list_tables" || e.object.as_deref() == Some("orders"))
            })
            .map(|e| e.user.as_deref())
            .collect();
        users.dedup();
        if catalog == "shared" {
            ensure!(users == [None], "missing NONE authority during {phase}");
        } else {
            ensure!(
                users == [Some("alice"), Some("reporter"), Some("alice")],
                "missing USER authority transition for {operation} during {phase}"
            );
        }
    }
    Ok(())
}

fn verify_files(issuer: &RestFixture, candidate: bool, user: bool) -> Result<()> {
    let storage = issuer.storage();
    let issues = storage.issuances();
    let files = storage.files();
    let mut observed = Vec::new();
    for file in files.iter().filter(|f| f.data && f.operation == "GET") {
        let role = file.role.context("unattributed read")?;
        ensure!(
            file.matched
                && file.table.as_deref() == Some("orders")
                && (200..300).contains(&file.status)
                && (role > 0) == candidate
                && issues.iter().any(|i| i.table == "orders"
                    && i.role == role
                    && i.user == file.user
                    && Some(i.generation) == file.generation),
            "signed data read without matching grant"
        );
        observed.push(file.user.as_deref());
    }
    ensure!(!observed.is_empty(), "no signed data reads");
    if candidate && user {
        ensure!(
            observed.contains(&Some("alice")) && observed.contains(&Some("reporter")),
            "missing caller-specific worker read"
        );
    }
    if !user {
        ensure!(
            observed.iter().all(Option::is_none),
            "NONE unexpectedly forwarded SQL user"
        );
    }
    Ok(())
}

fn configure_roles(root: &Path, dir: &Path, launch: &mut ScenarioLaunchConfig) -> Result<()> {
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(BASE);
    let template = root.join("migration-roles");
    for role in ["fe", "be"] {
        let destination = template.join(role);
        fs::create_dir_all(&destination)?;
        for name in FILES {
            fs::copy(source.join(role).join(name), destination.join(name))?;
        }
    }
    fs::write(
        template.join("fe/resource-groups.properties"),
        "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/resources.json\n",
    )?;
    fs::copy(
        dir.join("resources.json"),
        template.join("fe/resources.json"),
    )?;
    launch.role_template_dir = Some(template);
    let overlay = &mut launch.config_overlay;
    let path = |name: &str| dir.join(name).display().to_string();
    for role in [RoleTarget::Fe, RoleTarget::AllBe] {
        for (key, value) in [
            ("http-server.https.enabled", "true"),
            ("http-server.http.enabled", "false"),
            ("internal-communication.https.required", "true"),
            (
                "http-server.authentication.allow-insecure-over-http",
                "false",
            ),
        ] {
            overlay.set(role, RoleFile::Config, key, value);
        }
        overlay.set(
            role,
            RoleFile::Config,
            "access-control.config-files",
            path("access.properties"),
        );
        overlay.set(role, RoleFile::GroupProvider, "group-provider.name", "file");
        overlay.set(
            role,
            RoleFile::GroupProvider,
            "file.group-file",
            path("groups"),
        );
    }
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "http-server.authentication.type",
        "JWT",
    );
    overlay.set(
        RoleTarget::AllBe,
        RoleFile::Config,
        "http-server.authentication.jwt.key-file",
        path("monitor.pem"),
    );
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "http-server.https.keystore.path",
        path("server.pem"),
    );
    let properties: BTreeMap<String, String> =
        serde_json::from_slice(&fs::read(dir.join("properties.json"))?)?;
    for (key, value) in properties {
        overlay.set(RoleTarget::Fe, RoleFile::Config, key, value);
    }
    launch.child_environment.fe.insert(
        "SQL_OAUTH_CLIENT_SECRET".into(),
        fs::read_to_string(dir.join("server.secret"))?,
    );
    Ok(())
}
