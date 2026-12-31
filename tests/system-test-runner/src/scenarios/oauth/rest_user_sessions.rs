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
use super::rest_fixture::{ObjectGrant, RestFixture, RestOptions};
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
    isolated_iceberg_rest::{IsolatedIcebergRestFixture, IsolatedStsS3Identity},
    reference_inputs::ReferenceInput,
    resource_registration::{Registration, register},
    vended_rest_catalog::{VendedRestCatalogConfig, VendedS3Credential},
};
use novarocks_secret::SecretValue;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct RestUserSessions<const STORAGE: bool = false, const EXPLICIT: bool = false>(
    Mutex<Option<Setup>>,
);

struct Setup {
    catalogs: BTreeMap<String, RestFixture>,
    lake: IsolatedIcebergRestFixture,
    private: tempfile::TempDir,
    registration: Registration,
}

impl Setup {
    fn probe(&self, phase: &str, port: u16, deadline: Instant) -> Result<()> {
        let mut cmd = ManagedCommand::new("python3");
        cmd.arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/oauth/rest_sessions.py"))
            .arg(self.private.path())
            .arg(phase)
            .arg(port.to_string());
        cmd.observe_group_exit_until(deadline);
        let run =
            capture_command_until(cmd, tempfile::tempfile()?, tempfile::tempfile()?, deadline)?;
        let ok = run.group_exit_observed()
            && run.failures.is_empty()
            && !run.timed_out
            && run.output.status.success();
        run.release_diagnostics()?;
        ensure!(ok, "REST session SQL probe failed during {phase}");
        Ok(())
    }

    fn verify(&self, cx: &ScenarioContext) -> Result<()> {
        let image = cx
            .reference()
            .trino_image
            .as_ref()
            .context("missing Trino 484 image")?;
        ensure!(image.version == "484", "expected Trino 484");
        fs::write(self.private.path().join("image"), image.bound_id()?)?;
        let run = |phase: &str| self.probe(phase, cx.trino_port(), cx.deadline());
        let user = &self.catalogs["peruser"];
        let shared = &self.catalogs["shared"];
        shared.omit_refresh_endpoint("vend", true);
        user.object_grant("orders", ObjectGrant::Rotate);
        run("start")?;
        run("seed")?;
        for reader in ["alice", "bob"] {
            let start = user.events().len();
            user.deny_access(reader, "orders", true);
            run(reader)?;
            user.deny_access(reader, "orders", false);
            ensure!(
                user.events()[start..]
                    .iter()
                    .any(|e| e.user.as_deref() == Some(reader)
                        && e.object.as_deref() == Some("orders")
                        && e.status == 403),
                "missing independent denial for {reader}"
            );
        }
        user.object_grant("orders", ObjectGrant::Direct);
        user.deny_commit("orders", true);
        run("reject-write")?;
        user.deny_commit("orders", false);
        user.object_grant("orders", ObjectGrant::Inherit);
        run("read-back")?;
        let names = &["peruser", "shared", "stockuser", "stockshared"];
        for &name in names {
            let authority = &self.catalogs[name];
            authority.object_grant("chosen", ObjectGrant::Exchange);
            authority.deny_exchange("chosen", true);
            let before = authority.events().len();
            run(&format!("create-{name}"))?;
            let events = authority.events();
            let created = &events[before..];
            ensure!(
                created
                    .iter()
                    .filter(|e| e.operation == "create_view" && e.status == 200)
                    .count()
                    == 1
                    && created
                        .iter()
                        .any(|e| e.operation == "object_exchange" && e.status >= 400),
                "missing committed view and refused exchange on {name}"
            );
            authority.deny_exchange("chosen", false);
            run(&format!("old-{name}"))?;
            let before = authority.events().len();
            authority.deny_exchange("chosen", true);
            run(&format!("deny-{name}"))?;
            let events = authority.events();
            ensure!(
                !events[before..]
                    .iter()
                    .any(|e| e.operation == "replace_view")
                    && events[before..]
                        .iter()
                        .any(|e| e.operation == "object_exchange" && e.status >= 400),
                "view replacement reached publication on {name}"
            );
            authority.deny_exchange("chosen", false);
            run(&format!("replace-{name}"))?;
            ensure!(
                authority
                    .events()
                    .iter()
                    .any(|e| e.operation == "replace_view" && e.phase == "view" && e.status == 200),
                "view grant not used on {name}"
            );
        }
        let events = user.events();
        for who in ["alice", "bob", "etl"] {
            ensure!(
                events.iter().any(|e| e.user.as_deref() == Some(who)
                    && e.operation == "load_table"
                    && e.object.as_deref() == Some("orders")
                    && e.status == 200),
                "missing authorized load for {who}"
            );
        }
        ensure!(
            events
                .iter()
                .any(|e| e.operation == "list_tables" && e.user.as_deref() == Some("alice")),
            "missing user listing"
        );
        ensure!(
            events
                .iter()
                .any(|e| e.operation == "commit_table" && e.phase == "table" && e.status == 403),
            "missing direct commit refusal"
        );
        ensure!(
            events.iter().any(|e| e.operation == "user_exchange"
                && e.scope == Some("override")
                && e.audience == Some("default")),
            "effective exchange parameters missing"
        );
        ensure!(
            events.iter().all(|e| e.role == Some(0)),
            "static worker contacted REST"
        );
        let events = shared.events();
        ensure!(
            events
                .iter()
                .all(|e| e.operation != "config" || e.role == Some(0)),
            "worker fetched configuration"
        );
        let participants = events
            .iter()
            .filter(|e| {
                e.operation == "load_table"
                    && e.object.as_deref() == Some("vend")
                    && e.phase == "deployment"
                    && e.status == 200
            })
            .filter_map(|e| e.role)
            .collect::<std::collections::BTreeSet<_>>();
        ensure!(
            participants.contains(&0) && participants.len() >= 3,
            "missing role-local acquisition evidence"
        );
        ensure!(
            self.catalogs
                .values()
                .all(|f| f.events().iter().all(|event| event.delegation_ok)),
            "unexpected delegation preference"
        );
        Ok(())
    }
}
impl<const STORAGE: bool, const EXPLICIT: bool> Scenario for RestUserSessions<STORAGE, EXPLICIT> {
    fn name(&self) -> &'static str {
        if EXPLICIT {
            "oauth/explicit-catalog-credentials"
        } else if STORAGE {
            "oauth/table-storage-credentials"
        } else {
            "oauth/rest-user-sessions"
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.rest",
            secondary: if EXPLICIT {
                &["trino.protocol", "trino.client", "trino.interop"]
            } else if STORAGE {
                &[
                    "object-storage",
                    "iceberg.read",
                    "iceberg.dml",
                    "iceberg.ddl",
                    "catalog.view",
                    "iceberg.publication",
                    "trino.interop",
                ]
            } else {
                &[
                    "catalog.listing",
                    "catalog.view",
                    "iceberg.publication",
                    "trino.interop",
                    "role.configuration",
                    "mv.refresh",
                ]
            },
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = if EXPLICIT {
            ScenarioDeclaration::member(super::explicit_catalog_credentials::SOURCE)
        } else if STORAGE {
            ScenarioDeclaration::member(super::table_storage::SOURCE)
        } else {
            ScenarioDeclaration::container(file!())
        }
        .with_workers(ACCEPTANCE_WORKERS)
        .with_fixture(ScenarioFixture::PrivateRest)
        .with_environment(DOCKER_ENVIRONMENT)
        .with_programs(&["python3", "openssl"])
        .with_heavy(EXPLICIT_DISTRIBUTED)
        .with_references(if EXPLICIT {
            &[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver]
        } else {
            &[ReferenceInput::TrinoImage]
        })
        .with_observation(ScenarioObservation::DuringExecution(
            "Independent REST role, subject and object grant observations",
        ));
        for path in ["mod.rs", "rest_fixture.rs", "rest_sessions.py"] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/oauth/{path}"),
                kind: InputKind::Container,
            });
        }
        if STORAGE {
            for path in ["rest_user_sessions.rs", "rest_fixture/storage.rs"] {
                declaration.owned_inputs.push(OwnedInput {
                    path: format!("tests/system-test-runner/src/scenarios/oauth/{path}"),
                    kind: InputKind::Container,
                });
            }
        }
        if EXPLICIT {
            for (path, kind) in [
                ("rest_user_sessions.rs", InputKind::Container),
                ("explicit_catalog_credentials.py", InputKind::Member),
                ("CatalogCredentialsProbe.java", InputKind::Member),
            ] {
                declaration.owned_inputs.push(OwnedInput {
                    path: format!("tests/system-test-runner/src/scenarios/oauth/{path}"),
                    kind,
                });
            }
        }
        declaration
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("REST fixture poisoned"))?;
        ensure!(slot.is_none(), "duplicate REST session fixture");
        let private = tempfile::tempdir()?;
        let registration = register(
            root,
            "oauth",
            self.name()
                .strip_prefix("oauth/")
                .expect("OAuth scenario name"),
            "Private role identities, disposable reference and catalog proxies",
        )?;
        let setup = slot.insert(Setup {
            catalogs: Default::default(),
            private,
            registration,
            lake: IsolatedIcebergRestFixture::start_until(root, deadline)?,
        });
        let lake = &mut setup.lake;
        if STORAGE {
            for table in ["orders", "batch"] {
                lake.provision_empty_table("personal", table)?;
            }
            lake.provision_table_with_amount("personal", "refunds")?;
            lake.provision_empty_tables("batchset", "part", 65)?;
        } else {
            for (ns, table) in [
                ("personal", "orders"),
                ("publicdata", "vend"),
                ("stocka", "orders"),
                ("stockb", "orders"),
            ] {
                lake.provision_empty_table(ns, table)?;
            }
        }
        if EXPLICIT {
            lake.provision_empty_table("personal", "east_notes")?;
        }
        let endpoints = lake.endpoints().clone();
        let credentials = lake.provision_vended_s3_identities()?;
        let cfg = VendedRestCatalogConfig {
            downstream: endpoints.rest_uri.clone(),
            scope_prefix: format!("{}/", endpoints.rest_warehouse.trim_end_matches('/')),
            initial: credential(credentials.initial)?,
            rotated: credential(credentials.rotated)?,
            initial_ttl: Duration::from_secs(60),
            refresh_ttl: Duration::from_secs(60),
            refresh_behavior: Default::default(),
            table_commit_response_behavior: Default::default(),
            hold_first_table_commit_response: false,
        };
        let store = lake.static_s3_identity();
        let dir = setup.private.path();
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: RpcTrustFixture::automatic_encoded_ip().with_primary(
                PrimaryFixture::BearerHttps {
                    token_file: dir.join("monitor.jwt"),
                    dual: false,
                },
            ),
            ..Default::default()
        };
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            for (key, value) in [
                ("http-server.https.enabled", "true"),
                ("http-server.http.enabled", "false"),
                ("internal-communication.https.required", "true"),
                ("http-server.authentication.type", "JWT"),
                (
                    "http-server.authentication.allow-insecure-over-http",
                    "false",
                ),
            ] {
                launch
                    .config_overlay
                    .set(role, RoleFile::Config, key, value);
            }
            launch.config_overlay.set(
                role,
                RoleFile::Config,
                "http-server.authentication.jwt.key-file",
                dir.join("jwt.key").display().to_string(),
            );
        }
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "http-server.https.keystore.path",
            dir.join("server.pem").display().to_string(),
        );
        for env in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            env.insert("REST_STORE_KEY".into(), store.access_key_id.clone());
            env.insert("REST_STORE_SECRET".into(), store.secret_access_key.clone());
        }
        if EXPLICIT {
            super::explicit_catalog_credentials::configure(dir, &mut launch)?;
        }
        let mut catalogs = vec![];
        let mut stock = BTreeMap::new();
        let names: &[&str] = if EXPLICIT {
            &[
                "peruser",
                "cacheduser",
                "anonymoususer",
                "stockanonymoususer",
                "loaduser",
                "endpoint",
                "stockfileuser",
                "shared",
                "stockuser",
                "stockcacheduser",
                "stockshared",
            ]
        } else if STORAGE {
            &["peruser", "shared", "bycredential", "stockshared"]
        } else {
            &["peruser", "shared", "stockuser", "stockshared"]
        };
        for &name in names {
            let user = name.ends_with("user");
            let anonymous = name.ends_with("anonymoususer");
            let observe_files =
                STORAGE || matches!(name, "loaduser" | "endpoint" | "stockfileuser");
            let vended = observe_files || (!EXPLICIT && name == "shared");
            let mut options = RestOptions {
                user,
                vended,
                dual: !STORAGE && name != "stockfileuser",
                defaults: json!({"audience":"scenario"}),
                overrides: json!({"scope":"restricted","auth.session-timeout-ms":"0","token-refresh-enabled":"true","token-exchange-enabled":"true"}),
                ..Default::default()
            };
            if EXPLICIT {
                options.defaults["resource"] = json!("warehouse");
                if name.ends_with("cacheduser") {
                    options
                        .overrides
                        .as_object_mut()
                        .unwrap()
                        .remove("auth.session-timeout-ms");
                }
            }
            if anonymous {
                options = RestOptions {
                    anonymous: true,
                    user: false,
                    ..Default::default()
                };
            }
            let fixture = if observe_files {
                RestFixture::start_with_storage(
                    cfg.clone(),
                    name,
                    ACCEPTANCE_WORKERS + 1,
                    options,
                    lake,
                )?
            } else {
                RestFixture::start(cfg.clone(), name, ACCEPTANCE_WORKERS + 1, options)?
            };
            let input = format!("REST_{}_INPUT", name.to_uppercase());
            let secret = format!("REST_{}_CLIENT", name.to_uppercase());
            let mut catalog = if vended {
                role_local_vended_catalog(name, fixture.proxy.uri(), &endpoints, &input, None)?
            } else {
                role_local_rest_catalog(
                    name,
                    fixture.proxy.uri(),
                    &endpoints.rest_warehouse,
                    &endpoints.minio_endpoint,
                    ("REST_STORE_KEY", "REST_STORE_SECRET"),
                    BTreeMap::new(),
                )
            };
            if name == "peruser" {
                catalog.extension = Some(BTreeMap::from([(
                    "iceberg.rest.view-storage-table.enabled".into(),
                    "true".into(),
                )]));
            }
            let props = &mut catalog.properties;
            props.insert(
                "iceberg.rest-catalog.session".into(),
                if user { "USER" } else { "NONE" }.into(),
            );
            props.insert("iceberg.rest-catalog.security".into(), "OAUTH2".into());
            props.insert(
                "iceberg.rest-catalog.view-endpoints-enabled".into(),
                "true".into(),
            );
            if observe_files {
                props.insert(
                    "s3.endpoint".into(),
                    fixture.storage().endpoint().to_owned(),
                );
                props.insert(
                    "iceberg.rest-catalog.oauth2.token-exchange-enabled".into(),
                    "true".into(),
                );
                props.insert(
                    "iceberg.rest-catalog.oauth2.token-refresh-enabled".into(),
                    "true".into(),
                );
            }
            if anonymous {
                props.insert("iceberg.rest-catalog.security".into(), "NONE".into());
                if name.starts_with("stock") {
                    props.insert("s3.aws-access-key".into(), store.access_key_id.clone());
                    props.insert("s3.aws-secret-key".into(), store.secret_access_key.clone());
                    stock.insert(name, props.clone());
                } else {
                    catalogs.push(catalog);
                }
            } else if name.starts_with("stock") && observe_files {
                props.insert("iceberg.rest-catalog.oauth2.token".into(), fixture.token(0));
                stock.insert(name, props.clone());
            } else if name.starts_with("stock") {
                props.insert("s3.aws-access-key".into(), store.access_key_id.clone());
                props.insert("s3.aws-secret-key".into(), store.secret_access_key.clone());
                props.insert("iceberg.rest-catalog.oauth2.token".into(), fixture.token(0));
                props.insert(
                    "iceberg.rest-catalog.oauth2.credential".into(),
                    fixture.credential(0),
                );
                stock.insert(name, props.clone());
            } else {
                props.insert(
                    "iceberg.rest-catalog.oauth2.token".into(),
                    format!("${{ENV:{input}}}"),
                );
                props.insert(
                    "iceberg.rest-catalog.oauth2.credential".into(),
                    format!("${{ENV:{secret}}}"),
                );
                configure_vended_callers(
                    &mut launch,
                    &input,
                    &fixture.token(0),
                    (1..=ACCEPTANCE_WORKERS).map(|r| fixture.token(r)),
                );
                configure_vended_callers(
                    &mut launch,
                    &secret,
                    &fixture.credential(0),
                    (1..=ACCEPTANCE_WORKERS).map(|r| fixture.credential(r)),
                );
                if name == "bycredential" {
                    props.remove("iceberg.rest-catalog.oauth2.token");
                } else if STORAGE {
                    props.remove("iceberg.rest-catalog.oauth2.credential");
                }
                catalogs.push(catalog);
            }
            setup.catalogs.insert(name.into(), fixture);
        }
        fs::write(dir.join("inputs.json"), serde_json::to_vec(&stock)?)?;
        setup.probe("configure", 0, deadline)?;
        install_role_local_catalogs(root, &mut launch, &catalogs)?;
        Ok(launch)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        ensure!(
            cx.handle().be_count() == ACCEPTANCE_WORKERS,
            "expected 1FE and three workers"
        );
        let slot = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("REST fixture poisoned"))?;
        let setup = slot.as_ref().context("REST session fixture missing")?;
        let result = if EXPLICIT {
            super::explicit_catalog_credentials::verify(
                cx,
                setup.private.path(),
                &setup.catalogs,
                |phase| setup.probe(phase, cx.trino_port(), cx.deadline()),
            )
        } else if STORAGE {
            let image = cx
                .reference()
                .trino_image
                .as_ref()
                .context("missing Trino 484 image")?;
            ensure!(image.version == "484", "expected Trino 484");
            fs::write(setup.private.path().join("image"), image.bound_id()?)?;
            super::table_storage::verify(&setup.catalogs, |phase| {
                setup.probe(phase, cx.trino_port(), cx.deadline())
            })
        } else {
            setup.verify(cx)
        };
        for (name, fixture) in &setup.catalogs {
            if STORAGE || matches!(name.as_str(), "loaduser" | "endpoint" | "stockfileuser") {
                let storage = fixture.storage();
                fs::write(
                    cx.scenario_root().join(format!("{name}-storage.json")),
                    serde_json::to_vec_pretty(&(storage.issuances(), storage.files()))?,
                )?;
            }
            fs::write(
                cx.scenario_root().join(format!("{name}-events.json")),
                serde_json::to_vec_pretty(&fixture.events())?,
            )?;
        }
        result
    }
    fn teardown(&self) -> Result<()> {
        let Some(mut setup) = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("REST fixture poisoned"))?
            .take()
        else {
            return Ok(());
        };
        let stock = setup.probe("stop", 0, Instant::now() + Duration::from_secs(90));
        let mut proxies = Ok(());
        for fixture in setup.catalogs.into_values() {
            proxies = proxies.and(fixture.shutdown());
        }
        let lake = setup.lake.shutdown();
        let files = setup
            .private
            .close()
            .context("close private session inputs");
        let result = stock.and(proxies).and(lake).and(files);
        setup.registration.settle(&result)?;
        result
    }
}

pub(super) fn credential(identity: IsolatedStsS3Identity) -> Result<VendedS3Credential> {
    VendedS3Credential::new(
        identity.access_key_id,
        SecretValue::new(identity.secret_access_key),
        SecretValue::new(identity.session_token),
    )?
    .with_not_after_unix_ms(identity.not_after_unix_ms)
}
