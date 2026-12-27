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

//! Opt-in production-package exercises. The default suite never provisions them.
mod clients;
mod deployment;
mod errors;
mod fixtures;
mod gateway;
mod gateway_startup;
mod lake;
mod nodes;
mod objects;
mod policies;
mod proxy;
mod remote_auth;
mod views_mv;

use super::declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use deployment::{Deployment, TEMPLATE, template};
use fixtures::Resources;
use novarocks_cluster_harness::{reference_inputs::ReferenceInput, role_template_digest};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex, time::Instant};

struct Member {
    name: &'static str,
    feature: &'static str,
    file: &'static str,
    run: fn(&mut ScenarioContext, &Deployment) -> Result<()>,
    resources: Mutex<Option<Resources>>,
    inputs: Mutex<Value>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    macro_rules! member {
        ($module:ident,$name:literal,$feature:literal) => {
            Box::new(Member {
                name: concat!("auth-g5/", $name),
                feature: $feature,
                file: concat!("src/scenarios/auth_g5/", stringify!($module), ".rs"),
                run: $module::run,
                resources: Mutex::default(),
                inputs: Mutex::default(),
            }) as Box<dyn Scenario>
        };
    }
    vec![
        member!(remote_auth, "remote-auth", "role.configuration"),
        member!(proxy, "proxy", "trino.protocol"),
        member!(objects, "objects", "catalog.listing"),
        member!(views_mv, "views-mv", "catalog.view"),
        member!(policies, "policies", "mv.refresh"),
        member!(nodes, "nodes", "worker.membership"),
        member!(gateway, "gateway", "coordinator.lifecycle"),
        member!(errors, "errors", "role.configuration"),
        Box::new(Member {
            name: "auth-8/gateway-startup",
            feature: "coordinator.lifecycle",
            file: "src/scenarios/auth_g5/gateway_startup.rs",
            run: gateway_startup::run,
            resources: Mutex::default(),
            inputs: Mutex::default(),
        }),
    ]
}

impl Member {
    fn case(&self) -> &str {
        self.name.split_once('/').unwrap().1
    }
    fn data(&self) -> bool {
        matches!(self.case(), "objects" | "views-mv" | "policies")
    }
    fn assets(&self, d: &mut ScenarioDeclaration) {
        let src = "tests/system-test-runner/src/scenarios";
        let shared = |path: String| OwnedInput {
            path,
            kind: InputKind::Container,
        };
        for role in ["fe", "be"] {
            for file in [
                "config.properties",
                "node.properties",
                "novarocks.properties",
                "password-authenticator.properties",
                "access-control.properties",
                "group-provider.properties",
                "system.json",
                "catalog/lake.properties",
                "novarocks/catalog-extensions/lake.properties",
            ] {
                d.owned_inputs
                    .push(shared(format!("{TEMPLATE}/{role}/{file}")));
            }
        }
        d.owned_inputs
            .push(shared(format!("{TEMPLATE}/fe/lake.json")));
        let mut paths = vec![
            "auth_g5/mod.rs",
            "auth_g5/fixtures.rs",
            "auth_g5/deployment.rs",
            "auth_g5/prepare.py",
            "auth_g5/confidentiality.py",
            "auth_g1/clients.py",
            "mv_uea7.rs",
        ];
        if self.data() {
            paths.extend([
                "auth_g5/lake.rs",
                "auth_g5/lake.py",
                "auth_g5/https_client.py",
                "mv_control_plan.rs",
                "mv_uea7_documents.rs",
                "auth_g2/client.py",
                "auth_g2/stock.py",
                "auth_g2/probe.py",
                "auth_g2/mvs.py",
                "auth_g2/g4_common.py",
                "mv_uea7_documents/wire.rs",
            ]);
        }
        if self.case() == "objects" {
            paths.extend(["auth_g2/query_visibility.py", "auth_g5/clients.rs"]);
            for file in [
                "iceberg-table-changes/prepare.sh",
                "iceberg-table-changes/generate.scala",
                "iru5-commit-interop/SparkCommitInterop.scala",
            ] {
                d.owned_inputs
                    .push(shared(format!("tests/sql/fixtures/{file}")));
            }
        }
        if self.case() == "gateway-startup" {
            paths.extend([
                "role_startup.rs",
                "auth_g5/edge.py",
                "auth_g5/https_client.py",
            ]);
            d.owned_inputs.push(OwnedInput {
                path: format!("{src}/auth_g5/startup.py"),
                kind: InputKind::Member,
            });
        }
        if matches!(self.case(), "gateway" | "gateway-startup") {
            paths.push("auth_g5/gateway.py");
        }
        if matches!(self.case(), "remote-auth" | "errors" | "proxy" | "gateway") {
            paths.push("auth_g5/https_client.py");
        }
        if matches!(
            self.case(),
            "remote-auth" | "errors" | "proxy" | "nodes" | "gateway"
        ) {
            paths.push("auth_g5/clients.rs");
        }
        if matches!(self.case(), "proxy" | "gateway") {
            paths.push("auth_g5/edge.py");
        }
        if self.case() == "remote-auth" {
            paths.push("auth_g1/IdentityProbe.java");
            for file in [
                "auth_sources.rs",
                "auth_sources/docker.rs",
                "auth_sources/directory.rs",
                "auth_sources/issuer.rs",
            ] {
                d.owned_inputs.push(shared(format!(
                    "tests/system-test-runner/src/actors/{file}"
                )));
            }
        }
        let script = match self.case() {
            "remote-auth" => Some("official"),
            "views-mv" => Some("views_mv"),
            "objects" | "policies" => Some(self.case()),
            _ => None,
        };
        if let Some(name) = script {
            d.owned_inputs.push(OwnedInput {
                path: format!("{src}/auth_g5/{name}.py"),
                kind: InputKind::Member,
            });
        }
        d.owned_inputs.extend(
            paths
                .into_iter()
                .map(|path| shared(format!("{src}/{path}"))),
        );
    }
}

impl Scenario for Member {
    fn name(&self) -> &'static str {
        self.name
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary(self.feature)
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut d = ScenarioDeclaration::member(self.file)
            .with_workers(3)
            .with_programs(&["python3", "openssl"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_fixture(if self.case() == "objects" {
                ScenarioFixture::PrivateRestWithSpark
            } else {
                ScenarioFixture::PrivateRest
            });
        d = match self.case() {
            "remote-auth" => d
                .with_references(&[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver])
                .with_programs(&["java"])
                .with_environment(&[
                    ScenarioEnv::required_file(
                        "NOVA_AUTH_LDAP_RESULT",
                        "Provisioned OpenLDAP image receipt",
                    ),
                    ScenarioEnv::optional_value(
                        "NOVA_AUTH_G5_JWKS_SEQUENCE",
                        "Initial or long JWKS rotation",
                    ),
                ]),
            "gateway-startup" => d
                .with_references(&[ReferenceInput::GatewayImages])
                .with_observation(ScenarioObservation::DuringExecution(
                    "Observe a standalone coordinator before READY with Gateway INFO_API",
                )),
            "gateway" => d.with_references(&[ReferenceInput::GatewayImages]),
            "nodes" => d.with_observation(ScenarioObservation::DuringExecution(
                "Authorized node state, placement and worker exit",
            )),
            _ if self.data() => d.with_references(&[ReferenceInput::TrinoImage]),
            _ => d,
        };
        self.assets(&mut d);
        d
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        if self.case() == "remote-auth"
            && let Some(value) = std::env::var_os("NOVA_AUTH_G5_JWKS_SEQUENCE")
        {
            ensure!(
                value == "initial" || value == "loss-and-removal",
                "invalid JWKS sequence"
            );
        }
        Ok(())
    }

    fn bind_run_inputs(
        &self,
        inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<Value> {
        let mut facts = json!({"protected_template":role_template_digest(&template())?});
        if self.case() == "remote-auth" {
            let auth = remote_auth::bind(inspect)?;
            self.inputs.lock().unwrap().clone_from(&auth);
            facts["identity_sources"] = auth;
        }
        Ok(facts)
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut resources = self.resources.lock().unwrap();
        ensure!(resources.is_none(), "duplicate protected deployment");
        let d = resources
            .insert(Resources::register(root, self.case())?)
            .start(root, self.case() == "objects", deadline)?;
        let mut cfg = d.launch()?;
        match self.case() {
            "remote-auth" => fs::write(
                d.private.join("remote-auth.json"),
                serde_json::to_vec(&*self.inputs.lock().unwrap())?,
            )?,
            "nodes" => nodes::configure(d, &mut cfg)?,
            "gateway" => gateway::configure(d, &mut cfg)?,
            _ if self.data() => lake::configure(d, &mut cfg)?,
            _ => {}
        }
        Ok(cfg)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let lock = self.resources.lock().unwrap();
        let d = lock.as_ref().context("missing deployment")?.current()?;
        d.bind(cx)?;
        (self.run)(cx, d)
    }

    fn teardown(&self) -> Result<()> {
        if let Some(r) = self.resources.lock().unwrap().take() {
            let cleanup = match self.case() {
                "gateway" | "gateway-startup" => Some("gateway.py"),
                _ if self.data() => Some("lake.py"),
                _ => None,
            };
            r.close(cleanup)?;
        }
        Ok(())
    }
}
