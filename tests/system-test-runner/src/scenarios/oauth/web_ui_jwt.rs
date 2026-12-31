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

//! JWT access to the packaged UI, including the identity of each query request.
use super::fixture::Fixture;
use crate::scenarios::web_ui;
use crate::{
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures,
        ScenarioFixture, ScenarioLaunchConfig,
    },
    scenarios::declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::{path::Path, sync::Mutex, time::Instant};

#[derive(Default)]
pub(super) struct WebUiJwt(Mutex<Option<Fixture>>);

impl Scenario for WebUiJwt {
    fn name(&self) -> &'static str {
        "oauth/web-ui-jwt"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "trino.protocol",
            secondary: &["role.configuration", "trino.interop"],
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn private_installation(&self) -> bool {
        true
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        if let Some(value) = std::env::var_os("NOVA_AUTH_G5_JWKS_SEQUENCE") {
            ensure!(
                value == "initial" || value == "loss-and-removal",
                "invalid JWKS sequence"
            );
        }
        Ok(())
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_programs(&["python3", "openssl", "chromium", "chromedriver", "certutil"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_references(&[ReferenceInput::TrinoImage])
            .with_environment(&[
                web_ui::PACKAGE,
                ScenarioEnv::optional_value(
                    "NOVA_AUTH_G5_JWKS_SEQUENCE",
                    "Initial or long JWKS rotation",
                ),
            ]);
        web_ui::inputs(&mut declaration);
        declaration.owned_inputs.push(OwnedInput {
            path: "tests/system-test-runner/src/scenarios/oauth/web_ui_jwt.py".into(),
            kind: InputKind::Container,
        });
        for path in [
            "oauth/mod.rs",
            "oauth/fixture.rs",
            "oauth/idp.py",
            "oauth/clients.py",
            "oauth/browser.py",
            "auth_g1/clients.py",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/{path}"),
                kind: InputKind::Container,
            });
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.0.lock().unwrap();
        ensure!(slot.is_none(), "OAuth deployment already in use");
        let fixture = slot.insert(Fixture::register(root, "web-ui-jwt")?);
        web_ui::install_package(root, deadline)?;
        fixture.start(deadline)?;
        fixture.launch("ui-jwt", deadline)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let slot = self.0.lock().unwrap();
        let fixture = slot.as_ref().context("missing OAuth deployment")?;
        fixture.bind(cx)?;
        let deadline = cx.deadline();
        fixture.probe("ui-jwt", cx.handle(), deadline)?;
        cx.action("Checked JWT identity, query permissions and the Trino 484 comparison");
        for phase in [
            "ui-jwt-only",
            "ui-jwt-password-first",
            "ui-jwt-first",
            "ui-jwt-form",
            "ui-jwt-fixed",
            "ui-jwt-disabled",
        ] {
            let cfg = fixture.launch(phase, deadline)?;
            let mut cluster = cx.launch_peer_cluster(phase, cfg)?;
            let check = fixture.probe(phase, &mut cluster, deadline);
            let close = cluster.shutdown();
            close.with_context(|| format!("stop OAuth peer {phase}"))?;
            check.with_context(|| format!("OAuth peer {phase}"))?;
            cx.action(format!("Verified OAuth mode {phase}"));
        }
        Ok(())
    }

    fn teardown_with_cluster_exit(&self, cluster_exited: bool) -> Result<()> {
        if let Some(fixture) = self.0.lock().unwrap().take() {
            fixture.close(cluster_exited)?;
        }
        Ok(())
    }
}
