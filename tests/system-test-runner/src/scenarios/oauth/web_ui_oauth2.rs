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

//! Interactive OAuth login and independent UI and client renewal on the original coordinator.
use super::fixture::Fixture;
use crate::scenarios::web_ui;
use crate::{
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig,
    },
    scenarios::declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::{path::Path, sync::Mutex, time::Instant};

#[derive(Default)]
pub(super) struct WebUiOAuth2(Mutex<Option<Fixture>>);

impl Scenario for WebUiOAuth2 {
    fn name(&self) -> &'static str {
        "oauth/web-ui-oauth2"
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

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_programs(&["python3", "openssl", "chromium", "chromedriver", "certutil"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_references(&[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver])
            .with_environment(&[web_ui::PACKAGE]);
        web_ui::inputs(&mut declaration);
        declaration.owned_inputs.push(OwnedInput {
            path: "tests/system-test-runner/src/scenarios/oauth/web_ui_oauth2.py".into(),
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
        let fixture = slot.insert(Fixture::register(root, "web-ui-oauth2")?);
        web_ui::install_package(root, deadline)?;
        fixture.start(deadline)?;
        fixture.launch("ui-oauth", deadline)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let slot = self.0.lock().unwrap();
        let fixture = slot.as_ref().context("missing OAuth deployment")?;
        fixture.bind(cx)?;
        let deadline = cx.deadline();
        // The same browser and proxy can switch to a plain code flow without
        // clearing cookies. Both coordinators serve the original UI package.
        let cfg = fixture.launch("ui-oauth-plain", deadline)?;
        let mut plain = cx.launch_peer_cluster("ui-oauth-plain", cfg)?;
        let result = fixture.compare_ui(cx.handle(), &mut plain, deadline);
        plain.shutdown().context("stop plain OAuth peer")?;
        result?;
        cx.action("Compared UI callbacks, renewal order, query replay and logout with Trino 484");
        for phase in [
            "ui-oauth-only",
            "ui-oauth-discovery",
            "ui-oauth-only-discovery",
            "ui-oauth-off",
            "ui-oauth-form",
            "ui-oauth-fixed",
            "ui-oauth-disabled",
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
