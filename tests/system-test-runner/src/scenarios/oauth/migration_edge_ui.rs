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

//! Keep browser, SQL handshakes and query management on one Gateway backend.
use super::fixture::Fixture;
use crate::{
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig,
    },
    scenarios::{
        declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
        web_ui,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::{path::Path, sync::Mutex, time::Instant};

#[derive(Default)]
pub(super) struct MigrationEdgeUi(Mutex<Option<Fixture>>);

impl Scenario for MigrationEdgeUi {
    fn name(&self) -> &'static str {
        "oauth/migration-edge-ui"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "trino.interop",
            secondary: &["coordinator.lifecycle", "trino.client", "trino.protocol"],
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
            .with_references(&[
                ReferenceInput::GatewayImages,
                ReferenceInput::TrinoImage,
                ReferenceInput::TrinoJdbcDriver,
            ])
            .with_environment(&[web_ui::PACKAGE]);
        web_ui::inputs(&mut declaration);
        for path in [
            "oauth/mod.rs",
            "oauth/fixture.rs",
            "oauth/idp.py",
            "oauth/clients.py",
            "oauth/browser.py",
            "oauth/gateway_cutover.py",
            "oauth/gateway_edge.py",
            "oauth/web_ui_jwt.py",
            "oauth/web_ui_oauth2.py",
            "auth_g1/clients.py",
            "auth_g5/edge.py",
            "auth_g5/gateway.py",
            "auth_g5/https_client.py",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/{path}"),
                kind: InputKind::Container,
            });
        }
        for script in ["migration_edge_ui.py", "migration_gateway.py"] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/oauth/{script}"),
                kind: InputKind::Member,
            });
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.0.lock().unwrap();
        ensure!(slot.is_none(), "Migration deployment already in use");
        let fixture = slot.insert(Fixture::register(root, "migration-edge-ui")?);
        web_ui::install_package(root, deadline)?;
        fixture.start(deadline)?;
        fixture.launch("ui-oauth-edge", deadline)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let slot = self.0.lock().unwrap();
        let fixture = slot.as_ref().context("missing migration deployment")?;
        fixture.bind(cx)?;
        let deadline = cx.deadline();
        fixture.probe("ui-oauth-edge", cx.handle(), deadline)?;
        cx.action("Verified both callbacks, publication, refresh and PUT replay on a fixed FE");
        cx.shutdown()
            .context("stop the first migration deployment")?;
        // Each fresh deployment has a single eligible backend throughout.
        for phase in ["ui-oauth-edge-off", "ui-oauth-edge-jwt"] {
            let cfg = fixture.launch(phase, deadline)?;
            let mut peer = cx.launch_peer_cluster(phase, cfg)?;
            let result = fixture.probe(phase, &mut peer, deadline);
            let close = peer.shutdown().with_context(|| format!("stop {phase}"));
            match (result, close) {
                (Err(error), Err(exit)) => {
                    return Err(error.context(format!("additional cleanup failure: {exit:#}")));
                }
                (attempt, Ok(())) | (Ok(()), attempt) => attempt?,
            }
            cx.action(format!(
                "Verified browser access through Gateway for {phase}"
            ));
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
