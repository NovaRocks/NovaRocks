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

//! Observe independent handshake and query routing through Gateway 23.
use super::fixture::Fixture;
use crate::scenarios::mv_uea7::ManagedMvRestFixture;
use crate::{
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig,
    },
    scenarios::declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::CrossProcessCluster;
use novarocks_cluster_harness::reference_inputs::ReferenceInput;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use std::fs;
use std::{path::Path, sync::Mutex, time::Instant};

#[derive(Default)]
pub(super) struct GatewayCutover(Mutex<Option<Fixture>>);

impl Scenario for GatewayCutover {
    fn name(&self) -> &'static str {
        "oauth/gateway-cutover"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "coordinator.lifecycle",
            secondary: &["trino.protocol", "trino.interop"],
        }
    }

    fn is_explicit_stage(&self) -> bool {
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
            ]);
        for path in [
            "oauth/mod.rs",
            "oauth/fixture.rs",
            "oauth/idp.py",
            "oauth/clients.py",
            "oauth/browser.py",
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
        for path in ["gateway_cutover.py", "gateway_edge.py"] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/oauth/{path}"),
                kind: InputKind::Container,
            });
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.0.lock().unwrap();
        ensure!(slot.is_none(), "OAuth deployment already in use");
        let fixture = slot.insert(Fixture::register(root, "gateway-cutover")?);
        fixture.start(deadline)?;
        fixture.launch("gateway-blue", deadline)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let slot = self.0.lock().unwrap();
        let fixture = slot.as_ref().context("missing OAuth deployment")?;
        fixture.bind(cx)?;
        let deadline = cx.deadline();
        let root = fixture.gateway_root().join("green-services");
        fs::create_dir(&root)?;
        let mut lake = ManagedMvRestFixture::start_unbound(&root, deadline)?;
        let result = (|| {
            let cfg = fixture.launch_for("gateway-green", deadline, &lake)?;
            let mut green = cx.launch_peer_cluster("green", cfg)?;
            let switch = (|| {
                record(fixture, cx.handle(), "primary")?;
                record(fixture, &mut green, "green")?;
                fixture.invoke("probe", "gateway-switch", 0, deadline)?;
                cx.shutdown().context("drain original coordinator")?;
                record(fixture, &mut green, "green")?;
                fixture.invoke("probe", "gateway-after", 0, deadline)?;
                for (name, phase) in [("renewed", "gateway-renew"), ("plain", "gateway-plain")] {
                    let cfg = fixture.launch(phase, deadline)?;
                    let mut peer = cx.launch_peer_cluster(name, cfg)?;
                    let attempt = (|| {
                        record(fixture, &mut peer, "primary")?;
                        fixture.invoke("probe", phase, 0, deadline)
                    })();
                    settle(attempt, peer.shutdown())?;
                }
                Ok(())
            })();
            let exit = green.shutdown();
            fs::write(
                fixture.gateway_root().join("switch-exit.json"),
                serde_json::to_vec(
                    &serde_json::json!({"switch":switch.is_ok(), "green_exit":exit.is_ok()}),
                )?,
            )?;
            settle(switch, exit)
        })();
        let cleanup = lake.shutdown();
        settle(result, cleanup)?;
        cx.action("Checked OAuth handshakes, original queries, monitor samples and blue exit");
        Ok(())
    }

    fn teardown_with_cluster_exit(&self, cluster_exited: bool) -> Result<()> {
        if let Some(fixture) = self.0.lock().unwrap().take() {
            fixture.close(cluster_exited)?;
        }
        Ok(())
    }
}

fn record(fixture: &Fixture, cluster: &mut CrossProcessCluster, stage: &str) -> Result<()> {
    let roles = cluster.recheck_live_process_launch_identities()?;
    ensure!(
        roles.len() == 4,
        "expected one coordinator and three workers"
    );
    fs::write(
        fixture.gateway_root().join(format!("{stage}-roles.json")),
        serde_json::to_vec(&roles)?,
    )?;
    Ok(())
}

fn settle(result: Result<()>, cleanup: Result<()>) -> Result<()> {
    match (result, cleanup) {
        (Err(error), Err(close)) => {
            Err(error.context(format!("additional cleanup failure: {close:#}")))
        }
        (outcome, Ok(())) | (Ok(()), outcome) => outcome,
    }
}
