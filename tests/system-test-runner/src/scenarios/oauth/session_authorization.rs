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

//! Exercise one authenticated connection across changes of SQL user.
use super::fixture::Fixture;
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

const BASE: &str = "tools/ci/fixtures/system-scenarios-base";
const FILES: [&str; 3] = [
    "config.properties",
    "node.properties",
    "novarocks.properties",
];

#[derive(Default)]
pub(super) struct SessionAuthorization(Mutex<Option<Fixture>>);

impl Scenario for SessionAuthorization {
    fn name(&self) -> &'static str {
        "oauth/session-authorization"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "sql.session",
            secondary: &["trino.protocol", "trino.client", "trino.interop"],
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
            .with_programs(&["python3", "openssl"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_references(&[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver]);
        for path in [
            "oauth/mod.rs",
            "oauth/fixture.rs",
            "oauth/idp.py",
            "oauth/clients.py",
            "auth_g1/clients.py",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/{path}"),
                kind: InputKind::Container,
            });
        }
        for path in ["session_authorization.py", "SessionAuthorizationProbe.java"] {
            declaration.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/scenarios/oauth/{path}"),
                kind: InputKind::Member,
            });
        }
        for role in ["fe", "be"] {
            for name in FILES {
                declaration.owned_inputs.push(OwnedInput {
                    path: format!("{BASE}/{role}/{name}"),
                    kind: InputKind::Container,
                });
            }
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.0.lock().unwrap();
        ensure!(slot.is_none(), "OAuth deployment already in use");
        let fixture = slot.insert(Fixture::register(root, "session-authorization")?);
        fixture.start(deadline)?;
        let mut launch = fixture.launch("session-authorization", deadline)?;
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(BASE);
        let template = root.join("session-roles");
        for role in ["fe", "be"] {
            let dir = template.join(role);
            std::fs::create_dir_all(&dir)?;
            for name in FILES {
                std::fs::copy(source.join(role).join(name), dir.join(name))?;
            }
        }
        std::fs::write(
            template.join("fe/resource-groups.properties"),
            "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/resources.json\n",
        )?;
        std::fs::copy(
            root.join("resources.json"),
            template.join("fe/resources.json"),
        )?;
        launch.role_template_dir = Some(template);
        Ok(launch)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let slot = self.0.lock().unwrap();
        let fixture = slot.as_ref().context("missing OAuth deployment")?;
        fixture.bind(cx)?;
        let deadline = cx.deadline();
        fixture.probe("session-authorization", cx.handle(), deadline)?;
        cx.action("Verified session authorization, connection reuse, policy identities and query ownership with Trino 484");
        Ok(())
    }

    fn teardown_with_cluster_exit(&self, cluster_exited: bool) -> Result<()> {
        if let Some(fixture) = self.0.lock().unwrap().take() {
            fixture.close(cluster_exited)?;
        }
        Ok(())
    }
}
