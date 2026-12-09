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

use crate::scenario::ScenarioObservation;
use std::{fs, path::Path, time::Duration};

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner};
use serde_json::{Value, json};

use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};

pub(super) struct NodeNames {
    pub(super) coordinator_conflict: bool,
}

const REQUIRED_BACKENDS: usize = 3;

const MATCHING: &str = "shared-installation";

impl Scenario for NodeNames {
    fn name(&self) -> &'static str {
        if self.coordinator_conflict {
            "membership/duplicate-coordinator-installation"
        } else {
            "membership/duplicate-worker-installations"
        }
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "worker.membership",
            secondary: &["catalog.listing", "role.configuration"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::DuringExecution(
                "process identities, installation name conflict and replacement recovery",
            ))
    }

    fn launch_config(&self, _root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        let other = if self.coordinator_conflict {
            RoleTarget::Fe
        } else {
            RoleTarget::Be(1)
        };
        for target in [RoleTarget::Be(0), other] {
            launch
                .config_overlay
                .set(target, RoleFile::Node, "node.id", MATCHING);
        }
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let deadline = context.deadline();
        let mut sql = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let launches = context.recheck_live_process_launch_identities()?;
        let first = launches[1].ready.as_ref().context("worker-0 READY")?;
        let second = launches[if self.coordinator_conflict { 0 } else { 2 }]
            .ready
            .as_ref()
            .context("second participant READY")?;
        ensure!(first.process_id != second.process_id);
        let both_workers = vec![false, false];
        let coordinator_worker = vec![false, true];
        let expected = if self.coordinator_conflict {
            coordinator_worker
        } else {
            both_workers
        };
        for statement in [
            "SELECT node_id, coordinator FROM system.runtime.nodes",
            "SELECT node_id, coordinator FROM system.runtime.nodes WHERE node_id = 'shared-installation'",
            "SELECT node_id, coordinator FROM system.runtime.nodes WHERE node_id IN ('shared-installation', 'cfg3i_missing')",
            "SELECT n.node_id, n.coordinator FROM system.runtime.nodes n JOIN (VALUES 'shared-installation') expected(node_id) ON n.node_id = expected.node_id",
        ] {
            let result = sql.execute(statement)?;
            let mut roles = Vec::new();
            for row in &result.rows {
                let [TrinoValue::Text(node), TrinoValue::Boolean(coordinator)] = row.as_slice()
                else {
                    anyhow::bail!("unexpected node row {row:?}");
                };
                if node == MATCHING {
                    roles.push(*coordinator);
                }
            }
            roles.sort_unstable();
            ensure!(
                roles == expected,
                "{statement}: duplicate node rows were changed: {:?}",
                result.rows
            );
        }
        ensure!(
            sql.execute(
                "SELECT node_id FROM system.runtime.nodes WHERE node_id = 'cfg3i_missing'"
            )?
            .rows
            .is_empty()
        );
        let before = workers(context, "with-conflict")?;
        let [conflict] = before["conflicts"]
            .as_array()
            .context("missing conflicts")?
            .as_slice()
        else {
            anyhow::bail!(
                "expected one installation conflict: {}",
                before["conflicts"]
            );
        };
        ensure!(conflict["node_id"] == MATCHING);
        let participants = conflict["participants"]
            .as_array()
            .context("missing participants")?;
        ensure!(participants.len() == 2);
        for (identity, coordinator) in [(first, false), (second, self.coordinator_conflict)] {
            let participant = participants
                .iter()
                .find(|entry| entry["process_id"] == identity.process_id)
                .context("conflict omitted original process")?;
            let role = if coordinator { "coordinator" } else { "worker" };
            ensure!(participant["role"] == role);
            if let Some(control) = &identity.control_endpoint {
                ensure!(participant["endpoints"]["control_rpc"] == json!([control.to_string()]));
                ensure!(
                    participant["endpoints"]["data_rpc"]
                        .as_array()
                        .is_some_and(|uris| uris.len() == 1)
                );
            } else {
                ensure!(
                    participant["endpoints"]["http_uri"]
                        .as_array()
                        .is_some_and(|uris| uris.len() == 1)
                );
            }
        }
        ensure!(context.handle().launched_worker_topology()?.len() == REQUIRED_BACKENDS);
        context.handle().begin_be_drain(0)?;
        context.handle().wait_be_exit_until(0, deadline)?;
        context
            .handle()
            .set_stopped_worker_node_id(0, "resolved-installation")?;
        context.handle().restart_be_until(0, deadline)?;
        let after = workers(context, "resolved")?;
        ensure!(
            after["conflicts"] == json!([]),
            "conflict survived a verified new process: {after}"
        );
        for name in [MATCHING, "resolved-installation"] {
            let query =
                format!("SELECT node_id FROM system.runtime.nodes WHERE node_id = '{name}'");
            ensure!(sql.execute(query)?.rows == [vec![TrinoValue::Text(name.to_owned())]]);
        }
        Ok(())
    }
}

fn workers(context: &mut ScenarioContext, phase: &str) -> Result<Value> {
    let timeout = context
        .remaining("read exact worker snapshot")?
        .min(Duration::from_secs(1));
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/workers", timeout)?;
    fs::write(
        context
            .scenario_root()
            .join(format!("node-names-{phase}.json")),
        &response.body,
    )?;
    ensure!(response.status == 200);
    let body: Value = serde_json::from_str(&response.body)?;
    ensure!(body["schema_version"] == 4);
    Ok(body)
}
