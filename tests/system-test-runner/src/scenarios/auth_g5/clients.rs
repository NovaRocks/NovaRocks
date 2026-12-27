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

//! All peer modes keep the scenario clock, private catalog and original server.
use super::deployment::Deployment;
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessCluster, PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture, TestClusterOwner,
};

pub(super) const BOTH: [RoleTarget; 2] = [RoleTarget::Fe, RoleTarget::AllBe];

pub(super) fn dual(d: &Deployment, allow: Option<bool>) -> Result<ScenarioLaunchConfig> {
    let mut cfg = d.launch()?;
    cfg.rpc_trust_fixture =
        RpcTrustFixture::automatic_encoded_ip().with_primary(PrimaryFixture::PasswordHttps {
            user: "monitor".into(),
            password_file: d.private.join("monitor.password"),
            dual: true,
        });
    for role in BOTH {
        cfg.config_overlay
            .set(role, RoleFile::Config, "http-server.http.enabled", "true");
        let key = "http-server.authentication.allow-insecure-over-http";
        match allow {
            Some(value) => cfg
                .config_overlay
                .set(role, RoleFile::Config, key, value.to_string()),
            None => cfg.config_overlay.delete(role, RoleFile::Config, key),
        }
    }
    Ok(cfg)
}

pub(super) fn peer(
    cx: &ScenarioContext,
    d: &Deployment,
    name: &str,
    cfg: ScenarioLaunchConfig,
    run: impl FnOnce(&mut CrossProcessCluster) -> Result<()>,
) -> Result<()> {
    let mut cluster = cx.launch_peer_cluster(name, cfg)?;
    let outcome = d
        .record(&mut cluster, name)
        .and_then(|()| run(&mut cluster));
    let closed = cluster.shutdown();
    std::fs::write(
        d.root.join(format!("{name}-outcome.json")),
        serde_json::to_vec(
            &serde_json::json!({"probe":outcome.is_ok(),"shutdown":closed.is_ok()}),
        )?,
    )?;
    closed.with_context(|| format!("close {name}"))?;
    outcome.with_context(|| format!("check {name}"))
}

pub(super) fn roster(cluster: &CrossProcessCluster) -> Result<()> {
    let workers = cluster.coordinator_worker_topology()?;
    ensure!(
        workers.len() == 3
            && workers.iter().all(|w| w.is_eligible_live()
                && w.process_id.as_deref() == Some(w.last_announcer_process_id.as_str())),
        "expected three live announcing workers"
    );
    Ok(())
}
