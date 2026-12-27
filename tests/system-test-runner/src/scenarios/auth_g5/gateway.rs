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

//! Keep the green FE, private catalog and clients live through the original blue exit.
use super::{clients::roster, deployment::Deployment, fixtures::Resources};
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result};
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner};
use std::fs;

pub(super) fn configure(d: &Deployment, cfg: &mut ScenarioLaunchConfig) -> Result<()> {
    let access = d.private.join("gateway-access.properties");
    fs::write(
        &access,
        format!(
            "access-control.name=file\nsecurity.config-file={}\nsecurity.refresh-period=1s\n",
            d.private.join("system.json").display()
        ),
    )?;
    cfg.config_overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "access-control.config-files",
        access.display().to_string(),
    );
    cfg.config_overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "http-server.process-forwarded",
        "ACCEPT",
    );
    Ok(())
}

pub(super) fn run(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    roster(cx.handle())?;
    let root = d.root.join("green-services");
    fs::create_dir(&root)?;
    let mut resources = Resources::register(&root, "green")?;
    let result = (|| {
        let green = resources.start(&root, false, cx.deadline())?;
        // The same users and public endpoint must work on both deployments.
        // Only the catalog, RPC secrets, node identities and data are independent.
        let mut cfg = d.launch()?;
        let separate = green.launch()?;
        for key in [
            "NR_REST_URI",
            "NR_WAREHOUSE",
            "NR_S3_ENDPOINT",
            "NR_S3_KEY",
            "NR_S3_SECRET",
        ] {
            cfg.child_environment
                .fe
                .insert(key.into(), separate.child_environment.fe[key].clone());
            cfg.child_environment
                .be
                .insert(key.into(), separate.child_environment.be[key].clone());
        }
        configure(d, &mut cfg)?;
        let mut peer = cx.launch_peer_cluster("green", cfg)?;
        let switch = (|| {
            d.record(&mut peer, "green")?;
            roster(&peer)?;
            d.invoke("gateway.py", &["switch"], cx.deadline())?;
            cx.shutdown()
                .context("drain blue after the final successful observation")?;
            roster(&peer)?;
            d.invoke("gateway.py", &["after"], cx.deadline())
        })();
        let close = peer.shutdown();
        fs::write(
            d.root.join("switch-exit.json"),
            serde_json::to_vec(
                &serde_json::json!({"switch":switch.is_ok(),"green_exit":close.is_ok()}),
            )?,
        )?;
        close.context("stop green cluster")?;
        switch
    })();
    resources.close(None)?;
    result?;
    cx.action("Verified routing and fresh JDBC samples on both sides of blue completion");
    Ok(())
}
