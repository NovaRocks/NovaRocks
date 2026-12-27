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

use super::{
    clients::{dual, peer},
    deployment::Deployment,
};
use crate::scenario::ScenarioContext;
use anyhow::Result;
use novarocks_cluster_harness::{RoleFile, RoleTarget};

pub(super) fn run(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    let verify = |name: &str| d.invoke("edge.py", &[name], cx.deadline());
    verify("primary")?;
    for (name, mode) in [("ignore", "IGNORE"), ("accept", "ACCEPT")] {
        let mut cfg = dual(d, Some(false))?;
        cfg.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "http-server.process-forwarded",
            mode,
        );
        peer(cx, d, name, cfg, |_| verify(name))?;
    }
    cx.action("Verified forwarding policies, TLS edge prefix, history, paging, heartbeats and cancellation");
    Ok(())
}
