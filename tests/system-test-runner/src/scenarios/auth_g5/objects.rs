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

use super::{deployment::Deployment, lake};
use crate::scenario::ScenarioContext;
use crate::scenarios::mv_recovery::control_plan::with_cleanup;
use anyhow::Result;
use serde_json::json;
use std::fs;

pub(super) fn run(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    let spark = d.rest.rest_fixture()?.runtime_env_file()?;
    fs::write(
        d.private.join("spark"),
        spark.as_os_str().as_encoded_bytes(),
    )?;
    lake::compare(cx, d, "objects")?;
    // Start a second cluster from the unmodified template. Its policy files
    // are separate so the live cluster does not take part in this observation.
    let mut cfg = d.launch()?;
    let grants = json!({"tables":[{"schema":"g5_probe","user":"gateway_monitor",
        "table":"rules","privileges":["SELECT"]}]});
    let mut system = grants.clone();
    system["system_information"] = json!([{"user":"monitor","allow":["read"]}]);
    for (key, file, policy) in [
        ("NR_SYSTEM_RULES", "fixed-system.json", system),
        ("NR_LAKE_RULES", "fixed-lake.json", grants),
    ] {
        let path = d.private.join(file);
        fs::write(&path, serde_json::to_vec(&policy)?)?;
        for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
            env.insert(key.into(), path.display().to_string());
        }
    }
    let mut cluster = cx.launch_peer_cluster("fixed", cfg)?;
    let fixed = d
        .record(&mut cluster, "fixed")
        .and_then(|()| d.invoke("lake.py", &["fixed", "fixed"], cx.deadline()));
    with_cleanup(fixed, cluster.shutdown())
}
