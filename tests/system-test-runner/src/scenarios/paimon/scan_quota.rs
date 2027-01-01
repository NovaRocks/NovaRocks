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

//! Isolate the metered read. A subsequent constant query, with unused
//! concurrency slots, must wait for scan credit to recover.
use super::*;
use crate::{
    actors::trino_protocol::TrinoClient,
    scenarios::{
        query_concurrency as groups,
        trino_protocol::{query_observation::with_original_query, success},
    },
};

const CONFIG: &str = r#"{
    "physicalDataScanQuotaPeriod":"1s",
    "rootGroups":[
        {"name":"meter","hardConcurrencyLimit":2,"maxQueued":1,"hardPhysicalDataScanLimit":"8kB"},
        {"name":"control","hardConcurrencyLimit":2,"maxQueued":1}
    ],
    "selectors":[{"source":"paimon_meter","group":"meter"},{"group":"control"}]
}"#;

pub(super) fn template(root: &Path) -> Result<PathBuf> {
    groups::quota_template(root, CONFIG)
}
pub(super) fn verify(context: &mut ScenarioContext) -> Result<()> {
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("quota"),
    )?;
    let meter = actor.with_session(&[("x-trino-source", "paimon_meter")]);
    success(&meter, "SELECT 1")?;
    success(
        &meter,
        "SELECT sum(id) FROM paimon_cancel.fixture.split_scale",
    )?;
    with_original_query(&meter, "SELECT 2", |query| {
        let status = groups::await_metered(query, "Paimon quota successor", context.deadline())?;
        ensure!(
            status["state"] == "QUEUED",
            "scan quota did not block successor"
        );
        success(&actor, "SELECT 3")?;
        let mut seen = false;
        while query.open {
            let v = query.get(&meter)?.assert_success()?;
            ensure!(
                v["id"] == query.id && v.get("error").is_none(),
                "quota successor failed"
            );
            if let Some(data) = v.get("data") {
                ensure!(
                    !seen && data == &serde_json::json!([[2]]),
                    "wrong quota successor page"
                );
                seen = true;
            }
        }
        ensure!(seen, "missing quota successor answer");
        Ok(())
    })
}
