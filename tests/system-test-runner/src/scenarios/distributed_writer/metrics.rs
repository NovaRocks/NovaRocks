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

//! Capture complete responses from the writer's original BE processes.

use std::fs;

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::process_resources::ProcessLaunchIdentity;
use reqwest::Method;
use serde::Serialize;
use serde_json::{Value, json};

use crate::actors::sql::SqlSession;
use crate::actors::trino_protocol::{RawResponse, TrinoClient};
use crate::scenario::ScenarioContext;

use super::{WARMUP_CATALOGS, WRITER_TOTALS, WriteCounters};

const OPEN_METRICS: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";
const PROMETHEUS: &str = "text/plain; version=0.0.4";

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct BackendIdentity {
    index: usize,
    worker_process_id: String,
    build_identity: String,
    launch: ProcessLaunchIdentity,
}

pub(super) fn warmup(
    context: &mut ScenarioContext,
    control: &mut SqlSession,
    schema: &str,
) -> Result<()> {
    let root = context.scenario_root().join("writer-scrapes");
    fs::create_dir(&root).context("create exclusive writer scrape artifact directory")?;

    for (index, catalog) in WARMUP_CATALOGS.iter().enumerate() {
        let port = context.handle().runtime().be[index].http;
        let actor = TrinoClient::new(
            port,
            context.sql_user(),
            context.deadline(),
            &root.join("warmup").join(format!("be-{index}")),
        )?;
        if has_writer_baseline(&actor)? {
            continue;
        }

        // The catalog occurs on this BE only. Use a real write through it
        // to establish exactly this process's cumulative series.
        let table = format!("{catalog}.{schema}.warmup");
        context.action(format!(
            "write through the catalog installed only on BE[{index}]"
        ));
        control.execute(format!("CREATE SCHEMA {catalog}.{schema}"))?;
        control.execute(format!("CREATE TABLE {table} (v BIGINT)"))?;
        control.execute(format!("INSERT INTO {table} VALUES (1)"))?;
        ensure!(
            has_writer_baseline(&actor)?,
            "BE[{index}] did not publish its writer counters after writing through {catalog}"
        );
    }
    Ok(())
}

fn has_writer_baseline(actor: &TrinoClient) -> Result<bool> {
    let response = actor.get(&format!("{}/metrics?type=json", actor.base()))?;
    verify_headers(&response, "application/json")?;
    let body = response.json()?;
    Ok(writer_value(&body, "rows")?.is_some_and(|rows| rows > 0.0)
        && writer_value(&body, "commit_fragments")?.is_some_and(|fragments| fragments > 0.0))
}

pub(super) fn capture(
    context: &mut ScenarioContext,
    phase: &str,
    totals: &[WriteCounters],
) -> Result<Vec<BackendIdentity>> {
    let root = context.scenario_root().join("writer-scrapes").join(phase);
    fs::create_dir(&root).with_context(|| format!("create {phase} scrape directory"))?;
    let launches = context.recheck_live_process_launch_identities()?;
    let topology = context.handle().launched_worker_topology()?;
    let ports = context.handle().runtime().be.clone();

    ensure!(
        launches.len() == totals.len() + 1
            && topology.len() == totals.len()
            && ports.len() == totals.len(),
        "writer scrapes do not cover the launched BE set"
    );
    let mut identities = Vec::new();
    for (index, expected) in totals.iter().enumerate() {
        let launch = &launches[index + 1];
        let ready = launch.ready.as_ref().context("BE has no ready identity")?;
        ensure!(
            ready.http_port == Some(ports[index].http),
            "BE[{index}] scrape port does not match its original launch"
        );
        let identity = BackendIdentity {
            index,
            worker_process_id: topology[index].verified_process_id()?.to_string(),
            build_identity: topology[index]
                .build_identity
                .clone()
                .context("eligible backend has no build identity")?,
            launch: launch.clone(),
        };
        let directory = root.join(format!("be-{index}"));
        fs::create_dir(&directory)?;
        fs::write(
            directory.join("process.json"),
            serde_json::to_vec_pretty(&identity)?,
        )?;

        let actor = |artifact: &str| -> Result<TrinoClient> {
            TrinoClient::new(
                ready.http_port.context("worker HTTP is not enabled")?,
                context.sql_user(),
                context.deadline(),
                &directory.join(artifact),
            )
        };
        let info_actor = actor("info")?;
        let info = info_actor.get(&format!("{}/v1/info", info_actor.base()))?;
        let body = info.assert_success()?;
        ensure!(
            body["nodeId"].as_str() == Some(ready.installation_node_id.as_str())
                && body["environment"].as_str() == Some(ready.environment.as_str())
                && body["coordinator"].as_bool() == Some(false)
                && body["starting"].as_bool() == Some(false)
                && body["state"].as_str() == Some("ACTIVE")
                && body["nodeVersion"]["version"]
                    .as_str()
                    .is_some_and(|version| !version.is_empty()),
            "BE[{index}] management address did not report the active launch identity"
        );

        scrape(&actor("openmetrics")?, "/metrics", &[], OPEN_METRICS)?;
        scrape(
            &actor("prometheus")?,
            "/metrics",
            &[("accept", PROMETHEUS)],
            PROMETHEUS,
        )?;
        let json = scrape(
            &actor("json")?,
            "/metrics?type=json",
            &[("accept", OPEN_METRICS)],
            "application/json",
        )?
        .json()?;
        ensure!(
            writer_value(&json, "rows")? == Some(expected.rows)
                && writer_value(&json, "commit_fragments")? == Some(expected.commit_fragments)
                && expected.rows > 0.0
                && expected.commit_fragments > 0.0,
            "BE[{index}] JSON writer totals no longer agree with the same-phase legacy observation"
        );
        identities.push(identity);
    }
    ensure!(
        context.recheck_live_process_launch_identities()? == launches,
        "a process was replaced while scraping writer counters"
    );
    Ok(identities)
}

fn scrape(
    actor: &TrinoClient,
    path: &str,
    request_headers: &[(&str, &str)],
    content_type: &str,
) -> Result<RawResponse> {
    let response = actor.request(
        Method::GET,
        &format!("{}{path}", actor.base()),
        None,
        request_headers,
    )?;
    verify_headers(&response, content_type)?;
    Ok(response)
}

fn verify_headers(response: &RawResponse, content_type: &str) -> Result<()> {
    ensure!(
        response.status == 200,
        "metrics HTTP status {}",
        response.status
    );
    ensure!(
        response
            .headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            == Some(content_type),
        "metrics response has unexpected content type, expected {content_type}"
    );
    ensure!(
        response
            .headers
            .get_all("vary")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().eq_ignore_ascii_case("accept")),
        "metrics response did not advertise Vary: Accept"
    );
    Ok(())
}

fn writer_value(body: &Value, unit: &str) -> Result<Option<f64>> {
    let tags = json!({"metric": WRITER_TOTALS, "unit": unit});
    let mut matching = body
        .as_array()
        .context("metrics JSON must contain the existing array")?
        .iter()
        .filter(|row| row.get("tags") == Some(&tags));
    let value = matching
        .next()
        .map(|row| {
            row.get("value")
                .and_then(Value::as_f64)
                .context("writer metric value must be a JSON number")
        })
        .transpose()?;
    ensure!(
        matching.next().is_none(),
        "duplicate writer metric for unit={unit}"
    );
    Ok(value)
}
