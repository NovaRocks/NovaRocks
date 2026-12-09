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

//! Process-boundary drain and same-program backend replacement.

use super::super::exchange_flow::metric;
use super::REQUIRED_BACKENDS;
use crate::actors::sql::{self, SqlSession};
use crate::scenario::ScenarioObservation;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner, WorkerTopologyRow};
use serde_json::{Value, json};
use std::{fs, thread, time::Duration};

pub(super) struct DrainAndReplacement;

const QUERY: &str = "SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2) t ORDER BY v";
const REPLACEMENT: usize = 2;
const TASKS_CREATED: &str = "novarocks_task_execution_tasks_created_total";

impl Scenario for DrainAndReplacement {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("worker.membership")
    }

    fn name(&self) -> &'static str {
        "membership/drain-and-replacement"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::DuringExecution(
                "worker drain, replacement identity and readiness",
            ))
    }

    fn launch_config(&self, _root: &std::path::Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        launch.config_overlay.set(
            RoleTarget::Be(REPLACEMENT),
            RoleFile::Node,
            "node.id",
            "worker-west",
        );
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "drain and replacement requires exactly three BE processes"
        );
        let initial = context.handle().launched_worker_topology()?;
        let original = &initial[REPLACEMENT];
        ensure!(original.node_id.as_deref() == Some("worker-west"));
        require_one_west_row(context)?;
        require_readiness(context, "initial", 200)?;
        write_topology(context, "initial", &initial)?;
        let deadline = context.deadline();
        for index in 0..REQUIRED_BACKENDS {
            context.handle().begin_be_drain(index)?;
        }
        for index in 0..REQUIRED_BACKENDS {
            context.handle().wait_be_exit_until(index, deadline)?;
            context.action(format!("observed successful exit of original BE[{index}]"));
        }

        let drained = wait_for_eligible_count(context, 0)?;
        write_topology(context, "drained", &drained)?;
        require_readiness(context, "drained", 503)?;

        context.handle().restart_be_until(REPLACEMENT, deadline)?;
        let replaced = wait_for_eligible_count(context, 1)?;
        let successor = replaced
            .iter()
            .find(|row| row.is_eligible_live())
            .context("replacement topology omitted its sole eligible BE")?;
        ensure!(
            successor.grpc_port == original.grpc_port
                && successor.process_id != original.process_id
                && successor.node_id == original.node_id
                && successor.node_version == original.node_version,
            "replacement did not publish a new process at the original endpoint: {successor:?}"
        );
        write_topology(context, "replaced", &replaced)?;
        require_readiness(context, "replaced", 200)?;
        require_one_west_row(context)?;
        let management = context
            .handle()
            .coordinator_management_get("/novarocks/v1/workers", Duration::from_secs(1))?;
        let body: Value = serde_json::from_str(&management.body)?;
        ensure!(
            management.status == 200
                && body["schema_version"] == 4
                && body["conflicts"] == json!([]),
            "the retired process appeared as a name conflict: {body}"
        );

        let initial_metrics = context.handle().worker_metrics_text(REPLACEMENT)?;
        let tasks_before = metric(&initial_metrics, TASKS_CREATED, None)?;
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let result = session
            .execute(QUERY)
            .context("run SQL on the replacement BE")?;
        let rows = sql::integer_column(&result)?;
        let final_metrics = context.handle().worker_metrics_text(REPLACEMENT)?;
        let tasks_after = metric(&final_metrics, TASKS_CREATED, None)?;
        let final_topology = context.handle().coordinator_worker_topology()?;
        let final_successor = final_topology
            .iter()
            .find(|row| row.process_id == successor.process_id)
            .context("management omitted the SQL query's replacement process")?;
        fs::write(
            context
                .scenario_root()
                .join("membership-replacement-query.json"),
            serde_json::to_vec_pretty(&json!({
                "query_id": result.query_id,
                "rows": rows,
                "worker_process_id": successor.process_id,
                "tasks_created_before": tasks_before,
                "tasks_created_after": tasks_after,
            }))?,
        )?;
        ensure!(
            !result.query_id.is_empty()
                && rows == [1, 2]
                && final_successor.is_eligible_live()
                && tasks_after > tasks_before,
            "SQL did not complete on the replacement process: query={} rows={rows:?} process={final_successor:?}",
            result.query_id
        );
        context.action("distributed SQL completed using the only eligible replacement process");
        Ok(())
    }
}

fn require_one_west_row(context: &ScenarioContext) -> Result<()> {
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let result = session.execute(
        "SELECT node_id, coordinator FROM system.runtime.nodes WHERE node_id = 'worker-west'",
    )?;
    ensure!(
        result.rows.as_slice()
            == [vec![
                sql::TrinoValue::Text("worker-west".to_owned()),
                sql::TrinoValue::Boolean(false)
            ]],
        "installation worker-west was not observable as exactly one worker: {:?}",
        result.rows
    );
    Ok(())
}

fn wait_for_eligible_count(
    context: &mut ScenarioContext,
    expected: usize,
) -> Result<Vec<WorkerTopologyRow>> {
    loop {
        context.remaining("read the current eligible BE count")?;
        let rows = context.handle().coordinator_worker_topology()?;
        let actual = rows.iter().filter(|row| row.is_eligible_live()).count();
        if actual == expected {
            return Ok(rows);
        }
        let remaining = context
            .remaining("wait for the expected eligible BE count")
            .with_context(|| format!("expected {expected} eligible backends, observed {rows:?}"))?;
        thread::sleep(remaining.min(Duration::from_millis(100)));
    }
}

pub(super) fn require_readiness(
    context: &mut ScenarioContext,
    phase: &str,
    expected_cluster_status: u16,
) -> Result<()> {
    let mut observed = serde_json::Map::new();
    let probes = [
        ("/readyz", 200),
        ("/cluster-readyz", expected_cluster_status),
    ];
    for (path, _) in probes {
        let timeout = context.remaining(path)?.min(Duration::from_secs(1));
        let response = context.handle().coordinator_management_get(path, timeout)?;
        observed.insert(
            path.into(),
            json!({"status": response.status, "body": response.body}),
        );
    }
    let document = Value::Object(observed);
    fs::write(
        context
            .scenario_root()
            .join(format!("membership-{phase}-readiness.json")),
        serde_json::to_vec_pretty(&document)?,
    )?;
    for (path, expected) in probes {
        ensure!(
            document[path]["status"] == expected,
            "{phase}: {path} returned {} instead of {expected}: {}",
            document[path]["status"],
            document[path]["body"]
        );
    }
    Ok(())
}

fn write_topology(
    context: &ScenarioContext,
    phase: &str,
    rows: &[WorkerTopologyRow],
) -> Result<()> {
    let rows = rows
        .iter()
        .map(|row| {
            json!({
            "process_id": row.process_id,
            "grpc_port": row.grpc_port,
            "eligible": row.is_eligible_live(),
            "node_version": row.node_version,
            "version_status": row.version_status,
            })
        })
        .collect::<Vec<_>>();
    fs::write(
        context
            .scenario_root()
            .join(format!("membership-{phase}-topology.json")),
        serde_json::to_vec_pretty(&json!({"backends": rows}))?,
    )?;
    Ok(())
}
