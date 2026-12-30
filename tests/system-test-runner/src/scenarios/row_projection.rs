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

//! Verify the public layout across pages and the lifetime of a cancelled projection.
use super::connector::with_cleanup;
use super::mv_uea7::{ManagedMvRestFixture, require_preconfigured_catalog};
use super::query_output::{observe_statement, read_typed_pages, require_three_backends};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use crate::actors::sql::{self, SqlSession};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::{
    EXCHANGE_SNAPSHOT, EXCHANGE_SOURCE_HANDOFF, ObservationAction,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

const CATALOG: &str = "row_projection";
const TABLE: &str = "row_projection.fixture.profiles";
const BATCHES: i64 = 4096;
const COMPLETE: &str = "SELECT batch, p.profile.* AS (id,name), row_number() OVER (PARTITION BY batch ORDER BY seq) AS rn, rpad('',256,'x') AS payload FROM row_projection.fixture.profiles p ORDER BY 1,4";
const CANCEL: &str = "SELECT p.profile.* AS (id,name), rpad('', 12288, CAST(batch AS varchar)) AS payload FROM row_projection.fixture.profiles p";

#[derive(Default)]
pub(super) struct RowProjection {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
    intent: SqlIntentOwner,
    observe: AtomicBool,
}

impl Scenario for RowProjection {
    fn name(&self) -> &'static str {
        "projection/row-expansion"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "projection",
            secondary: &["query.cancel"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateStockRest)
            .with_environment(super::declarations::DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "Exchange receivers and cancelled projection lifecycle on the fault-scenario profile",
            ))
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let (rest, launch) = ManagedMvRestFixture::start_stock(root, CATALOG, deadline)?;
        *self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("ROW fixture lock poisoned"))? = Some(rest);
        Ok(launch)
    }
    fn configure_launch_profile(&self, profile: LaunchProfile) {
        self.observe
            .store(profile == LaunchProfile::FaultScenario, Ordering::Relaxed);
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        if !self.observe.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let specs = [COMPLETE, CANCEL]
            .into_iter()
            .map(|sql| StatementSpec {
                sql: sql.into(),
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|index| (index, ObservationAction::ExchangeSnapshot.as_str(), None))
                    .collect(),
            })
            .collect();
        Ok(Some(self.intent.freeze(
            specs,
            &[],
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let deadline = context.deadline();
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("missing projection resource baseline")?;
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        require_preconfigured_catalog(&mut session, CATALOG, deadline)?;
        session.execute("CREATE SCHEMA row_projection.fixture")?;
        let result = (|| -> Result<()> {
            session.execute(format!(
                "CREATE TABLE {TABLE} (batch bigint,seq integer,profile row(id integer,name varchar))"
            ))?;
            // Each batch is split across three independently committed sets of files.
            for (seq, profile) in [(1, "ROW(1,'Alice')"), (2, "NULL"), (3, "ROW(3,NULL)")] {
                let insert = format!(
                    "INSERT INTO {TABLE} SELECT sequential_number,{seq},\
                     CAST({profile} AS ROW(id integer,name varchar)) FROM TABLE(sequence(1,{BATCHES}))"
                );
                sql::expect_update_count(&session.execute(insert)?, BATCHES as u64)?;
            }
            let client = TrinoClient::new(
                context.trino_port(),
                context.sql_user(),
                deadline,
                &context.scenario_root().join("completed"),
            )?;
            let observe = self.observe.load(Ordering::Relaxed);
            let selected = observe.then(|| self.intent.take(0)).transpose()?;
            let pages = if let Some(statement) = &selected {
                observe_statement(context, &client, statement, COMPLETE)?
            } else {
                client.execute(COMPLETE)?
            };
            let (columns, rows) = read_typed_pages(&pages, "ROW projection")?;
            let names = columns
                .as_array()
                .context("missing projection columns")?
                .iter()
                .map(|c| c["name"].as_str().unwrap_or_default())
                .collect::<Vec<_>>();
            ensure!(
                names == ["batch", "ID", "NAME", "rn", "payload"],
                "unexpected projection layout: {columns}"
            );
            let mut data_pages = 0;
            for page in &pages {
                if page.json()?["data"]
                    .as_array()
                    .is_some_and(|rows| !rows.is_empty())
                {
                    data_pages += 1;
                }
            }
            ensure!(
                data_pages > 1 && rows.len() == 3 * BATCHES as usize,
                "expected all batches across result pages"
            );
            let payload = "x".repeat(256);
            for (i, row) in rows.iter().enumerate() {
                let seq = i % 3 + 1;
                let id = if seq == 2 { Value::Null } else { json!(seq) };
                let name = if seq == 1 {
                    json!("Alice")
                } else {
                    Value::Null
                };
                ensure!(
                    *row == json!([i / 3 + 1, id, name, seq, payload]),
                    "invalid ROW at {i}: {row}"
                );
            }
            if let Some(statement) = selected {
                verify_receivers(context, &statement)?;
            }
            let client = TrinoClient::new(
                context.trino_port(),
                context.sql_user(),
                deadline,
                &context.scenario_root().join("cancelled"),
            )?;
            cancel(
                context,
                &client,
                observe.then(|| self.intent.take(1)).transpose()?,
            )
        })();
        let cleanup = session
            .execute("DROP SCHEMA row_projection.fixture CASCADE")
            .map(|_| ())
            .context("drop projection fixture schema");
        with_cleanup(
            with_cleanup(result, cleanup),
            context
                .handle()
                .await_query_execution_resource_convergence(&baseline, deadline),
        )
    }
    fn teardown(&self) -> Result<()> {
        if let Some(mut fixture) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("ROW fixture lock poisoned"))?
            .take()
        {
            fixture.shutdown()?;
        }
        Ok(())
    }
}

fn verify_receivers(context: &mut ScenarioContext, selected: &SelectedStatement) -> Result<()> {
    let mut sources = BTreeSet::new();
    let mut receivers = BTreeSet::new();
    let handle = context.handle();
    for i in 0..handle.be_count() {
        let Some(binding) = handle.selected_execution_observation_binding(
            i,
            ObservationAction::ExchangeSnapshot.as_str(),
            &selected.token,
            None,
        )?
        else {
            continue;
        };
        let id = format!(
            "{}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        let log = handle.be_current_log_contents(i)?;
        for record in super::observation_records::records(&log, &[EXCHANGE_SNAPSHOT]) {
            if record["event"] == EXCHANGE_SOURCE_HANDOFF
                && record["execution_id"] == id
                && record["destination"] == binding.worker_process_id
                && super::observation_records::num(&record, "rows")? > 0
            {
                sources.insert(
                    record["source"]
                        .as_str()
                        .context("missing exchange source")?
                        .to_owned(),
                );
                receivers.insert(binding.worker_process_id.clone());
            }
        }
    }
    std::fs::write(
        context.scenario_root().join("receivers.json"),
        serde_json::to_vec(&json!({"sources":sources,"receivers":receivers}))?,
    )?;
    ensure!(
        sources.len() > 1 && receivers.len() > 1,
        "ROW exchange did not span workers"
    );
    Ok(())
}

fn cancel(
    context: &mut ScenarioContext,
    client: &TrinoClient,
    selected: Option<SelectedStatement>,
) -> Result<()> {
    let initial = client.submit(CANCEL)?;
    let mut next = initial
        .next_uri()?
        .context("no cancellation continuation")?;
    let result = (|| -> Result<()> {
        let body = initial.json()?;
        let id = body["id"].as_str().context("missing statement ID")?;
        let observation = selected
            .map(|s| s.arm_client_query(context, id, CANCEL))
            .transpose()?;
        let mut cancelled = false;
        loop {
            let response = client.get(&next)?;
            let page = response.json()?;
            ensure!(
                page["id"] == id,
                "projection continuation changed statement"
            );
            let Some(uri) = response.next_uri()? else {
                ensure!(
                    cancelled
                        && page["error"]["errorName"] == "USER_CANCELED"
                        && page["error"]["errorCode"] == 3,
                    "unexpected projection terminal page: {page}"
                );
                break;
            };
            next = uri;
            if !cancelled && page["data"].as_array().is_some_and(|rows| !rows.is_empty()) {
                ensure!(
                    client.delete(&next)?.status == 204,
                    "failed to cancel projection"
                );
                cancelled = true;
            }
        }
        if let Some(observation) = observation {
            let deadline = context.deadline();
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
            ensure!(
                terminal.worker_node_executions_converged,
                "cancelled projection retained worker tasks"
            );
        }
        Ok(())
    })();
    if result.is_err() {
        return with_cleanup(result, client.delete(&next).map(|_| ()));
    }
    result
}
