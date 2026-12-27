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

//! A private table supplies the same nonconstant wide input to the two frames.
use super::*;
use crate::scenarios::declarations::PRIVATE_REST;
use novarocks_execution_types::local_memory::{LocalMemoryConsumer, LocalMemoryConsumers};

const WIDTH: usize = 8192;
const ROWS: usize = 12288;
const PER_NODE: u64 = 48 * 1024 * 1024;

fn read(frame: &str) -> String {
    format!(
        "WITH SESSION novarocks_pipeline_dop=1, query_max_memory_per_node='{PER_NODE}B' \
        SELECT payload FROM (SELECT payload,count(*) OVER ({frame}) AS n \
        FROM window_retention.fixture.samples) s WHERE n > 0"
    )
}

#[derive(Default)]
pub(super) struct WindowRetention {
    intent: SqlIntentOwner,
}

impl Scenario for WindowRetention {
    fn name(&self) -> &'static str {
        "execution-failure/window-retention"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "window",
            secondary: &["query.memory"],
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn memory_trial_inputs(&self) -> Result<Vec<(&'static str, u64)>> {
        Ok(vec![
            ("window payload", (ROWS * WIDTH) as u64),
            ("per-node query limit", PER_NODE),
        ])
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Compare the two original frames and retain query, attempt, Worker and Task evidence for the memory failure",
            ))
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == BACKENDS,
            "window retention requires 1FE+3BE"
        );
        Ok(Some(self.intent.freeze(
            vec![
                observed_statement(&read("")),
                observed_statement(NEXT_SQL),
                observed_statement(INDEPENDENT_SQL),
            ],
            &[],
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = crate::scenarios::connector::create_warehouse(context, "window-retention")?;
        crate::scenarios::connector::create_catalog(&mut session, "window_retention", &warehouse)?;
        session.execute("CREATE SCHEMA window_retention.fixture")?;
        session
            .execute("CREATE TABLE window_retention.fixture.samples (k BIGINT,payload VARCHAR)")?;
        // Independent files let the control release previous pages. Both
        // statements must read the real column, including its varying suffix.
        for start in (1..=ROWS).step_by(512) {
            let end = start + 511;
            session.execute(format!("INSERT INTO window_retention.fixture.samples \
                SELECT i,lpad(CAST(i AS VARCHAR),{WIDTH},'0') FROM TABLE(sequence({start},{end})) t(i)"))?;
        }
        crate::scenarios::warm_memory(
            context,
            "window_retention.fixture.samples",
            "k",
            ROWS as i64,
        )?;
        let prefix = read("ROWS UNBOUNDED PRECEDING");
        for (name, sql) in [("prefix", prefix.clone()), ("partition", read(""))] {
            let explanation = session.execute(format!("EXPLAIN {sql}"))?;
            let lines = explanation
                .rows
                .iter()
                .map(|row| match row.as_slice() {
                    [TrinoValue::Text(line)] => Ok(line.as_str()),
                    _ => anyhow::bail!("invalid window plan row: {row:?}"),
                })
                .collect::<Result<Vec<_>>>()?;
            write_artifact(
                context,
                &format!("window-{name}-plan.json"),
                &json!({"sql":sql,"plan":lines,"query_id":explanation.query_id}),
            )?;
            let plan = lines.join("\n");
            ensure!(
                plan.contains("WINDOW [") && !plan.contains("SORT BY ["),
                "expected a window over unsorted input: {plan}"
            );
        }
        let baseline = resource_snapshot(context)?;
        {
            let output = session.execute(&prefix)?;
            check_payload_columns(&output.columns)?;
            ensure!(output.rows.len() == ROWS, "prefix count changed");
            let mut seen = vec![false; ROWS];
            for row in &output.rows {
                let [TrinoValue::Text(payload)] = row.as_slice() else {
                    anyhow::bail!("missing window payload")
                };
                let k = payload.parse::<usize>()?;
                ensure!(
                    payload.len() == WIDTH && (1..=ROWS).contains(&k) && !seen[k - 1],
                    "invalid prefix payload"
                );
                seen[k - 1] = true;
            }
            write_artifact(
                context,
                "window-prefix.json",
                &json!({"query_id":output.query_id,"rows":ROWS,"width":WIDTH,"limit":PER_NODE}),
            )?;
        }
        await_resource_convergence(context, &baseline)?;
        run_rejection_policy(
            context,
            &self.intent,
            FailureClass::Resource,
            assert_window_failure,
        )
    }
}

fn assert_window_failure(terminal: &QueryLifecycleStructuredSnapshot) -> Result<()> {
    assert_query_memory_per_node_terminal(terminal, PER_NODE)?;
    let Some(QueryLifecycleFailureSite::Task {
        identity,
        phase: novarocks_execution_types::TaskFailurePhase::Execution,
    }) = terminal.failure_site.as_ref()
    else {
        anyhow::bail!("window memory failure did not identify the originating execution Task");
    };
    let original = identity.query_execution_id();
    let expected = format!(
        "{}:{}:{}",
        original.query_id().high(),
        original.query_id().low(),
        original.attempt_id().get()
    );
    ensure!(
        terminal.execution_id.as_deref() == Some(expected.as_str()),
        "window failure belongs to a different execution: {identity:?}"
    );
    let consumers = LocalMemoryConsumers::decode(
        terminal
            .failure_detail
            .as_deref()
            .context("missing local memory detail")?,
    )
    .context("invalid memory consumer list")?;
    ensure!(
        consumers
            .iter()
            .any(|c| c.consumer == LocalMemoryConsumer::Named("WindowOperator") && c.bytes > 0),
        "the failure has no evidence of retained window storage: {consumers:?}"
    );
    Ok(())
}
