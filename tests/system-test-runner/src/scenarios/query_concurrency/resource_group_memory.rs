// SPDX-License-Identifier: Apache-2.0

//! Only the two input projections are gated. Under memory pressure the
//! successor must start before the original query can finish.

mod client;
mod evidence;
mod fixture;

use super::{
    REQUIRED_BACKENDS, Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures,
    ScenarioLaunchConfig, ScenarioObservation, SqlIntentOwner, SqlSession, await_convergence,
    await_resource_convergence, file_resource_groups, node_execution, query_resources,
    require_three_backends,
};
use crate::actors::trino_protocol::TrinoClient;
use crate::failures::{self, Source};
use crate::scenario::{ScenarioFixture, definition_input};
use crate::scenarios::sql_execution_controls::MemorySchedule;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{TestClusterOwner, test_sessions::ClusterTestSessionPlan};
use novarocks_dev_controls::memory::{MemoryPoint, TaskHold};
use novarocks_test_functional_catalog::InputKind;
use std::{path::Path, sync::Mutex, time::Instant};

const HOLDER: &str = "WITH SESSION novarocks_pipeline_dop = 1 SELECT sum(hits) FROM (SELECT count(*) AS hits FROM memory_a.ns.input GROUP BY strpos(payload, 'x') UNION ALL SELECT count(*) AS hits FROM memory_b.ns.input GROUP BY regexp_count(rpad('', width, 'a'), 'a+')) parts";
const FIRST: &str = "SELECT sum(length(payload)) FROM memory_a.ns.input";
const SECOND: &str = "SELECT sum(width) FROM memory_b.ns.input";
const ROWS: u64 = 1024;
const LIMIT: u64 = 1 << 20;
const CLOSE: &str = "connector-read-reader-close-hold";
const HOLD: &str = "task-memory-hold";

#[derive(Default)]
pub(super) struct ResourceGroupMemory {
    intent: SqlIntentOwner,
    fixture: Mutex<Option<fixture::Fixture>>,
}

impl Scenario for ResourceGroupMemory {
    fn name(&self) -> &'static str {
        "query-concurrency/resource-group-memory"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.admission",
            secondary: &[
                "role.configuration",
                "query.result",
                "task.lifecycle",
                "trino.protocol",
                "query.memory",
                "query.cancel",
                "role.health",
                "sql.prepared",
                "coordinator.lifecycle",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration=ScenarioDeclaration::member(file!()).with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::InProcessRest)
            .with_observation(ScenarioObservation::Prelaunch("Pin statement observations and input holds to the live Workers across coordinator replacement"))
            .with_observation(ScenarioObservation::DuringExecution("Recompute group balances from original Worker reports and check admission, cancellation and restart"));
        for source in [client::SOURCE, fixture::SOURCE, evidence::SOURCE] {
            declaration
                .owned_inputs
                .push(definition_input(source, InputKind::Member));
        }
        declaration.owned_inputs.push(definition_input(
            "src/scenarios/sql_execution_controls.rs",
            InputKind::Container,
        ));
        file_resource_groups::configuration::shared_inputs(node_execution::declare(declaration))
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.fixture.lock().unwrap();
        ensure!(slot.is_none(), "memory fixture already running");
        slot.insert(fixture::Fixture::new(root)?).prepare()
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut specs = [HOLDER, FIRST, SECOND, HOLDER, FIRST, SECOND, HOLDER, SECOND]
            .map(node_execution::spec);
        specs[3].faults.push((1, CLOSE));
        let mut schedule = MemorySchedule {
            restart_at: Some(6),
            ..Default::default()
        };
        for key in [(0, 0), (0, 1), (3, 0), (6, 0), (6, 1)] {
            schedule.tasks.insert(
                key,
                TaskHold {
                    point: MemoryPoint::Input,
                    reserve_bytes: 0,
                },
            );
        }
        self.intent
            .freeze_memory(specs.into(), &schedule, None, size, deadline)
            .map(Some)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = query_resources(context)?;
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let mut result = (|| -> Result<()> {
            for (table, column) in [
                ("memory_a", "payload VARCHAR"),
                ("memory_b", "width BIGINT"),
            ] {
                control.execute(format!("CREATE SCHEMA {table}.ns"))?;
                control.execute(format!("CREATE TABLE {table}.ns.input ({column})"))?;
            }
            control.execute(format!("INSERT INTO memory_a.ns.input SELECT rpad('x' || CAST(sequential_number AS VARCHAR), 8192, 'z') FROM TABLE(sequence(1, {ROWS}))"))?;
            control.execute(format!(
                "INSERT INTO memory_b.ns.input SELECT 4096 FROM TABLE(sequence(1, {ROWS}))"
            ))?;
            await_convergence(context)?;
            for start in [0, 3, 6] {
                if start == 6 {
                    fixture::restart(context)?;
                }
                let actor = TrinoClient::new(
                    context.trino_port(),
                    context.sql_user(),
                    context.deadline(),
                    &context.scenario_root().join(format!("memory-{start}")),
                )?
                .with_session(&[("x-trino-source", "batch")]);
                client::exercise(context, &actor, &self.intent, start)
                    .with_context(|| format!("memory round {start}"))?;
                await_convergence(context)?;
            }
            Ok(())
        })();
        let cleanup = self.intent.retire_coordinator_if_unissued(context.handle());
        result = failures::combine(
            result,
            cleanup,
            Source::Cleanup.at("retire unused coordinator"),
        );
        for table in ["memory_a", "memory_b"] {
            let sql = format!("DROP TABLE IF EXISTS {table}.ns.input");
            let cleanup = control.execute(&sql).map(drop).map_err(anyhow::Error::from);
            result = failures::combine(result, cleanup, Source::Cleanup.at(&sql));
        }
        for (step, cleanup) in [
            ("coordinator", await_convergence(context)),
            ("workers", await_resource_convergence(context, &baseline)),
        ] {
            result = failures::combine(result, cleanup, Source::Cleanup.at(step));
        }
        result
    }
    fn teardown(&self) -> Result<()> {
        if let Some(fixture) = self.fixture.lock().unwrap().take() {
            fixture.close()?;
        }
        Ok(())
    }
}
