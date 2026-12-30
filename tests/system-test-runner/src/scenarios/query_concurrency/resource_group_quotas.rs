// SPDX-License-Identifier: Apache-2.0

//! Admission owns this default distributed check. Each metered read makes its
//! successor wait despite a spare place. Only original query observations
//! and continuations are allowed while the group is recovering.

mod client;
mod fixture;
mod replay;

use super::{
    REQUIRED_BACKENDS, Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures,
    ScenarioLaunchConfig, ScenarioObservation, SqlIntentOwner, SqlSession, await_convergence,
    await_resource_convergence, file_resource_groups, node_execution, query_resources,
    require_three_backends,
};
use crate::actors::trino_protocol::TrinoClient;
use crate::failures::{self, Source};
use crate::scenario::{ScenarioFixture, definition_input};
use crate::scenarios::statement_usage;
use anyhow::{Context, Result};
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use novarocks_test_functional_catalog::InputKind;
use std::{collections::BTreeMap, path::Path, sync::Mutex, time::Instant};

const SCHEMA: &str = "quota_iceberg.inputs";
// Each control query can rotate its first split independently. Reserve a
// finite set of observations up front, with no token shared across queries.
const CONTROL_READS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Quota {
    Cpu,
    Scan,
}

const CASES: [Quota; 2] = [Quota::Cpu, Quota::Scan];

impl Quota {
    fn source(self) -> &'static str {
        match self {
            Self::Cpu => "meter_cpu",
            Self::Scan => "meter_scan",
        }
    }

    fn table(self) -> String {
        format!("{SCHEMA}.{}", self.source())
    }

    // The three independent writes give the scan real work on multiple
    // Workers. Four wide rows leave data outstanding after the first page.
    fn holder(self) -> String {
        format!(
            "SELECT i, n, total, rpad('', 600000, 'z') FROM \
             (SELECT count(*) AS n, sum(v) AS total FROM {}) AS aggregate_input \
             CROSS JOIN TABLE(sequence(1, 4)) AS copies(i) ORDER BY i",
            self.table()
        )
    }

    fn successor(self) -> (&'static str, u64) {
        match self {
            Self::Cpu => (
                "SELECT sum(sequential_number) FROM TABLE(sequence(1, 10))",
                55,
            ),
            Self::Scan => (
                "SELECT sum(sequential_number) FROM TABLE(sequence(1, 20))",
                210,
            ),
        }
    }
}

#[derive(Default)]
pub(super) struct ResourceGroupQuotas {
    intent: SqlIntentOwner,
    fixture: Mutex<Option<fixture::Fixture>>,
}

impl Scenario for ResourceGroupQuotas {
    fn name(&self) -> &'static str {
        "query-concurrency/resource-group-quotas"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.admission",
            secondary: &[
                "role.configuration",
                "query.result",
                "task.lifecycle",
                "trino.protocol",
            ],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::InProcessRest)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize Task and NodeExecution observations for control reads, two holders and their successors",
            ))
            .with_observation(ScenarioObservation::DuringExecution(
                "Reconcile original grants and quota charges with the distributed Task counters",
            ));
        for source in [client::SOURCE, fixture::SOURCE, replay::SOURCE] {
            declaration
                .owned_inputs
                .push(definition_input(source, InputKind::Member));
        }
        declaration.owned_inputs.push(definition_input(
            "src/scenarios/sql_execution_controls.rs",
            InputKind::Container,
        ));
        declaration.owned_inputs.push(definition_input(
            "src/scenarios/connector.rs",
            InputKind::Container,
        ));
        let declaration = file_resource_groups::configuration::shared_inputs(declaration);
        statement_usage::declare(node_execution::declare(declaration))
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.fixture.lock().expect("quota fixture lock");
        anyhow::ensure!(slot.is_none(), "quota fixture already running");
        slot.insert(fixture::Fixture::new(root)?).prepare(root)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut specs: Vec<_> = CASES
            .into_iter()
            .flat_map(|quota| {
                [
                    node_execution::spec(&quota.holder()),
                    node_execution::spec(quota.successor().0),
                ]
            })
            .collect();
        specs.extend((0..CONTROL_READS).map(|_| node_execution::spec(&Quota::Scan.holder())));
        self.intent
            .freeze(specs, &[], cluster_size, deadline)
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = query_resources(context)?;
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let actor = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &context.scenario_root().join("http"),
        )?;
        let mut result = (|| -> Result<()> {
            fixture::verify(context)?;
            client::overflow(context, &actor)?;
            control.execute(format!("CREATE SCHEMA {SCHEMA}"))?;
            for (index, quota) in CASES.into_iter().enumerate() {
                let table = quota.table();
                control.execute(format!("CREATE TABLE {table} (v BIGINT)"))?;
                for range in ["1, 100000", "100001, 200000", "200001, 300000"] {
                    control.execute(format!(
                        "INSERT INTO {table} SELECT sequential_number FROM TABLE(sequence({range}))"
                    )).with_context(|| format!("write {range} to {table}"))?;
                }
                await_convergence(context)?;
                let mut populated = BTreeMap::<String, u64>::new();
                if quota == Quota::Scan {
                    let mut cold = None;
                    for round in 0..CONTROL_READS {
                        let pass = client::warm(
                            context,
                            &actor,
                            self.intent.take(CASES.len() * 2 + round)?,
                        )?;
                        let file_bytes = *cold.get_or_insert(pass.external);
                        anyhow::ensure!(file_bytes > 0, "no source read for a new scan table");
                        for (worker, bytes) in pass.external_by_worker {
                            *populated.entry(worker).or_default() += bytes;
                        }
                        // All three files fit one page each. Stop early once
                        // every possible rotation has had a chance to fill.
                        // Only the metered holder can prove an actual hit.
                        if populated.len() == REQUIRED_BACKENDS
                            && populated.values().all(|n| *n >= file_bytes)
                        {
                            break;
                        }
                    }
                }
                client::exercise(
                    context,
                    &actor,
                    quota,
                    &populated,
                    [
                        self.intent.take(index * 2)?,
                        self.intent.take(index * 2 + 1)?,
                    ],
                )
                .with_context(|| format!("{quota:?} quota"))?;
            }
            Ok(())
        })();
        // Drop both tables through SQL. The private REST fixture owns the
        // in-memory namespace and cannot list views for DROP SCHEMA.
        // Fixture::close tears down the catalog and checks warehouse removal.
        for quota in CASES {
            let sql = format!("DROP TABLE IF EXISTS {}", quota.table());
            let cleanup = control.execute(&sql).map(drop).map_err(anyhow::Error::from);
            context.action(format!("{sql}: {cleanup:?}"));
            result = failures::combine(result, cleanup, Source::Cleanup.at(&sql));
        }
        for (step, cleanup) in [
            ("coordinator", await_convergence(context)),
            ("workers", await_resource_convergence(context, &baseline)),
        ] {
            context.action(format!("{step} cleanup: {cleanup:?}"));
            result = failures::combine(result, cleanup, Source::Cleanup.at(step));
        }
        result
    }

    fn teardown(&self) -> Result<()> {
        if let Some(fixture) = self.fixture.lock().expect("quota fixture lock").take() {
            fixture.close()?;
        }
        Ok(())
    }
}
