// SPDX-License-Identifier: Apache-2.0

use super::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::actors::sql::{self, SqlSession, StatementFailure};
use crate::scenario::ScenarioFixture;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::RoleTarget;
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_cluster_harness::{CrossProcessCluster, TestClusterOwner};
use std::{collections::BTreeMap, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct StaticCatalogPlacement {
    rest_catalogs: StaticRestCatalogs,
}

const CLUSTER_SIZE: usize = 3;

impl Scenario for StaticCatalogPlacement {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.placement",
            secondary: &["table-function"],
        }
    }

    fn name(&self) -> &'static str {
        "connector/static-catalog-placement"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::member(file!())
            .with_workers(CLUSTER_SIZE)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(crate::scenario::ScenarioObservation::DuringExecution(
                "matches worker catalog identity against the current event snapshot",
            ))
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let a = self
            .rest_catalogs
            .catalog(root, budget, "cfg_a", "warehouse-a")?;
        let b = self
            .rest_catalogs
            .catalog(root, budget, "cfg_b", "warehouse-b")?;
        let shared = self
            .rest_catalogs
            .catalog(root, budget, "cfg_shared", "warehouse-b")?;
        let wrong_a = self
            .rest_catalogs
            .catalog(root, budget, "cfg_a", "wrong-warehouse-a")?;
        let missing = self
            .rest_catalogs
            .catalog(root, budget, "cfg_absent", "warehouse-a")?;
        let fe = PreparedRoleCatalogDirectory::prepare(
            &root.join("catalogs-fe"),
            &[a.clone(), b.clone(), shared.clone(), missing],
        )?;
        let mut launch = ScenarioLaunchConfig::default();
        fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for (index, catalogs) in [
            vec![a, shared.clone()],
            vec![wrong_a, b.clone(), shared],
            vec![b],
        ]
        .into_iter()
        .enumerate()
        {
            let be = PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("catalogs-be-{index}")),
                &catalogs,
            )?;
            be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(index));
        }
        Ok(launch)
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == CLUSTER_SIZE,
            "static catalog placement requires 1FE+3BE"
        );
        let mut session = connect(context)?;
        for catalog in ["cfg_a", "cfg_b"] {
            session.execute(format!("CREATE SCHEMA {catalog}.ns"))?;
            session.execute(format!(
                "CREATE TABLE {catalog}.ns.source (id BIGINT, part BIGINT)"
            ))?;
        }
        session.execute("INSERT INTO cfg_a.ns.source VALUES (1, 1), (2, 2)")?;
        session.execute("INSERT INTO cfg_b.ns.source VALUES (3, 3), (4, 4)")?;
        assert_rows(
            &mut session,
            "SELECT id FROM cfg_a.ns.source ORDER BY id",
            &[1, 2],
        )?;
        assert_rows(
            &mut session,
            "SELECT id FROM (SELECT id FROM cfg_a.ns.source UNION ALL SELECT id FROM cfg_shared.ns.source) t ORDER BY id",
            &[1, 2, 3, 4],
        )?;
        assert_rows(
            &mut session,
            "SELECT a.id * 10 + b.id AS value FROM cfg_a.ns.source a FULL OUTER JOIN cfg_b.ns.source b ON a.id + 2 = b.id ORDER BY value",
            &[13, 24],
        )?;
        session.execute(
            "CREATE TABLE cfg_a.ns.target (id BIGINT, part BIGINT) WITH (partitioning = ARRAY['part'])",
        )?;
        session.execute("INSERT INTO cfg_a.ns.target VALUES (9, 9)")?;
        session.execute("INSERT INTO cfg_a.ns.target SELECT id, part FROM cfg_shared.ns.source")?;
        session.execute(
            "INSERT INTO cfg_a.ns.target SELECT id, part FROM cfg_shared.ns.source WHERE id < 0",
        )?;
        assert_rows(
            &mut session,
            "SELECT id FROM cfg_a.ns.target ORDER BY id",
            &[3, 4, 9],
        )?;

        session.execute("CREATE TABLE cfg_a.ns.events (id BIGINT)")?;
        session.execute("INSERT INTO cfg_a.ns.events VALUES (10)")?;
        session.execute("INSERT INTO cfg_a.ns.events VALUES (20)")?;
        let snapshots = "cfg_a.ns.\"events$snapshots\"";
        let start = one_integer(
            &mut session,
            format!("SELECT snapshot_id FROM {snapshots} WHERE parent_id IS NULL"),
        )?;
        let end = one_integer(
            &mut session,
            format!("SELECT snapshot_id FROM {snapshots} WHERE parent_id = {start}"),
        )?;
        let before_events = task_counts(context.handle())?;
        assert_rows(
            &mut session,
            &format!(
                "SELECT id FROM TABLE(cfg_a.system.table_changes('ns', 'events', {start}, {end}))"
            ),
            &[20],
        )?;
        let after_events = task_counts(context.handle())?;
        let mut finished_roots = 0;
        for (index, (before, after)) in before_events.iter().zip(&after_events).enumerate() {
            ensure!(
                before.process_id == after.process_id,
                "BE[{index}] changed during event scan"
            );
            let created = after
                .created
                .checked_sub(before.created)
                .context("task counter decreased")?;
            let roots = after
                .finished_roots
                .checked_sub(before.finished_roots)
                .context("root counter decreased")?;
            finished_roots += roots;
            // This simple projection has only the scan and its result gather.
            // The gather is free to run on a backend with no copy of cfg_a.
            let scans = created
                .checked_sub(roots)
                .context("more finished roots than admitted tasks")?;
            ensure!(
                (scans > 0) == (index == 0),
                "file-event scan placement is wrong on BE[{index}]: before={before_events:?}; after={after_events:?}"
            );
        }
        ensure!(
            finished_roots == 1,
            "expected one finished event-query root, got {finished_roots}"
        );
        context.action(format!(
            "Event task admissions: before={before_events:?}; after={after_events:?}"
        ));

        let missing_event_catalog = format!(
            "SELECT id FROM TABLE(cfg_absent.system.table_changes('ns', 'events', {start}, {end}))"
        );
        for (query, catalogs) in [
            (
                "SELECT id FROM cfg_absent.ns.source ORDER BY id",
                &["cfg_absent"][..],
            ),
            (
                "SELECT id FROM (SELECT id FROM cfg_a.ns.source UNION ALL SELECT id FROM cfg_b.ns.source) t ORDER BY id",
                &["cfg_a", "cfg_b"][..],
            ),
            (missing_event_catalog.as_str(), &["cfg_absent"][..]),
        ] {
            let denied = session
                .execute(query)
                .expect_err("the fragment has no backend matching all its catalogs");
            let StatementFailure::Trino(error) = denied else {
                anyhow::bail!("expected a public catalog placement rejection: {denied:?}");
            };
            ensure!(
                error.error_name == "NO_NODES_AVAILABLE"
                    && error.error_code == 65541
                    && catalogs
                        .iter()
                        .all(|catalog| error.message.contains(*catalog))
                    && after_events
                        .iter()
                        .all(|be| error.message.contains(&be.process_id)),
                "catalog placement did not identify the unmatched catalogs and exact processes: {error:?}"
            );
        }
        let after = task_counts(context.handle())?;
        ensure!(
            after_events == after,
            "an impossible catalog placement admitted tasks: before={after_events:?}; after={after:?}"
        );

        let before = context.handle().launched_worker_topology()?;
        let deadline = context.deadline();
        context.handle().restart_be_until(0, deadline)?;
        let replacement = context.handle().launched_worker_topology()?;
        ensure!(
            before[0].process_id != replacement[0].process_id
                && before[1..]
                    .iter()
                    .zip(&replacement[1..])
                    .all(|(old, new)| old.process_id == new.process_id),
            "the sole matching backend was not replaced exactly once"
        );
        assert_rows(
            &mut session,
            "SELECT id FROM cfg_a.ns.source ORDER BY id",
            &[1, 2],
        )?;

        let fe_before = context.process_launch_identities().0.clone();
        drop(session);
        context.handle().restart_fe_until(deadline)?;
        ensure!(
            context.process_launch_identities().0 != &fe_before,
            "the FE did not restart"
        );
        let mut session = connect(context)?;
        assert_rows(
            &mut session,
            "SELECT id FROM cfg_a.ns.target ORDER BY id",
            &[3, 4, 9],
        )?;
        context.action(
            "Verified disjoint scan and file event placement, partitioned writes, empty input, zero dispatch on a missing catalog, BE replacement and FE restart",
        );
        Ok(())
    }
}

/// Owns the private REST service for each warehouse referenced by the role
/// definitions. Catalog aliases for one warehouse share the exact endpoint.
#[derive(Default)]
pub(super) struct StaticRestCatalogs {
    fixtures: Mutex<BTreeMap<String, LocalWarehouseRestFixture>>,
}

impl StaticRestCatalogs {
    pub(super) fn catalog(
        &self,
        root: &Path,
        budget: &RunBudget,
        name: &str,
        warehouse: &str,
    ) -> Result<RoleCatalogFixture> {
        let mut fixtures = self
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("local REST fixtures lock poisoned"))?;
        let rest = match fixtures.entry(warehouse.to_owned()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(LocalWarehouseRestFixture::start(root, warehouse, budget)?)
            }
        };
        Ok(RoleCatalogFixture {
            name: name.into(),
            properties: [
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.rest-catalog.uri".into(), rest.uri().into()),
                (
                    "iceberg.rest-catalog.warehouse".into(),
                    rest.warehouse_uri().into(),
                ),
            ]
            .into(),
            extension: None,
            trino_compatible: true,
        })
    }

    pub(super) fn catalog_sql(&self, name: &str, warehouse: &str) -> Result<String> {
        let fixtures = self
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("local REST fixtures lock poisoned"))?;
        let rest = fixtures
            .get(warehouse)
            .ok_or_else(|| anyhow::anyhow!("private REST warehouse {warehouse} is missing"))?;
        Ok(super::connector::local_rest_catalog_sql(name, rest))
    }

    pub(super) fn shutdown(&self) -> Result<()> {
        let mut fixtures = self
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("local REST fixtures lock poisoned"))?;
        let errors = std::mem::take(&mut *fixtures)
            .into_iter()
            .filter_map(|(warehouse, mut rest)| {
                rest.shutdown()
                    .err()
                    .map(|error| format!("{warehouse}: {error:#}"))
            })
            .collect::<Vec<_>>();
        ensure!(
            errors.is_empty(),
            "private REST cleanup failed: {}",
            errors.join("; ")
        );
        Ok(())
    }
}

fn connect(context: &ScenarioContext) -> Result<SqlSession> {
    Ok(SqlSession::new(
        context.sql_user(),
        context.trino_port(),
        context.deadline(),
    )?)
}

fn assert_rows(session: &mut SqlSession, query: &str, expected: &[i64]) -> Result<()> {
    let rows = sql::integer_column(&session.execute(query)?)?;
    ensure!(
        rows == expected,
        "{query} returned {rows:?}, expected {expected:?}"
    );
    Ok(())
}

fn one_integer(session: &mut SqlSession, query: String) -> Result<i64> {
    let rows = sql::integer_column(&session.execute(&query)?)?;
    ensure!(
        rows.len() == 1,
        "{query} must return one snapshot ID: {rows:?}"
    );
    Ok(rows[0])
}

#[derive(Debug, PartialEq, Eq)]
struct BackendTaskCounts {
    process_id: String,
    created: u64,
    finished_roots: u64,
}

fn task_counts(handle: &CrossProcessCluster) -> Result<Vec<BackendTaskCounts>> {
    handle
        .launched_worker_topology()?
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            let text = handle.backend_prometheus_text(index)?;
            let sample = |prefix: &str| -> Result<Option<u64>> {
                let mut values = text.lines().filter_map(|line| line.strip_prefix(prefix));
                let value = values.next().map(str::parse).transpose()?;
                ensure!(
                    values.next().is_none(),
                    "duplicate BE[{index}] sample {prefix}"
                );
                Ok(value)
            };
            Ok(BackendTaskCounts {
                process_id: row.verified_process_id()?.to_string(),
                created: sample("novarocks_task_execution_tasks_created_total ")?
                    .with_context(|| format!("BE[{index}] omitted the task admission counter"))?,
                finished_roots: sample(
                    "novarocks_task_result_terminals_total{terminal=\"finished\"} ",
                )?
                .unwrap_or_default(),
            })
        })
        .collect()
}
