// SPDX-License-Identifier: Apache-2.0

use crate::actors::sql::{self, SqlSession, StatementFailure};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};
use anyhow::{Result, ensure};
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_cluster_harness::{BackendTopologyRow, TestClusterOwner};
use std::{collections::BTreeMap, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct StaticCatalogPlacement {
    rest_catalogs: StaticRestCatalogs,
}

const CLUSTER_SIZE: usize = 3;

impl Scenario for StaticCatalogPlacement {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.placement")
    }

    fn name(&self) -> &'static str {
        "connector/static-catalog-placement"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = super::declarations::for_module("connector", self.name(), true);
        declaration.impact.paths.extend([
            "novarocks/query/statements/src/coordination/schedule*".into(),
            "novarocks/worker/src/catalog*".into(),
            "novarocks-server/library/src/deployment_config/catalog*".into(),
            "tests/system-test-runner/src/scenarios/static_catalog_placement.rs".into(),
        ]);
        declaration.basis = Some("Fresh role catalogs and isolated local REST warehouses");
        declaration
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
        launch.config_overlay.fe = Some(fe.overlay()?);
        launch.config_overlay.fe_catalog_root = Some(fe.root().to_owned());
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
            launch
                .config_overlay
                .be_by_index
                .insert(index, be.overlay()?);
            launch
                .config_overlay
                .be_catalog_roots
                .insert(index, be.root().to_owned());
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

        let before = context.handle().launched_backend_topology()?;
        for (query, catalogs) in [
            (
                "SELECT id FROM cfg_absent.ns.source ORDER BY id",
                &["cfg_absent"][..],
            ),
            (
                "SELECT id FROM (SELECT id FROM cfg_a.ns.source UNION ALL SELECT id FROM cfg_b.ns.source) t ORDER BY id",
                &["cfg_a", "cfg_b"][..],
            ),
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
                    && before
                        .iter()
                        .all(|be| error.message.contains(&be.process_id)),
                "catalog placement did not identify the unmatched catalogs and exact processes: {error:?}"
            );
        }
        let after = context.handle().launched_backend_topology()?;
        ensure!(
            dispatches(&before) == dispatches(&after),
            "an impossible catalog placement dispatched work: before={before:?}; after={after:?}"
        );

        let deadline = context.deadline();
        context.handle().restart_be_until(0, deadline)?;
        let replacement = context.handle().launched_backend_topology()?;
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
            "Verified disjoint scan placement, partitioned writes, empty input, zero dispatch on a missing catalog, BE replacement and FE restart",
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

fn dispatches(rows: &[BackendTopologyRow]) -> Vec<(&str, u64)> {
    rows.iter()
        .map(|row| (row.process_id.as_str(), row.scheduled_fragments))
        .collect()
}
