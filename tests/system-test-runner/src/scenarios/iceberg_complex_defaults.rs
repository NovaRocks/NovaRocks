// SPDX-License-Identifier: Apache-2.0

use crate::scenario::ScenarioFixture;
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::RoleTarget;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_iceberg::testkit::rest_catalog::RestTestCatalog;

use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
};

const CATALOG: &str = "iceberg_complex_defaults";
const TABLE: &str = "iceberg_complex_defaults.defaults.samples";

#[derive(Default)]
pub(super) struct IcebergComplexDefaults {
    catalog: Mutex<Option<RestTestCatalog>>,
}

impl Scenario for IcebergComplexDefaults {
    fn name(&self) -> &'static str {
        "connector/iceberg-complex-defaults"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.defaults")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::member(file!())
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::InProcessRest)
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        // The stock Java fixture cannot decode collection literals in schema updates.
        let catalog = RestTestCatalog::start();
        let catalogs = [RoleCatalogFixture {
            name: CATALOG.into(),
            properties: [
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.rest-catalog.uri".into(), catalog.uri()),
                (
                    "iceberg.rest-catalog.warehouse".into(),
                    catalog.warehouse().into(),
                ),
            ]
            .into(),
            extension: None,
            trino_compatible: true,
        }];
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("defaults-fe"), &catalogs)?;
        let be = PreparedRoleCatalogDirectory::prepare(&root.join("defaults-be"), &catalogs)?;
        let mut launch = ScenarioLaunchConfig::default();
        fe.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        be.apply_to_overlay(&mut launch.config_overlay, RoleTarget::AllBe);
        let mut owner = self.catalog.lock().expect("complex defaults fixture lock");
        ensure!(owner.is_none(), "complex defaults fixture already active");
        *owner = Some(catalog);
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        super::connector::require_three_backends(context)?;
        let mut sql =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        for statement in [
            format!("CREATE SCHEMA {CATALOG}.defaults"),
            format!("CREATE TABLE {TABLE} (id INTEGER, name VARCHAR) WITH (format_version = 3)"),
            format!("INSERT INTO {TABLE} VALUES (1, 'alice'), (2, 'bob')"),
            format!("ALTER TABLE {TABLE} ADD COLUMN tags ARRAY<INT> DEFAULT '[]'"),
            format!("ALTER TABLE {TABLE} ADD COLUMN counts MAP<VARCHAR, INT> DEFAULT '{{}}'"),
        ] {
            sql.execute(&statement).with_context(|| statement)?;
        }
        let select = format!("SELECT id, name, tags, counts FROM {TABLE} ORDER BY id");
        let expected_row = |id, name: &str| {
            vec![
                TrinoValue::Integer(id),
                TrinoValue::Text(name.into()),
                TrinoValue::Array(Vec::new()),
                TrinoValue::Map(Vec::new()),
            ]
        };
        let mut expected = vec![expected_row(1, "alice"), expected_row(2, "bob")];
        let existing = sql.execute(&select)?;
        ensure!(existing.rows == expected, "initial defaults: {existing:?}");
        let types: Vec<_> = existing
            .columns
            .iter()
            .map(|column| column.type_name.as_str())
            .collect();
        ensure!(
            types
                == [
                    "integer",
                    "varchar",
                    "array(integer)",
                    "map(varchar, integer)"
                ],
            "unexpected default column types: {types:?}"
        );

        sql.execute(format!(
            "INSERT INTO {TABLE} (id, name) VALUES (3, 'charlie')"
        ))?;
        expected.push(expected_row(3, "charlie"));
        let written = sql.execute(select)?;
        ensure!(written.rows == expected, "write defaults: {written:?}");
        for statement in [
            format!("ALTER TABLE {TABLE} ADD COLUMN score INTEGER DEFAULT 7"),
            format!("INSERT INTO {TABLE} (id, score) VALUES (4, NULL)"),
            format!("ALTER TABLE {TABLE} RENAME COLUMN score TO rating"),
            format!("ALTER TABLE {TABLE} ALTER COLUMN rating SET DATA TYPE BIGINT"),
            format!("INSERT INTO {TABLE} (id) VALUES (5)"),
        ] {
            sql.execute(&statement).with_context(|| statement)?;
        }
        let ratings = sql.execute(format!(
            "SELECT rating FROM {TABLE} WHERE id >= 3 ORDER BY id"
        ))?;
        ensure!(
            ratings.columns[0].type_name == "bigint"
                && ratings.rows
                    == [
                        vec![TrinoValue::Integer(7)],
                        vec![TrinoValue::Null],
                        vec![TrinoValue::Integer(7)]
                    ],
            "promoted initial, explicit null and omitted write: {ratings:?}"
        );
        sql.execute(format!("DROP TABLE {TABLE}"))?;
        context.action("verified Iceberg initial and write collection defaults over REST");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        if let Some(catalog) = self
            .catalog
            .lock()
            .expect("complex defaults fixture lock")
            .take()
        {
            let warehouse = catalog.path().to_path_buf();
            drop(catalog);
            ensure!(!warehouse.try_exists()?, "REST test warehouse was retained");
        }
        Ok(())
    }
}
