// SPDX-License-Identifier: Apache-2.0

use super::catalog_manifest_pages::read_single_static_catalog;
use super::connector::connector_control_plan::{self, Owner, READER, Spec};
use super::connector::{observed_reader_catalog_versions, wait_for_backend_logs};
use super::mv_uea7::{
    mv_public_error, mv_text_lines, require_preconfigured_catalog, require_three_backends,
    role_local_rest_catalog,
};
use super::mv_uea7_documents::{current_mv_storage_name, load_metadata};
use crate::actors::sql::{self, SqlSession, TrinoValue};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioHeavyReason,
    ScenarioLaunchConfig,
};
use anyhow::{Context, Result, anyhow, ensure};
use novarocks_cluster_harness::RpcTrustFixture;
use novarocks_cluster_harness::fixture_run::RunBudget;
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::preconfigured_catalog::PreparedRoleCatalogDirectory;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;

const CATALOG: &str = "role_rest_mv";
const NAMESPACE: &str = "role_mv";
const SOURCE: &str = "orders";
const VIEW: &str = "order_totals";
const DIRECT_READ: &str = "SELECT region, entries, total FROM order_totals ORDER BY region";
const ACCESS_KEY_ENV: &str = "NOVA_TEST_ROLE_LOCAL_MV_ACCESS_KEY";
const SECRET_KEY_ENV: &str = "NOVA_TEST_ROLE_LOCAL_MV_SECRET_KEY";

#[derive(Default)]
pub(super) struct RoleLocalRestMv {
    fixture: Mutex<Option<IsolatedIcebergRestFixture>>,
    controls: Owner,
}

impl Scenario for RoleLocalRestMv {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.storage")
    }

    fn name(&self) -> &'static str {
        "connector/role-local-rest-mv"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = super::declarations::for_module("connector", self.name(), true);
        declaration.impact.paths.extend([
            "novarocks/catalog/service/**".into(),
            "novarocks/maintenance/mv/**".into(),
            "novarocks-server/library/src/deployment_config/catalog*".into(),
            "tests/cluster-harness/src/isolated_iceberg_rest.rs".into(),
            "tests/cluster-harness/src/preconfigured_catalog.rs".into(),
            "tests/system-test-runner/src/scenarios/catalog_manifest_pages.rs".into(),
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs".into(),
            "tests/system-test-runner/src/scenarios/mv_uea7.rs".into(),
            "tests/system-test-runner/src/scenarios/mv_uea7_documents.rs".into(),
            "tests/system-test-runner/src/scenarios/role_local_rest_mv.rs".into(),
        ]);
        declaration.basis = Some(
            "Private storage-table-capable REST, MinIO, and independent static role declarations",
        );
        declaration.heavy = Some(ScenarioHeavyReason {
            reason: "fixture",
            detail: "requires private rest-mv, MinIO, and 1FE+3BE",
        });
        declaration
    }

    fn launch_config_with_fixture_run(
        &self,
        root: &Path,
        budget: &RunBudget,
    ) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow!("role-local MV fixture lock poisoned"))?;
        ensure!(slot.is_none(), "role-local MV fixture launched twice");
        let rest = slot.insert(IsolatedIcebergRestFixture::start_private_mv_with_budget(
            root, budget,
        )?);
        let endpoints = rest.endpoints();
        let mut definition = role_local_rest_catalog(
            CATALOG,
            &endpoints.rest_mv_uri,
            &endpoints.rest_mv_warehouse,
            &endpoints.minio_endpoint,
            (ACCESS_KEY_ENV, SECRET_KEY_ENV),
            BTreeMap::from([(
                "iceberg.rest-catalog.view-endpoints-enabled".into(),
                "true".into(),
            )]),
        );
        definition.extension = Some(BTreeMap::from([(
            "iceberg.rest.view-storage-table.enabled".into(),
            "true".into(),
        )]));
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: RpcTrustFixture::pem_ip(),
            ..Default::default()
        };
        let identity = rest.static_s3_identity();
        for child in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            child.insert(ACCESS_KEY_ENV.to_owned(), identity.access_key_id.clone());
            child.insert(
                SECRET_KEY_ENV.to_owned(),
                identity.secret_access_key.clone(),
            );
        }
        let catalogs = std::slice::from_ref(&definition);
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("mv-catalog-fe"), catalogs)?;
        launch.config_overlay.fe = Some(fe.overlay()?);
        launch.config_overlay.fe_catalog_root = Some(fe.root().to_owned());
        for index in 0..3 {
            let be = PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("mv-catalog-be-{index}")),
                catalogs,
            )?;
            ensure!(
                be.sha256() == fe.sha256(),
                "BE[{index}] catalog declaration differs from FE"
            );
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

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: std::time::Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        self.controls
            .freeze(
                vec![Spec::observed(DIRECT_READ.into(), &[READER])],
                false,
                &[],
                cluster_size,
                deadline,
            )
            .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let rest = self
            .fixture
            .lock()
            .map_err(|_| anyhow!("role-local MV fixture lock poisoned"))?
            .as_ref()
            .context("missing role-local MV fixture")?
            .endpoints()
            .rest_mv_uri
            .clone();
        let role_identities = context.handle().recheck_live_process_launch_identities()?;
        let backends = context.handle().launched_backend_topology()?;
        let mut bindings = Vec::new();
        for (index, backend) in backends.iter().enumerate() {
            bindings.push(read_single_static_catalog(
                context,
                index,
                backend.process_id.parse()?,
                CATALOG,
            )?);
        }
        let common_binding = bindings.first().context("no live catalog binding")?;
        ensure!(
            bindings.len() == 3 && bindings.iter().all(|handle| handle == common_binding),
            "live BEs installed different catalog names or versions: {bindings:?}"
        );

        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        require_preconfigured_catalog(&mut session, CATALOG, context.deadline())?;
        session.execute(format!("CREATE SCHEMA {CATALOG}.{NAMESPACE}"))?;
        session.execute(format!("USE {CATALOG}.{NAMESPACE}"))?;
        session.execute(format!(
            "CREATE TABLE {SOURCE} (region VARCHAR, amount BIGINT) WITH (format_version=3)"
        ))?;
        let seed = session.execute(format!(
            "INSERT INTO {SOURCE} VALUES ('east',10), ('west',7), ('east',20), ('west',10)"
        ))?;
        sql::expect_update_count(&seed, 4)?;
        let source = load_metadata(context, &rest, NAMESPACE, SOURCE)?;
        let endpoint = source["current-snapshot-id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("source has no data snapshot")?;

        let created = session.execute(format!("CREATE MATERIALIZED VIEW {VIEW} AS SELECT region, count(*) AS entries, sum(amount) AS total FROM {SOURCE} GROUP BY region"))?;
        let missing = session
            .execute(format!(
                "ALTER MATERIALIZED VIEW {VIEW} RENAME TO mv_ddl_missing.{NAMESPACE}.unused"
            ))
            .err()
            .context("rename entered an uninstalled target catalog")?;
        let missing = mv_public_error(&missing)?;
        ensure!(
            (missing.error_name.as_str(), missing.error_type.as_str())
                == ("CATALOG_NOT_FOUND", "USER_ERROR")
                && missing
                    .message
                    .contains("Target catalog 'mv_ddl_missing' not found"),
            "rename lost its missing-catalog rejection: {missing:?}"
        );
        let storage = current_mv_storage_name(context, &rest, NAMESPACE, VIEW)?;
        let empty = load_metadata(context, &rest, NAMESPACE, &storage)?;
        let storage_uuid = empty["table-uuid"]
            .as_str()
            .context("REST S has no table UUID")?;
        let refreshed = session.execute(format!("REFRESH MATERIALIZED VIEW {VIEW}"))?;
        let published = load_metadata(context, &rest, NAMESPACE, &storage)?;
        let snapshot = published["current-snapshot-id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("refresh did not publish a storage snapshot")?;
        ensure!(
            published["table-uuid"].as_str() == Some(storage_uuid),
            "refresh changed the original storage UUID"
        );

        session.execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;
        let actual = connector_control_plan::query(
            context,
            &self.controls.take(0)?,
            &mut session,
            DIRECT_READ,
        )?;
        let reader_logs = wait_for_backend_logs(
            context,
            "observe the direct MV read opening an Iceberg reader on a BE",
            |logs| !observed_reader_catalog_versions(logs, CATALOG).is_empty(),
        )?;
        let reader_versions = observed_reader_catalog_versions(&reader_logs, CATALOG);
        let expected_version: String = common_binding
            .version()
            .as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        ensure!(
            reader_versions == [expected_version].into(),
            "direct reader catalog versions differ from the verified BE manifest: {reader_versions:?}"
        );
        let explained = session.execute(format!("EXPLAIN ANALYZE {DIRECT_READ}"))?;
        let scan = format!("SCAN {NAMESPACE}.{storage}");
        ensure!(
            mv_text_lines(&explained)?
                .iter()
                .any(|(line,)| line.contains(&scan)),
            "direct read did not scan the exact REST storage table: {:?}",
            explained.rows
        );
        ensure!(
            role_identities == context.handle().recheck_live_process_launch_identities()?,
            "a role was replaced during role-local catalog verification"
        );

        session.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
        let oracle = session.execute(format!("SELECT region, count(*) AS entries, sum(amount) AS total FROM {SOURCE} FOR VERSION AS OF {endpoint} GROUP BY region ORDER BY region"))?;
        let expected = [("east", 2, 30), ("west", 2, 17)];
        let expected_rows: Vec<_> = expected
            .iter()
            .map(|&(region, count, total)| {
                vec![
                    TrinoValue::Text(region.into()),
                    TrinoValue::Integer(count),
                    TrinoValue::Integer(total),
                ]
            })
            .collect();
        ensure!(
            actual.is_result_set()
                && oracle.is_result_set()
                && actual.columns == oracle.columns
                && oracle.rows == expected_rows
                && actual.rows == oracle.rows,
            "direct MV read or independent source aggregate disagreed with the fixture: actual={:?}; base={:?}",
            actual.rows,
            oracle.rows
        );

        verify_private_storage_guard(context, &mut session, &rest, &storage, &published)?;

        session.execute(format!("DROP MATERIALIZED VIEW {VIEW}"))?;
        session.execute(format!("DROP TABLE {SOURCE}"))?;
        session.execute(format!("DROP SCHEMA {CATALOG}.{NAMESPACE}"))?;
        std::fs::write(
            context.scenario_root().join("role-local-rest-mv.json"),
            serde_json::to_vec_pretty(&json!({
                "catalog": common_binding.catalog_name().as_str(),
                "catalog_version_bytes": common_binding.version().as_bytes(),
                "roles": role_identities,
                "verified_backend_manifests": backends.iter().zip(&bindings).map(|(row, handle)| json!({
                    "process": row.process_id,
                    "catalog_version_bytes": handle.version().as_bytes(),
                })).collect::<Vec<_>>(),
                "direct_read_reader_versions": reader_versions,
                "queries": {"create": created.query_id, "refresh": refreshed.query_id, "direct": actual.query_id, "storage_scan": explained.query_id, "source_aggregate": oracle.query_id},
                "storage": {"name": storage, "uuid": storage_uuid, "snapshot": snapshot},
                "source_snapshot": endpoint,
                "expected_and_observed_rows": expected,
            }))?,
        )?;
        context.action("Verified one static REST MV catalog on the original four roles and compared the direct storage scan with the exact source aggregate");
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let rest = self
            .fixture
            .lock()
            .map_err(|_| anyhow!("role-local MV fixture lock poisoned"))?
            .take();
        if let Some(mut rest) = rest {
            rest.shutdown()?;
        }
        Ok(())
    }
}

fn verify_private_storage_guard(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    rest: &str,
    storage: &str,
    published: &serde_json::Value,
) -> Result<()> {
    let target = format!("{CATALOG}.{NAMESPACE}.{storage}");
    for sql in [
        format!("INSERT INTO {target} VALUES ('north', 1, 10)"),
        format!("UPDATE {target} SET total = 100 WHERE region = 'east'"),
        format!("DELETE FROM {target} WHERE region = 'east'"),
        format!(
            "MERGE INTO {target} AS t USING (SELECT 'east' AS region) AS s ON t.region = s.region WHEN MATCHED THEN UPDATE SET total = 100"
        ),
        format!("TRUNCATE TABLE {target}"),
        format!("ALTER TABLE {target} ADD COLUMN extra INT"),
        format!(
            "ALTER TABLE {target} SET PROPERTIES extra_properties = MAP(ARRAY['comment'], ARRAY['blocked'])"
        ),
        format!("ALTER TABLE {target} EXECUTE add_files(location => 's3://blocked/path')"),
        format!(
            "ALTER TABLE {target} EXECUTE add_equality_delete(columns => ARRAY['region'], rows => ARRAY[ROW('east')])"
        ),
        format!("ALTER TABLE {target} EXECUTE optimize_manifests"),
        format!("ALTER TABLE {target} EXECUTE remove_orphan_files(retention_threshold => '7d')"),
        format!("ALTER TABLE {target} EXECUTE expire_snapshots(retention_threshold => '7d')"),
        format!("CREATE BRANCH blocked_branch IN TABLE {target}"),
    ] {
        let failure = session
            .execute(&sql)
            .err()
            .with_context(|| format!("user mutation reached the private MV storage: {sql}"))?;
        let failure = mv_public_error(&failure)?;
        ensure!(
            failure.message.contains("is a materialized view"),
            "the original MV root guard did not reject {sql}: {failure:?}"
        );
    }
    let drop = session
        .execute(format!("DROP TABLE {target}"))
        .err()
        .context("ordinary DROP removed storage still referenced by its public V")?;
    let drop = mv_public_error(&drop)?;
    ensure!(
        drop.message
            .contains("Private MV storage is referenced by view"),
        "ordinary DROP did not use the live public view reference guard: {drop:?}"
    );
    ensure!(
        &load_metadata(context, rest, NAMESPACE, storage)? == published,
        "rejected user mutations changed the exact published storage metadata"
    );
    Ok(())
}
