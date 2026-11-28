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

use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreconfiguredCatalog, PreconfiguredCatalogSnapshot,
};
use novarocks_cluster_harness::{
    CrossProcessChildEnvironment, CrossProcessConfigOverlay, TestClusterOwner,
};
use novarocks_spi::connector::{
    CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose,
    CredentialConsumerRole, StaticCredentialReference,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

/// A failed client reader is not a terminal server receipt. Retain the original
/// typed SQL failure if cancellation or another physical cleanup also fails.
pub(super) fn mv_response_needs_cancel<T>(
    response: &std::result::Result<T, StatementFailure>,
) -> bool {
    matches!(response, Err(error) if !matches!(error, StatementFailure::Trino(_)))
}
pub(super) fn mv_response_with_cleanup<T>(
    response: std::result::Result<T, StatementFailure>,
    cleanup: Result<()>,
) -> Result<std::result::Result<T, StatementFailure>> {
    match (response, cleanup) {
        (response, Ok(())) => Ok(response),
        (Ok(_), Err(cleanup)) => Err(cleanup),
        (Err(primary), Err(cleanup)) => {
            Err(anyhow::Error::new(primary)
                .context(format!("original MV SQL cleanup: {cleanup:#}")))
        }
    }
}

const CREDENTIAL_NAME: &str = "uea7-mv-data";
const CREDENTIAL_GENERATION: &str = "v1";
const ACCESS_KEY_ENV: &str = "NOVAROCKS_UEA7_MV_S3_ACCESS_KEY_ID";
const SECRET_KEY_ENV: &str = "NOVAROCKS_UEA7_MV_S3_SECRET_ACCESS_KEY";
const POLL_INTERVAL: Duration = Duration::from_millis(250);

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![Box::new(MvManagementReadmission::default())]
}

/// Owns the private REST/S3 services from cluster launch through teardown.
/// A restarted FE must still see the same external catalog and object store.
pub(super) struct ManagedMvRestFixture {
    rest: IsolatedIcebergRestFixture,
    dynamic_catalog_sql: Option<String>,
    recording: Option<novarocks_cluster_harness::recording_rest_catalog::RecordingRestCatalog>,
}

impl ManagedMvRestFixture {
    pub(super) fn start(
        scenario_root: &Path,
        catalog: &str,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let fixture = Self::start_unbound(scenario_root)?;
        let launch = fixture.static_launch(scenario_root, catalog, fixture.rest_uri())?;
        Ok((fixture, launch))
    }

    pub(super) fn start_for_mv(
        scenario_root: &Path,
        catalog: &str,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let (fixture, mut launch) = Self::start(scenario_root, catalog)?;
        configure_mv_startup_settlement(&mut launch)?;
        Ok((fixture, launch))
    }

    pub(super) fn start_unbound(scenario_root: &Path) -> Result<Self> {
        let rest = IsolatedIcebergRestFixture::start(scenario_root)
            .context("start private Iceberg REST and MinIO fixture for managed MV")?;
        Ok(Self {
            rest,
            dynamic_catalog_sql: None,
            recording: None,
        })
    }

    pub(super) fn start_static_with_budget(
        scenario_root: &Path,
        catalog: &str,
        budget: &novarocks_cluster_harness::fixture_run::RunBudget,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let (rest, _control) =
            IsolatedIcebergRestFixture::start_private_with_budget(scenario_root, budget, false)?;
        let fixture = Self {
            rest,
            dynamic_catalog_sql: None,
            recording: None,
        };
        let launch = fixture.static_launch(scenario_root, catalog, fixture.rest_uri())?;
        Ok((fixture, launch))
    }

    // Real REST listing retains its original dynamic admission sequence.
    pub(super) fn start_private_with_budget(
        scenario_root: &Path,
        catalog: &str,
        budget: &novarocks_cluster_harness::fixture_run::RunBudget,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let (rest, _control) =
            IsolatedIcebergRestFixture::start_private_with_budget(scenario_root, budget, false)?;
        let endpoints = rest.endpoints();
        let dynamic_catalog_sql = format!(
            "CREATE CATALOG {catalog} USING iceberg WITH (\
             \"iceberg.catalog.type\"='rest',\
             \"uri\"='{}',\
             \"warehouse\"='{}',\
             \"credential.object-store-metadata.consumer-role\"='frontend',\
             \"credential.object-store-metadata.mode\"='static',\
             \"credential.object-store-metadata.name\"='{CREDENTIAL_NAME}',\
             \"credential.object-store-metadata.generation\"='{CREDENTIAL_GENERATION}',\
             \"credential.object-store-data.consumer-role\"='backend',\
             \"credential.object-store-data.mode\"='static',\
             \"credential.object-store-data.name\"='{CREDENTIAL_NAME}',\
             \"credential.object-store-data.generation\"='{CREDENTIAL_GENERATION}',\
             \"aws.s3.endpoint\"='{}',\
             \"aws.s3.region\"='us-east-1',\
             \"aws.s3.enable_path_style_access\"='true')",
            endpoints.rest_uri, endpoints.rest_warehouse, endpoints.minio_endpoint,
        );
        let fixture = Self {
            rest,
            dynamic_catalog_sql: Some(dynamic_catalog_sql),
            recording: None,
        };
        let launch = fixture.role_config();
        Ok((fixture, launch))
    }

    pub(super) fn static_launch(
        &self,
        scenario_root: &Path,
        catalog: &str,
        rest_uri: &str,
    ) -> Result<ScenarioLaunchConfig> {
        let endpoints = self.rest.endpoints();
        let catalog = preconfigured_rest_catalog(
            catalog,
            rest_uri,
            &endpoints.rest_warehouse,
            &endpoints.minio_endpoint,
            (CREDENTIAL_NAME, CREDENTIAL_GENERATION),
            BTreeMap::new(),
        )?;
        let mut launch = self.role_config();
        install_static_catalogs(scenario_root, &mut launch, &[catalog])?;
        Ok(launch)
    }

    fn role_config(&self) -> ScenarioLaunchConfig {
        let identity = self.rest.static_s3_identity();
        let mut child_environment = CrossProcessChildEnvironment::default();
        for child in [&mut child_environment.fe, &mut child_environment.be] {
            child.insert(ACCESS_KEY_ENV.to_string(), identity.access_key_id.clone());
            child.insert(
                SECRET_KEY_ENV.to_string(),
                identity.secret_access_key.clone(),
            );
        }
        let metadata_credential = format!(
            r#"
[[connector.credentials]]
purpose = "object-store-metadata"
name = "{CREDENTIAL_NAME}"
generation = "{CREDENTIAL_GENERATION}"
kind = "s3"
access_key_id = "${{ENV:{ACCESS_KEY_ENV}}}"
access_key_secret = "${{ENV:{SECRET_KEY_ENV}}}"
"#
        );
        let data_credential =
            metadata_credential.replace("object-store-metadata", "object-store-data");
        ScenarioLaunchConfig {
            child_environment,
            config_overlay: CrossProcessConfigOverlay {
                fe: Some(metadata_credential),
                be: Some(data_credential),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    pub(super) fn start_recorded(
        scenario_root: &Path,
        catalog: &str,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let mut fixture = Self::start_unbound(scenario_root)?;
        fixture.recording = Some(
            novarocks_cluster_harness::recording_rest_catalog::RecordingRestCatalog::start(
                fixture.rest_uri(),
            )?,
        );
        let rest_uri = fixture
            .recording
            .as_ref()
            .context("request recorder missing")?
            .uri();
        let launch = fixture.static_launch(scenario_root, catalog, rest_uri)?;
        Ok((fixture, launch))
    }

    pub(super) fn recorded_requests(
        &self,
    ) -> Result<Vec<novarocks_cluster_harness::recording_rest_catalog::RecordedRestRequest>> {
        self.recording
            .as_ref()
            .context("managed MV fixture has no request recorder")?
            .requests()
    }

    pub(super) fn create_catalog_sql(&self) -> &str {
        self.dynamic_catalog_sql
            .as_deref()
            .expect("only the legacy dynamic listing scenario requests catalog DDL")
    }

    pub(super) fn rest_fixture(&self) -> &IsolatedIcebergRestFixture {
        &self.rest
    }

    pub(super) fn rest_uri(&self) -> &str {
        &self.rest.endpoints().rest_uri
    }

    pub(super) fn shutdown(&mut self) -> Result<()> {
        if let Some(recording) = self.recording.as_mut() {
            recording.shutdown()?;
        }
        self.rest
            .shutdown()
            .context("shutdown private managed MV REST fixture")
    }
}

pub(super) fn preconfigured_rest_catalog(
    catalog: &str,
    rest_uri: &str,
    warehouse: &str,
    endpoint: &str,
    credential: (&str, &str),
    mut properties: BTreeMap<String, String>,
) -> Result<PreconfiguredCatalog> {
    properties.extend([
        ("iceberg.catalog.type".into(), "rest".into()),
        ("uri".into(), rest_uri.into()),
        ("warehouse".into(), warehouse.into()),
        ("aws.s3.endpoint".into(), endpoint.into()),
        ("aws.s3.region".into(), "us-east-1".into()),
        ("aws.s3.enable_path_style_access".into(), "true".into()),
    ]);
    let reference = StaticCredentialReference::try_new(credential.0, credential.1)?;
    let bindings = [
        (
            CatalogCredentialPurpose::ObjectStoreMetadata,
            CredentialConsumerRole::Frontend,
        ),
        (
            CatalogCredentialPurpose::ObjectStoreData,
            CredentialConsumerRole::Backend,
        ),
    ]
    .into_iter()
    .map(|(purpose, role)| {
        CatalogCredentialBinding::try_new(
            purpose,
            role,
            CatalogCredentialMode::Static(reference.clone()),
        )
    })
    .collect::<Result<Vec<_>, _>>()?;
    PreconfiguredCatalog::new(catalog, "iceberg", properties, bindings)
}

pub(super) fn install_static_catalogs(
    scenario_root: &Path,
    launch: &mut ScenarioLaunchConfig,
    catalogs: &[PreconfiguredCatalog],
) -> Result<()> {
    let snapshot =
        PreconfiguredCatalogSnapshot::prepare(&scenario_root.join("catalogs.toml"), catalogs)?;
    launch.config_overlay.fe =
        Some(snapshot.apply_to_fe_config(launch.config_overlay.fe.as_deref().unwrap_or_default())?);
    Ok(())
}

pub(super) fn require_preconfigured_catalog(
    conn: &mut SqlSession,
    catalog: &str,
    deadline: Instant,
) -> Result<()> {
    let probe = format!("USE {catalog}.information_schema");
    loop {
        match conn.execute(&probe) {
            Ok(_) => return Ok(()),
            Err(StatementFailure::Trino(error))
                if error.error_name == "SERVER_STARTING_UP" && Instant::now() < deadline =>
            {
                thread::sleep(
                    POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
                );
            }
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("require preconfigured catalog {catalog} to be ready")
                });
            }
        }
    }
}

pub(super) fn configure_mv_startup_settlement(launch: &mut ScenarioLaunchConfig) -> Result<()> {
    let mut overlay: toml::Table =
        toml::from_str(launch.config_overlay.fe.as_deref().unwrap_or_default())
            .context("parse managed MV FE overlay")?;
    let standalone = overlay
        .entry("standalone_server".to_owned())
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .context("managed MV standalone_server overlay must be a table")?;
    // Keep the restart fixture's maintenance cadence for consuming the
    // settlement declaration, independently of automatic maintenance policy.
    standalone
        .entry("iceberg_maintenance_tick_interval_ms".to_owned())
        .or_insert(toml::Value::Integer(1000));
    launch.config_overlay.fe = Some(toml::to_string(&overlay)?);
    Ok(())
}

pub(super) fn require_fresh_preconfigured_mv_catalog(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
) -> Result<()> {
    let deadline = context.deadline();
    require_preconfigured_catalog(conn, catalog, deadline)?;
    // Catalog projection may still be in flight during the initial MV sweep.
    // The fresh private fixture owns every FE launch and has no earlier effects.
    context.action("settle initial MV name startup for the private catalog");
    context
        .handle()
        .declare_fe_mv_startup_effects_settled(deadline)
        .context("settle the initial managed MV frontend launch")
}

#[derive(Default)]
struct MvManagementReadmission {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for MvManagementReadmission {
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenarios::declarations::for_module(
            "mv_uea7",
            self.name(),
            self.is_explicit_stage(),
            self.is_compatibility_stage(),
        )
    }

    fn name(&self) -> &'static str {
        "mv/management-readmission"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        let (rest, launch) =
            ManagedMvRestFixture::start_for_mv(scenario_root, "uea7_mv_readmission")?;
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        if fixture.is_some() {
            bail!("managed MV fixture was initialized more than once");
        }
        *fixture = Some(rest);
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let mut conn = connect(context)?;
        require_fresh_preconfigured_mv_catalog(context, &mut conn, "uea7_mv_readmission")?;
        execute(
            context,
            &mut conn,
            "create managed MV namespace",
            "CREATE SCHEMA uea7_mv_readmission.ns",
        )?;
        execute(
            context,
            &mut conn,
            "create row-lineage source table",
            "CREATE TABLE uea7_mv_readmission.ns.orders (k1 INT, v2 BIGINT) WITH (format_version = 3)",
        )?;
        execute(
            context,
            &mut conn,
            "insert source rows",
            "INSERT INTO uea7_mv_readmission.ns.orders VALUES (1, 10), (2, 20)",
        )?;
        select_catalog_and_namespace(context, &mut conn, "uea7_mv_readmission")?;
        execute(
            context,
            &mut conn,
            "create document-managed Iceberg MV",
            "CREATE MATERIALIZED VIEW orders_mv WITH (refresh_policy = 'MANUAL') AS SELECT k1, SUM(v2) AS total FROM orders GROUP BY k1",
        )?;
        execute(
            context,
            &mut conn,
            "publish first MV snapshot",
            "REFRESH MATERIALIZED VIEW orders_mv",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, total FROM orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "read first publication before FE restart",
        )?;
        require_status_phase(
            context,
            &mut conn,
            "uea7_mv_readmission",
            "orders_mv",
            "MANAGEABLE",
            "verify the original FE manages the published MV",
        )?;
        drop(conn);

        context.action("restart FE while preserving the private REST catalog and its MV documents");
        let deadline = context.deadline();
        context
            .handle()
            .restart_fe_until(deadline)
            .context("restart FE with the same private REST catalog")?;
        let mut conn = connect(context)?;
        let closed = wait_for_status_phase(
            context,
            &mut conn,
            "uea7_mv_readmission",
            "orders_mv",
            "AWAITING_EFFECT_SETTLEMENT",
            "wait for the new FE to discover the closed MV",
        )?;
        require_property(&closed, "UnsettledEffects", "1")?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, total FROM uea7_mv_readmission.ns.orders_mv ORDER BY k1",
            &[(1, 10), (2, 20)],
            "read lake publication while management is closed",
        )?;
        select_catalog_and_namespace(context, &mut conn, "uea7_mv_readmission")?;
        context.action("verify refresh is refused before readmission");
        let error = match conn.execute("REFRESH MATERIALIZED VIEW orders_mv") {
            Err(error) => error,
            Ok(_) => bail!(
                "closed management accepted refresh before readmission; {}",
                context.diagnostics()
            ),
        };
        let public_error = mv_public_error(&error)?;
        if !public_error
            .message
            .contains("MV target requires a successful fresh Current observation")
        {
            bail!(
                "closed MV refresh returned an unexpected error {error}; {}",
                context.diagnostics()
            );
        }

        // The challenge is process-local and one-use. Read a fresh status,
        // then declare exactly the incarnation that status says is unsettled.
        let status = status(context, &mut conn, "uea7_mv_readmission", "orders_mv")?;
        require_property(&status, "Phase", "AWAITING_EFFECT_SETTLEMENT")?;
        let challenge = property(&status, "Challenge")?;
        let previous_incarnation = property(&status, "UnsettledEffect1Incarnation")?;
        let resume_sql = format!(
            "CALL novarocks_mv_resume_management('uea7_mv_readmission', 'ns', 'orders_mv', \
             '{challenge}', '{previous_incarnation}', 'uea7-system-runner', \
             'the system scenario replaced the declared frontend process before this statement')"
        );
        context.action("declare the previous FE incarnation isolated and readmit the MV");
        let resumed: Vec<(String, Option<String>)> = mv_properties(
            &conn
                .execute(resume_sql)
                .context("resume closed MV through the public management procedure")?,
        )?;
        let settled = property(&resumed, "SettledEffects")?
            .parse::<usize>()
            .context("parse settled effect count")?;
        if settled != 1 {
            bail!(
                "readmission settled {settled} effects, expected one; {}",
                context.diagnostics()
            );
        }
        require_status_phase(
            context,
            &mut conn,
            "uea7_mv_readmission",
            "orders_mv",
            "MANAGEABLE",
            "verify management reopened after canonical Current readmission",
        )?;
        execute(
            context,
            &mut conn,
            "insert source row after readmission",
            "INSERT INTO orders VALUES (1, 5)",
        )?;
        full_refresh_orders(
            context,
            &mut conn,
            "publish an explicit full refresh after readmission",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, total FROM orders_mv ORDER BY k1",
            &[(1, 15), (2, 20)],
            "read second publication after readmission",
        )?;
        context.action(
            "proved restart closure, exact operator readmission, and subsequent publication",
        );
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

pub(super) fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    if context.handle().be_count() != 3 {
        bail!(
            "{} requires native 1FE+3BE, but runner launched {} BE(s)",
            context.name(),
            context.handle().be_count()
        );
    }
    context.action("confirmed native 1FE+3BE topology");
    Ok(())
}

pub(super) fn connect(context: &mut ScenarioContext) -> Result<SqlSession> {
    context.remaining("connect MV SQL client")?;
    context.action("connect through public Trino protocol");
    SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())
        .map_err(Into::into)
}

pub(super) fn execute(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    action: &str,
    sql: &str,
) -> Result<()> {
    context.remaining(action)?;
    context.action(action);
    conn.execute(sql)
        .with_context(|| format!("{action}: {sql}"))
        .map(|_| ())
}

pub(super) fn full_refresh_orders(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    action: &str,
) -> Result<()> {
    context.remaining(action)?;
    context.action(action);
    let catalog = conn
        .session()
        .catalog
        .as_ref()
        .context("FULL refresh has no selected catalog")?;
    let name = format!("{catalog}.incremental_refresh_enabled");
    let qualified = format!(
        "\"{}\".incremental_refresh_enabled",
        catalog.replace('"', "\"\"")
    );
    let restore = match conn.session().properties.get(&name) {
        Some(value) => {
            let prior = value
                .parse::<bool>()
                .context("existing refresh setting is not Boolean")?;
            format!("SET SESSION {qualified} = {prior}")
        }
        None => format!("RESET SESSION {qualified}"),
    };
    conn.execute(format!("SET SESSION {qualified} = false"))
        .context("disable incremental refresh for this System statement")?;
    let refresh = conn.execute("REFRESH MATERIALIZED VIEW orders_mv");
    let cleanup = conn
        .execute(restore)
        .map(|_| ())
        .context("restore incremental refresh setting");
    mv_response_with_cleanup(refresh, cleanup)?
        .with_context(|| action.to_owned())
        .map(|_| ())
}

pub(super) fn select_catalog_and_namespace(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
) -> Result<()> {
    execute(
        context,
        conn,
        "select managed MV catalog and namespace",
        &format!("USE {catalog}.ns"),
    )
}

pub(super) fn assert_rows(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    sql: &str,
    expected: &[(i32, i64)],
    action: &str,
) -> Result<()> {
    context.remaining(action)?;
    context.action(action);
    let actual: Vec<(i32, i64)> = mv_rows(
        &conn
            .execute(sql)
            .with_context(|| format!("{action}: {sql}"))?,
    )?;
    if actual != expected {
        bail!(
            "{action} returned {actual:?}, expected {expected:?}; {}",
            context.diagnostics()
        );
    }
    Ok(())
}

pub(super) fn status(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    mv: &str,
) -> Result<Vec<(String, Option<String>)>> {
    context.remaining("read managed MV status")?;
    mv_properties(
        &conn
            .execute(format!(
                "CALL novarocks_mv_management_status('{catalog}', 'ns', '{mv}')"
            ))
            .context("read managed MV status")?,
    )
}

pub(super) fn mv_public_error(
    failure: &StatementFailure,
) -> Result<&novarocks_test_trino_client::TrinoError> {
    let StatementFailure::Trino(error) = failure else {
        bail!("expected the original MV SQL business refusal, got {failure}")
    };
    Ok(error)
}
pub(super) fn mv_properties(result: &StatementResult) -> Result<Vec<(String, Option<String>)>> {
    anyhow::ensure!(
        result.is_result_set()
            && result.columns.len() == 2
            && result
                .columns
                .iter()
                .all(|column| column.type_signature.raw_type == "varchar"),
        "MV procedure did not retain its two declared text columns: {result:?}"
    );
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(key), TrinoValue::Text(value)] => {
                Ok((key.clone(), Some(value.clone())))
            }
            [TrinoValue::Text(key), TrinoValue::Null] => Ok((key.clone(), None)),
            row => bail!("MV property procedure changed its Text/nullable Text row: {row:?}"),
        })
        .collect()
}
pub(super) fn mv_rows(result: &StatementResult) -> Result<Vec<(i32, i64)>> {
    anyhow::ensure!(
        result.is_result_set() && result.columns.len() == 2,
        "MV data query omitted its two columns: {result:?}"
    );
    for (column, expected) in result.columns.iter().zip(["integer", "bigint"]) {
        anyhow::ensure!(
            column.type_signature.raw_type == expected
                && column.type_signature.arguments.is_empty(),
            "MV data column changed its declared type {expected}: {column:?}"
        );
    }
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(key), TrinoValue::Integer(value)] => {
                Ok((i32::try_from(*key)?, *value))
            }
            row => bail!("MV data query changed its non-null INT/BIGINT row: {row:?}"),
        })
        .collect()
}
pub(super) fn mv_text_lines(result: &StatementResult) -> Result<Vec<(String,)>> {
    anyhow::ensure!(
        result.is_result_set()
            && result.columns.len() == 1
            && result.columns[0].type_signature.raw_type == "varchar",
        "MV EXPLAIN must retain its declared text column: {result:?}"
    );
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(line)] => Ok((line.clone(),)),
            row => bail!("MV EXPLAIN changed its text line: {row:?}"),
        })
        .collect()
}

pub(super) fn property<'a>(rows: &'a [(String, Option<String>)], name: &str) -> Result<&'a str> {
    rows.iter()
        .find(|(key, _)| key == name)
        .and_then(|(_, value)| value.as_deref())
        .filter(|value| !value.is_empty())
        .with_context(|| format!("managed MV status is missing {name}: {rows:?}"))
}

pub(super) fn require_property(
    rows: &[(String, Option<String>)],
    name: &str,
    expected: &str,
) -> Result<()> {
    let actual = property(rows, name)?;
    if actual != expected {
        bail!("managed MV {name} is {actual:?}, expected {expected:?}: {rows:?}");
    }
    Ok(())
}

pub(super) fn require_status_phase(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    mv: &str,
    expected: &str,
    action: &str,
) -> Result<Vec<(String, Option<String>)>> {
    context.action(action);
    let rows = status(context, conn, catalog, mv)?;
    require_property(&rows, "Phase", expected)?;
    Ok(rows)
}

pub(super) fn wait_for_status_phase(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    catalog: &str,
    mv: &str,
    expected: &str,
    action: &str,
) -> Result<Vec<(String, Option<String>)>> {
    context.action(action);
    let mut last = String::new();
    while context.remaining(action).is_ok() {
        match status(context, conn, catalog, mv) {
            Ok(rows) if property(&rows, "Phase").ok() == Some(expected) => return Ok(rows),
            Ok(rows) => last = format!("{rows:?}"),
            Err(error) => last = error.to_string(),
        }
        thread::sleep(POLL_INTERVAL);
    }
    bail!(
        "timed out waiting for {action}: expected phase {expected}, last observation {last}; {}",
        context.diagnostics()
    )
}
