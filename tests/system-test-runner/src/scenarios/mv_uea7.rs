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
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::RoleTarget;
use novarocks_cluster_harness::delayed_s3::{DelayedS3Config, DelayedS3Proxy};
use novarocks_cluster_harness::isolated_iceberg_rest::{
    FixtureObjectStore, IsolatedIcebergRestFixture, LocalWarehouseRestFixture,
    oss::{OssConfig, OssWarehouse},
    shared_minio::{SharedMinio, SharedMvWarehouse},
};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_cluster_harness::s3_write_fault::S3WriteFault;
use novarocks_cluster_harness::{CrossProcessChildEnvironment, TestClusterOwner};
use std::collections::BTreeMap;
use std::path::Path;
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

const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Owns a private REST catalog and its isolated warehouse through teardown.
/// A restarted FE must see the same catalog and object store.
pub(super) struct ManagedMvRestFixture {
    rest: ManagedStorage,
    view_storage: bool,
    recording: Option<novarocks_cluster_harness::recording_rest_catalog::RecordingRestCatalog>,
}

enum ManagedStorage {
    Compose(Box<IsolatedIcebergRestFixture>),
    Shared(Box<SharedMvWarehouse>),
    Oss(Box<(OssWarehouse, LocalWarehouseRestFixture)>),
}

#[derive(Clone)]
pub(super) enum MvObjectStore {
    Local(FixtureObjectStore),
    Oss(OssWarehouse),
}

impl MvObjectStore {
    pub(super) fn metadata_files(
        &self,
        location: &str,
    ) -> Result<std::collections::BTreeSet<String>> {
        match self {
            Self::Local(store) => store.metadata_files(location),
            Self::Oss(store) => store.metadata_files(location),
        }
    }

    pub(super) fn table_files(&self, location: &str) -> Result<std::collections::BTreeSet<String>> {
        match self {
            Self::Local(store) => store.table_files(location),
            Self::Oss(store) => store.table_files(location),
        }
    }

    pub(super) fn exists(&self, location: &str) -> Result<bool> {
        match self {
            Self::Local(store) => store.exists(location),
            Self::Oss(store) => store.exists(location),
        }
    }

    pub(super) fn delete(&self, location: &str) -> Result<()> {
        match self {
            Self::Local(store) => store.delete(location),
            Self::Oss(store) => store.delete(location),
        }
    }

    pub(super) fn write(&self, location: &str, bytes: Vec<u8>) -> Result<()> {
        match self {
            Self::Local(store) => store.write(location, bytes),
            Self::Oss(store) => store.write(location, &bytes),
        }
    }

    pub(super) fn read(&self, location: &str) -> Result<Option<Vec<u8>>> {
        match self {
            Self::Local(store) => store.read(location),
            Self::Oss(store) => store.read(location),
        }
    }
}

impl ManagedMvRestFixture {
    pub(super) fn start_with_selected_storage(root: &Path, deadline: Instant) -> Result<Self> {
        match Self::start_shared_warehouse(root, deadline)? {
            Some(rest) => Ok(rest),
            None => Ok(Self {
                rest: ManagedStorage::Shared(Box::new(
                    SharedMinio::load()?.start(root, deadline, true)?,
                )),
                view_storage: true,
                recording: None,
            }),
        }
    }

    /// Scenarios keep their original local warehouse when no shared store was selected.
    pub(super) fn start_shared_warehouse(root: &Path, deadline: Instant) -> Result<Option<Self>> {
        if !OssConfig::selected()? {
            return Ok(None);
        }
        Ok(Some(Self {
            rest: ManagedStorage::Oss(Box::new(OssWarehouse::start(root, deadline, true)?)),
            view_storage: true,
            recording: None,
        }))
    }

    pub(super) fn mv_object_store(&self) -> MvObjectStore {
        match &self.rest {
            ManagedStorage::Shared(rest) => MvObjectStore::Local(rest.store()),
            ManagedStorage::Compose(rest) => MvObjectStore::Local(rest.object_store()),
            ManagedStorage::Oss(rest) => MvObjectStore::Oss(rest.0.clone()),
        }
    }

    pub(super) fn object_proxy(&self) -> Result<S3WriteFault> {
        let timeout = Duration::from_secs(30);
        match &self.rest {
            ManagedStorage::Shared(rest) => S3WriteFault::start(rest.endpoint(), timeout),
            ManagedStorage::Compose(rest) => {
                S3WriteFault::start(&rest.endpoints().minio_endpoint, timeout)
            }
            ManagedStorage::Oss(rest) => {
                S3WriteFault::start_oss(&rest.0.config.bucket, &rest.0.config.region, timeout)
            }
        }
    }

    pub(super) fn delayed_object_proxy(&self) -> Result<DelayedS3Proxy> {
        match &self.rest {
            ManagedStorage::Shared(rest) => DelayedS3Proxy::start(DelayedS3Config {
                downstream: rest.endpoint().to_owned(),
                delay: Duration::ZERO,
            }),
            ManagedStorage::Compose(rest) => DelayedS3Proxy::start(DelayedS3Config {
                downstream: rest.endpoints().minio_endpoint.clone(),
                delay: Duration::ZERO,
            }),
            ManagedStorage::Oss(rest) => DelayedS3Proxy::start_oss(
                &rest.0.config.bucket,
                &rest.0.config.region,
                Duration::ZERO,
            ),
        }
    }

    pub(super) fn start(
        scenario_root: &Path,
        catalog: &str,
        deadline: std::time::Instant,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let fixture = Self::start_with_selected_storage(scenario_root, deadline)?;
        let launch = fixture.static_launch(scenario_root, catalog, fixture.rest_uri())?;
        Ok((fixture, launch))
    }

    pub(super) fn start_stock(
        scenario_root: &Path,
        catalog: &str,
        deadline: std::time::Instant,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        let fixture = if OssConfig::selected()? {
            Self {
                rest: ManagedStorage::Oss(Box::new(OssWarehouse::start(
                    scenario_root,
                    deadline,
                    false,
                )?)),
                view_storage: false,
                recording: None,
            }
        } else {
            Self {
                rest: ManagedStorage::Shared(Box::new(SharedMinio::load()?.start(
                    scenario_root,
                    deadline,
                    false,
                )?)),
                view_storage: false,
                recording: None,
            }
        };
        let launch = fixture.static_launch(scenario_root, catalog, fixture.rest_uri())?;
        Ok((fixture, launch))
    }

    pub(super) fn start_unbound(
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<Self> {
        Self::start_unbound_for_storage(scenario_root, deadline, true)
    }

    /// The private services together with their Spark client.
    pub(super) fn start_with_spark_unbound(
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<Self> {
        let rest = IsolatedIcebergRestFixture::start_with_spark_until(scenario_root, deadline)
            .context("start private Iceberg REST, MinIO and Spark for managed MV")?;
        Ok(Self {
            rest: ManagedStorage::Compose(Box::new(rest)),
            view_storage: true,
            recording: None,
        })
    }

    pub(super) fn start_stock_unbound(
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<Self> {
        Self::start_unbound_for_storage(scenario_root, deadline, false)
    }

    fn start_unbound_for_storage(
        scenario_root: &Path,
        deadline: std::time::Instant,
        view_storage: bool,
    ) -> Result<Self> {
        let rest = IsolatedIcebergRestFixture::start_until(scenario_root, deadline)
            .context("start private Iceberg REST and MinIO fixture for managed MV")?;
        Ok(Self {
            rest: ManagedStorage::Compose(Box::new(rest)),
            view_storage,
            recording: None,
        })
    }

    pub(super) fn static_launch(
        &self,
        scenario_root: &Path,
        catalog: &str,
        rest_uri: &str,
    ) -> Result<ScenarioLaunchConfig> {
        self.static_launch_at(&scenario_root.join("managed-catalog"), catalog, rest_uri)
    }

    pub(super) fn static_launch_at(
        &self,
        declaration_root: &Path,
        catalog: &str,
        rest_uri: &str,
    ) -> Result<ScenarioLaunchConfig> {
        self.launch_catalog(
            declaration_root,
            &[catalog],
            rest_uri,
            None,
            BTreeMap::new(),
        )
    }

    pub(super) fn object_store_endpoint(&self) -> Result<&str> {
        Ok(&self.rest_fixture()?.endpoints().minio_endpoint)
    }

    pub(super) fn static_launch_with_s3(
        &self,
        declaration_root: &Path,
        catalog: &str,
        rest_uri: &str,
        object_store_endpoint: &str,
    ) -> Result<ScenarioLaunchConfig> {
        self.static_launch_with_properties(
            declaration_root,
            catalog,
            rest_uri,
            object_store_endpoint,
            BTreeMap::new(),
        )
    }

    pub(super) fn static_launch_with_properties(
        &self,
        declaration_root: &Path,
        catalog: &str,
        rest_uri: &str,
        object_store_endpoint: &str,
        properties: BTreeMap<String, String>,
    ) -> Result<ScenarioLaunchConfig> {
        self.launch_catalog(
            declaration_root,
            &[catalog],
            rest_uri,
            Some(object_store_endpoint),
            properties,
        )
    }

    pub(super) fn launch_catalog(
        &self,
        declaration_root: &Path,
        names: &[&str],
        rest_uri: &str,
        object_store_override: Option<&str>,
        properties: BTreeMap<String, String>,
    ) -> Result<ScenarioLaunchConfig> {
        let mut catalogs = ManagedCatalogs::default();
        for &catalog in names {
            catalogs.add(
                self,
                catalog,
                rest_uri,
                object_store_override,
                properties.clone(),
            );
        }
        catalogs.install(declaration_root)
    }

    pub(super) fn warehouse(&self) -> &str {
        match &self.rest {
            ManagedStorage::Shared(rest) => rest.warehouse(),
            ManagedStorage::Compose(rest) if self.view_storage => {
                &rest.endpoints().rest_mv_warehouse
            }
            ManagedStorage::Compose(rest) => &rest.endpoints().rest_warehouse,
            ManagedStorage::Oss(storage) => &storage.0.warehouse,
        }
    }

    /// Put a request recorder in front of this fixture's catalog and launch
    /// the roles against the recorder.
    pub(super) fn launch_recorded(
        mut self,
        scenario_root: &Path,
        catalog: &str,
    ) -> Result<(Self, ScenarioLaunchConfig)> {
        self.recording = Some(
            novarocks_cluster_harness::recording_rest_catalog::RecordingRestCatalog::start(
                self.rest_uri(),
            )?,
        );
        let rest_uri = self
            .recording
            .as_ref()
            .context("request recorder missing")?
            .uri();
        let launch = self.static_launch(scenario_root, catalog, rest_uri)?;
        Ok((self, launch))
    }

    pub(super) fn recorded_requests(
        &self,
    ) -> Result<Vec<novarocks_cluster_harness::recording_rest_catalog::RecordedRestRequest>> {
        self.recording
            .as_ref()
            .context("managed MV fixture has no request recorder")?
            .requests()
    }

    pub(super) fn recorded_forwarding(
        &self,
    ) -> Result<Vec<novarocks_cluster_harness::recording_rest_catalog::RecordedRestForwarding>>
    {
        self.recording
            .as_ref()
            .context("managed MV fixture has no request recorder")?
            .forwarding_observations()
    }

    pub(super) fn rest_fixture(&self) -> Result<&IsolatedIcebergRestFixture> {
        match &self.rest {
            ManagedStorage::Compose(rest) => Ok(rest),
            ManagedStorage::Oss(_) | ManagedStorage::Shared(_) => {
                bail!("this fixture requires a local Compose object store")
            }
        }
    }

    pub(super) fn rest_uri(&self) -> &str {
        let endpoints = match &self.rest {
            ManagedStorage::Shared(rest) => return rest.uri(),
            ManagedStorage::Compose(rest) => rest.endpoints(),
            ManagedStorage::Oss(storage) => return storage.1.uri(),
        };
        if self.view_storage {
            &endpoints.rest_mv_uri
        } else {
            &endpoints.rest_uri
        }
    }

    pub(super) fn shutdown(&mut self) -> Result<()> {
        if let Some(recording) = self.recording.as_mut() {
            recording.shutdown()?;
        }
        match &mut self.rest {
            ManagedStorage::Shared(rest) => rest.shutdown(),
            ManagedStorage::Compose(rest) => rest
                .shutdown()
                .context("shutdown private managed MV REST fixture"),
            ManagedStorage::Oss(storage) => {
                storage.1.shutdown()?;
                storage.0.cleanup()
            }
        }
    }
}

/// A deployment may observe multiple lakes. Give each catalog its own
/// warehouse scope, including when the ECS role and bucket are shared.
#[derive(Default)]
pub(super) struct ManagedCatalogs {
    definitions: Vec<RoleCatalogFixture>,
    scopes: BTreeMap<String, Vec<String>>,
    environment: CrossProcessChildEnvironment,
}

impl ManagedCatalogs {
    pub(super) fn add(
        &mut self,
        fixture: &ManagedMvRestFixture,
        catalog: &str,
        rest_uri: &str,
        proxy: Option<&str>,
        properties: BTreeMap<String, String>,
    ) {
        let (endpoint, identity) = match &fixture.rest {
            ManagedStorage::Oss(storage) => {
                if let Some(proxy) = proxy {
                    for env in [&mut self.environment.fe, &mut self.environment.be] {
                        env.insert("HTTP_PROXY".into(), proxy.into());
                        env.insert("http_proxy".into(), proxy.into());
                    }
                }
                self.definitions.push(oss_catalog(
                    &storage.0,
                    catalog,
                    rest_uri,
                    proxy,
                    properties,
                    fixture.view_storage,
                    &mut self.scopes,
                ));
                return;
            }
            ManagedStorage::Compose(rest) => (
                rest.endpoints().minio_endpoint.as_str(),
                rest.static_s3_identity(),
            ),
            ManagedStorage::Shared(rest) => (rest.endpoint(), rest.identity().clone()),
        };
        let prefix = format!("NOVAROCKS_{}_S3", catalog.to_ascii_uppercase());
        let access = format!("{prefix}_ACCESS_KEY_ID");
        let secret = format!("{prefix}_SECRET_ACCESS_KEY");
        for env in [&mut self.environment.fe, &mut self.environment.be] {
            env.insert(access.clone(), identity.access_key_id.clone());
            env.insert(secret.clone(), identity.secret_access_key.clone());
        }
        let mut definition = role_local_rest_catalog(
            catalog,
            rest_uri,
            fixture.warehouse(),
            proxy.unwrap_or(endpoint),
            (&access, &secret),
            properties,
        );
        definition.extension = fixture.view_storage.then(|| {
            BTreeMap::from([(
                "iceberg.rest.view-storage-table.enabled".into(),
                "true".into(),
            )])
        });
        self.definitions.push(definition);
    }

    pub(super) fn install(self, root: &Path) -> Result<ScenarioLaunchConfig> {
        std::fs::create_dir(root).context("create managed REST role input root")?;
        let mut launch = ScenarioLaunchConfig {
            child_environment: self.environment,
            ..Default::default()
        };
        for (name, target) in [
            ("role-catalog-fe", RoleTarget::Fe),
            ("role-catalog-be", RoleTarget::AllBe),
        ] {
            let directory = PreparedRoleCatalogDirectory::prepare_with_scope_files(
                &root.join(name),
                &self.definitions,
                &self.scopes,
            )?;
            directory.apply_to_overlay(&mut launch.config_overlay, target);
        }
        Ok(launch)
    }
}

fn oss_catalog(
    storage: &OssWarehouse,
    catalog: &str,
    rest_uri: &str,
    proxy: Option<&str>,
    mut properties: BTreeMap<String, String>,
    view_storage: bool,
    scopes: &mut BTreeMap<String, Vec<String>>,
) -> RoleCatalogFixture {
    let region = &storage.config.region;
    // Only the local observation proxy needs to see the signed HTTP request.
    let scheme = if proxy.is_some() { "http" } else { "https" };
    properties.extend([
        ("connector.name".into(), "iceberg".into()),
        ("iceberg.catalog.type".into(), "rest".into()),
        ("iceberg.rest-catalog.uri".into(), rest_uri.into()),
        (
            "iceberg.rest-catalog.warehouse".into(),
            storage.warehouse.clone(),
        ),
        ("fs.s3.enabled".into(), "true".into()),
        (
            "s3.endpoint".into(),
            format!("{scheme}://oss-{region}-internal.aliyuncs.com"),
        ),
        ("s3.region".into(), region.clone()),
        ("s3.path-style-access".into(), "false".into()),
    ]);
    let scope = format!("storage-scope-{}.json", scopes.len());
    scopes.insert(scope.clone(), vec![format!("{}/", storage.warehouse)]);
    let mut extension = BTreeMap::from([
        ("s3.storage-protocol".into(), "oss".into()),
        ("s3.credential-source".into(), "aliyun-ecs-ram-role".into()),
        ("s3.role-name".into(), storage.config.role_name.clone()),
        ("s3.metadata.scope-prefixes-file".into(), scope.clone()),
        ("s3.data.scope-prefixes-file".into(), scope),
    ]);
    if view_storage {
        extension.insert(
            "iceberg.rest.view-storage-table.enabled".into(),
            "true".into(),
        );
    }
    RoleCatalogFixture {
        name: catalog.into(),
        properties,
        trino_compatible: true,
        extension: Some(extension),
    }
}

pub(super) fn role_local_rest_catalog(
    name: &str,
    rest_uri: &str,
    warehouse: &str,
    s3_endpoint: &str,
    credential_environment: (&str, &str),
    mut properties: BTreeMap<String, String>,
) -> RoleCatalogFixture {
    let (access_key, secret_key) = credential_environment;
    properties.extend([
        ("connector.name".into(), "iceberg".into()),
        ("iceberg.catalog.type".into(), "rest".into()),
        ("iceberg.rest-catalog.uri".into(), rest_uri.into()),
        ("iceberg.rest-catalog.warehouse".into(), warehouse.into()),
        ("fs.s3.enabled".into(), "true".into()),
        ("s3.endpoint".into(), s3_endpoint.into()),
        ("s3.region".into(), "us-east-1".into()),
        ("s3.path-style-access".into(), "true".into()),
        ("s3.aws-access-key".into(), format!("${{ENV:{access_key}}}")),
        ("s3.aws-secret-key".into(), format!("${{ENV:{secret_key}}}")),
    ]);
    RoleCatalogFixture {
        name: name.into(),
        properties,
        extension: None,
        trino_compatible: true,
    }
}

pub(super) fn install_role_local_catalogs(
    root: &Path,
    launch: &mut ScenarioLaunchConfig,
    catalogs: &[RoleCatalogFixture],
) -> Result<()> {
    let fe = PreparedRoleCatalogDirectory::prepare(&root.join("role-catalog-fe"), catalogs)?;
    let be = PreparedRoleCatalogDirectory::prepare(&root.join("role-catalog-be"), catalogs)?;
    let overlay = &mut launch.config_overlay;
    fe.apply_to_overlay(overlay, RoleTarget::Fe);
    be.apply_to_overlay(overlay, RoleTarget::AllBe);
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

pub(super) fn require_three_backends(context: &mut ScenarioContext) -> Result<()> {
    if context.handle().be_count() != 3 {
        bail!(
            "{} requires 1FE+3BE, but runner launched {} BE(s)",
            context.name(),
            context.handle().be_count()
        );
    }
    context.action("confirmed 1FE+3BE topology");
    Ok(())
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
    let result = conn
        .execute(format!(
            "SELECT manageability, data_eligibility \
         FROM system.runtime.materialized_view_states \
         WHERE catalog_name = '{catalog}' AND schema_name = 'ns' AND name = '{mv}'"
        ))
        .context("read exact managed MV status")?;
    let [row] = result.rows.as_slice() else {
        bail!("expected one exact MV status row");
    };
    let [TrinoValue::Text(phase), TrinoValue::Text(eligibility)] = row.as_slice() else {
        bail!("MV state table returned an unexpected row: {row:?}");
    };
    Ok(vec![
        ("Phase".into(), Some(phase.clone())),
        ("DataEligibility".into(), Some(eligibility.clone())),
    ])
}

pub(super) fn mv_public_error(
    failure: &StatementFailure,
) -> Result<&novarocks_test_trino_client::TrinoError> {
    let StatementFailure::Trino(error) = failure else {
        bail!("expected the original MV SQL business refusal, got {failure}")
    };
    Ok(error)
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
