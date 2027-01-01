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

//! Server-owned connector manifest and role-local factory projection.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use anyhow::Context;
use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::{
    ConnectorControlRoleBindingFactory, ConnectorExecutionRoleBindingFactory,
};
use novarocks_connector_api::{
    PureConnectorManifestEntry, PureConnectorProgramCatalog, PureConnectorProgramDefinition,
};
use novarocks_connector_types::{ConnectorCodecError, ConnectorName};
use novarocks_iceberg::commit::write_stack::{
    IcebergWriteLayoutRecipeCompiler, IcebergWriteRecipeCompiler,
};
use novarocks_iceberg::resources::IcebergMetadataResources;
use novarocks_iceberg::role_binding::IcebergControlCatalogDeployment;
use novarocks_iceberg::typed_read::codec::IcebergReadRecipeCompiler;
use novarocks_iceberg::{
    IcebergControlRoleBindingFactory, IcebergExecutionRestAuthority,
    IcebergExecutionRoleBindingFactory,
};
use novarocks_paimon::role_binding::{
    PaimonControlRoleBindingFactory, PaimonExecutionRoleBindingFactory,
};
use novarocks_query::sql::session::registry::{
    CatalogPropertyDeclarationFactory, EmptyCatalogPropertyDeclarationFactory,
    SessionPropertyBaseline, SessionPropertyRegistry,
};

use crate::app_config::NovaRocksConfig;
use crate::deployment_config::{
    PreparedCatalogDeployment, PreparedRoleCatalog, RoleIcebergCatalog,
};
use crate::roles::authorization::CatalogPolicies;
use crate::scan_io::ScanIoServices;
use crate::static_plan::CompositionControl;

/// The product inputs shared by every registered role-local builder.
/// Observation slots are inert until the role's exact session is authorized.
struct ConnectorFactoryInput<'a> {
    access_control: &'a CatalogPolicies,
    config: &'a NovaRocksConfig,
    runtime: tokio::runtime::Handle,
    filesystem: &'a novarocks_fs::FsAccessResources,
    #[cfg(novarocks_dev_controls)]
    test_slots: &'a crate::connector_test_slots::ConnectorTestSlots,
}

type ControlFactoryBuilder =
    fn(&ConnectorFactoryInput<'_>) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>>;
type ExecutionFactoryBuilder = fn(
    &ConnectorFactoryInput<'_>,
    &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>>;
/// Builds a connector's pure program ports. They compile frozen facts and bind no instance.
type PureProgramBuilder = fn(ConnectorName) -> PureConnectorProgramDefinition<ConnectorCodecError>;

type MetadataIoGeometryBuilder = fn() -> Result<
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry,
    novarocks_connector_types::ConnectorError,
>;

#[derive(Clone, Copy)]
struct PureProgramEntry {
    build: PureProgramBuilder,
    read: bool,
    write: bool,
    write_layout: bool,
}

#[derive(Clone, Copy)]
struct ConnectorBuilderDefinition {
    connector_name: &'static str,
    control: Option<ControlFactoryBuilder>,
    execution: Option<ExecutionFactoryBuilder>,
    // Design: ADR-0200 (docs/adr/ADR-0200-upstream-iceberg-backports-and-provider-suspension.md)
    pure: Option<PureProgramEntry>,
    metadata_io_geometry: Option<MetadataIoGeometryBuilder>,
    write_io_geometry: Option<MetadataIoGeometryBuilder>,
    read_io_geometry: Option<MetadataIoGeometryBuilder>,
    staged_create_source_bytes:
        Option<fn() -> Result<u64, novarocks_connector_types::ConnectorError>>,
}

struct SealedConnectorBuilder {
    connector_name: ConnectorName,
    control: ControlFactoryBuilder,
    execution: ExecutionFactoryBuilder,
    // Design: ADR-0200 (docs/adr/ADR-0200-upstream-iceberg-backports-and-provider-suspension.md)
    pure: Option<PureProgramEntry>,
    metadata_io_geometry: Option<MetadataIoGeometryBuilder>,
    write_io_geometry: Option<MetadataIoGeometryBuilder>,
    read_io_geometry: Option<MetadataIoGeometryBuilder>,
    staged_create_source_bytes:
        Option<fn() -> Result<u64, novarocks_connector_types::ConnectorError>>,
}

// Design: ADR-0139 (docs/adr/ADR-0139-sealed-active-provider-manifest.md)
// Design: ADR-0308 (docs/adr/ADR-0308-scope-native-execution-formats-to-the-release.md)
const CONNECTOR_BUILDERS: &[ConnectorBuilderDefinition] = &[
    ConnectorBuilderDefinition {
        connector_name: novarocks_iceberg::CONNECTOR_NAME,
        control: Some(build_iceberg_control_factory),
        execution: Some(build_iceberg_execution_factory),
        pure: Some(PureProgramEntry {
            build: iceberg_pure_program,
            read: true,
            write: true,
            write_layout: true,
        }),
        metadata_io_geometry: Some(novarocks_iceberg::metadata_maintenance_io_geometry),
        write_io_geometry: Some(novarocks_iceberg::write_control_io_geometry),
        read_io_geometry: Some(novarocks_iceberg::read_io_geometry),
        staged_create_source_bytes: Some(
            novarocks_iceberg::catalog_control::staged_create::staged_create_async_source_bytes,
        ),
    },
    ConnectorBuilderDefinition {
        connector_name: novarocks_mysql::CONNECTOR_NAME,
        control: Some(build_mysql_control_factory),
        execution: Some(build_mysql_execution_factory),
        pure: Some(PureProgramEntry {
            build: mysql_pure_program,
            read: true,
            write: true,
            write_layout: false,
        }),
        metadata_io_geometry: None,
        write_io_geometry: Some(novarocks_mysql::read_io_geometry),
        read_io_geometry: Some(novarocks_mysql::read_io_geometry),
        staged_create_source_bytes: None,
    },
    ConnectorBuilderDefinition {
        connector_name: novarocks_hive::CONNECTOR_NAME,
        control: Some(build_hive_control_factory),
        execution: Some(build_hive_execution_factory),
        pure: Some(PureProgramEntry {
            build: hive_pure_program,
            read: true,
            write: false,
            write_layout: false,
        }),
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: Some(novarocks_hive::read_io_geometry),
        staged_create_source_bytes: None,
    },
    ConnectorBuilderDefinition {
        connector_name: novarocks_paimon::CONNECTOR_NAME,
        control: Some(build_paimon_control_factory),
        execution: Some(build_paimon_execution_factory),
        pure: None,
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: None,
        staged_create_source_bytes: None,
    },
];

/// One immutable manifest for the active connectors and their role-local builders.
///
/// Sealing validates the entries without building resources. Each role invokes
/// its own builders when projecting the sealed manifest.
pub struct ConnectorManifest {
    builders: Arc<[SealedConnectorBuilder]>,
}

impl ConnectorManifest {
    pub fn seal() -> anyhow::Result<Self> {
        Self::seal_definitions(CONNECTOR_BUILDERS)
    }

    fn seal_definitions(definitions: &[ConnectorBuilderDefinition]) -> anyhow::Result<Self> {
        let mut builders = Vec::with_capacity(definitions.len());
        for definition in definitions {
            let connector_name =
                ConnectorName::parse(definition.connector_name).with_context(|| {
                    format!("invalid connector identity `{}`", definition.connector_name)
                })?;
            let control = definition.control.ok_or_else(|| {
                anyhow::anyhow!(
                    "connector `{}` has no FE control factory builder",
                    connector_name.as_str()
                )
            })?;
            let execution = definition.execution.ok_or_else(|| {
                anyhow::anyhow!(
                    "connector `{}` has no BE execution factory builder",
                    connector_name.as_str()
                )
            })?;
            builders.push(SealedConnectorBuilder {
                connector_name,
                control,
                execution,
                pure: definition.pure,
                metadata_io_geometry: definition.metadata_io_geometry,
                write_io_geometry: definition.write_io_geometry,
                read_io_geometry: definition.read_io_geometry,
                staged_create_source_bytes: definition.staged_create_source_bytes,
            });
        }

        builders.sort_by(|left, right| left.connector_name.cmp(&right.connector_name));
        for entries in builders.windows(2) {
            anyhow::ensure!(
                entries[0].connector_name != entries[1].connector_name,
                "connector `{}` is registered more than once",
                entries[0].connector_name.as_str()
            );
        }
        Ok(Self {
            builders: Arc::from(builders),
        })
    }

    /// Pure fixed backing of the original active metadata action factory.
    /// This does not bind a catalog generation, route, or runtime capability.
    pub fn metadata_maintenance_io_geometry(
        &self,
    ) -> anyhow::Result<novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry>
    {
        let mut authors = self.builders.iter().filter_map(|builder| {
            builder
                .metadata_io_geometry
                .map(|quote| (&builder.connector_name, quote))
        });
        let (connector, quote) = authors.next().ok_or_else(|| {
            anyhow::anyhow!("server manifest has no metadata I/O geometry author")
        })?;
        anyhow::ensure!(
            authors.next().is_none(),
            "multiple metadata I/O factories require explicit composition"
        );
        quote().with_context(|| format!("quote `{}` metadata I/O factory", connector.as_str()))
    }

    /// Fixed maxima of the actual enabled statement factories. Each original
    /// root owns one statement action; no Connector is inferred from a catalog.
    pub fn statement_io_geometry(
        &self,
    ) -> anyhow::Result<novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry>
    {
        let mut maximum: Option<
            novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry,
        > = None;
        for builder in self.builders.iter() {
            for quote in [
                builder.metadata_io_geometry,
                builder.write_io_geometry,
                builder.read_io_geometry,
            ]
            .into_iter()
            .flatten()
            {
                let actual = quote().with_context(|| {
                    format!(
                        "quote `{}` statement I/O factory",
                        builder.connector_name.as_str()
                    )
                })?;
                maximum = Some(match maximum {
                    None => actual,
                    Some(old) => {
                        novarocks_connector_api::connector::ConnectorMetadataMaintenanceIoGeometry::new(
                            old.max_concurrent_io().max(actual.max_concurrent_io()),
                            old.metadata_bytes().max(actual.metadata_bytes()),
                            old.initial_owned_bytes().max(actual.initial_owned_bytes()),
                        )
                    }
                });
            }
        }
        maximum.ok_or_else(|| {
            anyhow::anyhow!("server manifest has no enabled statement I/O geometry author")
        })
    }

    /// Pure fixed Source backing from each active staged-create implementation.
    /// No generation, SDK runtime, route or catalog session is constructed.
    pub fn staged_create_source_bytes(&self) -> anyhow::Result<u64> {
        let mut maximum = None;
        for builder in self.builders.iter() {
            if let Some(quote) = builder.staged_create_source_bytes {
                let actual = quote().with_context(|| {
                    format!(
                        "quote `{}` staged-create Source backing",
                        builder.connector_name.as_str()
                    )
                })?;
                anyhow::ensure!(actual != 0, "staged-create Source backing must be positive");
                maximum = Some(maximum.map_or(actual, |old: u64| old.max(actual)));
            }
        }
        maximum.ok_or_else(|| anyhow::anyhow!("server manifest has no staged-create Source author"))
    }

    pub fn compose_control_factories(
        &self,
        access_control: &CatalogPolicies,
        config: &NovaRocksConfig,
        runtime: tokio::runtime::Handle,
        filesystem: &novarocks_fs::FsAccessResources,
        #[cfg(novarocks_dev_controls)] test_slots: &crate::connector_test_slots::ConnectorTestSlots,
    ) -> anyhow::Result<Vec<Arc<dyn ConnectorControlRoleBindingFactory>>> {
        let input = ConnectorFactoryInput {
            access_control,
            config,
            runtime,
            filesystem,
            #[cfg(novarocks_dev_controls)]
            test_slots,
        };
        self.builders
            .iter()
            .map(|builder| {
                let factory = (builder.control)(&input).with_context(|| {
                    format!("compose `{}` FE factory", builder.connector_name.as_str())
                })?;
                validate_factory_identity(
                    "FE control",
                    &builder.connector_name,
                    &factory.connector_name(),
                )?;
                Ok(factory)
            })
            .collect()
    }

    /// Compose the FE registry from sealed connector factories and application owners.
    /// Instance defaults come from the exact admitted connector configuration.
    pub fn compose_configured_session_property_registry(
        &self,
        baseline: SessionPropertyBaseline,
    ) -> anyhow::Result<SessionPropertyRegistry> {
        SessionPropertyRegistry::with_configured_baseline(
            self.session_property_factories(),
            baseline,
        )
        .context("compose sealed connector session property declarations")
    }

    fn session_property_factories(&self) -> Vec<Arc<dyn CatalogPropertyDeclarationFactory>> {
        self.builders
            .iter()
            .map(|builder| {
                let factory: Arc<dyn CatalogPropertyDeclarationFactory> =
                    if builder.connector_name.as_str() == "iceberg" {
                        Arc::new(IcebergSessionProperties(builder.connector_name.clone()))
                    } else if builder.connector_name.as_str() == novarocks_hive::CONNECTOR_NAME {
                        Arc::new(HiveSessionProperties(builder.connector_name.clone()))
                    } else if builder.connector_name.as_str() == "mysql" {
                        Arc::new(MySqlSessionProperties(builder.connector_name.clone()))
                    } else {
                        Arc::new(EmptyCatalogPropertyDeclarationFactory::new(
                            builder.connector_name.clone(),
                        ))
                    };
                factory
            })
            .collect()
    }

    /// Composes the installed pure ports and verifies the registered facets.
    /// Suspended connectors keep their role factories.
    pub fn compose_pure_program_catalog(
        &self,
    ) -> anyhow::Result<PureConnectorProgramCatalog<ConnectorCodecError>> {
        let (manifest, definitions): (Vec<_>, Vec<_>) = self
            .builders
            .iter()
            .filter_map(|builder| {
                builder.pure.map(|pure| {
                    let entry = PureConnectorManifestEntry::new(
                        builder.connector_name.clone(),
                        pure.read,
                        pure.write,
                    );
                    let entry = if pure.write_layout {
                        entry.with_write_layout()
                    } else {
                        entry
                    };
                    (entry, (pure.build)(builder.connector_name.clone()))
                })
            })
            .unzip();
        PureConnectorProgramCatalog::try_new(&manifest, definitions, &CompositionControl)
            .map_err(|error| anyhow::anyhow!("compose pure connector program catalogue: {error}"))
    }

    pub fn compose_execution_factories(
        &self,
        config: &NovaRocksConfig,
        runtime: tokio::runtime::Handle,
        filesystem: &novarocks_fs::FsAccessResources,
        scan_io: &ScanIoServices,
        #[cfg(novarocks_dev_controls)] test_slots: &crate::connector_test_slots::ConnectorTestSlots,
    ) -> anyhow::Result<Vec<Arc<dyn ConnectorExecutionRoleBindingFactory>>> {
        #[cfg(novarocks_dev_controls)]
        test_slots
            .register_storage(filesystem.storage_authority_registry().clone())
            .map_err(anyhow::Error::msg)?;
        let input = ConnectorFactoryInput {
            access_control: &CatalogPolicies::new(),
            config,
            runtime,
            filesystem,
            #[cfg(novarocks_dev_controls)]
            test_slots,
        };
        self.builders
            .iter()
            .map(|builder| {
                let factory = (builder.execution)(&input, scan_io).with_context(|| {
                    format!("compose `{}` BE factory", builder.connector_name.as_str())
                })?;
                validate_factory_identity(
                    "BE execution",
                    &builder.connector_name,
                    &factory.connector_name(),
                )?;
                Ok(factory)
            })
            .collect()
    }
}

fn validate_factory_identity(
    role: &str,
    entry_connector_name: &ConnectorName,
    factory_connector_name: &ConnectorName,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        entry_connector_name == factory_connector_name,
        "registered connector `{}` and {role} factory `{}` have different identities",
        entry_connector_name.as_str(),
        factory_connector_name.as_str()
    );
    Ok(())
}

fn build_iceberg_control_factory(
    input: &ConnectorFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    let config = input.config;
    let runtime = input.runtime.clone();
    let metadata_binding =
        novarocks_iceberg::access_binding::IcebergReadBinding::for_role_resources(
            input.filesystem.clone(),
            ClusterRole::Coordinator,
            matches!(
                config.require_prepared_catalogs()?,
                PreparedCatalogDeployment::DevMemory
            ),
        );
    let max_inflight = NonZeroUsize::new(config.runtime.catalog_materialization_max_inflight)
        .ok_or_else(|| anyhow::anyhow!("catalog materialization max inflight must be nonzero"))?;
    let resources = IcebergMetadataResources::new(metadata_binding, runtime);
    #[cfg(novarocks_dev_controls)]
    let resources = resources.with_test_observation(input.test_slots.iceberg.clone());
    let mut factory = IcebergControlRoleBindingFactory::new(resources, max_inflight);
    if let Some(PreparedCatalogDeployment::Static(catalogs)) = &config.prepared_catalogs {
        let mut local = BTreeMap::new();
        for entry in catalogs.values() {
            let PreparedRoleCatalog::Iceberg(entry) = entry else {
                continue;
            };
            let (configuration, rest_access) = match &entry.catalog {
                RoleIcebergCatalog::Rest(prepared) => {
                    (prepared.catalog.clone(), Some(prepared.access.clone()))
                }
                RoleIcebergCatalog::Hive(Some(configuration))
                | RoleIcebergCatalog::Glue(Some(configuration)) => {
                    (configuration.as_ref().clone(), None)
                }
                RoleIcebergCatalog::Hive(None) | RoleIcebergCatalog::Glue(None) => {
                    anyhow::bail!("FE static Iceberg catalog definition was not prepared")
                }
            };
            local.insert(
                entry.handle.clone(),
                Arc::new(IcebergControlCatalogDeployment {
                    cache: entry.cache,
                    access_control: input
                        .access_control
                        .get(&entry.handle)
                        .context("Missing prepared Iceberg catalog access control")?
                        .clone(),
                    configuration,
                    rest_access,
                    storage: entry.storage.clone(),
                }),
            );
        }
        factory = factory.with_static_catalogs(local);
    }

    Ok(Arc::new(factory))
}

fn build_iceberg_execution_factory(
    input: &ConnectorFactoryInput<'_>,
    scan_io: &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
    let resources = crate::composition::compose_iceberg_execution_resources(
        input.runtime.clone(),
        input.filesystem.clone(),
        scan_io,
        matches!(
            input.config.require_prepared_catalogs()?,
            PreparedCatalogDeployment::DevMemory
        ),
    );
    #[cfg(novarocks_dev_controls)]
    let resources = resources.with_test_observation(input.test_slots.iceberg.clone());
    let options = iceberg_execution_reader_options(input.config);
    let mut factory = IcebergExecutionRoleBindingFactory::new(resources, options);
    if let Some(PreparedCatalogDeployment::Static(catalogs)) = &input.config.prepared_catalogs {
        let mut local = BTreeMap::new();
        let mut rest = Vec::new();
        for entry in catalogs.values() {
            let PreparedRoleCatalog::Iceberg(entry) = entry else {
                continue;
            };
            if let RoleIcebergCatalog::Rest(prepared) = &entry.catalog
                && let Some(authority) =
                    IcebergExecutionRestAuthority::for_deployment(entry.handle.clone(), prepared)?
            {
                rest.push(authority);
            }
            local.insert(
                entry.handle.clone(),
                novarocks_iceberg::role_binding::IcebergExecutionCatalogDeployment {
                    cache: entry.cache,
                    storage: entry.storage.clone(),
                    parquet_use_column_index: entry.parquet_use_column_index,
                },
            );
        }
        factory = factory
            .with_static_catalogs(local)
            .with_rest_deployment_authorities(rest)?;
    }
    Ok(Arc::new(factory))
}

fn iceberg_execution_reader_options(
    config: &NovaRocksConfig,
) -> novarocks_iceberg::typed_read::page_source_provider::IcebergPageSourceProviderOptions {
    novarocks_iceberg::typed_read::page_source_provider::IcebergPageSourceProviderOptions {
        reader_options: file_reader_options(config),
    }
}

fn file_reader_options(config: &NovaRocksConfig) -> novarocks_fs::FileReaderOptions {
    novarocks_fs::FileReaderOptions {
        coalesce_reads: config.runtime.io_coalesce_read_enable,
        coalesce_max_bytes: config.runtime.io_coalesce_read_max_buffer_size,
        coalesce_max_gap: config.runtime.io_coalesce_read_max_distance_size,
        ..Default::default()
    }
}

fn iceberg_pure_program(
    connector: ConnectorName,
) -> PureConnectorProgramDefinition<ConnectorCodecError> {
    PureConnectorProgramDefinition::new(
        connector,
        Some(Arc::new(IcebergReadRecipeCompiler)),
        Some(Arc::new(IcebergWriteRecipeCompiler)),
    )
    .with_write_layout(Arc::new(IcebergWriteLayoutRecipeCompiler))
}

fn mysql_pure_program(
    connector: ConnectorName,
) -> PureConnectorProgramDefinition<ConnectorCodecError> {
    PureConnectorProgramDefinition::new(
        connector,
        Some(Arc::new(novarocks_mysql::ReadCompiler)),
        Some(Arc::new(novarocks_mysql::WriteCompiler)),
    )
}

fn hive_pure_program(
    connector: ConnectorName,
) -> PureConnectorProgramDefinition<ConnectorCodecError> {
    PureConnectorProgramDefinition::new(
        connector,
        Some(Arc::new(novarocks_hive::ReadCompiler)),
        None,
    )
}

fn hive_factory(
    input: &ConnectorFactoryInput<'_>,
    scan_io: Option<&ScanIoServices>,
) -> anyhow::Result<novarocks_hive::role::Factory> {
    let mut factory = novarocks_hive::role::Factory {
        listing_runtime: scan_io.is_none().then(|| input.runtime.clone()),
        reader_options: file_reader_options(input.config),
        range_service: scan_io.map(ScanIoServices::range_service),
        ..Default::default()
    };
    let mut filesystem = input.filesystem.clone();
    if let Some(io) = scan_io {
        filesystem = filesystem.with_file_io(io.file_runtime(), io.file_io_spawner());
    }
    if let Some(PreparedCatalogDeployment::Static(entries)) = &input.config.prepared_catalogs {
        for entry in entries.values() {
            let PreparedRoleCatalog::Hive {
                handle,
                configuration,
                storage,
            } = entry
            else {
                continue;
            };
            factory
                .catalogs
                .insert(handle.clone(), configuration.clone());
            if let Some(storage) = storage {
                factory.storage.insert(
                    handle.clone(),
                    Arc::new(storage.bind_reads(handle.clone(), filesystem.clone())?),
                );
            }
            if scan_io.is_none() {
                factory.policies.insert(
                    handle.clone(),
                    input
                        .access_control
                        .get(handle)
                        .context("Missing prepared Hive catalog access control")?
                        .clone(),
                );
            }
        }
    }
    Ok(factory)
}

fn build_hive_control_factory(
    input: &ConnectorFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    Ok(Arc::new(hive_factory(input, None)?))
}
fn build_hive_execution_factory(
    input: &ConnectorFactoryInput<'_>,
    scan_io: &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
    Ok(Arc::new(hive_factory(input, Some(scan_io))?))
}

pub(crate) fn mysql_factory(config: &NovaRocksConfig) -> novarocks_mysql::role::Factory {
    let Some(PreparedCatalogDeployment::Static(catalogs)) = &config.prepared_catalogs else {
        return Default::default();
    };
    novarocks_mysql::role::Factory(Arc::new(
        catalogs
            .values()
            .filter_map(|entry| match entry {
                PreparedRoleCatalog::MySql {
                    handle,
                    configuration,
                } => Some((handle.clone(), configuration.clone())),
                _ => None,
            })
            .collect(),
    ))
}
fn build_mysql_control_factory(
    input: &ConnectorFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    Ok(Arc::new(mysql_factory(input.config)))
}
fn build_mysql_execution_factory(
    input: &ConnectorFactoryInput<'_>,
    _scan_io: &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
    Ok(Arc::new(mysql_factory(input.config)))
}

fn build_paimon_control_factory(
    input: &ConnectorFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    let factory = match paused_paimon_catalogs(input.config) {
        Some(catalogs) => PaimonControlRoleBindingFactory::with_static_catalogs(catalogs),
        None => PaimonControlRoleBindingFactory::default(),
    };
    Ok(Arc::new(factory))
}
fn build_paimon_execution_factory(
    input: &ConnectorFactoryInput<'_>,
    _scan_io: &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
    let factory = match paused_paimon_catalogs(input.config) {
        Some(catalogs) => PaimonExecutionRoleBindingFactory::with_static_catalogs(catalogs),
        None => PaimonExecutionRoleBindingFactory::default(),
    };
    Ok(Arc::new(factory))
}

fn paused_paimon_catalogs(
    config: &NovaRocksConfig,
) -> Option<
    BTreeMap<
        novarocks_connector_types::CatalogHandle,
        novarocks_paimon::role_binding::PausedPaimonDeployment,
    >,
> {
    let Some(PreparedCatalogDeployment::Static(catalogs)) = &config.prepared_catalogs else {
        return None;
    };
    Some(
        catalogs
            .values()
            .filter_map(|entry| match entry {
                PreparedRoleCatalog::PausedPaimon {
                    handle,
                    configuration,
                } => Some((handle.clone(), configuration.clone())),
                PreparedRoleCatalog::Iceberg(_)
                | PreparedRoleCatalog::Hive { .. }
                | PreparedRoleCatalog::MySql { .. } => None,
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use novarocks_connector_api::connector::{
        ConnectorControlRoleBinding, ConnectorExecutionRoleBinding, ConnectorMaterializationError,
        MaterializationContext, NormalizedCatalogProperties,
    };
    use novarocks_connector_types::CatalogProperties;

    use super::*;

    #[test]
    fn sealed_fe_catalog_registry_keeps_connector_properties_separate() {
        use novarocks_connector_types::{
            CatalogName, LocalConnectorBindingEpoch, LocalConnectorBindingKey,
        };
        use novarocks_mv::session_properties::INCREMENTAL_REFRESH_ENABLED;
        use novarocks_query::sql::session::registry::{
            CatalogPropertyIdentity, SessionPropertyError, SessionPropertyType,
            SessionPropertyValue,
        };

        let registry = ConnectorManifest::seal()
            .unwrap()
            .compose_configured_session_property_registry(
                SessionPropertyBaseline::new(
                    novarocks_config_value::parse_duration("100d").unwrap(),
                    10,
                    true,
                )
                .unwrap(),
            )
            .unwrap();
        let identity = |catalog, connector| {
            let catalog_name = CatalogName::parse(catalog).unwrap();
            CatalogPropertyIdentity {
                source_entry_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                control_runtime_id:
                    novarocks_connector_types::testkit::connector_control_runtime_id(),
                binding_key: LocalConnectorBindingKey {
                    catalog_name: catalog_name.clone(),
                    incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
                },
                catalog_name,
                connector_name: ConnectorName::parse(connector).unwrap(),
                generation: 1,
            }
        };
        let defaults = iceberg_session_properties_tests::catalog_defaults(false);
        let iceberg = registry
            .bind_catalog_with_defaults("lake", identity("lake", "iceberg"), &defaults)
            .unwrap();
        let observation: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tools/trino-config-inventory/trino_484_session_reference.json"
        )))
        .unwrap();
        let expected = observation["profiles"]["iceberg"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["name"].as_str().unwrap(),
                    row["sql_type"].as_str().unwrap(),
                    row["hidden"].as_bool().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let actual = iceberg
            .declarations()
            .map(|declaration| {
                (
                    declaration.name(),
                    declaration.value_type().sql_name(),
                    declaration.hidden(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        for name in ["statistics_enabled", "collect_extended_statistics_on_write"] {
            let property = iceberg.lookup(name).unwrap();
            assert_eq!(
                property.default_value(),
                Some(&SessionPropertyValue::Boolean(true))
            );
            assert_eq!(
                iceberg
                    .prepare_header("lake", name, "false")
                    .unwrap()
                    .value(),
                &SessionPropertyValue::Boolean(false)
            );
        }
        let property = iceberg.lookup(INCREMENTAL_REFRESH_ENABLED).unwrap();
        assert_eq!(property.value_type(), SessionPropertyType::Boolean);
        assert_eq!(
            property.default_value(),
            Some(&SessionPropertyValue::Boolean(false))
        );
        assert!(!property.hidden());
        let header = iceberg
            .prepare_header("lake", INCREMENTAL_REFRESH_ENABLED, "true")
            .unwrap();
        assert_eq!(header.value(), &SessionPropertyValue::Boolean(true));

        use novarocks_connector_api::connector::{
            ConnectorSessionDefault::Public,
            ConnectorSessionDefaultValue::{Boolean, Enum, Integer},
        };
        let mut mysql_defaults = novarocks_mysql::config::Config::parse(
            &BTreeMap::from([
                ("connection-user".into(), "reader".into()),
                ("connection-password".into(), "test".into()),
                ("connection-url".into(), "jdbc:mysql://localhost/".into()),
            ]),
            |_| unreachable!(),
        )
        .unwrap()
        .pushdown
        .defaults();
        mysql_defaults.extend([
            ("non_transactional_insert", Public(Boolean(false))),
            ("non_transactional_merge", Public(Boolean(false))),
            ("write_batch_size", Public(Integer(1000))),
            ("write_parallelism", Public(Integer(8))),
            ("decimal_mapping", Public(Enum("MAP_TO_NUMBER"))),
            ("decimal_default_scale", Public(Integer(0))),
            ("decimal_rounding_mode", Public(Enum("UNNECESSARY"))),
            ("unsupported_type_handling", Public(Enum("IGNORE"))),
        ]);
        let mysql = registry
            .bind_catalog_with_defaults("shop", identity("shop", "mysql"), &mysql_defaults)
            .unwrap();
        assert_eq!(mysql.declarations().count(), 18);
        for name in ["non_transactional_insert", "non_transactional_merge"] {
            assert_eq!(
                mysql.lookup(name).unwrap().default_value(),
                Some(&SessionPropertyValue::Boolean(false))
            );
            assert_eq!(
                mysql.prepare_header("shop", name, "true").unwrap().value(),
                &SessionPropertyValue::Boolean(true)
            );
            assert!(mysql.prepare_header("shop", name, "bad").is_err());
        }
        assert!(
            mysql
                .prepare_header("shop", "join_pushdown_enabled", "false")
                .is_ok()
        );
        assert!(
            mysql
                .prepare_header("shop", "join_pushdown_strategy", "unknown")
                .is_err()
        );
        assert!(
            mysql
                .prepare_header("shop", "domain_compaction_threshold", "0")
                .is_err()
        );
        assert!(
            mysql
                .prepare_header("shop", "dynamic_filtering_wait_timeout", "1s")
                .is_ok()
        );
        assert!(
            mysql
                .prepare_header("shop", "join_pushdown_automatic_max_table_size", "12MB")
                .is_ok()
        );
        assert!(
            mysql
                .prepare_header("shop", "decimal_mapping", "strict")
                .is_ok()
        );
        assert!(
            mysql
                .prepare_header("shop", "decimal_mapping", "guess")
                .is_err()
        );
        assert!(
            mysql
                .prepare_header("shop", "decimal_default_scale", "39")
                .is_err()
        );
        for (key, valid, invalid) in [
            ("write_batch_size", "10000000", "10000001"),
            ("write_parallelism", "8", "0"),
        ] {
            assert!(mysql.prepare_header("shop", key, valid).is_ok());
            assert!(mysql.prepare_header("shop", key, invalid).is_err());
        }
        assert_eq!(
            mysql.lookup("decimal_mapping").unwrap().default_value(),
            Some(&SessionPropertyValue::Varchar("MAP_TO_NUMBER".into()))
        );
        let hive_inventory: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../tools/trino-config-inventory/hive/trino_484_reference.json"
        )))
        .unwrap();
        let reference = &hive_inventory["sessions"]["timestamp_precision"];
        for (catalog, default) in [("warehouse", "MILLISECONDS"), ("precise", "NANOSECONDS")] {
            let config = novarocks_hive::properties::Config::parse(
                &std::collections::BTreeMap::from([
                    (
                        "hive.metastore.uri".into(),
                        "thrift://localhost:9083".into(),
                    ),
                    ("hive.timestamp-precision".into(), default.into()),
                ]),
                true,
            )
            .unwrap();
            let hive = registry
                .bind_catalog_with_defaults(
                    catalog,
                    identity(catalog, "hive"),
                    &config.session_defaults(),
                )
                .unwrap();
            assert_eq!(hive.declarations().count(), 4);
            let schemas = "query_partition_filter_required_schemas";
            for name in ["query_partition_filter_required", schemas] {
                let declaration = hive.lookup(name).unwrap();
                let reference = &hive_inventory["sessions"][name];
                assert_eq!(reference["hidden"], declaration.hidden());
                assert_eq!(reference["description"], declaration.description());
                assert_eq!(reference["sql_type"], declaration.value_type().sql_name());
            }
            assert_eq!(
                hive.prepare_header(catalog, schemas, r#"["Sales","SALES"]"#)
                    .unwrap()
                    .value(),
                &SessionPropertyValue::ArrayVarchar(vec![Some("sales".into())])
            );
            for invalid in ["[null]", r#"[""]"#] {
                assert!(hive.prepare_header(catalog, schemas, invalid).is_err());
            }
            let redirect = hive.lookup("iceberg_catalog_name").unwrap();
            assert!(redirect.hidden());
            assert_eq!(
                hive_inventory["sessions"]["iceberg_catalog_name"]["description"],
                redirect.description()
            );
            assert!(redirect.default_value().is_none());
            let property = hive.lookup("timestamp_precision").unwrap();
            assert_eq!(reference["hidden"], property.hidden());
            assert_eq!(reference["description"], property.description());
            assert_eq!(reference["sql_type"], property.value_type().sql_name());
            for (value, valid) in reference["samples"].as_object().unwrap() {
                assert_eq!(
                    *valid,
                    hive.prepare_header(catalog, "timestamp_precision", value)
                        .is_ok(),
                    "{value}"
                );
            }
            assert_eq!(
                hive.lookup("timestamp_precision").unwrap().default_value(),
                Some(&SessionPropertyValue::Varchar(default.into()))
            );
            assert!(
                hive.prepare_header(catalog, "timestamp_precision", "microseconds")
                    .is_ok()
            );
            assert!(
                hive.prepare_header(catalog, "timestamp_precision", "SECONDS")
                    .is_err()
            );
            assert!(
                hive.prepare_header(catalog, "decimal_mapping", "STRICT")
                    .is_err()
            );
            assert!(
                hive.prepare_header(catalog, "parquet_use_column_index", "true")
                    .is_err()
            );
        }
        let paimon = registry
            .bind_catalog_with_defaults("other", identity("other", "paimon"), &Default::default())
            .unwrap();
        assert!(matches!(
            paimon.lookup(INCREMENTAL_REFRESH_ENABLED),
            Err(SessionPropertyError::UnknownProperty { name }) if name == "other.incremental_refresh_enabled"
        ));
    }

    static CONTROL_BUILDS: AtomicUsize = AtomicUsize::new(0);
    static EXECUTION_BUILDS: AtomicUsize = AtomicUsize::new(0);

    const FIXTURE_CONNECTOR: &str = "fixture";

    struct FixtureFactory {
        connector_name: ConnectorName,
    }

    impl ConnectorControlRoleBindingFactory for FixtureFactory {
        fn connector_name(&self) -> ConnectorName {
            self.connector_name.clone()
        }

        fn normalize_and_validate(
            &self,
            _properties: CatalogProperties,
        ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
            unreachable!("manifest projection never invokes connector behavior")
        }

        fn open_catalog(
            &self,
            _identity: novarocks_connector_api::connector::CatalogScopeIdentity,
        ) -> Arc<dyn novarocks_connector_api::connector::ConnectorCatalogControlFactory> {
            unreachable!("manifest projection never invokes connector behavior")
        }
    }

    impl novarocks_connector_api::connector::ConnectorCatalogControlFactory for FixtureFactory {
        fn materialize(
            &self,
            _properties: NormalizedCatalogProperties,
            _context: MaterializationContext,
        ) -> Pin<
            Box<
                dyn Future<
                        Output = Result<ConnectorControlRoleBinding, ConnectorMaterializationError>,
                    > + Send
                    + 'static,
            >,
        > {
            unreachable!("manifest projection never invokes connector behavior")
        }
    }

    impl ConnectorExecutionRoleBindingFactory for FixtureFactory {
        fn connector_name(&self) -> ConnectorName {
            self.connector_name.clone()
        }

        fn bind(
            &self,
            _properties: &NormalizedCatalogProperties,
        ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
            unreachable!("manifest projection never invokes connector behavior")
        }
    }

    #[test]
    fn sealed_metadata_geometry_is_the_same_iceberg_factory_without_a_role_session() {
        let manifest = ConnectorManifest::seal().unwrap();
        assert_eq!(
            manifest.metadata_maintenance_io_geometry().unwrap(),
            novarocks_iceberg::metadata_maintenance_io_geometry().unwrap()
        );
    }

    #[test]
    fn staged_create_backing_comes_from_the_same_connector_without_a_role_session() {
        let manifest = ConnectorManifest::seal().unwrap();
        let actual = manifest.staged_create_source_bytes().unwrap();
        assert_eq!(
            actual,
            novarocks_iceberg::catalog_control::staged_create::staged_create_async_source_bytes()
                .unwrap()
        );
        assert!(actual > 0);
    }

    #[test]
    fn statement_geometry_uses_the_same_connector_authored_components() {
        let manifest = ConnectorManifest::seal().unwrap();
        let actual = manifest.statement_io_geometry().unwrap();
        let write = novarocks_iceberg::write_control_io_geometry().unwrap();
        let maintenance = novarocks_iceberg::metadata_maintenance_io_geometry().unwrap();
        let iceberg_read = novarocks_iceberg::read_io_geometry().unwrap();
        assert_eq!(
            actual.max_concurrent_io(),
            write
                .max_concurrent_io()
                .max(maintenance.max_concurrent_io())
                .max(iceberg_read.max_concurrent_io())
        );
        assert_eq!(
            actual.metadata_bytes(),
            write
                .metadata_bytes()
                .max(maintenance.metadata_bytes())
                .max(iceberg_read.metadata_bytes())
        );
        assert_eq!(
            actual.initial_owned_bytes(),
            write
                .initial_owned_bytes()
                .max(maintenance.initial_owned_bytes())
                .max(iceberg_read.initial_owned_bytes())
        );
    }

    fn drifted_control_factory(
        _input: &ConnectorFactoryInput<'_>,
    ) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
        Ok(Arc::new(FixtureFactory {
            connector_name: ConnectorName::parse("other").expect("fixture connector name"),
        }))
    }

    fn fixture_control_factory(
        _input: &ConnectorFactoryInput<'_>,
    ) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
        Ok(Arc::new(FixtureFactory {
            connector_name: ConnectorName::parse(FIXTURE_CONNECTOR)
                .expect("fixture connector name"),
        }))
    }

    fn fixture_execution_factory(
        _input: &ConnectorFactoryInput<'_>,
        _scan_io: &ScanIoServices,
    ) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
        Ok(Arc::new(FixtureFactory {
            connector_name: ConnectorName::parse(FIXTURE_CONNECTOR)
                .expect("fixture connector name"),
        }))
    }

    /// An installed definition missing all pure facets.
    fn fixture_pure_program(
        connector: ConnectorName,
    ) -> PureConnectorProgramDefinition<ConnectorCodecError> {
        PureConnectorProgramDefinition::new(connector, None, None)
    }

    fn counted_control_factory(
        input: &ConnectorFactoryInput<'_>,
    ) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
        CONTROL_BUILDS.fetch_add(1, Ordering::AcqRel);
        fixture_control_factory(input)
    }

    fn counted_execution_factory(
        input: &ConnectorFactoryInput<'_>,
        scan_io: &ScanIoServices,
    ) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
        EXECUTION_BUILDS.fetch_add(1, Ordering::AcqRel);
        fixture_execution_factory(input, scan_io)
    }

    #[test]
    fn sealing_rejects_a_missing_role_factory() {
        let error = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
            connector_name: FIXTURE_CONNECTOR,
            control: Some(fixture_control_factory),
            execution: None,
            pure: None,
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        }])
        .err()
        .expect("missing BE factory must fail")
        .to_string();
        assert!(error.contains("no BE execution factory builder"), "{error}");
    }

    #[test]
    fn sealing_rejects_duplicate_connector_identities() {
        let error = ConnectorManifest::seal_definitions(&[
            ConnectorBuilderDefinition {
                connector_name: FIXTURE_CONNECTOR,
                control: Some(fixture_control_factory),
                execution: Some(fixture_execution_factory),
                pure: None,
                metadata_io_geometry: None,
                write_io_geometry: None,
                read_io_geometry: None,
                staged_create_source_bytes: None,
            },
            ConnectorBuilderDefinition {
                connector_name: FIXTURE_CONNECTOR,
                control: Some(fixture_control_factory),
                execution: Some(fixture_execution_factory),
                pure: None,
                metadata_io_geometry: None,
                write_io_geometry: None,
                read_io_geometry: None,
                staged_create_source_bytes: None,
            },
        ])
        .err()
        .expect("duplicate connector identity must fail")
        .to_string();
        assert!(error.contains("registered more than once"), "{error}");
    }

    #[test]
    fn role_projection_rejects_factory_identity_drift() {
        let manifest = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
            connector_name: FIXTURE_CONNECTOR,
            control: Some(drifted_control_factory),
            execution: Some(fixture_execution_factory),
            pure: None,
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        }])
        .expect("sealing must not invoke factories");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let filesystem = crate::composition::compose_connector_file_planning_resources(
            &NovaRocksConfig::default(),
            runtime.handle().clone(),
        )
        .expect("explicit FS resources");
        #[cfg(novarocks_dev_controls)]
        let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
        let error = manifest
            .compose_control_factories(
                &Default::default(),
                &NovaRocksConfig::default(),
                runtime.handle().clone(),
                &filesystem,
                #[cfg(novarocks_dev_controls)]
                &test_slots,
            )
            .err()
            .expect("identity drift must fail")
            .to_string();
        assert!(error.contains("different identities"), "{error}");
    }

    #[test]
    fn role_projection_constructs_only_the_selected_role_resources() {
        CONTROL_BUILDS.store(0, Ordering::Release);
        EXECUTION_BUILDS.store(0, Ordering::Release);
        let manifest = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
            connector_name: FIXTURE_CONNECTOR,
            control: Some(counted_control_factory),
            execution: Some(counted_execution_factory),
            pure: None,
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        }])
        .expect("manifest");
        assert_eq!(CONTROL_BUILDS.load(Ordering::Acquire), 0);
        assert_eq!(EXECUTION_BUILDS.load(Ordering::Acquire), 0);

        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let filesystem = crate::composition::compose_connector_file_planning_resources(
            &NovaRocksConfig::default(),
            runtime.handle().clone(),
        )
        .expect("explicit FS resources");
        #[cfg(novarocks_dev_controls)]
        let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
        manifest
            .compose_control_factories(
                &Default::default(),
                &NovaRocksConfig::default(),
                runtime.handle().clone(),
                &filesystem,
                #[cfg(novarocks_dev_controls)]
                &test_slots,
            )
            .expect("FE projection");
        assert_eq!(CONTROL_BUILDS.load(Ordering::Acquire), 1);
        assert_eq!(EXECUTION_BUILDS.load(Ordering::Acquire), 0);
    }

    #[test]
    fn both_role_projections_share_one_manifest() {
        let manifest = ConnectorManifest::seal().expect("server connector manifest");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let prepare_config = |role| {
            let mut config = NovaRocksConfig::default();
            config.cluster.role = role;
            config.prepared_catalogs = Some(PreparedCatalogDeployment::Static(Default::default()));
            config
        };
        let fe_config = prepare_config(ClusterRole::Coordinator);
        let be_config = prepare_config(ClusterRole::Worker);
        let filesystem = crate::composition::compose_connector_file_planning_resources(
            &fe_config,
            runtime.handle().clone(),
        )
        .expect("explicit FS resources");
        #[cfg(novarocks_dev_controls)]
        let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
        let registered_ids = manifest
            .builders
            .iter()
            .map(|builder| builder.connector_name.as_str().to_owned())
            .collect::<Vec<_>>();
        let control_ids = manifest
            .compose_control_factories(
                &Default::default(),
                &fe_config,
                runtime.handle().clone(),
                &filesystem,
                #[cfg(novarocks_dev_controls)]
                &test_slots,
            )
            .expect("FE projection")
            .into_iter()
            .map(|factory| factory.connector_name().as_str().to_owned())
            .collect::<Vec<_>>();
        let scan_io =
            crate::scan_io::ScanIoRuntime::start(&be_config.runtime).expect("scan I/O runtime");
        let execution_ids = manifest
            .compose_execution_factories(
                &be_config,
                runtime.handle().clone(),
                &filesystem,
                &scan_io.services(),
                #[cfg(novarocks_dev_controls)]
                &test_slots,
            )
            .expect("BE projection")
            .into_iter()
            .map(|factory| factory.connector_name().as_str().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(registered_ids, vec!["hive", "iceberg", "mysql", "paimon"]);
        assert_eq!(control_ids, registered_ids);
        assert_eq!(execution_ids, registered_ids);
        #[cfg(novarocks_dev_controls)]
        {
            // Building either role attaches inert slots, without activating a session.
            test_slots
                .iceberg
                .activate(Vec::new())
                .expect("role composition must not activate connector observations");
            test_slots.iceberg.close();
        }
        runtime
            .block_on(scan_io.shutdown())
            .expect("drain BE scan I/O runtime");
    }

    #[test]
    fn iceberg_execution_uses_composed_coalesce_policy() {
        let mut config = NovaRocksConfig::default();
        config.runtime.io_coalesce_read_enable = false;
        config.runtime.io_coalesce_read_max_buffer_size = 2 * 1024 * 1024;
        config.runtime.io_coalesce_read_max_distance_size = 16 * 1024;
        let options = iceberg_execution_reader_options(&config);
        assert!(!options.reader_options.coalesce_reads);
        assert_eq!(options.reader_options.coalesce_max_bytes, 2 * 1024 * 1024);
        assert_eq!(options.reader_options.coalesce_max_gap, 16 * 1024);
    }

    /// Suspended connectors retain their role factories and install no pure ports.
    #[test]
    fn the_server_manifest_composes_its_pure_program_catalogue() {
        let manifest = ConnectorManifest::seal().expect("server connector manifest");
        let catalog = manifest
            .compose_pure_program_catalog()
            .expect("pure connector program catalogue");
        assert_eq!(catalog.connector_count(), 3);
        let hive = manifest
            .builders
            .iter()
            .find(|builder| builder.connector_name.as_str() == "hive")
            .unwrap();
        let ports = hive.pure.expect("Hive pure ports");
        assert!(ports.read && !ports.write && !ports.write_layout);
        assert!(hive.read_io_geometry.is_some());
        assert!(hive.write_io_geometry.is_none());
        let mysql = manifest
            .builders
            .iter()
            .find(|builder| builder.connector_name.as_str() == "mysql")
            .unwrap();
        let ports = mysql.pure.expect("MySQL pure ports");
        assert!(ports.read && ports.write && !ports.write_layout);
        assert!(mysql.write_io_geometry.is_some());
        assert!(mysql.read_io_geometry.is_some());
        let paimon = manifest
            .builders
            .iter()
            .find(|builder| builder.connector_name.as_str() == "paimon")
            .unwrap();
        assert!(paimon.pure.is_none());
        assert!(paimon.read_io_geometry.is_none());
        let iceberg = manifest
            .builders
            .iter()
            .find(|builder| builder.connector_name.as_str() == "iceberg")
            .unwrap();
        let pure = iceberg.pure.expect("Iceberg pure ports");
        assert!(pure.read);
        assert!(pure.write);
        assert!(pure.write_layout);
    }

    #[test]
    fn pure_ports_that_disagree_with_the_registered_facets_fail_composition() {
        let manifest = ConnectorManifest::seal_definitions(&[ConnectorBuilderDefinition {
            connector_name: FIXTURE_CONNECTOR,
            control: Some(fixture_control_factory),
            execution: Some(fixture_execution_factory),
            pure: Some(PureProgramEntry {
                build: fixture_pure_program,
                read: true,
                write: false,
                write_layout: false,
            }),
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        }])
        .expect("manifest");
        let error = manifest
            .compose_pure_program_catalog()
            .err()
            .expect("a missing registered pure read port must fail")
            .to_string();
        assert!(
            error.contains("installed pure facets differ from the manifest"),
            "{error}"
        );
    }
}

fn redirect_property(
    defaults: &novarocks_connector_api::connector::ConnectorSessionDefaults,
    name: &'static str,
    key: &'static str,
    description: &'static str,
) -> Result<
    novarocks_query::sql::session::registry::PropertyDeclaration,
    novarocks_query::sql::session::registry::SessionPropertyError,
> {
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as D, ConnectorSessionDefaultValue::RedirectCatalog,
    };
    use novarocks_query::sql::session::registry::{
        PropertyDeclaration, SessionPropertyDefaultSource as Source,
        SessionPropertyDefaultVisibility as Visibility, SessionPropertyError,
        SessionPropertyType as T, SessionPropertyValue as V,
    };
    let (value, visibility) = match defaults.get(name) {
        Some(D::Public(RedirectCatalog(value))) => {
            (value.clone().map(V::Varchar), Visibility::Public)
        }
        Some(D::Private(RedirectCatalog(_))) => (None, Visibility::Private),
        None => (None, Visibility::Public),
        _ => {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Expected a redirect catalog name",
            });
        }
    };
    Ok(
        PropertyDeclaration::catalog(name, T::Varchar, value, description, true, |_| Ok(()))?
            .with_default_source(Source::Deployment(key))
            .with_default_visibility(visibility),
    )
}

struct HiveSessionProperties(novarocks_connector_types::ConnectorName);

impl novarocks_query::sql::session::registry::CatalogPropertyDeclarationFactory
    for HiveSessionProperties
{
    fn connector_name(&self) -> &novarocks_connector_types::ConnectorName {
        &self.0
    }

    fn declarations_from_defaults(
        &self,
        _identity: &novarocks_query::sql::session::registry::CatalogPropertyIdentity,
        defaults: &novarocks_connector_api::connector::ConnectorSessionDefaults,
    ) -> Result<
        Vec<novarocks_query::sql::session::registry::PropertyDeclaration>,
        novarocks_query::sql::session::registry::SessionPropertyError,
    > {
        use novarocks_connector_api::connector::ConnectorSessionDefaultValue::{
            Boolean, SchemaNames,
        };
        use novarocks_connector_api::connector::{
            ConnectorSessionDefault::Public, ConnectorSessionDefaultValue::Enum,
        };
        use novarocks_hive::properties::{
            FILTER_SCHEMAS, PRECISION, REQUIRE_FILTER, SESSION_FILTER_SCHEMAS, SESSION_PRECISION,
            SESSION_REQUIRE_FILTER, precision,
        };
        use novarocks_query::sql::session::registry::{
            PropertyDeclaration, SessionPropertyDefaultSource as Source, SessionPropertyError,
            SessionPropertyType as T, SessionPropertyValue as V,
        };
        let Some(Public(Enum(default))) = defaults.get(SESSION_PRECISION) else {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Missing Hive timestamp precision",
            });
        };
        let (Some(Public(Boolean(required))), Some(Public(SchemaNames(schemas)))) = (
            defaults.get(SESSION_REQUIRE_FILTER),
            defaults.get(SESSION_FILTER_SCHEMAS),
        ) else {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Missing Hive partition settings",
            });
        };
        Ok(vec![
            PropertyDeclaration::catalog(SESSION_REQUIRE_FILTER, T::Boolean, Some(V::Boolean(*required)), "Require filter on partition column", false, |_| Ok(()))?.with_default_source(Source::Deployment(REQUIRE_FILTER)),
            PropertyDeclaration::catalog_schema_names(SESSION_FILTER_SCHEMAS, schemas, "List of schemas for which filter on partition column is enforced.")?.with_default_source(Source::Deployment(FILTER_SCHEMAS)),
            redirect_property(defaults, novarocks_hive::properties::SESSION_ICEBERG_CATALOG,
                novarocks_hive::properties::ICEBERG_CATALOG,
                "Catalog to redirect to when an Iceberg table is referenced")?,
            PropertyDeclaration::catalog(
                SESSION_PRECISION,
                T::Varchar,
                Some(V::Varchar((*default).into())),
                "Precision for timestamp columns in Hive tables. Possible values: [MILLISECONDS, MICROSECONDS, NANOSECONDS]",
                false,
                |value| match value {
                    V::Varchar(text) if precision(text).is_some() => Ok(()),
                    _ => Err("Expected MILLISECONDS, MICROSECONDS or NANOSECONDS".into()),
                },
            )?
            .with_default_source(Source::Deployment(PRECISION)),
        ])
    }
}

// The declaration port belongs to Query Application. The sealed connector
// supplies the property name and parses its catalog default.
struct MySqlSessionProperties(novarocks_connector_types::ConnectorName);

impl novarocks_query::sql::session::registry::CatalogPropertyDeclarationFactory
    for MySqlSessionProperties
{
    fn connector_name(&self) -> &novarocks_connector_types::ConnectorName {
        &self.0
    }

    fn declarations_from_defaults(
        &self,
        _identity: &novarocks_query::sql::session::registry::CatalogPropertyIdentity,
        defaults: &novarocks_connector_api::connector::ConnectorSessionDefaults,
    ) -> Result<
        Vec<novarocks_query::sql::session::registry::PropertyDeclaration>,
        novarocks_query::sql::session::registry::SessionPropertyError,
    > {
        use novarocks_connector_api::connector::ConnectorSessionDefaultValue as D;
        use novarocks_connector_api::connector::{
            ConnectorSessionDefault::Public,
            ConnectorSessionDefaultValue::{Enum, Integer},
        };
        use novarocks_mysql::config::{
            DECIMALS, MAX_SIZE, Pushdown, RATIO, ROUNDING, STRATEGIES, UNSUPPORTED, enum_value,
        };
        use novarocks_query::sql::session::registry::{
            PropertyDeclaration, SessionPropertyDefaultSource as Source, SessionPropertyError,
            SessionPropertyType as T, SessionPropertyValue as V,
        };
        let invalid = || SessionPropertyError::InvalidDeclaration {
            detail: "Invalid MySQL catalog session defaults",
        };
        let mut declarations = Vec::new();
        for (name, key, description) in [
            (
                "non_transactional_insert",
                "insert.non-transactional-insert.enabled",
                "Write INSERT batches directly to the target",
            ),
            (
                "non_transactional_merge",
                "merge.non-transactional-merge.enabled",
                "Allow non-transactional primary-key mutations",
            ),
            (
                "complex_expression_pushdown",
                "complex-expression-pushdown.enabled",
                "Push complex predicates",
            ),
            (
                "aggregation_pushdown_enabled",
                "aggregation-pushdown.enabled",
                "Push complete aggregations",
            ),
            (
                "topn_pushdown_enabled",
                "topn-pushdown.enabled",
                "Push ordered limits",
            ),
            (
                "join_pushdown_enabled",
                "join-pushdown.enabled",
                "Push same-catalog joins",
            ),
            (
                "dynamic_filtering_enabled",
                "dynamic-filtering.enabled",
                "Apply dynamic filters",
            ),
        ] {
            let Some(Public(D::Boolean(default))) = defaults.get(name) else {
                return Err(invalid());
            };
            declarations.push(
                PropertyDeclaration::catalog(
                    name,
                    T::Boolean,
                    Some(V::Boolean(*default)),
                    description,
                    false,
                    |_| Ok(()),
                )?
                .with_default_source(Source::Deployment(key)),
            );
        }
        for (key, source, description) in [
            (
                "write_batch_size",
                "write.batch-size",
                "Maximum number of rows in a write batch",
            ),
            (
                "write_parallelism",
                "write.parallelism",
                "Maximum number of parallel write tasks",
            ),
        ] {
            let Some(Public(D::Integer(default))) = defaults.get(key) else {
                return Err(invalid());
            };
            declarations.push(
                PropertyDeclaration::catalog(
                    key,
                    T::Integer,
                    Some(V::Integer(*default)),
                    description,
                    false,
                    move |v| match v {
                        V::Integer(n @ 1..) if key != "write_batch_size" || *n <= 10_000_000 => {
                            Ok(())
                        }
                        _ => Err(format!("Invalid {key}")),
                    },
                )?
                .with_default_source(Source::Deployment(source)),
            );
        }
        let Some(Public(D::Integer(threshold))) = defaults.get("domain_compaction_threshold")
        else {
            return Err(invalid());
        };
        declarations.push(
            PropertyDeclaration::catalog(
                "domain_compaction_threshold",
                T::Integer,
                Some(V::Integer(*threshold)),
                "Compact larger value sets",
                false,
                |v| match v {
                    V::Integer(1..) => Ok(()),
                    _ => Err("Expected a positive threshold".into()),
                },
            )?
            .with_default_source(Source::Deployment("domain-compaction-threshold")),
        );
        let Some(Public(D::Duration(wait))) = defaults.get("dynamic_filtering_wait_timeout") else {
            return Err(invalid());
        };
        declarations.push(
            PropertyDeclaration::catalog(
                "dynamic_filtering_wait_timeout",
                T::Varchar,
                Some(V::Varchar(wait.to_string())),
                "Initial dynamic filter wait",
                false,
                |v| match v {
                    V::Varchar(s) if Pushdown::duration(s).is_some() => Ok(()),
                    _ => Err("Expected a valid duration".into()),
                },
            )?
            .with_default_source(Source::Deployment("dynamic-filtering.wait-timeout")),
        );
        let ratio = "join_pushdown_automatic_max_join_to_tables_ratio";
        let Some(Public(D::DoubleBits(bits))) = defaults.get(ratio) else {
            return Err(invalid());
        };
        declarations.push(
            PropertyDeclaration::catalog(
                ratio,
                T::Double,
                Some(V::Double(f64::from_bits(*bits))),
                "Exclusive output to input size ratio",
                false,
                |v| match v {
                    V::Double(v) if v.is_finite() => Ok(()),
                    _ => Err("Expected a finite ratio".into()),
                },
            )?
            .with_default_source(Source::Deployment(RATIO)),
        );
        let max_size = "join_pushdown_automatic_max_table_size";
        let size = match defaults.get(max_size) {
            Some(Public(D::DataSize(n))) => Some(V::Varchar(format!("{n}B"))),
            None => None,
            _ => return Err(invalid()),
        };
        declarations.push(
            PropertyDeclaration::catalog(
                max_size,
                T::Varchar,
                size,
                "Maximum automatic join input size",
                false,
                |v| match v {
                    V::Varchar(s) if novarocks_config_value::parse_data_size(s).is_ok() => Ok(()),
                    _ => Err("Expected a valid data size".into()),
                },
            )?
            .with_default_source(Source::Deployment(MAX_SIZE)),
        );
        for (name, key, choices, description) in [
            (
                "join_pushdown_strategy",
                "join-pushdown.strategy",
                STRATEGIES,
                "Automatic or eager join pushdown",
            ),
            (
                "decimal_mapping",
                "decimal-mapping",
                DECIMALS,
                "Mapping of oversized DECIMAL columns",
            ),
            (
                "decimal_rounding_mode",
                "decimal-rounding-mode",
                ROUNDING,
                "Rounding mode for oversized DECIMAL columns",
            ),
            (
                "unsupported_type_handling",
                "unsupported-type-handling",
                UNSUPPORTED,
                "Handling of unsupported MySQL columns",
            ),
        ] {
            let Some(Public(Enum(default))) = defaults.get(name) else {
                return Err(invalid());
            };
            declarations.push(
                PropertyDeclaration::catalog(
                    name,
                    T::Varchar,
                    Some(V::Varchar((*default).into())),
                    description,
                    false,
                    move |value| match value {
                        V::Varchar(text) if enum_value(choices, text).is_some() => Ok(()),
                        _ => Err(format!("Expected one of {}", choices.join(", "))),
                    },
                )?
                .with_default_source(Source::Deployment(key)),
            );
        }
        let Some(Public(Integer(scale))) = defaults.get("decimal_default_scale") else {
            return Err(invalid());
        };
        declarations.push(
            PropertyDeclaration::catalog(
                "decimal_default_scale",
                T::Integer,
                Some(V::Integer(*scale)),
                "Scale for oversized DECIMAL columns",
                false,
                |value| match value {
                    V::Integer(0..=38) => Ok(()),
                    _ => Err("Scale must be between 0 and 38".into()),
                },
            )?
            .with_default_source(Source::Deployment("decimal-default-scale")),
        );
        Ok(declarations)
    }
}

struct IcebergSessionProperties(novarocks_connector_types::ConnectorName);

impl novarocks_query::sql::session::registry::CatalogPropertyDeclarationFactory
    for IcebergSessionProperties
{
    fn connector_name(&self) -> &novarocks_connector_types::ConnectorName {
        &self.0
    }

    fn declarations_from_defaults(
        &self,
        _identity: &novarocks_query::sql::session::registry::CatalogPropertyIdentity,
        defaults: &novarocks_connector_api::connector::ConnectorSessionDefaults,
    ) -> Result<
        Vec<novarocks_query::sql::session::registry::PropertyDeclaration>,
        novarocks_query::sql::session::registry::SessionPropertyError,
    > {
        use novarocks_connector_api::connector::{
            ConnectorSessionDefault as D, ConnectorSessionDefaultValue as Value,
        };
        use novarocks_connector_types::ConnectorMaintenanceDuration;
        use novarocks_iceberg::catalog_config::{
            COLLECT_EXTENDED_STATISTICS_ON_WRITE_SESSION_PROPERTY, EXPIRE_SNAPSHOTS_MIN_RETENTION,
            EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY, EXTENDED_STATISTICS_COLLECT_ON_WRITE,
            INCREMENTAL_REFRESH_ENABLED, INCREMENTAL_REFRESH_SESSION_PROPERTY,
            MAX_PARTITIONS_PER_WRITER, MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY,
            PARQUET_MAX_READ_BLOCK_ROW_COUNT, PARQUET_MAX_READ_BLOCK_SIZE,
            PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY,
            PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY, PARQUET_USE_COLUMN_INDEX,
            PARQUET_USE_COLUMN_INDEX_SESSION_PROPERTY, REMOVE_ORPHAN_FILES_MIN_RETENTION,
            REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
            STATISTICS_ENABLED_SESSION_PROPERTY, TABLE_STATISTICS_ENABLED,
            parse_parquet_read_block_size, validate_parquet_read_block_rows,
        };
        use novarocks_query::sql::session::registry::{
            PropertyDeclaration, SessionPropertyDefaultSource as Source,
            SessionPropertyDefaultVisibility as Visibility, SessionPropertyError,
            SessionPropertyType as T, SessionPropertyValue as V,
        };

        let invalid = || SessionPropertyError::InvalidDeclaration {
            detail: "Admitted Iceberg catalog has missing or mistyped session defaults",
        };
        let read_value = |property| match defaults.get(property) {
            Some(D::Public(value)) => Ok((value.clone(), Visibility::Public)),
            Some(D::Private(value)) => Ok((value.clone(), Visibility::Private)),
            _ => Err(invalid()),
        };
        let public_value = |value, visibility| (visibility == Visibility::Public).then_some(value);

        let (Value::Integer(limit), limit_visibility) =
            read_value(MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY)?
        else {
            return Err(invalid());
        };
        let (Value::Integer(rows), rows_visibility) =
            read_value(PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY)?
        else {
            return Err(invalid());
        };
        let (Value::DataSize(bytes), bytes_visibility) =
            read_value(PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY)?
        else {
            return Err(invalid());
        };
        let boolean_property = |name, key, description| {
            let (Value::Boolean(value), visibility) = read_value(name)? else {
                return Err(invalid());
            };
            Ok(PropertyDeclaration::catalog(
                name,
                T::Boolean,
                public_value(V::Boolean(value), visibility),
                description,
                false,
                |_| Ok(()),
            )?
            .with_default_source(Source::Deployment(key))
            .with_default_visibility(visibility))
        };
        if !matches!(
            defaults.get(PARQUET_USE_COLUMN_INDEX_SESSION_PROPERTY),
            Some(D::ExecutionNode)
        ) {
            return Err(invalid());
        }
        let duration_property = |name, key, description| {
            let (Value::Duration(duration), visibility) = read_value(name)? else {
                return Err(invalid());
            };
            Ok(PropertyDeclaration::catalog(
                name,
                T::Varchar,
                public_value(V::Varchar(duration.to_string()), visibility),
                description,
                false,
                |value| match value {
                    V::Varchar(text) if ConnectorMaintenanceDuration::parse(text).is_some() => {
                        Ok(())
                    }
                    _ => Err("Expected a valid duration".into()),
                },
            )?
            .with_default_source(Source::Deployment(key))
            .with_default_visibility(visibility))
        };
        Ok(vec![
            redirect_property(
                defaults,
                "hive_catalog_name",
                "iceberg.hive-catalog-name",
                "Catalog to redirect to when a Hive table is referenced",
            )?,
            PropertyDeclaration::catalog(
                MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY,
                T::Integer,
                public_value(V::Integer(limit), limit_visibility),
                "Maximum open Iceberg partition writers per driver",
                false,
                move |value| match value {
                    V::Integer(count) if (1..=limit).contains(count) => Ok(()),
                    _ if limit_visibility == Visibility::Public => {
                        Err(format!("Value must be between 1 and {limit}"))
                    }
                    _ => Err("Value must be between 1 and the configured catalog limit".into()),
                },
            )?
            .with_default_source(Source::Deployment(MAX_PARTITIONS_PER_WRITER))
            .with_default_visibility(limit_visibility),
            PropertyDeclaration::catalog(
                PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY,
                T::Integer,
                public_value(V::Integer(rows), rows_visibility),
                "Parquet: Maximum number of rows read in a batch",
                false,
                |value| match value {
                    V::Integer(rows) => validate_parquet_read_block_rows(*rows).map(|_| ()),
                    _ => Err("Expected INTEGER".into()),
                },
            )?
            .with_default_source(Source::Deployment(PARQUET_MAX_READ_BLOCK_ROW_COUNT))
            .with_default_visibility(rows_visibility),
            PropertyDeclaration::catalog(
                PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY,
                T::Varchar,
                public_value(V::Varchar(catalog_data_size(bytes)), bytes_visibility),
                "Parquet: Maximum size of a block to read",
                false,
                |value| match value {
                    V::Varchar(bytes) => parse_parquet_read_block_size(bytes).map(|_| ()),
                    _ => Err("Expected a valid data size".into()),
                },
            )?
            .with_default_source(Source::Deployment(PARQUET_MAX_READ_BLOCK_SIZE))
            .with_default_visibility(bytes_visibility),
            PropertyDeclaration::catalog(
                PARQUET_USE_COLUMN_INDEX_SESSION_PROPERTY,
                T::Boolean,
                None,
                "Use Parquet column index",
                false,
                |_| Ok(()),
            )?
            .with_default_source(Source::ExecutionNode(PARQUET_USE_COLUMN_INDEX))
            .with_default_visibility(Visibility::ExecutionNode),
            boolean_property(
                INCREMENTAL_REFRESH_SESSION_PROPERTY,
                INCREMENTAL_REFRESH_ENABLED,
                "Enable incremental refresh for materialized views when possible",
            )?,
            boolean_property(
                STATISTICS_ENABLED_SESSION_PROPERTY,
                TABLE_STATISTICS_ENABLED,
                "Expose table statistics",
            )?,
            boolean_property(
                COLLECT_EXTENDED_STATISTICS_ON_WRITE_SESSION_PROPERTY,
                EXTENDED_STATISTICS_COLLECT_ON_WRITE,
                "Collect extended statistics during writes",
            )?,
            duration_property(
                EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
                EXPIRE_SNAPSHOTS_MIN_RETENTION,
                "Minimum retention for expiring Iceberg snapshots",
            )?,
            duration_property(
                REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
                REMOVE_ORPHAN_FILES_MIN_RETENTION,
                "Minimum retention for removing Iceberg orphan files",
            )?,
        ])
    }
}

fn catalog_data_size(bytes: u64) -> String {
    for (factor, unit) in [
        (1 << 60, "EB"),
        (1 << 50, "PB"),
        (1 << 40, "TB"),
        (1 << 30, "GB"),
        (1 << 20, "MB"),
        (1 << 10, "kB"),
    ] {
        if bytes >= factor && bytes.is_multiple_of(factor) {
            return format!("{}{unit}", bytes / factor);
        }
    }
    format!("{bytes}B")
}

#[cfg(test)]
mod iceberg_session_properties_tests {
    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as D, ConnectorSessionDefaultValue as V, ConnectorSessionDefaults,
    };
    use novarocks_connector_types::{
        CatalogName, ConnectorMaintenanceDuration, ConnectorName, LocalConnectorBindingEpoch,
        LocalConnectorBindingKey,
    };
    use novarocks_query::sql::session::registry::{
        CatalogPropertyIdentity, SessionPropertyRegistry, SessionPropertyValue,
    };

    pub(super) fn catalog_defaults(incremental_refresh: bool) -> ConnectorSessionDefaults {
        [
            ("max_partitions_per_writer", D::Public(V::Integer(30))),
            (
                "parquet_max_read_block_row_count",
                D::Public(V::Integer(512)),
            ),
            ("parquet_max_read_block_size", D::Public(V::DataSize(0))),
            ("parquet_use_column_index", D::ExecutionNode),
            ("statistics_enabled", D::Public(V::Boolean(true))),
            (
                "collect_extended_statistics_on_write",
                D::Public(V::Boolean(true)),
            ),
            (
                "incremental_refresh_enabled",
                D::Public(V::Boolean(incremental_refresh)),
            ),
            (
                "expire_snapshots_min_retention",
                D::Public(V::Duration(
                    ConnectorMaintenanceDuration::parse("168h").unwrap(),
                )),
            ),
            (
                "remove_orphan_files_min_retention",
                D::Public(V::Duration(ConnectorMaintenanceDuration::SEVEN_DAYS)),
            ),
        ]
        .into_iter()
        .collect()
    }

    #[test]
    fn open_partition_override_can_only_lower_the_catalog_limit() {
        let connector = ConnectorName::parse("iceberg").unwrap();
        let registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
            IcebergSessionProperties(connector.clone()),
        )])
        .unwrap();
        let metadata = registry
            .bind_catalog_with_defaults(
                "lake",
                CatalogPropertyIdentity {
                    source_entry_id: Default::default(),
                    control_runtime_id:
                        novarocks_connector_types::testkit::connector_control_runtime_id(),
                    catalog_name: CatalogName::parse("lake").unwrap(),
                    binding_key: LocalConnectorBindingKey {
                        catalog_name: CatalogName::parse("lake").unwrap(),
                        incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
                    },
                    connector_name: connector,
                    generation: 1,
                },
                &catalog_defaults(true),
            )
            .unwrap();
        let property = "max_partitions_per_writer";
        assert_eq!(
            metadata.lookup(property).unwrap().default_value(),
            Some(&SessionPropertyValue::Integer(30))
        );
        assert_eq!(
            metadata
                .prepare_header("lake", property, "6")
                .unwrap()
                .value(),
            &SessionPropertyValue::Integer(6)
        );
        assert!(metadata.prepare_header("lake", property, "31").is_err());
        assert!(metadata.prepare_header("lake", property, "0").is_err());
        let expire = "expire_snapshots_min_retention";
        let orphan = "remove_orphan_files_min_retention";
        assert_eq!(
            metadata.lookup(expire).unwrap().default_value(),
            Some(&SessionPropertyValue::Varchar("168.00h".into())),
        );
        assert_eq!(
            metadata.lookup(orphan).unwrap().default_value(),
            Some(&SessionPropertyValue::Varchar("7.00d".into())),
        );
        assert_eq!(
            metadata
                .prepare_header("lake", orphan, "0s")
                .unwrap()
                .value(),
            &SessionPropertyValue::Varchar("0s".into()),
        );
        assert!(metadata.prepare_header("lake", expire, "-7d").is_err());
        let rows = "parquet_max_read_block_row_count";
        let bytes = "parquet_max_read_block_size";
        assert_eq!(
            metadata.lookup(rows).unwrap().default_value(),
            Some(&SessionPropertyValue::Integer(512)),
        );
        assert_eq!(
            metadata.lookup(bytes).unwrap().default_value(),
            Some(&SessionPropertyValue::Varchar("0B".into())),
        );
        assert!(metadata.prepare_header("lake", rows, "127").is_err());
        assert!(metadata.prepare_header("lake", bytes, "16MB").is_ok());
    }

    #[test]
    fn typed_catalog_defaults_preserve_private_limits_and_node_local_page_index() {
        use novarocks_query::sql::session::registry::SessionPropertyInputs;

        let connector = ConnectorName::parse("iceberg").unwrap();
        let registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
            IcebergSessionProperties(connector.clone()),
        )])
        .unwrap();
        let catalog_name = CatalogName::parse("lake").unwrap();
        let binding_key = LocalConnectorBindingKey {
            catalog_name: catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([1; 16]),
        };
        let mut defaults = catalog_defaults(true);
        defaults.insert("max_partitions_per_writer", D::Private(V::Integer(31)));
        defaults.insert(
            "parquet_max_read_block_size",
            D::Private(V::DataSize(19 << 20)),
        );
        let metadata = Arc::new(
            registry
                .bind_catalog_with_defaults(
                    "lake",
                    CatalogPropertyIdentity {
                        source_entry_id: Default::default(),
                        control_runtime_id:
                            novarocks_connector_types::testkit::connector_control_runtime_id(),
                        catalog_name,
                        binding_key,
                        connector_name: connector,
                        generation: 1,
                    },
                    &defaults,
                )
                .unwrap(),
        );
        let rows = registry
            .visible_metadata(&SessionPropertyInputs::default(), &[Arc::clone(&metadata)])
            .unwrap();
        for property in [
            "max_partitions_per_writer",
            "parquet_max_read_block_size",
            "parquet_use_column_index",
        ] {
            let row = rows
                .iter()
                .find(|row| row.name == format!("lake.{property}"))
                .unwrap();
            assert_eq!(row.default, None, "{property}");
            assert_eq!(row.value, None, "{property}");
        }
        let error = metadata
            .prepare_header("lake", "max_partitions_per_writer", "32")
            .unwrap_err();
        assert!(error.to_string().contains("configured catalog limit"));
        assert!(!error.to_string().contains("31"));
        let writer = metadata
            .prepare_header("lake", "max_partitions_per_writer", "31")
            .unwrap();
        let index = metadata
            .prepare_header("lake", "parquet_use_column_index", "FALSE")
            .unwrap();
        let mut inputs = SessionPropertyInputs::default();
        inputs.insert(writer);
        inputs.insert(index);
        let rows = registry.visible_metadata(&inputs, &[metadata]).unwrap();
        let row = rows
            .iter()
            .find(|row| row.name == "lake.parquet_use_column_index")
            .unwrap();
        assert_eq!(row.default, None);
        assert_eq!(row.value.as_deref(), Some("FALSE"));
        assert!(row.description.contains("execution node"));
    }
}
