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
        pure: Some(PureProgramEntry {
            build: paimon_pure_program,
            read: true,
            write: false,
            write_layout: false,
        }),
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: Some(novarocks_paimon::read_io_geometry),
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

fn paimon_pure_program(
    connector: ConnectorName,
) -> PureConnectorProgramDefinition<ConnectorCodecError> {
    PureConnectorProgramDefinition::new(
        connector,
        Some(Arc::new(novarocks_paimon::ReadCompiler)),
        None,
    )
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
        Some(mut catalogs) => {
            for (handle, deployment) in &mut catalogs {
                deployment.install(handle, input.filesystem, None)?;
            }
            PaimonControlRoleBindingFactory::with_static_catalogs(catalogs)
        }
        None => PaimonControlRoleBindingFactory::default(),
    };
    Ok(Arc::new(factory))
}
fn build_paimon_execution_factory(
    input: &ConnectorFactoryInput<'_>,
    scan_io: &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
    let factory = match paused_paimon_catalogs(input.config) {
        Some(mut catalogs) => {
            for (handle, deployment) in &mut catalogs {
                deployment.install(handle, input.filesystem, Some(scan_io.range_service()))?;
            }
            PaimonExecutionRoleBindingFactory::with_static_catalogs(catalogs)
        }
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
            Boolean, DataSize, DoubleBits, Duration, Integer, SchemaNames,
        };
        use novarocks_connector_api::connector::{
            ConnectorSessionDefault::Public, ConnectorSessionDefaultValue::Enum,
        };
        use novarocks_hive::properties::{
            DYNAMIC_FILTERING_WAIT_TIMEOUT, FILTER_SCHEMAS, IGNORE_ABSENT, MIN_WEIGHT, NAMES,
            PARQUET_SIZE, PRECISION, REQUIRE_FILTER, ROW_PROJECTION,
            SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT, SESSION_FILTER_SCHEMAS, SESSION_IGNORE_ABSENT,
            SESSION_MIN_WEIGHT, SESSION_NAMES, SESSION_PARQUET_SIZE, SESSION_PRECISION,
            SESSION_REQUIRE_FILTER, SESSION_ROW_PROJECTION, SESSION_SIZE, SESSION_WEIGHTED, SIZE,
            WEIGHTED, parse_dynamic_filtering_wait_timeout, precision, split_size, valid_weight,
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
        let (
            Some(Public(Boolean(row_projection))),
            Some(Public(Boolean(names))),
            Some(Public(Boolean(ignore))),
            Some(Public(Boolean(required))),
            Some(Public(SchemaNames(schemas))),
        ) = (
            defaults.get(SESSION_ROW_PROJECTION),
            defaults.get(SESSION_NAMES),
            defaults.get(SESSION_IGNORE_ABSENT),
            defaults.get(SESSION_REQUIRE_FILTER),
            defaults.get(SESSION_FILTER_SCHEMAS),
        )
        else {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Missing Hive partition settings",
            });
        };
        let (
            Some(Public(Duration(wait))),
            Some(Public(DataSize(general))),
            Some(Public(DataSize(parquet))),
            Some(Public(Boolean(weighted))),
            Some(Public(DoubleBits(minimum))),
        ) = (
            defaults.get(SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT),
            defaults.get(SESSION_SIZE),
            defaults.get(SESSION_PARQUET_SIZE),
            defaults.get(SESSION_WEIGHTED),
            defaults.get(SESSION_MIN_WEIGHT),
        )
        else {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Missing Hive split settings",
            });
        };
        use novarocks_hive::properties::{self as hive, parquet as pq};
        let (
            Some(Public(Boolean(statistics))),
            Some(Public(Integer(sample))),
            Some(Public(Boolean(ignore_corrupt))),
        ) = (
            defaults.get(hive::SESSION_STATISTICS),
            defaults.get(hive::SESSION_SAMPLE),
            defaults.get(hive::SESSION_IGNORE_CORRUPT),
        )
        else {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Missing Hive statistics settings",
            });
        };
        let (
            Some(Public(Boolean(ignore_statistics))),
            Some(Public(Boolean(index))),
            Some(Public(Boolean(bloom))),
            Some(Public(DataSize(block))),
            Some(Public(Integer(rows))),
            Some(Public(DataSize(small))),
        ) = (
            defaults.get(pq::SESSION_IGNORE),
            defaults.get(pq::SESSION_INDEX),
            defaults.get(pq::SESSION_BLOOM),
            defaults.get(pq::SESSION_BLOCK),
            defaults.get(pq::SESSION_ROWS),
            defaults.get(pq::SESSION_SMALL),
        )
        else {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Missing Hive Parquet settings",
            });
        };
        let size = |name, bytes: u64, description| {
            PropertyDeclaration::catalog(
                name,
                T::Varchar,
                Some(V::Varchar(format!("{bytes}B"))),
                description,
                true,
                |v| match v {
                    V::Varchar(value) if split_size(value).is_some() => Ok(()),
                    _ => Err("Expected a positive data size".into()),
                },
            )
        };
        Ok(vec![
            PropertyDeclaration::catalog(hive::SESSION_STATISTICS,T::Boolean,Some(V::Boolean(*statistics)),"Expose table statistics",false,|_| Ok(()))?.with_default_source(Source::Deployment(hive::STATISTICS)),
            PropertyDeclaration::catalog(hive::SESSION_SAMPLE,T::Integer,Some(V::Integer(*sample)),"Maximum sample size of the partitions column statistics",false,|v| match v {V::Integer(n) if *n > 0=> Ok(()), _=>Err("Expected a positive sample size".into())})?.with_default_source(Source::Deployment(hive::SAMPLE)),
            PropertyDeclaration::catalog(hive::SESSION_IGNORE_CORRUPT,T::Boolean,Some(V::Boolean(*ignore_corrupt)),"Experimental: Ignore corrupted statistics rather than failing",false,|_|Ok(()))?.with_default_source(Source::Deployment(hive::IGNORE_CORRUPT)),
            PropertyDeclaration::catalog(pq::SESSION_IGNORE,T::Boolean,Some(V::Boolean(*ignore_statistics)),"Ignore statistics from Parquet to allow querying files with corrupted or incorrect statistics",false,|_| Ok(()))?.with_default_source(Source::Deployment(pq::IGNORE)),
            PropertyDeclaration::catalog(pq::SESSION_INDEX,T::Boolean,Some(V::Boolean(*index)),"Use Parquet column index",false,|_| Ok(()))?.with_default_source(Source::Deployment(pq::INDEX)),
            PropertyDeclaration::catalog(pq::SESSION_BLOOM,T::Boolean,Some(V::Boolean(*bloom)),"Use Parquet Bloom filters",false,|_| Ok(()))?.with_default_source(Source::Deployment(pq::BLOOM)),
            PropertyDeclaration::catalog(pq::SESSION_BLOCK,T::Varchar,Some(V::Varchar(format!("{block}B"))),"Parquet: Maximum size of a block to read",false,|v| match v {V::Varchar(value) if pq::size(pq::BLOCK,value).is_some()=>Ok(()), _=>Err("Invalid Parquet data size".into())})?.with_default_source(Source::Deployment(pq::BLOCK)),
            PropertyDeclaration::catalog(pq::SESSION_ROWS,T::Integer,Some(V::Integer(*rows)),"Parquet: Maximum number of rows read in a batch",false,|v| match v {V::Integer(n) if pq::row_count(*n).is_some()=>Ok(()), _=>Err("Expected 128 to 65536 rows".into())})?.with_default_source(Source::Deployment(pq::ROWS)),
            PropertyDeclaration::catalog(pq::SESSION_SMALL,T::Varchar,Some(V::Varchar(format!("{small}B"))),"Parquet: Size below which a parquet file will be read entirely",false,|v| match v {V::Varchar(value) if pq::size(pq::SMALL,value).is_some()=>Ok(()), _=>Err("Invalid Parquet data size".into())})?.with_default_source(Source::Deployment(pq::SMALL)),
            PropertyDeclaration::catalog(
                SESSION_DYNAMIC_FILTERING_WAIT_TIMEOUT,
                T::Varchar,
                Some(V::Varchar(wait.to_string())),
                "Duration to wait for completion of dynamic filters during split generation",
                false,
                |v| match v {
                    V::Varchar(value) if parse_dynamic_filtering_wait_timeout(value).is_some() => Ok(()),
                    _ => Err("Expected a valid duration".into()),
                },
            )?.with_default_source(Source::Deployment(DYNAMIC_FILTERING_WAIT_TIMEOUT)),
            size(SESSION_SIZE,*general,"Max split size")?.with_default_source(Source::Deployment(SIZE)),
            size(SESSION_PARQUET_SIZE,*parquet,"Max split size for Parquet files")?.with_default_source(Source::Deployment(PARQUET_SIZE)),
            PropertyDeclaration::catalog(SESSION_WEIGHTED,T::Boolean,Some(V::Boolean(*weighted)),"Enable estimating split weights based on size in bytes",false, |_|Ok(()))?.with_default_source(Source::Deployment(WEIGHTED)),
            PropertyDeclaration::catalog(SESSION_MIN_WEIGHT,T::Double,Some(V::Double(f64::from_bits(*minimum))),"Minimum assigned split weight when size based split weighting is enabled",false, |v| match v {
                V::Double(weight) if valid_weight(*weight) => Ok(()),
                _ => Err("Expected a split weight greater than zero and at most one".into()),
            })?.with_default_source(Source::Deployment(MIN_WEIGHT)),
            PropertyDeclaration::catalog(SESSION_ROW_PROJECTION,T::Boolean,Some(V::Boolean(*row_projection)),"Read only required fields from a row type",false, |_|Ok(()))?.with_default_source(Source::Deployment(ROW_PROJECTION)),
            PropertyDeclaration::catalog(SESSION_NAMES,T::Boolean,Some(V::Boolean(*names)),"Parquet: Access Parquet columns using names from the file",false, |_|Ok(()))?.with_default_source(Source::Deployment(NAMES)),
            PropertyDeclaration::catalog(SESSION_IGNORE_ABSENT, T::Boolean, Some(V::Boolean(*ignore)), "Ignore partitions when the file system location does not exist rather than failing the query.", false, |_| Ok(()))?.with_default_source(Source::Deployment(IGNORE_ABSENT)),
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
            COLLECT_EXTENDED_STATISTICS_ON_WRITE_SESSION_PROPERTY, DYNAMIC_FILTERING_WAIT_TIMEOUT,
            DYNAMIC_FILTERING_WAIT_TIMEOUT_SESSION_PROPERTY, EXPIRE_SNAPSHOTS_MIN_RETENTION,
            EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY, EXTENDED_STATISTICS_COLLECT_ON_WRITE,
            INCREMENTAL_REFRESH_ENABLED, INCREMENTAL_REFRESH_SESSION_PROPERTY,
            MAX_PARTITIONS_PER_WRITER, MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY,
            PARQUET_MAX_READ_BLOCK_ROW_COUNT, PARQUET_MAX_READ_BLOCK_SIZE,
            PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY,
            PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY, PARQUET_USE_COLUMN_INDEX,
            PARQUET_USE_COLUMN_INDEX_SESSION_PROPERTY, REMOVE_ORPHAN_FILES_MIN_RETENTION,
            REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
            STATISTICS_ENABLED_SESSION_PROPERTY, TABLE_STATISTICS_ENABLED,
            parse_dynamic_filtering_wait_timeout, parse_parquet_read_block_size,
            validate_parquet_read_block_rows,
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
        type ParseDuration = fn(&str) -> Option<ConnectorMaintenanceDuration>;
        let duration_property = |name, key, description, parse: ParseDuration| {
            let (Value::Duration(duration), visibility) = read_value(name)? else {
                return Err(invalid());
            };
            Ok(PropertyDeclaration::catalog(
                name,
                T::Varchar,
                public_value(V::Varchar(duration.to_string()), visibility),
                description,
                false,
                move |value| match value {
                    V::Varchar(text) if parse(text).is_some() => Ok(()),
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
                ConnectorMaintenanceDuration::parse,
            )?,
            duration_property(
                REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY,
                REMOVE_ORPHAN_FILES_MIN_RETENTION,
                "Minimum retention for removing Iceberg orphan files",
                ConnectorMaintenanceDuration::parse,
            )?,
            duration_property(
                DYNAMIC_FILTERING_WAIT_TIMEOUT_SESSION_PROPERTY,
                DYNAMIC_FILTERING_WAIT_TIMEOUT,
                "Duration to wait for completion of dynamic filters during split generation",
                parse_dynamic_filtering_wait_timeout,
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
mod tests;
