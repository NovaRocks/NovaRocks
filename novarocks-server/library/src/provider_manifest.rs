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

//! Server-owned provider manifest and role-local factory projection.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use anyhow::Context;
use novarocks_connector_contract::{
    PureProviderManifestEntry, PureProviderProgramCatalog, PureProviderProgramDefinition,
};
use novarocks_connector_iceberg::commit::write_stack::{
    IcebergWriteLayoutRecipeCompiler, IcebergWriteRecipeCompiler,
};
use novarocks_connector_iceberg::resources::IcebergMetadataResources;
use novarocks_connector_iceberg::role_binding::IcebergControlCatalogDeployment;
use novarocks_connector_iceberg::typed_read::codec::IcebergReadRecipeCompiler;
use novarocks_connector_iceberg::{
    IcebergControlRoleBindingFactory, IcebergExecutionRestAuthority,
    IcebergExecutionRoleBindingFactory,
};
use novarocks_connector_paimon::role_binding::{
    PaimonControlRoleBindingFactory, PaimonExecutionRoleBindingFactory,
};
use novarocks_query_application::sql::session::registry::{
    CatalogPropertyDeclarationFactory, EmptyCatalogPropertyDeclarationFactory,
    SessionPropertyBaseline, SessionPropertyRegistry,
};
use novarocks_spi::connector::provider::{ProviderContractDefinition, SealedProviderRegistry};
use novarocks_spi::connector::{
    ConnectorCodecError, ConnectorControlRoleBindingFactory, ConnectorExecutionRoleBindingFactory,
    ConnectorProviderId,
};
use novarocks_types::ClusterRole;

use crate::app_config::NovaRocksConfig;
use crate::deployment_config::{
    PreparedCatalogDeployment, PreparedRoleCatalog, RoleIcebergCatalog,
};
use crate::scan_io::ScanIoServices;
use crate::static_plan::CompositionControl;

type ContractBuilder = fn() -> Result<ProviderContractDefinition, ConnectorCodecError>;
/// The product inputs shared by every registered role-local builder.
/// Observation slots are inert until the role's exact session is authorized.
struct ProviderFactoryInput<'a> {
    config: &'a NovaRocksConfig,
    runtime: tokio::runtime::Handle,
    filesystem: &'a novarocks_fs::FsAccessResources,
    #[cfg(novarocks_dev_controls)]
    test_slots: &'a crate::provider_test_slots::ProviderTestSlots,
}

type ControlFactoryBuilder =
    fn(&ProviderFactoryInput<'_>) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>>;
type ExecutionFactoryBuilder = fn(
    &ProviderFactoryInput<'_>,
    &ScanIoServices,
) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>>;
/// A provider's installed pure program ports, addressed by its sealed
/// contract identity. They compile frozen facts only and bind no instance.
type PureProgramBuilder =
    fn(ConnectorProviderId) -> PureProviderProgramDefinition<ConnectorCodecError>;

type MetadataIoGeometryBuilder = fn() -> Result<
    novarocks_spi::connector::ConnectorMetadataMaintenanceIoGeometry,
    novarocks_spi::connector::ConnectorError,
>;

#[derive(Clone, Copy)]
struct ProviderBuilderDefinition {
    contract: ContractBuilder,
    control: Option<ControlFactoryBuilder>,
    execution: Option<ExecutionFactoryBuilder>,
    // Design: ADR-0200 (docs/adr/ADR-0200-upstream-iceberg-backports-and-provider-suspension.md)
    pure: Option<PureProgramBuilder>,
    metadata_io_geometry: Option<MetadataIoGeometryBuilder>,
    write_io_geometry: Option<MetadataIoGeometryBuilder>,
    read_io_geometry: Option<MetadataIoGeometryBuilder>,
    staged_create_source_bytes:
        Option<fn() -> Result<u64, novarocks_spi::connector::ConnectorError>>,
}

struct SealedProviderBuilder {
    provider_id: ConnectorProviderId,
    control: ControlFactoryBuilder,
    execution: ExecutionFactoryBuilder,
    // Design: ADR-0200 (docs/adr/ADR-0200-upstream-iceberg-backports-and-provider-suspension.md)
    pure: Option<PureProgramBuilder>,
    metadata_io_geometry: Option<MetadataIoGeometryBuilder>,
    write_io_geometry: Option<MetadataIoGeometryBuilder>,
    read_io_geometry: Option<MetadataIoGeometryBuilder>,
    staged_create_source_bytes:
        Option<fn() -> Result<u64, novarocks_spi::connector::ConnectorError>>,
}

// Design: ADR-0139 (docs/adr/ADR-0139-sealed-active-provider-manifest.md)
const PROVIDER_BUILDERS: &[ProviderBuilderDefinition] = &[
    ProviderBuilderDefinition {
        contract: novarocks_connector_iceberg::iceberg_contract_definition,
        control: Some(build_iceberg_control_factory),
        execution: Some(build_iceberg_execution_factory),
        pure: Some(iceberg_pure_program),
        metadata_io_geometry: Some(novarocks_connector_iceberg::metadata_maintenance_io_geometry),
        write_io_geometry: Some(novarocks_connector_iceberg::write_control_io_geometry),
        read_io_geometry: Some(novarocks_connector_iceberg::read_io_geometry),
        staged_create_source_bytes: Some(novarocks_connector_iceberg::catalog_control::staged_create::staged_create_async_source_bytes),
    },
    ProviderBuilderDefinition {
        contract: novarocks_connector_paimon::definition::paimon_contract_definition,
        control: Some(build_paimon_control_factory),
        execution: Some(build_paimon_execution_factory),
        pure: None,
        metadata_io_geometry: None,
        write_io_geometry: None,
        read_io_geometry: None,
        staged_create_source_bytes: None,
    },
];

/// One immutable provider contract registry paired with its role-local builders.
///
/// Sealing invokes only contract builders. Role builders are called later by
/// the selected role projection, so FE never constructs BE credentials or
/// execution resources and BE never constructs FE credentials or control
/// resources.
pub struct ServerProviderManifest {
    contracts: SealedProviderRegistry,
    builders: Arc<[SealedProviderBuilder]>,
}

impl ServerProviderManifest {
    pub fn seal() -> anyhow::Result<Self> {
        Self::seal_definitions(PROVIDER_BUILDERS)
    }

    fn seal_definitions(definitions: &[ProviderBuilderDefinition]) -> anyhow::Result<Self> {
        let mut contracts = Vec::with_capacity(definitions.len());
        let mut builders = Vec::with_capacity(definitions.len());
        for definition in definitions {
            let contract = (definition.contract)().context("build provider contract")?;
            let provider_id = contract.provider_id().clone();
            let control = definition.control.ok_or_else(|| {
                anyhow::anyhow!(
                    "provider `{}` has no FE control factory builder",
                    provider_id.as_str()
                )
            })?;
            let execution = definition.execution.ok_or_else(|| {
                anyhow::anyhow!(
                    "provider `{}` has no BE execution factory builder",
                    provider_id.as_str()
                )
            })?;
            contracts.push(contract);
            builders.push(SealedProviderBuilder {
                provider_id,
                control,
                execution,
                pure: definition.pure,
                metadata_io_geometry: definition.metadata_io_geometry,
                write_io_geometry: definition.write_io_geometry,
                read_io_geometry: definition.read_io_geometry,
                staged_create_source_bytes: definition.staged_create_source_bytes,
            });
        }

        let contracts = SealedProviderRegistry::seal(contracts)
            .map_err(|error| anyhow::anyhow!("seal server provider registry: {error}"))?;
        builders.sort_by(|left, right| left.provider_id.cmp(&right.provider_id));
        anyhow::ensure!(
            contracts.definitions().len() == builders.len(),
            "sealed provider contracts and builders disagree on provider count"
        );
        for (contract, builder) in contracts.definitions().iter().zip(&builders) {
            anyhow::ensure!(
                contract.provider_id() == &builder.provider_id,
                "sealed provider contract and builder identities disagree"
            );
        }
        Ok(Self {
            contracts,
            builders: Arc::from(builders),
        })
    }

    pub const fn contracts(&self) -> &SealedProviderRegistry {
        &self.contracts
    }

    /// Pure fixed backing of the original active metadata action factory.
    /// This does not bind a catalog generation, route, or runtime capability.
    pub fn metadata_maintenance_io_geometry(
        &self,
    ) -> anyhow::Result<novarocks_spi::connector::ConnectorMetadataMaintenanceIoGeometry> {
        let mut authors = self.builders.iter().filter_map(|builder| {
            builder
                .metadata_io_geometry
                .map(|quote| (&builder.provider_id, quote))
        });
        let (provider, quote) = authors.next().ok_or_else(|| {
            anyhow::anyhow!("server manifest has no metadata I/O geometry author")
        })?;
        anyhow::ensure!(
            authors.next().is_none(),
            "multiple metadata I/O factories require explicit composition"
        );
        quote().with_context(|| format!("quote `{}` metadata I/O factory", provider.as_str()))
    }

    /// Fixed maxima of the actual enabled statement factories. Each original
    /// root owns one statement action; no Provider is inferred from a catalog.
    pub fn statement_io_geometry(
        &self,
    ) -> anyhow::Result<novarocks_spi::connector::ConnectorMetadataMaintenanceIoGeometry> {
        let mut maximum: Option<novarocks_spi::connector::ConnectorMetadataMaintenanceIoGeometry> =
            None;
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
                        builder.provider_id.as_str()
                    )
                })?;
                maximum = Some(match maximum {
                    None => actual,
                    Some(old) => {
                        novarocks_spi::connector::ConnectorMetadataMaintenanceIoGeometry::new(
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
                        builder.provider_id.as_str()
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
        config: &NovaRocksConfig,
        runtime: tokio::runtime::Handle,
        filesystem: &novarocks_fs::FsAccessResources,
        #[cfg(novarocks_dev_controls)] test_slots: &crate::provider_test_slots::ProviderTestSlots,
    ) -> anyhow::Result<Vec<Arc<dyn ConnectorControlRoleBindingFactory>>> {
        let input = ProviderFactoryInput {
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
                    format!("compose `{}` FE factory", builder.provider_id.as_str())
                })?;
                validate_factory_identity(
                    "FE control",
                    &builder.provider_id,
                    &factory.provider_id(),
                )?;
                Ok(factory)
            })
            .collect()
    }

    /// Compose the FE registry from sealed provider factories and application owners.
    /// Instance defaults come from the exact admitted provider configuration.
    pub fn compose_configured_session_property_registry(
        &self,
        baseline: SessionPropertyBaseline,
    ) -> anyhow::Result<SessionPropertyRegistry> {
        SessionPropertyRegistry::with_configured_baseline(
            self.session_property_factories(),
            baseline,
        )
        .context("compose sealed provider session property declarations")
    }

    fn session_property_factories(&self) -> Vec<Arc<dyn CatalogPropertyDeclarationFactory>> {
        self.builders
            .iter()
            .map(|builder| {
                let factory: Arc<dyn CatalogPropertyDeclarationFactory> =
                    if builder.provider_id.as_str() == "iceberg" {
                        Arc::new(IcebergSessionProperties(builder.provider_id.clone()))
                    } else {
                        Arc::new(EmptyCatalogPropertyDeclarationFactory::new(
                            builder.provider_id.clone(),
                        ))
                    };
                factory
            })
            .collect()
    }

    /// Composes the installed pure provider program catalogue.
    ///
    /// Active pure builders are checked against their sealed read/write
    /// contracts. Suspended providers retain their contracts and role factories
    /// but do not enter this catalogue. No runtime instance, split or credential
    /// is bound.
    pub fn compose_pure_program_catalog(
        &self,
    ) -> anyhow::Result<PureProviderProgramCatalog<ConnectorCodecError>> {
        let manifest = self
            .contracts
            .definitions()
            .iter()
            .filter(|contract| {
                self.builders.iter().any(|builder| {
                    builder.provider_id == *contract.provider_id() && builder.pure.is_some()
                })
            })
            .map(|contract| {
                let entry = PureProviderManifestEntry::new(
                    contract.provider_id().clone(),
                    true,
                    contract.write().is_some(),
                );
                if contract.provider_id().as_str() == novarocks_connector_iceberg::PROVIDER_ID {
                    entry.with_write_layout()
                } else {
                    entry
                }
            })
            .collect::<Vec<_>>();
        let definitions = self
            .builders
            .iter()
            .filter_map(|builder| builder.pure.map(|pure| pure(builder.provider_id.clone())))
            .collect();
        PureProviderProgramCatalog::try_new(&manifest, definitions, &CompositionControl)
            .map_err(|error| anyhow::anyhow!("compose pure provider program catalogue: {error}"))
    }

    pub fn compose_execution_factories(
        &self,
        config: &NovaRocksConfig,
        runtime: tokio::runtime::Handle,
        filesystem: &novarocks_fs::FsAccessResources,
        scan_io: &ScanIoServices,
        #[cfg(novarocks_dev_controls)] test_slots: &crate::provider_test_slots::ProviderTestSlots,
    ) -> anyhow::Result<Vec<Arc<dyn ConnectorExecutionRoleBindingFactory>>> {
        #[cfg(novarocks_dev_controls)]
        test_slots
            .register_storage(filesystem.storage_authority_registry().clone())
            .map_err(anyhow::Error::msg)?;
        let input = ProviderFactoryInput {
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
                    format!("compose `{}` BE factory", builder.provider_id.as_str())
                })?;
                validate_factory_identity(
                    "BE execution",
                    &builder.provider_id,
                    &factory.provider_id(),
                )?;
                Ok(factory)
            })
            .collect()
    }
}

fn validate_factory_identity(
    role: &str,
    contract_provider_id: &ConnectorProviderId,
    factory_provider_id: &ConnectorProviderId,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        contract_provider_id == factory_provider_id,
        "provider contract `{}` and {role} factory `{}` have different identities",
        contract_provider_id.as_str(),
        factory_provider_id.as_str()
    );
    Ok(())
}

fn build_iceberg_control_factory(
    input: &ProviderFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    let config = input.config;
    let runtime = input.runtime.clone();
    let metadata_binding =
        novarocks_connector_iceberg::access_binding::IcebergReadBinding::for_role_resources(
            input.filesystem.clone(),
            ClusterRole::Fe,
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
                | RoleIcebergCatalog::Hadoop(configuration) => (configuration.clone(), None),
                RoleIcebergCatalog::Hive(None) => {
                    anyhow::bail!("FE static Iceberg HMS definition was not prepared")
                }
            };
            local.insert(
                entry.handle.clone(),
                Arc::new(IcebergControlCatalogDeployment {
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
    input: &ProviderFactoryInput<'_>,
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
                novarocks_connector_iceberg::role_binding::IcebergExecutionCatalogDeployment {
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
) -> novarocks_connector_iceberg::typed_read::page_source_provider::IcebergPageSourceProviderOptions
{
    let mut options = novarocks_connector_iceberg::typed_read::page_source_provider::IcebergPageSourceProviderOptions::default();
    options.reader_options.coalesce_reads = config.runtime.io_coalesce_read_enable;
    options.reader_options.coalesce_max_bytes = config.runtime.io_coalesce_read_max_buffer_size;
    options.reader_options.coalesce_max_gap = config.runtime.io_coalesce_read_max_distance_size;
    options
}

fn iceberg_pure_program(
    provider: ConnectorProviderId,
) -> PureProviderProgramDefinition<ConnectorCodecError> {
    PureProviderProgramDefinition::new(
        provider,
        Some(Arc::new(IcebergReadRecipeCompiler)),
        Some(Arc::new(IcebergWriteRecipeCompiler)),
    )
    .with_write_layout(Arc::new(IcebergWriteLayoutRecipeCompiler))
}

fn build_paimon_control_factory(
    input: &ProviderFactoryInput<'_>,
) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
    let factory = match paused_paimon_catalogs(input.config) {
        Some(catalogs) => PaimonControlRoleBindingFactory::with_static_catalogs(catalogs),
        None => PaimonControlRoleBindingFactory::default(),
    };
    Ok(Arc::new(factory))
}
fn build_paimon_execution_factory(
    input: &ProviderFactoryInput<'_>,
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
        novarocks_connector_contract::CatalogHandle,
        novarocks_connector_paimon::role_binding::PausedPaimonDeployment,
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
                PreparedRoleCatalog::Iceberg(_) => None,
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use novarocks_spi::connector::provider::{
        ConnectorCodecDeclaration, ProviderReadCodecDefinitions, ProviderReadContractDefinition,
    };
    use novarocks_spi::connector::{
        CatalogProperties, ConnectorCodecCategory, ConnectorCodecRevision,
        ConnectorControlRoleBinding, ConnectorExecutionRoleBinding, ConnectorMaterializationError,
        MaterializationContext, NormalizedCatalogProperties,
    };

    use super::*;

    #[test]
    fn sealed_fe_catalog_registry_installs_the_mv_property_only_for_iceberg() {
        use novarocks_mv_application::session_properties::INCREMENTAL_REFRESH_ENABLED;
        use novarocks_query_application::sql::session::registry::{
            CatalogPropertyIdentity, SessionPropertyError, SessionPropertyType,
            SessionPropertyValue,
        };
        use novarocks_spi::connector::{
            ConnectorControlRuntimeId, ConnectorInstanceId, ConnectorProviderBindingKey,
            ProviderBindingEpoch,
        };

        let registry = ServerProviderManifest::seal()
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
        let identity = |catalog, provider| {
            let instance_id = ConnectorInstanceId::parse(catalog).unwrap();
            CatalogPropertyIdentity {
                attachment_id: "00000000-0000-0000-0000-000000000001".parse().unwrap(),
                control_runtime_id: ConnectorControlRuntimeId::new(),
                binding_key: ConnectorProviderBindingKey {
                    instance_id: instance_id.clone(),
                    incarnation: ProviderBindingEpoch::from_bytes([1; 16]),
                },
                instance_id,
                provider_id: ConnectorProviderId::parse(provider).unwrap(),
                generation: 1,
            }
        };
        let defaults = iceberg_session_properties_tests::catalog_defaults(false);
        let iceberg = registry
            .bind_catalog_with_defaults("lake", identity("lake", "iceberg"), &defaults)
            .unwrap();
        let observation: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tools/trino-config-inventory/trino_484_session_reference.json"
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

    fn fixture_contract() -> Result<ProviderContractDefinition, ConnectorCodecError> {
        contract("fixture")
    }

    fn duplicate_fixture_contract() -> Result<ProviderContractDefinition, ConnectorCodecError> {
        contract("fixture")
    }

    fn contract(id: &str) -> Result<ProviderContractDefinition, ConnectorCodecError> {
        let provider_id = ConnectorProviderId::parse(id).expect("fixture provider ID");
        let declaration = |category| {
            ConnectorCodecDeclaration::try_new(
                provider_id.clone(),
                category,
                ConnectorCodecRevision::try_new(1).expect("revision"),
                format!("fixture.{category:?}"),
                b"fixture descriptor".as_slice(),
            )
        };
        ProviderContractDefinition::read_only(
            provider_id.clone(),
            ProviderReadContractDefinition::new(ProviderReadCodecDefinitions::try_new(
                declaration(ConnectorCodecCategory::ReadTable)?,
                declaration(ConnectorCodecCategory::ReadView)?,
                declaration(ConnectorCodecCategory::ReadColumn)?,
                declaration(ConnectorCodecCategory::ReadSplit)?,
            )?),
        )
    }

    struct FixtureFactory {
        provider_id: ConnectorProviderId,
    }

    impl ConnectorControlRoleBindingFactory for FixtureFactory {
        fn provider_id(&self) -> ConnectorProviderId {
            self.provider_id.clone()
        }

        fn normalize_and_validate(
            &self,
            _properties: CatalogProperties,
        ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
            unreachable!("manifest projection never invokes provider behavior")
        }

        fn open_catalog(
            &self,
            _identity: novarocks_spi::connector::CatalogScopeIdentity,
        ) -> Arc<dyn novarocks_spi::connector::ProviderCatalogControlFactory> {
            unreachable!("manifest projection never invokes provider behavior")
        }
    }

    impl novarocks_spi::connector::ProviderCatalogControlFactory for FixtureFactory {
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
            unreachable!("manifest projection never invokes provider behavior")
        }
    }

    impl ConnectorExecutionRoleBindingFactory for FixtureFactory {
        fn provider_id(&self) -> ConnectorProviderId {
            self.provider_id.clone()
        }

        fn bind(
            &self,
            _properties: &NormalizedCatalogProperties,
        ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
            unreachable!("manifest projection never invokes provider behavior")
        }
    }

    #[test]
    fn sealed_metadata_geometry_is_the_same_iceberg_factory_without_a_role_session() {
        let manifest = ServerProviderManifest::seal().unwrap();
        assert_eq!(
            manifest.metadata_maintenance_io_geometry().unwrap(),
            novarocks_connector_iceberg::metadata_maintenance_io_geometry().unwrap()
        );
    }

    #[test]
    fn staged_create_backing_comes_from_the_same_provider_without_a_role_session() {
        let manifest = ServerProviderManifest::seal().unwrap();
        let actual = manifest.staged_create_source_bytes().unwrap();
        assert_eq!(actual, novarocks_connector_iceberg::catalog_control::staged_create::staged_create_async_source_bytes().unwrap());
        assert!(actual > 0);
    }

    #[test]
    fn statement_geometry_uses_the_same_provider_authored_components() {
        let manifest = ServerProviderManifest::seal().unwrap();
        let actual = manifest.statement_io_geometry().unwrap();
        let write = novarocks_connector_iceberg::write_control_io_geometry().unwrap();
        let maintenance = novarocks_connector_iceberg::metadata_maintenance_io_geometry().unwrap();
        let iceberg_read = novarocks_connector_iceberg::read_io_geometry().unwrap();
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
        _input: &ProviderFactoryInput<'_>,
    ) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
        Ok(Arc::new(FixtureFactory {
            provider_id: ConnectorProviderId::parse("other").expect("fixture provider ID"),
        }))
    }

    fn fixture_control_factory(
        _input: &ProviderFactoryInput<'_>,
    ) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
        Ok(Arc::new(FixtureFactory {
            provider_id: ConnectorProviderId::parse("fixture").expect("fixture provider ID"),
        }))
    }

    fn fixture_execution_factory(
        _input: &ProviderFactoryInput<'_>,
        _scan_io: &ScanIoServices,
    ) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
        Ok(Arc::new(FixtureFactory {
            provider_id: ConnectorProviderId::parse("fixture").expect("fixture provider ID"),
        }))
    }

    /// A fixture with no pure facet; these cases never compose a catalogue.
    fn fixture_pure_program(
        provider: ConnectorProviderId,
    ) -> PureProviderProgramDefinition<ConnectorCodecError> {
        PureProviderProgramDefinition::new(provider, None, None)
    }

    fn counted_control_factory(
        input: &ProviderFactoryInput<'_>,
    ) -> anyhow::Result<Arc<dyn ConnectorControlRoleBindingFactory>> {
        CONTROL_BUILDS.fetch_add(1, Ordering::AcqRel);
        fixture_control_factory(input)
    }

    fn counted_execution_factory(
        input: &ProviderFactoryInput<'_>,
        scan_io: &ScanIoServices,
    ) -> anyhow::Result<Arc<dyn ConnectorExecutionRoleBindingFactory>> {
        EXECUTION_BUILDS.fetch_add(1, Ordering::AcqRel);
        fixture_execution_factory(input, scan_io)
    }

    #[test]
    fn sealing_rejects_a_missing_role_factory() {
        let error = ServerProviderManifest::seal_definitions(&[ProviderBuilderDefinition {
            contract: fixture_contract,
            control: Some(fixture_control_factory),
            execution: None,
            pure: Some(fixture_pure_program),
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
    fn sealing_rejects_duplicate_provider_contracts() {
        let error = ServerProviderManifest::seal_definitions(&[
            ProviderBuilderDefinition {
                contract: fixture_contract,
                control: Some(fixture_control_factory),
                execution: Some(fixture_execution_factory),
                pure: Some(fixture_pure_program),
                metadata_io_geometry: None,
                write_io_geometry: None,
                read_io_geometry: None,
                staged_create_source_bytes: None,
            },
            ProviderBuilderDefinition {
                contract: duplicate_fixture_contract,
                control: Some(fixture_control_factory),
                execution: Some(fixture_execution_factory),
                pure: Some(fixture_pure_program),
                metadata_io_geometry: None,
                write_io_geometry: None,
                read_io_geometry: None,
                staged_create_source_bytes: None,
            },
        ])
        .err()
        .expect("duplicate contract must fail")
        .to_string();
        assert!(error.contains("registered more than once"), "{error}");
    }

    #[test]
    fn role_projection_rejects_factory_identity_drift() {
        let manifest = ServerProviderManifest::seal_definitions(&[ProviderBuilderDefinition {
            contract: fixture_contract,
            control: Some(drifted_control_factory),
            execution: Some(fixture_execution_factory),
            pure: Some(fixture_pure_program),
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        }])
        .expect("contract-only sealing must not invoke factories");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let filesystem = crate::composition::compose_connector_file_planning_resources(
            &NovaRocksConfig::default(),
            runtime.handle().clone(),
        )
        .expect("explicit FS resources");
        #[cfg(novarocks_dev_controls)]
        let test_slots = crate::provider_test_slots::ProviderTestSlots::default();
        let error = manifest
            .compose_control_factories(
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
        let manifest = ServerProviderManifest::seal_definitions(&[ProviderBuilderDefinition {
            contract: fixture_contract,
            control: Some(counted_control_factory),
            execution: Some(counted_execution_factory),
            pure: Some(fixture_pure_program),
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
        let test_slots = crate::provider_test_slots::ProviderTestSlots::default();
        manifest
            .compose_control_factories(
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
        let manifest = ServerProviderManifest::seal().expect("server provider manifest");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let directory = tempfile::tempdir().expect("role configuration directory");
        let prepare_config = |role, filename| {
            let mut config = NovaRocksConfig::default();
            config.cluster.role = role;
            config.prepared_catalogs = Some(
                config
                    .catalog
                    .prepare_with_env(role, &directory.path().join(filename), None, |_| None)
                    .expect("role catalog preflight"),
            );
            config
        };
        let fe_config = prepare_config(ClusterRole::Fe, "fe.toml");
        let be_config = prepare_config(ClusterRole::Be, "be.toml");
        let filesystem = crate::composition::compose_connector_file_planning_resources(
            &fe_config,
            runtime.handle().clone(),
        )
        .expect("explicit FS resources");
        #[cfg(novarocks_dev_controls)]
        let test_slots = crate::provider_test_slots::ProviderTestSlots::default();
        let contract_ids = manifest
            .contracts()
            .definitions()
            .iter()
            .map(|contract| contract.provider_id().as_str().to_owned())
            .collect::<Vec<_>>();
        let control_ids = manifest
            .compose_control_factories(
                &fe_config,
                runtime.handle().clone(),
                &filesystem,
                #[cfg(novarocks_dev_controls)]
                &test_slots,
            )
            .expect("FE projection")
            .into_iter()
            .map(|factory| factory.provider_id().as_str().to_owned())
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
            .map(|factory| factory.provider_id().as_str().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(contract_ids, vec!["iceberg", "paimon"]);
        assert_eq!(control_ids, contract_ids);
        assert_eq!(execution_ids, contract_ids);
        #[cfg(novarocks_dev_controls)]
        {
            // Building either role attaches inert slots, without activating a session.
            test_slots
                .iceberg
                .activate(Vec::new())
                .expect("role composition must not activate provider observations");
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

    /// Suspended providers keep their wire contracts but install no pure ports.
    #[test]
    fn the_server_manifest_composes_its_pure_program_catalogue() {
        let manifest = ServerProviderManifest::seal().expect("server provider manifest");
        let catalog = manifest
            .compose_pure_program_catalog()
            .expect("pure provider program catalogue");
        assert_eq!(catalog.provider_count(), 1);
        let paimon = manifest
            .builders
            .iter()
            .find(|builder| builder.provider_id.as_str() == "paimon")
            .unwrap();
        assert!(paimon.pure.is_none());
        assert!(paimon.read_io_geometry.is_none());
        let facets = manifest
            .contracts()
            .definitions()
            .iter()
            .map(|contract| {
                (
                    contract.provider_id().as_str().to_owned(),
                    contract.write().is_some(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            facets,
            vec![("iceberg".to_owned(), true), ("paimon".to_owned(), false)]
        );
    }

    /// Installed ports that disagree with the sealed contract fail
    /// composition rather than admitting a provider with a missing facet.
    #[test]
    fn pure_ports_that_disagree_with_their_contract_fail_composition() {
        let manifest = ServerProviderManifest::seal_definitions(&[ProviderBuilderDefinition {
            contract: fixture_contract,
            control: Some(fixture_control_factory),
            execution: Some(fixture_execution_factory),
            pure: Some(fixture_pure_program),
            metadata_io_geometry: None,
            write_io_geometry: None,
            read_io_geometry: None,
            staged_create_source_bytes: None,
        }])
        .expect("manifest");
        let error = manifest
            .compose_pure_program_catalog()
            .err()
            .expect("a read contract without a pure read port must fail")
            .to_string();
        assert!(
            error.contains("installed pure facets differ from the manifest"),
            "{error}"
        );
    }
}

// The declaration port belongs to Query Application. The sealed provider
// supplies the property name and parses its catalog default.
struct IcebergSessionProperties(novarocks_spi::connector::ConnectorProviderId);

impl novarocks_query_application::sql::session::registry::CatalogPropertyDeclarationFactory
    for IcebergSessionProperties
{
    fn provider_id(&self) -> &novarocks_spi::connector::ConnectorProviderId {
        &self.0
    }

    fn declarations_from_defaults(
        &self,
        _identity: &novarocks_query_application::sql::session::registry::CatalogPropertyIdentity,
        defaults: &novarocks_spi::connector::ConnectorSessionDefaults,
    ) -> Result<
        Vec<novarocks_query_application::sql::session::registry::PropertyDeclaration>,
        novarocks_query_application::sql::session::registry::SessionPropertyError,
    > {
        use novarocks_connector_iceberg::catalog_config::{
            EXPIRE_SNAPSHOTS_MIN_RETENTION, EXPIRE_SNAPSHOTS_MIN_RETENTION_SESSION_PROPERTY,
            INCREMENTAL_REFRESH_ENABLED, INCREMENTAL_REFRESH_SESSION_PROPERTY,
            MAX_PARTITIONS_PER_WRITER, MAX_PARTITIONS_PER_WRITER_SESSION_PROPERTY,
            PARQUET_MAX_READ_BLOCK_ROW_COUNT, PARQUET_MAX_READ_BLOCK_SIZE,
            PARQUET_READ_BLOCK_ROW_COUNT_SESSION_PROPERTY,
            PARQUET_READ_BLOCK_SIZE_SESSION_PROPERTY, PARQUET_USE_COLUMN_INDEX,
            PARQUET_USE_COLUMN_INDEX_SESSION_PROPERTY, REMOVE_ORPHAN_FILES_MIN_RETENTION,
            REMOVE_ORPHAN_FILES_MIN_RETENTION_SESSION_PROPERTY, parse_parquet_read_block_size,
            validate_parquet_read_block_rows,
        };
        use novarocks_query_application::sql::session::registry::{
            PropertyDeclaration, SessionPropertyDefaultSource as Source,
            SessionPropertyDefaultVisibility as Visibility, SessionPropertyError,
            SessionPropertyType as T, SessionPropertyValue as V,
        };
        use novarocks_spi::connector::{
            ConnectorMaintenanceDuration, ConnectorSessionDefault as D,
            ConnectorSessionDefaultValue as Value,
        };

        let invalid = || SessionPropertyError::InvalidDeclaration {
            detail: "Admitted Iceberg catalog has missing or mistyped session defaults",
        };
        let read_value = |property| match defaults.get(property) {
            Some(D::Public(value)) => Ok((*value, Visibility::Public)),
            Some(D::Private(value)) => Ok((*value, Visibility::Private)),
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
        let (Value::Boolean(refresh), refresh_visibility) =
            read_value(INCREMENTAL_REFRESH_SESSION_PROPERTY)?
        else {
            return Err(invalid());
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
            PropertyDeclaration::catalog(
                INCREMENTAL_REFRESH_SESSION_PROPERTY,
                T::Boolean,
                public_value(V::Boolean(refresh), refresh_visibility),
                "Enable incremental refresh for materialized views when possible",
                false,
                |_| Ok(()),
            )?
            .with_default_source(Source::Deployment(INCREMENTAL_REFRESH_ENABLED))
            .with_default_visibility(refresh_visibility),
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
    use novarocks_query_application::sql::session::registry::{
        CatalogPropertyIdentity, SessionPropertyRegistry, SessionPropertyValue,
    };
    use novarocks_spi::connector::{
        ConnectorControlRuntimeId, ConnectorInstanceId, ConnectorMaintenanceDuration,
        ConnectorProviderBindingKey, ConnectorProviderId, ConnectorSessionDefault as D,
        ConnectorSessionDefaultValue as V, ConnectorSessionDefaults, ProviderBindingEpoch,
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
        let provider = ConnectorProviderId::parse("iceberg").unwrap();
        let registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
            IcebergSessionProperties(provider.clone()),
        )])
        .unwrap();
        let metadata = registry
            .bind_catalog_with_defaults(
                "lake",
                CatalogPropertyIdentity {
                    attachment_id: Default::default(),
                    control_runtime_id: ConnectorControlRuntimeId::new(),
                    instance_id: ConnectorInstanceId::parse("lake").unwrap(),
                    binding_key: ConnectorProviderBindingKey {
                        instance_id: ConnectorInstanceId::parse("lake").unwrap(),
                        incarnation: ProviderBindingEpoch::from_bytes([1; 16]),
                    },
                    provider_id: provider,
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
        use novarocks_query_application::sql::session::registry::SessionPropertyInputs;

        let provider = ConnectorProviderId::parse("iceberg").unwrap();
        let registry = SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
            IcebergSessionProperties(provider.clone()),
        )])
        .unwrap();
        let instance_id = ConnectorInstanceId::parse("lake").unwrap();
        let binding_key = ConnectorProviderBindingKey {
            instance_id: instance_id.clone(),
            incarnation: ProviderBindingEpoch::from_bytes([1; 16]),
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
                        attachment_id: Default::default(),
                        control_runtime_id: ConnectorControlRuntimeId::new(),
                        instance_id,
                        binding_key,
                        provider_id: provider,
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
