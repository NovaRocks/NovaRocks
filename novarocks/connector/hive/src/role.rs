// SPDX-License-Identifier: Apache-2.0

//! Exact local installation. Only a coordinator owns HMS clients and policies.
// Design: ADR-0484 (docs/adr/ADR-0484-bind-hive-discovery-to-the-installed-catalog.md)
use crate::cache::Metastore;
use crate::{
    CONNECTOR_NAME,
    properties::Config,
    read::{Listing, Planning, Runtime, codec::Codec, pages},
};
use futures::future::BoxFuture;
use novarocks_access_control::ConnectorAccessControl;
use novarocks_connector_api::connector::read_stack::adapter::{
    PageSourceProviderFactoryAdapter, ReadRuntimeAdapter,
};
use novarocks_connector_api::connector::*;
use novarocks_connector_types::ConnectorReadBinding;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogProperties,
    ConnectorControlRuntimeId, ConnectorError, ConnectorErrorKind, ConnectorName,
    ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use novarocks_fs::FileRangeService;
use novarocks_storage_deployment::RoleStorage;
use std::{collections::BTreeMap, sync::Arc};
fn unsupported() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "Hive requires typed connector reads",
    )
}
impl ConnectorScanPlanning for Catalog {
    fn catalog_name(&self) -> &CatalogName {
        &self.key.catalog_name
    }
    fn begin_scan(
        &self,
        _table: &ConnectorTableHandle,
        _request: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        Err(unsupported())
    }
    fn plan_splits(
        &self,
        _scan: &ConnectorScanHandle,
        _request: ConnectorSplitPlanningRequest,
    ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
        Err(unsupported())
    }
}

impl ConnectorExecutionDistribution for Catalog {
    fn declaration(
        &self,
        context: &ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        context.original_operation_control().check_active()?;
        LocalConnectorBinding::try_new(
            connector_name(),
            self.key.catalog_name(),
            self.key.incarnation(),
            "default",
        )
    }
}

pub(crate) struct Catalog {
    pub(crate) statistics: crate::properties::StatisticsSettings,
    pub(crate) parquet: crate::properties::parquet::Settings,
    pub(crate) recursive: bool,
    pub(crate) partitions: crate::properties::PartitionSettings,
    pub(crate) iceberg_catalog: Option<String>,
    pub(crate) key: LocalConnectorBindingKey,
    pub(crate) runtime: ConnectorControlRuntimeId,
    pub(crate) client: Arc<Metastore>,
    pub(crate) file_cache: Arc<crate::read::DirectoryCache>,
    pub(crate) row_projection: bool,
    pub(crate) by_name: bool,
    pub(crate) precision: &'static str,
}

#[derive(Clone, Default)]
pub struct Factory {
    pub storage: BTreeMap<CatalogHandle, Arc<RoleStorage>>,
    pub listing_runtime: Option<tokio::runtime::Handle>,
    pub reader_options: novarocks_fs::FileReaderOptions,
    pub range_service: Option<Arc<FileRangeService>>,
    pub catalogs: BTreeMap<CatalogHandle, Arc<Config>>,
    pub policies: BTreeMap<CatalogHandle, Arc<dyn ConnectorAccessControl>>,
}

impl Factory {
    fn config(&self, p: &CatalogProperties) -> Result<Arc<Config>, ConnectorMaterializationError> {
        self.catalogs
            .get(p.handle())
            .filter(|_| {
                p.connector_name().as_str() == CONNECTOR_NAME
                    && p.execution_properties().is_empty()
                    && p.credential_bindings().is_empty()
            })
            .cloned()
            .ok_or_else(|| invalid_definition("Hive requires an exact role-local static catalog"))
    }
}
impl ConnectorExecutionRoleBindingFactory for Factory {
    fn connector_name(&self) -> ConnectorName {
        connector_name()
    }
    fn bind(
        &self,
        p: &NormalizedCatalogProperties,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
        let config = self.config(p.as_catalog_properties())?;
        let handle = p.as_catalog_properties().handle();
        let read = if let Some(storage) = self.storage.get(handle) {
            let adapter = ReadRuntimeAdapter::new(Arc::new(Runtime {
                binding: ConnectorReadBinding::new(handle.clone(), connector_name()),
                catalog: None,
                listing: None,
                request: None,
            }));
            let service = self
                .range_service
                .clone()
                .ok_or_else(|| invalid_definition("Missing Hive scan I/O service"))?;
            Some(ConnectorExecutionReadBinding::new(
                Arc::new(PageSourceProviderFactoryAdapter::new(
                    adapter.clone(),
                    Arc::new(pages::Factory {
                        zone: config.zone,
                        options: {
                            let mut options = config.parquet;
                            options.io.coalesce_reads = self.reader_options.coalesce_reads;
                            options
                        },
                        storage: storage.clone(),
                        service,
                    }),
                )),
                Arc::new(Codec(adapter)),
            ))
        } else {
            None
        };
        ConnectorExecutionRoleBinding::try_new(p.clone(), read, None).map_err(Into::into)
    }
}
impl ConnectorControlRoleBindingFactory for Factory {
    fn connector_name(&self) -> ConnectorName {
        connector_name()
    }
    fn normalize_and_validate(
        &self,
        p: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
        self.config(&p)?;
        NormalizedCatalogProperties::try_new(p).map_err(invalid_definition)
    }
    fn open_catalog(
        &self,
        _identity: CatalogScopeIdentity,
    ) -> Arc<dyn ConnectorCatalogControlFactory> {
        Arc::new(self.clone())
    }
}
impl ConnectorCatalogControlFactory for Factory {
    fn materialize(
        &self,
        properties: NormalizedCatalogProperties,
        context: MaterializationContext,
    ) -> BoxFuture<'static, Result<ConnectorControlRoleBinding, ConnectorMaterializationError>>
    {
        let this = self.clone();
        Box::pin(async move {
            context.check_active()?;
            let properties_ref = properties.as_catalog_properties();
            let config = this.config(properties_ref)?;
            let incarnation =
                LocalConnectorBindingEpoch::from_bytes(uuid::Uuid::now_v7().into_bytes());
            let runtime = ConnectorControlRuntimeId::from_bytes(uuid::Uuid::now_v7().into_bytes());
            let descriptor = descriptor(properties_ref.handle());
            let policy = this
                .policies
                .get(properties_ref.handle())
                .cloned()
                .ok_or_else(|| invalid_definition("Missing Hive catalog policy"))?;
            let catalog = Arc::new(Catalog {
                statistics: config.statistics,
                parquet: config.parquet,
                file_cache: Arc::new(crate::read::DirectoryCache::new(
                    runtime,
                    config.file_cache.clone(),
                )),
                recursive: config.files.recursive,
                partitions: config.partitions,
                key: LocalConnectorBindingKey {
                    catalog_name: descriptor.catalog_name.clone(),
                    incarnation,
                },
                runtime,
                row_projection: config.row_projection,
                by_name: config.by_name,
                precision: config.precision,
                iceberg_catalog: config.iceberg_catalog.clone(),
                client: Arc::new(Metastore::new(
                    runtime,
                    config.cache,
                    config
                        .client
                        .clone()
                        .ok_or_else(|| invalid_definition("Missing Hive metastore client"))?,
                )),
            });
            let read = if let Some(storage) = this.storage.get(properties_ref.handle()) {
                let listing = Arc::new(Listing {
                    loaders: config.loaders,
                    slots: tokio::sync::Semaphore::new(config.loaders.catalog_concurrency),
                    settings: config.files,
                    client: catalog.client.clone(),
                    file_cache: catalog.file_cache.clone(),
                    storage: storage.clone(),
                    runtime: this
                        .listing_runtime
                        .clone()
                        .ok_or_else(|| invalid_definition("Missing Hive listing runtime"))?,
                });
                let adapter = Arc::new(ReadRuntimeAdapter::new(Arc::new(Runtime {
                    binding: ConnectorReadBinding::new(
                        properties_ref.handle().clone(),
                        connector_name(),
                    ),
                    catalog: Some(catalog.clone()),
                    listing: None,
                    request: None,
                })));
                Some(ConnectorControlReadBinding::new(
                    adapter.clone(),
                    adapter.clone(),
                    Some(Arc::new(Planning(
                        adapter.clone(),
                        listing,
                        catalog.clone(),
                    ))),
                    Arc::new(Codec((*adapter).clone())),
                ))
            } else {
                None
            };
            let control = ConnectorControlBinding::try_new(
                descriptor,
                incarnation,
                runtime,
                catalog.clone(),
                catalog.clone(),
                catalog,
                None,
            )?
            .with_session_defaults(config.session_defaults())
            .with_catalog_properties(properties_ref.clone())?;
            ConnectorControlRoleBinding::try_new(policy, properties, Arc::new(control), read, None)
                .map_err(Into::into)
        })
    }
}
fn descriptor(handle: &CatalogHandle) -> CatalogConnectorBinding {
    CatalogConnectorBinding {
        connector_name: connector_name(),
        catalog_name: handle.catalog_name().clone(),
    }
}

fn connector_name() -> ConnectorName {
    ConnectorName::parse(CONNECTOR_NAME).expect("static Hive connector identity")
}

fn invalid_definition(detail: impl AsRef<str>) -> ConnectorMaterializationError {
    ConnectorMaterializationError::new(
        ConnectorMaterializationErrorClass::InvalidDefinition,
        ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
        detail,
    )
}
