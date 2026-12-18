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

//! The worker-side connector factory the backend registry installs.
//!
//! A page-source provider owns a footer cache and a delete manager and needs
//! the request's deadline and cancellation, so it is built per fragment
//! instance rather than shared process-wide. This factory is the
//! generation-scoped, stateless thing the backend can hold instead.

use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::adapter::{
    PageSourceProviderFactoryAdapter, ReadRuntimeAdapter, TypedConnectorPageSourceProvider,
    TypedConnectorPageSourceProviderFactory, TypedConnectorReadRuntime,
};
use novarocks_connector_api::connector::read_stack::{
    ConnectorDataCacheOptions, ConnectorPageSourceProviderFactory,
    ConnectorPageSourceProviderOptions,
};
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorReadWireDecoder, ConnectorRequestContext,
};
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogProperties, ConnectorError, ConnectorName,
};

use crate::access_binding::IcebergReadBinding;
use crate::connector_types::IcebergReadCodecs;
use crate::typed_read::page_source_provider::{
    IcebergPageSourceProvider, IcebergPageSourceProviderOptions,
};
use crate::typed_read::{
    HiveTransactionHandle, IcebergColumnHandle, IcebergConnectorReadWireAdapter,
    IcebergExecutionReadRuntime, IcebergReadSplit, IcebergRuntimeRelation,
};

/// Builds Iceberg worker readers for one immutable catalog runtime.
#[derive(Clone)]
pub struct IcebergPageSourceProviderFactory {
    binding: IcebergReadBinding,
    options: IcebergPageSourceProviderOptions,
}

impl IcebergPageSourceProviderFactory {
    /// The composition-root entry point. `binding` is the same process-local
    /// access binding the existing execution installer holds, so both paths
    /// resolve object storage through one owner.
    pub fn new(binding: IcebergReadBinding, options: IcebergPageSourceProviderOptions) -> Self {
        Self { binding, options }
    }

    /// Bind the process-local catalog runtime to the admitted fragment request
    /// before constructing a reader. In particular, a vended catalog can
    /// resolve storage only through this request's lifecycle-installed
    /// resolver; it must never fall back to the generation binding.
    fn binding_for_request(&self, request: &ConnectorRequestContext) -> IcebergReadBinding {
        self.binding.for_request(request.clone())
    }

    /// Pair this request-scoped execution factory with one exact connector
    /// runtime. This is connector-internal composition; roles only receive
    /// the erased SPI factory created by the execution bundle.
    pub fn into_read_runtime_factory<P>(
        self,
        adapter: ReadRuntimeAdapter<P>,
    ) -> PageSourceProviderFactoryAdapter<P, Self>
    where
        P: TypedConnectorReadRuntime<
                Table = IcebergRuntimeRelation,
                Execution = crate::typed_read::runtime::IcebergReadExecution,
                Column = IcebergColumnHandle,
                Transaction = HiveTransactionHandle,
                Split = IcebergReadSplit,
            >,
        Self: TypedConnectorPageSourceProviderFactory<P>,
    {
        PageSourceProviderFactoryAdapter::new(adapter, Arc::new(self))
    }

    /// Bind one immutable catalog generation to the directional BE read
    /// services. The returned decoder cannot be used by FE composition.
    pub fn build(
        &self,
        properties: &CatalogProperties,
    ) -> Result<IcebergExecutionReadBinding, ConnectorError> {
        let binding = self.binding.bind_catalog(properties)?;
        let catalog_handle = properties.handle();
        let runtime = IcebergExecutionReadRuntime::new(
            iceberg_descriptor(catalog_handle),
            catalog_handle.clone(),
            HiveTransactionHandle::new(true, catalog_transaction_marker(catalog_handle)),
        );

        let adapter = ReadRuntimeAdapter::new(Arc::new(runtime));
        let decoder: Arc<dyn ConnectorReadWireDecoder> =
            Arc::new(IcebergConnectorReadWireAdapter::new(adapter.clone()));
        let adapter = Arc::new(PageSourceProviderFactoryAdapter::new(
            adapter,
            Arc::new(Self {
                binding,
                options: self.options.clone(),
            }),
        ));
        let page_source_provider_factory: Arc<dyn ConnectorPageSourceProviderFactory> = adapter;
        Ok(IcebergExecutionReadBinding {
            page_source_provider_factory,
            decoder,
            private_read_codecs: crate::connector_types::IcebergReadTypes::wire_codecs(),
        })
    }
}

impl std::fmt::Debug for IcebergPageSourceProviderFactory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IcebergPageSourceProviderFactory")
            .finish_non_exhaustive()
    }
}

impl IcebergPageSourceProviderFactory {
    fn create_page_source_provider_unadmitted<P>(
        &self,
        request: &ConnectorRequestContext,
        reader_policy: ConnectorPageSourceProviderOptions,
        resources: ConnectorExecutionResources,
    ) -> Result<Arc<dyn TypedConnectorPageSourceProvider<P>>, ConnectorError>
    where
        P: TypedConnectorReadRuntime<
                Table = IcebergRuntimeRelation,
                Execution = crate::typed_read::runtime::IcebergReadExecution,
                Column = IcebergColumnHandle,
                Transaction = HiveTransactionHandle,
                Split = IcebergReadSplit,
            >,
    {
        #[cfg(novarocks_dev_controls)]
        if let Some(slot) = self.binding.test_observation() {
            slot.operation_identity("scan", request);
        }
        let binding = self.binding_for_request(request);
        let context = binding.file_read_context(
            novarocks_fs::FileCancellation::from_connector_request(request),
            request.deadline(),
        )?;
        let options = apply_reader_policy(self.options.clone(), reader_policy);
        Ok(Arc::new(
            IcebergPageSourceProvider::with_execution_resources(
                binding,
                context,
                options,
                Some(resources),
            ),
        ))
    }
}

impl<P> TypedConnectorPageSourceProviderFactory<P> for IcebergPageSourceProviderFactory
where
    P: TypedConnectorReadRuntime<
            Table = IcebergRuntimeRelation,
            Execution = crate::typed_read::runtime::IcebergReadExecution,
            Column = IcebergColumnHandle,
            Transaction = HiveTransactionHandle,
            Split = IcebergReadSplit,
        >,
{
    fn create_page_source_provider(
        &self,
        request: &ConnectorRequestContext,
        resources: ConnectorExecutionResources,
        options: ConnectorPageSourceProviderOptions,
    ) -> Result<Arc<dyn TypedConnectorPageSourceProvider<P>>, ConnectorError> {
        resources.checkpoint()?;
        self.create_page_source_provider_unadmitted(request, options, resources)
    }
}

fn apply_reader_policy(
    mut options: IcebergPageSourceProviderOptions,
    reader_policy: ConnectorPageSourceProviderOptions,
) -> IcebergPageSourceProviderOptions {
    options.cache_options = external_cache_options(reader_policy.data_cache);
    options
}

fn external_cache_options(policy: ConnectorDataCacheOptions) -> novarocks_fs::CacheOptions {
    novarocks_fs::CacheOptions {
        enable_scan_datacache: policy.enable_scan_datacache,
        enable_populate_datacache: policy.enable_populate_datacache,
        enable_datacache_async_populate_mode: policy.enable_datacache_async_populate_mode,
        enable_datacache_io_adaptor: policy.enable_datacache_io_adaptor,
        enable_cache_select: policy.enable_cache_select,
        datacache_evict_probability: policy.datacache_evict_probability,
        datacache_priority: policy.datacache_priority,
        datacache_ttl_seconds: policy.datacache_ttl_seconds,
        datacache_sharing_work_period: policy.datacache_sharing_work_period,
    }
}

pub struct IcebergExecutionReadBinding {
    page_source_provider_factory: Arc<dyn ConnectorPageSourceProviderFactory>,
    decoder: Arc<dyn ConnectorReadWireDecoder>,
    private_read_codecs: IcebergReadCodecs,
}

impl IcebergExecutionReadBinding {
    pub fn page_source_provider_factory(&self) -> Arc<dyn ConnectorPageSourceProviderFactory> {
        Arc::clone(&self.page_source_provider_factory)
    }

    pub fn decoder(&self) -> Arc<dyn ConnectorReadWireDecoder> {
        Arc::clone(&self.decoder)
    }

    /// Connector-owned codec facet consumed by the UEA role adapters after the
    /// atomic public-envelope cutover.
    pub const fn private_read_codecs(&self) -> IcebergReadCodecs {
        self.private_read_codecs
    }
}

/// Rebuild the connector descriptor from the catalog runtime identity. The
/// connector is static because this factory is installed only in Iceberg's
/// sealed connector-kind slot; only the catalog name belongs in this diagnostic
/// descriptor. The full 32-byte content version remains in `CatalogHandle`.
pub(crate) fn iceberg_descriptor(catalog_handle: &CatalogHandle) -> CatalogConnectorBinding {
    CatalogConnectorBinding {
        connector_name: ConnectorName::parse(crate::CONNECTOR_NAME)
            .expect("static Iceberg connector name is valid"),
        catalog_name: catalog_handle.catalog_name().clone(),
    }
}

/// Iceberg's pre-existing transaction marker is a fixed 16-byte field, while
/// catalog identity is the complete 32-byte content version. This value is
/// only the marker required by the Iceberg transaction handle; all catalog
/// lookup and relation validation use the untruncated `CatalogHandle` above.
fn catalog_transaction_marker(catalog_handle: &CatalogHandle) -> [u8; 16] {
    let mut marker = [0; 16];
    marker.copy_from_slice(&catalog_handle.version().as_bytes()[..16]);
    marker
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorStorageResolver, ResolvedVendedS3Access, StorageAccessRequest,
    };
    use novarocks_connector_types::{
        CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogHandle,
        CatalogName, CatalogProperties, CatalogProperty, CatalogVersion, ConnectorErrorKind,
        ConnectorName, CredentialConsumerRole,
    };
    use novarocks_fs::{
        FsAccessResolver, FsAccessResources, ObjectStoreProviderPool,
        ObjectStoreProviderPoolOptions, TokioFileIoRuntime, TokioFileIoSpawner,
    };

    struct RejectingStaticResolver;

    impl crate::access_binding::IcebergCredentialResolver for RejectingStaticResolver {
        fn resolve_object_store_static(
            &self,
            _reference: &novarocks_connector_types::StaticCredentialReference,
        ) -> Result<novarocks_fs::ObjectStoreSecretMaterial, ConnectorError> {
            Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "typed factory test static resolver must not be used",
            ))
        }
    }

    struct RecordingVendedResolver {
        calls: AtomicUsize,
    }

    impl ConnectorStorageResolver for RecordingVendedResolver {
        fn resolve_vended_s3(
            &self,
            request: &StorageAccessRequest,
        ) -> Result<ResolvedVendedS3Access, ConnectorError> {
            assert_eq!(request.owner().catalog_name().as_str(), "typed-vended-test");
            assert_eq!(request.location(), "s3://warehouse/table/data.parquet");
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "typed factory test vended resolver was selected",
            ))
        }
    }

    fn vended_factory() -> IcebergPageSourceProviderFactory {
        let runtime = tokio::runtime::Runtime::new().expect("build Tokio runtime");
        let resources = FsAccessResources::new(
            Arc::new(
                ObjectStoreProviderPool::new(ObjectStoreProviderPoolOptions::default())
                    .expect("provider pool"),
            ),
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        // The test does not schedule file I/O; the runtime is needed only to
        // construct a valid binding while validating resolver selection.
        let properties = CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::parse("typed-vended-test").expect("catalog"),
                CatalogVersion::from_bytes([0x27; 32]),
            ),
            ConnectorName::parse("iceberg").expect("static connector name"),
            1,
            vec![
                CatalogProperty::new("aws.s3.endpoint", "http://minio:9000")
                    .expect("endpoint property"),
            ],
            vec![
                CatalogCredentialBinding::try_new(
                    CatalogCredentialPurpose::ObjectStoreData,
                    CredentialConsumerRole::Worker,
                    CatalogCredentialMode::Vended,
                )
                .expect("vended binding"),
            ],
        )
        .expect("catalog properties");
        IcebergPageSourceProviderFactory::new(
            IcebergReadBinding::from_catalog_properties(
                resources,
                Arc::new(RejectingStaticResolver),
                &properties,
            )
            .expect("vended binding"),
            IcebergPageSourceProviderOptions::default(),
        )
    }

    fn request_context(resolver: Arc<RecordingVendedResolver>) -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_connector_api::connector::ConnectorStopOwner::new().view(),
            1024,
            2048,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("request context")
        .with_storage_resolver(resolver)
    }

    fn assert_request_binding_uses_vended_resolver(
        factory: &IcebergPageSourceProviderFactory,
        request: &ConnectorRequestContext,
        resolver: &RecordingVendedResolver,
    ) {
        let error = factory
            .binding_for_request(request)
            .resolve_access("s3://warehouse/table/data.parquet")
            .expect_err("request binding must select the lifecycle vended resolver");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert_eq!(resolver.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn query_cache_policy_preserves_the_catalog_page_index_setting() {
        let mut defaults = IcebergPageSourceProviderOptions::default();
        defaults.reader_options.enable_parquet_reader_page_index = true;
        let options = apply_reader_policy(
            defaults,
            ConnectorPageSourceProviderOptions {
                data_cache: ConnectorDataCacheOptions {
                    enable_scan_datacache: true,
                    enable_populate_datacache: true,
                    datacache_priority: 2,
                    ..Default::default()
                },
            },
        );
        assert!(options.reader_options.enable_parquet_reader_page_index);
        assert!(options.cache_options.enable_scan_datacache);
        assert!(options.cache_options.enable_populate_datacache);
        assert_eq!(options.cache_options.datacache_priority, 2);

        let options = apply_reader_policy(
            options,
            ConnectorPageSourceProviderOptions {
                data_cache: ConnectorDataCacheOptions::default(),
            },
        );
        assert!(options.reader_options.enable_parquet_reader_page_index);
        assert!(!options.cache_options.enable_scan_datacache);
    }

    #[test]
    fn transaction_marker_is_a_fixed_width_derivative_not_catalog_identity() {
        let handle = CatalogHandle::new(
            CatalogName::try_from_canonical("lake.analytics").expect("canonical catalog name"),
            CatalogVersion::from_bytes(std::array::from_fn(|index| index as u8)),
        );

        assert_eq!(
            catalog_transaction_marker(&handle),
            std::array::from_fn(|index| index as u8),
        );
    }

    #[test]
    fn typed_data_connector_binds_the_request_vended_resolver() {
        let factory = vended_factory();
        let resolver = Arc::new(RecordingVendedResolver {
            calls: AtomicUsize::new(0),
        });
        let request = request_context(resolver.clone());

        assert_request_binding_uses_vended_resolver(&factory, &request, &resolver);
    }

    #[test]
    fn typed_system_table_connector_binds_the_request_vended_resolver() {
        let factory = vended_factory();
        let resolver = Arc::new(RecordingVendedResolver {
            calls: AtomicUsize::new(0),
        });
        let request = request_context(resolver.clone());

        assert_request_binding_uses_vended_resolver(&factory, &request, &resolver);
    }
}
