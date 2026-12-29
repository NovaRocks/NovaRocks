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

//! RPC wire fixtures and focused tests for Worker connector scan execution.

/// Wire fixtures shared by this module's tests and the connector scan decoder's.
///
/// They live here because the carrier they build is this module's input; the
/// decoder tests assert what the decoder does with exactly that carrier.
#[cfg(any(test, novarocks_dev_controls))]
pub mod test_support {
    use crate::read_attempt::TaskReadBindingRegistry;
    use novarocks_connector_api::connector::ConnectorExecutionReadBinding;
    use novarocks_connector_types::ConnectorValueType;
    use novarocks_proto::connector_read as dto;
    use novarocks_rpc_codec::connector_common::encode_connector_payload_message;
    use novarocks_rpc_codec::connector_read::{ConnectorReadDecoder, encode_value_type};

    pub(super) struct FixtureControl;

    impl novarocks_scalar_types::PureCompileControl for FixtureControl {
        fn checkpoint(
            &self,
            _: novarocks_scalar_types::CompilePhase,
            _: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }
    }

    pub fn operation_identity() -> novarocks_connector_types::OperationIdentity {
        novarocks_connector_types::OperationIdentity::Statement(
            novarocks_connector_types::ConnectorIdentity::new(
                "alice",
                vec!["sales".into(), "staff".into()],
            )
            .unwrap(),
        )
    }

    pub fn encoded_payload(
        category: novarocks_connector_types::ConnectorCodecCategory,
        value: impl Into<bytes::Bytes>,
    ) -> novarocks_proto::connector_common::ConnectorEncodedPayload {
        encode_connector_payload_message(&novarocks_connector_types::ConnectorEncodedPayload::new(
            novarocks_connector_types::ConnectorEnvelopeHeader::new(
                novarocks_connector_types::ConnectorName::parse("fixture").expect("connector name"),
                novarocks_connector_types::CatalogHandle::new(
                    novarocks_connector_types::CatalogName::try_from_canonical("test.typed")
                        .expect("catalog name"),
                    novarocks_connector_types::CatalogVersion::from_bytes([1; 32]),
                ),
                category,
            ),
            value.into(),
        ))
    }

    pub fn unconstrained() -> dto::TupleDomain {
        dto::TupleDomain {
            none: false,
            column_domains: Vec::new(),
        }
    }

    pub fn column_handle(field_id: i32) -> dto::ColumnHandle {
        dto::ColumnHandle {
            connector_payload: Some(encoded_payload(
                novarocks_connector_types::ConnectorCodecCategory::ReadColumn,
                bytes::Bytes::from(format!("column-{field_id}")),
            )),
        }
    }

    pub fn catalog_table_handle() -> dto::CatalogTableHandle {
        dto::CatalogTableHandle {
            catalog_handle: Some(novarocks_proto::catalog::CatalogHandle {
                catalog_name: "test.typed".to_owned(),
                version: vec![1; 32],
            }),
            transaction: Some(dto::ConnectorTransactionHandle {
                connector_payload: Some(encoded_payload(
                    novarocks_connector_types::ConnectorCodecCategory::ReadView,
                    bytes::Bytes::from_static(b"transaction"),
                )),
            }),
            relation: Some(dto::catalog_table_handle::Relation::Table(
                dto::ConnectorTableHandle {
                    connector_payload: Some(encoded_payload(
                        novarocks_connector_types::ConnectorCodecCategory::ReadTable,
                        bytes::Bytes::from_static(b"table"),
                    )),
                },
            )),
        }
    }

    #[derive(Clone, Debug)]
    struct FixtureTable;
    #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct FixtureColumn(i32);
    #[derive(Clone, Debug)]
    struct FixtureSplit;

    impl novarocks_connector_api::connector::read_stack::ColumnHandle for FixtureColumn {}
    impl novarocks_connector_api::connector::read_stack::ConnectorSplit for FixtureSplit {
        fn retained_size_in_bytes(&self) -> u64 {
            64
        }
    }

    struct FixtureRuntime {
        binding: novarocks_connector_types::ConnectorReadBinding,
    }

    impl FixtureRuntime {
        fn new() -> Self {
            let descriptor = novarocks_connector_types::CatalogConnectorBinding {
                connector_name: novarocks_connector_types::ConnectorName::parse("fixture")
                    .expect("connector name"),
                catalog_name: novarocks_connector_types::CatalogName::try_from_canonical(
                    "test.typed",
                )
                .expect("catalog name"),
            };
            Self {
                binding: novarocks_connector_types::ConnectorReadBinding::new(
                    novarocks_connector_types::CatalogHandle::new(
                        descriptor.catalog_name,
                        novarocks_connector_types::CatalogVersion::from_bytes([1; 32]),
                    ),
                    descriptor.connector_name,
                ),
            }
        }
    }

    impl novarocks_connector_api::connector::read_stack::adapter::TypedConnectorReadRuntime
        for FixtureRuntime
    {
        type Table = FixtureTable;
        type Execution = ();
        type Column = FixtureColumn;
        type Transaction = ();
        type Split = FixtureSplit;

        fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
            &self.binding
        }
        fn transaction(&self) -> Self::Transaction {}
    }

    struct FixtureCodec {
        adapter: novarocks_connector_api::connector::read_stack::adapter::ReadRuntimeAdapter<
            FixtureRuntime,
        >,
    }

    fn fixture_codec() -> FixtureCodec {
        FixtureCodec {
            adapter:
                novarocks_connector_api::connector::read_stack::adapter::ReadRuntimeAdapter::new(
                    std::sync::Arc::new(FixtureRuntime::new()),
                ),
        }
    }

    pub fn installed_read_execution() -> ConnectorExecutionReadBinding {
        installed_read_execution_with_factory_version([1; 32])
    }

    pub fn installed_read_execution_with_factory_version(
        version: [u8; 32],
    ) -> ConnectorExecutionReadBinding {
        installed_read_execution_with_connector(version, None, None)
    }

    fn installed_read_execution_with_connector(
        version: [u8; 32],
        probe: Option<std::sync::Arc<PendingReadProbe>>,
        provider: Option<
            std::sync::Arc<
                dyn novarocks_connector_api::connector::read_stack::ConnectorPageSourceProvider,
            >,
        >,
    ) -> ConnectorExecutionReadBinding {
        let codec = fixture_codec();
        let binding = codec.adapter.binding();
        ConnectorExecutionReadBinding::new(
            std::sync::Arc::new(FixtureFactory {
                probe,
                provider,
                binding: novarocks_connector_types::ConnectorReadBinding::new(
                    novarocks_connector_types::CatalogHandle::new(
                        binding.catalog_handle().catalog_name().clone(),
                        novarocks_connector_types::CatalogVersion::from_bytes(version),
                    ),
                    binding.connector_name().clone(),
                ),
            }),
            std::sync::Arc::new(codec),
        )
    }

    impl novarocks_connector_api::connector::ConnectorReadWireDecoder for FixtureCodec {
        fn owner(&self) -> &str {
            "fixture"
        }
        fn decode_relation_payload(
            &self,
            relation: &novarocks_connector_types::ConnectorReadRelationPayload,
            _: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
            novarocks_connector_types::ConnectorCodecError,
        > {
            let table = self.adapter.wrap_table(FixtureTable);
            Ok(
                novarocks_connector_api::connector::read_stack::ConnectorReadRelation::new(
                    relation.kind(),
                    table,
                    self.adapter.wrap_transaction(()),
                ),
            )
        }
        fn decode_column_payload(
            &self,
            _: &novarocks_connector_types::ConnectorEncodedPayload,
            _: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
            novarocks_connector_types::ConnectorCodecError,
        > {
            Ok(self.adapter.wrap_column(FixtureColumn(1)))
        }
        fn decode_transaction_payload(
            &self,
            _: &novarocks_connector_types::ConnectorEncodedPayload,
            _: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_connector_api::connector::read_stack::ConnectorReadTransactionHandle,
            novarocks_connector_types::ConnectorCodecError,
        > {
            Ok(self.adapter.wrap_transaction(()))
        }
        fn decode_split_payload(
            &self,
            _: &novarocks_connector_types::ConnectorReadSplitPayload,
            _: &novarocks_connector_api::connector::read_stack::ConnectorReadSplitFacts,
            _: &dyn novarocks_scalar_types::PureCompileControl,
        ) -> Result<
            novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
            novarocks_connector_types::ConnectorCodecError,
        > {
            Ok(self.adapter.wrap_split(FixtureSplit))
        }
    }

    struct InertPageProvider;
    impl novarocks_connector_api::connector::read_stack::ConnectorPageSourceProvider
        for InertPageProvider
    {
        fn create_page_stream(
            &self,
            _: &novarocks_connector_api::connector::read_stack::ConnectorSession,
            _: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
            _: &novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
            _: u64,
            _: &[novarocks_connector_api::connector::read_stack::Assignment<
                novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
            >],
            _: &std::sync::Arc<
                novarocks_connector_api::connector::read_stack::ConnectorReadDynamicFilter,
            >,
            _: &novarocks_connector_api::connector::read_stack::ConnectorTurn,
        ) -> Result<
            novarocks_connector_api::connector::read_stack::OwnedConnectorPageStream,
            novarocks_connector_types::ConnectorError,
        > {
            Err(novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Internal,
                "fixture page provider is never read",
            ))
        }
    }
    struct FixtureFactory {
        probe: Option<std::sync::Arc<PendingReadProbe>>,
        binding: novarocks_connector_types::ConnectorReadBinding,
        provider: Option<
            std::sync::Arc<
                dyn novarocks_connector_api::connector::read_stack::ConnectorPageSourceProvider,
            >,
        >,
    }
    impl novarocks_connector_api::connector::read_stack::ConnectorPageSourceProviderFactory
        for FixtureFactory
    {
        fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
            &self.binding
        }

        fn create_page_source_provider(
            &self,
            request: &novarocks_connector_api::connector::ConnectorRequestContext,
            _: novarocks_connector_api::connector::ConnectorExecutionResources,
            _: novarocks_connector_api::connector::read_stack::ConnectorPageSourceProviderOptions,
        ) -> Result<
            std::sync::Arc<
                dyn novarocks_connector_api::connector::read_stack::ConnectorPageSourceProvider,
            >,
            novarocks_connector_types::ConnectorError,
        > {
            if let Some(probe) = &self.probe {
                *probe.identity.lock().unwrap() = Some(request.identity().clone());
            }
            Ok(self
                .provider
                .clone()
                .unwrap_or_else(|| std::sync::Arc::new(InertPageProvider)))
        }
    }

    /// A real opened stream which parks until its owning Task closes it.
    #[derive(Default)]
    pub struct PendingReadProbe {
        pub identity: std::sync::Mutex<Option<novarocks_connector_types::OperationIdentity>>,
        pub user: std::sync::Mutex<Option<String>>,
        pub opens: std::sync::atomic::AtomicUsize,
        pub closes: std::sync::atomic::AtomicUsize,
    }
    struct PendingFixtureProvider(std::sync::Arc<PendingReadProbe>);
    struct PendingFixtureStream(std::sync::Arc<PendingReadProbe>, Option<std::task::Waker>);
    impl tokio_stream::Stream for PendingFixtureStream {
        type Item = Result<
            novarocks_connector_api::connector::read_stack::SourcePage,
            novarocks_connector_types::ConnectorError,
        >;
        fn poll_next(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            self.get_mut().1 = Some(cx.waker().clone());
            std::task::Poll::Pending
        }
    }
    impl novarocks_connector_api::connector::read_stack::ConnectorPageStream for PendingFixtureStream {
        fn metrics(&self) -> novarocks_connector_api::connector::read_stack::PageSourceMetrics {
            Default::default()
        }
        fn memory_usage_bytes(&self) -> u64 {
            0
        }
        fn close(
            self: std::pin::Pin<Box<Self>>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<(), novarocks_connector_types::ConnectorError>,
                    > + Send
                    + 'static,
            >,
        > {
            self.0
                .closes
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            Box::pin(async { Ok(()) })
        }
    }
    impl novarocks_connector_api::connector::read_stack::ConnectorPageSourceProvider
        for PendingFixtureProvider
    {
        fn create_page_stream(
            &self,
            session: &novarocks_connector_api::connector::read_stack::ConnectorSession,
            _: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
            _: &novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
            _: u64,
            _: &[novarocks_connector_api::connector::read_stack::Assignment<
                novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
            >],
            _: &std::sync::Arc<
                novarocks_connector_api::connector::read_stack::ConnectorReadDynamicFilter,
            >,
            _: &novarocks_connector_api::connector::read_stack::ConnectorTurn,
        ) -> Result<
            novarocks_connector_api::connector::read_stack::OwnedConnectorPageStream,
            novarocks_connector_types::ConnectorError,
        > {
            *self.0.user.lock().unwrap() = Some(session.user().to_owned());
            self.0
                .opens
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            Ok(Box::pin(PendingFixtureStream(self.0.clone(), None)))
        }
    }
    pub fn installed_pending_read_execution(
        probe: std::sync::Arc<PendingReadProbe>,
    ) -> ConnectorExecutionReadBinding {
        installed_read_execution_with_connector(
            [1; 32],
            Some(probe.clone()),
            Some(std::sync::Arc::new(PendingFixtureProvider(probe))),
        )
    }

    pub fn decoded_scan() -> novarocks_rpc_codec::connector_read::DecodedConnectorReadScan {
        let raw = novarocks_rpc_codec::connector_read::ConnectorTableScanSource::parse(
            scan_source_proto(),
            novarocks_rpc_codec::FieldPath::root("scan"),
        )
        .expect("scan");
        novarocks_rpc_codec::connector_read::DecodedConnectorReadScan::decode(
            &fixture_codec(),
            &raw,
            &FixtureControl,
        )
        .expect("decoded scan")
    }

    pub fn decoded_scheduled_split(
        plan_node_id: i32,
        sequence_id: u64,
    ) -> novarocks_rpc_codec::connector_read::DecodedScheduledReadSplit {
        let raw = novarocks_rpc_codec::connector_read::ScheduledSplit::parse(
            split_proto(plan_node_id, sequence_id),
            novarocks_rpc_codec::FieldPath::root("split"),
        )
        .expect("split");
        fixture_codec()
            .decode_scheduled_split(&raw, &FixtureControl)
            .expect("decoded split")
    }

    /// The runtime bundle a connector scan decode needs, wired to the same binding
    /// generation `catalog_table_handle` names.
    pub fn connector_scan_runtime() -> crate::ConnectorScanRuntime {
        struct NoVendedStorageResolver;

        impl novarocks_connector_api::connector::ConnectorStorageResolver for NoVendedStorageResolver {
            fn resolve_vended_s3(
                &self,
                _: &novarocks_connector_api::connector::StorageAccessRequest,
            ) -> Result<
                novarocks_connector_api::connector::ResolvedVendedS3Access,
                novarocks_connector_types::ConnectorError,
            > {
                Err(novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                    "test fixture has no vended storage lease",
                ))
            }
        }

        use novarocks_execution_types::{AttemptId, QueryId};
        let catalog_handle = novarocks_connector_types::CatalogHandle::new(
            novarocks_connector_types::CatalogName::try_from_canonical("test.typed")
                .expect("canonical catalog name"),
            novarocks_connector_types::CatalogVersion::from_bytes([1; 32]),
        );
        let execution = installed_read_execution();
        let execution_id = novarocks_rpc_codec::lifecycle::QueryExecutionId::new(
            QueryId::new(1, 2),
            AttemptId::new(1).expect("attempt"),
        )
        .expect("execution id");
        let queues = novarocks_execution::connector::SplitQueueRegistry::new().open_attempt(
            novarocks_execution::connector::SplitQueueKey::new(
                execution_id,
                novarocks_cluster_types::UniqueId::new(9, 1),
            ),
            novarocks_execution::connector::SplitQueueConfig::default(),
            [10],
        );
        let session = novarocks_connector_api::connector::read_stack::ConnectorSession::try_new(
            "q1",
            "novarocks",
            "UTC",
            "en_US",
            std::time::SystemTime::UNIX_EPOCH,
        )
        .expect("session");
        crate::ConnectorScanRuntime::new(
            execution_id,
            std::sync::Arc::new(move |handle| {
                if handle == &catalog_handle {
                    Ok(execution.clone())
                } else {
                    Err(crate::CatalogExecutionAccessError::LeaseUnavailable {
                        catalog: handle.clone(),
                    })
                }
            }),
            std::sync::Arc::new(|handle| {
                Err(crate::CatalogExecutionAccessError::WriteUnavailable {
                    catalog: handle.clone(),
                })
            }),
            queues,
            session,
            std::sync::Arc::new(|| Ok(None)),
            std::sync::Arc::new(TaskReadBindingRegistry::new()),
            std::sync::Arc::new(NoVendedStorageResolver),
            crate::execution_test_support::test_scan_stream_host(),
        )
    }

    pub fn scan_source_proto() -> dto::ConnectorTableScanSource {
        dto::ConnectorTableScanSource {
            table: Some(catalog_table_handle()),
            assignments: vec![dto::ScanAssignment {
                variable: "v0".to_owned(),
                column: Some(column_handle(1)),
                value_type: Some(encode_value_type(ConnectorValueType::BigInt)),
            }],
            enforced_predicate: Some(unconstrained()),
            unenforced_predicate: Some(unconstrained()),
            remaining_expression: None,
            dynamic_filters: Vec::new(),
        }
    }

    pub fn split_proto(plan_node_id: i32, sequence_id: u64) -> dto::ScheduledSplit {
        dto::ScheduledSplit {
            sequence_id,
            plan_node_id,
            split: Some(dto::ConnectorSplit {
                split_weight_raw: 100,
                remotely_accessible: true,
                addresses: Vec::new(),
                affinity_key: None,
                retained_size_in_bytes: 64,
                category: Some(dto::connector_split::Category::Data(dto::DataSplit {
                    connector_payload: Some(encoded_payload(
                        novarocks_connector_types::ConnectorCodecCategory::ReadSplit,
                        bytes::Bytes::from(format!("split-{sequence_id}")),
                    )),
                })),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant, SystemTime};

    use crate::connector_page_source::flush_page_source_file_metrics;
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_connector_api::connector::read_stack::{
        CompleteAllDynamicFilter, ConnectorSession, PageSourceFileMetrics,
    };
    use novarocks_execution::connector::SplitQueues;
    use novarocks_execution::exec::node::scan::{ScanOp, ScanSource};
    use novarocks_execution::runtime::profile::RuntimeProfile;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::ConnectorReadDescriptor;
    use crate::RuntimeFilterSessionResolver;
    use crate::connector_scan_filter::ConnectorScanLiveDynamicFilterFactory;
    use crate::connector_scan_source::{ConnectorScanSource, TaskScanCapacity};
    use crate::read_attempt::ReceivedReadSplit;
    use arrow::array::{ArrayRef, Int64Array};
    use novarocks_cluster_types::UniqueId;
    use novarocks_connector_api::connector::read_stack::{
        ConnectorPageSourceProvider, ConnectorPageStream, ConnectorPreparationControl,
        ConnectorPreparationProgress, ConnectorPreparationStart, ConnectorPreparedPageSource,
        ConnectorReadDynamicFilter, ConnectorTurn, OwnedConnectorPageStream, PageSourceMetrics,
        SourcePage,
    };
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use novarocks_execution::connector::{SplitQueueConfig, SplitQueueKey, SplitQueueRegistry};
    use novarocks_execution::exec::pipeline::driver_step::ConnectorTurnControl;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_local_program::SlotId;
    use novarocks_proto::connector_read as dto;
    use novarocks_resource_api::stop::{StopSource, StopToken};
    use novarocks_rpc_codec::FieldPath;
    use novarocks_rpc_codec::connector_read::ConnectorReadDecoder;
    use novarocks_rpc_codec::connector_read::ConnectorTableScanSource;

    use super::*;

    fn scan_source() -> ConnectorTableScanSource {
        ConnectorTableScanSource::parse(
            test_support::scan_source_proto(),
            FieldPath::root("connector_read"),
        )
        .expect("valid connector scan source")
    }

    const NODE: i32 = 7;

    #[test]
    fn connector_page_source_file_metrics_are_projected_as_deltas() {
        let profile = RuntimeProfile::new("connector-file-read");
        let mut last = PageSourceFileMetrics::default();
        let first = PageSourceFileMetrics {
            bytes_read: 25,
            page_index_attempts: 2,
            page_index_rows_considered: 16,
            page_index_rows_pruned: 12,
            ..Default::default()
        };
        flush_page_source_file_metrics(Some(&profile), &mut last, first);
        // Re-observing one cumulative snapshot must not count it twice.
        flush_page_source_file_metrics(Some(&profile), &mut last, first);
        flush_page_source_file_metrics(
            Some(&profile),
            &mut last,
            PageSourceFileMetrics {
                bytes_read: 40,
                page_index_attempts: 3,
                page_index_rows_considered: 24,
                page_index_rows_pruned: 18,
                ..Default::default()
            },
        );

        assert_eq!(profile.counter_value("ConnectorFileBytesRead"), Some(40));
        assert_eq!(
            profile.counter_value("ConnectorFilePageIndexAttempts"),
            Some(3)
        );
        assert_eq!(
            profile.counter_value("ConnectorFilePageIndexRowsConsidered"),
            Some(24)
        );
        assert_eq!(
            profile.counter_value("ConnectorFilePageIndexRowsPruned"),
            Some(18)
        );
    }

    #[derive(Clone, Copy)]
    enum PreparationMode {
        Supported,
        WithRowGroups,
        Unsupported,
        FailOn(u64),
        /// Every read-ahead runs, then exits with this error of its split.
        FailExit(fn(u64) -> ConnectorError),
    }

    #[derive(Clone)]
    struct PreparationProbeProvider {
        mode: PreparationMode,
        events: Arc<Mutex<Vec<String>>>,
        closes: Arc<AtomicUsize>,
    }

    impl PreparationProbeProvider {
        fn new(mode: PreparationMode) -> Arc<Self> {
            Arc::new(Self {
                mode,
                events: Arc::new(Mutex::new(Vec::new())),
                closes: Arc::new(AtomicUsize::new(0)),
            })
        }

        fn record(&self, event: impl Into<String>) {
            self.events
                .lock()
                .expect("preparation events")
                .push(event.into());
        }

        fn events(&self) -> Vec<String> {
            self.events.lock().expect("preparation events").clone()
        }

        fn page_stream(&self, sequence_id: u64) -> OwnedConnectorPageStream {
            let pages = if sequence_id == 1 {
                vec![Some(int_page(vec![1])), Some(int_page(vec![11]))]
            } else {
                vec![Some(int_page(vec![sequence_id as i64]))]
            };
            Box::pin(ScriptedPageStream {
                pages: pages.into(),
                closes: Arc::clone(&self.closes),
                close_error: None,
                close_gate: None,
                row_group: matches!(self.mode, PreparationMode::WithRowGroups).then(|| {
                    Arc::new(ProbePreparationControl {
                        retained: AtomicUsize::new(0),
                        changed: tokio::sync::Notify::new(),
                        exit: Ok(()),
                    })
                }),
            })
        }
    }

    struct ProbePreparationControl {
        retained: AtomicUsize,
        changed: tokio::sync::Notify,
        exit: Result<(), ConnectorError>,
    }

    impl ConnectorPreparationControl for ProbePreparationControl {
        fn request_pause(&self) {}
        fn request_resume(&self) {}
        fn request_reclaim(&self) {
            self.retained.store(0, Ordering::Release);
            self.changed.notify_waiters();
        }
        fn request_stop(&self) {
            self.retained.store(0, Ordering::Release);
            self.changed.notify_waiters();
        }
        fn retained_input_bytes(&self) -> u64 {
            self.retained.load(Ordering::Acquire) as u64
        }
        fn is_drained(&self) -> bool {
            self.retained.load(Ordering::Acquire) == 0
        }
        fn wait_drained(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<(), ConnectorError>> + Send + '_>> {
            Box::pin(async move {
                loop {
                    let changed = self.changed.notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    if self.is_drained() {
                        return self.exit.clone();
                    }
                    changed.await;
                }
            })
        }
    }

    struct ProbePreparedSource {
        provider: PreparationProbeProvider,
        sequence_id: u64,
        control: Arc<ProbePreparationControl>,
    }

    impl ProbePreparedSource {
        fn page_stream(&self) -> OwnedConnectorPageStream {
            self.provider.page_stream(self.sequence_id)
        }
    }

    impl ConnectorPreparedPageSource for ProbePreparedSource {
        fn advance(
            &mut self,
            remaining_input_bytes: u64,
        ) -> Result<ConnectorPreparationProgress, ConnectorError> {
            self.provider
                .record(format!("advance:{}", self.sequence_id));
            if matches!(self.provider.mode, PreparationMode::WithRowGroups) {
                self.provider
                    .record(format!("remaining:{remaining_input_bytes}"));
            }
            if remaining_input_bytes == 0 {
                return Ok(ConnectorPreparationProgress::Deferred);
            }
            Ok(ConnectorPreparationProgress::Ready)
        }

        fn retained_input_bytes(&self) -> u64 {
            self.control.retained_input_bytes()
        }

        fn control(&self) -> Arc<dyn ConnectorPreparationControl> {
            self.control.clone()
        }

        fn promote(
            self: Box<Self>,
            _dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
            _turn: &ConnectorTurn,
        ) -> Result<OwnedConnectorPageStream, ConnectorError> {
            self.provider
                .record(format!("promote:{}", self.sequence_id));
            self.control.retained.store(0, Ordering::Release);
            self.control.changed.notify_waiters();
            Ok(self.page_stream())
        }
    }

    impl ConnectorPageSourceProvider for PreparationProbeProvider {
        fn create_page_stream(
            &self,
            _session: &ConnectorSession,
            _table: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
            _split: &novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
            scheduled_split_sequence_id: u64,
            _columns: &[novarocks_connector_api::connector::read_stack::Assignment<
                novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
            >],
            _dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
            _turn: &ConnectorTurn,
        ) -> Result<OwnedConnectorPageStream, ConnectorError> {
            self.record(format!("open:{scheduled_split_sequence_id}"));
            Ok(self.page_stream(scheduled_split_sequence_id))
        }

        fn prepare_page_source(
            &self,
            _session: &ConnectorSession,
            _table: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
            _split: &novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
            scheduled_split_sequence_id: u64,
            _columns: &[novarocks_connector_api::connector::read_stack::Assignment<
                novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
            >],
            _dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
        ) -> Result<ConnectorPreparationStart, ConnectorError> {
            self.record(format!("prepare:{scheduled_split_sequence_id}"));
            match self.mode {
                PreparationMode::Unsupported => Ok(ConnectorPreparationStart::Unsupported),
                PreparationMode::FailOn(id) if id == scheduled_split_sequence_id => {
                    Err(ConnectorError::new(
                        ConnectorErrorKind::Unavailable,
                        "scripted future preparation failure",
                    ))
                }
                PreparationMode::Supported
                | PreparationMode::WithRowGroups
                | PreparationMode::FailOn(_)
                | PreparationMode::FailExit(_) => Ok(ConnectorPreparationStart::Prepared(
                    Box::new(ProbePreparedSource {
                        provider: self.clone(),
                        sequence_id: scheduled_split_sequence_id,
                        control: Arc::new(ProbePreparationControl {
                            retained: AtomicUsize::new(1),
                            changed: tokio::sync::Notify::new(),
                            exit: match self.mode {
                                PreparationMode::FailExit(exit) => {
                                    Err(exit(scheduled_split_sequence_id))
                                }
                                _ => Ok(()),
                            },
                        }),
                    }),
                )),
            }
        }
    }

    /// A scan whose attempt installed no runtime filter.
    fn no_runtime_filter() -> RuntimeFilterSessionResolver {
        Arc::new(|| Ok(None))
    }

    fn descriptor() -> ConnectorReadDescriptor {
        let wire_scan = scan_source();
        let decoded_scan = test_support::decoded_scan();
        ConnectorReadDescriptor::new(
            decoded_scan.relation().clone(),
            decoded_scan.assignments().to_vec(),
            crate::runtime_filter_connector_scan::complete_all_scan_dynamic_filter(
                &wire_scan,
                &decoded_scan,
            ),
        )
    }

    fn live_dynamic_filter_factory() -> Arc<dyn ConnectorScanLiveDynamicFilterFactory> {
        crate::runtime_filter_connector_scan::connector_scan_live_dynamic_filter_factory(
            scan_source(),
            test_support::decoded_scan(),
        )
    }

    fn int_page(values: Vec<i64>) -> SourcePage {
        let positions = values.len();
        let column: ArrayRef = Arc::new(Int64Array::from(values));
        SourcePage::try_new(positions, vec![column]).expect("valid page")
    }

    fn scheduled_split(sequence_id: u64) -> ReceivedReadSplit {
        let (evidence, split) =
            test_support::decoded_scheduled_split(NODE, sequence_id).into_parts();
        ReceivedReadSplit::new(evidence.sequence_id(), evidence.plan_node_id(), split)
    }

    fn attempt_queues() -> Arc<SplitQueues<ReceivedReadSplit>> {
        let registry = SplitQueueRegistry::new();
        registry.open_attempt(
            SplitQueueKey::new(
                QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).expect("attempt"))
                    .expect("execution id"),
                UniqueId::new(3, 4),
            ),
            SplitQueueConfig::default(),
            [NODE],
        )
    }

    fn request(cancellation: StopToken) -> ConnectorRequestContext {
        ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(60),
            cancellation,
            crate::connector_scan_test_support::test_support::operation_identity(),
        )
        .expect("request context")
        .with_execution_source(
            novarocks_connector_api::connector::ConnectorScanBinding::for_test(
                novarocks_connector_types::ConnectorRangeScope::for_test(1, 2, 1, 3, 4, NODE)
                    .expect("fixture execution scope"),
            ),
        )
    }

    fn session() -> ConnectorSession {
        ConnectorSession::try_new("q-1", "test", "UTC", "en_US", SystemTime::UNIX_EPOCH)
            .expect("session")
    }

    fn bind(source: &ConnectorScanSource) -> Arc<dyn ScanOp> {
        source.bind().expect("bind connector scan")
    }

    fn chunk_values(chunk: &novarocks_execution::exec::chunk::Chunk) -> Vec<i64> {
        chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("integer fixture column")
            .values()
            .to_vec()
    }

    #[test]
    fn connector_scan_dynamic_filter_covers_only_the_scans_bound_columns() {
        let mut proto = test_support::scan_source_proto();
        proto.dynamic_filters = vec![dto::DynamicFilterBinding {
            filter_id: 3,
            variable: "v0".to_owned(),
        }];
        let scan = ConnectorTableScanSource::parse(proto, FieldPath::root("scan"))
            .expect("valid connector scan source");
        let filter = crate::runtime_filter_connector_scan::complete_all_scan_dynamic_filter(
            &scan,
            &test_support::decoded_scan(),
        );
        assert_eq!(filter.columns_covered().len(), 1);
        // Truthful and unconstrained: never blocked, never awaitable.
        assert!(filter.current_predicate().is_all());
        assert!(filter.is_complete());
        assert!(!filter.is_awaitable());
        assert!(!filter.is_blocked());

        // A scan with no binding covers nothing at all.
        assert!(
            crate::runtime_filter_connector_scan::complete_all_scan_dynamic_filter(
                &scan_source(),
                &test_support::decoded_scan(),
            )
            .columns_covered()
            .is_empty()
        );
    }

    // ---------------------------------------------------- the driver's stream

    type CloseFuture = Pin<Box<dyn Future<Output = Result<(), ConnectorError>> + Send + 'static>>;

    /// A page stream scripted poll by poll. `None` is one poll that wakes its
    /// task and returns `Pending`, which is not end of stream.
    struct ScriptedPageStream {
        pages: std::collections::VecDeque<Option<SourcePage>>,
        closes: Arc<AtomicUsize>,
        close_error: Option<ConnectorError>,
        close_gate: Option<Arc<tokio::sync::Notify>>,
        row_group: Option<Arc<ProbePreparationControl>>,
    }

    impl tokio_stream::Stream for ScriptedPageStream {
        type Item = Result<SourcePage, ConnectorError>;

        fn poll_next(
            self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            let this = self.get_mut();
            match this.pages.pop_front() {
                None => std::task::Poll::Ready(None),
                Some(Some(page)) => std::task::Poll::Ready(Some(Ok(page))),
                Some(None) => {
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            }
        }
    }

    impl ConnectorPageStream for ScriptedPageStream {
        fn metrics(&self) -> PageSourceMetrics {
            PageSourceMetrics::default()
        }

        fn memory_usage_bytes(&self) -> u64 {
            0
        }

        fn successor_preparation_control(&self) -> Option<Arc<dyn ConnectorPreparationControl>> {
            self.row_group
                .clone()
                .map(|control| control as Arc<dyn ConnectorPreparationControl>)
        }

        fn successor_preparation_candidate_count(&self) -> usize {
            usize::from(
                self.row_group
                    .as_ref()
                    .is_some_and(|control| !control.is_drained()),
            )
        }

        fn advance_successor_preparation(
            self: Pin<&mut Self>,
            remaining_input_bytes: u64,
            remaining_candidates: usize,
        ) -> Result<ConnectorPreparationProgress, ConnectorError> {
            let Some(control) = &self.row_group else {
                return Ok(ConnectorPreparationProgress::Deferred);
            };
            if remaining_candidates > 0 && remaining_input_bytes >= 16 {
                control.retained.store(16, Ordering::Release);
            }
            Ok(ConnectorPreparationProgress::Ready)
        }

        fn close(self: Pin<Box<Self>>) -> CloseFuture {
            if let Some(control) = &self.row_group {
                control.request_stop();
            }
            self.closes.fetch_add(1, Ordering::AcqRel);
            let result = self.close_error.clone().map_or(Ok(()), Err);
            let gate = self.close_gate.clone();
            Box::pin(async move {
                if let Some(gate) = gate {
                    gate.notified().await;
                }
                result
            })
        }
    }

    /// Hands out one scripted page stream per split, and records what each
    /// open was given.
    struct ScriptedStreamProvider {
        script: Mutex<std::collections::VecDeque<Vec<Option<SourcePage>>>>,
        opens: AtomicUsize,
        closes: Arc<AtomicUsize>,
        turns: Mutex<Vec<ConnectorTurn>>,
        filter_columns: Mutex<Option<usize>>,
        close_error: Mutex<Option<ConnectorError>>,
        close_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    }

    impl ScriptedStreamProvider {
        fn new(script: Vec<Vec<Option<SourcePage>>>) -> Arc<Self> {
            Arc::new(Self {
                script: Mutex::new(script.into()),
                opens: AtomicUsize::new(0),
                closes: Arc::new(AtomicUsize::new(0)),
                turns: Mutex::new(Vec::new()),
                filter_columns: Mutex::new(None),
                close_error: Mutex::new(None),
                close_gate: Mutex::new(None),
            })
        }
    }

    impl ConnectorPageSourceProvider for ScriptedStreamProvider {
        fn create_page_stream(
            &self,
            _session: &ConnectorSession,
            _table: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
            _split: &novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
            _scheduled_split_sequence_id: u64,
            _columns: &[novarocks_connector_api::connector::read_stack::Assignment<
                novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
            >],
            dynamic_filter: &Arc<ConnectorReadDynamicFilter>,
            turn: &ConnectorTurn,
        ) -> Result<OwnedConnectorPageStream, ConnectorError> {
            self.opens.fetch_add(1, Ordering::AcqRel);
            self.turns.lock().expect("turns").push(turn.clone());
            *self.filter_columns.lock().expect("filter") =
                Some(dynamic_filter.columns_covered().len());
            let pages = self
                .script
                .lock()
                .expect("script")
                .pop_front()
                .unwrap_or_default();
            Ok(Box::pin(ScriptedPageStream {
                pages: pages.into(),
                closes: Arc::clone(&self.closes),
                close_error: self.close_error.lock().unwrap().take(),
                close_gate: self.close_gate.lock().unwrap().take(),
                row_group: None,
            }))
        }
    }

    /// Counts the wakes a stream's driver receives.
    #[derive(Default)]
    struct CountingWake(AtomicUsize);

    impl std::task::Wake for CountingWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn actual_stream_test_factory()
    -> std::sync::Arc<dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory>
    {
        novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(novarocks_execution::exec::pipeline::pipeline::representation_construction_profile().unwrap(),novarocks_execution::runtime::layout_probe::LayoutProbe::new("typed provider stream fixture creator"),std::sync::Arc::new(novarocks_execution::runtime::runtime_state::RuntimeErrorState::default())).unwrap()
    }
    #[derive(Default)]
    struct TestSourceReports {
        runtime: novarocks_execution::runtime::runtime_state::RuntimeErrorState,
        cleanup: Mutex<Vec<novarocks_execution::runtime::task::ExecutionFailure>>,
    }
    impl novarocks_execution::runtime::task::ExecutionFailureReporter for TestSourceReports {
        fn report_failure(&self, cause: novarocks_execution::runtime::task::ExecutionFailure) {
            self.runtime.set_error(cause);
        }
        fn report_cleanup(&self, cause: &novarocks_execution::runtime::task::ExecutionFailure) {
            self.cleanup.lock().unwrap().push(cause.clone());
            self.runtime.report_cleanup(cause);
        }
    }
    /// A claimed stream with the reporter it was given.
    struct ObservedTestOutput {
        stream: novarocks_execution::exec::node::scan::ScanOutputStream,
        failures: Arc<TestSourceReports>,
    }
    fn claim(op: &Arc<dyn ScanOp>, turn: &ConnectorTurn) -> ObservedTestOutput {
        claim_driver(op, 0, turn, None)
    }

    fn claim_driver(
        op: &Arc<dyn ScanOp>,
        slot: usize,
        turn: &ConnectorTurn,
        profile: Option<RuntimeProfile>,
    ) -> ObservedTestOutput {
        let failures = Arc::new(TestSourceReports::default());
        let stream = op
            .stream_source()
            .claim_for_driver(
                slot,
                turn.clone(),
                profile,
                actual_stream_test_factory(),
                failures.clone(),
            )
            .expect("claim the scan's stream");
        ObservedTestOutput { stream, failures }
    }

    fn park(
        output: &mut ObservedTestOutput,
        host: &mut ConnectorTurnControl,
        wake: &Arc<CountingWake>,
    ) {
        host.begin(Instant::now() + Duration::from_secs(3600));
        let waker = std::task::Waker::from(wake.clone());
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(output.stream.as_mut().poll_next(&mut cx).is_pending());
    }

    /// Begins a fresh host turn per poll until the ready fixture returns
    /// an item or ends.
    fn next_item(
        stream: &mut ObservedTestOutput,
        host: &mut ConnectorTurnControl,
    ) -> Option<
        novarocks_execution::runtime::task::ExecutionResult<
            novarocks_execution::exec::chunk::Chunk,
        >,
    > {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..1_000 {
            host.begin(Instant::now() + Duration::from_secs(3600));
            if let std::task::Poll::Ready(item) = stream.stream.as_mut().poll_next(&mut cx) {
                return item;
            }
        }
        panic!("the stream made no progress on ready input");
    }

    fn drain_values(stream: &mut ObservedTestOutput, host: &mut ConnectorTurnControl) -> Vec<i64> {
        let mut values = Vec::new();
        while let Some(chunk) = next_item(stream, host) {
            values.extend(chunk_values(&chunk.expect("chunk")));
        }
        values
    }

    fn stream_source_with(
        provider: Arc<dyn ConnectorPageSourceProvider>,
        queues: Arc<SplitQueues<ReceivedReadSplit>>,
        request: ConnectorRequestContext,
    ) -> ConnectorScanSource {
        ConnectorScanSource::new(
            descriptor(),
            provider,
            session(),
            request,
            queues,
            NODE,
            vec![SlotId::new(1)],
            Arc::new({
                // This source is explicitly Plain INT64; its Arrow field is
                // presentation only and cannot author its value domain.
                let value = novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    true,
                );
                let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
                let slot = novarocks_execution::exec::chunk::ChunkSlotSchema::try_new_typed(
                    SlotId::new(1),
                    Arc::new(arrow::datatypes::Field::new(
                        "value",
                        arrow::datatypes::DataType::Int64,
                        true,
                    )),
                    value.typed_binding().clone(),
                    None,
                    storage.clone(),
                )
                .expect("complete test output slot");
                novarocks_execution::exec::chunk::ChunkSchema::try_new_typed(vec![slot], storage)
                    .expect("complete test output schema")
            }),
            no_runtime_filter(),
            live_dynamic_filter_factory(),
            #[cfg(novarocks_dev_controls)]
            None,
            crate::execution_test_support::test_scan_stream_host(),
        )
    }

    fn close_result(
        stream: ObservedTestOutput,
    ) -> novarocks_execution::runtime::task::ExecutionResult<()> {
        let close = novarocks_execution::exec::node::scan::ScanChunkStream::close(stream.stream);
        crate::execution_test_support::test_scan_stream_runtime().block_on(close)
    }

    fn close_now(stream: ObservedTestOutput) {
        close_result(stream).expect("close the scan's stream and everything it started");
    }

    #[test]
    fn one_work_unit_and_an_empty_sibling_use_the_same_split_read_execution() {
        let execution = test_support::installed_read_execution();
        let read_unit = || {
            let raw = novarocks_rpc_codec::connector_read::ScheduledSplit::parse(
                test_support::split_proto(NODE, 1),
                novarocks_rpc_codec::FieldPath::root("unit"),
            )
            .unwrap();
            let (evidence, split) = execution
                .decoder()
                .decode_scheduled_split(&raw, &test_support::FixtureControl)
                .unwrap()
                .into_parts();
            ReceivedReadSplit::new(evidence.sequence_id(), evidence.plan_node_id(), split)
        };
        let provider = ScriptedStreamProvider::new(vec![vec![Some(int_page(vec![2, 3]))]]);
        let mut combined = Vec::new();
        for with_unit in [true, false] {
            let queues = attempt_queues();
            queues
                .queue(NODE)
                .unwrap()
                .offer_splits(
                    NODE,
                    if with_unit { vec![read_unit()] } else { vec![] },
                    true,
                )
                .unwrap();
            let source =
                stream_source_with(provider.clone(), queues, request(StopSource::new().view()));
            let op = bind(&source);
            let (mut host, turn) = ConnectorTurnControl::new();
            host.begin(Instant::now() + Duration::from_secs(3600));
            let mut stream = claim(&op, &turn);
            let values = drain_values(&mut stream, &mut host);
            if with_unit {
                assert_eq!(values, vec![2, 3]);
            } else {
                assert!(values.is_empty(), "zero units end without opening a stream");
            }
            combined.extend(values);
            close_now(stream);
        }
        assert_eq!(provider.opens.load(Ordering::Acquire), 1);
        assert_eq!(provider.closes.load(Ordering::Acquire), 1);
        let single = ScriptedStreamProvider::new(vec![vec![Some(int_page(vec![2, 3]))]]);
        let queues = attempt_queues();
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![read_unit()], true)
            .unwrap();
        let source = stream_source_with(single.clone(), queues, request(StopSource::new().view()));
        let op = bind(&source);
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        assert_eq!(combined, drain_values(&mut stream, &mut host));
        close_now(stream);
        assert_eq!(single.opens.load(Ordering::Acquire), 1);
        assert_eq!(single.closes.load(Ordering::Acquire), 1);
    }

    #[test]
    fn the_scan_stream_parks_on_an_empty_queue_and_a_split_wakes_it() {
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(vec![vec![Some(int_page(vec![1, 2, 3]))]]);
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);

        let wake = Arc::new(CountingWake::default());
        let waker = std::task::Waker::from(Arc::clone(&wake));
        let mut cx = std::task::Context::from_waker(&waker);
        host.begin(Instant::now() + Duration::from_secs(3600));
        assert!(
            stream.stream.as_mut().poll_next(&mut cx).is_pending(),
            "no split yet is not end of stream"
        );
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1)], true)
            .expect("the split arrives");
        assert!(
            wake.0.load(Ordering::Acquire) >= 1,
            "the arriving split wakes the driver"
        );
        assert_eq!(drain_values(&mut stream, &mut host), vec![1, 2, 3]);
        assert_eq!(provider.opens.load(Ordering::Acquire), 1);
        assert_eq!(provider.closes.load(Ordering::Acquire), 1);
        close_now(stream);
    }

    #[test]
    fn the_scan_stream_reads_every_queued_split_in_order_across_pending_pages() {
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(vec![
            vec![None, Some(int_page(vec![1])), None],
            vec![Some(int_page(vec![2, 3]))],
        ]);
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1), scheduled_split(2)], true)
            .expect("two splits");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        assert_eq!(drain_values(&mut stream, &mut host), vec![1, 2, 3]);
        assert_eq!(provider.opens.load(Ordering::Acquire), 2);
        assert_eq!(
            provider.closes.load(Ordering::Acquire),
            2,
            "each split's stream is closed once, when it ends"
        );
        assert!(queues.queue(NODE).unwrap().is_exhausted());
        // Every provider clone observes the driver's expiry through the
        // same counter, including streams already closed by the Worker.
        host.begin(Instant::now());
        let observation = host.observation();
        let before = observation.yields();
        let turns = provider.turns.lock().expect("turns");
        assert_eq!(turns.len(), 2);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for (index, handed) in turns.iter().enumerate() {
            let mut point = handed.cooperate();
            assert!(Pin::new(&mut point).poll(&mut cx).is_pending());
            assert_eq!(observation.yields(), before + index as u64 + 1);
            assert!(Pin::new(&mut point).poll(&mut cx).is_ready());
        }
        close_now(stream);
    }

    #[test]
    fn a_run_of_splits_that_end_at_once_still_yields_the_driver_s_turn() {
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(Vec::new());
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, (1..=100).map(scheduled_split).collect(), true)
            .expect("a hundred empty splits");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);

        let wake = Arc::new(CountingWake::default());
        let waker = std::task::Waker::from(Arc::clone(&wake));
        let mut cx = std::task::Context::from_waker(&waker);
        host.begin(Instant::now());
        assert!(
            stream.stream.as_mut().poll_next(&mut cx).is_pending(),
            "an expired turn cooperates before opening the next split"
        );
        assert_eq!(host.observation().yields(), 1);
        assert_eq!(wake.0.load(Ordering::Acquire), 1, "the yield wakes itself");
        assert_eq!(provider.opens.load(Ordering::Acquire), 1);
        assert!(drain_values(&mut stream, &mut host).is_empty());
        assert_eq!(provider.opens.load(Ordering::Acquire), 100);
        assert_eq!(provider.closes.load(Ordering::Acquire), 100);
        close_now(stream);
    }

    #[test]
    fn the_scan_stream_promotes_prepared_claims_in_their_queue_order() {
        let queues = attempt_queues();
        let provider = PreparationProbeProvider::new(PreparationMode::Supported);
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, (1..=4).map(scheduled_split).collect(), true)
            .expect("four splits and the terminal marker");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);

        let first = next_item(&mut stream, &mut host)
            .expect("current split")
            .expect("chunk");
        assert_eq!(chunk_values(&first), vec![1]);
        let events = provider.events();
        assert!(events.contains(&"open:1".to_owned()), "{events:?}");
        assert!(events.contains(&"prepare:2".to_owned()), "{events:?}");
        assert!(
            !events.iter().any(|event| event.starts_with("promote:")),
            "prepared claims wait for the current split: {events:?}"
        );

        let mut values = vec![1];
        values.extend(drain_values(&mut stream, &mut host));
        assert_eq!(values, vec![1, 11, 2, 3, 4]);
        let promoted: Vec<_> = provider
            .events()
            .into_iter()
            .filter(|event| event.starts_with("promote:"))
            .collect();
        assert_eq!(promoted, vec!["promote:2", "promote:3", "promote:4"]);
        assert_eq!(provider.closes.load(Ordering::Acquire), 4);
        close_now(stream);
    }

    #[test]
    fn the_scan_stream_reports_a_saved_preparation_failure_only_at_its_turn() {
        let queues = attempt_queues();
        let provider = PreparationProbeProvider::new(PreparationMode::FailOn(3));
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, (1..=3).map(scheduled_split).collect(), true)
            .expect("three splits");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        let mut values = Vec::new();
        for _ in 0..3 {
            values.extend(chunk_values(
                &next_item(&mut stream, &mut host)
                    .expect("an earlier split's chunk")
                    .expect("chunk"),
            ));
        }
        assert_eq!(values, vec![1, 11, 2]);
        let error = next_item(&mut stream, &mut host)
            .expect("the saved failure")
            .expect_err("split 3 fails");
        assert!(error.to_string().contains("sequence 3"), "{error}");
        assert!(
            error
                .to_string()
                .contains("scripted future preparation failure"),
            "{error}"
        );
        assert!(next_item(&mut stream, &mut host).is_none());
        close_now(stream);
    }

    #[test]
    fn the_scan_stream_opens_directly_when_the_connector_prepares_nothing() {
        let queues = attempt_queues();
        let provider = PreparationProbeProvider::new(PreparationMode::Unsupported);
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, (1..=3).map(scheduled_split).collect(), true)
            .expect("three splits");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        assert_eq!(drain_values(&mut stream, &mut host), vec![1, 11, 2, 3]);
        let events = provider.events();
        assert_eq!(
            events
                .iter()
                .filter(|event| event.starts_with("open:"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["open:1", "open:2", "open:3"]
        );
        assert!(!events.iter().any(|event| event.starts_with("promote:")));
        close_now(stream);
    }

    #[test]
    fn terminating_the_scan_closes_its_open_reader_once() {
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(vec![vec![
            Some(int_page(vec![1])),
            Some(int_page(vec![2])),
        ]]);
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1)], false)
            .expect("one split");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        next_item(&mut stream, &mut host)
            .expect("first page")
            .expect("chunk");

        op.terminate().expect("terminate");
        op.terminate().expect("terminate is idempotent");
        assert!(queues.queue(NODE).unwrap().is_closed());
        close_now(stream);
        assert_eq!(provider.closes.load(Ordering::Acquire), 1);
    }

    #[test]
    fn closing_an_unopened_scan_stream_drains_its_queue() {
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(Vec::new());
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        close_now(claim(&op, &turn));
        assert!(queues.queue(NODE).unwrap().is_closed());
        assert_eq!(provider.closes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn a_cancelled_attempt_opens_no_connector() {
        let provider = ScriptedStreamProvider::new(vec![vec![Some(int_page(vec![1]))]]);
        let owner = StopSource::new();
        owner.request_stop();
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            attempt_queues(),
            request(owner.view()),
        );
        let error = source
            .bind()
            .err()
            .expect("a cancelled attempt must not open a provider");
        assert!(
            error.to_string().contains("cancelled"),
            "unexpected error: {error}"
        );
        assert_eq!(provider.opens.load(Ordering::Acquire), 0);
    }

    #[test]
    fn a_terminated_scan_opens_no_further_split() {
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(vec![vec![Some(int_page(vec![1]))]]);
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1)], true)
            .expect("one split");
        op.terminate().expect("terminate");

        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        assert!(
            next_item(&mut stream, &mut host).is_none(),
            "a terminated scan delivers nothing"
        );
        assert_eq!(provider.opens.load(Ordering::Acquire), 0);
        close_now(stream);
    }

    #[test]
    fn the_scan_stream_hands_the_substituted_dynamic_filter_to_the_connector() {
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(vec![Vec::new()]);
        let covered = BTreeSet::from([test_support::decoded_scan().assignments()[0]
            .column()
            .clone()]);
        let source = stream_source_with(
            Arc::clone(&provider) as Arc<dyn ConnectorPageSourceProvider>,
            Arc::clone(&queues),
            request(StopSource::new().view()),
        )
        .with_backend_dynamic_filter(Arc::new(CompleteAllDynamicFilter::new(covered)));
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1)], true)
            .expect("one split");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        assert!(drain_values(&mut stream, &mut host).is_empty());
        assert_eq!(*provider.filter_columns.lock().expect("filter"), Some(1));
        close_now(stream);
    }

    #[test]
    fn normal_split_cleanup_does_not_replace_required_work_or_end_later_split_data() {
        use novarocks_execution::runtime::task::{
            ExecutionFailureCause, connector_failure::ConnectorOperation,
        };
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(vec![
            vec![Some(int_page(vec![1]))],
            vec![Some(int_page(vec![2]))],
        ]);
        let cleanup = ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "the actual first reader close failed",
        );
        *provider.close_error.lock().unwrap() = Some(cleanup.clone());
        let source = stream_source_with(
            provider.clone(),
            queues.clone(),
            request(StopSource::new().view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1), scheduled_split(2)], true)
            .unwrap();
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        let reports = stream.failures.clone();
        assert_eq!(
            drain_values(&mut stream, &mut host),
            vec![1, 2],
            "cleanup does not cancel required sibling reads"
        );
        assert_eq!(provider.closes.load(Ordering::Acquire), 2);
        assert!(
            reports.runtime.error().is_none(),
            "cleanup cannot accept an originating Task failure"
        );
        let recorded = reports.cleanup.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        let ExecutionFailureCause::Connector(actual) = recorded[0].cause() else {
            panic!("the original close author remains typed");
        };
        assert_eq!(actual.operation(), ConnectorOperation::CloseReader);
        assert_eq!(actual.cause(), &cleanup);
        close_now(stream);
        assert_eq!(
            reports.cleanup.lock().unwrap().len(),
            1,
            "terminal cleanup does not repeat the consumed split close"
        );
        assert!(reports.runtime.error().is_none());
    }

    /// A scan that delivered its first page and reads the other splits ahead.
    /// Each read-ahead exits with the error `exit` names for its split.
    fn failing_read_aheads(
        splits: u64,
        exit: fn(u64) -> ConnectorError,
    ) -> (ObservedTestOutput, StopSource) {
        let queues = attempt_queues();
        let attempt = StopSource::new();
        let provider = PreparationProbeProvider::new(PreparationMode::FailExit(exit));
        let source = stream_source_with(
            provider.clone(),
            Arc::clone(&queues),
            request(attempt.view()),
        );
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, (1..=splits).map(scheduled_split).collect(), true)
            .expect("every split and the terminal marker");
        let (mut host, turn) = ConnectorTurnControl::new();
        host.begin(Instant::now() + Duration::from_secs(3600));
        let mut stream = claim(&op, &turn);
        next_item(&mut stream, &mut host)
            .expect("first page")
            .expect("chunk");
        let events = provider.events();
        assert!(
            events.contains(&format!("prepare:{splits}")),
            "every other split is read ahead: {events:?}"
        );
        (stream, attempt)
    }

    fn assert_close_error(
        result: novarocks_execution::runtime::task::ExecutionResult<()>,
        expected: &ConnectorError,
    ) {
        use novarocks_execution::runtime::task::{
            ExecutionFailureCause, connector_failure::ConnectorOperation,
        };
        let error = result.expect_err("the read-ahead exit failed");
        let ExecutionFailureCause::Connector(cause) = error.cause() else {
            panic!("the read-ahead error remains typed");
        };
        assert_eq!(cause.operation(), ConnectorOperation::CloseReader);
        assert_eq!(cause.cause(), expected);
    }

    #[test]
    fn closing_a_scan_returns_its_read_ahead_error() {
        let failed =
            |_: u64| ConnectorError::new(ConnectorErrorKind::Internal, "read-ahead failed");
        let (stream, _) = failing_read_aheads(2, failed);
        let reports = stream.failures.clone();
        assert_close_error(close_result(stream), &failed(2));
        assert!(
            reports.cleanup.lock().unwrap().is_empty(),
            "the close returns its error and does not also report it"
        );
    }

    #[test]
    fn closing_a_scan_drops_only_the_cancellation_its_stop_caused() {
        let (stream, _) =
            failing_read_aheads(2, |_| ConnectorError::observed_cancellation("stopped"));
        close_now(stream);

        let exit = |split: u64| match split {
            2 => ConnectorError::observed_cancellation("stopped"),
            _ => ConnectorError::new(ConnectorErrorKind::Internal, "read-ahead failed"),
        };
        let (stream, _) = failing_read_aheads(3, exit);
        assert_close_error(close_result(stream), &exit(3));
    }

    #[test]
    fn an_original_cancellation_is_a_close_error_even_after_a_stop() {
        let cancelled = |_: u64| ConnectorError::new(ConnectorErrorKind::Cancelled, "cancelled");
        let (stream, attempt) = failing_read_aheads(2, cancelled);
        attempt.request_stop();
        assert_close_error(close_result(stream), &cancelled(2));
    }

    #[test]
    fn each_installed_driver_claims_one_stream_and_observes_the_empty_seal() {
        let queues = attempt_queues();
        let queue = queues.queue(NODE).unwrap();
        let task = TaskScanCapacity::new(2);
        let source = stream_source_with(
            ScriptedStreamProvider::new(Vec::new()),
            queues,
            request(StopSource::new().view()),
        )
        .with_scan_group(2, task.clone());
        let op = bind(&source);
        assert_eq!(op.scan_width(), 2);
        let (mut host, turn) = ConnectorTurnControl::new();
        let mut streams = [claim(&op, &turn), claim_driver(&op, 1, &turn, None)];
        for slot in [0, 1, 2] {
            assert!(
                op.stream_source()
                    .claim_for_driver(
                        slot,
                        turn.clone(),
                        None,
                        actual_stream_test_factory(),
                        streams[0].failures.clone(),
                    )
                    .is_err()
            );
        }
        let wakes = [
            Arc::new(CountingWake::default()),
            Arc::new(CountingWake::default()),
        ];
        for (stream, wake) in streams.iter_mut().zip(&wakes) {
            park(stream, &mut host, wake);
            assert!(!stream.stream.has_current_split());
        }
        queue.offer_splits(NODE, Vec::new(), true).unwrap();
        assert!(wakes.iter().all(|wake| wake.0.load(Ordering::Acquire) > 0));
        for mut stream in streams {
            assert!(next_item(&mut stream, &mut host).is_none());
            close_now(stream);
        }
        assert!(queue.is_closed());
        assert_eq!(task.peak(), 0);
    }

    #[test]
    fn another_driver_promotes_the_next_split_and_finishes_before_the_slow_tail() {
        let queues = attempt_queues();
        let queue = queues.queue(NODE).unwrap();
        let provider = PreparationProbeProvider::new(PreparationMode::Supported);
        let task = TaskScanCapacity::new(2);
        let bytes = novarocks_connector_api::connector::ConnectorIoBytes::default();
        let source = stream_source_with(
            provider.clone(),
            queues,
            request(StopSource::new().view()).with_physical_read_bytes(bytes.clone()),
        )
        .with_scan_group(2, task.clone());
        let op = bind(&source);
        let (mut host, turn) = ConnectorTurnControl::new();
        let profiles = [RuntimeProfile::new("first"), RuntimeProfile::new("second")];
        let mut a = claim_driver(&op, 0, &turn, Some(profiles[0].clone()));
        let mut b = claim_driver(&op, 1, &turn, Some(profiles[1].clone()));
        queue
            .offer_splits(NODE, vec![scheduled_split(1), scheduled_split(2)], false)
            .unwrap();
        bytes.recorder().record(100);
        assert_eq!(
            chunk_values(&next_item(&mut a, &mut host).unwrap().unwrap()),
            vec![1]
        );
        assert_eq!(provider.events(), ["open:1", "prepare:2"]);
        assert_eq!(queue.stats().dequeued_through, Some(2));
        assert_eq!(task.peak(), 1, "preparation does not open a reader");

        assert_eq!(
            chunk_values(&next_item(&mut b, &mut host).unwrap().unwrap()),
            vec![2]
        );
        assert_eq!(queue.stats().dequeued_through, Some(2));
        assert_eq!(task.peak(), 2);
        let wake = Arc::new(CountingWake::default());
        park(&mut b, &mut host, &wake);
        assert!(!b.stream.has_current_split());
        park(&mut b, &mut host, &wake);
        let before = wake.0.load(Ordering::Acquire);
        queue
            .offer_splits(NODE, vec![scheduled_split(2), scheduled_split(3)], true)
            .unwrap();
        assert!(wake.0.load(Ordering::Acquire) > before);
        bytes.recorder().record(7);
        assert_eq!(drain_values(&mut b, &mut host), vec![3]);
        close_now(b);
        assert!(!queue.is_closed());
        assert_eq!(queue.stats().duplicate_splits_skipped, 1);
        assert_eq!(provider.closes.load(Ordering::Acquire), 2);
        assert_eq!(drain_values(&mut a, &mut host), vec![11]);
        bytes.recorder().record(3);
        close_now(a);
        assert!(queue.is_closed());
        assert_eq!(provider.closes.load(Ordering::Acquire), 3);
        assert_eq!(
            provider.events(),
            ["open:1", "prepare:2", "promote:2", "open:3"]
        );
        let merged = RuntimeProfile::merge_isomorphic_profiles(&profiles);
        assert_eq!(merged.counter_value("ConnectorFileBytesRead"), Some(110));
        assert_eq!(merged.counter_value("ConnectorPageSourcesOpened"), Some(3));
        assert_eq!(merged.counter_value("ConnectorPeakActiveReaders"), Some(2));
        assert_eq!(merged.counter_value("ConnectorPeakActiveSplits"), Some(2));
        assert_eq!(
            merged.counter_value("ConnectorTaskPeakActiveSplits"),
            Some(2)
        );
        assert_eq!(merged.counter_value("ConnectorScanWidth"), Some(2));
    }

    #[test]
    fn every_reader_and_its_row_groups_spend_the_same_preparation_window() {
        let queues = attempt_queues();
        let provider = PreparationProbeProvider::new(PreparationMode::WithRowGroups);
        let source = stream_source_with(
            provider.clone(),
            queues.clone(),
            request(StopSource::new().view()),
        )
        .with_scan_group(2, TaskScanCapacity::new(2));
        let op = bind(&source);
        let queue = queues.queue(NODE).unwrap();
        queue
            .offer_splits(NODE, (1..=8).map(scheduled_split).collect(), true)
            .unwrap();
        let (mut host, turn) = ConnectorTurnControl::new();
        let mut a = claim(&op, &turn);
        let mut b = claim_driver(&op, 1, &turn, None);
        assert_eq!(
            chunk_values(&next_item(&mut a, &mut host).unwrap().unwrap()),
            vec![1]
        );
        // Of the four candidates, one is the first file's row group and
        // only three are future splits. No duplicate window for driver B.
        assert_eq!(queue.stats().dequeued_through, Some(4));
        assert_eq!(
            chunk_values(&next_item(&mut b, &mut host).unwrap().unwrap()),
            vec![2]
        );
        assert_eq!(queue.stats().dequeued_through, Some(4));
        // B promoted split 2 and filled its freed slot with another row
        // group. Two row groups hold 16 bytes each, two claims one each.
        let remaining = crate::ScanPreparationConfig::default().input_bytes_per_stream - 34;
        let budgets = provider
            .events()
            .into_iter()
            .filter(|event| event.starts_with("remaining:"))
            .collect::<Vec<_>>();
        assert_eq!(budgets, vec![format!("remaining:{remaining}"); 2]);
        op.finish_demand();
        assert!(next_item(&mut a, &mut host).is_none());
        assert!(next_item(&mut b, &mut host).is_none());
        close_now(a);
        close_now(b);
        assert_eq!(provider.closes.load(Ordering::Acquire), 2);
        assert!(queue.is_closed());
        assert!(!provider.events().iter().any(|event| event == "promote:3"));
    }

    #[test]
    fn a_ready_driver_takes_input_before_the_other_driver_prepares_it() {
        let queues = attempt_queues();
        let provider = PreparationProbeProvider::new(PreparationMode::Supported);
        let source = stream_source_with(
            provider.clone(),
            queues.clone(),
            request(StopSource::new().view()),
        )
        .with_scan_group(2, TaskScanCapacity::new(2));
        let op = bind(&source);
        let (mut host, turn) = ConnectorTurnControl::new();
        let mut a = claim(&op, &turn);
        let mut b = claim_driver(&op, 1, &turn, None);
        let waiting = Arc::new(CountingWake::default());
        park(&mut b, &mut host, &waiting);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1), scheduled_split(2)], true)
            .unwrap();
        assert!(waiting.0.load(Ordering::Acquire) > 0);
        assert_eq!(
            chunk_values(&next_item(&mut a, &mut host).unwrap().unwrap()),
            vec![1]
        );
        assert_eq!(drain_values(&mut b, &mut host), vec![2]);
        assert_eq!(drain_values(&mut a, &mut host), vec![11]);
        assert_eq!(provider.events(), ["open:1", "open:2"]);
        close_now(a);
        close_now(b);
    }

    #[test]
    fn an_empty_group_does_not_reserve_capacity_and_return_wakes_another_group() {
        let task = TaskScanCapacity::new(1);
        let left = attempt_queues();
        let right = attempt_queues();
        let slow = ScriptedStreamProvider::new(vec![vec![None, Some(int_page(vec![4]))]]);
        let gate = Arc::new(tokio::sync::Notify::new());
        *slow.close_gate.lock().unwrap() = Some(gate.clone());
        let fast = ScriptedStreamProvider::new(vec![vec![Some(int_page(vec![9]))]]);
        let make = |provider: Arc<ScriptedStreamProvider>, queues| {
            bind(
                &stream_source_with(provider, queues, request(StopSource::new().view()))
                    .with_scan_group(1, task.clone()),
            )
        };
        let (mut host, turn) = ConnectorTurnControl::new();
        let mut a = claim(&make(fast.clone(), left.clone()), &turn);
        let mut b = claim(&make(slow.clone(), right.clone()), &turn);
        let wake = Arc::new(CountingWake::default());
        park(&mut a, &mut host, &wake);
        assert!(!a.stream.has_current_split());
        right
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, vec![scheduled_split(1)], true)
            .unwrap();
        park(&mut b, &mut host, &wake);
        assert!(b.stream.has_current_split());
        let queue = left.queue(NODE).unwrap();
        queue
            .offer_splits(NODE, vec![scheduled_split(1)], true)
            .unwrap();
        park(&mut a, &mut host, &wake);
        assert!(!a.stream.has_current_split());
        assert_eq!(queue.stats().dequeued_through, None);
        assert_eq!(fast.opens.load(Ordering::Acquire), 0);
        assert_eq!(
            chunk_values(&next_item(&mut b, &mut host).unwrap().unwrap()),
            vec![4]
        );
        let closing = Arc::new(CountingWake::default());
        park(&mut b, &mut host, &closing);
        assert!(b.stream.has_current_split());
        park(&mut a, &mut host, &wake);
        assert_eq!(queue.stats().dequeued_through, None);
        let before = wake.0.load(Ordering::Acquire);
        gate.notify_one();
        assert!(closing.0.load(Ordering::Acquire) > 0);
        assert!(drain_values(&mut b, &mut host).is_empty());
        assert!(wake.0.load(Ordering::Acquire) > before);
        assert_eq!(drain_values(&mut a, &mut host), vec![9]);
        close_now(b);
        close_now(a);
        assert_eq!(task.peak(), 1);
        assert_eq!(slow.closes.load(Ordering::Acquire), 1);
        assert_eq!(fast.closes.load(Ordering::Acquire), 1);
    }

    #[test]
    fn a_saved_error_is_delivered_to_the_promoting_driver_then_stops_its_sibling() {
        let queues = attempt_queues();
        let provider = PreparationProbeProvider::new(PreparationMode::FailOn(2));
        let source = stream_source_with(
            provider.clone(),
            queues.clone(),
            request(StopSource::new().view()),
        )
        .with_scan_group(2, TaskScanCapacity::new(2));
        let op = bind(&source);
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(NODE, (1..=3).map(scheduled_split).collect(), true)
            .unwrap();
        let (mut host, turn) = ConnectorTurnControl::new();
        let mut a = claim(&op, &turn);
        let mut b = claim_driver(&op, 1, &turn, None);
        assert_eq!(
            chunk_values(&next_item(&mut a, &mut host).unwrap().unwrap()),
            vec![1]
        );
        assert!(a.failures.runtime.error().is_none());
        let cause = next_item(&mut b, &mut host).unwrap().expect_err("split 2");
        assert!(cause.to_string().contains("sequence 2"));
        // The driver must still be able to attach the operator site before
        // aborting delivery on behalf of this failed poll.
        assert!(b.failures.runtime.error().is_none());
        op.terminate().unwrap();
        assert!(next_item(&mut a, &mut host).is_none());
        close_now(b);
        close_now(a);
        assert_eq!(provider.closes.load(Ordering::Acquire), 1);
        assert!(!provider.events().iter().any(|event| event == "promote:3"));
    }

    #[test]
    fn terminating_an_unclaimed_group_retires_every_slot_without_opening_a_reader() {
        let task = TaskScanCapacity::new(2);
        let queues = attempt_queues();
        let provider = ScriptedStreamProvider::new(Vec::new());
        let source = stream_source_with(
            provider.clone(),
            queues.clone(),
            request(StopSource::new().view()),
        )
        .with_scan_group(2, task.clone());
        let op = bind(&source);
        let queue = queues.queue(NODE).unwrap();
        let close = |slot| {
            crate::execution_test_support::test_scan_stream_runtime()
                .block_on(op.stream_source().close_unclaimed(slot))
                .unwrap()
        };
        close(0);
        assert!(!queue.is_closed());
        queue
            .offer_splits(NODE, vec![scheduled_split(1)], true)
            .unwrap();
        op.terminate().unwrap();
        close(1);
        assert!(queue.is_closed());
        assert_eq!(queue.stats().dequeued_through, None);
        assert_eq!(provider.opens.load(Ordering::Acquire), 0);
        assert_eq!(task.peak(), 0);
    }
}
