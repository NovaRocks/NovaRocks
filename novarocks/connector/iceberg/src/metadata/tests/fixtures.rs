// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Real catalog callback + Avro discovery + typed split-open component tests.
//! The explicit inline CPU/MIO fixtures are not a physical QB/WC exit oracle.

use super::super::plan_splits_pruning_tests::prepared_source_phase_support::{
    IoFixture, OriginalScope, PhasePort, written,
};
use super::super::plan_splits_pruning_tests::{
    prepared_source_fixture_control, prepared_source_fixture_metadata,
    prepared_source_fixture_window,
};
use super::*;
use crate::access_binding::IcebergReadBinding;
use crate::catalog::catalog_request::CatalogPublicationRequest;
use crate::catalog::error::{CatalogOutcome, CatalogUnsupported};
use crate::catalog::{CatalogNamespaceName, CatalogTableName, NovaRocksCatalog, SnapshotLoading};
use crate::loaded_table::{IcebergLoadedTable, IcebergPhysicalTable};
use crate::typed_boundary::IcebergTypedBoundary;
use crate::typed_read::HiveTransactionHandle;
use novarocks_connector_api::connector::read_stack::{
    ConnectorPreparedSourceRead, ConnectorReadDynamicFilterSnapshot, ConnectorReadRequestControl,
    ConnectorReadSplitPreparation, ConnectorSession, ConnectorSplitOpenRequest,
    ConnectorSplitSource,
};
use novarocks_connector_api::connector::{
    ConnectorChangeWindowFacts, ConnectorChangeWindowNetZeroBasis, ConnectorMetadataCpuPort,
    ConnectorOriginalResultScope, ConnectorProcessLocalPayload,
};
use novarocks_connector_types::ConnectorReadSourceProjection;
use novarocks_connector_types::TupleDomain;
use novarocks_connector_types::{CatalogHandle, CatalogVersion};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};

/// A controllable external catalog response, on the ACTUAL load callback.
/// Other catalog behavior keeps the original formally admitted fixture owner.
pub(in crate::metadata) struct ObservationCatalog {
    inner: Arc<dyn NovaRocksCatalog>,
    replacement: Mutex<Option<crate::iceberg::spec::TableMetadataRef>>,
    pub(in crate::metadata) reads: Mutex<Vec<SnapshotLoading>>,
    runtime: crate::iceberg::Runtime,
}
impl std::fmt::Debug for ObservationCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PreparedSplitObservationCatalog")
    }
}
#[async_trait::async_trait]
impl NovaRocksCatalog for ObservationCatalog {
    fn implementation_name(&self) -> &'static str {
        "prepared-split-observation"
    }
    fn listing_admission(&self) -> Arc<crate::catalog::listing_admission::ListingAdmission> {
        self.inner.listing_admission()
    }
    async fn list_namespaces(
        &self,
        bound: novarocks_connector_api::connector::ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.inner.list_namespaces(bound).await
    }
    async fn namespace_exists(&self, name: CatalogNamespaceName) -> Result<bool, ConnectorError> {
        self.inner.namespace_exists(name).await
    }
    async fn list_tables(
        &self,
        name: CatalogNamespaceName,
        bound: novarocks_connector_api::connector::ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.inner.list_tables(name, bound).await
    }
    async fn table_exists(&self, name: CatalogTableName) -> Result<bool, ConnectorError> {
        self.inner.table_exists(name).await
    }
    async fn load_table(
        &self,
        name: CatalogTableName,
    ) -> Result<IcebergLoadedTable, ConnectorError> {
        self.inner.load_table(name).await
    }
    async fn load_table_for_read_with_snapshots(
        &self,
        name: CatalogTableName,
        binding: IcebergReadBinding,
        snapshots: SnapshotLoading,
    ) -> Result<IcebergLoadedTable, ConnectorError> {
        self.reads.lock().unwrap().push(snapshots);
        let loaded = self
            .inner
            .load_table_for_read_with_snapshots(name, binding, snapshots)
            .await?;
        let selected = self.replacement.lock().unwrap().clone();
        let Some(selected) = selected else {
            return Ok(loaded);
        };
        let (materialization, delegation) = loaded.into_parts();
        // The fixture uses static REST access and keeps the original materialized FileIO.
        let original = materialization.into_static_table()?;
        let mut builder = crate::iceberg::table::Table::builder()
            .identifier(original.identifier().clone())
            .runtime(self.runtime.clone())
            .readonly(original.readonly())
            .file_io(original.file_io().clone())
            .metadata(selected);
        if let Some(location) = original.metadata_location() {
            builder = builder.metadata_location(location.to_string());
        }
        Ok(IcebergLoadedTable::new(
            builder.build().unwrap(),
            delegation,
        ))
    }
    async fn view_exists(&self, name: CatalogTableName) -> Result<bool, ConnectorError> {
        self.inner.view_exists(name).await
    }
    async fn list_views(
        &self,
        name: CatalogNamespaceName,
        bound: novarocks_connector_api::connector::ConnectorListingPageSize,
    ) -> Result<Vec<String>, ConnectorError> {
        self.inner.list_views(name, bound).await
    }
    async fn load_view_document(
        &self,
        name: CatalogTableName,
    ) -> Result<crate::rest_protocol::endpoints::LoadedViewDocument, ConnectorError> {
        self.inner.load_view_document(name).await
    }
    async fn anchor_written_metadata(
        &self,
        name: CatalogTableName,
        location: Arc<str>,
    ) -> CatalogOutcome<CatalogTableName> {
        self.inner.anchor_written_metadata(name, location).await
    }
    fn admit_operation(
        &self,
        operation: &crate::catalog::admission::CatalogOperation,
        target: &crate::catalog::admission::CatalogAdmissionTarget,
    ) -> Result<(), CatalogUnsupported> {
        self.inner.admit_operation(operation, target)
    }
}

pub(in crate::metadata) struct Fixture {
    pub(in crate::metadata) connector: IcebergMetadata,
    pub(in crate::metadata) catalog: Arc<ObservationCatalog>,
    pub(in crate::metadata) io: Arc<IoFixture>,
    pub(in crate::metadata) cpu: Arc<dyn ConnectorMetadataCpuPort>,
    pub(in crate::metadata) cpu_calls: Arc<PhasePort>,
    pub(in crate::metadata) original: ConnectorOriginalResultScope,
    pub(in crate::metadata) read: ConnectorReadRequestControl,
    pub(in crate::metadata) prepared: ConnectorPreparedSourceRead,
    pub(in crate::metadata) session: ConnectorSession,
    pub(in crate::metadata) physical: IcebergPhysicalTable,
    pub(in crate::metadata) setup_io: crate::iceberg::io::FileIO,
    pub(in crate::metadata) from: i64,
    pub(in crate::metadata) to: i64,
}
pub(in crate::metadata) fn session() -> ConnectorSession {
    ConnectorSession::try_new("q", "u", "UTC", "en_US", std::time::SystemTime::UNIX_EPOCH).unwrap()
}
pub(in crate::metadata) async fn fixture(original: &IcebergMetadata) -> Fixture {
    source_fixture(original, false).await
}
pub(in crate::metadata) async fn source_fixture(
    original: &IcebergMetadata,
    snapshot_only: bool,
) -> Fixture {
    source_fixture_selection(original, snapshot_only, None).await
}
#[derive(Clone, Copy)]
pub(in crate::metadata) enum EmptyWindow {
    SameSnapshot,
    DistinctSnapshots,
}
pub(in crate::metadata) async fn source_fixture_selection(
    original: &IcebergMetadata,
    snapshot_only: bool,
    metadata_only: Option<EmptyWindow>,
) -> Fixture {
    source_fixture_with_history(original, snapshot_only, metadata_only, false).await
}

pub(in crate::metadata) async fn source_fixture_with_history(
    original: &IcebergMetadata,
    snapshot_only: bool,
    metadata_only: Option<EmptyWindow>,
    coverage_window: bool,
) -> Fixture {
    build_fixture(
        original,
        snapshot_only,
        metadata_only,
        if coverage_window {
            History::Coverage
        } else {
            History::Original
        },
    )
    .await
}

enum History {
    Original,
    Coverage,
    FileMetrics,
}
pub(super) async fn file_metrics_fixture(original: &IcebergMetadata) -> Fixture {
    build_fixture(original, true, None, History::FileMetrics).await
}

async fn build_fixture(
    original: &IcebergMetadata,
    snapshot_only: bool,
    metadata_only: Option<EmptyWindow>,
    history: History,
) -> Fixture {
    assert!(!(snapshot_only && metadata_only.is_some()));
    for request in [
        CatalogPublicationRequest::CreateNamespace {
            namespace: CatalogNamespaceName::new("prepared_execution"),
            properties: HashMap::new(),
            no_op_if_exists: false,
        },
        CatalogPublicationRequest::CreateTable {
            namespace: CatalogNamespaceName::new("prepared_execution"),
            creation: crate::iceberg::TableCreation::builder()
                .name("t".into())
                .schema(
                    Schema::builder()
                        .with_fields(vec![Arc::new(NestedField::required(
                            1,
                            "id",
                            Type::Primitive(PrimitiveType::Long),
                        ))])
                        .build()
                        .unwrap(),
                )
                .format_version(FormatVersion::V2)
                .build(),
            no_op_if_exists: false,
        },
    ] {
        let outcome = crate::catalog::admission_test_support::publish_catalog_fixture(
            original.runtime(),
            original.incarnation,
            request,
        )
        .await;
        assert!(
            matches!(outcome, CatalogOutcome::KnownCommitted { .. }),
            "{outcome:?}"
        );
    }
    let mut snapshots = Vec::new();
    for label in ["a", "b"] {
        original
            .runtime()
            .control_state()
            .invalidate_table_cache("prepared_execution", "t");
        let loaded = original
            .runtime()
            .load_table_for_request_async("prepared_execution", "t", &context())
            .await
            .unwrap();
        let files = if label == "b" && matches!(metadata_only, Some(EmptyWindow::DistinctSnapshots))
        {
            // The original staging helper requests a real SnapshotProducing
            // append. No new files leaves equal endpoint content, not equal IDs.
            Vec::new()
        } else {
            vec![written(&loaded.table, label)]
        };
        snapshots.push(
            crate::commit::run::append_snapshot_for_test(
                original.clone(),
                loaded.table,
                files,
                "main".into(),
                std::collections::BTreeMap::new(),
            )
            .await
            .unwrap(),
        );
    }
    // The original fixture's generation FileIO is retained only for test
    // corruption after preparation. Do not ask the read-only IoFixture to
    // open a writer stream or weaken its existing stream-refusal assertion.
    let (materialization, _) = original
        .runtime
        .novarocks_catalog()
        .load_table(CatalogTableName::new("prepared_execution", "t"))
        .await
        .unwrap()
        .into_parts();
    let table = materialization.into_static_table().unwrap();
    let setup_io = table.file_io().clone();
    let replacement = if matches!(history, History::FileMetrics) {
        Some(write_file_metrics(&table, snapshots[0], snapshots[1]).await)
    } else if matches!(history, History::Coverage) {
        Some(write_coverage_history(&table, snapshots[0], snapshots[1]).await)
    } else {
        None
    };
    let catalog = Arc::new(ObservationCatalog {
        inner: original.runtime.novarocks_catalog().clone(),
        replacement: Mutex::new(replacement),
        reads: Mutex::new(Vec::new()),
        runtime: original
            .runtime
            .resources()
            .catalog_runtime()
            .iceberg_runtime()
            .clone(),
    });
    let runtime = Arc::new(IcebergMetadataContext::with_catalog_for_test(
        original.runtime.control_state().clone(),
        original.runtime.resources().clone(),
        catalog.clone(),
    ));
    let connector =
        IcebergMetadata::new(original.descriptor.clone(), original.incarnation, runtime);
    let active = Arc::new(AtomicBool::new(false));
    let io = Arc::new(IoFixture {
        in_cpu: active.clone(),
        owned_reads: AtomicUsize::new(0),
        retained: Default::default(),
        reads: Default::default(),
    });
    let phase = Arc::new(PhasePort {
        in_cpu: active,
        descriptor: connector.descriptor.clone(),
        incarnation: connector.incarnation,
        calls: AtomicUsize::new(0),
    });
    let cpu: Arc<dyn ConnectorMetadataCpuPort> = phase.clone();
    let context = context().with_io_admission(io.clone());
    let scope =
        ConnectorOriginalResultScope::from_original(Arc::new(OriginalScope(context.deadline())));
    let observed =
        prepared_source_fixture_metadata(&connector, "prepared_execution", &context).await;
    let request = prepared_source_fixture_window(
        &connector,
        &observed,
        "prepared_execution",
        snapshots[0],
        snapshots[1],
    );
    let request = if matches!(metadata_only, Some(EmptyWindow::SameSnapshot)) {
        novarocks_connector_api::connector::read_stack::ConnectorReadSourcePreparationRequest::change_window(
            request.name().clone(),
            request.observed_table().clone(),
            request.observed_source_facts().clone(),
            request.object_id().clone(),
            novarocks_connector_types::ConnectorReadChangeWindow::new(
                snapshots[1],
                snapshots[1],
            ),
            request.to_revision().clone(),
            request.to_revision().clone(),
        )
    } else if snapshot_only {
        novarocks_connector_api::connector::read_stack::ConnectorReadSourcePreparationRequest::snapshot(
            request.name().clone(),
            request.observed_table().clone(),
            request.observed_source_facts().clone(),
            request.object_id().clone(),
            snapshots[1],
            request.to_revision().clone(),
        )
    } else {
        request
    };
    let facts = request.observed_source_facts().value::<
        crate::catalog_control::statistics::scoped_cpu::scoped_prepared_source::IcebergObservedSourceReadFacts
    >(connector.descriptor.catalog_name.as_str()).unwrap();
    let physical = facts
        .access
        .reacquired_request_scoped(
            connector
                .runtime
                .resources()
                .planning_binding()
                .for_request(context.clone()),
            connector
                .runtime
                .resources()
                .catalog_runtime()
                .iceberg_runtime()
                .clone(),
        )
        .unwrap();
    let read = prepared_source_fixture_control(&connector, &context);
    let metadata = read.metadata();
    let session = session();
    let mut owner = None;
    let prepared = io
        .reads
        .observe(metadata.prepare_source_read(&session, &request, &cpu, &scope, &mut owner))
        .await
        .unwrap();
    if snapshot_only {
        assert!(prepared.window_facts().is_none());
        assert!(prepared.request().from_revision().is_none());
    } else if let Some(selection) = metadata_only {
        let basis = match selection {
            EmptyWindow::SameSnapshot => ConnectorChangeWindowNetZeroBasis::SameSnapshot,
            EmptyWindow::DistinctSnapshots => ConnectorChangeWindowNetZeroBasis::EqualEndpoints,
        };
        assert_eq!(
            prepared.window_facts(),
            Some(&ConnectorChangeWindowFacts::NetZero(basis))
        );
    } else {
        assert!(matches!(
            prepared.window_facts(),
            Some(ConnectorChangeWindowFacts::Difference { .. })
        ));
    }
    std::future::poll_fn(|cx| cpu.poll_closed(cx))
        .await
        .unwrap();
    drop(owner);
    catalog.reads.lock().unwrap().clear();
    Fixture {
        connector,
        catalog,
        io,
        cpu,
        cpu_calls: phase,
        original: scope,
        read,
        prepared,
        session,
        physical,
        setup_io,
        from: if matches!(metadata_only, Some(EmptyWindow::SameSnapshot)) {
            snapshots[1]
        } else {
            snapshots[0]
        },
        to: snapshots[1],
    }
}
/// Write two independent endpoint inventories. The upper snapshot adds a file,
/// retires a whole file and applies an equality delete to the surviving file.
async fn write_coverage_history(
    table: &crate::iceberg::table::Table,
    from: i64,
    to: i64,
) -> crate::iceberg::spec::TableMetadataRef {
    use crate::iceberg::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, ManifestListWriter,
        ManifestWriterBuilder, Struct,
    };

    let metadata = table.metadata();
    let io = table.file_io();
    let from_sequence = metadata.snapshot_by_id(from).unwrap().sequence_number();
    let to_sequence = metadata.snapshot_by_id(to).unwrap().sequence_number();
    let file = |name, offsets| {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!("{}/data/{name}.parquet", metadata.location()))
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(3)
            .file_size_in_bytes(128)
            .split_offsets(Some(offsets))
            .build()
            .unwrap()
    };
    let removed = file("removed", vec![7, 55]);
    let surviving = file("surviving", vec![8, 48, 96]);
    let added = file("added", vec![4, 70]);
    let delete = DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .file_path(format!(
            "{}/data/coverage-delete.parquet",
            metadata.location()
        ))
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .record_count(1)
        .file_size_in_bytes(64)
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap();
    let manifest = |name, id| {
        ManifestWriterBuilder::new(
            io.new_output(format!(
                "{}/metadata/coverage-{name}.avro",
                metadata.location()
            ))
            .unwrap(),
            Some(id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
    };
    let mut from_data = manifest("from-data", from).build_v2_data();
    from_data.add_file(removed.clone(), from_sequence).unwrap();
    from_data
        .add_file(surviving.clone(), from_sequence)
        .unwrap();
    let mut to_data = manifest("to-data", to).build_v2_data();
    to_data
        .add_existing_file(surviving, from, from_sequence, Some(from_sequence))
        .unwrap();
    to_data
        .add_delete_file(removed, from_sequence, Some(from_sequence))
        .unwrap();
    to_data.add_file(added, to_sequence).unwrap();
    let mut to_deletes = manifest("to-deletes", to).build_v2_deletes();
    to_deletes.add_file(delete, to_sequence).unwrap();
    let mut value = serde_json::to_value(metadata).unwrap();
    for (id, parent, sequence, manifests) in [
        (
            from,
            None,
            from_sequence,
            vec![from_data.write_manifest_file().await.unwrap()],
        ),
        (
            to,
            Some(from),
            to_sequence,
            vec![
                to_data.write_manifest_file().await.unwrap(),
                to_deletes.write_manifest_file().await.unwrap(),
            ],
        ),
    ] {
        let path = format!("{}/metadata/coverage-list-{id}.avro", metadata.location());
        let writer = io.new_output(&path).unwrap().writer().await.unwrap();
        let mut list = ManifestListWriter::v2(writer, id, parent, sequence);
        list.add_manifests(manifests.into_iter()).unwrap();
        list.close().await.unwrap();
        snapshot_mut(&mut value, id)["manifest-list"] = serde_json::json!(path);
    }
    snapshot_mut(&mut value, to)["summary"]["operation"] = serde_json::json!("overwrite");
    Arc::new(serde_json::from_value(value).unwrap())
}

impl Fixture {
    pub(in crate::metadata) fn observe(&self, edit: impl FnOnce(&mut serde_json::Value)) {
        let mut value = serde_json::to_value(self.physical.table.metadata()).unwrap();
        edit(&mut value);
        *self.catalog.replacement.lock().unwrap() =
            Some(Arc::new(serde_json::from_value(value).unwrap()));
    }
    pub(in crate::metadata) fn table(
        &self,
        projection: ConnectorReadSourceProjection,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorReadTableHandle {
        self.read
            .metadata()
            .project_prepared_source_read(&self.session, &self.prepared, projection)
            .unwrap()
    }
    pub(in crate::metadata) fn opening(
        &self,
        projection: ConnectorReadSourceProjection,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
        owner: &mut Option<ConnectorProcessLocalPayload>,
    ) -> novarocks_connector_api::connector::read_stack::ConnectorSplitOpenFuture {
        let table = self.table(projection);
        self.read.splits().get_splits(
            ConnectorSplitOpenRequest::new(
                self.session.clone(),
                table,
                Vec::new(),
                std::collections::BTreeSet::new(),
                novarocks_connector_api::connector::read_stack::ConnectorReadConstraint::of_summary(
                    TupleDomain::all(),
                ),
            )
            .with_source_preparation(ConnectorReadSplitPreparation::new(
                cpu,
                self.original.clone(),
            )),
            owner,
        )
    }
    pub(in crate::metadata) fn assert_actual_all(&self) {
        assert_eq!(
            *self.catalog.reads.lock().unwrap(),
            vec![SnapshotLoading::All],
            "one actual catalog callback; not static access reconstruction or a cache hit"
        );
    }
    pub(in crate::metadata) fn adapter(
        &self,
    ) -> novarocks_connector_api::connector::read_stack::adapter::ReadRuntimeAdapter<
        IcebergTypedBoundary,
    > {
        Arc::new(IcebergTypedBoundary::new(
            novarocks_connector_types::ConnectorReadBinding::new(
                CatalogHandle::new(
                    self.connector.descriptor.catalog_name.clone(),
                    CatalogVersion::from_bytes([0x65; 32]),
                ),
                self.connector.descriptor.connector_name.clone(),
            ),
            self.connector.incarnation,
            HiveTransactionHandle::new(true, [0x71; 16]),
            self.connector.runtime.clone(),
        ))
        .read_runtime_adapter()
    }
    pub(in crate::metadata) fn paths(&self, source: &mut dyn ConnectorSplitSource) -> Vec<String> {
        let adapter = self.adapter();
        let mut paths = Vec::new();
        loop {
            let batch = source
                .next_batch(64, &ConnectorReadDynamicFilterSnapshot::all_complete())
                .unwrap();
            let finished = batch.no_more_splits();
            for split in batch.into_splits() {
                let crate::typed_read::IcebergReadSplit::Data(data) =
                    adapter.split(&split).unwrap()
                else {
                    panic!("To Table must retain its data split kind");
                };
                paths.push(data.path().to_string());
            }
            if finished {
                break;
            }
        }
        paths.sort_unstable();
        paths
    }
    pub(in crate::metadata) async fn close_source(
        &self,
        mut source: Box<dyn ConnectorSplitSource>,
        mut owner: Option<ConnectorProcessLocalPayload>,
        cpu: &Arc<dyn ConnectorMetadataCpuPort>,
    ) {
        source.close().unwrap();
        drop(source);
        std::future::poll_fn(|cx| cpu.poll_closed(cx))
            .await
            .unwrap();
        drop(owner.take());
    }
    pub(in crate::metadata) async fn corrupt_from_list(&self) {
        let path = self
            .physical
            .table
            .metadata()
            .snapshot_by_id(self.from)
            .unwrap()
            .manifest_list();
        let mut output = self
            .setup_io
            .new_output(path)
            .unwrap()
            .writer()
            .await
            .unwrap();
        output
            .write(Bytes::from_static(
                b"invalid original From manifest list avro",
            ))
            .await
            .unwrap();
        output.close().await.unwrap();
    }
}
pub(in crate::metadata) fn snapshot_mut(
    value: &mut serde_json::Value,
    id: i64,
) -> &mut serde_json::Value {
    value["snapshots"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(id))
        .unwrap()
}

async fn write_file_metrics(
    table: &crate::iceberg::table::Table,
    from: i64,
    to: i64,
) -> crate::iceberg::spec::TableMetadataRef {
    use crate::iceberg::spec::{ManifestListWriter, ManifestWriterBuilder};
    let metadata = table.metadata();
    let io = table.file_io();
    let sequence = metadata.snapshot_by_id(to).unwrap().sequence_number();
    let mut manifest = ManifestWriterBuilder::new(
        io.new_output(format!("{}/metadata/files.avro", metadata.location()))
            .unwrap(),
        Some(to),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v2_data();
    for file in crate::typed_boundary::tests::fixtures::data_files(metadata.location()) {
        manifest.add_file(file, sequence).unwrap();
    }
    let path = format!("{}/metadata/files-list.avro", metadata.location());
    let mut list = ManifestListWriter::v2(
        io.new_output(&path).unwrap().writer().await.unwrap(),
        to,
        Some(from),
        sequence,
    );
    list.add_manifests(std::iter::once(
        manifest.write_manifest_file().await.unwrap(),
    ))
    .unwrap();
    list.close().await.unwrap();
    let mut value = serde_json::to_value(metadata).unwrap();
    let snapshot = snapshot_mut(&mut value, to);
    snapshot["manifest-list"] = serde_json::json!(path);
    snapshot["summary"] =
        serde_json::json!({"operation":"overwrite","total-data-files":"3","total-records":"7"});
    Arc::new(serde_json::from_value(value).unwrap())
}
