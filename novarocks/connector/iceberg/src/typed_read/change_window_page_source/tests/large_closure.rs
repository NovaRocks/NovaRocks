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

//! Exercise FE candidate selection, both wire layers and BE page streams.
//! Internal counters distinguish physical visits from applications, including
//! the peak while a single driver is suspended inside the Parquet reader.

use super::*;
use crate::delete_semantics::{
    DataFileFact, DataSequenceNumber, DeleteCandidateIndex, DeleteContentAddress, DeleteFormat,
    DeleteKind, DeleteObservation, DeleteReadFacts, EntrySequence, EqualityFieldGroup, FileMetrics,
    LoadView, ManifestDeleteObservation, RawDeleteEntry, RawDeleteFile, ReadDomain,
    StatisticsPolicy, TypedPartition,
};
use crate::iceberg::spec::{FormatVersion, ManifestStatus, Struct};
use crate::typed_read::delete_manager::DeleteDomainBindings;
use crate::typed_read::runtime::{
    IcebergExecutionReadRuntime, IcebergReadExecution, IcebergReadSplit, IcebergRuntimeRelation,
};
use crate::typed_read::split::IcebergSplitDeletes;
use crate::typed_read::{
    HiveTransactionHandle, IcebergConnectorReadWireAdapter, IcebergPageSourceProvider,
    IcebergPageSourceProviderOptions,
};
use futures::FutureExt;
use novarocks_connector_api::connector::read_stack::adapter::{
    ProviderReadPageSourceProvider, ReadRuntimeAdapter,
};
use novarocks_connector_api::connector::read_stack::{Assignment, ConnectorSession};
use novarocks_connector_types::{
    CatalogHandle, CatalogVersion, ConnectorInstanceDescriptor, ConnectorInstanceId,
    ConnectorProviderId, ConnectorValueType,
};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::connector_read::{
    ConnectorReadDecoder, ConnectorReadEncoder, ValidatedConnectorSplit,
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use prost::Message;

fn plan(
    fixture: &Fixture,
    schema: &Schema,
    domain: &Arc<ReadDomain>,
    shared: &[PathBuf],
    last: &Path,
) -> LoadView {
    let partition =
        TypedPartition::bind(&PartitionSpec::unpartition_spec(), schema, &Struct::empty()).unwrap();
    let group = EqualityFieldGroup::bind(&[1], schema).unwrap();
    let entries = shared
        .iter()
        .map(PathBuf::as_path)
        .chain([last])
        .map(|path| RawDeleteEntry {
            sequence: EntrySequence {
                format_version: FormatVersion::V2,
                status: ManifestStatus::Existing,
                data_sequence: Some(if path == last { 5 } else { 4 }),
                manifest_sequence: 6,
            },
            file: RawDeleteFile {
                address: DeleteContentAddress::file(path.to_str().unwrap()).unwrap(),
                kind: DeleteKind::Equality(group.clone()),
                partition: partition.clone(),
                read: DeleteReadFacts {
                    format: DeleteFormat::Parquet,
                    file_size: fs::metadata(path).unwrap().len(),
                    record_count: 1,
                    key_metadata: Arc::from([]),
                },
                metrics: FileMetrics::default(),
            },
        })
        .collect();
    let observed = DeleteObservation::from_manifests([ManifestDeleteObservation {
        manifest_path: Arc::from("deletes.avro"),
        entries,
    }])
    .unwrap();
    let index = DeleteCandidateIndex::try_new(domain.clone(), observed).unwrap();
    let data = DataFileFact::try_new(
        fixture.data_file(),
        DataSequenceNumber::try_new(DATA_SEQUENCE_NUMBER).unwrap(),
        partition,
        fixture.record_count as u64,
        FileMetrics::default(),
    )
    .unwrap();
    let logical = index.for_data(&data).unwrap();
    let view = logical.load_view(StatisticsPolicy::Disabled);
    assert_eq!(logical.member_count(), shared.len() + 1);
    assert_eq!(view.member_count(), logical.member_count());
    assert_eq!(
        view.members().last().unwrap().address().path(),
        last.to_str().unwrap()
    );
    view
}

fn round_trip(split: IcebergReadSplit) -> IcebergReadSplit {
    struct Active;
    impl PureCompileControl for Active {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let adapter = || {
        let catalog = CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical("lake").unwrap(),
            CatalogVersion::from_bytes([7; 32]),
        );
        ReadRuntimeAdapter::new(Arc::new(IcebergExecutionReadRuntime::new(
            ConnectorInstanceDescriptor {
                provider_id: ConnectorProviderId::parse(crate::PROVIDER_ID).unwrap(),
                instance_id: catalog.catalog_name().clone(),
            },
            catalog,
            HiveTransactionHandle::new(true, [7; 16]),
        )))
    };
    let encoder = adapter();
    let raw = IcebergConnectorReadWireAdapter::new(encoder.clone())
        .encode_split(&encoder.wrap_split(split))
        .unwrap();
    let bytes = raw.encode_to_vec();
    let raw = novarocks_proto::connector_read::ConnectorSplit::decode(bytes.as_slice()).unwrap();
    let validated = ValidatedConnectorSplit::parse(raw, FieldPath::root("split")).unwrap();
    let decoder = adapter();
    let decoded = IcebergConnectorReadWireAdapter::new(decoder.clone())
        .decode_split(&validated, &Active)
        .unwrap();
    decoder.split(&decoded).unwrap().clone()
}

fn read_ordinary(
    fixture: &Fixture,
    provider: &IcebergPageSourceProvider,
    schema: &Schema,
    window: &IcebergChangeWindowHandle,
    split: &IcebergReadSplit,
) -> Vec<i64> {
    let provider: &dyn ProviderReadPageSourceProvider<IcebergExecutionReadRuntime> = provider;
    let session = ConnectorSession::try_new(
        "delete-closure",
        "fixture",
        "UTC",
        "en",
        std::time::SystemTime::UNIX_EPOCH,
    )
    .unwrap();
    let filter: Arc<IcebergDynamicFilter> =
        Arc::new(CompleteAllDynamicFilter::new(Default::default()));
    let assignment = Assignment::try_new(
        "id",
        IcebergColumnHandle::base_column_of(schema, 1).unwrap(),
        ConnectorValueType::BigInt,
    )
    .unwrap();
    let (host, turn) = connector_test_turn();
    let stream = provider
        .create_page_stream(
            &session,
            &IcebergRuntimeRelation::Table(table_handle(fixture, schema, window, None)),
            Some(&IcebergReadExecution::default()),
            split,
            1,
            &[assignment],
            &filter,
            &turn,
        )
        .unwrap();
    let mut stream = DrivenStream::new(&fixture._runtime, stream, host);
    let mut ids = Vec::new();
    while let Some(page) = stream.next_page().unwrap() {
        let (_, columns) = page.into_columns().unwrap();
        let values = columns[0].as_any().downcast_ref::<Int64Array>().unwrap();
        ids.extend(values.iter().map(Option::unwrap));
    }
    stream.close().unwrap();
    ids
}

fn cancel_during_hot_lookup(
    fixture: &Fixture,
    manager: &DeleteManager,
    schema: &Schema,
    split: &IcebergSplit,
) {
    let bindings = DeleteDomainBindings::Single(split.read_domain().clone());
    let mut demand = fixture.context.clone();
    demand.cancellation = fixture.context.cancellation.child();
    demand.turn = Some(Arc::new(|| Some(tokio::task::yield_now().boxed())));
    fixture._runtime.block_on(async {
        let before = manager.diagnostics().unwrap().reused_applications;
        let mut hot = std::pin::pin!(manager.open_split_sized(
            split,
            schema,
            &bindings,
            DeleteEvaluationMode::ExcludeDeleted,
            crate::file_reader::default_parquet_reader_sizing(),
            &demand,
            None,
        ));
        std::future::poll_fn(|cx| {
            assert!(hot.as_mut().poll(cx).is_pending());
            let reused = manager.diagnostics().unwrap().reused_applications - before;
            if reused == 0 {
                std::task::Poll::Pending
            } else {
                assert!(reused < split.deletes().len());
                std::task::Poll::Ready(())
            }
        })
        .await;
        demand.cancellation.cancel();
        assert_eq!(hot.await.unwrap_err().kind(), ConnectorErrorKind::Cancelled);
    });
}

fn exercise(fixture: &Fixture, template: &Path, count: usize) {
    let schema = iceberg_schema();
    let window = change_window_handle(&schema);
    // Every pathname is a separate immutable delete identity. All links are
    // local to the fixture and disappear with the temporary directory.
    let shared = (0..count)
        .map(|index| {
            let path = fixture.path(&format!("{index}.parquet"));
            fs::hard_link(template, &path).unwrap();
            path
        })
        .collect::<Vec<_>>();
    let old = fixture.path("old.parquet");
    let new = fixture.path("new.parquet");
    write_equality_delete(&old, &[-2]);
    write_equality_delete(&new, &[11]);
    let from = plan(fixture, &schema, window.from_read_domain(), &shared, &old);
    let to = plan(fixture, &schema, window.to_read_domain(), &shared, &new);
    assert!(!from.logical().same_applications(to.logical()));
    let data = fixture.data_split_at(
        IcebergSplitDeletes::Planned(to),
        IcebergFileFormat::Parquet,
        12,
    );
    let ordinary = round_trip(IcebergReadSplit::Data(data.clone()));
    let IcebergReadSplit::Data(decoded) = &ordinary else {
        panic!("ordinary data split")
    };
    assert_eq!(
        decoded.deletes().decoded_members().unwrap().len(),
        count + 1
    );
    let provider = IcebergPageSourceProvider::new(
        fixture.binding.clone(),
        fixture.context.clone(),
        IcebergPageSourceProviderOptions::default(),
    );
    let read = || read_ordinary(fixture, &provider, &schema, &window, &ordinary);
    assert_eq!(read(), [10, 12]);
    let manager = provider.delete_manager();
    let cold = manager.diagnostics().unwrap();
    assert_eq!(cold.physical_load_attempts, count + 1);
    assert_eq!(cold.physical_loads, count + 1);
    assert_eq!(cold.completed_applications, count + 1);
    assert_eq!(cold.peak_equality_readers, 1);
    assert_eq!(cold.max_equality_columns, 1);
    cancel_during_hot_lookup(fixture, manager, &schema, decoded);
    let before = manager.diagnostics().unwrap().reused_applications;
    assert_eq!(read(), [10, 12]);
    let warm = manager.diagnostics().unwrap();
    assert_eq!(warm.reused_applications - before, count + 1);
    assert_eq!(warm.physical_load_attempts, cold.physical_load_attempts);

    let rows =
        IcebergVisibilityDifferenceRows::from_endpoints(data, IcebergSplitDeletes::Planned(from));
    let change = round_trip(IcebergReadSplit::ChangeWindow(
        IcebergChangeSplit::VisibilityDifference(rows),
    ));
    let IcebergReadSplit::ChangeWindow(change) = change else {
        panic!("change split")
    };
    assert_eq!(
        read_streamed(fixture, &window, &change, &schema),
        [(11, -1), (11, -1)]
    );
    let d = fixture.delete_manager.diagnostics().unwrap();
    assert_eq!(d.physical_loads, count + 2);
    assert_eq!(d.completed_applications, 2 * (count + 1));
    assert_eq!(d.peak_equality_readers, 1);
    assert_eq!(d.max_equality_columns, 1);
    assert_eq!(d.domains.len(), 2);
    assert!(
        d.domains
            .iter()
            .all(|side| side.completed_applications == count + 1)
    );
}

#[test]
fn the_last_of_1025_equality_files_applies_to_ordinary_and_window_reads() {
    let fixture = Fixture::new(&[10, 11, 11, 12]);
    let template = fixture.path("short.parquet");
    write_equality_delete(&template, &[-1]);
    exercise(&fixture, &template, 1024);
}

#[test]
fn equality_files_over_512_mib_project_only_keys_in_ordinary_and_window_reads() {
    let fixture = Fixture::new(&[10, 11, 11, 12]);
    let template = fixture.path("wide.parquet");
    // The equality field is id. The non-key region is physically present,
    // large and uncompressed, keeping this fixture independent of the count case.
    let bytes = write_data_file(&template, &[-1], |_| Some("x".repeat(2 << 20)));
    let count = 256;
    assert!(bytes * count as u64 > (512 << 20));
    exercise(&fixture, &template, count);
}
