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

use super::*;
use novarocks_execution::exec::chunk::ChunkSchema;
use novarocks_execution::exec::pipeline::operator::input_construction::{
    ConstructionFailure, InputConstructionFactory, try_runtime_input_construction_factory,
};
use novarocks_execution::runtime::task::{ExecutionFailure, ExecutionFailureCause};
use novarocks_execution::runtime::{mem_tracker::MemTracker, runtime_state::RuntimeErrorState};
use novarocks_type_contract::ValueTypeStorageLifetime;

#[test]
fn close_failure_is_reported_while_sibling_exit_is_still_pending() {
    use novarocks_execution::runtime::task::ExecutionFailureReporter;
    use novarocks_spi::connector::{
        ConnectorErrorKind,
        read_stack::{ConnectorOperationExit, ConnectorSourceExitProof},
    };
    use std::sync::Mutex;
    #[derive(Default)]
    struct Reports {
        required: Mutex<Vec<ExecutionFailure>>,
        cleanup: Mutex<Vec<ExecutionFailure>>,
        health: Mutex<Vec<ExecutionFailure>>,
    }
    impl ExecutionFailureReporter for Reports {
        fn report_failure(&self, cause: ExecutionFailure) {
            self.required.lock().unwrap().push(cause);
        }
        fn report_cleanup(&self, cause: &ExecutionFailure) {
            self.cleanup.lock().unwrap().push(cause.clone());
        }
        fn report_unresolved_exit(&self, cause: &ExecutionFailure) {
            self.health.lock().unwrap().push(cause.clone());
        }
    }
    for reader_first in [true, false] {
        let reports = Arc::new(Reports::default());
        let operations = ConnectorSourceOperations::for_test();
        let receiver = operations.claim_failure_receiver().unwrap();
        let mut work = Some(operations.admit(Arc::new(|| {})).unwrap());
        let sibling = operations.admit(Arc::new(|| {})).unwrap();
        let reader_error = ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "actual reader cleanup failed",
        );
        let work_error = ConnectorError::new(
            ConnectorErrorKind::Unavailable,
            "actual source operation failed",
        );
        let expected_reader: ExecutionFailure =
            ConnectorCallFailure::new(ConnectorOperation::CloseReader, reader_error.clone()).into();
        let expected_work: ExecutionFailure =
            ConnectorCallFailure::new(ConnectorOperation::SourceExit, work_error.clone()).into();
        let (send, wait) = futures::channel::oneshot::channel::<ConnectorError>();
        let reader: BoxFuture<'static, Result<(), ConnectorError>> = if reader_first {
            Box::pin(futures::future::ready(Err(reader_error.clone())))
        } else {
            Box::pin(async move { Err(wait.await.unwrap()) })
        };
        if !reader_first {
            work.take()
                .unwrap()
                .end(ConnectorOperationExit::WorkFailed(work_error.clone()));
        }
        operations.seal();
        let mut observe = Box::pin(observe_source_exit(
            receiver,
            operations.exited(),
            futures::future::ready(
                novarocks_spi::connector::read_stack::ConnectorPreparationExit::Exited,
            ),
            reports.clone(),
        ));
        let mut close = Box::pin(observe_scan_close(
            reader,
            operations.exited(),
            reports.clone(),
        ));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(observe.as_mut().poll(&mut cx).is_pending());
        assert!(close.as_mut().poll(&mut cx).is_pending());
        assert_eq!(
            reports.required.lock().unwrap().len(),
            usize::from(!reader_first)
        );
        assert_eq!(
            reports.cleanup.lock().unwrap().len(),
            usize::from(reader_first)
        );
        if reader_first {
            work.take()
                .unwrap()
                .end(ConnectorOperationExit::WorkFailed(work_error));
        } else {
            send.send(reader_error).unwrap();
        }
        assert!(observe.as_mut().poll(&mut cx).is_pending());
        assert!(close.as_mut().poll(&mut cx).is_pending());
        assert_eq!(*reports.required.lock().unwrap(), vec![expected_work]);
        assert_eq!(*reports.cleanup.lock().unwrap(), vec![expected_reader]);
        assert!(reports.health.lock().unwrap().is_empty());
        assert!(!operations.is_exited());
        drop(sibling);
        assert_eq!(
            futures::executor::block_on(operations.exited()),
            ConnectorSourceExitProof::Exited
        );
        assert_eq!(
            observe.as_mut().poll(&mut cx),
            Poll::Ready(novarocks_execution::exec::node::scan::ScanExitProof::Exited)
        );
        assert_eq!(close.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
        assert_eq!(reports.required.lock().unwrap().len(), 1);
        assert_eq!(reports.cleanup.lock().unwrap().len(), 1);
    }
}

#[test]
fn preparation_unknown_reports_cleanup_and_health_before_later_required_and_real_sibling_exit() {
    use novarocks_execution::runtime::task::ExecutionFailureReporter;
    use novarocks_spi::connector::{
        ConnectorErrorKind,
        read_stack::{ConnectorOperationExit, ConnectorPreparationExit},
    };
    #[derive(Default)]
    struct Reports {
        required: std::sync::Mutex<Vec<ExecutionFailure>>,
        cleanup: std::sync::Mutex<Vec<ExecutionFailure>>,
        health: std::sync::Mutex<Vec<ExecutionFailure>>,
    }
    impl ExecutionFailureReporter for Reports {
        fn report_failure(&self, cause: ExecutionFailure) {
            self.required.lock().unwrap().push(cause);
        }
        fn report_cleanup(&self, cause: &ExecutionFailure) {
            self.cleanup.lock().unwrap().push(cause.clone());
        }
        fn report_unresolved_exit(&self, cause: &ExecutionFailure) {
            self.health.lock().unwrap().push(cause.clone());
        }
    }
    let reports = Arc::new(Reports::default());
    let operations = ConnectorSourceOperations::for_test();
    let events = operations.claim_failure_receiver().unwrap();
    let unknown = operations.admit(Arc::new(|| {})).unwrap();
    let work = operations.admit(Arc::new(|| {})).unwrap();
    let healthy = operations.admit(Arc::new(|| {})).unwrap();
    let cleanup = ConnectorError::new(
        ConnectorErrorKind::Internal,
        "original preparation owner could not prove physical exit",
    );
    let original = ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        "later accepted source operation failed",
    );
    let expected_cleanup: ExecutionFailure =
        ConnectorCallFailure::new(ConnectorOperation::SourceExit, cleanup.clone()).into();
    let expected_work: ExecutionFailure =
        ConnectorCallFailure::new(ConnectorOperation::SourceExit, original.clone()).into();
    let (release_flow, flow) = futures::channel::oneshot::channel();
    let mut observer = Box::pin(observe_source_exit(
        events,
        operations.exited(),
        async move { flow.await.unwrap() },
        reports.clone(),
    ));
    unknown.end(ConnectorOperationExit::CleanupUnresolved(cleanup.clone()));
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    assert!(observer.as_mut().poll(&mut cx).is_pending());
    assert!(reports.required.lock().unwrap().is_empty());
    assert_eq!(
        *reports.cleanup.lock().unwrap(),
        vec![expected_cleanup.clone()]
    );
    assert_eq!(*reports.health.lock().unwrap(), vec![expected_cleanup]);
    work.report_work_failure(original);
    assert!(observer.as_mut().poll(&mut cx).is_pending());
    assert_eq!(*reports.required.lock().unwrap(), vec![expected_work]);
    work.end(ConnectorOperationExit::Exited);
    operations.seal();
    release_flow
        .send(ConnectorPreparationExit::Unresolved(cleanup))
        .unwrap();
    assert!(
        observer.as_mut().poll(&mut cx).is_pending(),
        "early unknown never drops the remaining work receiver"
    );
    assert_eq!(operations.live_operations(), 1);
    healthy.end(ConnectorOperationExit::Exited);
    assert_eq!(
        observer.as_mut().poll(&mut cx),
        Poll::Ready(novarocks_execution::exec::node::scan::ScanExitProof::Unresolved)
    );
    assert_eq!(reports.required.lock().unwrap().len(), 1);
    assert_eq!(reports.cleanup.lock().unwrap().len(), 1);
    assert_eq!(reports.health.lock().unwrap().len(), 1);
}

#[test]
fn runtime_stream_requires_the_actual_task_source_before_construction() {
    use novarocks_execution_contract::failure::{FailureClass, FailureProjection};
    use novarocks_spi::connector::{ConnectorRequestContext, ConnectorStopOwner};
    let request = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        ConnectorStopOwner::new().view(),
        1 << 20,
        1 << 22,
    )
    .unwrap();
    let failure = match required_source_operations(&request) {
        Err(failure) => failure,
        Ok(_) => panic!("planning-only context must not authorize a runtime stream"),
    };
    let expected = super::super::TypedScanBindingFailure::MissingExecutionSource;
    assert_eq!(
        failure.failure_fact(),
        novarocks_execution_contract::failure::FailureFact::new(
            FailureClass::Invariant,
            novarocks_execution_contract::failure::FailureReason::new(
                novarocks_execution_contract::failure::domain::WORKER,
                std::num::NonZeroU16::new(14).unwrap(),
            ),
        )
    );
    assert_eq!(failure.failure_fact(), expected.failure_fact());
    assert_eq!(failure.to_string(), expected.to_string());
    assert!(
        matches!(failure.cause(), ExecutionFailureCause::Domain(source)
        if source.downcast_ref::<super::super::TypedScanBindingFailure>().is_some())
    );
    let operations = ConnectorSourceOperations::for_test();
    let request = request.with_execution_source(
        novarocks_spi::connector::ConnectorRangeScope::for_test(1, 2, 1, 3, 4, 7).unwrap(),
        operations.clone(),
    );
    let same = required_source_operations(&request).unwrap();
    let ticket = same.admit(Arc::new(|| {})).unwrap();
    assert_eq!(operations.live_operations(), 1);
    operations.seal();
    assert!(!same.is_exited());
    ticket.end(novarocks_spi::connector::read_stack::ConnectorOperationExit::Exited);
    assert!(same.is_exited());
}

struct StreamStorage {
    _storage: ValueTypeStorageLifetime,
    initialized: [u8; 256],
}
fn declared_schema() -> ChunkSchema {
    ChunkSchema::try_new_typed(vec![], ValueTypeStorageLifetime::pure()).unwrap()
}
fn factory(
    tracker: &Arc<MemTracker>,
    error: Arc<RuntimeErrorState>,
) -> Arc<dyn InputConstructionFactory> {
    try_runtime_input_construction_factory(
        novarocks_execution::exec::pipeline::pipeline::representation_construction_profile()
            .unwrap(),
        tracker.clone(),
        error,
    )
    .unwrap()
}

#[test]
fn claim_box_keeps_its_own_finite_storage_after_factory_and_control_exit() {
    let tracker = MemTracker::new_root("actual claim Box");
    let error = Arc::new(RuntimeErrorState::default());
    let controller = Arc::downgrade(&error);
    let factory = factory(&tracker, error);
    let boxed = create_scan_stream(&declared_schema(), factory.as_ref(), |storage| {
        StreamStorage {
            _storage: storage,
            initialized: [7; 256],
        }
    })
    .unwrap();
    assert_eq!(boxed.initialized, [7; 256]);
    drop(factory);
    assert!(controller.upgrade().is_none());
    assert!(tracker.current() > 0);
    drop(boxed);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn claim_box_memory_and_original_stop_refuse_before_the_constructor_runs() {
    let tracker = MemTracker::new_root("claim constructor admission");
    let error = Arc::new(RuntimeErrorState::default());
    let factory = factory(&tracker, error.clone());
    let initial = tracker.current();
    let schema = declared_schema();
    let sample = create_scan_stream(&schema, factory.as_ref(), |storage| StreamStorage {
        _storage: storage,
        initialized: [0; 256],
    })
    .unwrap();
    let requests = tracker.current() - initial;
    drop(sample);
    assert_eq!(tracker.current(), initial);
    tracker.install_limit_once(initial + requests - 1).unwrap();
    let entered = std::cell::Cell::new(false);
    let refusal = create_scan_stream(&schema, factory.as_ref(), |storage| {
        entered.set(true);
        StreamStorage {
            _storage: storage,
            initialized: [1; 256],
        }
    })
    .err()
    .expect("real Box request refuses");
    assert!(matches!(
        refusal.cause(),
        ExecutionFailureCause::Construction(ConstructionFailure::Memory(_))
    ));
    assert!(
        !entered.get(),
        "no constructor tail after the original tracker refusal"
    );
    assert_eq!(tracker.current(), initial);
    let original = ExecutionFailure::from(novarocks_functions::KernelFailure::Cancelled);
    error.set_error(original.clone());
    let refusal = create_scan_stream(&schema, factory.as_ref(), |storage| {
        entered.set(true);
        StreamStorage {
            _storage: storage,
            initialized: [2; 256],
        }
    })
    .err()
    .unwrap();
    assert_eq!(refusal, original);
    assert!(!entered.get());
    assert_eq!(tracker.current(), initial);
    drop(factory);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn first_nonempty_scan_chunk_keeps_provider_byte_carriers() {
    use crate::typed_connector_runtime::TypedConnectorScanSource;
    use crate::typed_scan_filter::TypedScanLiveDynamicFilterFactory;
    use crate::{ScanStreamHost, TypedConnectorReadDescriptor};
    use arrow::array::{
        ArrayRef, BinaryViewArray, DictionaryArray, Int32Array, StringArray, StringViewArray,
        new_empty_array,
    };
    use arrow::datatypes::{DataType, Field, Int32Type};
    use futures::StreamExt;
    use novarocks_execution::connector::{SplitQueueKey, SplitQueueRegistry};
    use novarocks_execution::exec::chunk::ChunkSlotSchema;
    use novarocks_execution::exec::node::scan::{BoundScanRanges, ScanExitProof, ScanSource};
    use novarocks_execution::runtime_filter::{
        RuntimeFilterConsumerContract, RuntimeFilterContractViolation, RuntimeFilterSessionRef,
    };
    use novarocks_spi::connector::read_stack::{
        ColumnHandle, CompleteAllDynamicFilter, ConnectorPageStream, ConnectorReadDynamicFilter,
        ConnectorReadRelation, ConnectorReadRelationKind, ConnectorReadSplit, ConnectorSession,
        ConnectorSplit, ConnectorValueType, PageSourceMetrics, adapter::ProviderReadRuntime,
        adapter::ReadRuntimeAdapter, runtime::ConnectorReadAssignment,
    };
    use novarocks_spi::connector::{
        CatalogHandle, CatalogVersion, ConnectorErrorKind, ConnectorInstanceDescriptor,
        ConnectorInstanceId, ConnectorProviderId, ConnectorRangeScope, ConnectorRequestContext,
        ConnectorStopOwner,
    };
    use novarocks_type_contract::FunctionValueType;
    use novarocks_types::{AttemptId, QueryExecutionId, QueryId, SlotId, UniqueId};
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant, SystemTime};

    const NODE: i32 = 17;
    const PAYLOAD: &[u8] = b"\xff\x00";

    #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
    enum Column {
        Id,
        Label,
        Payload,
    }
    impl ColumnHandle for Column {}

    #[derive(Debug)]
    struct Split;
    impl ConnectorSplit for Split {
        fn retained_size_in_bytes(&self) -> u64 {
            std::mem::size_of::<Self>() as u64
        }
    }

    struct ReadRuntime {
        descriptor: ConnectorInstanceDescriptor,
        catalog: CatalogHandle,
    }
    impl ProviderReadRuntime for ReadRuntime {
        type Table = ();
        type Execution = ();
        type Column = Column;
        type Transaction = ();
        type Split = Split;

        fn descriptor(&self) -> &ConnectorInstanceDescriptor {
            &self.descriptor
        }
        fn catalog_handle(&self) -> &CatalogHandle {
            &self.catalog
        }
        fn transaction(&self) {}
    }

    struct NoLiveFilter;
    impl TypedScanLiveDynamicFilterFactory for NoLiveFilter {
        fn build(
            &self,
            _: Option<&RuntimeFilterSessionRef>,
            _: &BTreeMap<u32, RuntimeFilterConsumerContract>,
        ) -> Result<Arc<ConnectorReadDynamicFilter>, RuntimeFilterContractViolation> {
            panic!("a scan without runtime-filter contracts must not request a live filter")
        }
    }

    #[cfg(novarocks_dev_controls)]
    #[derive(Debug, Default)]
    struct FirstChunks(std::sync::Mutex<Vec<String>>);
    #[cfg(novarocks_dev_controls)]
    impl novarocks_execution::runtime::exchange::TestEventObserver for FirstChunks {
        fn is_active(&self) -> bool {
            true
        }

        fn observe(&self, event: &str) {
            use novarocks_failpoint::observation_marker::CONNECTOR_SCAN_FIRST_CHUNK;
            if event.split_ascii_whitespace().next() == Some(CONNECTOR_SCAN_FIRST_CHUNK) {
                self.0.lock().unwrap().push(event.to_owned());
            }
        }
    }

    struct Pages {
        pages: VecDeque<SourcePage>,
        close_release: Option<futures::channel::oneshot::Receiver<()>>,
    }
    impl Stream for Pages {
        type Item = Result<SourcePage, ConnectorError>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.close_release.is_some() {
                return Poll::Ready(Some(Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "the actual reader failed on its first page",
                ))));
            }
            Poll::Ready(self.pages.pop_front().map(Ok))
        }
    }
    impl ConnectorPageStream for Pages {
        fn metrics(&self) -> PageSourceMetrics {
            PageSourceMetrics::default()
        }
        fn memory_usage_bytes(&self) -> u64 {
            0
        }
        fn close(mut self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
            let release = self.close_release.take();
            Box::pin(async move {
                if let Some(release) = release {
                    release.await.expect("test releases the provider close");
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Internal,
                        "the original provider close returned an error",
                    ));
                }
                Ok(())
            })
        }
    }

    fn label(sequence: u64) -> &'static str {
        if sequence == 1 {
            "Brighton Marina"
        } else {
            "Björk Harbour"
        }
    }

    struct Provider {
        adapter: ReadRuntimeAdapter<ReadRuntime>,
        dictionary: bool,
        close_release: std::sync::Mutex<Option<futures::channel::oneshot::Receiver<()>>>,
    }
    impl ConnectorReadPageSourceProvider for Provider {
        fn create_page_stream(
            &self,
            _: &ConnectorSession,
            relation: &ConnectorReadRelation,
            split: &ConnectorReadSplit,
            sequence: u64,
            assignments: &[ConnectorReadAssignment],
            _: &Arc<ConnectorReadDynamicFilter>,
            _: &ConnectorTurn,
        ) -> Result<OwnedConnectorPageStream, ConnectorError> {
            self.adapter.table(relation.table())?;
            self.adapter.split(split)?;
            let columns = assignments
                .iter()
                .map(|assignment| {
                    let column: ArrayRef = match self.adapter.column(assignment.column())? {
                        Column::Id => Arc::new(Int32Array::from(vec![Some(sequence as i32), None])),
                        Column::Label if self.dictionary => Arc::new(
                            DictionaryArray::<Int32Type>::try_new(
                                Int32Array::from(vec![Some(0), None]),
                                Arc::new(StringArray::from(vec![label(sequence)])),
                            )
                            .unwrap(),
                        ),
                        Column::Label => {
                            Arc::new(StringViewArray::from(vec![Some(label(sequence)), None]))
                        }
                        Column::Payload => {
                            Arc::new(BinaryViewArray::from(vec![Some(PAYLOAD), None]))
                        }
                    };
                    Ok(column)
                })
                .collect::<Result<Vec<_>, ConnectorError>>()?;
            let empty = columns
                .iter()
                .map(|column| new_empty_array(column.data_type()))
                .collect();
            let empty_page = SourcePage::try_new(0, empty)?;
            let later = columns.iter().map(|column| column.slice(0, 1)).collect();
            let first_nonempty = SourcePage::try_new(2, columns)?;
            let later_nonempty = SourcePage::try_new(1, later)?;
            Ok(Box::pin(Pages {
                pages: [empty_page, first_nonempty, later_nonempty].into(),
                close_release: self.close_release.lock().unwrap().take(),
            }))
        }
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let memory = novarocks_memory::MemoryAuthority::new(novarocks_memory::AuthorityConfig::new(
        1 << 30,
        3 << 28,
        1 << 28,
    ))
    .unwrap();
    let stream_host = ScanStreamHost::new(
        Default::default(),
        runtime.handle().clone(),
        memory.root().create_lane_shards(),
    );
    let instance = ConnectorInstanceId::try_from_canonical("test.carriers").unwrap();
    let fixture = Arc::new(ReadRuntime {
        catalog: CatalogHandle::new(instance.clone(), CatalogVersion::from_bytes([1; 32])),
        descriptor: ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("fixture").unwrap(),
            instance_id: instance,
        },
    });
    let session =
        ConnectorSession::try_new("q", "u", "UTC", "en_US", SystemTime::UNIX_EPOCH).unwrap();

    use Column::{Id, Label, Payload};
    for (projection, dictionary, fail_before_first_batch) in [
        (&[Label][..], false, false),
        (&[Label][..], true, false),
        (&[Payload, Label, Id][..], false, false),
        (&[Payload, Label, Id][..], true, false),
        (&[Id, Label, Payload][..], false, false),
        (&[Id, Label][..], true, false),
        (&[Label][..], false, true),
    ] {
        let adapter = ReadRuntimeAdapter::new(fixture.clone());
        let relation = adapter
            .relation(
                &session,
                ConnectorReadRelationKind::Table,
                adapter.wrap_table(()),
            )
            .unwrap();
        let mut slots = Vec::new();
        let mut assignments = Vec::new();
        let storage = ValueTypeStorageLifetime::pure();
        for (index, column) in projection.iter().enumerate() {
            let (name, layout, sql_type) = match column {
                Id => ("id", DataType::Int32, ConnectorValueType::Integer),
                Label => ("label", DataType::Utf8View, ConnectorValueType::Varchar),
                Payload => (
                    "payload",
                    DataType::BinaryView,
                    ConnectorValueType::Varbinary,
                ),
            };
            let value = FunctionValueType::new(layout.clone(), true);
            slots.push(
                ChunkSlotSchema::try_new_typed(
                    SlotId::new(index as u32 + 1),
                    Arc::new(Field::new(name, layout, true)),
                    value.typed_binding().clone(),
                    None,
                    storage.clone(),
                )
                .unwrap(),
            );
            assignments.push(
                ConnectorReadAssignment::try_new(name, adapter.wrap_column(*column), sql_type)
                    .unwrap(),
            );
        }
        let output_schema = Arc::new(ChunkSchema::try_new_typed(slots, storage).unwrap());
        let queues = SplitQueueRegistry::new().open_attempt(
            SplitQueueKey::new(
                QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
                UniqueId::new(3, 4),
            ),
            Default::default(),
        );
        queues
            .queue(NODE)
            .offer_splits(
                NODE,
                [1, 2]
                    .map(|sequence| {
                        ReceivedReadSplit::new(sequence, NODE, adapter.wrap_split(Split))
                    })
                    .into(),
                true,
            )
            .unwrap();
        let request = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            ConnectorStopOwner::new().view(),
            1 << 20,
            1 << 22,
        )
        .unwrap()
        .with_execution_source(
            ConnectorRangeScope::for_test(1, 2, 1, 3, 4, NODE).unwrap(),
            ConnectorSourceOperations::for_test(),
        );
        let measurements =
            novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements::default();
        let (release_close, close_release) = futures::channel::oneshot::channel();
        let reader_counts = || {
            let (operators, truncated) = measurements.operator_snapshot();
            assert!(!truncated);
            assert_eq!(operators.len(), 1);
            assert_eq!(operators[0].plan_node_id(), NODE);
            assert_eq!(operators[0].operator().as_str(), "scan");
            assert_eq!(
                operators[0].output_rows(),
                None,
                "the driver owns output positions"
            );
            operators[0]
                .counters()
                .iter()
                .map(|counter| (counter.name().as_str().to_string(), counter.value()))
                .collect::<BTreeMap<_, _>>()
        };
        let assert_readers = |opens, closes| {
            assert_eq!(
                reader_counts(),
                BTreeMap::from([
                    ("readerOpens".to_string(), opens),
                    ("readerCloses".to_string(), closes),
                ])
            );
        };
        #[cfg(novarocks_dev_controls)]
        let first_chunks = Arc::new(FirstChunks::default());
        let source = TypedConnectorScanSource::new(
            TypedConnectorReadDescriptor::new(
                relation,
                assignments,
                Arc::new(CompleteAllDynamicFilter::new(Default::default())),
            ),
            Arc::new(Provider {
                adapter,
                dictionary,
                close_release: std::sync::Mutex::new(
                    fail_before_first_batch.then_some(close_release),
                ),
            }),
            session.clone(),
            request,
            queues,
            NODE,
            output_schema.slot_ids().to_vec(),
            output_schema,
            Arc::new(|| Ok(None)),
            Arc::new(NoLiveFilter),
            #[cfg(novarocks_dev_controls)]
            Some(first_chunks.clone()),
            stream_host.clone(),
        )
        .with_reader_measurement(measurements.scan_reader_measurement(NODE));
        assert_readers(0, 0);
        let op = source.bind(BoundScanRanges::None).unwrap();
        let (mut host, turn) = ConnectorTurnControl::new();
        let tracker = MemTracker::new_root("first provider scan chunk");
        let reports = Arc::new(RuntimeErrorState::default());
        let mut stream = op
            .stream_source()
            .claim(turn.clone(), None, factory(&tracker, reports.clone()))
            .unwrap();
        let observer = stream
            .as_mut()
            .take_exit_observation(reports.clone())
            .unwrap();
        if fail_before_first_batch {
            runtime.block_on(async {
                host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
                assert!(stream.next().await.unwrap().is_err());
                assert_readers(1, 0);
                let mut close = stream.close(reports.clone());
                assert!(futures::poll!(close.as_mut()).is_pending());
                assert_readers(1, 0);
                release_close.send(()).unwrap();
                let (closed, proof) = tokio::join!(close, observer.actual_exit);
                closed.unwrap();
                assert_eq!(proof, ScanExitProof::Exited);
                assert_readers(1, 1);
            });
            continue;
        }
        runtime.block_on(async {
            for sequence in [1_u64, 2] {
                #[cfg(novarocks_dev_controls)]
                let expected_markers = usize::try_from(sequence).unwrap();
                host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
                assert!(stream.next().await.unwrap().unwrap().is_empty());
                #[cfg(novarocks_dev_controls)]
                assert_eq!(first_chunks.0.lock().unwrap().len(), expected_markers - 1);
                host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
                let chunk = stream.next().await.unwrap().unwrap();
                assert_eq!(chunk.len(), 2);
                assert_eq!(chunk.columns().len(), projection.len());
                for (array, column) in chunk.columns().iter().zip(projection) {
                    assert_eq!(array.null_count(), 1);
                    assert!(array.is_null(1));
                    match column {
                        Id => assert_eq!(
                            array
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap()
                                .value(0),
                            sequence as i32,
                        ),
                        Label if dictionary => {
                            let labels = array
                                .as_any()
                                .downcast_ref::<DictionaryArray<Int32Type>>()
                                .unwrap();
                            let values = labels
                                .values()
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap();
                            assert_eq!(
                                values.value(labels.keys().value(0) as usize),
                                label(sequence)
                            );
                        }
                        Label => {
                            let values = array.as_any().downcast_ref::<StringViewArray>().unwrap();
                            assert_eq!(values.value(0), label(sequence));
                        }
                        Payload => {
                            assert_eq!(
                                array
                                    .as_any()
                                    .downcast_ref::<BinaryViewArray>()
                                    .unwrap()
                                    .value(0),
                                PAYLOAD
                            );
                        }
                    }
                }
                host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
                assert_eq!(stream.next().await.unwrap().unwrap().len(), 1);
                #[cfg(novarocks_dev_controls)]
                {
                    let markers = first_chunks.0.lock().unwrap();
                    assert_eq!(markers.len(), expected_markers);
                    let fields = markers[expected_markers - 1]
                        .split_ascii_whitespace()
                        .skip(1)
                        .map(|field| field.split_once('=').unwrap())
                        .collect::<BTreeMap<_, _>>();
                    assert_eq!(fields.len(), 4);
                    assert_eq!(fields["provider"], "fixture");
                    assert_eq!(fields["plan_node"].parse::<i32>().unwrap(), NODE);
                    assert_eq!(
                        fields["scheduled_split_sequence_id"]
                            .parse::<u64>()
                            .unwrap(),
                        sequence
                    );
                    assert_eq!(fields["rows"], "2");
                }
            }
            host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
            assert!(stream.next().await.is_none());
            let (closed, proof) = tokio::join!(stream.close(reports.clone()), observer.actual_exit);
            assert_eq!(proof, ScanExitProof::Exited);
            closed.unwrap();
            assert_readers(2, 2);
        });
        assert!(reports.error().is_none());
    }
}
