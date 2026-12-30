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
use novarocks_execution::runtime::{layout_probe::LayoutProbe, runtime_state::RuntimeErrorState};
use novarocks_scalar_types::ValueTypeStorageLifetime;

#[test]
fn runtime_stream_requires_the_actual_task_source_before_construction() {
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    use novarocks_resource_api::stop::StopSource;
    let request = ConnectorRequestContext::try_new(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
        StopSource::new().view(),
        novarocks_connector_types::OperationIdentity::Statement(
            novarocks_connector_types::ConnectorIdentity::new(
                "alice",
                vec!["sales".into(), "staff".into()],
            )
            .unwrap(),
        ),
    )
    .unwrap();
    let failure = match require_scan_binding(&request) {
        Err(failure) => failure,
        Ok(_) => panic!("planning-only context must not authorize a runtime stream"),
    };
    let expected = super::super::ConnectorScanBindingFailure::MissingExecutionSource;
    assert_eq!(
        failure.failure_fact(),
        novarocks_execution_types::failure::FailureFact::new(
            FailureClass::Invariant,
            novarocks_execution_types::failure::FailureReason::new(
                novarocks_execution_types::failure::domain::WORKER,
                std::num::NonZeroU16::new(14).unwrap(),
            ),
        )
    );
    assert_eq!(failure.failure_fact(), expected.failure_fact());
    assert_eq!(failure.to_string(), expected.to_string());
    assert!(
        matches!(failure.cause(), ExecutionFailureCause::Domain(source)
        if source.downcast_ref::<super::super::ConnectorScanBindingFailure>().is_some())
    );
    let scope = novarocks_connector_types::ConnectorRangeScope::for_test(1, 2, 1, 3, 4, 7).unwrap();
    let request = request.with_execution_source(
        novarocks_connector_api::connector::ConnectorScanBinding::for_test(scope),
    );
    require_scan_binding(&request).unwrap();
    assert_eq!(request.range_scope(), Some(scope));
}

struct StreamStorage {
    _storage: ValueTypeStorageLifetime,
    initialized: [u8; 256],
}
fn declared_schema() -> ChunkSchema {
    ChunkSchema::try_new_typed(vec![], ValueTypeStorageLifetime::pure()).unwrap()
}
fn factory(
    tracker: &Arc<LayoutProbe>,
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
    let tracker = LayoutProbe::new("actual claim Box");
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
    let tracker = LayoutProbe::new("claim constructor admission");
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
    tracker.reject_above(initial + requests - 1);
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
fn first_nonempty_scan_chunk_keeps_connector_byte_carriers() {
    use crate::connector_scan_filter::ConnectorScanLiveDynamicFilterFactory;
    use crate::connector_scan_source::ConnectorScanSource;
    use crate::{ConnectorReadDescriptor, ScanStreamHost};
    use arrow::array::{
        ArrayRef, BinaryViewArray, DictionaryArray, Int32Array, StringArray, StringViewArray,
        new_empty_array,
    };
    use arrow::datatypes::{DataType, Field, Int32Type};
    use futures::StreamExt;
    use novarocks_cluster_types::UniqueId;
    use novarocks_connector_api::connector::ConnectorRequestContext;
    use novarocks_connector_api::connector::read_stack::adapter::{
        ReadRuntimeAdapter, TypedConnectorReadRuntime,
    };
    use novarocks_connector_api::connector::read_stack::runtime::ConnectorReadAssignment;
    use novarocks_connector_api::connector::read_stack::{
        ColumnHandle, CompleteAllDynamicFilter, ConnectorPageStream, ConnectorReadDynamicFilter,
        ConnectorReadRelation, ConnectorReadSplit, ConnectorSession, ConnectorSplit,
        PageSourceMetrics,
    };
    use novarocks_connector_types::ConnectorReadRelationKind;
    use novarocks_connector_types::ConnectorValueType;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorErrorKind, ConnectorName,
        ConnectorRangeScope,
    };
    use novarocks_execution::connector::{SplitQueueKey, SplitQueueRegistry};
    use novarocks_execution::exec::chunk::ChunkSlotSchema;
    use novarocks_execution::exec::node::scan::ScanSource;
    use novarocks_execution::exec::pipeline::driver_step::ConnectorTurnControl;
    use novarocks_execution::runtime_filter::{
        RuntimeFilterConsumerContract, RuntimeFilterContractViolation, RuntimeFilterSessionRef,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_local_program::SlotId;
    use novarocks_resource_api::stop::StopSource;
    use novarocks_scalar_types::FunctionValueType;
    use std::collections::{BTreeMap, VecDeque};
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
        binding: novarocks_connector_types::ConnectorReadBinding,
    }
    impl TypedConnectorReadRuntime for ReadRuntime {
        type Table = ();
        type Execution = ();
        type Column = Column;
        type Transaction = ();
        type Split = Split;

        fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
            &self.binding
        }
        fn transaction(&self) {}
    }

    struct NoLiveFilter;
    impl ConnectorScanLiveDynamicFilterFactory for NoLiveFilter {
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
            use novarocks_observation_markers::CONNECTOR_SCAN_FIRST_CHUNK;
            if event.split_ascii_whitespace().next() == Some(CONNECTOR_SCAN_FIRST_CHUNK) {
                self.0.lock().unwrap().push(event.to_owned());
            }
        }
    }

    struct Pages {
        pages: VecDeque<SourcePage>,
        close_release: Option<futures::channel::oneshot::Receiver<()>>,
        first_page_requested: bool,
        delivered: u64,
    }
    impl Stream for Pages {
        type Item = Result<SourcePage, ConnectorError>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if !std::mem::replace(&mut self.first_page_requested, true) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if self.close_release.is_some() {
                return Poll::Ready(Some(Err(ConnectorError::new(
                    ConnectorErrorKind::CorruptData,
                    "the actual reader failed on its first page",
                ))));
            }
            let page = self.pages.pop_front();
            self.delivered += page.as_ref().map_or(0, |page| page.position_count() as u64);
            Poll::Ready(page.map(Ok))
        }
    }
    impl ConnectorPageStream for Pages {
        fn metrics(&self) -> PageSourceMetrics {
            // Rows a source dropped itself are known before any page, also
            // when the first page fails.
            PageSourceMetrics {
                completed_positions: 10 + self.delivered,
                read_time_nanos: 100 + self.delivered,
                ..Default::default()
            }
        }
        fn memory_usage_bytes(&self) -> u64 {
            0
        }
        fn close(mut self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
            let release = self.close_release.take();
            Box::pin(async move {
                tokio::task::yield_now().await;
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

    struct Connector {
        adapter: ReadRuntimeAdapter<ReadRuntime>,
        dictionary: bool,
        close_release: std::sync::Mutex<Option<futures::channel::oneshot::Receiver<()>>>,
    }
    impl ConnectorPageSourceProvider for Connector {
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
                first_page_requested: false,
                delivered: 0,
            }))
        }
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let memory = novarocks_memory::LocalMemoryManager::for_coordinator(1 << 30);
    let stream_host = ScanStreamHost::for_test(
        Default::default(),
        runtime.handle().clone(),
        memory.create_service_observation(),
    );
    let selected_catalog_name = CatalogName::try_from_canonical("test.carriers").unwrap();
    let fixture = Arc::new(ReadRuntime {
        binding: novarocks_connector_types::ConnectorReadBinding::new(
            CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([1; 32])),
            ConnectorName::parse("fixture").unwrap(),
        ),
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
            [NODE],
        );
        queues
            .queue(NODE)
            .unwrap()
            .offer_splits(
                NODE,
                [1, 2]
                    .map(|sequence| {
                        ReceivedReadSplit::new(sequence, NODE, adapter.wrap_split(Split))
                    })
                    .into(),
                false,
            )
            .unwrap();
        let split_queue = queues.queue(NODE).unwrap();
        let input = novarocks_connector_api::connector::ConnectorIoBytes::default();
        let request = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            StopSource::new().view(),
            novarocks_connector_types::OperationIdentity::Statement(
                novarocks_connector_types::ConnectorIdentity::new(
                    "alice",
                    vec!["sales".into(), "staff".into()],
                )
                .unwrap(),
            ),
        )
        .unwrap()
        .with_physical_read_bytes(input.child())
        .with_execution_source(
            novarocks_connector_api::connector::ConnectorScanBinding::for_test(
                ConnectorRangeScope::for_test(1, 2, 1, 3, 4, NODE).unwrap(),
            ),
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
                    ("bytesReadExternally".to_string(), 0),
                    ("bytesReadFromCache".to_string(), 0),
                    ("readerOpens".to_string(), opens),
                    ("readerCloses".to_string(), closes),
                ])
            );
        };
        #[cfg(novarocks_dev_controls)]
        let first_chunks = Arc::new(FirstChunks::default());
        let source = ConnectorScanSource::new(
            ConnectorReadDescriptor::new(
                relation,
                assignments,
                Arc::new(CompleteAllDynamicFilter::new(Default::default())),
            ),
            Arc::new(Connector {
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
        let op = source.bind().unwrap();
        let (mut host, turn) = ConnectorTurnControl::new();
        let tracker = LayoutProbe::new("first provider scan chunk");
        let reports = Arc::new(RuntimeErrorState::default());
        let mut stream = op
            .stream_source()
            .claim(
                turn.clone(),
                None,
                factory(&tracker, reports.clone()),
                reports.clone(),
            )
            .unwrap();
        if fail_before_first_batch {
            runtime.block_on(async {
                host.begin(Instant::now() + Duration::from_secs(3600));
                assert!(stream.next().await.unwrap().is_err());
                assert_readers(1, 0);
                let mut close = stream.close();
                assert!(futures::poll!(close.as_mut()).is_pending());
                assert_readers(1, 0);
                release_close.send(()).unwrap();
                let error = close.await.expect_err("the provider close failed");
                let ExecutionFailureCause::Connector(cause) = error.cause() else {
                    panic!("the original close error remains typed");
                };
                assert_eq!(cause.operation(), ConnectorOperation::CloseReader);
                assert_eq!(cause.cause().kind(), ConnectorErrorKind::Internal);
                assert_readers(1, 1);
            });
            assert_eq!((input.rows(), input.read_nanos()), (Some(10), Some(100)));
            continue;
        }
        runtime.block_on(async {
            for sequence in [1_u64, 2] {
                #[cfg(novarocks_dev_controls)]
                let expected_markers = usize::try_from(sequence).unwrap();
                host.begin(Instant::now() + Duration::from_secs(3600));
                if sequence == 2 {
                    for step in ["the first split is closing", "the splits are switching"] {
                        assert!(futures::poll!(stream.next()).is_pending());
                        assert!(!stream.reads_current_page(), "{step}");
                    }
                }
                assert!(futures::poll!(stream.next()).is_pending());
                assert!(stream.reads_current_page());
                assert!(stream.next().await.unwrap().unwrap().is_empty());
                #[cfg(novarocks_dev_controls)]
                assert_eq!(first_chunks.0.lock().unwrap().len(), expected_markers - 1);
                host.begin(Instant::now() + Duration::from_secs(3600));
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
                host.begin(Instant::now() + Duration::from_secs(3600));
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
                    assert_eq!(fields["connector_name"], "fixture");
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
            host.begin(Instant::now() + Duration::from_secs(3600));
            for waiting_for in [
                "the last split to close",
                "its turn to switch",
                "another split",
            ] {
                assert!(futures::poll!(stream.next()).is_pending());
                assert!(!stream.reads_current_page(), "{waiting_for}");
            }
            split_queue.offer_splits(NODE, Vec::new(), true).unwrap();
            assert!(stream.next().await.is_none());
            stream.close().await.unwrap();
            assert_readers(2, 2);
        });
        assert!(reports.error().is_none());
        // Each split starts from its own zero and none is counted twice.
        assert_eq!((input.rows(), input.read_nanos()), (Some(26), Some(206)));
        assert_eq!(input.snapshot(), Some(0));
    }
}
