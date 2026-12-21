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

//! Inspect the per-target split and final marker before any wire encoding.
use super::*;

#[test]
fn one_connector_unit_is_delivered_once_and_all_three_tasks_receive_eos() {
    deliver_held_unit(false, None);
}

#[test]
fn closing_one_queue_keeps_other_targets_of_the_same_source_live() {
    deliver_held_unit(false, Some(0));
}

#[test]
fn a_pending_close_allows_other_delivery_and_a_failure_discards_the_held_unit() {
    deliver_held_unit(true, None);
}

fn deliver_held_unit(fail_close: bool, closed_target: Option<usize>) {
    use novarocks_connector_api::connector as spi;
    use spi::ConnectorReadWireEncoder;
    use spi::read_stack::adapter::{ReadRuntimeAdapter, TypedConnectorReadRuntime};
    use spi::read_stack::{ColumnHandle, ConnectorSplit};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    #[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
    struct Column;
    impl ColumnHandle for Column {}
    #[derive(Debug)]
    struct Unit;
    impl ConnectorSplit for Unit {
        fn retained_size_in_bytes(&self) -> u64 {
            0
        }
    }
    struct Connector {
        binding: novarocks_connector_types::ConnectorReadBinding,
    }
    impl TypedConnectorReadRuntime for Connector {
        type Table = ();
        type Execution = ();
        type Column = Column;
        type Transaction = ();
        type Split = Unit;
        fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
            &self.binding
        }
        fn transaction(&self) -> Self::Transaction {}
    }
    struct UnitSource {
        split: Option<ConnectorReadSplit>,
        calls: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
        entered: Option<mpsc::Sender<()>>,
        release: tokio::sync::oneshot::Receiver<bool>,
    }
    impl ConnectorSplitSource for UnitSource {
        fn next_batch(
            &mut self,
            max_size: usize,
            _: &ConnectorReadDynamicFilterSnapshot,
        ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
            assert!(max_size > 0);
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(ConnectorSplitBatch::new(
                self.split.take().into_iter().collect(),
                true,
            ))
        }
        fn is_finished(&self) -> bool {
            self.split.is_none()
        }
        fn close(&mut self) -> Result<(), ConnectorError> {
            panic!("drive the pending-capable close")
        }
        fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            match std::pin::Pin::new(&mut self.release).poll(cx) {
                Poll::Pending => {
                    if let Some(entered) = self.entered.take() {
                        self.closes.fetch_add(1, Ordering::SeqCst);
                        entered.send(()).unwrap();
                    }
                    Poll::Pending
                }
                Poll::Ready(Ok(false)) => Poll::Ready(Ok(())),
                Poll::Ready(_) => Poll::Ready(Err(ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Unavailable,
                    "source close failed",
                ))),
            }
        }
    }
    struct Encoder {
        payload: novarocks_connector_types::ConnectorEncodedPayload,
    }
    impl ConnectorReadWireEncoder for Encoder {
        fn owner(&self) -> &str {
            "single-unit-delivery-test"
        }
        fn encode_relation_payload(
            &self,
            value: &spi::read_stack::ConnectorReadRelation,
        ) -> Result<
            novarocks_connector_types::ConnectorReadRelationPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            CleanupTestEncoder.encode_relation_payload(value)
        }
        fn encode_column_payload(
            &self,
            value: &spi::read_stack::ConnectorReadColumnHandle,
        ) -> Result<
            novarocks_connector_types::ConnectorEncodedPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            CleanupTestEncoder.encode_column_payload(value)
        }
        fn encode_transaction_payload(
            &self,
            value: &spi::read_stack::ConnectorReadTransactionHandle,
        ) -> Result<
            novarocks_connector_types::ConnectorEncodedPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            CleanupTestEncoder.encode_transaction_payload(value)
        }
        fn encode_split_payload(
            &self,
            _: &ConnectorReadSplit,
        ) -> Result<
            novarocks_connector_types::ConnectorReadSplitPayload,
            novarocks_connector_types::ConnectorCodecError,
        > {
            Ok(novarocks_connector_types::ConnectorReadSplitPayload::new(
                novarocks_connector_types::ConnectorReadSplitCategory::SystemRelation,
                self.payload.clone(),
            ))
        }
    }
    let selected_catalog_name =
        novarocks_connector_types::CatalogName::parse("single.unit").unwrap();
    let descriptor = novarocks_connector_types::CatalogConnectorBinding {
        connector_name: novarocks_connector_types::ConnectorName::parse("single-unit-test")
            .unwrap(),
        catalog_name: selected_catalog_name.clone(),
    };
    let catalog = novarocks_connector_types::CatalogHandle::new(
        selected_catalog_name,
        novarocks_connector_types::CatalogVersion::from_bytes([11; 32]),
    );
    let payload = novarocks_connector_types::ConnectorEncodedPayload::new(
        novarocks_connector_types::ConnectorEnvelopeHeader::new(
            descriptor.connector_name.clone(),
            catalog.clone(),
            novarocks_connector_types::ConnectorCodecCategory::ReadSplit,
        ),
        vec![42u8].into(),
    );
    let adapter = ReadRuntimeAdapter::new(Arc::new(Connector {
        binding: novarocks_connector_types::ConnectorReadBinding::new(
            catalog,
            descriptor.connector_name,
        ),
    }));
    let calls = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let (entered, pending) = mpsc::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    let execution =
        QueryExecutionId::new(QueryId::new(17, 19), AttemptId::new(1).unwrap()).unwrap();
    let scan = ScanNodeKey::new(1_u32, 7);
    let sibling = ScanNodeKey::new(1_u32, 8);
    let source = RoundSplitSource {
        scan,
        source: SupervisedSplitSource::fixture(Box::new(UnitSource {
            split: Some(adapter.wrap_split(Unit)),
            calls: calls.clone(),
            closes: closes.clone(),
            entered: Some(entered),
            release: gate,
        })),
        encoder: Arc::new(Encoder { payload }),
        feedback: Arc::new(RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap()),
        feedback_bindings: Vec::new(),
        initial_wait_initialized: true,
        initial_wait_deadline: None,
        _backing: None,
    };
    let transport = Arc::new(AcknowledgedSplitUpdates {
        closed_queue: closed_target.map(|worker| (worker, scan.plan_node_id())),
        ..Default::default()
    });
    let targets: Vec<_> = (0..3)
        .map(|worker_index| AssignmentTarget {
            worker_index,
            task_key: novarocks_cluster_types::UniqueId::new(17, 20 + worker_index as i64),
        })
        .collect();
    let mut round = RoundSplitAssignment::new(
        execution,
        transport.clone(),
        BTreeMap::from([(sibling, vec![targets[0].clone()]), (scan, targets)]),
        4,
        vec![source],
        TaskUpdateRetryPolicy::default(),
        Duration::ZERO,
    );
    round.install_deferred_encoder(sibling, Arc::new(CleanupTestEncoder));
    let RoundSplitEnumeration::Ready(request) = round
        .enumerate_with_wake(Some(std::task::Waker::noop()))
        .unwrap()
    else {
        panic!("the unit must be ready");
    };
    let job = std::thread::spawn(move || RoundSplitAssignment::enumerate_source(*request));
    pending
        .recv_timeout(Duration::from_secs(2))
        .expect("first poll_close");
    assert!(transport.requests.lock().unwrap().is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // A deferred sibling sharing a task can seal while the source owns its
    // final nonempty batch. The sibling needs no connector open.
    round.deliver_empty_scope(sibling).unwrap();
    while round.delivery_in_progress() {
        assert!(round.drive_delivery().unwrap());
    }
    assert_eq!(
        transport.requests.lock().unwrap().as_slice(),
        &[(0, 0, true, 0, 8)]
    );
    assert!(!job.is_finished());
    release.send(fail_close).unwrap();
    let result = round.adopt_enumeration(job.join().unwrap());
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    if fail_close {
        assert!(
            matches!(result, Err(SplitAssignmentSchedulerError::SourceClose {scan: failed, ..}) if failed == scan)
        );
        assert!(!round.delivery_in_progress());
        round.close_with_profile().unwrap();
        assert_eq!(transport.requests.lock().unwrap().len(), 1);
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        return;
    }
    let (key, batch) = result.unwrap().unwrap();
    assert_eq!(key, scan);
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
    round.deliver(key, batch).unwrap();
    // The same source cannot be polled again before delivery. Its
    // capacity wait has no timer when there is no outstanding request.
    assert!(matches!(
        round.enumerate_once().unwrap(),
        RoundSplitEnumeration::WaitingForSource
    ));
    assert!(round.next_delivery_wake_at().is_none());
    for _ in 0..32 {
        if !round.delivery_in_progress() {
            break;
        }
        round.drive_delivery().unwrap();
    }
    assert!(!round.delivery_in_progress());
    let observed = transport.requests.lock().unwrap();
    let requests = &observed[1..];
    assert_eq!(requests.len(), 3 - usize::from(closed_target.is_some()));
    assert!(requests.iter().all(|request| request.4 == 7));
    assert_eq!(
        requests
            .iter()
            .map(|r| r.0)
            .collect::<std::collections::BTreeSet<_>>(),
        (0..3)
            .filter(|worker| Some(*worker) != closed_target)
            .collect::<std::collections::BTreeSet<_>>()
    );
    assert_eq!(requests.iter().map(|r| r.1).sum::<usize>(), 1);
    assert_eq!(requests.iter().filter(|r| r.1 == 1).count(), 1);
    assert!(requests.iter().all(|r| r.2));
    drop(observed);
    assert!(matches!(
        round.enumerate_once().unwrap(),
        RoundSplitEnumeration::Finished
    ));
    round.close_with_profile().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
}
