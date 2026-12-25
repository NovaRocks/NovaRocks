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

//! Splits and several targets behind one port. Each test decides which
//! receipts and which queue snapshots the coordinator sees.
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::query_execution::connector_domain::{MeasuredSplit, SplitUpdateSource};
use crate::query_execution::split_assignment::{
    AcceptedPlanNode, AssignmentTarget, RoundSplitSource, ScanNodeKey, SplitAssignmentStop,
    SupervisedSplitSource, TargetProgress, TaskUpdateOutcome, TaskUpdateTicket,
    TaskUpdateTransport, TaskUpdateTransportError, installed_test_progress,
};
use novarocks_connector_api::connector::{
    self as spi, ConnectorReadWireEncoder, read_stack as read,
};
use novarocks_execution_types::{PlanNodeId, SplitOffer, SplitProgress, TaskIdentity};
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

pub(crate) const MIB: u64 = 1 << 20;
pub(crate) const STANDARD: u64 = 100;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Column;
impl read::ColumnHandle for Column {}
#[derive(Debug)]
struct Unit {
    weight: u64,
    bytes: u64,
}
impl read::ConnectorSplit for Unit {
    fn split_weight(&self) -> read::SplitWeight {
        read::SplitWeight::try_from_raw(self.weight).unwrap()
    }
    fn retained_size_in_bytes(&self) -> u64 {
        self.bytes
    }
}
struct Connector {
    binding: novarocks_connector_types::ConnectorReadBinding,
}
impl read::adapter::TypedConnectorReadRuntime for Connector {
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
struct Encoder {
    payload: novarocks_connector_types::ConnectorEncodedPayload,
    calls: AtomicUsize,
    /// Calls past this many fail.
    accepts: AtomicUsize,
}
impl spi::ConnectorReadWireEncoder for Encoder {
    fn owner(&self) -> &str {
        "original-nonempty-split"
    }
    fn encode_relation_payload(
        &self,
        _: &read::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a relation")
    }
    fn encode_column_payload(
        &self,
        _: &read::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a column")
    }
    fn encode_transaction_payload(
        &self,
        _: &read::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("this delivery component never encodes a transaction")
    }
    fn encode_split_payload(
        &self,
        _: &read::ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        if self.calls.fetch_add(1, Ordering::SeqCst) >= self.accepts.load(Ordering::SeqCst) {
            return Err(novarocks_connector_types::ConnectorCodecError::new(
                novarocks_connector_types::ConnectorFieldPath::root("split"),
                novarocks_connector_types::ConnectorCodecErrorKind::InvalidValue,
                "the fixture refuses this split",
            ));
        }
        Ok(novarocks_connector_types::ConnectorReadSplitPayload::new(
            novarocks_connector_types::ConnectorReadSplitCategory::SystemRelation,
            self.payload.clone(),
        ))
    }
}

/// Splits are told apart by their retained size, which the wire carries.
pub(crate) struct Splits {
    encoder: Arc<Encoder>,
    adapter: read::adapter::ReadRuntimeAdapter<Connector>,
}

impl Splits {
    /// Every split encodes to about `body` bytes.
    pub(crate) fn new(body: usize) -> Self {
        let name = novarocks_connector_types::ConnectorName::parse("original-nonempty").unwrap();
        let catalog = novarocks_connector_types::CatalogHandle::new(
            novarocks_connector_types::CatalogName::parse("original.nonempty").unwrap(),
            novarocks_connector_types::CatalogVersion::from_bytes([0x29; 32]),
        );
        let payload = novarocks_connector_types::ConnectorEncodedPayload::new(
            novarocks_connector_types::ConnectorEnvelopeHeader::new(
                name.clone(),
                catalog.clone(),
                novarocks_connector_types::ConnectorCodecCategory::ReadSplit,
            ),
            vec![0x42; body].into(),
        );
        Self {
            encoder: Arc::new(Encoder {
                payload,
                calls: AtomicUsize::new(0),
                accepts: AtomicUsize::new(usize::MAX),
            }),
            adapter: read::adapter::ReadRuntimeAdapter::new(Arc::new(Connector {
                binding: novarocks_connector_types::ConnectorReadBinding::new(catalog, name),
            })),
        }
    }

    pub(crate) fn split(&self, weight: u64, bytes: u64) -> read::ConnectorReadSplit {
        self.adapter.wrap_split(Unit { weight, bytes })
    }

    pub(crate) fn measured(&self, weight: u64, bytes: u64) -> MeasuredSplit {
        MeasuredSplit::measure(self.split(weight, bytes), &*self.encoder).unwrap()
    }

    pub(crate) fn encoder(&self) -> Arc<dyn ConnectorReadWireEncoder> {
        self.encoder.clone()
    }

    /// Makes every encoding after the first `calls` fail.
    pub(crate) fn accept_only(&self, calls: usize) {
        self.encoder.accepts.store(calls, Ordering::SeqCst);
    }

    /// How many splits this encoder has encoded, measurements included.
    pub(crate) fn encodings(&self) -> usize {
        self.encoder.calls.load(Ordering::SeqCst)
    }
}

/// The terminal marker of one scan on one task.
pub(crate) fn seal(task: TaskIdentity, node: i32) -> Arc<SplitUpdateSource> {
    let node = PlanNodeId::new(node).unwrap();
    let wire = novarocks_proto::connector_read::SplitAssignment {
        plan_node_id: node.get(),
        splits: Vec::new(),
        no_more_splits: true,
    };
    Arc::new(SplitUpdateSource::new(
        task,
        node,
        SplitOffer::Seal,
        Vec::new(),
        prost::Message::encoded_len(&wire),
        Splits::new(0).encoder(),
    ))
}

pub(crate) enum Answer {
    NoDemand,
    Reject,
    Malformed,
    Finished,
}

/// One update as the target received it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Sent {
    pub(crate) node: i32,
    pub(crate) sequences: Vec<u64>,
    pub(crate) sizes: Vec<u64>,
    pub(crate) sealed: bool,
}

#[derive(Default)]
struct PortState {
    sent: Vec<(usize, Sent)>,
    held: BTreeSet<usize>,
    answers: BTreeMap<usize, Answer>,
    progress: BTreeMap<usize, TargetProgress>,
}

pub(crate) struct Port(Mutex<PortState>);

impl TaskUpdateTransport for Port {
    fn progress(&self, target: &AssignmentTarget, _: i32) -> Option<TargetProgress> {
        self.0
            .lock()
            .unwrap()
            .progress
            .get(&target.worker_index)
            .cloned()
    }

    fn begin(
        &self,
        _: QueryExecutionId,
        to: &AssignmentTarget,
        request: &Arc<SplitUpdateSource>,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        let wire = request.wire();
        assert_eq!(prost::Message::encoded_len(&wire), request.encoded_len());
        let mut state = self.0.lock().unwrap();
        state.sent.push((
            to.worker_index,
            Sent {
                node: wire.plan_node_id,
                sequences: wire.splits.iter().map(|s| s.sequence_id).collect(),
                sizes: wire
                    .splits
                    .iter()
                    .map(|s| s.split.as_ref().unwrap().retained_size_in_bytes)
                    .collect(),
                sealed: wire.no_more_splits,
            },
        ));
        Ok(TaskUpdateTicket(state.sent.len() as u64 - 1))
    }

    fn poll(
        &self,
        ticket: TaskUpdateTicket,
        _: &SplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        let mut state = self.0.lock().unwrap();
        let (target, sent) = state.sent[ticket.0 as usize].clone();
        if state.held.contains(&target) {
            return None;
        }
        let accepted = |no_demand| {
            Ok(TaskUpdateOutcome::Accepted(AcceptedPlanNode {
                plan_node_id: sent.node,
                accepted_through_sequence: sent.sequences.last().copied().unwrap_or(0),
                no_more_splits: sent.sealed,
                no_demand,
            }))
        };
        Some(match state.answers.remove(&target) {
            None => accepted(false),
            Some(Answer::NoDemand) => accepted(true),
            Some(Answer::Reject) => Ok(TaskUpdateOutcome::Rejected {
                reason: "split_sequence_gap".into(),
                detail: "expected 1, received 2".into(),
            }),
            Some(Answer::Malformed) => Err(TaskUpdateTransportError::fatal(
                "malformed original acknowledgement",
            )),
            Some(Answer::Finished) => Ok(TaskUpdateOutcome::DestinationFinished {
                detail: "task already finished".into(),
            }),
        })
    }
}

impl Port {
    /// Installed targets with empty queues for these scans.
    pub(crate) fn installed(targets: usize, scans: &[i32], operation_limit: usize) -> Arc<Self> {
        let port = Self(Mutex::default());
        for target in 0..targets {
            let mut progress = installed_test_progress(scans[0]).unwrap();
            progress.operation_limit = operation_limit;
            progress.queues = scans
                .iter()
                .map(|node| installed_test_progress(*node).unwrap().queues[0])
                .collect();
            port.install(target, progress);
        }
        Arc::new(port)
    }

    pub(crate) fn hold(&self, target: usize) {
        self.0.lock().unwrap().held.insert(target);
    }

    pub(crate) fn release(&self, target: usize) {
        self.0.lock().unwrap().held.remove(&target);
    }

    pub(crate) fn answer(&self, target: usize, answer: Answer) {
        self.0.lock().unwrap().answers.insert(target, answer);
    }

    pub(crate) fn uninstall(&self, target: usize) -> TargetProgress {
        let mut state = self.0.lock().unwrap();
        state.progress.remove(&target).expect("installed target")
    }

    pub(crate) fn install(&self, target: usize, progress: TargetProgress) {
        self.0.lock().unwrap().progress.insert(target, progress);
    }

    pub(crate) fn change(&self, target: usize, f: impl FnOnce(&mut TargetProgress)) {
        f(self
            .0
            .lock()
            .unwrap()
            .progress
            .get_mut(&target)
            .expect("installed target"));
    }

    pub(crate) fn queue(&self, target: usize, node: i32, f: impl FnOnce(&mut SplitProgress)) {
        self.change(target, |progress| {
            let queue = Arc::make_mut(&mut progress.queues)
                .iter_mut()
                .find(|queue| queue.plan_node_id.get() == node)
                .unwrap();
            f(queue);
        });
    }

    /// The target reports everything through `sequence` received and dequeued.
    pub(crate) fn dequeue(&self, target: usize, node: i32, sequence: u64) {
        self.queue(target, node, |queue| {
            queue.received_through = queue.received_through.max(Some(sequence));
            queue.dequeued_through = Some(sequence);
        });
    }

    pub(crate) fn sent(&self, target: usize) -> Vec<Sent> {
        self.0
            .lock()
            .unwrap()
            .sent
            .iter()
            .filter(|(to, _)| *to == target)
            .map(|(_, sent)| sent.clone())
            .collect()
    }

    /// The sizes this target received for one scan, in order.
    pub(crate) fn received(&self, target: usize, node: i32) -> Vec<u64> {
        self.sent(target)
            .into_iter()
            .filter(|sent| sent.node == node)
            .flat_map(|sent| sent.sizes)
            .collect()
    }
}

/// Hands out its batches in order. The last one is final.
pub(crate) struct Batches {
    pub(crate) batches: VecDeque<Vec<read::ConnectorReadSplit>>,
    pub(crate) fetches: Arc<AtomicUsize>,
    pub(crate) closes: Arc<AtomicUsize>,
}

impl read::ConnectorSplitSource for Batches {
    fn next_batch(
        &mut self,
        _: usize,
        _: &read::ConnectorReadDynamicFilterSnapshot,
    ) -> Result<
        read::ConnectorSplitBatch<read::ConnectorReadSplit>,
        novarocks_connector_types::ConnectorError,
    > {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        let batch = self.batches.pop_front().expect("fetched past the end");
        Ok(read::ConnectorSplitBatch::new(
            batch,
            self.batches.is_empty(),
        ))
    }
    fn is_finished(&self) -> bool {
        self.batches.is_empty()
    }
    fn close(&mut self) -> Result<(), novarocks_connector_types::ConnectorError> {
        self.closes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

pub(crate) fn sent(node: i32, sequences: &[u64], sizes: &[u64], sealed: bool) -> Sent {
    Sent {
        node,
        sequences: sequences.to_vec(),
        sizes: sizes.to_vec(),
        sealed,
    }
}

/// A scan source that asks for no initial filter wait.
pub(crate) fn round_source(
    execution: QueryExecutionId,
    scan: ScanNodeKey,
    source: Box<dyn read::ConnectorSplitSource>,
    encoder: Arc<dyn ConnectorReadWireEncoder>,
) -> RoundSplitSource {
    RoundSplitSource {
        scan,
        source: SupervisedSplitSource::fixture(source),
        encoder,
        feedback: Arc::new(
            crate::runtime_filter::feedback::RuntimeFilterFeedbackState::new(
                execution,
                Default::default(),
            )
            .unwrap(),
        ),
        feedback_bindings: Vec::new(),
        initial_wait_initialized: true,
        initial_wait_deadline: None,
        _backing: None,
    }
}
