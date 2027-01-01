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

//! Splits, the sources that hand them out, and targets that receive them.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::fixtures::recipe::HoldGate;
use novarocks_connector_api::connector::{
    self as spi, ConnectorReadWireEncoder, read_stack as read,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_coordination::runtime_filter::declaration::{
    CoordinatorRuntimeFilterFeedbackChannel, CoordinatorRuntimeFilterFeedbackDeclaration,
    CoordinatorRuntimeFilterFeedbackPublisherOwner, CoordinatorRuntimeFilterFeedbackPublisherSlot,
    CoordinatorRuntimeFilterFeedbackScanBinding,
};
use novarocks_coordination::split::ScanNodeKey;
use novarocks_coordination::split::{MeasuredSplit, SplitUpdateSource};
use novarocks_execution_types::{PlanNodeId, SplitOffer, TaskIdentity};
use novarocks_query::filter::feedback::RuntimeFilterFeedbackState;
use novarocks_query::preparation::scan_source::OwnedSource;
use novarocks_rpc_codec::lifecycle::QueryExecutionId;

pub(crate) const MIB: u64 = 1 << 20;
pub(crate) const STANDARD: u64 = 100;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Column;
impl read::ColumnHandle for Column {}
#[derive(Debug)]
struct Unit {
    affinity: Option<&'static str>,
    weight: u64,
    bytes: u64,
}
impl read::ConnectorSplit for Unit {
    fn affinity_key(&self) -> Option<&str> {
        self.affinity
    }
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
        self.adapter.wrap_split(Unit {
            weight,
            bytes,
            affinity: None,
        })
    }

    pub(crate) fn keyed(&self, key: &'static str, weight: u64, bytes: u64) -> MeasuredSplit {
        novarocks_coordination::split::SplitCodec::measure(
            &novarocks_coordinator_rpc::split::SplitEncoding,
            self.adapter.wrap_split(Unit {
                weight,
                bytes,
                affinity: Some(key),
            }),
            &*self.encoder,
        )
        .unwrap()
    }

    pub(crate) fn measured(&self, weight: u64, bytes: u64) -> MeasuredSplit {
        novarocks_coordination::split::SplitCodec::measure(
            &novarocks_coordinator_rpc::split::SplitEncoding,
            self.split(weight, bytes),
            &*self.encoder,
        )
        .unwrap()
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
        &novarocks_coordinator_rpc::split::SplitEncoding,
        task,
        node,
        SplitOffer::Seal,
        Vec::new(),
        prost::Message::encoded_len(&wire),
        Splits::new(0).encoder(),
    ))
}

/// One update as the target received it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Sent {
    pub(crate) node: i32,
    pub(crate) sequences: Vec<u64>,
    pub(crate) sizes: Vec<u64>,
    pub(crate) sealed: bool,
}

impl Sent {
    /// Reads the update from the bytes it would send.
    pub(crate) fn of(update: &SplitUpdateSource) -> Self {
        let (encoder, splits) = update.preview();
        let wire = novarocks_coordinator_rpc::split::encode_assignment(
            encoder,
            update.node(),
            update.offer(),
            &splits,
        )
        .unwrap();
        assert_eq!(prost::Message::encoded_len(&wire), update.encoded_len());
        Self {
            node: wire.plan_node_id,
            sequences: wire.splits.iter().map(|s| s.sequence_id).collect(),
            sizes: wire
                .splits
                .iter()
                .map(|s| s.split.as_ref().unwrap().retained_size_in_bytes)
                .collect(),
            sealed: wire.no_more_splits,
        }
    }
}

/// What a scripted source does when asked for a batch.
pub(crate) enum Turn {
    Batch(Vec<read::ConnectorReadSplit>),
    /// The final batch, which may be empty.
    Last(Vec<read::ConnectorReadSplit>),
    /// Keeps the waker and has nothing yet. With a gate, the connector has the
    /// waker long before the call returns.
    NotReady(Option<Arc<HoldGate>>),
    Fail,
    /// Does the next turn once the gate opens.
    Hold(Arc<HoldGate>),
}

#[derive(Clone, Copy, Default)]
pub(crate) enum CloseResult {
    #[default]
    Closed,
    Fail,
    Panic,
}

/// What happened to one scripted source.
#[derive(Default)]
pub(crate) struct SourceLog {
    pub(crate) fetches: AtomicUsize,
    pub(crate) closes: AtomicUsize,
    pub(crate) drops: AtomicUsize,
    /// One entry for each fetch that was not ready.
    pub(crate) wakers: Mutex<Vec<Waker>>,
}

impl SourceLog {
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        (
            self.fetches.load(Ordering::SeqCst),
            self.closes.load(Ordering::SeqCst),
            self.drops.load(Ordering::SeqCst),
        )
    }
}

/// Connector text no query failure may repeat.
pub(crate) const PRIVATE_TEXT: &str = "opaque connector text";

fn connector_failure() -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::ResourceExhausted, PRIVATE_TEXT)
}

/// Plays its turns in order and records every call.
pub(crate) struct ScriptedSource {
    pub(crate) turns: VecDeque<Turn>,
    pub(crate) log: Arc<SourceLog>,
    pub(crate) targets: read::DynamicFilterTargets<read::ConnectorReadColumnHandle>,
    pub(crate) close: CloseResult,
    /// Holds the close call open.
    pub(crate) close_gate: Option<Arc<HoldGate>>,
    pub(crate) profile: read::SplitSourceProfile,
    pub(crate) profile_panics: bool,
}

impl ScriptedSource {
    pub(crate) fn new(turns: impl IntoIterator<Item = Turn>) -> Self {
        Self {
            turns: turns.into_iter().collect(),
            log: Arc::default(),
            targets: read::DynamicFilterTargets::none(),
            close: CloseResult::Closed,
            close_gate: None,
            profile: read::SplitSourceProfile {
                splits_emitted: 1,
                ..Default::default()
            },
            profile_panics: false,
        }
    }

    pub(crate) fn log(&self) -> Arc<SourceLog> {
        self.log.clone()
    }
}

impl read::ConnectorSplitSource for ScriptedSource {
    fn poll_next_batch(
        &mut self,
        cx: &mut Context<'_>,
        _: usize,
        _: &read::ConnectorReadDynamicFilterSnapshot,
    ) -> Poll<Result<read::ConnectorSplitBatch<read::ConnectorReadSplit>, ConnectorError>> {
        self.log.fetches.fetch_add(1, Ordering::SeqCst);
        loop {
            return match self.turns.pop_front().expect("fetched past the end") {
                Turn::Hold(gate) => {
                    gate.wait();
                    continue;
                }
                Turn::Batch(splits) => {
                    Poll::Ready(Ok(read::ConnectorSplitBatch::new(splits, false)))
                }
                Turn::Last(splits) => Poll::Ready(Ok(read::ConnectorSplitBatch::new(splits, true))),
                Turn::NotReady(gate) => {
                    self.log.wakers.lock().unwrap().push(cx.waker().clone());
                    if let Some(gate) = gate {
                        gate.wait();
                    }
                    Poll::Pending
                }
                Turn::Fail => Poll::Ready(Err(connector_failure())),
            };
        }
    }
    fn next_batch(
        &mut self,
        _: usize,
        _: &read::ConnectorReadDynamicFilterSnapshot,
    ) -> Result<read::ConnectorSplitBatch<read::ConnectorReadSplit>, ConnectorError> {
        unreachable!("split assignment polls its sources")
    }
    fn dynamic_filter_targets(
        &self,
    ) -> read::DynamicFilterTargets<read::ConnectorReadColumnHandle> {
        self.targets.clone()
    }
    fn profile_snapshot(&self) -> read::SplitSourceProfile {
        assert!(!self.profile_panics, "{PRIVATE_TEXT}");
        self.profile
    }
    fn is_finished(&self) -> bool {
        self.turns.is_empty()
    }
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.log.closes.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.close_gate {
            gate.wait();
        }
        match self.close {
            CloseResult::Closed => Ok(()),
            CloseResult::Fail => Err(connector_failure()),
            CloseResult::Panic => panic!("{PRIVATE_TEXT}"),
        }
    }
}

impl Drop for ScriptedSource {
    fn drop(&mut self) {
        self.log.drops.fetch_add(1, Ordering::SeqCst);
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

/// An unfiltered scan source.
pub(crate) fn owned_source(
    execution: QueryExecutionId,
    scan: ScanNodeKey,
    source: Box<dyn read::ConnectorSplitSource>,
    encoder: Arc<dyn ConnectorReadWireEncoder>,
) -> OwnedSource {
    let feedback = RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap();
    OwnedSource::new(scan, source, encoder, Arc::new(feedback), Vec::new(), None)
}

/// A filter for the scan's column that nobody reported on yet.
pub(crate) const FILTER: u32 = 17;
const CHANNEL: u32 = 13;

pub(crate) fn awaited_channel(
    scan: ScanNodeKey,
    publisher: novarocks_cluster_types::WorkerProcessId,
) -> CoordinatorRuntimeFilterFeedbackChannel {
    CoordinatorRuntimeFilterFeedbackChannel {
        channel_id: CHANNEL,
        contract_digest: [9; 32],
        max_encoded_domain_bytes: 1024,
        publisher: CoordinatorRuntimeFilterFeedbackPublisherSlot {
            task_key: novarocks_cluster_types::UniqueId::new(5, 7),
            participant_id: 1,
            worker_process_id: publisher,
            owner: CoordinatorRuntimeFilterFeedbackPublisherOwner::Aggregator,
        },
        scan_bindings: vec![CoordinatorRuntimeFilterFeedbackScanBinding {
            fragment_id: scan.fragment_id(),
            plan_node_id: scan.plan_node_id(),
            binding_id: FILTER,
            data_type: arrow::datatypes::DataType::Int64,
            connector_type: novarocks_connector_types::ConnectorValueType::BigInt,
            null_safe: false,
        }],
        wait_eligibility: CoordinatorRuntimeFilterFeedbackWaitEligibility::Eligible,
        content_demand: true,
        required_scope_scans: Default::default(),
    }
}

pub(crate) fn awaited_feedback(
    execution: QueryExecutionId,
    scan: ScanNodeKey,
    publisher: novarocks_cluster_types::WorkerProcessId,
) -> Arc<RuntimeFilterFeedbackState> {
    let channels = [awaited_channel(scan, publisher)];
    let declaration = CoordinatorRuntimeFilterFeedbackDeclaration::new(channels).unwrap();
    Arc::new(RuntimeFilterFeedbackState::new(execution, declaration).unwrap())
}

/// The awaited channel turns out to accept no value at all.
pub(crate) fn admit_empty_filter(
    feedback: &RuntimeFilterFeedbackState,
    execution: QueryExecutionId,
    publisher: novarocks_cluster_types::WorkerProcessId,
) {
    use novarocks_execution_types::{
        feedback_domain::RuntimeFilterFeedbackDomain, filter_domain::MembershipValues,
        filter_domain::ValueDomainDelta,
    };
    use novarocks_proto::filter;
    let payload = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
        MembershipValues::int64([]),
        false,
    ))
    .encode(1024)
    .unwrap();
    let envelope = filter::RuntimeFilterEnvelope {
        kind: filter::RuntimeFilterEnvelopeKind::DegradedLogical as i32,
        query_id: Some(novarocks_proto::common::UniqueId {
            hi: execution.query_id().high(),
            lo: execution.query_id().low(),
        }),
        channel_id: CHANNEL,
        deployment_epoch: execution.attempt_id().get(),
        schema_digest: vec![9; 32],
        payload,
        ..Default::default()
    };
    feedback
        .admit_task_feedback(
            &novarocks_coordinator_rpc::reads::parse_feedback(&envelope).unwrap(),
            publisher,
        )
        .unwrap();
}

/// The filtered column, for a source that wants to wait for it this long.
pub(crate) fn filter_targets(
    wait: Duration,
) -> read::DynamicFilterTargets<read::ConnectorReadColumnHandle> {
    let column = crate::query_execution::package_reads::runtime_filter_test_column();
    read::DynamicFilterTargets {
        columns: [column].into(),
        wait,
    }
}

/// A scan source bound to the awaited channel.
pub(crate) fn filtered_source(
    scan: ScanNodeKey,
    source: Box<dyn read::ConnectorSplitSource>,
    encoder: Arc<dyn ConnectorReadWireEncoder>,
    feedback: Arc<RuntimeFilterFeedbackState>,
) -> OwnedSource {
    let column = crate::query_execution::package_reads::runtime_filter_test_column();
    OwnedSource::new(
        scan,
        source,
        encoder,
        feedback,
        vec![(FILTER, column)],
        None,
    )
}

use novarocks_coordination::runtime_filter::facts::CoordinatorRuntimeFilterFeedbackWaitEligibility;
