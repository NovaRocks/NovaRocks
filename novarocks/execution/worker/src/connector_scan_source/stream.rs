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

//! One private page stream per scan driver, with group-wide admission,
//! prefetch and shutdown. Each split is closed before its driver can take
//! new work. An empty queue, capacity wait, I/O or a split boundary returns
//! Pending with the driver's waker registered. All connector calls and close
//! polls run inside the scan I/O runtime's context.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::Stream;
use futures::future::BoxFuture;
use novarocks_connector_api::connector::read_stack::{
    ConnectorPageSourceProvider, ConnectorPreparationStart, ConnectorPreparedPageSource,
    ConnectorTurn, Cooperate, OwnedConnectorPageStream, PageSourceFileMetrics, PageSourceMetrics,
    SourcePage,
};
use novarocks_connector_types::ConnectorError;
use novarocks_execution::connector::{ScheduledSplitFacts, SourcePageConverter, SplitQueue};
use novarocks_execution::exec::chunk::Chunk;
use novarocks_execution::exec::node::scan::{ScanChunkStream, ScanOutputStream, ScanStreamSource};
use novarocks_execution::runtime::profile::{ProfileUnit, RuntimeProfile};
use novarocks_execution::runtime::task::connector_failure::{
    ConnectorCallFailure, ConnectorOperation,
};
use novarocks_execution::runtime::task::{ExecutionFailureReporter, ExecutionResult};
use novarocks_execution_types::failure::{FailureEvidence, FailureProjection};

use super::ConnectorScanShared;
#[cfg(novarocks_dev_controls)]
use super::emit_page_source_marker;
#[cfg(novarocks_dev_controls)]
use crate::connector_page_source::ConnectorReaderMarker;
use crate::connector_page_source::flush_page_source_file_metrics;
use crate::connector_preparation_flow::StreamPreparationFlow;
use crate::read_attempt::ReceivedReadSplit;

mod group;
pub use group::TaskScanCapacity;
use group::{ScanGroup, SplitPermit};

/// The concrete stream Box is admitted before its constructor runs. The
/// resulting stream keeps this finite scope; page chunks use separate scopes.
fn create_scan_stream<T>(
    schema: &novarocks_execution::exec::chunk::ChunkSchema,
    factory: &dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory,
    create: impl FnOnce(novarocks_scalar_types::ValueTypeStorageLifetime) -> T,
) -> novarocks_execution::runtime::task::ExecutionResult<Pin<Box<T>>> {
    let owner = factory.begin_typed_construction(schema)?;
    owner.request(std::alloc::Layout::new::<T>())?;
    let stream = create(owner.storage_lifetime());
    Ok(Box::pin(stream))
}

fn require_scan_binding(
    request: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> ExecutionResult<()> {
    request
        .scan_binding()
        .map(|_| ())
        .ok_or_else(|| super::ConnectorScanBindingFailure::MissingExecutionSource.into())
}

/// The Task binds one provider and queue per node. A fixed index can
/// claim just one stream, reused across its assigned splits.
pub(super) struct ConnectorScanStreamSource {
    group: Arc<ScanGroup>,
}

impl ConnectorScanStreamSource {
    pub(super) fn new(
        shared: Arc<ConnectorScanShared>,
        queue: Arc<SplitQueue<ReceivedReadSplit>>,
        flow: Arc<StreamPreparationFlow>,
        width: usize,
        task: Arc<TaskScanCapacity>,
    ) -> Arc<Self> {
        Arc::new(Self {
            group: ScanGroup::new(shared, queue, flow, width, task),
        })
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn observe_pressure(&self, slot: usize, paused: bool) {
        let shared = &self.group.shared;
        if let Some(observer) = shared.test_observation.as_deref().filter(|o| o.is_active()) {
            observer.observe(&format!(
                "{} plan_node={} slot={slot} paused={paused}",
                novarocks_observation_markers::CONNECTOR_SCAN_OUTPUT_PRESSURE,
                shared.plan_node_id
            ));
        }
    }

    pub(super) fn width(&self) -> usize {
        self.group.width()
    }

    pub(super) fn stop(&self, no_demand: bool) {
        self.group.stop(no_demand);
    }
}

impl ScanStreamSource for ConnectorScanStreamSource {
    fn claim(
        &self,
        turn: ConnectorTurn,
        profile: Option<RuntimeProfile>,
        construction: Arc<
            dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory,
        >,
        failures: Arc<dyn ExecutionFailureReporter>,
    ) -> ExecutionResult<ScanOutputStream> {
        self.claim_for_driver(0, None, turn, profile, construction, failures)
    }

    fn close_unclaimed(&self, slot: usize) -> BoxFuture<'static, ExecutionResult<()>> {
        let group = &self.group;
        let runtime = group.shared.stream_host.runtime().clone();
        let _context = runtime.enter();
        if !group.retire_driver(slot) {
            return Box::pin(std::future::ready(Ok(())));
        }
        let group = Arc::clone(group);
        Box::pin(InScanRuntime {
            runtime: runtime.clone(),
            inner: Box::pin(async move {
                let errors = group.flow.drain().await;
                group.flush_bytes(None);
                close_result(errors.into_iter())
            }),
        })
    }

    fn claim_for_driver(
        &self,
        slot: usize,
        filters: Option<novarocks_execution::exec::node::scan::ScanRuntimeFilters>,
        turn: ConnectorTurn,
        profile: Option<RuntimeProfile>,
        construction: Arc<
            dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory,
        >,
        failures: Arc<dyn ExecutionFailureReporter>,
    ) -> ExecutionResult<ScanOutputStream> {
        let shared = &self.group.shared;
        self.group.claim_driver(slot)?;
        require_scan_binding(&shared.request)?;
        let provider = shared.provider.resolve()?;
        let read_schema = shared
            .output_materialization
            .as_ref()
            .map_or(&shared.output_schema, |materialization| {
                materialization.transform.read_schema()
            });
        let converter = SourcePageConverter::with_output_schema(Arc::clone(read_schema));
        let stream = create_scan_stream(read_schema, construction.as_ref(), |stream_storage| {
            ConnectorScanStream {
                dynamic_filter: super::dynamic_filter::for_driver(&shared.descriptor, filters),
                provider,
                failures,
                _construction_storage: stream_storage,
                construction: Arc::clone(&construction),
                converter,
                shared: Arc::clone(shared),
                group: Arc::clone(&self.group),
                slot,
                flow: Arc::clone(&self.group.flow),
                turn,
                profile,
                permit: None,
                step: SplitStep::Idle,
                ended: false,
            }
        })?;
        self.group.report_activity(stream.profile.as_ref());
        Ok(stream)
    }
}

struct ConnectorScanStream {
    dynamic_filter: Arc<novarocks_connector_api::connector::read_stack::ConnectorReadDynamicFilter>,
    /// Receives the close error of a split that ended while the scan runs.
    failures: Arc<dyn ExecutionFailureReporter>,
    shared: Arc<ConnectorScanShared>,
    provider: Arc<dyn ConnectorPageSourceProvider>,
    group: Arc<ScanGroup>,
    slot: usize,
    flow: Arc<StreamPreparationFlow>,
    turn: ConnectorTurn,
    profile: Option<RuntimeProfile>,
    permit: Option<SplitPermit>,
    converter: SourcePageConverter,
    construction:
        std::sync::Arc<dyn novarocks_execution::exec::pipeline::operator::InputConstructionFactory>,
    // Only the concrete stream Box's creating scope, independent of page chunks.
    _construction_storage: novarocks_scalar_types::ValueTypeStorageLifetime,
    step: SplitStep,
    /// Delivery ended: the queue is exhausted or the stream failed.
    ended: bool,
}

#[cfg_attr(
    novarocks_dev_controls,
    allow(
        clippy::large_enum_variant,
        reason = "The scan stream's admitted layout includes the inline close state. Boxing it would add an unadmitted allocation at split close."
    )
)]
enum SplitStep {
    /// Between two splits.
    Idle,
    Reading(Box<OpenSplit>),
    /// A finished split whose exit is observed before the next one opens.
    Closing(ClosingSplit),
    /// Checks the turn before moving to the next split, even when
    /// consecutive splits finish without producing pages.
    Switching(Cooperate),
}

struct OpenSplit {
    stream: OwnedConnectorPageStream,
    page_pending: bool,
    #[cfg(novarocks_dev_controls)]
    split_sequence: u64,
    #[cfg(novarocks_dev_controls)]
    reader_marker: Option<ConnectorReaderMarker>,
    #[cfg(novarocks_dev_controls)]
    first_chunk_observed: bool,
    successor_control_id: Option<u64>,
    file_metrics: PageSourceFileMetrics,
    /// Source rows and read time already added to the Task.
    recorded: (u64, u64),
}

impl OpenSplit {
    /// Add what this stream delivered since the last observation. File reads
    /// contribute their own time together with their bytes.
    fn record_source(&mut self, metrics: &PageSourceMetrics, shared: &ConnectorScanShared) {
        let (rows, nanos) = self.recorded;
        self.recorded = (
            metrics.completed_positions.max(rows),
            metrics.read_time_nanos.max(nanos),
        );
        if let Some(input) = shared.request.physical_read_bytes() {
            input.record_page_source(self.recorded.0 - rows, self.recorded.1 - nanos);
        }
    }
}

struct ClosingSplit {
    exit: BoxFuture<'static, Result<(), ConnectorError>>,
    #[cfg(novarocks_dev_controls)]
    reader_marker: Option<ConnectorReaderMarker>,
    #[cfg(novarocks_dev_controls)]
    reader_file_metrics: PageSourceFileMetrics,
}

impl ClosingSplit {
    /// Stops the split and observes the close of the Driver-owned stream.
    fn of(
        mut split: OpenSplit,
        flow: &Arc<StreamPreparationFlow>,
        shared: &ConnectorScanShared,
    ) -> Self {
        let last = split.stream.metrics();
        split.record_source(&last, shared);
        let exit = split.stream.close();
        // Its same-file candidates still consume the shared window until
        // the stream has actually closed and observed its successors.
        let exit = match split.successor_control_id {
            Some(id) => {
                let flow = Arc::clone(flow);
                Box::pin(async move {
                    let result = exit.await;
                    flow.unregister(id);
                    result
                }) as BoxFuture<'static, Result<(), ConnectorError>>
            }
            None => exit,
        };
        #[cfg(novarocks_dev_controls)]
        let exit = if let Some(hold) = &shared.reader_close_hold {
            let held = hold(shared.plan_node_id, split.split_sequence);
            Box::pin(async move {
                let held = held.await;
                exit.await.and(held)
            }) as BoxFuture<'static, Result<(), ConnectorError>>
        } else {
            exit
        };
        let exit = match shared.reader_measurement.clone() {
            Some(measurement) => Box::pin(async move {
                let result = exit.await;
                measurement.reader_close_returned();
                result
            }),
            None => exit,
        };
        Self {
            exit,
            #[cfg(novarocks_dev_controls)]
            reader_marker: split.reader_marker,
            #[cfg(novarocks_dev_controls)]
            reader_file_metrics: split.file_metrics,
        }
    }
}

struct PreparedClaim {
    split: ReceivedReadSplit,
    candidate: ClaimCandidate,
    control_id: Option<u64>,
}

enum ClaimCandidate {
    Unprepared,
    Prepared(Box<dyn ConnectorPreparedPageSource>),
    /// Its error is reported when the split's turn comes.
    Failed(ConnectorCallFailure),
}

impl ConnectorScanStream {
    /// Ends delivery on `error`. Whatever is open stays for `close`, which
    /// observes its exit.
    fn fail(
        &mut self,
        error: impl Into<novarocks_execution::runtime::task::ExecutionFailure>,
    ) -> Poll<Option<novarocks_execution::runtime::task::ExecutionResult<Chunk>>> {
        self.ended = true;
        // The polling operator attaches its site and reports the cause
        // before stopping siblings. Do not publish an unlocated error here.
        Poll::Ready(Some(Err(error.into())))
    }

    fn open_split(&mut self, split: ReceivedReadSplit) -> ExecutionResult<()> {
        self.shared.check_liveness(ConnectorOperation::OpenReader)?;
        let stream = self
            .provider
            .create_page_stream(
                &self.shared.session,
                self.shared.descriptor.relation(),
                split.split(),
                split.sequence_id(),
                self.shared.descriptor.assignments(),
                &self.dynamic_filter,
                &self.turn,
            )
            .map_err(|error| {
                ConnectorCallFailure::new(ConnectorOperation::OpenReader, error)
                    .at_sequence(split.sequence_id())
            })?;
        self.install(&split, stream);
        Ok(())
    }

    fn open_claim(&mut self, claim: PreparedClaim) -> ExecutionResult<()> {
        let PreparedClaim {
            split,
            candidate,
            control_id,
        } = claim;
        match candidate {
            ClaimCandidate::Unprepared => self.open_split(split),
            ClaimCandidate::Failed(error) => {
                // Stopped when it failed; it keeps its occupancy until it
                // drained.
                if let Some(id) = control_id {
                    self.flow.retire(id);
                }
                Err(error.into())
            }
            ClaimCandidate::Prepared(prepared) => {
                self.shared
                    .check_liveness(ConnectorOperation::PromoteReader)?;
                let stream =
                    prepared
                        .promote(&self.dynamic_filter, &self.turn)
                        .map_err(|error| {
                            ConnectorCallFailure::new(ConnectorOperation::PromoteReader, error)
                                .at_sequence(split.sequence_id())
                        })?;
                if let Some(id) = control_id {
                    self.flow.retire(id);
                }
                self.install(&split, stream);
                Ok(())
            }
        }
    }

    fn install(&mut self, split: &ReceivedReadSplit, stream: OwnedConnectorPageStream) {
        self.permit.as_mut().expect("admitted split").opened();
        self.group.report_activity(self.profile.as_ref());
        #[cfg(novarocks_dev_controls)]
        let reader_marker =
            ConnectorReaderMarker::for_split(split, self.shared.test_observation.clone());
        #[cfg(novarocks_dev_controls)]
        if let Some(marker) = reader_marker.as_ref() {
            marker.emit(novarocks_observation_markers::CONNECTOR_UNIT_READER_OPEN);
        }
        // Acceptance evidence: a distributed run proves a page stream was
        // opened on this backend for this exact scheduled split, which a
        // result-only assertion cannot show.
        #[cfg(novarocks_dev_controls)]
        emit_page_source_marker(
            self.shared.test_observation.as_deref(),
            novarocks_observation_markers::CONNECTOR_PAGE_SOURCE_OPEN,
            self.shared.plan_node_id,
            Some(split.sequence_id()),
        );
        if let Some(profile) = self.profile.as_ref() {
            profile.counter_add("ConnectorPageSourcesOpened", ProfileUnit::Unit, 1);
        }
        self.step = SplitStep::Reading(Box::new(OpenSplit {
            stream,
            page_pending: false,
            #[cfg(novarocks_dev_controls)]
            split_sequence: split.sequence_id(),
            #[cfg(novarocks_dev_controls)]
            reader_marker,
            #[cfg(novarocks_dev_controls)]
            first_chunk_observed: false,
            successor_control_id: None,
            file_metrics: PageSourceFileMetrics::default(),
            recorded: (0, 0),
        }));
        if let Some(measurement) = &self.shared.reader_measurement {
            measurement.reader_opened();
        }
    }

    // Design: ADR-0158 (docs/adr/ADR-0158-bounded-parquet-range-preparation.md)
    fn advance_preparation(&mut self, split: &mut OpenSplit) {
        if !self.flow.may_prepare() {
            return;
        }
        let Some(mut window) = self.group.begin_preparation(self.slot) else {
            return;
        };
        if split.successor_control_id.is_none()
            && let Some(control) = split.stream.successor_preparation_control()
        {
            split.successor_control_id = Some(self.flow.register(control));
        }
        // A pending page can hold a ready successor inside its future.
        // Retain its last observed occupancy until the cursor is back.
        if !split.page_pending {
            window.successors = split.stream.successor_preparation_candidate_count();
            let remaining = window.remaining();
            if remaining > 0 || window.successors > 0 {
                let _ = split
                    .stream
                    .as_mut()
                    .advance_successor_preparation(self.remaining_input_bytes(), remaining);
                // The provider may have just created another row-group candidate.
                window.successors = split.stream.successor_preparation_candidate_count();
            }
        }
        for claim in &mut window.claims {
            let remaining = self.remaining_input_bytes();
            let ClaimCandidate::Prepared(prepared) = &mut claim.candidate else {
                continue;
            };
            if let Err(error) = prepared.advance(remaining) {
                prepared.control().request_stop();
                claim.candidate = ClaimCandidate::Failed(
                    ConnectorCallFailure::new(ConnectorOperation::PrepareReader, error)
                        .at_sequence(claim.split.sequence_id()),
                );
            }
        }
        while let Some(next) = window.next_candidate() {
            let candidate = match self.provider.prepare_page_source(
                &self.shared.session,
                self.shared.descriptor.relation(),
                next.split(),
                next.sequence_id(),
                self.shared.descriptor.assignments(),
                &self.dynamic_filter,
            ) {
                Ok(ConnectorPreparationStart::Unsupported) => ClaimCandidate::Unprepared,
                Ok(ConnectorPreparationStart::Prepared(prepared)) => {
                    ClaimCandidate::Prepared(prepared)
                }
                Err(error) => ClaimCandidate::Failed(
                    ConnectorCallFailure::new(ConnectorOperation::PrepareReader, error)
                        .at_sequence(next.sequence_id()),
                ),
            };
            let control_id = match &candidate {
                ClaimCandidate::Prepared(prepared) => Some(self.flow.register(prepared.control())),
                ClaimCandidate::Unprepared | ClaimCandidate::Failed(_) => None,
            };
            let unsupported = matches!(candidate, ClaimCandidate::Unprepared);
            window.claims.push_back(PreparedClaim {
                split: next,
                candidate,
                control_id,
            });
            if unsupported {
                break;
            }
        }
    }

    fn remaining_input_bytes(&self) -> u64 {
        u64::try_from(self.shared.stream_host.preparation().input_bytes_per_stream)
            .unwrap_or(u64::MAX)
            .saturating_sub(self.flow.retained_input_bytes())
    }

    fn chunk_of(
        &mut self,
        page: SourcePage,
    ) -> novarocks_execution::runtime::task::ExecutionResult<Chunk> {
        let chunk = self
            .converter
            .convert_with_factory(page, self.construction.as_ref())?;
        self.shared
            .materialize_output(chunk, self.construction.as_ref())
    }
}

impl Stream for ConnectorScanStream {
    type Item = novarocks_execution::runtime::task::ExecutionResult<Chunk>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let _context = this.shared.stream_host.runtime().enter();
        if let Some(error) = this.flow.poll_failure(this.slot, cx.waker()) {
            return this.fail(ConnectorCallFailure::new(
                ConnectorOperation::PrepareReader,
                error,
            ));
        }
        loop {
            if this.ended || this.shared.scan_stop.is_stopped() {
                return Poll::Ready(None);
            }
            if let Err(error) = this.shared.check_liveness(ConnectorOperation::ReadPage) {
                return this.fail(error);
            }
            match std::mem::replace(&mut this.step, SplitStep::Idle) {
                SplitStep::Closing(mut closing) => match closing.exit.as_mut().poll(cx) {
                    Poll::Pending => {
                        this.step = SplitStep::Closing(closing);
                        return Poll::Pending;
                    }
                    Poll::Ready(result) => {
                        drop(this.permit.take());
                        this.group.flush_bytes(this.profile.as_ref());
                        #[cfg(novarocks_dev_controls)]
                        emit_split_close_markers(
                            closing.reader_marker.as_ref(),
                            closing.reader_file_metrics,
                            this.shared.test_observation.as_deref(),
                            this.shared.plan_node_id,
                        );
                        if let Err(error) = result {
                            let cause =
                                ConnectorCallFailure::new(ConnectorOperation::CloseReader, error)
                                    .into();
                            this.failures.report_cleanup(&cause);
                        }
                        if let Some(profile) = this.profile.as_ref() {
                            profile.counter_add("ConnectorSplitsRead", ProfileUnit::Unit, 1);
                        }
                        this.step = SplitStep::Switching(this.turn.cooperate());
                    }
                },
                SplitStep::Switching(mut switching) => {
                    // A new split needs a fresh intake check, even after
                    // an empty split and even with time left in this turn.
                    if Pin::new(&mut switching).poll(cx).is_ready() {
                        cx.waker().wake_by_ref();
                    }
                    return Poll::Pending;
                }
                SplitStep::Reading(mut split) => {
                    this.advance_preparation(&mut split);
                    let next = split.stream.as_mut().poll_next(cx);
                    split.page_pending = next.is_pending();
                    let read_bytes = this.shared.request.physical_read_bytes();
                    let metrics = split.stream.metrics();
                    split.record_source(&metrics, &this.shared);
                    let mut file_metrics = metrics.file;
                    if read_bytes.is_some() {
                        // The storage event, including speculative and drained
                        // reads, is the shared source of bytes for this scan.
                        file_metrics.bytes_read = 0;
                    }
                    flush_page_source_file_metrics(
                        this.profile.as_ref(),
                        &mut split.file_metrics,
                        file_metrics,
                    );
                    this.group.flush_bytes(this.profile.as_ref());
                    match next {
                        Poll::Pending => {
                            this.step = SplitStep::Reading(split);
                            return Poll::Pending;
                        }
                        Poll::Ready(Some(Ok(page))) => {
                            let output = this.chunk_of(page);
                            #[cfg(novarocks_dev_controls)]
                            if !split.first_chunk_observed
                                && let Some(marker) = &split.reader_marker
                                && let Ok(chunk) = &output
                                && !chunk.is_empty()
                            {
                                marker.emit_first_chunk(this.shared.plan_node_id, chunk);
                                split.first_chunk_observed = true;
                            }
                            this.step = SplitStep::Reading(split);
                            return match output {
                                Ok(chunk) => Poll::Ready(Some(Ok(chunk))),
                                Err(error) => this.fail(error),
                            };
                        }
                        Poll::Ready(Some(Err(error))) => {
                            // Kept open for `close` to observe its exit.
                            this.step = SplitStep::Reading(split);
                            return this.fail(ConnectorCallFailure::new(
                                ConnectorOperation::ReadPage,
                                error,
                            ));
                        }
                        Poll::Ready(None) => {
                            this.step = SplitStep::Closing(ClosingSplit::of(
                                *split,
                                &this.flow,
                                &this.shared,
                            ));
                        }
                    }
                }
                SplitStep::Idle => match this.group.admit(this.slot, cx) {
                    Poll::Ready(Some((claim, permit))) => {
                        this.permit = Some(permit);
                        if let Err(error) = this.open_claim(claim) {
                            return this.fail(error);
                        }
                    }
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(None) => {
                        this.ended = true;
                        return Poll::Ready(None);
                    }
                },
            }
        }
    }
}

impl ScanChunkStream for ConnectorScanStream {
    fn reads_current_page(&self) -> bool {
        // Every pending poll keeps the step it waits in.
        matches!(self.step, SplitStep::Reading(_))
    }

    fn has_current_split(&self) -> bool {
        self.permit.is_some()
    }

    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, ExecutionResult<()>> {
        let this = *Pin::into_inner(self);
        let runtime = this.shared.stream_host.runtime().clone();
        let _context = runtime.enter();
        let split = match this.step {
            SplitStep::Reading(split) => Some(ClosingSplit::of(*split, &this.flow, &this.shared)),
            SplitStep::Closing(closing) => Some(closing),
            SplitStep::Idle | SplitStep::Switching(_) => None,
        };
        let group = this.group;
        let last = group.retire_driver(this.slot);
        let drained = async move {
            if last {
                this.flow.drain().await
            } else {
                Vec::new()
            }
        };
        let profile = this.profile;
        let permit = this.permit;
        #[cfg(novarocks_dev_controls)]
        let markers = (
            this.shared.test_observation.clone(),
            this.shared.plan_node_id,
        );
        Box::pin(InScanRuntime {
            runtime: runtime.clone(),
            inner: Box::pin(async move {
                let close_reader = async move {
                    let _permit = permit;
                    if let Some(split) = split {
                        let result = split.exit.await;
                        #[cfg(novarocks_dev_controls)]
                        emit_split_close_markers(
                            split.reader_marker.as_ref(),
                            split.reader_file_metrics,
                            markers.0.as_deref(),
                            markers.1,
                        );
                        result
                    } else {
                        Ok(())
                    }
                };
                let (reader, preparation) = futures::future::join(close_reader, drained).await;
                group.flush_bytes(profile.as_ref());
                group.report_activity(profile.as_ref());
                close_result(reader.err().into_iter().chain(preparation))
            }),
        })
    }
}

/// The first error of a scan's close. The close stops the scan itself, so a
/// cancellation whose author observed a stop is expected. Any other
/// cancellation is an error, whether or not a stop was issued.
fn close_result(errors: impl Iterator<Item = ConnectorError>) -> ExecutionResult<()> {
    let mut errors =
        errors.filter(|error| error.failure_fact().evidence() != FailureEvidence::StopObservation);
    let Some(first) = errors.next() else {
        return Ok(());
    };
    for error in errors {
        tracing::warn!(error = %error, "closing a connector scan failed again");
    }
    Err(ConnectorCallFailure::new(ConnectorOperation::CloseReader, first).into())
}

#[cfg(novarocks_dev_controls)]
fn emit_split_close_markers(
    reader_marker: Option<&ConnectorReaderMarker>,
    reader_file_metrics: PageSourceFileMetrics,
    observation: Option<&dyn novarocks_execution::runtime::exchange::TestEventObserver>,
    plan_node_id: i32,
) {
    if let Some(marker) = reader_marker {
        marker.emit_close(reader_file_metrics);
    }
    #[cfg(novarocks_dev_controls)]
    emit_page_source_marker(
        observation,
        novarocks_observation_markers::CONNECTOR_PAGE_SOURCE_CLOSE,
        plan_node_id,
        None,
    );
}

/// Polls `inner` inside the scan I/O runtime's context, where page streams
/// may use its timers and spawn onto it.
struct InScanRuntime<T> {
    runtime: tokio::runtime::Handle,
    inner: BoxFuture<'static, T>,
}

impl<T> Future for InScanRuntime<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _context = self.runtime.enter();
        self.inner.as_mut().poll(cx)
    }
}

#[cfg(test)]
#[path = "stream/tests.rs"]
mod stream_construction_tests;
