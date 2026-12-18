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

//! One Iceberg data split as a page stream the host driver polls.
//!
//! The stream runs the split's reader logic -- footer checkpoint, run
//! planning against the live filter, delete and predicate judgment, page
//! assembly -- with every read awaited through the split's range service and
//! the decoder run on the polling driver. Creating it reads nothing: the
//! delete state, footer and readers are opened in the first poll.
//!
//! Each step moves the split state into one future and gets it back when the
//! step ends, so between steps the host can advance successor preparation and
//! read metrics. Closing the stream cancels that split's reads and stops
//! any successor and promoted preparation still owned by the stream.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::Stream;
use futures::future::BoxFuture;
use novarocks_connector_api::connector::read_stack::{
    ConnectorPageStream, ConnectorPreparationControl, ConnectorPreparationExit,
    ConnectorPreparationProgress, ConnectorTurn, Cooperate, FileReaderFirstBatch,
    OwnedConnectorPageStream, PageSourceMetrics, SourcePage,
};
use novarocks_connector_types::ConnectorError;
use novarocks_fs::FileCancellation;

use super::super::preparation::SuccessorPreparationGroup;
use super::{
    AdmittedSplit, IcebergPageSourceRequest, IcebergParquetPageSource,
    IcebergPartitionOnlyPageSource, ParquetSplitRequest, admit_split, partition_only_source,
};

/// Build the page stream for one Iceberg data split, polled with `turn`.
///
/// Admission, the partition-only fast path and the split's cancellation
/// are decided here without I/O; everything the split reads is opened in the
/// stream's first poll.
pub fn create_iceberg_page_stream(
    request: IcebergPageSourceRequest<'_>,
    turn: &ConnectorTurn,
) -> Result<OwnedConnectorPageStream, ConnectorError> {
    create_verified_stream(request, turn, None)
}

pub(in crate::typed_read) fn create_verified_stream(
    request: IcebergPageSourceRequest<'_>,
    turn: &ConnectorTurn,
    verified: Option<super::VerifiedDeletes>,
) -> Result<OwnedConnectorPageStream, ConnectorError> {
    let mut admitted = admit_split(&request)?;
    admitted.verified = verified;
    // The partition fast path is possible only for an empty ordinary closure.
    // Check even that closure against the independently pinned relation.
    if admitted.verified.is_none()
        && request.split.deletes().is_empty()
        && request.delete_mode == super::DeleteEvaluationMode::ExcludeDeleted
    {
        use futures::FutureExt;
        admitted.verified = Some(
            super::VerifiedDeletes::prepare(
                request.split,
                &admitted.table_schema,
                &request.relation.delete_domains,
                &request.delete_mode,
                None,
            )
            .now_or_never()
            .expect("empty closure does not yield")?,
        );
    }
    if let Some(fast_path) = partition_only_source(&request, &admitted)? {
        return Ok(partition_only_page_stream(
            fast_path,
            turn,
            request.pending_preparation_control,
        ));
    }
    parquet_page_stream(ParquetSplitRequest::of(request), admitted, turn)
}

pub(super) fn partition_only_page_stream(
    source: IcebergPartitionOnlyPageSource,
    turn: &ConnectorTurn,
    pending_preparation_control: Option<Arc<dyn ConnectorPreparationControl>>,
) -> OwnedConnectorPageStream {
    Box::pin(IcebergPartitionOnlyPageStream {
        source,
        turn: turn.clone(),
        cooperation: None,
        pending_preparation_control,
    })
}

pub(super) fn parquet_page_stream(
    mut request: ParquetSplitRequest,
    admitted: AdmittedSplit,
    turn: &ConnectorTurn,
) -> Result<OwnedConnectorPageStream, ConnectorError> {
    let stop = request.context.cancellation.child();
    request.context.cancellation = stop.clone();
    let reader_turn = turn.clone();
    request.context.turn = Some(Arc::new(move || {
        reader_turn.cooperate().into_optional_wait()
    }));
    let successor_control = Arc::new(SuccessorPreparationGroup::new());
    // A promoted split holds its prepared input from here on.
    let retained_base_bytes = request.retained_base_bytes();
    Ok(Box::pin(IcebergParquetPageStream {
        pending_preparation_control: request.pending_preparation_control.clone(),
        step: StreamStep::Unopened(Box::new(ParquetStreamInit {
            request,
            admitted,
            successor_control: Arc::clone(&successor_control),
        })),
        turn: turn.clone(),
        stop,
        successor_control,
        metrics: PageSourceMetrics::default(),
        first_file_batch: None,
        retained_base_bytes,
    }))
}

/// What the first poll opens the split from.
struct ParquetStreamInit {
    request: ParquetSplitRequest,
    admitted: AdmittedSplit,
    successor_control: Arc<SuccessorPreparationGroup>,
}

impl ParquetStreamInit {
    async fn open(mut self) -> Result<Box<IcebergParquetPageSource>, ConnectorError> {
        let delete_filter = if let Some(snapshot) = &self.request.snapshot {
            Some(
                snapshot
                    .manager
                    .open_split_sized(
                        &snapshot.split,
                        &self.admitted.table_schema,
                        &snapshot.domains,
                        snapshot.mode.clone(),
                        self.request.budget,
                        &self.request.context,
                        self.admitted.verified.take(),
                    )
                    .await?,
            )
        } else {
            None
        };
        Ok(Box::new(self.request.into_source(
            self.admitted,
            delete_filter,
            self.successor_control,
        )))
    }
}

type StepOutcome = (
    Option<Box<IcebergParquetPageSource>>,
    Result<Option<SourcePage>, ConnectorError>,
);

enum StreamStep {
    /// Created; nothing is open yet.
    Unopened(Box<ParquetStreamInit>),
    /// Between steps: the host may advance successors and read metrics.
    Idle(Box<IcebergParquetPageSource>),
    /// One step in flight, holding the split until it ends.
    Running(BoxFuture<'static, StepOutcome>),
    /// Opening failed or the stream ended without a split to keep.
    Ended,
}

/// One Iceberg data split read as a page stream.
pub struct IcebergParquetPageStream {
    step: StreamStep,
    turn: ConnectorTurn,
    stop: FileCancellation,
    successor_control: Arc<SuccessorPreparationGroup>,
    pending_preparation_control: Option<Arc<dyn ConnectorPreparationControl>>,
    /// As of the last completed step.
    metrics: PageSourceMetrics,
    first_file_batch: Option<FileReaderFirstBatch>,
    /// The split's own retention as of the last completed step; successor
    /// and promoted preparation are read live.
    retained_base_bytes: u64,
}

impl IcebergParquetPageStream {
    fn observe(&mut self, source: &IcebergParquetPageSource) {
        self.metrics = source.metrics();
        self.first_file_batch = source.first_file_batch;
        self.retained_base_bytes = source.retained_base_bytes();
    }
}

impl Stream for IcebergParquetPageStream {
    type Item = Result<SourcePage, ConnectorError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match std::mem::replace(&mut this.step, StreamStep::Ended) {
                StreamStep::Unopened(init) => {
                    let turn = this.turn.clone();
                    this.step = StreamStep::Running(Box::pin(async move {
                        match init.open().await {
                            Ok(mut source) => {
                                let page = source.produce_page_async(&turn).await;
                                (Some(source), page)
                            }
                            Err(error) => (None, Err(error)),
                        }
                    }));
                }
                StreamStep::Idle(mut source) => {
                    if source.finished {
                        this.step = StreamStep::Idle(source);
                        return Poll::Ready(None);
                    }
                    let turn = this.turn.clone();
                    this.step = StreamStep::Running(Box::pin(async move {
                        let page = source.produce_page_async(&turn).await;
                        (Some(source), page)
                    }));
                }
                StreamStep::Running(mut step) => match step.as_mut().poll(cx) {
                    Poll::Pending => {
                        this.step = StreamStep::Running(step);
                        return Poll::Pending;
                    }
                    Poll::Ready((source, outcome)) => {
                        if let Some(source) = source {
                            this.observe(&source);
                            this.step = StreamStep::Idle(source);
                        }
                        return Poll::Ready(outcome.transpose());
                    }
                },
                StreamStep::Ended => return Poll::Ready(None),
            }
        }
    }
}

impl ConnectorPageStream for IcebergParquetPageStream {
    fn metrics(&self) -> PageSourceMetrics {
        self.metrics
    }

    fn first_file_batch(&self) -> Option<FileReaderFirstBatch> {
        self.first_file_batch
    }

    fn memory_usage_bytes(&self) -> u64 {
        self.retained_base_bytes
            .saturating_add(self.successor_control.retained_input_bytes())
            .saturating_add(
                self.pending_preparation_control
                    .as_ref()
                    .map_or(0, |control| control.retained_input_bytes()),
            )
    }

    fn advance_successor_preparation(
        self: Pin<&mut Self>,
        remaining_input_bytes: u64,
        remaining_candidates: usize,
    ) -> Result<ConnectorPreparationProgress, ConnectorError> {
        // Successors are planned from the split state, which only the
        // stream holds between steps; a step in flight defers them.
        match &mut self.get_mut().step {
            StreamStep::Idle(source) => {
                source.advance_successor_preparation(remaining_input_bytes, remaining_candidates)
            }
            _ => Ok(ConnectorPreparationProgress::Deferred),
        }
    }

    fn successor_preparation_input_bytes(&self) -> u64 {
        self.successor_control.retained_input_bytes()
    }

    fn successor_preparation_candidate_count(&self) -> usize {
        match &self.step {
            StreamStep::Idle(source) => source.successor_preparation_candidate_count(),
            _ => self.successor_control.undrained_candidate_count(),
        }
    }

    fn successor_preparation_control(&self) -> Option<Arc<dyn ConnectorPreparationControl>> {
        Some(Arc::clone(&self.successor_control) as Arc<dyn ConnectorPreparationControl>)
    }

    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        let this = *Pin::into_inner(self);
        this.stop.cancel();
        let reader = match this.step {
            // Close the directly owned reader.
            StreamStep::Idle(mut source) => source.close_reader(),
            // Destroy the current page computation on the polling Driver.
            StreamStep::Running(step) => {
                drop(step);
                Ok(())
            }
            StreamStep::Unopened(_) | StreamStep::Ended => Ok(()),
        };
        this.successor_control.request_stop();
        if let Some(control) = &this.pending_preparation_control {
            control.request_stop();
        }
        let successor_control = this.successor_control;
        let pending = this.pending_preparation_control;
        Box::pin(async move {
            let preparation = async {
                let successor = successor_control.wait_drained();
                let promoted = async {
                    match &pending {
                        Some(control) => control.wait_drained().await,
                        None => ConnectorPreparationExit::Exited,
                    }
                };
                futures::future::join(successor, promoted).await
            };
            let (successor, promoted) = preparation.await;
            if matches!(successor, ConnectorPreparationExit::Unresolved(_))
                || matches!(promoted, ConnectorPreparationExit::Unresolved(_))
            {
                // Preserve unresolved exit for Driver-managed preparation.
                return futures::future::pending().await;
            }
            reader
        })
    }
}

/// A split that needs no byte of its data file, as a page stream: every page
/// is constants, and each cooperates with the host.
pub struct IcebergPartitionOnlyPageStream {
    source: IcebergPartitionOnlyPageSource,
    turn: ConnectorTurn,
    cooperation: Option<Cooperate>,
    pending_preparation_control: Option<Arc<dyn ConnectorPreparationControl>>,
}

impl Stream for IcebergPartitionOnlyPageStream {
    type Item = Result<SourcePage, ConnectorError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.source.is_exhausted() {
            return Poll::Ready(None);
        }
        let cooperation = this
            .cooperation
            .get_or_insert_with(|| this.turn.cooperate());
        if Pin::new(cooperation).poll(cx).is_pending() {
            return Poll::Pending;
        }
        this.cooperation = None;
        Poll::Ready(this.source.next_page().transpose())
    }
}

impl ConnectorPageStream for IcebergPartitionOnlyPageStream {
    fn metrics(&self) -> PageSourceMetrics {
        self.source.metrics()
    }

    fn memory_usage_bytes(&self) -> u64 {
        self.source.retained_bytes().saturating_add(
            self.pending_preparation_control
                .as_ref()
                .map_or(0, |control| control.retained_input_bytes()),
        )
    }

    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        // Nothing of the split is read; only a promoted preparation can still
        // hold input, and its exit is what the close observes.
        let pending = Pin::into_inner(self).pending_preparation_control;
        if let Some(control) = &pending {
            control.request_stop();
        }
        Box::pin(async move {
            if let Some(control) = &pending
                && matches!(
                    control.wait_drained().await,
                    ConnectorPreparationExit::Unresolved(_)
                )
            {
                return futures::future::pending().await;
            }
            Ok(())
        })
    }
}

/// Rows a split holds in memory once it is loaded, handed out a page at a
/// time. Nothing here reads: every byte was loaded before the first page.
pub(crate) trait MaterializedPages: Send + Unpin + 'static {
    fn poll_next_page(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<SourcePage>, ConnectorError>>;

    fn is_exhausted(&self) -> bool;

    fn metrics(&self) -> PageSourceMetrics;

    fn memory_usage_bytes(&self) -> u64;
}

/// A split whose rows are all materialized by one awaited load, then handed
/// out a page at a time; each page cooperates with the host.
///
/// Creating it reads nothing: the load runs in the first poll. Closing it
/// cancels the split and drops an unfinished load.
pub(crate) struct MaterializedPageStream<M> {
    step: MaterializedStep<M>,
    turn: ConnectorTurn,
    cooperation: Option<Cooperate>,
    page_in_progress: bool,
    stop: FileCancellation,
}

enum MaterializedStep<M> {
    Loading(BoxFuture<'static, Result<M, ConnectorError>>),
    Ready(M),
    /// The load failed; its error was the stream's last item.
    Ended,
}

impl<M: MaterializedPages> MaterializedPageStream<M> {
    /// The load uses the same independently stoppable split context.
    pub(crate) fn new(
        load: BoxFuture<'static, Result<M, ConnectorError>>,
        stop: FileCancellation,
        turn: &ConnectorTurn,
    ) -> Self {
        Self {
            step: MaterializedStep::Loading(load),
            turn: turn.clone(),
            cooperation: None,
            page_in_progress: false,
            stop,
        }
    }
}

impl<M: MaterializedPages> Stream for MaterializedPageStream<M> {
    type Item = Result<SourcePage, ConnectorError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match &mut this.step {
                MaterializedStep::Loading(load) => match load.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(pages)) => this.step = MaterializedStep::Ready(pages),
                    Poll::Ready(Err(error)) => {
                        this.step = MaterializedStep::Ended;
                        return Poll::Ready(Some(Err(error)));
                    }
                },
                MaterializedStep::Ready(pages) => {
                    if pages.is_exhausted() {
                        return Poll::Ready(None);
                    }
                    if !this.page_in_progress {
                        let cooperation = this
                            .cooperation
                            .get_or_insert_with(|| this.turn.cooperate());
                        if Pin::new(cooperation).poll(cx).is_pending() {
                            return Poll::Pending;
                        }
                        this.cooperation = None;
                        this.page_in_progress = true;
                    }
                    return match pages.poll_next_page(cx) {
                        Poll::Pending => Poll::Pending,
                        Poll::Ready(result) => {
                            this.page_in_progress = false;
                            if result.is_err() {
                                this.step = MaterializedStep::Ended;
                            }
                            Poll::Ready(result.transpose())
                        }
                    };
                }
                MaterializedStep::Ended => return Poll::Ready(None),
            }
        }
    }
}

impl<M: MaterializedPages> ConnectorPageStream for MaterializedPageStream<M> {
    fn metrics(&self) -> PageSourceMetrics {
        match &self.step {
            MaterializedStep::Ready(pages) => pages.metrics(),
            MaterializedStep::Loading(_) | MaterializedStep::Ended => PageSourceMetrics::default(),
        }
    }

    fn memory_usage_bytes(&self) -> u64 {
        match &self.step {
            MaterializedStep::Ready(pages) => pages.memory_usage_bytes(),
            MaterializedStep::Loading(_) | MaterializedStep::Ended => 0,
        }
    }

    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>> {
        let Self { step, stop, .. } = *Pin::into_inner(self);
        stop.cancel();
        drop(step);
        Box::pin(async { Ok(()) })
    }
}
