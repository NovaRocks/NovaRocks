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
//! One scan's split source and the Connector calls that run on it.
//!
//! A source has exactly one owner. The writer keeps it while it is idle and
//! hands it to a job for one call at a time.
// Design: ADR-0399 (docs/adr/ADR-0399-let-the-execution-writer-own-split-assignment.md)

use std::{
    fmt,
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use novarocks_connector_api::connector::{
    ConnectorReadWireEncoder,
    read_stack::{
        ConnectorReadColumnHandle, ConnectorReadSplit, ConnectorSplitBatch, ConnectorSplitSource,
        SplitSourceProfile,
    },
};
use novarocks_connector_types::ConnectorError;
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact, FailureProjection, FailureReason, domain},
};
use novarocks_failure_types::SharedFailureCause;
use novarocks_query::{
    cpu::{ElasticPublishRefusal, ExecutorJobFailure},
    execution_error::QueryFailureReason,
};
use tokio::sync::oneshot;

use crate::{
    query_execution::attempt_initialization::{DeferredRoundSplitSource, DeferredSourceProgress},
    runtime_filter::{feedback::RuntimeFilterFeedbackState, scan_inquiry::ScanInquiry},
    task_execution::blocking_io::{
        ConnectorBlockingIoResponsibility, ConnectorBlockingIoSupervisor,
    },
};
use novarocks_coordination::split::MeasuredSplit;
use novarocks_coordination::split::{
    ScanNodeKey, SplitAssignmentSchedulerError, SplitAssignmentStop,
};

/// How many splits one batch pulls from a source.
///
/// Bounded well below the wire limit so a slow task's queue drains between
/// batches instead of filling in one shot.
pub(crate) const SPLIT_BATCH_SIZE: usize = 256;

pub(crate) type FilterBindings = Vec<(u32, ConnectorReadColumnHandle)>;

/// An opened split source with everything its calls need.
pub(crate) struct OwnedSource {
    scan: ScanNodeKey,
    // Drops before the credentials below, which its connector may still use.
    source: Box<dyn ConnectorSplitSource>,
    encoder: Arc<dyn ConnectorReadWireEncoder>,
    /// Read afresh for every batch. Splits already emitted are not revisited.
    feedback: Arc<RuntimeFilterFeedbackState>,
    /// Which runtime filter constrains which connector column.
    bindings: FilterBindings,
    first_wait: Duration,
    /// Only test sources run without admitted work.
    work: Option<ConnectorBlockingIoResponsibility>,
}

impl OwnedSource {
    pub(crate) fn new(
        scan: ScanNodeKey,
        source: Box<dyn ConnectorSplitSource>,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
        feedback: Arc<RuntimeFilterFeedbackState>,
        bindings: FilterBindings,
        work: Option<ConnectorBlockingIoResponsibility>,
    ) -> Self {
        Self {
            scan,
            first_wait: source.initial_dynamic_filter_wait_request(),
            source,
            encoder,
            feedback,
            bindings,
            work,
        }
    }

    pub(crate) const fn scan(&self) -> ScanNodeKey {
        self.scan
    }

    pub(crate) fn encoder(&self) -> Arc<dyn ConnectorReadWireEncoder> {
        Arc::clone(&self.encoder)
    }

    pub(crate) fn inquiry(&self) -> ScanInquiry {
        ScanInquiry::new(self.scan, &self.bindings, None)
    }

    pub(crate) fn feedback(&self) -> &RuntimeFilterFeedbackState {
        &self.feedback
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn observe_first_wait(&self, outcome: &'static str) {
        self.feedback
            .observe_initial_split_feedback_wait(self.scan, outcome);
    }

    /// How long this source would like to wait for its dynamic filters before
    /// the first batch.
    pub(crate) const fn first_wait(&self) -> Duration {
        self.first_wait
    }

    /// Asks for one batch and measures it. The last batch is handed over only
    /// after its source closed.
    pub(crate) fn fetch(
        mut self,
        codec: &dyn novarocks_coordination::split::SplitCodec,
        stop: &SplitAssignmentStop,
        waker: &Waker,
    ) -> SplitJobResult {
        if stop.is_stopped() {
            return SplitJobResult::Closed(self.close());
        }
        let batch = match self.next_batch(codec, waker) {
            Poll::Pending => return SplitJobResult::NotReady(self),
            Poll::Ready(Err(error)) => {
                return SplitJobResult::Failed {
                    source: Some(RetiredSource::Opened(self)),
                    error,
                };
            }
            Poll::Ready(Ok(batch)) => batch,
        };
        if stop.is_stopped() {
            drop(batch);
            return SplitJobResult::Closed(self.close());
        }
        let last = batch.no_more_splits();
        let splits = batch.into_splits();
        if !last {
            return SplitJobResult::Batch {
                source: self,
                splits,
            };
        }
        let closed = self.close();
        match closed.error {
            None => SplitJobResult::Last {
                splits,
                profile: closed.profile,
            },
            Some(failure) => SplitJobResult::Failed {
                source: None,
                error: failure.error,
            },
        }
    }

    fn next_batch(
        &mut self,
        codec: &dyn novarocks_coordination::split::SplitCodec,
        waker: &Waker,
    ) -> Poll<Result<ConnectorSplitBatch<MeasuredSplit>, SplitAssignmentSchedulerError>> {
        let scan = self.scan;
        catch_unwind(AssertUnwindSafe(|| {
            let filter = self.feedback.snapshot_for_scan(scan, &self.bindings);
            self.source
                .poll_next_batch(&mut Context::from_waker(waker), SPLIT_BATCH_SIZE, &filter)
                .map(|batch| {
                    let batch = batch.map_err(|error| {
                        // The statement keeps only a fact and a fixed text.
                        tracing::warn!(
                            execution = ?self.feedback.execution_id(),
                            %scan,
                            %error,
                            "The connector could not enumerate splits"
                        );
                        SplitAssignmentSchedulerError::SourceEnumeration {
                            scan,
                            fact: error.failure_fact(),
                            detail: SafeDetail::truncating(
                                "enumerating the connector split source failed",
                            ),
                        }
                    })?;
                    measure(batch, &*self.encoder, codec)
                })
        }))
        .unwrap_or_else(|panic| {
            drop(panic);
            Poll::Ready(Err(SplitAssignmentSchedulerError::SourceEnumeration {
                scan,
                fact: QueryFailureReason::SplitAssignmentFailed.failure_fact(),
                detail: SafeDetail::truncating(
                    "the connector split source panicked while enumerating",
                ),
            }))
        })
    }

    /// Reads the counters, closes the source once and drops it. Any of the
    /// three may panic without keeping the next from running.
    pub(crate) fn close(self) -> SourceClosed {
        // The credentials outlive the connector that may still use them.
        let Self {
            scan,
            mut source,
            work: _work,
            ..
        } = self;
        let mut profile = SplitSourceProfile::default();
        let mut first = None;
        let mut failed = |fact, detail: &'static str, cause| {
            first.get_or_insert(SourceCloseFailure {
                error: SplitAssignmentSchedulerError::SourceClose {
                    scan,
                    fact,
                    detail: SafeDetail::truncating(detail),
                },
                cause,
            });
        };
        match catch_unwind(AssertUnwindSafe(|| source.profile_snapshot())) {
            Ok(counters) => profile = counters,
            Err(panic) => failed(
                SourceClosePanic::Profile.failure_fact(),
                "the connector split source profile hook panicked during close",
                SourceCloseCause::panicked(panic),
            ),
        }
        match catch_unwind(AssertUnwindSafe(|| {
            futures::executor::block_on(poll_fn(|cx| source.poll_close(cx)))
        })) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => failed(
                error.failure_fact(),
                "closing the connector split source failed",
                SourceCloseCause::Connector(error),
            ),
            Err(panic) => failed(
                SourceClosePanic::Close.failure_fact(),
                "the connector split source close hook panicked",
                SourceCloseCause::panicked(panic),
            ),
        }
        if let Err(panic) = catch_unwind(AssertUnwindSafe(|| drop(source))) {
            failed(
                SourceClosePanic::Close.failure_fact(),
                "the connector split source panicked while it was dropped",
                SourceCloseCause::panicked(panic),
            );
        }
        SourceClosed {
            profile,
            error: first,
        }
    }
}

/// Encodes each split once for its length. A split that cannot be encoded
/// keeps the whole batch from the scheduler.
fn measure(
    batch: ConnectorSplitBatch<ConnectorReadSplit>,
    encoder: &dyn ConnectorReadWireEncoder,
    codec: &dyn novarocks_coordination::split::SplitCodec,
) -> Result<ConnectorSplitBatch<MeasuredSplit>, SplitAssignmentSchedulerError> {
    let no_more_splits = batch.no_more_splits();
    let splits = batch
        .into_splits()
        .into_iter()
        .map(|split| codec.measure(split, encoder))
        .collect::<Result<_, _>>()
        .map_err(SplitAssignmentSchedulerError::Codec)?;
    Ok(ConnectorSplitBatch::new(splits, no_more_splits))
}

use novarocks_coordination::split::supply;
pub(crate) type SplitJobResult = supply::SplitJobResult<ConnectorBlockingIoSupervisor>;
pub(crate) type SourceClosed = supply::SourceClosed<SourceCloseCause>;
type SourceCloseFailure = supply::SourceCloseFailure<SourceCloseCause>;
pub(crate) enum SourceCloseCause {
    Connector(ConnectorError),
    Panic(ExecutorJobFailure),
}

impl SourceCloseCause {
    fn panicked(panic: Box<dyn std::any::Any + Send>) -> Self {
        Self::Panic(ExecutorJobFailure::panicked(panic))
    }
}

impl fmt::Display for SourceCloseCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connector(error) => error.fmt(formatter),
            Self::Panic(failure) => failure.fmt(formatter),
        }
    }
}

/// A source that will not be asked for splits again.
pub(crate) enum RetiredSource {
    Opened(OwnedSource),
    /// Nothing to close, but its attempt access still drops on a thread that
    /// may block.
    Unopened(Box<DeferredRoundSplitSource>),
}

impl RetiredSource {
    pub(crate) fn close(self) -> SourceClosed {
        match self {
            Self::Opened(source) => source.close(),
            Self::Unopened(source) => {
                drop(source);
                SourceClosed::default()
            }
        }
    }

    fn work(&self) -> Option<&ConnectorBlockingIoResponsibility> {
        match self {
            Self::Opened(source) => source.work.as_ref(),
            Self::Unopened(source) => source.work(),
        }
    }
}

/// Runs one fetch on a connector-io thread and returns once that thread has.
pub(crate) async fn fetch(
    blocking_io: ConnectorBlockingIoSupervisor,
    source: OwnedSource,
    codec: &'static dyn novarocks_coordination::split::SplitCodec,
    stop: SplitAssignmentStop,
    waker: Waker,
) -> SplitJobResult {
    let exit = source.work.as_ref().map(|work| work.join_pin());
    let mut input = Some(source);
    let result =
        match blocking_io.start(&mut input, move |source| source.fetch(codec, &stop, &waker)) {
            Ok(mut job) => job
                .finish()
                .await
                .unwrap_or_else(|failure| SplitJobResult::Failed {
                    source: None,
                    error: executor(failure),
                }),
            Err(refused) => SplitJobResult::Failed {
                source: input.map(RetiredSource::Opened),
                error: executor(refused),
            },
        };
    if let Some(exit) = exit {
        exit.joined();
    }
    result
}

/// Closes one source on a connector-io thread. Without a thread the source
/// comes back, and the caller only has to drop it.
pub(crate) async fn close(
    blocking_io: ConnectorBlockingIoSupervisor,
    source: RetiredSource,
) -> SplitJobResult {
    let exit = source.work().map(|work| work.join_pin());
    let mut input = Some(source);
    let result =
        match blocking_io.start(&mut input, |source| SplitJobResult::Closed(source.close())) {
            Ok(mut job) => job
                .finish()
                .await
                .unwrap_or_else(|failure| SplitJobResult::Failed {
                    source: None,
                    error: executor(failure),
                }),
            Err(error) => SplitJobResult::Unclosed {
                source: input,
                error,
            },
        };
    if let Some(exit) = exit {
        exit.joined();
    }
    result
}

/// Opens one source. Once the connector was asked, the open runs to its end;
/// before that a dropped `wanted` hands the unopened source back.
pub(crate) async fn open(
    mut source: Box<DeferredRoundSplitSource>,
    mut wanted: oneshot::Receiver<()>,
) -> SplitJobResult {
    let scan = source.scan();
    let progress = poll_fn(|cx| {
        if !source.has_begun_connector_open() && std::pin::Pin::new(&mut wanted).poll(cx).is_ready()
        {
            return Poll::Ready(None);
        }
        source.poll_live_open(cx).map(Some)
    })
    .await;
    let cause = match progress {
        None => return SplitJobResult::Unopened(source),
        Some(DeferredSourceProgress::Opened(opened)) => return SplitJobResult::Opened(opened),
        Some(DeferredSourceProgress::Failed(cause)) => cause,
    };
    SplitJobResult::Failed {
        source: Some(RetiredSource::Unopened(source)),
        error: crate::query_execution::split_assignment::open_failure(scan, cause),
    }
}

fn executor<E>(error: E) -> SplitAssignmentSchedulerError
where
    E: std::error::Error + FailureProjection + Send + Sync + 'static,
{
    SplitAssignmentSchedulerError::Executor(SharedFailureCause::new(error))
}

#[derive(Clone, Copy)]
enum SourceClosePanic {
    Profile,
    Close,
}

impl FailureProjection for SourceClosePanic {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(
                domain::QUERY,
                std::num::NonZeroU16::new(match self {
                    Self::Profile => 180,
                    Self::Close => 181,
                })
                .unwrap(),
            ),
        )
    }
}

#[cfg(test)]
mod tests;
impl supply::SourceJobs for ConnectorBlockingIoSupervisor {
    type Opened = OwnedSource;
    type Deferred = Box<DeferredRoundSplitSource>;
    type Retired = RetiredSource;
    type Inquiry = ScanInquiry;
    type CloseCause = SourceCloseCause;
    type Refusal = ElasticPublishRefusal;
    fn retire_opened(source: OwnedSource) -> RetiredSource {
        RetiredSource::Opened(source)
    }
    fn retire_deferred(source: Self::Deferred) -> RetiredSource {
        RetiredSource::Unopened(source)
    }
    fn first_wait(source: &OwnedSource) -> Duration {
        source.first_wait()
    }
    #[cfg(novarocks_dev_controls)]
    fn observe_first_wait(source: &OwnedSource, outcome: &'static str) {
        source.observe_first_wait(outcome)
    }
    fn open(
        source: Self::Deferred,
        wanted: oneshot::Receiver<()>,
    ) -> impl Future<Output = SplitJobResult> + Send + 'static {
        open(source, wanted)
    }
    fn fetch(
        &self,
        source: OwnedSource,
        codec: &'static dyn novarocks_coordination::split::SplitCodec,
        stop: SplitAssignmentStop,
        waker: Waker,
    ) -> impl Future<Output = SplitJobResult> + Send + 'static {
        fetch(self.clone(), source, codec, stop, waker)
    }
    fn close(
        &self,
        source: RetiredSource,
    ) -> impl Future<Output = SplitJobResult> + Send + 'static {
        close(self.clone(), source)
    }
}
