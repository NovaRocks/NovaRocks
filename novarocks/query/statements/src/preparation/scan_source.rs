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

use crate::cpu::ExecutorJobFailure;
use crate::execution_error::QueryFailureReason;
use crate::filter::{feedback::RuntimeFilterFeedbackState, scan_inquiry::ScanInquiry};
use crate::preparation::connector_io::ConnectorBlockingIoResponsibility;
use crate::preparation::split_sampling::SplitSampling;
use novarocks_connector_api::connector::{
    ConnectorReadWireEncoder,
    read_stack::{
        ConnectorReadColumnHandle, ConnectorReadSplit, ConnectorSplitBatch, ConnectorSplitSource,
        SplitSourceProfile,
    },
};
use novarocks_connector_types::ConnectorError;
use novarocks_coordination::split::MeasuredSplit;
use novarocks_coordination::split::supply::{SourceJobs, SplitJobResult};
use novarocks_coordination::split::{
    ScanNodeKey, SplitAssignmentSchedulerError, SplitAssignmentStop,
};
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact, FailureProjection, FailureReason, domain},
};
use std::{
    fmt,
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

/// How many splits one batch pulls from a source.
///
/// Bounded well below the wire limit so a slow task's queue drains between
/// batches instead of filling in one shot.
const SPLIT_BATCH_SIZE: usize = 256;

pub type FilterBindings = Vec<(u32, ConnectorReadColumnHandle)>;

/// An opened split source with everything its calls need.
pub struct OwnedSource {
    scan: ScanNodeKey,
    // Drops before the credentials below, which its connector may still use.
    source: Box<dyn ConnectorSplitSource>,
    encoder: Arc<dyn ConnectorReadWireEncoder>,
    /// Read afresh for every batch. Splits already emitted are not revisited.
    feedback: Arc<RuntimeFilterFeedbackState>,
    /// Which runtime filter constrains which connector column.
    bindings: FilterBindings,
    first_wait: Duration,
    sampling: SplitSampling,
    /// Only test sources run without admitted work.
    work: Option<ConnectorBlockingIoResponsibility>,
}

impl OwnedSource {
    pub fn new(
        scan: ScanNodeKey,
        source: Box<dyn ConnectorSplitSource>,
        encoder: Arc<dyn ConnectorReadWireEncoder>,
        feedback: Arc<RuntimeFilterFeedbackState>,
        bindings: FilterBindings,
        work: Option<ConnectorBlockingIoResponsibility>,
    ) -> Self {
        Self {
            scan,
            first_wait: if bindings.is_empty() {
                Duration::ZERO
            } else {
                source.initial_dynamic_filter_wait_request()
            },
            source,
            encoder,
            feedback,
            bindings,
            sampling: SplitSampling::default(),
            work,
        }
    }

    pub fn with_sampling(mut self, sampling: SplitSampling) -> Self {
        self.sampling = sampling;
        self
    }

    pub fn work(&self) -> Option<&ConnectorBlockingIoResponsibility> {
        self.work.as_ref()
    }
    pub const fn scan(&self) -> ScanNodeKey {
        self.scan
    }

    pub fn encoder(&self) -> Arc<dyn ConnectorReadWireEncoder> {
        Arc::clone(&self.encoder)
    }

    pub fn inquiry(&self) -> ScanInquiry {
        ScanInquiry::new(self.scan, &self.bindings, None)
    }

    pub fn feedback(&self) -> &RuntimeFilterFeedbackState {
        &self.feedback
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observe_first_wait(&self, outcome: &'static str) {
        self.feedback
            .observe_initial_split_feedback_wait(self.scan, outcome);
    }

    /// How long this source would like to wait for its dynamic filters before
    /// the first batch.
    pub fn first_wait(&self, cap: Option<Duration>) -> Duration {
        initial_wait(self.first_wait, cap, self.source.default_initial_wait_cap())
    }

    /// Asks for one batch and measures it. The last batch is handed over only
    /// after its source closed.
    pub fn fetch<P: SourceJobs<Opened = Self, CloseCause = SourceCloseCause>>(
        mut self,
        codec: &dyn novarocks_coordination::split::SplitCodec,
        stop: &SplitAssignmentStop,
        waker: &Waker,
    ) -> SplitJobResult<P> {
        if stop.is_stopped() {
            return SplitJobResult::Closed(self.close());
        }
        let batch = match self.next_batch(codec, waker) {
            Poll::Pending => return SplitJobResult::NotReady(self),
            Poll::Ready(Err(error)) => {
                return SplitJobResult::Failed {
                    source: Some(P::retire_opened(self)),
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
                        // Only details explicitly marked public may reach the client.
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
                                error
                                    .public_failure_detail()
                                    .unwrap_or("enumerating the connector split source failed"),
                            ),
                        }
                    })?;
                    measure(self.sampling.choose(batch), &*self.encoder, codec)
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
    pub fn close(self) -> SourceClosed {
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
pub type SourceClosed = supply::SourceClosed<SourceCloseCause>;
type SourceCloseFailure = supply::SourceCloseFailure<SourceCloseCause>;
pub enum SourceCloseCause {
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

fn initial_wait(
    request: Duration,
    cap: Option<Duration>,
    source_default: Option<Duration>,
) -> Duration {
    cap.or(source_default)
        .map_or(request, |limit| limit.min(request))
}

#[test]
fn mysql_wait_uses_explicit_cap_and_respects_shorter_requests() {
    let second = Duration::from_secs(1);
    let ready = 2 * second;
    let poll = |request, cap, default| initial_wait(request, cap, default).min(ready);
    assert_eq!(poll(20 * second, None, None), ready);
    assert_eq!(poll(20 * second, Some(second), None), second);
    assert_eq!(poll(second / 2, Some(second), None), second / 2);
    assert_eq!(poll(20 * second, None, Some(second)), second);
    assert_eq!(poll(20 * second, Some(3 * second), Some(second)), ready);
}
