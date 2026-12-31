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
//! Dispatch the original scan jobs on the role's blocking executor.
use crate::attempt_initialization::{DeferredRoundSplitSource, DeferredSourceProgress};
use crate::blocking_io::ConnectorBlockingIoSupervisor;
use crate::cpu::ElasticPublishRefusal;
use crate::filter::scan_inquiry::ScanInquiry;
use crate::preparation::connector_io::ConnectorBlockingIoResponsibility;
use crate::preparation::scan_source::{OwnedSource, SourceCloseCause, SourceClosed};
use novarocks_coordination::split::{SplitAssignmentSchedulerError, SplitAssignmentStop, supply};
use novarocks_execution_types::failure::FailureProjection;
use novarocks_failure_types::SharedFailureCause;
use std::{
    future::{Future, poll_fn},
    task::{Poll, Waker},
    time::Duration,
};
use tokio::sync::oneshot;
pub type SplitJobResult = supply::SplitJobResult<ConnectorBlockingIoSupervisor>;
/// A source that will not be asked for splits again.
pub enum RetiredSource {
    Opened(OwnedSource),
    /// Nothing to close, but its attempt access still drops on a thread that
    /// may block.
    Unopened(Box<DeferredRoundSplitSource>),
}

impl RetiredSource {
    pub fn close(self) -> SourceClosed {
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
            Self::Opened(source) => source.work(),
            Self::Unopened(source) => source.work(),
        }
    }
}

/// Runs one fetch on a connector-io thread and returns once that thread has.
pub async fn fetch(
    blocking_io: ConnectorBlockingIoSupervisor,
    source: OwnedSource,
    codec: &'static dyn novarocks_coordination::split::SplitCodec,
    stop: SplitAssignmentStop,
    waker: Waker,
) -> SplitJobResult {
    let exit = source.work().map(|work| work.join_pin());
    let mut input = Some(source);
    let result = match blocking_io.start(&mut input, move |source| {
        source.fetch::<ConnectorBlockingIoSupervisor>(codec, &stop, &waker)
    }) {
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
pub async fn close(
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
pub async fn open(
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
        error: crate::filter::scan_inquiry::open_failure(scan, cause),
    }
}

fn executor<E>(error: E) -> SplitAssignmentSchedulerError
where
    E: std::error::Error + FailureProjection + Send + Sync + 'static,
{
    SplitAssignmentSchedulerError::Executor(SharedFailureCause::new(error))
}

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
    fn filter_targets(source: &OwnedSource) -> &std::collections::BTreeSet<u32> {
        source.filter_targets()
    }
    fn filters(source: &OwnedSource) -> supply::InitialSplitFeedbackWait {
        source.filters()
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
