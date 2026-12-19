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

//! Page streams the host polls, and what closing one means.
//!
//! A connector read is a [`ConnectorPageStream`]: the host polls it with its
//! own task context, so a read waiting for I/O parks the host driver instead
//! of a thread. The connector cooperates with the host's turn and closes the
//! stream's own work when the host consumes it. A file read can release its
//! backing after the stream closes; the file future owns that lifetime.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::Stream;
use futures::future::BoxFuture;

use super::page_source::{
    ConnectorPreparationControl, ConnectorPreparationProgress, PageSourceMetrics, SourcePage,
};
use crate::connector::ConnectorError;

/// Settings and result of the first nonempty batch from a physical decoder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FileReaderFirstBatch {
    pub max_read_rows: usize,
    pub max_read_bytes: u64,
    pub reader_batch_rows: usize,
    pub decoded_rows: usize,
}

/// A connector read the host polls for pages.
///
/// `Poll::Pending` means the stream registered the context's waker and will
/// wake it when it can make progress: it is never end of stream, and neither
/// is an empty page. `Ready(None)` means no more pages; background work may
/// still be ending, which [`Self::close`] observes. After an error the host
/// polls the stream no more.
pub trait ConnectorPageStream: Stream<Item = Result<SourcePage, ConnectorError>> + Send {
    fn metrics(&self) -> PageSourceMetrics;

    fn first_file_batch(&self) -> Option<FileReaderFirstBatch> {
        None
    }

    fn memory_usage_bytes(&self) -> u64;

    /// Advances future units of this stream within the supplied speculative
    /// capacity, without moving its current decode cursor or waiting. A
    /// stream without successor preparation returns `Deferred`.
    fn advance_successor_preparation(
        self: Pin<&mut Self>,
        _remaining_input_bytes: u64,
        _remaining_candidates: usize,
    ) -> Result<ConnectorPreparationProgress, ConnectorError> {
        Ok(ConnectorPreparationProgress::Deferred)
    }

    fn successor_preparation_input_bytes(&self) -> u64 {
        0
    }

    fn successor_preparation_candidate_count(&self) -> usize {
        0
    }

    /// Independent control over speculative successors only. It never stops
    /// the stream's own demand reads.
    fn successor_preparation_control(&self) -> Option<Arc<dyn ConnectorPreparationControl>> {
        None
    }

    /// Stops delivery and releases the stream's directly owned reader.
    /// The future observes the remaining Driver-managed close work. File
    /// futures observe cancellation and release their own buffers and slots.
    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, Result<(), ConnectorError>>;
}

/// A page stream owned by the one host driver that polls it.
pub type OwnedConnectorPageStream = Pin<Box<dyn ConnectorPageStream>>;

/// Host clock and yield accounting at a single cooperation point.
pub trait ConnectorTurnPort: Send + Sync {
    fn is_elapsed(&self) -> bool;

    /// Records a yield if the turn has elapsed. An optional wait can carry a
    /// decision already taken before the next poll.
    fn try_yield(&self, already_elapsed: bool) -> bool;
}

/// Connector authority to cooperate at an existing work boundary.
#[derive(Clone)]
pub struct ConnectorTurn(Arc<dyn ConnectorTurnPort>);

impl ConnectorTurn {
    pub fn new(port: Arc<dyn ConnectorTurnPort>) -> Self {
        Self(port)
    }

    pub fn cooperate(&self) -> Cooperate {
        Cooperate {
            turn: self.clone(),
            phase: CooperationPhase::Check,
        }
    }
}

impl fmt::Debug for ConnectorTurn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectorTurn")
            .finish_non_exhaustive()
    }
}

enum CooperationPhase {
    Check,
    YieldOnPoll,
    Ready,
}

/// One cooperation point. It self-wakes and returns Pending at most once.
#[must_use = "cooperation takes effect when the returned future is polled"]
pub struct Cooperate {
    turn: ConnectorTurn,
    phase: CooperationPhase,
}

impl Cooperate {
    /// Adapt this same point to a file reader's optional wait. A running turn
    /// needs no boxed future. A chosen yield is charged only when polled.
    pub fn into_optional_wait(mut self) -> Option<BoxFuture<'static, ()>> {
        if matches!(self.phase, CooperationPhase::Check) && self.turn.0.is_elapsed() {
            self.phase = CooperationPhase::YieldOnPoll;
            return Some(Box::pin(self));
        }
        None
    }
}

impl Future for Cooperate {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let should_yield = match std::mem::replace(&mut self.phase, CooperationPhase::Ready) {
            CooperationPhase::Check => self.turn.0.try_yield(false),
            CooperationPhase::YieldOnPoll => self.turn.0.try_yield(true),
            CooperationPhase::Ready => false,
        };
        if should_yield {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }
}
