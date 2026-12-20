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

//! A scripted source shared by local scan tests and the compiled Scan consumer.
use crate::exec::chunk::Chunk;
use crate::exec::node::scan::{ScanChunkStream, ScanOp, ScanOutputStream, ScanStreamSource};
use crate::runtime::profile::RuntimeProfile;
use futures::{Stream, future::BoxFuture};
use novarocks_connector_api::connector::read_stack::ConnectorTurn;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::task::{Context, Poll};

/// The physical scan node, which is also the Task's scan address.
pub(crate) const SCAN_NODE: i32 = 10;

/// A Task scan that hands its scripted chunks to the one driver that claims
/// its stream, then ends; an endless scan stays pending after them.
pub(crate) struct FixtureScanOp {
    source: Arc<FixtureStreamSource>,
    terminations: AtomicUsize,
}

impl FixtureScanOp {
    pub(crate) fn new(chunks: Vec<Chunk>, endless: bool) -> Arc<Self> {
        Arc::new(Self {
            source: Arc::new(FixtureStreamSource {
                chunks: Mutex::new(Some(chunks.into())),
                endless,
                claims: AtomicUsize::new(0),
                chunks_delivered: Arc::new(AtomicUsize::new(0)),
                closes: Arc::new(AtomicUsize::new(0)),
            }),
            terminations: AtomicUsize::new(0),
        })
    }

    #[cfg(test)]
    pub(crate) fn terminations(&self) -> usize {
        self.terminations.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn closes(&self) -> usize {
        self.source.closes.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn chunks_delivered(&self) -> usize {
        self.source.chunks_delivered.load(Ordering::Acquire)
    }

    pub(crate) fn claims(&self) -> usize {
        self.source.claims.load(Ordering::Acquire)
    }
}

impl ScanOp for FixtureScanOp {
    fn stream_source(&self) -> Arc<dyn ScanStreamSource> {
        Arc::clone(&self.source) as Arc<dyn ScanStreamSource>
    }

    fn terminate(&self) -> crate::runtime::task::ExecutionResult<()> {
        self.terminations.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn profile_name(&self) -> Option<String> {
        Some("FixtureCompiledScan".to_string())
    }
}

struct FixtureStreamSource {
    chunks: Mutex<Option<VecDeque<Chunk>>>,
    endless: bool,
    claims: AtomicUsize,
    chunks_delivered: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl ScanStreamSource for FixtureStreamSource {
    fn claim(
        &self,
        _turn: ConnectorTurn,
        _profile: Option<RuntimeProfile>,
        _construction: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) -> crate::runtime::task::ExecutionResult<ScanOutputStream> {
        self.claims.fetch_add(1, Ordering::AcqRel);
        let chunks = self
            .chunks
            .lock()
            .expect("fixture chunks")
            .take()
            .ok_or_else(|| {
                novarocks_functions::KernelFailure::Internal(
                    novarocks_functions::KernelDiagnostic::new(
                        "fixture scan stream already claimed",
                    ),
                )
            })?;
        Ok(Box::pin(FixtureStream {
            chunks,
            endless: self.endless,
            chunks_delivered: self.chunks_delivered.clone(),
            closes: Arc::clone(&self.closes),
        }))
    }
}

struct FixtureStream {
    chunks: VecDeque<Chunk>,
    endless: bool,
    chunks_delivered: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl Stream for FixtureStream {
    type Item = crate::runtime::task::ExecutionResult<Chunk>;

    fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.chunks.pop_front() {
            Some(chunk) => {
                this.chunks_delivered.fetch_add(1, Ordering::AcqRel);
                Poll::Ready(Some(Ok(chunk)))
            }
            // An endless scan never delivers again; only a stop ends it.
            None if this.endless => Poll::Pending,
            None => Poll::Ready(None),
        }
    }
}

impl ScanChunkStream for FixtureStream {
    fn take_exit_observation(
        self: Pin<&mut Self>,
        _failures: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> crate::runtime::task::ExecutionResult<crate::exec::node::scan::ScanExitObservation> {
        Ok(crate::exec::node::scan::ScanExitObservation {
            // This source has no asynchronous operation. Its remaining chunks
            // are real body ownership, so successful close destruction is
            // separately required; an immediate observer alone proves nothing.
            body_proof: crate::exec::node::scan::ScanExitBodyProof::CloseBodyRequired,
            actual_exit: Box::pin(async { crate::exec::node::scan::ScanExitProof::Exited }),
        })
    }
    fn close(
        self: Pin<Box<Self>>,
        _failures: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> BoxFuture<'static, crate::runtime::task::ExecutionResult<()>> {
        self.closes.fetch_add(1, Ordering::AcqRel);
        Box::pin(async { Ok(()) })
    }
}
