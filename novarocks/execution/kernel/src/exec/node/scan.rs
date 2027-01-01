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
use std::pin::Pin;
use std::sync::Arc;

use futures::Stream;
use futures::future::BoxFuture;

use crate::exec::chunk::Chunk;
pub use crate::exec::operators::runtime_filter::ScanRuntimeFilters;
use crate::runtime::profile::RuntimeProfile;
use novarocks_connector_api::connector::read_stack::ConnectorTurn;

/// One output stream, owned by the driver that polls it.
///
/// `Poll::Pending` registers the context's waker and is never end of
/// stream; neither is an empty chunk. `Ready(None)` means no more chunks.
/// After an error the driver polls the stream no more.
pub trait ScanChunkStream:
    Stream<Item = crate::runtime::task::ExecutionResult<Chunk>> + Send
{
    /// Whether the last `Poll::Pending` waits for the next page of the split
    /// being read. Waiting for another split, for a close or for a turn is
    /// not a page read, and neither is read-ahead for a later split.
    fn reads_current_page(&self) -> bool;

    /// A pending poll can continue an admitted page only while its split is
    /// still held. Queue and capacity waits require a fresh intake decision.
    /// A dedicated stream owns its input until the end.
    fn has_current_split(&self) -> bool {
        true
    }

    /// Ends this driver's delivery and asks its operations to stop, before
    /// returning.
    ///
    /// The returned future observes this driver's exit. The last driver also
    /// observes shared read-ahead. It reports the first error among them.
    /// An error is still an exit. A cancellation
    /// that the stop itself caused is not an error. File reads detached to the
    /// background are dropped, not waited for.
    fn close(self: Pin<Box<Self>>)
    -> BoxFuture<'static, crate::runtime::task::ExecutionResult<()>>;
}

/// A scan output stream owned by its driver.
pub type ScanOutputStream = Pin<Box<dyn ScanChunkStream>>;

/// Hands out the streams of an installed scan.
pub trait ScanStreamSource: Send + Sync {
    /// Hands the single driver's stream over, polled with `turn` in every driver turn and
    /// reporting into the scan operator's own `profile`. A split that fails to
    /// close while the scan still runs is reported to `failures`.
    fn claim(
        &self,
        turn: ConnectorTurn,
        profile: Option<RuntimeProfile>,
        construction: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
        failures: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> crate::runtime::task::ExecutionResult<ScanOutputStream>;

    /// Each fixed local index claims its stream once. Dedicated sources have
    /// only the first index.
    fn claim_for_driver(
        &self,
        slot: usize,
        _filters: Option<ScanRuntimeFilters>,
        turn: ConnectorTurn,
        profile: Option<RuntimeProfile>,
        construction: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
        failures: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> crate::runtime::task::ExecutionResult<ScanOutputStream> {
        if slot != 0 {
            return Err(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new("invalid single scan driver index"),
            )
            .into());
        }
        self.claim(turn, profile, construction, failures)
    }

    /// Retires an installed index that never got a stream, for example when
    /// the task stopped during a filter wait.
    fn close_unclaimed(
        &self,
        _slot: usize,
    ) -> BoxFuture<'static, crate::runtime::task::ExecutionResult<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// One bound scan, its drivers' streams and the downstream demand hooks.
pub trait ScanOp: Send + Sync {
    /// The number of installed source drivers, independent of consumer DOP.
    fn scan_width(&self) -> usize {
        1
    }

    /// Shared source of the installed drivers' private output streams.
    fn stream_source(&self) -> Arc<dyn ScanStreamSource>;

    /// Stops new work and starts terminal cleanup without waiting. Each
    /// installed slot observes its part of the exit when it closes.
    fn terminate(&self) -> crate::runtime::task::ExecutionResult<()> {
        Ok(())
    }

    /// A local LIMIT or a finished downstream operator withdrew demand.
    fn finish_demand(&self) {}

    /// Reports whether the scan's consumer is full and holds back more reader
    /// work. The callback must not wait: output can stay queued while the
    /// downstream pipeline is blocked.
    fn on_output_backpressure(&self, _paused: bool) {}

    /// A driver resuming does not clear another driver's pressure.
    fn on_driver_backpressure(&self, _slot: usize, paused: bool) {
        self.on_output_backpressure(paused);
    }

    /// Reports one nonempty chunk actually taken by the scan's consumer.
    /// Producing a chunk is not progress at this boundary.
    fn on_nonempty_chunk_consumed(&self) {}

    fn profile_name(&self) -> Option<String> {
        None
    }
}

/// A Task-owned source binds a fresh operation to its installed split queue.
pub trait ScanSource: Send + Sync {
    fn bind(&self) -> crate::runtime::task::ExecutionResult<Arc<dyn ScanOp>>;

    fn profile_name(&self) -> Option<String> {
        None
    }
}

// Compile-time object-safety assertion for `ScanSource`.
#[cfg(test)]
const _: fn(&dyn ScanSource) = |_scan_source: &dyn ScanSource| {};

/// A stream source for tests whose scan is built but never run: claiming it fails.
#[cfg(test)]
pub(crate) struct UnusedScanStream;

#[cfg(test)]
impl ScanStreamSource for UnusedScanStream {
    fn claim(
        &self,
        _turn: ConnectorTurn,
        _profile: Option<RuntimeProfile>,
        _construction: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
        _failures: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> crate::runtime::task::ExecutionResult<ScanOutputStream> {
        Err(novarocks_functions::KernelFailure::Internal(
            novarocks_functions::KernelDiagnostic::new("this test scan is never run"),
        )
        .into())
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestScanExit {
    requested: novarocks_resource_api::stop::StopSource,
    release: std::sync::Mutex<Option<novarocks_resource_api::stop::StopSource>>,
}

#[cfg(test)]
impl TestScanExit {
    pub(crate) fn hold(&self) -> novarocks_resource_api::stop::StopSource {
        let release = novarocks_resource_api::stop::StopSource::new();
        assert!(
            self.release
                .lock()
                .unwrap()
                .replace(release.clone())
                .is_none()
        );
        release
    }

    pub(crate) fn request_stop(&self) {
        self.requested.request_stop();
    }

    pub(crate) fn is_requested(&self) -> bool {
        self.requested.is_stopped()
    }

    pub(crate) fn is_exited(&self) -> bool {
        self.is_requested()
            && self
                .release
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(novarocks_resource_api::stop::StopSource::is_stopped)
    }

    pub(crate) fn observe(&self) -> BoxFuture<'static, ()> {
        let requested = self.requested.view();
        let release = self
            .release
            .lock()
            .unwrap()
            .as_ref()
            .map(novarocks_resource_api::stop::StopSource::view);
        Box::pin(async move {
            requested.stopped().await;
            if let Some(release) = release {
                release.stopped().await;
            }
        })
    }
}
