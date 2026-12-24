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

//! Worker execution fixtures own their local runtimes and never dial a peer.

use novarocks_execution::runtime::{
    endpoint::RuntimeEndpoint,
    task::io::{ExchangeFrameTransmitter, exchange_unit::*},
};
use novarocks_execution_types::ExchangeStreamIdentity;
use std::sync::Arc;

pub(crate) fn test_worker_runtime() -> tokio::runtime::Handle {
    static TEST_RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> =
        std::sync::LazyLock::new(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .worker_threads(1)
                .build()
                .expect("build worker execution test runtime")
        });
    TEST_RUNTIME.handle().clone()
}

/// The runtime execution tests poll connector scan streams in, standing in
/// for the Server's scan I/O runtime.
#[cfg(any(test, novarocks_dev_controls))]
pub fn test_scan_stream_runtime() -> tokio::runtime::Handle {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .thread_name("test-scan-stream")
                .build()
                .expect("test scan stream runtime")
        })
        .handle()
        .clone()
}

#[cfg(any(test, novarocks_dev_controls))]
pub fn test_local_memory() -> Arc<novarocks_memory::LocalMemoryManager> {
    Arc::new(
        novarocks_memory::LocalMemoryManager::for_worker(64 << 20, 16 << 20, 16 << 20)
            .expect("the test pool must be valid"),
    )
}

/// A process-owned timer observation for fixtures that do not install a query runtime.
#[cfg(any(test, novarocks_dev_controls))]
pub fn test_scan_stream_host() -> novarocks_worker::ScanStreamHost {
    static MEMORY: std::sync::OnceLock<novarocks_memory::LocalMemoryManager> =
        std::sync::OnceLock::new();
    let memory =
        MEMORY.get_or_init(|| novarocks_memory::LocalMemoryManager::for_coordinator(64 << 20));
    novarocks_worker::ScanStreamHost::new(
        novarocks_worker::ScanPreparationConfig::default(),
        test_scan_stream_runtime(),
        memory.create_service_observation(),
    )
}

/// Inspect the original source rather than its mutable diagnostic spelling.
#[cfg(test)]
pub(crate) fn find_source<'a, T: std::error::Error + 'static>(
    mut error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    loop {
        if let Some(original) = error.downcast_ref::<T>() {
            return Some(original);
        }
        error = error.source()?;
    }
}

/// Pure decoder fixtures borrow their declared connector stop control. They
/// do not manufacture a Task just to satisfy an unrelated runtime API.
#[cfg(test)]
pub(crate) struct PureConnectorCompileControl(pub(crate) novarocks_resource_api::stop::StopToken);
#[cfg(test)]
impl novarocks_scalar_types::PureCompileControl for PureConnectorCompileControl {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        if self.0.is_stopped() {
            Err(novarocks_scalar_types::CompileControlError::Cancelled)
        } else {
            Ok(())
        }
    }
}

// Result-only programs have no outbound route; an accidental use fails the
// fixture immediately instead of manufacturing receiver custody.
pub(crate) struct UnusedTransport;
impl ExchangeFrameTransmitter for UnusedTransport {
    fn exchange_delivery_fits(&self, _: ExchangeDeliverySizing<'_>) -> bool {
        true
    }
    fn exchange_backlog_fits(&self, _: ExchangeStreamIdentity, _: &ExchangeBacklog) -> bool {
        true
    }
    fn deliver_unit(
        &self,
        _: ExchangeUnitFrame,
        _: tokio_util::sync::CancellationToken,
        _: ExchangeCallActivity,
        _: ExchangeDeliveryCallback,
    ) {
        panic!("result-only fixture attempted Unit delivery")
    }
    fn register_unit_demands(
        &self,
        _: RuntimeEndpoint,
        _: Vec<ExchangeDemandEntry>,
        _: tokio_util::sync::CancellationToken,
        _: ExchangeCallActivity,
        _: ExchangeDemandCallback,
    ) {
        panic!("result-only fixture attempted demand registration")
    }
    fn notify_sender_stopped(&self, _: &RuntimeEndpoint, _: ExchangeStreamIdentity) {
        panic!("result-only fixture attempted a stop notice")
    }
    fn watch_unit_facts(
        &self,
        _: RuntimeEndpoint,
        _: ExchangeStreamIdentity,
        _: ExchangeGrantWake,
    ) -> Result<(), novarocks_execution_types::failure::FailureFact> {
        panic!("result-only fixture attempted subscription")
    }
    fn forget_unit_facts(&self, _: ExchangeStreamIdentity) {}
    fn schedule_unit_retry(
        &self,
        _: std::time::Duration,
        _: ExchangeCallActivity,
        _: Box<dyn FnOnce() + Send + 'static>,
    ) -> Result<(), novarocks_execution_types::failure::FailureFact> {
        panic!("result-only fixture attempted retry")
    }
}
