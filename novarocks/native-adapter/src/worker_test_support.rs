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

//! Backend role-local async runtime dependencies.
//!
//! The server composition root creates this adapter from the role data-plane
//! runtime and passes clones through every Backend outbound RPC client. It keeps
//! the runtime handle and channel cache instance-owned; no Core or process
//! global runtime participates in Backend transport work.

#[cfg(any(test, novarocks_dev_controls))]
use std::sync::Arc;

#[cfg(any(test, novarocks_dev_controls))]
use novarocks_rpc_trust::RpcTrust;

#[cfg(any(test, novarocks_dev_controls))]
use novarocks_memory::MemoryAuthority;

#[cfg(any(test, novarocks_dev_controls))]
use crate::{WorkerDataRuntime, WorkerRpcTransport};

#[cfg(any(test, novarocks_dev_controls))]
pub fn test_worker_data_runtime() -> WorkerDataRuntime {
    static TEST_RUNTIME: std::sync::LazyLock<tokio::runtime::Runtime> =
        std::sync::LazyLock::new(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .worker_threads(1)
                .build()
                .expect("build Backend test data runtime")
        });
    // Tests may share executor threads, but each composed role has its own
    // process-bound trust and channel generation.
    WorkerDataRuntime::new(
        TEST_RUNTIME.handle().clone(),
        test_backend_rpc_trust(),
        WorkerRpcTransport::Plaintext,
        crate::TransportMessageLimits::DEFAULT,
    )
}

#[cfg(any(test, novarocks_dev_controls))]
pub fn test_backend_rpc_trust() -> Arc<RpcTrust> {
    use novarocks_rpc_trust::{
        DeploymentId, RpcCallerSubject, RpcTransportMode, ValidatedSharedSecret,
    };
    use novarocks_secret::SecretValue;

    Arc::new(RpcTrust::new(
        DeploymentId::parse("backend-test").expect("valid deployment"),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
            .expect("valid secret"),
        RpcCallerSubject::parse("be@127.0.0.1:9070").expect("valid subject"),
        RpcTransportMode::Disabled,
    ))
}

/// The process memory observation a test backend reports: it has no probed
/// cgroup or allocator of its own, so every physical source stays unknown and
/// nothing is exported as zero.
#[cfg(any(test, novarocks_dev_controls))]
pub fn test_process_memory() -> crate::worker_metrics::ProcessMemoryObservation {
    crate::worker_metrics::ProcessMemoryObservation {
        memory_pool: None,
        allocator: "test",
        allocator_settings: Vec::new(),
        visible_memory: None,
        sample: Arc::new(|| {
            (
                novarocks_memory::attribution::readout::AttributionSnapshot::default(),
                novarocks_memory::observe::PhysicalMemoryReading::default(),
            )
        }),
    }
}

/// The runtime RPC adapter tests poll typed scan streams in, standing in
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

/// A real, small memory authority for RPC adapter tests and Backend role
/// tests that construct the adapter's query runtime.
#[cfg(any(test, novarocks_dev_controls))]
pub fn test_memory_authority() -> Arc<MemoryAuthority> {
    const BOUND: u64 = 64 * 1024 * 1024;
    Arc::new(
        MemoryAuthority::new(novarocks_memory::AuthorityConfig::new(
            BOUND,
            BOUND - BOUND / 4,
            BOUND / 4,
        ))
        .expect("the test partition must be valid"),
    )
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
    static MEMORY: std::sync::OnceLock<Arc<MemoryAuthority>> = std::sync::OnceLock::new();
    let memory = MEMORY.get_or_init(test_memory_authority);
    novarocks_worker::ScanStreamHost::new(
        novarocks_worker::ScanPreparationConfig::default(),
        test_scan_stream_runtime(),
        memory.root().create_lane_shards(),
    )
}

/// Inspect the original source rather than its mutable diagnostic spelling.
#[cfg(any(test, novarocks_dev_controls))]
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
pub(crate) struct PureConnectorCompileControl(
    pub(crate) novarocks_spi::connector::ConnectorStopView,
);
#[cfg(test)]
impl novarocks_type_contract::PureCompileControl for PureConnectorCompileControl {
    fn checkpoint(
        &self,
        _: novarocks_type_contract::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_type_contract::CompileControlError> {
        if self.0.is_stopped() {
            Err(novarocks_type_contract::CompileControlError::Cancelled)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{WorkerDataRuntime, WorkerRpcTransport, test_backend_rpc_trust};

    #[test]
    fn cloned_adapter_shares_one_role_cache_and_distinct_adapters_do_not() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .expect("build adapter test runtime");
        let first = WorkerDataRuntime::new(
            runtime.handle().clone(),
            test_backend_rpc_trust(),
            WorkerRpcTransport::Plaintext,
            crate::TransportMessageLimits::DEFAULT,
        );
        let clone = first.clone();
        let second = WorkerDataRuntime::new(
            runtime.handle().clone(),
            test_backend_rpc_trust(),
            WorkerRpcTransport::Plaintext,
            crate::TransportMessageLimits::DEFAULT,
        );

        assert!(first.channels().same_cache(clone.channels()));
        assert!(!first.channels().same_cache(second.channels()));
    }

    #[test]
    fn block_on_preserves_external_and_active_runtime_paths() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .expect("build adapter test runtime");
        let adapter = WorkerDataRuntime::new(
            runtime.handle().clone(),
            test_backend_rpc_trust(),
            WorkerRpcTransport::Plaintext,
            crate::TransportMessageLimits::DEFAULT,
        );

        assert_eq!(adapter.block_on(async { 7_u8 }), 7);
        let active_adapter = adapter.clone();
        runtime.block_on(async move {
            assert_eq!(active_adapter.block_on(async { 11_u8 }), 11);
        });
    }
}
