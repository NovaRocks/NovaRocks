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

    #[test]
    fn installing_transport_admission_creates_a_new_channel_cache_generation() {
        let original = super::test_worker_data_runtime();
        let admission =
            novarocks_rpc_transport::rpc_transport_admission::RpcTransportAdmission::new().unwrap();
        let admitted = original.with_transport_admission(admission).unwrap();
        assert!(original.transport_admission().is_none());
        assert!(admitted.transport_admission().is_some());
        assert!(!original.channels().same_cache(admitted.channels()));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = novarocks_cluster_types::RpcEndpoint::from_host_port(
            "127.0.0.1",
            listener.local_addr().unwrap().port(),
        )
        .unwrap();
        let key =
            novarocks_rpc_transport::rpc_channel_identity::InlineRpcChannelIdentity::from_parts(
                Some(novarocks_cluster_types::testkit::worker_process_id()),
                &endpoint,
                novarocks_rpc_codec::rpc::RpcMethod::DeliverExchangeUnit,
            )
            .unwrap();
        admitted.block_on(async {
            assert!(matches!(
                admitted.channels().acquire(key).await,
                Ok(novarocks_rpc_transport::rpc_channel_cache::Election::Leader(_))
            ));
        });
    }
}
