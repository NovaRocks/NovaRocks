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

use super::{CoordinatorApplicationError, CoordinatorApplicationHost, CoordinatorExecutionConfig};
use crate::{state_store::testing as state_store_fixture, topology::ClusterWorkerOpenConfig};
use novarocks_native_adapter::CoordinatorRpcTransport;
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use novarocks_state_store_runtime::StateStoreHostInput;
use std::time::Duration;
use uuid::Uuid;

fn test_rpc_trust() -> std::sync::Arc<RpcTrust> {
    std::sync::Arc::new(RpcTrust::new(
        DeploymentId::parse("coordinator-mv-integration-test").expect("deployment"),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
            .expect("secret"),
        RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("subject"),
        RpcTransportMode::Disabled,
    ))
}

fn state_store_input() -> StateStoreHostInput {
    state_store_fixture::persistent_input(format!("coordinator-mv-host-{}", Uuid::now_v7()))
}

fn execution_config() -> CoordinatorExecutionConfig {
    CoordinatorExecutionConfig::new_for_test(
        std::num::NonZeroUsize::new(1).unwrap(),
        std::sync::Arc::new(
            novarocks_builtin_functions::build_builtin_engine_function_catalog()
                .expect("builtin function catalog"),
        ),
        crate::application::test_constant_policy(),
    )
}

async fn open_host(
    input: Option<StateStoreHostInput>,
) -> Result<CoordinatorApplicationHost, CoordinatorApplicationError> {
    let registry = state_store_fixture::persistent_registry();
    let mut host_receiving_13 = None;
    CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
        &mut host_receiving_13,
        input,
        &registry,
        execution_config(),
        worker_config(),
        Vec::new(),
        tokio::runtime::Handle::current(),
        test_rpc_trust(),
        CoordinatorRpcTransport::plaintext(),
    )
    .await
}

fn worker_config() -> ClusterWorkerOpenConfig {
    ClusterWorkerOpenConfig::new(
        novarocks_cluster_types::ClusterRole::Coordinator,
        novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
        Duration::from_secs(1),
        1,
    )
    .expect("valid coordinator backend config")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn product_host_opens_with_and_without_a_store() {
    for input in [None, Some(state_store_input())] {
        let mut host = open_host(input).await.unwrap();
        host.shutdown().await.unwrap();
    }
}
