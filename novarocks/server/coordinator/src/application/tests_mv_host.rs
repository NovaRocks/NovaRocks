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

use super::{
    CoordinatorApplicationError, CoordinatorApplicationErrorKind, CoordinatorApplicationHost,
    CoordinatorExecutionConfig,
};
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
            novarocks_sql::compiler::build_builtin_engine_function_catalog()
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
        novarocks_types::ClusterRole::Coordinator,
        novarocks_execution_contract::membership::NodeVersion::try_new("novarocks-test").unwrap(),
        Duration::from_secs(1),
        1,
    )
    .expect("valid coordinator backend config")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_state_store_transfers_mv_repository_to_role_product_construction() {
    let config = state_store_input();

    let mut host = open_host(Some(config.clone()))
        .await
        .expect("configured host must open its MV repository");
    let repository = host
        .take_mv_repository_for_role_product_construction()
        .expect("configured host transfers the MV repository once");
    assert!(repository.list_keyed_projections().await.is_ok());
    assert!(
        host.take_mv_repository_for_role_product_construction()
            .is_err(),
        "Host must not retain a second MV repository capability after transfer"
    );
    drop(repository);
    host.shutdown().await.expect(
        "shutdown must release the host-owned StateStore after the product repository drops",
    );

    let mut reopened = open_host(Some(config))
        .await
        .expect("same StateStore must reopen its MV repository");
    let repository = reopened
        .take_mv_repository_for_role_product_construction()
        .expect("reopened host transfers the MV repository once");
    assert!(repository.list_keyed_projections().await.is_ok());
    drop(repository);
    reopened.shutdown().await.expect("reopened host shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn absent_state_store_rejects_mv_services_open() {
    let error = match open_host(None).await {
        Ok(mut host) => {
            host.shutdown().await.expect("shutdown unexpected host");
            panic!("role=coordinator requires durable StateStore before MV services open");
        }
        Err(error) => error,
    };
    assert_eq!(error.kind(), CoordinatorApplicationErrorKind::MvServiceOpen);
}
