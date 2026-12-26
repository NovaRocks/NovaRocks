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

//! Observe serving supervision, repeated joins and the first catalog shutdown.

use super::super::*;
use super::open_serving_test_host;
use novarocks_connector_api::connector::UnavailableMvStorageObservationPort;
use novarocks_node_management::role_stop::role_stop_channel;

fn management_config() -> CoordinatorManagementConfig {
    use novarocks_http_security::{PreparedAuthentication, config::*};
    let authentication = PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Insecure],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        jwt: None,
        passwords: vec![],
        groups: None,
    })
    .unwrap();
    CoordinatorManagementConfig {
        primary_http: PrimaryHttpConfig {
            http_port: Some(0),
            https_port: None,
            tls: None,
            observation: None,
            max_idle: Duration::from_secs(30),
            bind_ip: std::net::Ipv4Addr::LOCALHOST.into(),
            authentication,
        },
        reference_host: ReferenceHost::parse("127.0.0.1").unwrap(),
        installation_id: "mv-test".into(),
        environment: "test".into(),
        node_version: NodeVersion::try_new("novarocks-test").unwrap(),
        started_at: Instant::now(),
        forwarded: ForwardedPolicy::Reject,
        internal_https: false,
        local_memory: Arc::new(novarocks_memory::LocalMemoryManager::for_coordinator(
            64 << 20,
        )),
        process_memory: None,
    }
}

async fn products(host: &mut CoordinatorApplicationHost) -> CoordinatorRoleProducts {
    build_coordinator_role_products(
        host,
        Arc::new(UnavailableMvStorageObservationPort),
        Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
        None,
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serving_listener_and_early_reconciliation_exit_both_stop_the_ready_role() {
    for listener in [true, false] {
        let mut host = open_serving_test_host().await;
        let (_request, stop) = role_stop_channel();
        let timeout = Duration::from_secs(5);
        let mut management = start_coordinator_management_server(
            &management_config(),
            &host,
            &stop,
            timeout,
            timeout,
        )
        .unwrap();
        management.install(&host).unwrap();
        let mut products = products(&mut host).await;
        let factory =
            build_coordinator_query_session_factory_from_role_products(&host, &products, None)
                .unwrap();
        if listener {
            management.listener_error = Some("injected listener failure".into());
        } else {
            products.reconciliation.stop();
        }
        let result = run_client_listeners_with_supervision(
            #[cfg(novarocks_dev_controls)]
            super::test_rpc_trust(),
            ClientServiceInputs {
                trino_service: Default::default(),
                session_factory: factory,
                query_control: products.query_control.clone(),
                reconciliation: &mut products.reconciliation,
                interval: Duration::from_secs(3600),
            },
            &stop,
            &mut management,
            &host,
            timeout,
            timeout,
        )
        .await
        .unwrap_err();
        let expected = if listener {
            "injected listener failure"
        } else {
            "MV reconciliation exited unexpectedly"
        };
        assert!(result.to_string().contains(expected), "{result}");
        assert!(products.reconciliation.stopped_for_test());
        assert_eq!(products.catalog_shutdown_calls, 0);
        shutdown_coordinator_role_products_to_convergence(&mut products, Instant::now() + timeout)
            .await
            .unwrap();
        assert_eq!(products.catalog_shutdown_calls, 1);
        management.stop().unwrap();
        host.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timed_out_join_retains_original_task_and_first_error_until_catalog_can_stop() {
    for release_between_passes in [true, false] {
        let mut host = open_serving_test_host().await;
        let mut products = products(&mut host).await;
        let (release, wait) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            wait.await.unwrap();
            Ok(())
        });
        let id = task.id();
        products.reconciliation.join = Some(task);
        let mut release = Some(release);
        if release_between_passes {
            products.release_before_second_pass = release.take();
        }
        let error =
            shutdown_coordinator_role_products_to_convergence(&mut products, Instant::now())
                .await
                .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("MV reconciliation shutdown timed out"),
            "{error}"
        );
        assert_eq!(
            products.catalog_shutdown_calls,
            usize::from(release_between_passes)
        );
        if let Some(release) = release {
            assert_eq!(products.reconciliation.join.as_ref().unwrap().id(), id);
            release.send(()).unwrap();
            products
                .shutdown_until(Instant::now() + Duration::from_secs(5))
                .await
                .unwrap();
        }
        assert!(products.reconciliation.join.is_none());
        assert_eq!(products.catalog_shutdown_calls, 1);
        host.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serving_drain_still_observes_management_and_sql_failures_after_reconciliation_stops() {
    for sql in [false, true] {
        let mut host = open_serving_test_host().await;
        let (request, stop) = role_stop_channel();
        let timeout = Duration::from_secs(5);
        let mut management = start_coordinator_management_server(
            &management_config(),
            &host,
            &stop,
            timeout,
            timeout,
        )
        .unwrap();
        management.install(&host).unwrap();
        let mut products = products(&mut host).await;
        let factory =
            build_coordinator_query_session_factory_from_role_products(&host, &products, None)
                .unwrap();
        let mut trino = novarocks_trino_http::TrinoService::start(
            tokio::runtime::Handle::current(),
            &Default::default(),
            factory,
            products.query_control.clone(),
            management.primary_access,
        );
        assert!(host.mark_ready_before_stop(&stop).unwrap());
        request.request();
        products.reconciliation.stop();
        products.reconciliation.join = Some(tokio::spawn(async { Ok(()) }));
        tokio::time::timeout(timeout, async {
            while !products.reconciliation.finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        host.begin_serving_drain(timeout);
        trino.begin_drain();
        assert!(
            futures::poll!(Box::pin(wait_for_coordinator_listener_failure(
                &mut management,
                &mut trino,
                &host,
                None,
            )))
            .is_pending()
        );
        let expected = if sql {
            trino.finalize();
            "Trino service exited unexpectedly"
        } else {
            management.listener_error = Some("original management failure".into());
            "original management failure"
        };
        let error = tokio::time::timeout(
            timeout,
            wait_for_coordinator_listener_failure(&mut management, &mut trino, &host, None),
        )
        .await
        .unwrap();
        assert!(error.contains(expected), "{error}");
        trino.finalize();
        trino.wait_stopped().await.unwrap();
        drop(trino);
        shutdown_coordinator_role_products_to_convergence(&mut products, Instant::now() + timeout)
            .await
            .unwrap();
        management.stop().unwrap();
        host.shutdown().await.unwrap();
    }
}
