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

pub(super) fn management_config() -> CoordinatorManagementConfig {
    use novarocks_http_security::{PreparedAuthentication, config::*};
    let authentication = PreparedAuthentication::prepare(AuthenticationConfig {
        https_methods: vec![novarocks_http_access::Method::Insecure],
        allow_insecure_http: true,
        management_user: None,
        management_https: false,
        insecure_mapping: Mapping::Identity,
        password_mapping: Mapping::Identity,
        oauth2: None,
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
        web_ui: None,
        reference_host: ReferenceHost::parse("127.0.0.1").unwrap(),
        installation_id: "mv-test".into(),
        environment: "test".into(),
        node_version: NodeVersion::try_new("novarocks-test").unwrap(),
        started_at: Instant::now(),
        node_reader: super::web_ui::node_reader(),
        forwarded: ForwardedPolicy::Reject,
        internal_https: false,
        local_memory: Arc::new(novarocks_memory::LocalMemoryManager::for_coordinator(
            64 << 20,
        )),
        process_memory: None,
    }
}

pub(super) async fn products(host: &mut CoordinatorApplicationHost) -> CoordinatorRoleProducts {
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
            *management.listener_error.lock().unwrap() = Some("injected listener failure".into());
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
        *products.reconciliation.test_join() = Some(task);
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
            assert_eq!(
                products.reconciliation.test_join().as_ref().unwrap().id(),
                id
            );
            release.send(()).unwrap();
            products
                .shutdown_until(Instant::now() + Duration::from_secs(5))
                .await
                .unwrap();
        }
        assert!(products.reconciliation.test_join().is_none());
        assert_eq!(products.catalog_shutdown_calls, 1);
        host.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_waits_for_first_claim_before_session_and_still_observes_listener_failure() {
    use novarocks_query::query_control::{
        ClientQueryConclusion, ClientQueryStart, ClientQueryTime,
    };
    use novarocks_query::serving_admission::CoordinatorServingState;
    for fail in [false, true] {
        let mut host = open_serving_test_host().await;
        let (request, stop) = role_stop_channel();
        let cleanup = Duration::from_secs(5);
        let drain = Duration::from_secs(60);
        let mut management =
            start_coordinator_management_server(&management_config(), &host, &stop, drain, cleanup)
                .unwrap();
        management.install(&host).unwrap();
        let error = management.listener_error.clone();
        let mut products = products(&mut host).await;
        let factory =
            build_coordinator_query_session_factory_from_role_products(&host, &products, None)
                .unwrap();
        let control = products.query_control.clone();
        let serving = host.serving_snapshot_reader();
        let service = run_client_listeners_with_supervision(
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
            drain,
            cleanup,
        );
        let exercise = async {
            while !serving.coordinator_base_ready() {
                tokio::task::yield_now().await;
            }
            let post = || {
                control
                    .register_client_query(
                        control.mint_client_query_id(),
                        novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
                        Default::default(),
                        None,
                        ClientQueryTime::now(),
                    )
                    .unwrap()
            };
            let original = post();
            let unclaimed = post();
            let ClientQueryStart::Claimed(_claim) =
                control.claim_client_query(&original, ClientQueryTime::now())
            else {
                panic!("first GET must claim the original statement")
            };
            request.request();
            let first = stop.requested_at().unwrap();
            while serving.coordinator_serving_phase().state != CoordinatorServingState::Draining {
                tokio::task::yield_now().await;
            }
            request.request();
            assert_eq!(stop.requested_at(), Some(first));
            assert_eq!(stop.final_deadline(), Some(first + drain + cleanup));
            assert_eq!(
                serving
                    .coordinator_serving_snapshot()
                    .workload
                    .active
                    .statement,
                1
            );
            assert!(matches!(
                control.claim_client_query(&unclaimed, ClientQueryTime::now()),
                ClientQueryStart::Draining
            ));
            if fail {
                *error.lock().unwrap() = Some("listener failed after signal".into());
            } else {
                control
                    .settle_client_query(
                        &original,
                        ClientQueryConclusion::Finished,
                        ClientQueryTime::now(),
                    )
                    .unwrap();
            }
            original
        };
        let (result, original) =
            tokio::time::timeout(cleanup, async { tokio::join!(service, exercise) })
                .await
                .expect("must not wait for drain timeout");
        if fail {
            let error = result.unwrap_err();
            assert!(
                error.to_string().contains("listener failed after signal"),
                "{error}"
            );
            control
                .settle_client_query(
                    &original,
                    ClientQueryConclusion::Finished,
                    ClientQueryTime::now(),
                )
                .unwrap();
        } else {
            result.unwrap();
        }
        assert_eq!(
            serving
                .coordinator_serving_snapshot()
                .workload
                .deadline_cancelled
                .statement,
            0
        );
        assert!(products.reconciliation.stopped_for_test());
        shutdown_coordinator_role_products_to_convergence(&mut products, Instant::now() + cleanup)
            .await
            .unwrap();
        management.stop().unwrap();
        host.shutdown().await.unwrap();
    }
}

#[test]
#[ignore = "Loom model runs in full verification"]
fn loom_drain_observes_transfer_to_first_terminal_delivery() {
    use loom::sync::atomic::{AtomicUsize, Ordering};
    use loom::sync::{Arc, Mutex};

    loom::model(|| {
        // Model the application registry mutex and the HTTP delivery counter.
        let business = Arc::new(Mutex::new(1usize));
        let terminal = Arc::new(AtomicUsize::new(0));
        let handoff = {
            let business = business.clone();
            let terminal = terminal.clone();
            loom::thread::spawn(move || {
                terminal.fetch_add(1, Ordering::AcqRel);
                *business.lock().unwrap() = 0;
            })
        };
        let drained = || {
            super::super::delivery_drained(
                || *business.lock().unwrap(),
                || terminal.load(Ordering::Acquire),
            )
        };
        assert!(!drained());
        handoff.join().unwrap();
        assert!(!drained());
        terminal.fetch_sub(1, Ordering::AcqRel);
        assert!(drained());
    });
}
