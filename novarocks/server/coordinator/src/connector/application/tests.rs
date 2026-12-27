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

//! Check the private projection of query authority and stop signals into requests.
use std::time::{Duration, Instant};

use super::connector_request_context_for_execution;
use novarocks_cluster_types::ClusterRole;
use novarocks_query::admitted_query_context::{RequestAdmission, RequestContext};
use novarocks_query::cancellation::{QueryCancellationReason, QueryCancellationSource};
use novarocks_sql::compiler::SessionOptimizerSettings;

#[tokio::test]
async fn registered_publication_follows_the_original_decision_across_stop_replacement() {
    use novarocks_query::cancellation::deadlines::StatementService;
    use novarocks_query::{
        api::StatementExternalEffectDisposition as Effect,
        query_control::QueryApplicationControl,
        session_control::{QueryControlService, SessionIdentity},
    };
    use novarocks_query_admission::AdmissionConfig;
    use novarocks_query_results::ResultWindowClass;
    use std::sync::Arc;
    let service = QueryControlService::new(Arc::new(QueryApplicationControl::default()));
    let session = service
        .register_session(SessionIdentity::client_statement(
            service.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
        ))
        .unwrap();
    let workload =
        StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
    workload.admission.open();
    let owner = service
        .begin_queued_governed_query_statement_with_result(
            session.token(),
            &workload.clone(),
            None,
            None,
            None,
            ResultWindowClass::Local,
            novarocks_query_admission::StatementScheduling::for_default_group(),
        )
        .await
        .unwrap();
    let context = super::connector_request_context_for_query(owner.query_cancellation()).unwrap();
    let projected = context
        .for_existing_obligation(
            context.deadline(),
            novarocks_resource_api::stop::StopSource::new().view(),
        )
        .after_external_effect();
    let operation = projected.open_publication().unwrap();
    assert_eq!(
        owner.decision().facts().disposition,
        Some(Effect::KnownUncommitted)
    );
    operation.authorize().unwrap();
    operation.observe(
        Some(super::LakePublicationDisposition::KnownCommitted),
        true,
        false,
    );
    operation.authorize().unwrap();
    let (_, frozen) = owner.decision().freeze().unwrap();
    assert_eq!(frozen.disposition, Some(Effect::CommitUnknown));
    assert!(frozen.confirmed_deletion);
    operation.observe(
        Some(super::LakePublicationDisposition::KnownCommitted),
        true,
        true,
    );
    assert_eq!(owner.decision().facts(), frozen);
    assert!(operation.authorize().is_err());
    assert!(context.open_publication().is_err());
    let _ = owner.protocol_fail();
}

#[tokio::test]
async fn connector_context_preserves_admitted_deadline_and_cancellation() {
    let cancellation = QueryCancellationSource::new();
    let deadline = Instant::now() + Duration::from_secs(17);
    let request = RequestContext::admit(RequestAdmission::new(
        None,
        "db".to_string(),
        ClusterRole::Coordinator,
        novarocks_query::statement_workers::testkit::statement_workers(0),
        Some(deadline),
        cancellation.view(),
        SessionOptimizerSettings::default(),
        crate::connector::test_statement_settings(),
        Some(novarocks_result_types::ClientPresentationFamily::TrinoJson(
            novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            },
        )),
    ));

    let configured = super::QueryOptions::from_proto(novarocks_proto::novarocks::QueryOptions {
        query_max_run_time_ms: Some(50),
        ..Default::default()
    });
    let connector =
        connector_request_context_for_execution(Some(&configured), request.execution()).unwrap();
    assert_eq!(
        connector.identity(),
        &novarocks_connector_types::OperationIdentity::Statement(
            request.connector_identity().unwrap().clone()
        )
    );
    assert_eq!(
        crate::query_execution::compiler::connector_session(&connector)
            .unwrap()
            .user(),
        "alice"
    );
    assert_eq!(connector.deadline(), deadline);
    assert!(
        matches!(connector.open_publication(), Err(error) if error.kind() == super::ConnectorErrorKind::InvalidRequest),
        "read-only SQL context has no mutation authority"
    );
    assert!(!connector.is_cancelled());
    let stop = connector.stop().clone();
    let stopped = stop.stopped();

    cancellation.request(QueryCancellationReason::ClientDisconnected);
    tokio::time::timeout(Duration::from_secs(1), stopped)
        .await
        .expect("query cancellation wakes connector stop");
    assert!(request.execution().cancellation().is_cancelled());
    assert!(connector.is_cancelled());
}

#[tokio::test]
async fn connector_context_without_admitted_deadline_uses_bounded_fallback() {
    let request = RequestContext::admit(RequestAdmission::new(
        None,
        "db".to_string(),
        ClusterRole::Coordinator,
        novarocks_query::statement_workers::testkit::statement_workers(0),
        None,
        QueryCancellationSource::new().view(),
        SessionOptimizerSettings::default(),
        crate::connector::test_statement_settings(),
        Some(novarocks_result_types::ClientPresentationFamily::TrinoJson(
            novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            },
        )),
    ));
    let before = Instant::now();
    let connector = connector_request_context_for_execution(None, request.execution()).unwrap();
    assert!(connector.deadline() > before);
    assert!(!connector.stop().is_stopped());

    let configured = super::QueryOptions::from_proto(novarocks_proto::novarocks::QueryOptions {
        query_max_run_time_ms: Some(50),
        ..Default::default()
    });
    let missing = connector_request_context_for_execution(Some(&configured), request.execution())
        .err()
        .expect("an explicit query run time needs the admitted deadline");
    assert_eq!(
        missing,
        "configured query run time has no admitted deadline"
    );
}

#[tokio::test]
async fn post_effect_context_observes_original_query_stop() {
    let cancellation = QueryCancellationSource::new();
    let request = super::connector_request_context_for_query(cancellation.view())
        .expect("query connector context");
    let post_effect = request.after_external_effect();
    let stop = post_effect.stop().clone();

    cancellation.request(QueryCancellationReason::ClientDisconnected);
    tokio::time::timeout(Duration::from_secs(1), stop.stopped())
        .await
        .expect("post-effect request observes query stop");
    assert!(post_effect.is_cancelled());
}

#[tokio::test]
async fn cloned_context_observes_original_query_stop() {
    let cancellation = QueryCancellationSource::new();
    let request = super::connector_request_context_for_query(cancellation.view())
        .expect("query connector context");
    let retained = request.clone();
    drop(request);

    cancellation.request(QueryCancellationReason::ClientDisconnected);
    tokio::time::timeout(Duration::from_secs(1), retained.stop().stopped())
        .await
        .expect("cloned request observes query stop");
    assert!(retained.is_cancelled());
}

#[tokio::test]
async fn pre_cancelled_query_installs_stopped_context_immediately() {
    let cancellation = QueryCancellationSource::new();
    cancellation.request(QueryCancellationReason::ClientDisconnected);

    let request = super::connector_request_context_for_query(cancellation.view())
        .expect("query connector context");
    assert!(request.is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), request.stop().stopped())
        .await
        .expect("pre-cancelled query stop is immediately observable");
}

#[test]
fn query_stop_reaches_a_retained_token_without_a_runtime() {
    let cancellation = QueryCancellationSource::new();
    let request = super::connector_request_context_for_query(cancellation.view()).unwrap();
    let token = request.stop().clone();
    drop(request);
    cancellation.request(QueryCancellationReason::ClientDisconnected);
    assert!(token.is_stopped());
}
